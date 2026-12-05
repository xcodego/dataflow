package server

import (
	"context"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
)

// insertKafka 执行 INSERT：每行写成一条消息（对齐 PRODUCE）。需要 WRITE 权限。
//
//	INSERT [INTO] [db.]topic (value) VALUES (...)[, (...)]
//	INSERT [INTO] [db.]topic (key, value) VALUES (...)[, (...)]
//
// 只允许列 key、value；必须包含 value。key 可省略或为 NULL（无 key）。value 不能为 NULL。
// 最多 1000 行。不支持 INSERT ... SELECT / ON DUPLICATE KEY UPDATE。
func (c *conn) insertKafka(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseInsert(p)
	if err != nil {
		return err
	}
	keyIdx, valIdx, err := kafkaInsertCols(st.table, st.cols)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}

	msgs := make([]kafka.Message, 0, len(st.rows))
	for r, row := range st.rows {
		msg, err := kafkaInsertMessage(row, keyIdx, valIdx, r+1)
		if err != nil {
			return err
		}
		msgs = append(msgs, msg)
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	w := &kafka.Writer{
		Addr:         kafka.TCP(db.Kafka.Brokers...),
		Topic:        st.table,
		Balancer:     &kafka.Hash{},
		Transport:    db.Kafka.Transport,
		RequiredAcks: kafka.RequireOne,
		BatchSize:    len(msgs),
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,
	}
	defer w.Close()
	if err := w.WriteMessages(qctx, msgs...); err != nil {
		return newErr(1105, "HY000", "insert on database '%s': %s", db.Name, err.Error())
	}
	return c.writeOK(uint64(len(msgs)))
}

// kafkaInsertCols 校验 topic 名与列列表，返回 key/value 列下标（无 key 时 keyIdx 为 -1）。
func kafkaInsertCols(table string, cols []string) (keyIdx, valIdx int, err error) {
	if strings.HasPrefix(table, "__") {
		return -1, -1, newErr(1105, "HY000", "internal topic '%s' is not allowed", table)
	}
	keyIdx, valIdx = -1, -1
	for i, col := range cols {
		switch col {
		case "key":
			keyIdx = i
		case "value":
			valIdx = i
		default:
			return -1, -1, newErr(1054, "42S22", "Unknown column '%s' in 'field list'", col)
		}
	}
	if valIdx < 0 {
		return -1, -1, newErr(1105, "HY000", "INSERT on kafka requires column 'value'")
	}
	return keyIdx, valIdx, nil
}

func kafkaInsertMessage(row []any, keyIdx, valIdx, rowNum int) (kafka.Message, error) {
	if row[valIdx] == nil {
		return kafka.Message{}, newErr(1048, "23000", "Column 'value' cannot be null at row %d", rowNum)
	}
	val, err := kafkaLiteralBytes(row[valIdx])
	if err != nil {
		return kafka.Message{}, err
	}
	msg := kafka.Message{Value: val}
	if keyIdx >= 0 && row[keyIdx] != nil {
		key, err := kafkaLiteralBytes(row[keyIdx])
		if err != nil {
			return kafka.Message{}, err
		}
		msg.Key = key
	}
	return msg, nil
}

// kafkaLiteralBytes 把 INSERT 字面量编成消息字节：string 原样，其余按十进制 / true|false 文本。
func kafkaLiteralBytes(v any) ([]byte, error) {
	switch x := v.(type) {
	case string:
		return []byte(x), nil
	case int64:
		return []byte(strconv.FormatInt(x, 10)), nil
	case float64:
		return []byte(strconv.FormatFloat(x, 'g', -1, 64)), nil
	case bool:
		if x {
			return []byte("true"), nil
		}
		return []byte("false"), nil
	default:
		return nil, newErr(1105, "HY000", "unsupported literal type %T", v)
	}
}
