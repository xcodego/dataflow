package server

import (
	"context"
	"time"

	"dataflow/app"

	amqp "github.com/rabbitmq/amqp091-go"
)

// insertRabbit 执行 INSERT：每行向指定交换机 publish 一条消息（对齐 PUBLISH exchange routing_key value）。
// 需要 WRITE 权限。
//
//	INSERT [INTO] exchange (body) VALUES (...)[, (...)]
//	INSERT [INTO] exchange (routing_key, body) VALUES (...)[, (...)]
//
// 目标名是交换机（点是名字一部分，如 orders.events）。只允许列 routing_key、body；必须包含 body。
// routing_key 可省略或为 NULL（视为空串）。body 不能为 NULL。最多 1000 行。
// 交换机不存在返回 1146（允许写入 amq.* 预置交换机）。不支持 INSERT ... SELECT / ON DUPLICATE KEY UPDATE。
func (c *conn) insertRabbit(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseRabbitInsert(p)
	if err != nil {
		return err
	}
	if st.table == "" {
		return newErr(1105, "HY000", "invalid exchange name '%s'", st.table)
	}
	rkIdx, bodyIdx, err := rabbitInsertCols(st.cols)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()

	ex, err := db.Rabbit.GetExchange(qctx, st.table)
	if err != nil {
		return newErr(1105, "HY000", "insert on database '%s': %s", db.Name, err.Error())
	}
	if ex == nil {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, st.table)
	}

	ch, err := db.Rabbit.Channel(qctx)
	if err != nil {
		return newErr(1105, "HY000", "insert on database '%s': %s", db.Name, err.Error())
	}
	defer ch.Close()

	for r, row := range st.rows {
		rk, body, err := rabbitInsertMessage(row, rkIdx, bodyIdx, r+1)
		if err != nil {
			return err
		}
		if err := ch.PublishWithContext(qctx, st.table, rk, false, false, amqp.Publishing{
			ContentType:  "text/plain",
			Body:         body,
			DeliveryMode: amqp.Transient,
			Timestamp:    time.Now(),
		}); err != nil {
			return newErr(1105, "HY000", "insert on database '%s': %s", db.Name, err.Error())
		}
	}
	return c.writeOK(uint64(len(st.rows)))
}

// rabbitInsertCols 校验列列表，返回 routing_key / body 下标（无 routing_key 时 rkIdx 为 -1）。
func rabbitInsertCols(cols []string) (rkIdx, bodyIdx int, err error) {
	rkIdx, bodyIdx = -1, -1
	for i, col := range cols {
		switch col {
		case "routing_key":
			rkIdx = i
		case "body":
			bodyIdx = i
		default:
			return -1, -1, newErr(1054, "42S22", "Unknown column '%s' in 'field list'", col)
		}
	}
	if bodyIdx < 0 {
		return -1, -1, newErr(1105, "HY000", "INSERT on rabbitmq requires column 'body'")
	}
	return rkIdx, bodyIdx, nil
}

// rabbitInsertMessage 从一行字面量拼出 routing_key 与 body 字节。
func rabbitInsertMessage(row []any, rkIdx, bodyIdx, rowNum int) (key string, body []byte, err error) {
	if row[bodyIdx] == nil {
		return "", nil, newErr(1048, "23000", "Column 'body' cannot be null at row %d", rowNum)
	}
	body, err = kafkaLiteralBytes(row[bodyIdx])
	if err != nil {
		return "", nil, err
	}
	if rkIdx >= 0 && row[rkIdx] != nil {
		b, err := kafkaLiteralBytes(row[rkIdx])
		if err != nil {
			return "", nil, err
		}
		key = string(b)
	}
	return key, body, nil
}
