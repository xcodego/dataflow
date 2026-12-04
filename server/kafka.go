package server

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
)

// checkKafka 校验 kafka 命令参数与权限。命令按空白切分（与 redis 相同，复用 splitRedisArgs）。
//
//	TOPICS
//	PRODUCE topic value
//	PRODUCE topic key value
//	CONSUME topic count
//	CONSUME topic partition count
func checkKafka(args []string) (perm, error) {
	if len(args) == 0 {
		return perm{}, newErr(1065, "42000", "Query was empty")
	}
	cmd := strings.ToUpper(args[0])
	if _, sqlKw := sqlStmts[cmd]; sqlKw {
		return perm{}, newErr(1064, "42000", "SQL statement '%s' cannot be sent to kafka database", args[0])
	}
	switch cmd {
	case "TOPICS":
		if len(args) != 1 {
			return perm{}, newErr(1064, "42000", "TOPICS takes no arguments")
		}
		return permRead, nil
	case "PRODUCE":
		if len(args) != 3 && len(args) != 4 {
			return perm{}, newErr(1064, "42000", "PRODUCE topic [key] value")
		}
		if args[1] == "" {
			return perm{}, newErr(1064, "42000", "PRODUCE topic must not be empty")
		}
		return permWrite, nil
	case "CONSUME":
		if len(args) != 3 && len(args) != 4 {
			return perm{}, newErr(1064, "42000", "CONSUME topic [partition] count")
		}
		if args[1] == "" {
			return perm{}, newErr(1064, "42000", "CONSUME topic must not be empty")
		}
		countArg := args[len(args)-1]
		n, err := strconv.ParseInt(countArg, 10, 64)
		if err != nil || n < 1 {
			return perm{}, newErr(1064, "42000", "CONSUME count must be a positive integer")
		}
		if n > maxLimit.cur.Load() {
			return perm{}, newErr(1105, "HY000", "CONSUME count %d exceeds the maximum allowed %d (max_query_limit)", n, maxLimit.cur.Load())
		}
		if len(args) == 4 {
			p, err := strconv.Atoi(args[2])
			if err != nil || p < 0 {
				return perm{}, newErr(1064, "42000", "CONSUME partition must be a non-negative integer")
			}
		}
		return permRead, nil
	default:
		return perm{}, newErr(1064, "42000", "unknown kafka command '%s', supported: TOPICS, PRODUCE, CONSUME", args[0])
	}
}

// forwardKafka 把命令转发给 kafka 类型的外部库。
func (c *conn) forwardKafka(ctx context.Context, db *app.Database, text string) error {
	args, err := splitRedisArgs(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";")))
	if err != nil {
		return err
	}
	need, err := checkKafka(args)
	if err != nil {
		return err
	}
	if err := c.require(ctx, need); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()

	switch strings.ToUpper(args[0]) {
	case "TOPICS":
		return c.kafkaTopics(qctx, db)
	case "PRODUCE":
		topic := args[1]
		key, value := "", args[2]
		if len(args) == 4 {
			key, value = args[2], args[3]
		}
		return c.kafkaProduce(qctx, db, topic, key, value)
	case "CONSUME":
		topic := args[1]
		partition := 0
		countArg := args[2]
		if len(args) == 4 {
			partition, _ = strconv.Atoi(args[2])
			countArg = args[3]
		}
		count, _ := strconv.ParseInt(countArg, 10, 64)
		return c.kafkaConsume(qctx, db, topic, partition, int(count))
	default:
		return newErr(1064, "42000", "unknown kafka command '%s'", args[0])
	}
}

func (c *conn) kafkaTopics(ctx context.Context, db *app.Database) error {
	conn, err := db.Kafka.Dialer.DialContext(ctx, "tcp", db.Kafka.Brokers[0])
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	defer conn.Close()
	parts, err := conn.ReadPartitions()
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	seen := map[string]struct{}{}
	var names []string
	for _, p := range parts {
		if _, ok := seen[p.Topic]; ok {
			continue
		}
		seen[p.Topic] = struct{}{}
		names = append(names, p.Topic)
	}
	slices.Sort(names)
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		rows[i] = []sql.NullString{{String: name, Valid: true}}
	}
	return c.writeResultSet([]string{"topic"}, rows)
}

func (c *conn) kafkaProduce(ctx context.Context, db *app.Database, topic, key, value string) error {
	w := &kafka.Writer{
		Addr:         kafka.TCP(db.Kafka.Brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		Transport:    db.Kafka.Transport,
		RequiredAcks: kafka.RequireOne,
		BatchSize:    1,
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,
	}
	defer w.Close()
	msg := kafka.Message{Value: []byte(value)}
	if key != "" {
		msg.Key = []byte(key)
	}
	var written kafka.Message
	w.Completion = func(messages []kafka.Message, err error) {
		if err == nil && len(messages) > 0 {
			written = messages[0]
		}
	}
	if err := w.WriteMessages(ctx, msg); err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	return c.writeResultSet([]string{"topic", "partition", "offset"}, [][]sql.NullString{{
		{String: topic, Valid: true},
		{String: strconv.Itoa(written.Partition), Valid: true},
		{String: strconv.FormatInt(written.Offset, 10), Valid: true},
	}})
}

func (c *conn) kafkaConsume(ctx context.Context, db *app.Database, topic string, partition, count int) error {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     db.Kafka.Brokers,
		Topic:       topic,
		Partition:   partition,
		MinBytes:    1,
		MaxBytes:    10e6,
		Dialer:      db.Kafka.Dialer,
		StartOffset: kafka.FirstOffset,
		MaxWait:     time.Second,
	})
	defer r.Close()

	rows := make([][]sql.NullString, 0, count)
	for i := 0; i < count; i++ {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			if len(rows) > 0 && (err == context.DeadlineExceeded || err == context.Canceled) {
				break
			}
			// 分区无更多消息时 kafka-go 可能返回 EOF 类错误；已读到的仍然返回
			if len(rows) > 0 {
				break
			}
			return newErr(1105, "HY000", "%s", err.Error())
		}
		row := []sql.NullString{
			{String: topic, Valid: true},
			{String: strconv.Itoa(msg.Partition), Valid: true},
			{String: strconv.FormatInt(msg.Offset, 10), Valid: true},
			{String: string(msg.Key), Valid: msg.Key != nil},
			{String: string(msg.Value), Valid: true},
		}
		rows = append(rows, row)
	}
	return c.writeResultSet([]string{"topic", "partition", "offset", "key", "value"}, rows)
}

// showKafkaTopics 处理 kafka 库的 SHOW [FULL] TABLES：topic 当作表。
func (c *conn) showKafkaTopics(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	conn, err := db.Kafka.Dialer.DialContext(qctx, "tcp", db.Kafka.Brokers[0])
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	defer conn.Close()
	parts, err := conn.ReadPartitions()
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	seen := map[string]struct{}{}
	var names []string
	for _, p := range parts {
		if _, ok := seen[p.Topic]; ok {
			continue
		}
		seen[p.Topic] = struct{}{}
		names = append(names, p.Topic)
	}
	slices.Sort(names)
	if hasLike {
		re := likeRegexp(like)
		filtered := names[:0]
		for _, name := range names {
			if re.MatchString(name) {
				filtered = append(filtered, name)
			}
		}
		names = filtered
	}
	if status {
		rows := make([][]sql.NullString, len(names))
		for i, name := range names {
			row := make([]sql.NullString, len(tableStatusCols))
			row[0] = sql.NullString{String: name, Valid: true}
			row[1] = sql.NullString{String: "Kafka", Valid: true}
			rows[i] = row
		}
		return c.writeResultSet(tableStatusCols, rows)
	}
	col := "Tables_in_" + db.Name
	if hasLike {
		col += " (" + like + ")"
	}
	cols := []string{col}
	if full {
		cols = append(cols, "Table_type")
	}
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		row := []sql.NullString{{String: name, Valid: true}}
		if full {
			row = append(row, sql.NullString{String: "BASE TABLE", Valid: true})
		}
		rows[i] = row
	}
	return c.writeResultSet(cols, rows)
}
