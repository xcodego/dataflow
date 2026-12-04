package server

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	amqp "github.com/rabbitmq/amqp091-go"
)

// checkRabbit 校验 rabbitmq 命令参数与权限。命令按空白切分（与 redis / kafka 相同，复用 splitRedisArgs）。
//
//	QUEUES
//	PUBLISH queue value
//	PUBLISH exchange routing_key value
//	CONSUME queue count
func checkRabbit(args []string) (perm, error) {
	if len(args) == 0 {
		return perm{}, newErr(1065, "42000", "Query was empty")
	}
	cmd := strings.ToUpper(args[0])
	if _, sqlKw := sqlStmts[cmd]; sqlKw {
		return perm{}, newErr(1064, "42000", "SQL statement '%s' cannot be sent to rabbitmq database", args[0])
	}
	switch cmd {
	case "QUEUES":
		if len(args) != 1 {
			return perm{}, newErr(1064, "42000", "QUEUES takes no arguments")
		}
		return permRead, nil
	case "PUBLISH":
		if len(args) != 3 && len(args) != 4 {
			return perm{}, newErr(1064, "42000", "PUBLISH queue value | PUBLISH exchange routing_key value")
		}
		if args[1] == "" {
			return perm{}, newErr(1064, "42000", "PUBLISH queue/exchange must not be empty")
		}
		return permWrite, nil
	case "CONSUME":
		if len(args) != 3 {
			return perm{}, newErr(1064, "42000", "CONSUME queue count")
		}
		if args[1] == "" {
			return perm{}, newErr(1064, "42000", "CONSUME queue must not be empty")
		}
		n, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil || n < 1 {
			return perm{}, newErr(1064, "42000", "CONSUME count must be a positive integer")
		}
		if n > maxLimit.cur.Load() {
			return perm{}, newErr(1105, "HY000", "CONSUME count %d exceeds the maximum allowed %d (max_query_limit)", n, maxLimit.cur.Load())
		}
		return permRead, nil
	default:
		return perm{}, newErr(1064, "42000", "unknown rabbitmq command '%s', supported: QUEUES, PUBLISH, CONSUME", args[0])
	}
}

// forwardRabbit 把命令转发给 rabbitmq 类型的外部库。
func (c *conn) forwardRabbit(ctx context.Context, db *app.Database, text string) error {
	args, err := splitRedisArgs(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";")))
	if err != nil {
		return err
	}
	need, err := checkRabbit(args)
	if err != nil {
		return err
	}
	if err := c.require(ctx, need); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()

	switch strings.ToUpper(args[0]) {
	case "QUEUES":
		return c.rabbitQueues(qctx, db)
	case "PUBLISH":
		if len(args) == 3 {
			return c.rabbitPublish(qctx, db, "", args[1], args[2])
		}
		return c.rabbitPublish(qctx, db, args[1], args[2], args[3])
	case "CONSUME":
		count, _ := strconv.ParseInt(args[2], 10, 64)
		return c.rabbitConsume(qctx, db, args[1], int(count))
	default:
		return newErr(1064, "42000", "unknown rabbitmq command '%s'", args[0])
	}
}

func (c *conn) rabbitQueues(ctx context.Context, db *app.Database) error {
	names, err := db.Rabbit.ListQueues(ctx)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	slices.Sort(names)
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		rows[i] = []sql.NullString{{String: name, Valid: true}}
	}
	return c.writeResultSet([]string{"queue"}, rows)
}

func (c *conn) rabbitPublish(ctx context.Context, db *app.Database, exchange, key, value string) error {
	ch, err := db.Rabbit.Channel(ctx)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	defer ch.Close()
	if err := ch.PublishWithContext(ctx, exchange, key, false, false, amqp.Publishing{
		ContentType:  "text/plain",
		Body:         []byte(value),
		DeliveryMode: amqp.Transient,
		Timestamp:    time.Now(),
	}); err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	return c.writeResultSet([]string{"exchange", "routing_key"}, [][]sql.NullString{{
		{String: exchange, Valid: true},
		{String: key, Valid: true},
	}})
}

func (c *conn) rabbitConsume(ctx context.Context, db *app.Database, queue string, count int) error {
	ch, err := db.Rabbit.Channel(ctx)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	defer ch.Close()

	rows := make([][]sql.NullString, 0, count)
	for i := 0; i < count; i++ {
		if err := ctx.Err(); err != nil {
			if len(rows) > 0 {
				break
			}
			return newErr(1105, "HY000", "%s", err.Error())
		}
		msg, ok, err := ch.Get(queue, true) // auto-ack，非阻塞
		if err != nil {
			if len(rows) > 0 {
				break
			}
			return newErr(1105, "HY000", "%s", err.Error())
		}
		if !ok {
			break
		}
		rows = append(rows, []sql.NullString{
			{String: queue, Valid: true},
			{String: msg.Exchange, Valid: true},
			{String: msg.RoutingKey, Valid: true},
			{String: strconv.FormatUint(msg.DeliveryTag, 10), Valid: true},
			{String: string(msg.Body), Valid: true},
		})
	}
	return c.writeResultSet([]string{"queue", "exchange", "routing_key", "delivery_tag", "body"}, rows)
}

// showRabbitQueues 处理 rabbitmq 库的 SHOW [FULL] TABLES：queue 当作表。
func (c *conn) showRabbitQueues(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	names, err := db.Rabbit.ListQueues(qctx)
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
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
			row[1] = sql.NullString{String: "RabbitMQ", Valid: true}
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
