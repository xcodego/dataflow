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
//	EXCHANGES
//	PUBLISH queue value
//	PUBLISH exchange routing_key value
//	CONSUME queue count [ACK]
//	DELETE queue count
//
// DELETE 虽与 SQL 同名，但形式为 DELETE queue count 时按原生命令处理（与 redis 的 SELECT index 类似）。
func checkRabbit(args []string) (perm, error) {
	if len(args) == 0 {
		return perm{}, newErr(1065, "42000", "Query was empty")
	}
	cmd := strings.ToUpper(args[0])
	if cmd != "DELETE" {
		if _, sqlKw := sqlStmts[cmd]; sqlKw {
			return perm{}, newErr(1064, "42000", "SQL statement '%s' cannot be sent to rabbitmq database", args[0])
		}
	}
	switch cmd {
	case "QUEUES":
		if len(args) != 1 {
			return perm{}, newErr(1064, "42000", "QUEUES takes no arguments")
		}
		return permRead, nil
	case "EXCHANGES":
		if len(args) != 1 {
			return perm{}, newErr(1064, "42000", "EXCHANGES takes no arguments")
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
		if len(args) != 3 && len(args) != 4 {
			return perm{}, newErr(1064, "42000", "CONSUME queue count [ACK]")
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
		if len(args) == 4 && !strings.EqualFold(args[3], "ACK") {
			return perm{}, newErr(1064, "42000", "CONSUME queue count [ACK]")
		}
		return permRead, nil
	case "DELETE":
		if len(args) != 3 {
			return perm{}, newErr(1064, "42000", "DELETE queue count")
		}
		if args[1] == "" {
			return perm{}, newErr(1064, "42000", "DELETE queue must not be empty")
		}
		n, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil || n < 1 {
			return perm{}, newErr(1064, "42000", "DELETE count must be a positive integer")
		}
		if n > maxLimit.cur.Load() {
			return perm{}, newErr(1105, "HY000", "DELETE count %d exceeds the maximum allowed %d (max_query_limit)", n, maxLimit.cur.Load())
		}
		return permWrite, nil
	default:
		return perm{}, newErr(1064, "42000", "unknown rabbitmq command '%s', supported: QUEUES, EXCHANGES, PUBLISH, CONSUME, DELETE", args[0])
	}
}

// forwardRabbit 把命令转发给 rabbitmq 类型的外部库。
// CREATE / DROP / ALTER / INSERT / SELECT 走 SQL 词法；其余为原生命令（QUEUES / EXCHANGES / PUBLISH / CONSUME / DELETE）。
func (c *conn) forwardRabbit(ctx context.Context, db *app.Database, text string, toks []token, lexErr error) error {
	if len(toks) > 0 && toks[0].kind == 'w' {
		switch strings.ToUpper(toks[0].text) {
		case "CREATE", "DROP", "ALTER":
			if lexErr != nil {
				return lexErr
			}
			return c.forwardRabbitDDL(ctx, db, toks)
		case "INSERT":
			if lexErr != nil {
				return lexErr
			}
			p := &parser{toks: toks}
			if !p.kw("INSERT") {
				return newErr(1064, "42000", "expected INSERT")
			}
			return c.insertRabbit(ctx, db, p)
		case "SELECT":
			if lexErr != nil {
				return lexErr
			}
			p := &parser{toks: toks}
			if !p.kw("SELECT") {
				return newErr(1064, "42000", "expected SELECT")
			}
			return c.selectRabbit(ctx, db, p)
		}
	}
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
	case "EXCHANGES":
		return c.rabbitExchanges(qctx, db, "", false)
	case "PUBLISH":
		if len(args) == 3 {
			return c.rabbitPublish(qctx, db, "", args[1], args[2])
		}
		return c.rabbitPublish(qctx, db, args[1], args[2], args[3])
	case "CONSUME":
		count, _ := strconv.ParseInt(args[2], 10, 64)
		ack := len(args) == 4 // 已由 checkRabbit 校验为 ACK
		return c.rabbitConsume(qctx, db, args[1], int(count), ack)
	case "DELETE":
		count, _ := strconv.ParseInt(args[2], 10, 64)
		return c.rabbitDelete(qctx, db, args[1], int(count))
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

// rabbitExchangeCols 是 EXCHANGES / SHOW EXCHANGES 的列。
var rabbitExchangeCols = []string{"exchange", "type", "durable", "auto_delete", "internal"}

func (c *conn) rabbitExchanges(ctx context.Context, db *app.Database, like string, hasLike bool) error {
	items, err := db.Rabbit.ListExchanges(ctx)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	slices.SortFunc(items, func(a, b app.RabbitExchange) int {
		return strings.Compare(a.Name, b.Name)
	})
	if hasLike {
		re := likeRegexp(like)
		filtered := items[:0]
		for _, it := range items {
			if re.MatchString(it.Name) {
				filtered = append(filtered, it)
			}
		}
		items = filtered
	}
	rows := make([][]sql.NullString, len(items))
	for i, it := range items {
		rows[i] = []sql.NullString{
			{String: it.Name, Valid: true},
			{String: it.Type, Valid: true},
			{String: strconv.FormatBool(it.Durable), Valid: true},
			{String: strconv.FormatBool(it.AutoDelete), Valid: true},
			{String: strconv.FormatBool(it.Internal), Valid: true},
		}
	}
	return c.writeResultSet(rabbitExchangeCols, rows)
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

func (c *conn) rabbitConsume(ctx context.Context, db *app.Database, queue string, count int, ack bool) error {
	msgs, err := db.Rabbit.ConsumeQueue(ctx, queue, count, ack)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	rows := make([][]sql.NullString, len(msgs))
	for i, msg := range msgs {
		rows[i] = []sql.NullString{
			{String: queue, Valid: true},
			{String: msg.Exchange, Valid: true},
			{String: msg.RoutingKey, Valid: true},
			{String: strconv.FormatUint(msg.DeliveryTag, 10), Valid: true},
			{String: string(msg.Body), Valid: true},
		}
	}
	return c.writeResultSet([]string{"queue", "exchange", "routing_key", "delivery_tag", "body"}, rows)
}

// rabbitDelete 从队头消费并 ack 至多 count 条，返回影响行数（实际消费条数；不足则更少）。
func (c *conn) rabbitDelete(ctx context.Context, db *app.Database, queue string, count int) error {
	exists, err := db.Rabbit.QueueExists(ctx, queue)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	if !exists {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, queue)
	}
	msgs, err := db.Rabbit.ConsumeQueue(ctx, queue, count, true)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	return c.writeOK(uint64(len(msgs)))
}

// showRabbitExchanges 处理 rabbitmq 库的 SHOW EXCHANGES [FROM|IN db] [LIKE 'pattern']。
func (c *conn) showRabbitExchanges(ctx context.Context, p *parser, defaultDB string) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	name := defaultDB
	if name == "" {
		name = c.db
	}
	if p.kw("FROM", "IN") {
		t := p.next()
		if t.kind != 'w' && t.kind != 'i' || t.text == "" {
			return syntaxErr(t.text)
		}
		name = t.text
	}
	like, hasLike := "", false
	if p.kw("LIKE") {
		t := p.next()
		if t.kind != 's' {
			return syntaxErr(t.text)
		}
		like, hasLike = t.text, true
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if name == "" {
		return newErr(1046, "3D000", "No database selected")
	}
	db := app.GetDatabase(strings.ToLower(name))
	if db == nil {
		return newErr(1049, "42000", "Unknown database '%s'", name)
	}
	if db.Rabbit == nil {
		return newErr(1105, "HY000", "SHOW EXCHANGES is only supported on rabbitmq")
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	return c.rabbitExchanges(qctx, db, like, hasLike)
}

// rabbitQueueStatusCols 是 SHOW TABLES / SHOW TABLE STATUS（不带表名）的列。
var rabbitQueueStatusCols = []string{
	"queue", "messages", "messages_ready", "messages_unacked",
	"consumers", "state", "durable", "auto_delete", "exclusive", "memory",
}

// rabbitQueueBindingCols 是 SHOW TABLE STATUS queue 的列：队列状态 + 绑定的交换机（按绑定展开）。
var rabbitQueueBindingCols = []string{
	"exchange", "routing_key",
	"messages", "messages_ready", "messages_unacked",
	"consumers", "state", "durable", "auto_delete", "exclusive", "memory",
}

func rabbitQueueStatCells(q app.RabbitQueue) []sql.NullString {
	return []sql.NullString{
		{String: strconv.FormatInt(q.Messages, 10), Valid: true},
		{String: strconv.FormatInt(q.MessagesReady, 10), Valid: true},
		{String: strconv.FormatInt(q.MessagesUnacked, 10), Valid: true},
		{String: strconv.FormatInt(q.Consumers, 10), Valid: true},
		{String: q.State, Valid: true},
		{String: strconv.FormatBool(q.Durable), Valid: true},
		{String: strconv.FormatBool(q.AutoDelete), Valid: true},
		{String: strconv.FormatBool(q.Exclusive), Valid: true},
		{String: strconv.FormatInt(q.Memory, 10), Valid: true},
	}
}

// showRabbitQueueBindings 实现 SHOW TABLE STATUS queue：队列统计 + 各 exchange 绑定（无绑定仍返回一行统计）。
func (c *conn) showRabbitQueueBindings(ctx context.Context, db *app.Database, queue string) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	q, err := db.Rabbit.GetQueue(qctx, queue)
	if err != nil {
		return newErr(1105, "HY000", "show table status on database '%s': %s", db.Name, err.Error())
	}
	if q == nil {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, queue)
	}
	bindings, err := db.Rabbit.ListQueueBindings(qctx, queue)
	if err != nil {
		return newErr(1105, "HY000", "show table status on database '%s': %s", db.Name, err.Error())
	}
	slices.SortFunc(bindings, func(a, b app.RabbitBinding) int {
		if c := strings.Compare(a.Source, b.Source); c != 0 {
			return c
		}
		return strings.Compare(a.RoutingKey, b.RoutingKey)
	})
	stats := rabbitQueueStatCells(*q)
	rows := make([][]sql.NullString, 0, len(bindings)+1)
	for _, b := range bindings {
		// 跳过默认交换机上的隐式绑定（source 为空）
		if b.Source == "" {
			continue
		}
		row := make([]sql.NullString, 0, len(rabbitQueueBindingCols))
		row = append(row,
			sql.NullString{String: b.Source, Valid: true},
			sql.NullString{String: b.RoutingKey, Valid: true},
		)
		row = append(row, stats...)
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		row := make([]sql.NullString, 0, len(rabbitQueueBindingCols))
		row = append(row, sql.NullString{}, sql.NullString{}) // exchange / routing_key 为空
		row = append(row, stats...)
		rows = append(rows, row)
	}
	return c.writeResultSet(rabbitQueueBindingCols, rows)
}

// showRabbitQueues 处理 rabbitmq 库的 SHOW [FULL] TABLES / SHOW TABLE STATUS：queue 当作表。
func (c *conn) showRabbitQueues(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if status {
		items, err := db.Rabbit.ListQueueDetails(qctx)
		if err != nil {
			return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
		}
		slices.SortFunc(items, func(a, b app.RabbitQueue) int {
			return strings.Compare(a.Name, b.Name)
		})
		if hasLike {
			re := likeRegexp(like)
			filtered := items[:0]
			for _, it := range items {
				if re.MatchString(it.Name) {
					filtered = append(filtered, it)
				}
			}
			items = filtered
		}
		rows := make([][]sql.NullString, len(items))
		for i, it := range items {
			row := []sql.NullString{{String: it.Name, Valid: true}}
			row = append(row, rabbitQueueStatCells(it)...)
			rows[i] = row
		}
		return c.writeResultSet(rabbitQueueStatusCols, rows)
	}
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
