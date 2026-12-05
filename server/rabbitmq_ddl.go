package server

import (
	"context"
	"strings"

	"dataflow/app"
)

// rabbitExchangeOpts 是 CREATE EXCHANGE 的选项。
type rabbitExchangeOpts struct {
	kind       string // direct / topic / fanout / headers
	durable    bool
	autoDelete bool
	internal   bool
	seen       map[string]struct{}
}

// rabbitQueueOpts 是 CREATE QUEUE|TABLE 的选项。
type rabbitQueueOpts struct {
	durable     bool
	autoDelete  bool
	exchange    string // 非空时创建后绑定到该交换机
	routingKey  string
	hasExchange bool
	seen        map[string]struct{}
}

// forwardRabbitDDL 处理 rabbitmq 库上的 CREATE / DROP EXCHANGE、CREATE / DROP QUEUE|TABLE，
// 以及 ALTER QUEUE|TABLE BIND|UNBIND EXCHANGE。
func (c *conn) forwardRabbitDDL(ctx context.Context, db *app.Database, toks []token) error {
	p := &parser{toks: toks}
	switch {
	case p.kw("CREATE"):
		switch {
		case p.kw("EXCHANGE"):
			return c.createRabbitExchange(ctx, db, p)
		case p.kw("QUEUE", "TABLE"):
			return c.createRabbitQueue(ctx, db, p)
		default:
			return newErr(1105, "HY000", "only CREATE EXCHANGE or CREATE QUEUE|TABLE is supported on rabbitmq")
		}
	case p.kw("DROP"):
		switch {
		case p.kw("EXCHANGE"):
			return c.dropRabbitExchange(ctx, db, p)
		case p.kw("QUEUE", "TABLE"):
			return c.dropRabbitQueue(ctx, db, p)
		default:
			return newErr(1105, "HY000", "only DROP EXCHANGE or DROP QUEUE|TABLE is supported on rabbitmq")
		}
	case p.kw("ALTER"):
		if !p.kw("QUEUE", "TABLE") {
			return newErr(1105, "HY000", "only ALTER QUEUE|TABLE is supported on rabbitmq")
		}
		return c.alterRabbitQueue(ctx, db, p)
	default:
		return newErr(1064, "42000", "unknown rabbitmq DDL")
	}
}

// rabbitObjectName 读对象名：支持 a.b.c（点是名字一部分，不是库限定）。
func rabbitObjectName(p *parser) (string, error) {
	t := p.next()
	if !isIdentToken(t) || t.text == "" {
		return "", syntaxErr(t.text)
	}
	name := t.text
	for p.sym(".") {
		t = p.next()
		if !isIdentToken(t) || t.text == "" {
			return "", syntaxErr(t.text)
		}
		name += "." + t.text
	}
	return name, nil
}

// rabbitExchangeName 读交换机名；禁止预置交换机（"" / amq.*）。
func rabbitExchangeName(p *parser) (string, error) {
	name, err := rabbitObjectName(p)
	if err != nil {
		return "", err
	}
	if app.IsBuiltinExchange(name) {
		return "", newErr(1105, "HY000", "reserved exchange '%s' is not allowed", name)
	}
	return name, nil
}

// rabbitQueueName 读队列名（QUEUE 与 TABLE 等价）。
func rabbitQueueName(p *parser) (string, error) {
	return rabbitObjectName(p)
}

// parseRabbitExchangeOpts 解析 WITH (type = '...', durable = ..., ...)。type 必填。
func parseRabbitExchangeOpts(p *parser) (*rabbitExchangeOpts, error) {
	if !p.sym("(") {
		return nil, syntaxErr(p.peek().text)
	}
	if p.sym(")") {
		return nil, newErr(1105, "HY000", "option list must not be empty")
	}
	opts := &rabbitExchangeOpts{
		durable: true, // 与常见默认一致
		seen:    map[string]struct{}{},
	}
	for {
		k := p.next()
		if k.kind != 'w' && k.kind != 'i' || !p.sym("=") {
			return nil, syntaxErr(k.text)
		}
		val, err := kafkaOptValue(p)
		if err != nil {
			return nil, err
		}
		key := strings.ToLower(k.text)
		if _, dup := opts.seen[key]; dup {
			return nil, newErr(1105, "HY000", "duplicate option '%s'", k.text)
		}
		opts.seen[key] = struct{}{}
		switch key {
		case "type":
			t := strings.ToLower(val)
			switch t {
			case "direct", "topic", "fanout", "headers":
				opts.kind = t
			default:
				return nil, newErr(1105, "HY000", "invalid type '%s', must be direct, topic, fanout or headers", val)
			}
		case "durable", "auto_delete", "internal":
			b, ok := app.ParseBoolOption(val)
			if !ok {
				return nil, newErr(1105, "HY000", "invalid %s '%s', must be on/off (or true/false)", key, val)
			}
			switch key {
			case "durable":
				opts.durable = b
			case "auto_delete":
				opts.autoDelete = b
			case "internal":
				opts.internal = b
			}
		default:
			return nil, newErr(1105, "HY000", "unknown option '%s'", k.text)
		}
		if p.sym(")") {
			break
		}
		if !p.sym(",") {
			return nil, syntaxErr(p.peek().text)
		}
	}
	if _, ok := opts.seen["type"]; !ok {
		return nil, newErr(1105, "HY000", "option 'type' is required")
	}
	return opts, nil
}

// parseRabbitQueueOpts 解析 WITH (durable / auto_delete / exchange / routing_key)。
// 缺省：durable=true；routing_key 仅在指定 exchange 时有意义，缺省为 ""。
func parseRabbitQueueOpts(p *parser) (*rabbitQueueOpts, error) {
	if !p.sym("(") {
		return nil, syntaxErr(p.peek().text)
	}
	opts := &rabbitQueueOpts{
		durable: true,
		seen:    map[string]struct{}{},
	}
	if p.sym(")") {
		return opts, nil
	}
	for {
		k := p.next()
		if k.kind != 'w' && k.kind != 'i' || !p.sym("=") {
			return nil, syntaxErr(k.text)
		}
		val, err := kafkaOptValue(p)
		if err != nil {
			return nil, err
		}
		key := strings.ToLower(k.text)
		if _, dup := opts.seen[key]; dup {
			return nil, newErr(1105, "HY000", "duplicate option '%s'", k.text)
		}
		opts.seen[key] = struct{}{}
		switch key {
		case "durable", "auto_delete":
			b, ok := app.ParseBoolOption(val)
			if !ok {
				return nil, newErr(1105, "HY000", "invalid %s '%s', must be on/off (or true/false)", key, val)
			}
			if key == "durable" {
				opts.durable = b
			} else {
				opts.autoDelete = b
			}
		case "exchange":
			if val == "" {
				return nil, newErr(1105, "HY000", "exchange must not be empty")
			}
			opts.exchange = val
			opts.hasExchange = true
		case "routing_key":
			opts.routingKey = val
		default:
			return nil, newErr(1105, "HY000", "unknown option '%s'", k.text)
		}
		if p.sym(")") {
			break
		}
		if !p.sym(",") {
			return nil, syntaxErr(p.peek().text)
		}
	}
	if _, hasRK := opts.seen["routing_key"]; hasRK && !opts.hasExchange {
		return nil, newErr(1105, "HY000", "option 'routing_key' requires 'exchange'")
	}
	return opts, nil
}

// createRabbitExchange 执行 CREATE EXCHANGE [IF NOT EXISTS] name WITH (type = ..., ...)（EXCHANGE 已消费）。
func (c *conn) createRabbitExchange(ctx context.Context, db *app.Database, p *parser) error {
	ifNotExists := false
	if p.kw("IF") {
		if !p.kw("NOT") || !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifNotExists = true
	}
	name, err := rabbitExchangeName(p)
	if err != nil {
		return err
	}
	if !p.kw("WITH") {
		return newErr(1105, "HY000", "CREATE EXCHANGE requires WITH (type = ...)")
	}
	opts, err := parseRabbitExchangeOpts(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	ex, err := db.Rabbit.GetExchange(qctx, name)
	if err != nil {
		return newErr(1105, "HY000", "create exchange on database '%s': %s", db.Name, err.Error())
	}
	if ex != nil {
		if ifNotExists {
			return c.writeOK(0)
		}
		return newErr(1050, "42S01", "Exchange '%s.%s' already exists", db.Name, name)
	}
	if err := db.Rabbit.DeclareExchange(qctx, name, opts.kind, opts.durable, opts.autoDelete, opts.internal); err != nil {
		return newErr(1105, "HY000", "create exchange on database '%s': %s", db.Name, err.Error())
	}
	return c.writeOK(0)
}

// createRabbitQueue 执行 CREATE QUEUE|TABLE [IF NOT EXISTS] name [WITH (...)]（QUEUE|TABLE 已消费）。
func (c *conn) createRabbitQueue(ctx context.Context, db *app.Database, p *parser) error {
	ifNotExists := false
	if p.kw("IF") {
		if !p.kw("NOT") || !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifNotExists = true
	}
	name, err := rabbitQueueName(p)
	if err != nil {
		return err
	}
	opts := &rabbitQueueOpts{durable: true}
	if p.kw("WITH") {
		opts, err = parseRabbitQueueOpts(p)
		if err != nil {
			return err
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	exists, err := db.Rabbit.QueueExists(qctx, name)
	if err != nil {
		return newErr(1105, "HY000", "create queue on database '%s': %s", db.Name, err.Error())
	}
	if exists {
		if ifNotExists {
			return c.writeOK(0)
		}
		return newErr(1050, "42S01", "Table '%s.%s' already exists", db.Name, name)
	}
	if opts.hasExchange {
		ex, err := db.Rabbit.GetExchange(qctx, opts.exchange)
		if err != nil {
			return newErr(1105, "HY000", "create queue on database '%s': %s", db.Name, err.Error())
		}
		if ex == nil {
			return newErr(1146, "42S02", "Exchange '%s.%s' doesn't exist", db.Name, opts.exchange)
		}
	}
	if err := db.Rabbit.DeclareQueue(qctx, name, opts.durable, opts.autoDelete); err != nil {
		return newErr(1105, "HY000", "create queue on database '%s': %s", db.Name, err.Error())
	}
	if opts.hasExchange {
		if err := db.Rabbit.BindQueue(qctx, name, opts.exchange, opts.routingKey); err != nil {
			_ = db.Rabbit.DropQueue(qctx, name)
			return newErr(1105, "HY000", "bind queue on database '%s': %s", db.Name, err.Error())
		}
	}
	return c.writeOK(0)
}

// dropRabbitExchange 执行 DROP EXCHANGE [IF EXISTS] name（EXCHANGE 已消费）。
// 删除前经 Management API 解绑所有绑定到该交换机的 queue。
func (c *conn) dropRabbitExchange(ctx context.Context, db *app.Database, p *parser) error {
	ifExists := false
	if p.kw("IF") {
		if !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifExists = true
	}
	name, err := rabbitExchangeName(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	ex, err := db.Rabbit.GetExchange(qctx, name)
	if err != nil {
		return newErr(1105, "HY000", "drop exchange on database '%s': %s", db.Name, err.Error())
	}
	if ex == nil {
		if ifExists {
			return c.writeOK(0)
		}
		return newErr(1146, "42S02", "Exchange '%s.%s' doesn't exist", db.Name, name)
	}
	if err := db.Rabbit.DropExchange(qctx, name); err != nil {
		return newErr(1105, "HY000", "drop exchange on database '%s': %s", db.Name, err.Error())
	}
	return c.writeOK(0)
}

// parseRabbitRoutingKeyOpts 解析可选 WITH (routing_key = '...')；缺省 routingKey=""、hasKey=false。
func parseRabbitRoutingKeyOpts(p *parser) (routingKey string, hasKey bool, err error) {
	if !p.kw("WITH") {
		return "", false, nil
	}
	if !p.sym("(") {
		return "", false, syntaxErr(p.peek().text)
	}
	if p.sym(")") {
		return "", false, newErr(1105, "HY000", "option list must not be empty")
	}
	seen := map[string]struct{}{}
	for {
		k := p.next()
		if k.kind != 'w' && k.kind != 'i' || !p.sym("=") {
			return "", false, syntaxErr(k.text)
		}
		val, err := kafkaOptValue(p)
		if err != nil {
			return "", false, err
		}
		key := strings.ToLower(k.text)
		if _, dup := seen[key]; dup {
			return "", false, newErr(1105, "HY000", "duplicate option '%s'", k.text)
		}
		seen[key] = struct{}{}
		switch key {
		case "routing_key":
			routingKey, hasKey = val, true
		default:
			return "", false, newErr(1105, "HY000", "unknown option '%s'", k.text)
		}
		if p.sym(")") {
			break
		}
		if !p.sym(",") {
			return "", false, syntaxErr(p.peek().text)
		}
	}
	if !hasKey {
		return "", false, newErr(1105, "HY000", "option 'routing_key' is required")
	}
	return routingKey, true, nil
}

// alterRabbitQueue 执行 ALTER QUEUE|TABLE name BIND|UNBIND EXCHANGE exchange [WITH (routing_key = ...)]。
// QUEUE|TABLE 已消费。BIND 时 routing_key 缺省为 ""；UNBIND 省略 routing_key 时解绑该交换机上的全部绑定。
// 允许绑定到 amq.* 预置交换机（不能绑到默认空名交换机）。
func (c *conn) alterRabbitQueue(ctx context.Context, db *app.Database, p *parser) error {
	queue, err := rabbitQueueName(p)
	if err != nil {
		return err
	}
	bind := false
	switch {
	case p.kw("BIND"):
		bind = true
	case p.kw("UNBIND"):
		bind = false
	default:
		return newErr(1105, "HY000", "ALTER QUEUE|TABLE requires BIND EXCHANGE or UNBIND EXCHANGE")
	}
	if !p.kw("EXCHANGE") {
		return syntaxErr(p.peek().text)
	}
	exchange, err := rabbitObjectName(p)
	if err != nil {
		return err
	}
	if exchange == "" {
		return newErr(1105, "HY000", "default exchange cannot be bound")
	}
	routingKey, hasKey, err := parseRabbitRoutingKeyOpts(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	exists, err := db.Rabbit.QueueExists(qctx, queue)
	if err != nil {
		return newErr(1105, "HY000", "alter queue on database '%s': %s", db.Name, err.Error())
	}
	if !exists {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, queue)
	}
	ex, err := db.Rabbit.GetExchange(qctx, exchange)
	if err != nil {
		return newErr(1105, "HY000", "alter queue on database '%s': %s", db.Name, err.Error())
	}
	if ex == nil {
		return newErr(1146, "42S02", "Exchange '%s.%s' doesn't exist", db.Name, exchange)
	}

	if bind {
		if err := db.Rabbit.BindQueue(qctx, queue, exchange, routingKey); err != nil {
			return newErr(1105, "HY000", "bind queue on database '%s': %s", db.Name, err.Error())
		}
		return c.writeOK(0)
	}
	if hasKey {
		if err := db.Rabbit.UnbindQueueKey(qctx, queue, exchange, routingKey); err != nil {
			return newErr(1105, "HY000", "unbind queue on database '%s': %s", db.Name, err.Error())
		}
	} else if err := db.Rabbit.UnbindAllQueueFromExchange(qctx, queue, exchange); err != nil {
		return newErr(1105, "HY000", "unbind queue on database '%s': %s", db.Name, err.Error())
	}
	return c.writeOK(0)
}

// dropRabbitQueue 执行 DROP QUEUE|TABLE [IF EXISTS] name（QUEUE|TABLE 已消费）。
func (c *conn) dropRabbitQueue(ctx context.Context, db *app.Database, p *parser) error {
	ifExists := false
	if p.kw("IF") {
		if !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifExists = true
	}
	name, err := rabbitQueueName(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	exists, err := db.Rabbit.QueueExists(qctx, name)
	if err != nil {
		return newErr(1105, "HY000", "drop queue on database '%s': %s", db.Name, err.Error())
	}
	if !exists {
		if ifExists {
			return c.writeOK(0)
		}
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, name)
	}
	if err := db.Rabbit.DropQueue(qctx, name); err != nil {
		return newErr(1105, "HY000", "drop queue on database '%s': %s", db.Name, err.Error())
	}
	return c.writeOK(0)
}
