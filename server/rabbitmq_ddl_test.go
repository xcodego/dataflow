package server

import (
	"strings"
	"testing"
)

func parseRabbitDDL(t *testing.T, sql string) (*parser, error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		return nil, err
	}
	for len(toks) > 0 && toks[len(toks)-1].kind == 'y' && toks[len(toks)-1].text == ";" {
		toks = toks[:len(toks)-1]
	}
	return &parser{toks: toks}, nil
}

func TestParseRabbitCreateExchange(t *testing.T) {
	ok := []struct {
		sql        string
		name       string
		ifNotExist bool
		kind       string
		durable    bool
		autoDelete bool
		internal   bool
	}{
		{"CREATE EXCHANGE ev WITH (type = 'topic')", "ev", false, "topic", true, false, false},
		{"CREATE EXCHANGE IF NOT EXISTS `my-ex` WITH (type = 'direct', durable = false)", "my-ex", true, "direct", false, false, false},
		{"create exchange x with (type=fanout, auto_delete=true, internal=on)", "x", false, "fanout", true, true, true},
		{"CREATE EXCHANGE h WITH (type = 'headers', durable = off, auto_delete = 1, internal = no)", "h", false, "headers", false, true, false},
		{"CREATE EXCHANGE orders.events WITH (type = 'topic')", "orders.events", false, "topic", true, false, false},
	}
	for _, tt := range ok {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			t.Fatalf("%q: tokenize: %v", tt.sql, err)
		}
		if !p.kw("CREATE") || !p.kw("EXCHANGE") {
			t.Fatalf("%q: expected CREATE EXCHANGE", tt.sql)
		}
		ifNotExists := false
		if p.kw("IF") {
			if !p.kw("NOT") || !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF NOT EXISTS", tt.sql)
			}
			ifNotExists = true
		}
		name, err := rabbitExchangeName(p)
		if err != nil || name != tt.name || ifNotExists != tt.ifNotExist {
			t.Fatalf("%q: name=%q ifNotExists=%v err=%v", tt.sql, name, ifNotExists, err)
		}
		if !p.kw("WITH") {
			t.Fatalf("%q: expected WITH", tt.sql)
		}
		opts, err := parseRabbitExchangeOpts(p)
		if err != nil || !p.done() {
			t.Fatalf("%q: opts err=%v done=%v", tt.sql, err, p.done())
		}
		if opts.kind != tt.kind || opts.durable != tt.durable || opts.autoDelete != tt.autoDelete || opts.internal != tt.internal {
			t.Errorf("%q: opts=%+v, want kind=%s durable=%v autoDelete=%v internal=%v",
				tt.sql, opts, tt.kind, tt.durable, tt.autoDelete, tt.internal)
		}
	}

	bad := []struct {
		sql      string
		wantCode uint16
	}{
		{"CREATE EXCHANGE", 1064},
		{"CREATE EXCHANGE IF EXISTS t WITH (type='direct')", 1064},
		{"CREATE TOPIC t WITH (type='direct')", 1105},
		{"CREATE EXCHANGE amq.direct WITH (type='direct')", 1105},
		{"CREATE EXCHANGE t", 1105},
		{"CREATE EXCHANGE t WITH ()", 1105},
		{"CREATE EXCHANGE t WITH (durable = true)", 1105},
		{"CREATE EXCHANGE t WITH (type = 'bogus')", 1105},
		{"CREATE EXCHANGE t WITH (type = 'direct', type = 'topic')", 1105},
		{"CREATE EXCHANGE t WITH (type = 'direct', unknown = 1)", 1105},
		{"CREATE EXCHANGE t WITH (type = 'direct') junk", 1064},
	}
	for _, tt := range bad {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			if errCode(err) != tt.wantCode {
				t.Errorf("%q: tokenize code=%d want %d", tt.sql, errCode(err), tt.wantCode)
			}
			continue
		}
		var got error
		if !p.kw("CREATE") {
			got = syntaxErr(p.peek().text)
		} else if !p.kw("EXCHANGE") {
			if p.kw("QUEUE", "TABLE") {
				got = newErr(1105, "HY000", "unexpected QUEUE in exchange test")
			} else {
				got = newErr(1105, "HY000", "only CREATE EXCHANGE or CREATE QUEUE|TABLE is supported on rabbitmq")
			}
		} else {
			if p.kw("IF") {
				if !p.kw("NOT") || !p.kw("EXISTS") {
					got = syntaxErr(p.peek().text)
				}
			}
			if got == nil {
				if _, got = rabbitExchangeName(p); got == nil {
					if !p.kw("WITH") {
						got = newErr(1105, "HY000", "CREATE EXCHANGE requires WITH (type = ...)")
					} else if _, got = parseRabbitExchangeOpts(p); got == nil && !p.done() {
						got = syntaxErr(p.peek().text)
					}
				}
			}
		}
		if code := errCode(got); code != tt.wantCode {
			t.Errorf("%q: code=%d (%v), want %d", tt.sql, code, got, tt.wantCode)
		}
	}
}

func TestParseRabbitCreateQueue(t *testing.T) {
	ok := []struct {
		sql         string
		name        string
		ifNotExist  bool
		durable     bool
		autoDelete  bool
		exchange    string
		routingKey  string
		hasExchange bool
	}{
		{"CREATE QUEUE q", "q", false, true, false, "", "", false},
		{"CREATE TABLE IF NOT EXISTS `my-q`", "my-q", true, true, false, "", "", false},
		{"CREATE QUEUE orders.events WITH (durable = false, auto_delete = true)", "orders.events", false, false, true, "", "", false},
		{"create table t with ()", "t", false, true, false, "", "", false},
		{"CREATE QUEUE t WITH (durable = off)", "t", false, false, false, "", "", false},
		{"CREATE QUEUE q WITH (exchange = 'ev')", "q", false, true, false, "ev", "", true},
		{"CREATE QUEUE q WITH (exchange = 'amq.topic', routing_key = 'orders.*')", "q", false, true, false, "amq.topic", "orders.*", true},
		{"CREATE TABLE q WITH (durable = false, exchange = 'ev', routing_key = '')", "q", false, false, false, "ev", "", true},
	}
	for _, tt := range ok {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			t.Fatalf("%q: tokenize: %v", tt.sql, err)
		}
		if !p.kw("CREATE") || !p.kw("QUEUE", "TABLE") {
			t.Fatalf("%q: expected CREATE QUEUE|TABLE", tt.sql)
		}
		ifNotExists := false
		if p.kw("IF") {
			if !p.kw("NOT") || !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF NOT EXISTS", tt.sql)
			}
			ifNotExists = true
		}
		name, err := rabbitQueueName(p)
		if err != nil || name != tt.name || ifNotExists != tt.ifNotExist {
			t.Fatalf("%q: name=%q ifNotExists=%v err=%v", tt.sql, name, ifNotExists, err)
		}
		opts := &rabbitQueueOpts{durable: true}
		if p.kw("WITH") {
			opts, err = parseRabbitQueueOpts(p)
			if err != nil {
				t.Fatalf("%q: opts: %v", tt.sql, err)
			}
		}
		if !p.done() || opts.durable != tt.durable || opts.autoDelete != tt.autoDelete ||
			opts.exchange != tt.exchange || opts.routingKey != tt.routingKey || opts.hasExchange != tt.hasExchange {
			t.Errorf("%q: opts=%+v done=%v", tt.sql, opts, p.done())
		}
	}

	bad := []struct {
		sql      string
		wantCode uint16
	}{
		{"CREATE QUEUE", 1064},
		{"CREATE QUEUE IF EXISTS t", 1064},
		{"CREATE QUEUE t WITH (unknown = 1)", 1105},
		{"CREATE QUEUE t WITH (durable = maybe)", 1105},
		{"CREATE QUEUE t WITH (durable = true, durable = false)", 1105},
		{"CREATE QUEUE t WITH (exchange = '')", 1105},
		{"CREATE QUEUE t WITH (routing_key = 'rk')", 1105},
		{"CREATE QUEUE t junk", 1064},
		{"CREATE VIEW t", 1105},
	}
	for _, tt := range bad {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			if errCode(err) != tt.wantCode {
				t.Errorf("%q: tokenize code=%d want %d", tt.sql, errCode(err), tt.wantCode)
			}
			continue
		}
		var got error
		if !p.kw("CREATE") {
			got = syntaxErr(p.peek().text)
		} else if !p.kw("QUEUE", "TABLE") {
			got = newErr(1105, "HY000", "only CREATE EXCHANGE or CREATE QUEUE|TABLE is supported on rabbitmq")
		} else {
			if p.kw("IF") {
				if !p.kw("NOT") || !p.kw("EXISTS") {
					got = syntaxErr(p.peek().text)
				}
			}
			if got == nil {
				if _, got = rabbitQueueName(p); got == nil {
					if p.kw("WITH") {
						_, got = parseRabbitQueueOpts(p)
					}
					if got == nil && !p.done() {
						got = syntaxErr(p.peek().text)
					}
				}
			}
		}
		if code := errCode(got); code != tt.wantCode {
			t.Errorf("%q: code=%d (%v), want %d", tt.sql, code, got, tt.wantCode)
		}
	}
}

func TestParseRabbitDropExchange(t *testing.T) {
	ok := []struct {
		sql      string
		name     string
		ifExists bool
	}{
		{"DROP EXCHANGE ev", "ev", false},
		{"DROP EXCHANGE IF EXISTS `my-ex`", "my-ex", true},
	}
	for _, tt := range ok {
		p, _ := parseRabbitDDL(t, tt.sql)
		if !p.kw("DROP") || !p.kw("EXCHANGE") {
			t.Fatalf("%q: expected DROP EXCHANGE", tt.sql)
		}
		ifExists := false
		if p.kw("IF") {
			if !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF EXISTS", tt.sql)
			}
			ifExists = true
		}
		name, err := rabbitExchangeName(p)
		if err != nil || !p.done() || name != tt.name || ifExists != tt.ifExists {
			t.Errorf("%q: name=%q ifExists=%v err=%v done=%v", tt.sql, name, ifExists, err, p.done())
		}
	}

	bad := []struct {
		sql      string
		wantCode uint16
	}{
		{"DROP EXCHANGE", 1064},
		{"DROP VIEW t", 1105},
		{"DROP EXCHANGE amq.topic", 1105},
		{"DROP EXCHANGE t junk", 1064},
		{"DROP EXCHANGE IF NOT EXISTS t", 1064},
	}
	for _, tt := range bad {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			if errCode(err) != tt.wantCode {
				t.Errorf("%q: tokenize code=%d want %d", tt.sql, errCode(err), tt.wantCode)
			}
			continue
		}
		var got error
		if !p.kw("DROP") {
			got = syntaxErr(p.peek().text)
		} else if !p.kw("EXCHANGE") {
			if p.kw("QUEUE", "TABLE") {
				got = newErr(1105, "HY000", "unexpected QUEUE in exchange test")
			} else {
				got = newErr(1105, "HY000", "only DROP EXCHANGE or DROP QUEUE|TABLE is supported on rabbitmq")
			}
		} else {
			if p.kw("IF") {
				if !p.kw("EXISTS") {
					got = syntaxErr(p.peek().text)
				}
			}
			if got == nil {
				if _, got = rabbitExchangeName(p); got == nil && !p.done() {
					got = syntaxErr(p.peek().text)
				}
			}
		}
		if code := errCode(got); code != tt.wantCode {
			t.Errorf("%q: code=%d (%v), want %d", tt.sql, code, got, tt.wantCode)
		}
	}
}

func TestParseRabbitDropQueue(t *testing.T) {
	ok := []struct {
		sql      string
		name     string
		ifExists bool
	}{
		{"DROP QUEUE q", "q", false},
		{"DROP TABLE IF EXISTS `my-q`", "my-q", true},
		{"DROP QUEUE orders.events", "orders.events", false},
	}
	for _, tt := range ok {
		p, _ := parseRabbitDDL(t, tt.sql)
		if !p.kw("DROP") || !p.kw("QUEUE", "TABLE") {
			t.Fatalf("%q: expected DROP QUEUE|TABLE", tt.sql)
		}
		ifExists := false
		if p.kw("IF") {
			if !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF EXISTS", tt.sql)
			}
			ifExists = true
		}
		name, err := rabbitQueueName(p)
		if err != nil || !p.done() || name != tt.name || ifExists != tt.ifExists {
			t.Errorf("%q: name=%q ifExists=%v err=%v done=%v", tt.sql, name, ifExists, err, p.done())
		}
	}

	bad := []struct {
		sql      string
		wantCode uint16
	}{
		{"DROP QUEUE", 1064},
		{"DROP QUEUE t junk", 1064},
		{"DROP QUEUE IF NOT EXISTS t", 1064},
	}
	for _, tt := range bad {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			if errCode(err) != tt.wantCode {
				t.Errorf("%q: tokenize code=%d want %d", tt.sql, errCode(err), tt.wantCode)
			}
			continue
		}
		var got error
		if !p.kw("DROP") || !p.kw("QUEUE", "TABLE") {
			got = syntaxErr(p.peek().text)
		} else {
			if p.kw("IF") {
				if !p.kw("EXISTS") {
					got = syntaxErr(p.peek().text)
				}
			}
			if got == nil {
				if _, got = rabbitQueueName(p); got == nil && !p.done() {
					got = syntaxErr(p.peek().text)
				}
			}
		}
		if code := errCode(got); code != tt.wantCode {
			t.Errorf("%q: code=%d (%v), want %d", tt.sql, code, got, tt.wantCode)
		}
	}
}

func TestParseRabbitAlterQueue(t *testing.T) {
	ok := []struct {
		sql        string
		queue      string
		bind       bool
		exchange   string
		routingKey string
		hasKey     bool
	}{
		{"ALTER QUEUE q BIND EXCHANGE ev", "q", true, "ev", "", false},
		{"ALTER TABLE q BIND EXCHANGE amq.topic WITH (routing_key = 'orders.*')", "q", true, "amq.topic", "orders.*", true},
		{"ALTER QUEUE orders.q UNBIND EXCHANGE ev", "orders.q", false, "ev", "", false},
		{"ALTER TABLE q UNBIND EXCHANGE ev WITH (routing_key = '')", "q", false, "ev", "", true},
		{"ALTER QUEUE q UNBIND EXCHANGE x WITH (routing_key = 'rk')", "q", false, "x", "rk", true},
	}
	for _, tt := range ok {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			t.Fatalf("%q: tokenize: %v", tt.sql, err)
		}
		if !p.kw("ALTER") || !p.kw("QUEUE", "TABLE") {
			t.Fatalf("%q: expected ALTER QUEUE|TABLE", tt.sql)
		}
		queue, err := rabbitQueueName(p)
		if err != nil || queue != tt.queue {
			t.Fatalf("%q: queue=%q err=%v", tt.sql, queue, err)
		}
		bind := p.kw("BIND")
		if bind != tt.bind {
			if !p.kw("UNBIND") {
				t.Fatalf("%q: expected BIND|UNBIND", tt.sql)
			}
		} else if !bind && !p.kw("UNBIND") {
			t.Fatalf("%q: expected UNBIND", tt.sql)
		}
		if !p.kw("EXCHANGE") {
			t.Fatalf("%q: expected EXCHANGE", tt.sql)
		}
		exchange, err := rabbitObjectName(p)
		if err != nil || exchange != tt.exchange {
			t.Fatalf("%q: exchange=%q err=%v", tt.sql, exchange, err)
		}
		rk, hasKey, err := parseRabbitRoutingKeyOpts(p)
		if err != nil || !p.done() || rk != tt.routingKey || hasKey != tt.hasKey {
			t.Errorf("%q: rk=%q hasKey=%v err=%v done=%v", tt.sql, rk, hasKey, err, p.done())
		}
	}

	bad := []struct {
		sql      string
		wantCode uint16
	}{
		{"ALTER QUEUE q", 1105},
		{"ALTER EXCHANGE ev BIND QUEUE q", 1105},
		{"ALTER QUEUE q BIND ev", 1064},
		{"ALTER QUEUE q BIND EXCHANGE", 1064},
		{"ALTER QUEUE q BIND EXCHANGE ev WITH ()", 1105},
		{"ALTER QUEUE q BIND EXCHANGE ev WITH (routing_key = 'a', routing_key = 'b')", 1105},
		{"ALTER QUEUE q BIND EXCHANGE ev WITH (unknown = 1)", 1105},
		{"ALTER QUEUE q BIND EXCHANGE ev junk", 1064},
		{"ALTER TOPIC q BIND EXCHANGE ev", 1105},
	}
	for _, tt := range bad {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			if errCode(err) != tt.wantCode {
				t.Errorf("%q: tokenize code=%d want %d", tt.sql, errCode(err), tt.wantCode)
			}
			continue
		}
		var got error
		if !p.kw("ALTER") {
			got = syntaxErr(p.peek().text)
		} else if !p.kw("QUEUE", "TABLE") {
			got = newErr(1105, "HY000", "only ALTER QUEUE|TABLE is supported on rabbitmq")
		} else if _, got = rabbitQueueName(p); got == nil {
			switch {
			case p.kw("BIND"), p.kw("UNBIND"):
				if !p.kw("EXCHANGE") {
					got = syntaxErr(p.peek().text)
				} else if _, got = rabbitObjectName(p); got == nil {
					if _, _, got = parseRabbitRoutingKeyOpts(p); got == nil && !p.done() {
						got = syntaxErr(p.peek().text)
					}
				}
			default:
				got = newErr(1105, "HY000", "ALTER QUEUE|TABLE requires BIND EXCHANGE or UNBIND EXCHANGE")
			}
		}
		if code := errCode(got); code != tt.wantCode {
			t.Errorf("%q: code=%d (%v), want %d", tt.sql, code, got, tt.wantCode)
		}
	}
}

func TestCheckRabbitRejectsCreateDropAsNative(t *testing.T) {
	// CREATE/DROP/ALTER 走 SQL DDL，不能当原生命令；checkRabbit 仍拒绝 SQL 关键字。
	for _, cmd := range []string{
		"CREATE EXCHANGE x WITH (type=direct)",
		"DROP EXCHANGE x",
		"CREATE QUEUE q",
		"DROP TABLE q",
		"ALTER QUEUE q BIND EXCHANGE ev",
	} {
		args, err := splitRedisArgs(cmd)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := checkRabbit(args); errCode(err) != 1064 || !strings.Contains(err.Error(), "SQL statement") {
			t.Errorf("checkRabbit(%q) = %v, want SQL rejection", cmd, err)
		}
	}
}
