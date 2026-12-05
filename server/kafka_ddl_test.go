package server

import (
	"errors"
	"strings"
	"testing"

	"github.com/segmentio/kafka-go"
)

func parseKafkaDDL(t *testing.T, sql string) (*parser, error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		t.Fatalf("tokenize %q: %v", sql, err)
	}
	return &parser{toks: toks}, nil
}

func TestParseKafkaCreateTopic(t *testing.T) {
	req := "partitions = 3, replicas = 1, retention_ms = 1000, retention_bytes = -1"
	ok := []struct {
		sql        string
		name       string
		ifNotExist bool
		parts      int
		replicas   int
		configs    []kafka.ConfigEntry
	}{
		{
			"CREATE TOPIC orders WITH (" + req + ")",
			"orders", false, 3, 1,
			[]kafka.ConfigEntry{
				{ConfigName: "retention.ms", ConfigValue: "1000"},
				{ConfigName: "retention.bytes", ConfigValue: "-1"},
			},
		},
		{
			"CREATE TABLE IF NOT EXISTS `my-topic` WITH (partitions=2, replicas=1, retention_ms=0, retention_bytes=10, cleanup_policy='compact')",
			"my-topic", true, 2, 1,
			[]kafka.ConfigEntry{
				{ConfigName: "retention.ms", ConfigValue: "0"},
				{ConfigName: "retention.bytes", ConfigValue: "10"},
				{ConfigName: "cleanup.policy", ConfigValue: "compact"},
			},
		},
	}
	for _, tt := range ok {
		p, _ := parseKafkaDDL(t, tt.sql)
		if !p.kw("CREATE") || !p.kw("TOPIC", "TABLE") {
			t.Fatalf("%q: expected CREATE TOPIC|TABLE", tt.sql)
		}
		ifNot := false
		if p.kw("IF") {
			if !p.kw("NOT") || !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF NOT EXISTS", tt.sql)
			}
			ifNot = true
		}
		name, err := kafkaTopicName(p)
		if err != nil {
			t.Errorf("%q: name: %v", tt.sql, err)
			continue
		}
		if !p.kw("WITH") {
			t.Errorf("%q: missing WITH", tt.sql)
			continue
		}
		opts, err := parseKafkaTopicOpts(p, true)
		if err != nil {
			t.Errorf("%q: opts: %v", tt.sql, err)
			continue
		}
		if err := checkKafkaCreateOpts(opts); err != nil {
			t.Errorf("%q: required: %v", tt.sql, err)
			continue
		}
		if !p.done() {
			t.Errorf("%q: leftover %q", tt.sql, p.peek().text)
			continue
		}
		if name != tt.name || ifNot != tt.ifNotExist || opts.partitions != tt.parts || opts.replicas != tt.replicas {
			t.Errorf("%q: name=%q ifNot=%v parts=%d reps=%d, want %q %v %d %d",
				tt.sql, name, ifNot, opts.partitions, opts.replicas, tt.name, tt.ifNotExist, tt.parts, tt.replicas)
		}
		if len(opts.configs) != len(tt.configs) {
			t.Errorf("%q: configs=%v, want %v", tt.sql, opts.configs, tt.configs)
			continue
		}
		for i, cfg := range tt.configs {
			if opts.configs[i] != cfg {
				t.Errorf("%q: config[%d]=%v, want %v", tt.sql, i, opts.configs[i], cfg)
			}
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"CREATE INDEX t", 1105},
		{"CREATE TOPIC", 1064},
		{"CREATE TOPIC IF EXISTS t", 1064},
		{"CREATE TOPIC orders", 1105},
		{"CREATE TOPIC __internal WITH (" + req + ")", 1105},
		{"CREATE TOPIC t WITH ()", 1105},
		{"CREATE TOPIC t WITH (partitions = 0, replicas = 1, retention_ms = 1, retention_bytes = 1)", 1105},
		{"CREATE TOPIC t WITH (partitions = 1, replicas = 1, retention_ms = 1)", 1105},
		{"CREATE TOPIC t WITH (unknown = 1)", 1105},
		{"CREATE TOPIC t WITH (partitions = 1, partitions = 2, replicas = 1, retention_ms = 1, retention_bytes = 1)", 1105},
		{"CREATE TOPIC t WITH (partitions = 1, replicas = 1, retention_ms = 1, retention_bytes = 1, cleanup_policy = 'bogus')", 1105},
		{"CREATE TOPIC t WITH (partitions = 1, replicas = 1, retention_ms = x, retention_bytes = 1)", 1105},
		{"CREATE TOPIC t WITH (" + req + ") junk", 1064},
	}
	for _, tt := range bad {
		p, _ := parseKafkaDDL(t, tt.sql)
		var got error
		if !p.kw("CREATE") {
			t.Fatalf("%q: not CREATE", tt.sql)
		}
		if !p.kw("TOPIC", "TABLE") {
			got = newErr(1105, "HY000", "only CREATE TOPIC or CREATE TABLE is supported on kafka")
		} else {
			if p.kw("IF") {
				if !p.kw("NOT") || !p.kw("EXISTS") {
					got = syntaxErr(p.peek().text)
				}
			}
			if got == nil {
				_, got = kafkaTopicName(p)
			}
			if got == nil {
				if !p.kw("WITH") {
					got = newErr(1105, "HY000", "CREATE TOPIC requires WITH (partitions, replicas, retention_ms, retention_bytes)")
				} else {
					var opts *kafkaTopicOpts
					opts, got = parseKafkaTopicOpts(p, true)
					if got == nil {
						got = checkKafkaCreateOpts(opts)
					}
				}
			}
			if got == nil && !p.done() {
				got = syntaxErr(p.peek().text)
			}
		}
		var me *mysqlError
		if got == nil || !errors.As(got, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, got, tt.code)
		}
	}
}

func TestParseKafkaDropTopic(t *testing.T) {
	ok := []struct {
		sql      string
		name     string
		ifExists bool
	}{
		{"DROP TOPIC orders", "orders", false},
		{"DROP TABLE IF EXISTS orders", "orders", true},
		{"DROP TOPIC `my-topic`", "my-topic", false},
	}
	for _, tt := range ok {
		p, _ := parseKafkaDDL(t, tt.sql)
		if !p.kw("DROP") || !p.kw("TOPIC", "TABLE") {
			t.Fatalf("%q: expected DROP TOPIC|TABLE", tt.sql)
		}
		ifExists := false
		if p.kw("IF") {
			if !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF EXISTS", tt.sql)
			}
			ifExists = true
		}
		name, err := kafkaTopicName(p)
		if err != nil || !p.done() || name != tt.name || ifExists != tt.ifExists {
			t.Errorf("%q: name=%q ifExists=%v err=%v done=%v", tt.sql, name, ifExists, err, p.done())
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"DROP INDEX t", 1105},
		{"DROP TOPIC", 1064},
		{"DROP TOPIC IF t", 1064},
		{"DROP TOPIC __x", 1105},
		{"DROP TOPIC a, b", 1105},
		{"DROP TOPIC t CASCADE", 1105},
	}
	for _, tt := range bad {
		p, _ := parseKafkaDDL(t, tt.sql)
		var got error
		if !p.kw("DROP") {
			t.Fatalf("%q: not DROP", tt.sql)
		}
		if !p.kw("TOPIC", "TABLE") {
			got = newErr(1105, "HY000", "only DROP TOPIC or DROP TABLE is supported on kafka")
		} else {
			if p.kw("IF") {
				if !p.kw("EXISTS") {
					got = syntaxErr(p.peek().text)
				}
			}
			if got == nil {
				_, got = kafkaTopicName(p)
			}
			if got == nil && p.sym(",") {
				got = newErr(1105, "HY000", "DROP TOPIC supports only one topic")
			}
			if got == nil && !p.done() {
				tok := p.peek()
				if tok.kind == 'w' && (strings.EqualFold(tok.text, "CASCADE") || strings.EqualFold(tok.text, "RESTRICT") ||
					strings.EqualFold(tok.text, "TEMPORARY")) {
					got = newErr(1105, "HY000", "DROP TOPIC options are not supported")
				} else {
					got = syntaxErr(tok.text)
				}
			}
		}
		var me *mysqlError
		if got == nil || !errors.As(got, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, got, tt.code)
		}
	}
}

func TestParseKafkaAlterTopic(t *testing.T) {
	ok := []struct {
		sql     string
		name    string
		configs []kafka.ConfigEntry
	}{
		{
			"ALTER TOPIC orders SET (retention_ms = 86400000)",
			"orders",
			[]kafka.ConfigEntry{{ConfigName: "retention.ms", ConfigValue: "86400000"}},
		},
		{
			"ALTER TABLE t SET (cleanup_policy = 'compact', retention_bytes = 10)",
			"t",
			[]kafka.ConfigEntry{
				{ConfigName: "cleanup.policy", ConfigValue: "compact"},
				{ConfigName: "retention.bytes", ConfigValue: "10"},
			},
		},
	}
	for _, tt := range ok {
		p, _ := parseKafkaDDL(t, tt.sql)
		if !p.kw("ALTER") || !p.kw("TOPIC", "TABLE") {
			t.Fatalf("%q: expected ALTER TOPIC|TABLE", tt.sql)
		}
		name, err := kafkaTopicName(p)
		if err != nil {
			t.Errorf("%q: %v", tt.sql, err)
			continue
		}
		if !p.kw("SET") {
			t.Errorf("%q: missing SET", tt.sql)
			continue
		}
		opts, err := parseKafkaTopicOpts(p, false)
		if err != nil || !p.done() || name != tt.name {
			t.Errorf("%q: name=%q err=%v done=%v", tt.sql, name, err, p.done())
			continue
		}
		if len(opts.configs) != len(tt.configs) {
			t.Errorf("%q: configs=%v, want %v", tt.sql, opts.configs, tt.configs)
			continue
		}
		for i, cfg := range tt.configs {
			if opts.configs[i] != cfg {
				t.Errorf("%q: config[%d]=%v, want %v", tt.sql, i, opts.configs[i], cfg)
			}
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"ALTER INDEX t SET (retention_ms = 1)", 1105},
		{"ALTER TOPIC t WITH (retention_ms = 1)", 1064},
		{"ALTER TOPIC t SET ()", 1105},
		{"ALTER TOPIC t SET (partitions = 3)", 1105},
		{"ALTER TOPIC t SET (replicas = 1)", 1105},
		{"ALTER TOPIC __x SET (retention_ms = 1)", 1105},
		{"ALTER TOPIC t SET (unknown = 1)", 1105},
	}
	for _, tt := range bad {
		p, _ := parseKafkaDDL(t, tt.sql)
		var got error
		if !p.kw("ALTER") {
			t.Fatalf("%q: not ALTER", tt.sql)
		}
		if !p.kw("TOPIC", "TABLE") {
			got = newErr(1105, "HY000", "only ALTER TOPIC or ALTER TABLE is supported on kafka")
		} else {
			_, got = kafkaTopicName(p)
			if got == nil {
				if !p.kw("SET") {
					got = syntaxErr(p.peek().text)
				} else {
					_, got = parseKafkaTopicOpts(p, false)
				}
			}
		}
		var me *mysqlError
		if got == nil || !errors.As(got, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, got, tt.code)
		}
	}
}
