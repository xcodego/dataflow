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

func TestParseKafkaCreateConsumer(t *testing.T) {
	ok := []struct {
		sql          string
		group, topic string
		ifNotExists  bool
		hasWith      bool
		mode         string
		absolute     int64
		hasAbsolute  bool
	}{
		{"CREATE CONSUMER cg1 FROM orders", "cg1", "orders", false, false, "earliest", 0, false},
		{"CREATE CONSUMER IF NOT EXISTS `df-cg` FROM test", "df-cg", "test", true, false, "earliest", 0, false},
		{"CREATE CONSUMER cg1 FROM orders WITH (offset = 'latest')", "cg1", "orders", false, true, "latest", 0, false},
		{"CREATE CONSUMER cg1 FROM orders WITH (offset = earliest)", "cg1", "orders", false, true, "earliest", 0, false},
		{"CREATE CONSUMER cg1 FROM orders WITH (offset = 10)", "cg1", "orders", false, true, "absolute", 10, true},
	}
	for _, tt := range ok {
		p, _ := parseKafkaDDL(t, tt.sql)
		if !p.kw("CREATE") || !p.kw("CONSUMER") {
			t.Fatalf("%q: expected CREATE CONSUMER", tt.sql)
		}
		ifNotExists := false
		if p.kw("IF") {
			if !p.kw("NOT") || !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF NOT EXISTS", tt.sql)
			}
			ifNotExists = true
		}
		group, err := kafkaConsumerName(p)
		if err != nil {
			t.Fatalf("%q: group: %v", tt.sql, err)
		}
		if !p.kw("FROM") {
			t.Fatalf("%q: expected FROM", tt.sql)
		}
		topic, err := kafkaTopicName(p)
		if err != nil {
			t.Fatalf("%q: topic: %v", tt.sql, err)
		}
		mode := "earliest"
		var absolute *int64
		hasWith := p.kw("WITH")
		if hasWith {
			mode, absolute, err = parseKafkaConsumerOffsetOpts(p)
			if err != nil {
				t.Fatalf("%q: with: %v", tt.sql, err)
			}
		}
		if !p.done() || group != tt.group || topic != tt.topic || ifNotExists != tt.ifNotExists || hasWith != tt.hasWith || mode != tt.mode {
			t.Errorf("%q: group=%q topic=%q ifNot=%v with=%v mode=%q", tt.sql, group, topic, ifNotExists, hasWith, mode)
		}
		if tt.hasAbsolute {
			if absolute == nil || *absolute != tt.absolute {
				t.Errorf("%q: absolute=%v, want %d", tt.sql, absolute, tt.absolute)
			}
		} else if absolute != nil {
			t.Errorf("%q: unexpected absolute %d", tt.sql, *absolute)
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"CREATE CONSUMER", 1064},
		{"CREATE CONSUMER cg1", 1064},
		{"CREATE CONSUMER cg1 orders", 1064},
		{"CREATE CONSUMER IF EXISTS cg1 FROM orders", 1064},
		{"CREATE CONSUMER cg1 FROM __x", 1105},
		{"CREATE CONSUMER cg1 FROM orders WITH ()", 1105},
		{"CREATE CONSUMER cg1 FROM orders WITH (offset = 'bogus')", 1105},
		{"CREATE CONSUMER cg1 FROM orders WITH (partitions = 1)", 1105},
		{"CREATE CONSUMER cg1 FROM orders junk", 1064},
	}
	for _, tt := range bad {
		p, _ := parseKafkaDDL(t, tt.sql)
		var got error
		if !p.kw("CREATE") || !p.kw("CONSUMER") {
			t.Fatalf("%q: expected CREATE CONSUMER", tt.sql)
		}
		if p.kw("IF") {
			if !p.kw("NOT") || !p.kw("EXISTS") {
				got = syntaxErr(p.peek().text)
			}
		}
		if got == nil {
			_, got = kafkaConsumerName(p)
		}
		if got == nil && !p.kw("FROM") {
			got = syntaxErr(p.peek().text)
		}
		if got == nil {
			_, got = kafkaTopicName(p)
		}
		if got == nil && p.kw("WITH") {
			_, _, got = parseKafkaConsumerOffsetOpts(p)
		}
		if got == nil && !p.done() {
			got = syntaxErr(p.peek().text)
		}
		var me *mysqlError
		if got == nil || !errors.As(got, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, got, tt.code)
		}
	}
}

func TestParseKafkaAlterConsumer(t *testing.T) {
	ok := []struct {
		sql          string
		group, topic string
		mode         string
		absolute     int64
		hasAbsolute  bool
	}{
		{"ALTER CONSUMER cg1 FROM orders SET (offset = 'latest')", "cg1", "orders", "latest", 0, false},
		{"ALTER CONSUMER `df-cg` FROM test SET (offset = earliest)", "df-cg", "test", "earliest", 0, false},
		{"ALTER CONSUMER cg1 FROM orders SET (offset = 0)", "cg1", "orders", "absolute", 0, true},
	}
	for _, tt := range ok {
		p, _ := parseKafkaDDL(t, tt.sql)
		if !p.kw("ALTER") || !p.kw("CONSUMER") {
			t.Fatalf("%q: expected ALTER CONSUMER", tt.sql)
		}
		group, err := kafkaConsumerName(p)
		if err != nil {
			t.Fatalf("%q: group: %v", tt.sql, err)
		}
		if !p.kw("FROM") {
			t.Fatalf("%q: expected FROM", tt.sql)
		}
		topic, err := kafkaTopicName(p)
		if err != nil {
			t.Fatalf("%q: topic: %v", tt.sql, err)
		}
		if !p.kw("SET") {
			t.Fatalf("%q: expected SET", tt.sql)
		}
		mode, absolute, err := parseKafkaConsumerOffsetOpts(p)
		if err != nil || !p.done() || group != tt.group || topic != tt.topic || mode != tt.mode {
			t.Errorf("%q: group=%q topic=%q mode=%q err=%v done=%v", tt.sql, group, topic, mode, err, p.done())
		}
		if tt.hasAbsolute {
			if absolute == nil || *absolute != tt.absolute {
				t.Errorf("%q: absolute=%v, want %d", tt.sql, absolute, tt.absolute)
			}
		} else if absolute != nil {
			t.Errorf("%q: unexpected absolute %d", tt.sql, *absolute)
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"ALTER CONSUMER", 1064},
		{"ALTER CONSUMER cg1", 1064},
		{"ALTER CONSUMER cg1 FROM orders", 1064},
		{"ALTER CONSUMER cg1 FROM orders WITH (offset = 1)", 1064},
		{"ALTER CONSUMER cg1 FROM __x SET (offset = 1)", 1105},
		{"ALTER CONSUMER cg1 FROM orders SET ()", 1105},
		{"ALTER CONSUMER cg1 FROM orders SET (offset = 'bogus')", 1105},
		{"ALTER CONSUMER cg1 FROM orders SET (offset = 1) junk", 1064},
	}
	for _, tt := range bad {
		p, _ := parseKafkaDDL(t, tt.sql)
		var got error
		if !p.kw("ALTER") || !p.kw("CONSUMER") {
			t.Fatalf("%q: expected ALTER CONSUMER", tt.sql)
		}
		_, got = kafkaConsumerName(p)
		if got == nil && !p.kw("FROM") {
			got = syntaxErr(p.peek().text)
		}
		if got == nil {
			_, got = kafkaTopicName(p)
		}
		if got == nil && !p.kw("SET") {
			got = syntaxErr(p.peek().text)
		}
		if got == nil {
			_, _, got = parseKafkaConsumerOffsetOpts(p)
		}
		if got == nil && !p.done() {
			got = syntaxErr(p.peek().text)
		}
		var me *mysqlError
		if got == nil || !errors.As(got, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, got, tt.code)
		}
	}
}

func TestParseKafkaDropConsumer(t *testing.T) {
	ok := []struct {
		sql          string
		group, topic string
		ifExists     bool
	}{
		{"DROP CONSUMER cg1 FROM orders", "cg1", "orders", false},
		{"DROP CONSUMER IF EXISTS `df-test-cg1` FROM test", "df-test-cg1", "test", true},
		{"DROP CONSUMER g FROM `my-topic`", "g", "my-topic", false},
	}
	for _, tt := range ok {
		p, _ := parseKafkaDDL(t, tt.sql)
		if !p.kw("DROP") || !p.kw("CONSUMER") {
			t.Fatalf("%q: expected DROP CONSUMER", tt.sql)
		}
		ifExists := false
		if p.kw("IF") {
			if !p.kw("EXISTS") {
				t.Fatalf("%q: bad IF EXISTS", tt.sql)
			}
			ifExists = true
		}
		group, err := kafkaConsumerName(p)
		if err != nil {
			t.Fatalf("%q: group: %v", tt.sql, err)
		}
		if !p.kw("FROM") {
			t.Fatalf("%q: expected FROM", tt.sql)
		}
		topic, err := kafkaTopicName(p)
		if err != nil || !p.done() || group != tt.group || topic != tt.topic || ifExists != tt.ifExists {
			t.Errorf("%q: group=%q topic=%q ifExists=%v err=%v done=%v", tt.sql, group, topic, ifExists, err, p.done())
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"DROP CONSUMER", 1064},
		{"DROP CONSUMER cg1", 1064},
		{"DROP CONSUMER cg1 orders", 1064},
		{"DROP CONSUMER IF cg1 FROM orders", 1064},
		{"DROP CONSUMER cg1 FROM __x", 1105},
		{"DROP CONSUMER cg1 FROM orders junk", 1064},
	}
	for _, tt := range bad {
		p, _ := parseKafkaDDL(t, tt.sql)
		var got error
		if !p.kw("DROP") || !p.kw("CONSUMER") {
			t.Fatalf("%q: expected DROP CONSUMER", tt.sql)
		}
		if p.kw("IF") {
			if !p.kw("EXISTS") {
				got = syntaxErr(p.peek().text)
			}
		}
		if got == nil {
			_, got = kafkaConsumerName(p)
		}
		if got == nil && !p.kw("FROM") {
			got = syntaxErr(p.peek().text)
		}
		if got == nil {
			_, got = kafkaTopicName(p)
		}
		if got == nil && !p.done() {
			got = syntaxErr(p.peek().text)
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
		if p.kw("CONSUMER") {
			t.Fatalf("%q: unexpected CONSUMER in DROP TOPIC tests", tt.sql)
		}
		if !p.kw("TOPIC", "TABLE") {
			got = newErr(1105, "HY000", "only DROP TOPIC, DROP TABLE or DROP CONSUMER is supported on kafka")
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

func TestParseKafkaRetentionValues(t *testing.T) {
	ms := []struct{ in, want string }{
		{"-1", "-1"},
		{"unlimited", "-1"},
		{"UNLIMITED", "-1"},
		{"0", "0"},
		{"86400000", "86400000"},
		{"7d", "604800000"},
		{"1h30m", "5400000"},
		{"1s500ms", "1500"},
		{"90s", "90000"},
	}
	for _, tt := range ms {
		got, err := parseKafkaRetentionMsValue(tt.in)
		if err != nil || got != tt.want {
			t.Errorf("ms %q: got %q err=%v, want %q", tt.in, got, err, tt.want)
		}
	}
	if _, err := parseKafkaRetentionMsValue("7x"); err == nil {
		t.Error("ms 7x: want error")
	}

	bytes := []struct{ in, want string }{
		{"-1", "-1"},
		{"unlimited", "-1"},
		{"0", "0"},
		{"1024", "1024"},
		{"1KiB", "1024"},
		{"1GiB", "1073741824"},
		{"1.5MiB", "1572864"},
		{"1GB", "1000000000"},
	}
	for _, tt := range bytes {
		got, err := parseKafkaRetentionBytesValue(tt.in)
		if err != nil || got != tt.want {
			t.Errorf("bytes %q: got %q err=%v, want %q", tt.in, got, err, tt.want)
		}
	}
	if _, err := parseKafkaRetentionBytesValue("1XB"); err == nil {
		t.Error("bytes 1XB: want error")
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
		{
			"ALTER TABLE test SET (retention_ms = '7d')",
			"test",
			[]kafka.ConfigEntry{{ConfigName: "retention.ms", ConfigValue: "604800000"}},
		},
		{
			"ALTER TOPIC t SET (retention_bytes = '1GiB', cleanup_policy = 'delete')",
			"t",
			[]kafka.ConfigEntry{
				{ConfigName: "retention.bytes", ConfigValue: "1073741824"},
				{ConfigName: "cleanup.policy", ConfigValue: "delete"},
			},
		},
		{
			"ALTER TABLE t SET (retention_ms = unlimited, retention_bytes = unlimited)",
			"t",
			[]kafka.ConfigEntry{
				{ConfigName: "retention.ms", ConfigValue: "-1"},
				{ConfigName: "retention.bytes", ConfigValue: "-1"},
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
			got = newErr(1105, "HY000", "only ALTER TOPIC, ALTER TABLE or ALTER CONSUMER is supported on kafka")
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
