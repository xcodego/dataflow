package server

import (
	"errors"
	"reflect"
	"testing"

	"github.com/segmentio/kafka-go"
)

func parseKafkaSelectSQL(t *testing.T, sql string) (items []kafkaSelectItem, topic string, partition int, from, size uint64, err error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		t.Fatalf("tokenize %q: %v", sql, err)
	}
	p := &parser{toks: toks}
	if !p.kw("SELECT") {
		t.Fatalf("%q: not SELECT", sql)
	}
	if p.kw("DISTINCT") {
		return nil, "", 0, 0, 0, newErr(1105, "HY000", "DISTINCT is not supported on kafka")
	}
	items, err = parseKafkaSelectItems(p)
	if err != nil {
		return nil, "", 0, 0, 0, err
	}
	consumerMode, err := kafkaSelectMode(items)
	if err != nil {
		return nil, "", 0, 0, 0, err
	}
	if !p.kw("FROM") {
		return nil, "", 0, 0, 0, syntaxErr(p.peek().text)
	}
	topic, err = kafkaTopicName(p)
	if err != nil {
		return nil, "", 0, 0, 0, err
	}
	partition = -1
	if p.kw("WHERE") {
		if consumerMode {
			return nil, "", 0, 0, 0, newErr(1105, "HY000", "WHERE is not supported on SELECT consumer")
		}
		partition, err = parseKafkaSelectWhere(p)
		if err != nil {
			return nil, "", 0, 0, 0, err
		}
	}
	if p.kw("ORDER") {
		return nil, "", 0, 0, 0, newErr(1105, "HY000", "ORDER BY is not supported on kafka")
	}
	if !p.kw("LIMIT") {
		return nil, "", 0, 0, 0, newErr(1105, "HY000", "SELECT must have a LIMIT clause, limit is at most %d", maxLimit.cur.Load())
	}
	if err := checkLimit(p.toks[p.pos:]); err != nil {
		return nil, "", 0, 0, 0, err
	}
	from, size, err = parseLimitNums(p)
	if err != nil {
		return nil, "", 0, 0, 0, err
	}
	if !p.done() {
		return nil, "", 0, 0, 0, syntaxErr(p.peek().text)
	}
	return items, topic, partition, from, size, nil
}

func TestParseKafkaSelect(t *testing.T) {
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })

	items, topic, part, from, size, err := parseKafkaSelectSQL(t, "SELECT * FROM orders LIMIT 10")
	if err != nil || topic != "orders" || part != -1 || from != 0 || size != 10 {
		t.Fatalf("* : %v topic=%s part=%d from=%d size=%d", err, topic, part, from, size)
	}
	items, topic, part, from, size, err = parseKafkaSelectSQL(t, "SELECT * FROM `kafka`.`test` LIMIT 0,50")
	if err != nil || topic != "test" || part != -1 || from != 0 || size != 50 {
		t.Fatalf("navicat: %v topic=%s part=%d from=%d size=%d", err, topic, part, from, size)
	}
	if len(items) != 5 || items[0].col != "topic" || items[4].col != "value" {
		t.Fatalf("* items: %+v", items)
	}

	items, topic, part, from, size, err = parseKafkaSelectSQL(t,
		"SELECT key AS k, value FROM orders WHERE partition = 2 LIMIT 5, 3")
	if err != nil || topic != "orders" || part != 2 || from != 5 || size != 3 {
		t.Fatalf("where/limit: %v %s %d %d %d", err, topic, part, from, size)
	}
	want := []kafkaSelectItem{{name: "k", col: "key"}, {name: "value", col: "value"}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items: %+v, want %+v", items, want)
	}

	_, _, _, from, size, err = parseKafkaSelectSQL(t, "SELECT value FROM t LIMIT 2 OFFSET 7")
	if err != nil || from != 7 || size != 2 {
		t.Fatalf("offset: from=%d size=%d err=%v", from, size, err)
	}

	items, topic, part, from, size, err = parseKafkaSelectSQL(t, "SELECT consumer FROM orders LIMIT 50")
	if err != nil || topic != "orders" || part != -1 || from != 0 || size != 50 {
		t.Fatalf("consumer: %v %s %d %d %d", err, topic, part, from, size)
	}
	if len(items) != 1 || items[0].col != "consumer" {
		t.Fatalf("consumer items: %+v", items)
	}
	items, _, _, _, _, err = parseKafkaSelectSQL(t, "SELECT consumer AS g FROM orders LIMIT 1")
	if err != nil || items[0].name != "g" || items[0].col != "consumer" {
		t.Fatalf("consumer alias: %+v %v", items, err)
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"SELECT * FROM orders", 1105},
		{"SELECT DISTINCT key FROM orders LIMIT 1", 1105},
		{"SELECT nope FROM orders LIMIT 1", 1054},
		{"SELECT * , key FROM orders LIMIT 1", 1105},
		{"SELECT key, * FROM orders LIMIT 1", 1105},
		{"SELECT key FROM __x LIMIT 1", 1105},
		{"SELECT key FROM orders WHERE key = 'a' LIMIT 1", 1105},
		{"SELECT key FROM orders WHERE partition = 0 AND key = 'a' LIMIT 1", 1105},
		{"SELECT key FROM orders ORDER BY offset LIMIT 1", 1105},
		{"SELECT key FROM orders LIMIT 101", 1105},
		{"SELECT consumer, key FROM orders LIMIT 1", 1105},
		{"SELECT consumer FROM orders WHERE partition = 0 LIMIT 1", 1105},
		{"SELECT consumer FROM __x LIMIT 1", 1105},
	}
	for _, tt := range bad {
		_, _, _, _, _, err := parseKafkaSelectSQL(t, tt.sql)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, err, tt.code)
		}
	}
}

func TestKafkaSelectRow(t *testing.T) {
	msg := kafka.Message{Partition: 1, Offset: 9, Key: []byte("k"), Value: []byte("v")}
	items := []kafkaSelectItem{{name: "k", col: "key"}, {name: "value", col: "value"}, {name: "partition", col: "partition"}}
	row := kafkaSelectRow("orders", msg, items)
	if len(row) != 3 || row[0].String != "k" || row[1].String != "v" || row[2].String != "1" {
		t.Fatalf("row: %+v", row)
	}
	msg.Key = nil
	row = kafkaSelectRow("orders", msg, []kafkaSelectItem{{name: "key", col: "key"}})
	if row[0].Valid {
		t.Fatalf("null key should be invalid: %+v", row[0])
	}
}
