package server

import (
	"errors"
	"testing"
)

// parseDeleteSQL 解析一条 DELETE 语句的表名部分，WHERE 之后的条件留给调用方。
func parseDeleteSQL(t *testing.T, sql string) (string, *parser, error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		t.Fatalf("tokenize %q: %v", sql, err)
	}
	p := &parser{toks: toks}
	if !p.kw("DELETE") {
		t.Fatalf("%q is not a DELETE", sql)
	}
	table, err := parseDelete(p)
	return table, p, err
}

func TestParseDelete(t *testing.T) {
	ok := []struct {
		sql   string
		table string
	}{
		{"DELETE FROM logs WHERE n = 1", "logs"},
		{"delete from db.logs where _id = 'a'", "logs"},
		{"DELETE FROM `logs` WHERE level = 'warn'", "logs"},
	}
	for _, tt := range ok {
		table, p, err := parseDeleteSQL(t, tt.sql)
		if err != nil {
			t.Errorf("%q: %v", tt.sql, err)
			continue
		}
		if table != tt.table {
			t.Errorf("%q: table %q, want %q", tt.sql, table, tt.table)
		}
		if p.done() {
			t.Errorf("%q: condition not left for the caller", tt.sql)
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"DELETE logs WHERE n = 1", 1064},
		{"DELETE FROM logs", 1105},
		{"DELETE FROM logs LIMIT 1", 1064},
		{"DELETE FROM logs ORDER BY n WHERE n = 1", 1064},
		{"DELETE FROM WHERE n = 1", 1064},
	}
	for _, tt := range bad {
		_, _, err := parseDeleteSQL(t, tt.sql)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, err, tt.code)
		}
	}
}
