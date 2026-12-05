package server

import (
	"errors"
	"reflect"
	"testing"
)

// parseUpdateSQL 解析一条 UPDATE 语句的 SET 部分，WHERE 之后的条件留给调用方，这里只返回解析结果与错误。
func parseUpdateSQL(t *testing.T, sql string) (*updateStmt, *parser, error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		t.Fatalf("tokenize %q: %v", sql, err)
	}
	p := &parser{toks: toks}
	if !p.kw("UPDATE") {
		t.Fatalf("%q is not an UPDATE", sql)
	}
	st, err := parseUpdate(p)
	return st, p, err
}

func TestParseUpdate(t *testing.T) {
	ok := []struct {
		sql   string
		table string
		cols  []string
		vals  []any
	}{
		{"UPDATE logs SET msg = 'x' WHERE n = 1", "logs", []string{"msg"}, []any{"x"}},
		{"update db.logs set msg = 'x', n = -2.5, ok = TRUE, `user.id` = 7 where _id = 'a'", "logs",
			[]string{"msg", "n", "ok", "user.id"}, []any{"x", -2.5, true, int64(7)}},
		{"UPDATE logs SET user.name = NULL WHERE n > 1", "logs", []string{"user.name"}, []any{nil}},
	}
	for _, tt := range ok {
		st, p, err := parseUpdateSQL(t, tt.sql)
		if err != nil {
			t.Errorf("%q: %v", tt.sql, err)
			continue
		}
		if st.table != tt.table || !reflect.DeepEqual(st.cols, tt.cols) || !reflect.DeepEqual(st.vals, tt.vals) {
			t.Errorf("%q: %q %v %#v, want %q %v %#v", tt.sql, st.table, st.cols, st.vals, tt.table, tt.cols, tt.vals)
		}
		// 解析后 WHERE 之后的条件留给调用方
		if p.done() {
			t.Errorf("%q: condition not left for the caller", tt.sql)
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"UPDATE logs WHERE n = 1", 1064},
		{"UPDATE logs SET msg WHERE n = 1", 1064},
		{"UPDATE logs SET msg = 'x'", 1105},
		{"UPDATE logs SET msg = 'x' LIMIT 1", 1064},
		{"UPDATE logs SET msg = 'x' ORDER BY n WHERE n = 1", 1064},
		{"UPDATE logs SET _id = 'x' WHERE n = 1", 1105},
		{"UPDATE logs SET msg = 'x', msg = 'y' WHERE n = 1", 1110},
		{"UPDATE logs SET msg = NOW() WHERE n = 1", 1105},
		{"UPDATE logs SET msg = 1 + 1 WHERE n = 1", 1064},
		{"UPDATE logs SET `a..b` = 1 WHERE n = 1", 1105},
	}
	for _, tt := range bad {
		_, _, err := parseUpdateSQL(t, tt.sql)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, err, tt.code)
		}
	}
}

func TestParseUpdateLimit(t *testing.T) {
	parse := func(sql string) (n uint64, has bool, err error) {
		t.Helper()
		toks, err := tokenize(sql)
		if err != nil {
			t.Fatalf("tokenize %q: %v", sql, err)
		}
		p := &parser{toks: toks}
		if !p.kw("UPDATE") {
			t.Fatalf("%q is not an UPDATE", sql)
		}
		if _, err := parseUpdate(p); err != nil {
			t.Fatalf("parseUpdate %q: %v", sql, err)
		}
		// 跳过 WHERE 条件中的简单「n = 1」
		if p.next().text != "n" || !p.sym("=") || p.next().kind != 'n' {
			t.Fatalf("%q: expected condition n = <num>", sql)
		}
		return parseUpdateLimit(p)
	}

	n, has, err := parse("UPDATE logs SET msg = 'x' WHERE n = 1")
	if err != nil || has || n != 0 {
		t.Errorf("no limit: n=%d has=%v err=%v", n, has, err)
	}
	n, has, err = parse("UPDATE logs SET msg = 'x' WHERE n = 1 LIMIT 1")
	if err != nil || !has || n != 1 {
		t.Errorf("limit 1: n=%d has=%v err=%v", n, has, err)
	}
	n, has, err = parse("UPDATE logs SET msg = 'x' WHERE n = 1 LIMIT 0")
	if err != nil || !has || n != 0 {
		t.Errorf("limit 0: n=%d has=%v err=%v", n, has, err)
	}

	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })
	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"UPDATE logs SET msg = 'x' WHERE n = 1 LIMIT 101", 1105},
		{"UPDATE logs SET msg = 'x' WHERE n = 1 LIMIT 1, 2", 1064},
		{"UPDATE logs SET msg = 'x' WHERE n = 1 LIMIT 1 OFFSET 0", 1064},
		{"UPDATE logs SET msg = 'x' WHERE n = 1 LIMIT 1 junk", 1064},
	} {
		_, _, err := parse(tt.sql)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, err, tt.code)
		}
	}
}
