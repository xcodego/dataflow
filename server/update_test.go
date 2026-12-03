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
