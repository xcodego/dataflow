package server

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// parseInsertSQL 解析一条 INSERT 语句，返回解析结果与错误。
func parseInsertSQL(t *testing.T, sql string) (*insertStmt, error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		t.Fatalf("tokenize %q: %v", sql, err)
	}
	p := &parser{toks: toks}
	if !p.kw("INSERT") {
		t.Fatalf("%q is not an INSERT", sql)
	}
	return parseInsert(p)
}

func TestParseInsert(t *testing.T) {
	ok := []struct {
		sql  string
		rows [][]any
	}{
		{"INSERT INTO logs (msg, n) VALUES ('a', 1), ('b', -2.5)", [][]any{{"a", int64(1)}, {"b", -2.5}}},
		{"insert logs (`user.id`, ok) values (+7, TRUE)", [][]any{{int64(7), true}}},
		{"INSERT INTO db.logs (msg, x) VALUE (NULL, false)", [][]any{{nil, false}}},
		{"INSERT INTO logs (msg) VALUES ('it''s'), ('\\'q\\'')", [][]any{{"it's"}, {"'q'"}}},
		{"INSERT INTO logs (n) VALUES (9223372036854775807), (1e3), (.5)", [][]any{{int64(9223372036854775807)}, {1000.0}, {0.5}}},
	}
	for _, tt := range ok {
		st, err := parseInsertSQL(t, tt.sql)
		if err != nil {
			t.Errorf("%q: %v", tt.sql, err)
			continue
		}
		if !reflect.DeepEqual(st.rows, tt.rows) {
			t.Errorf("%q: rows %#v, want %#v", tt.sql, st.rows, tt.rows)
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"INSERT INTO logs VALUES (1)", 1105},
		{"INSERT INTO logs () VALUES ()", 1064},
		{"INSERT INTO logs SELECT 1", 1105},
		{"INSERT INTO logs (a, a) VALUES (1, 2)", 1110},
		{"INSERT INTO logs (a, b) VALUES (1)", 1136},
		{"INSERT INTO logs (a) VALUES (1, 2)", 1136},
		{"INSERT INTO logs (a) VALUES (NOW())", 1105},
		{"INSERT INTO logs (a) VALUES (1 + 1)", 1064},
		{"INSERT INTO logs (a) VALUES (-'x')", 1064},
		{"INSERT INTO logs (a) VALUES (1e999)", 1264},
		{"INSERT INTO logs (a) VALUES (1) ON DUPLICATE KEY UPDATE a = 2", 1105},
		{"INSERT INTO logs (_id) VALUES (NULL)", 1048},
		{"INSERT INTO logs (`a..b`) VALUES (1)", 1105},
		{"INSERT INTO logs (`.a`) VALUES (1)", 1105},
		{"INSERT INTO logs (a) VALUES (1", 1064},
		{"INSERT INTO logs (a) VALUES (1) (2)", 1064},
		{"INSERT INTO logs (a) VALUES (1),", 1064},
		{"INSERT INTO logs (a) VALUES", 1064},
		{"INSERT INTO logs (a VALUES (1)", 1064},
		{"INSERT INTO logs (a) VALUES (1) junk", 1064},
	}
	for _, tt := range bad {
		_, err := parseInsertSQL(t, tt.sql)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, err, tt.code)
		}
	}

	// 超过 maxInsertRows 行
	rows := make([]string, maxInsertRows+1)
	for i := range rows {
		rows[i] = "(1)"
	}
	if _, err := parseInsertSQL(t, "INSERT INTO logs (a) VALUES "+strings.Join(rows, ",")); err == nil {
		t.Errorf("%d rows accepted", len(rows))
	}
	if _, err := parseInsertSQL(t, "INSERT INTO logs (a) VALUES "+strings.Join(rows[:maxInsertRows], ",")); err != nil {
		t.Errorf("%d rows: %v", maxInsertRows, err)
	}
}

func TestInsertDoc(t *testing.T) {
	doc, err := insertDoc([]string{"_id", "user.id", "user.name", "n"}, []any{"x", int64(7), "bob", nil})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"_id": "x", "user": map[string]any{"id": int64(7), "name": "bob"}, "n": nil}
	if !reflect.DeepEqual(doc, want) {
		t.Errorf("doc %v, want %v", doc, want)
	}

	// 同一路径的前缀既是叶子又是子文档时冲突，两种顺序都要检查
	for _, cols := range [][]string{{"a", "a.b"}, {"a.b", "a"}} {
		if _, err := insertDoc(cols, []any{int64(1), int64(2)}); err == nil {
			t.Errorf("%v: no conflict", cols)
		}
	}
	if _, err := insertDoc([]string{"a", "a.b"}, []any{nil, int64(2)}); err == nil {
		t.Error("NULL prefix: no conflict")
	}
}
