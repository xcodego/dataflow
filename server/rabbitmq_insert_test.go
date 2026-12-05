package server

import (
	"errors"
	"reflect"
	"testing"
)

func TestRabbitInsertCols(t *testing.T) {
	ok := []struct {
		cols     []string
		rk, body int
	}{
		{[]string{"body"}, -1, 0},
		{[]string{"routing_key", "body"}, 0, 1},
		{[]string{"body", "routing_key"}, 1, 0},
	}
	for _, tt := range ok {
		rk, body, err := rabbitInsertCols(tt.cols)
		if err != nil || rk != tt.rk || body != tt.body {
			t.Errorf("rabbitInsertCols(%v) = %d,%d,%v, want %d,%d,nil",
				tt.cols, rk, body, err, tt.rk, tt.body)
		}
	}
	bad := []struct {
		cols []string
		code uint16
	}{
		{[]string{"routing_key"}, 1105},
		{[]string{"exchange", "body"}, 1054},
		{[]string{"body", "value"}, 1054},
		{[]string{"queue", "body"}, 1054},
	}
	for _, tt := range bad {
		_, _, err := rabbitInsertCols(tt.cols)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("rabbitInsertCols(%v) = %v, want code %d", tt.cols, err, tt.code)
		}
	}
}

func TestRabbitInsertMessage(t *testing.T) {
	rk, body, err := rabbitInsertMessage([]any{"hi"}, -1, 0, 1)
	if err != nil || rk != "" || string(body) != "hi" {
		t.Fatalf("body only: %q %q %v", rk, body, err)
	}
	rk, body, err = rabbitInsertMessage([]any{"orders.*", "v"}, 0, 1, 1)
	if err != nil || rk != "orders.*" || string(body) != "v" {
		t.Fatalf("rk+body: %q %q %v", rk, body, err)
	}
	rk, body, err = rabbitInsertMessage([]any{nil, "v"}, 0, 1, 1)
	if err != nil || rk != "" || string(body) != "v" {
		t.Fatalf("null rk: %q %q %v", rk, body, err)
	}
	_, _, err = rabbitInsertMessage([]any{nil}, -1, 0, 2)
	var me *mysqlError
	if err == nil || !errors.As(err, &me) || me.code != 1048 {
		t.Fatalf("null body: %v, want 1048", err)
	}
}

func TestParseRabbitInsert(t *testing.T) {
	st, err := parseRabbitInsertSQL(t, "INSERT INTO orders.events (routing_key, body) VALUES ('rk', 'v'), (NULL, 1)")
	if err != nil {
		t.Fatal(err)
	}
	if st.table != "orders.events" {
		t.Fatalf("table: %q", st.table)
	}
	rk, body, err := rabbitInsertCols(st.cols)
	if err != nil || rk != 0 || body != 1 {
		t.Fatalf("cols: %d %d %v", rk, body, err)
	}
	if !reflect.DeepEqual(st.rows, [][]any{{"rk", "v"}, {nil, int64(1)}}) {
		t.Fatalf("rows: %#v", st.rows)
	}
	gotRk, gotBody, err := rabbitInsertMessage(st.rows[1], rk, body, 2)
	if err != nil || gotRk != "" || string(gotBody) != "1" {
		t.Fatalf("row2: %q %q %v", gotRk, gotBody, err)
	}
}

func parseRabbitInsertSQL(t *testing.T, sql string) (*insertStmt, error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		t.Fatal(err)
	}
	p := &parser{toks: toks}
	if !p.kw("INSERT") {
		t.Fatal("expected INSERT")
	}
	return parseRabbitInsert(p)
}
