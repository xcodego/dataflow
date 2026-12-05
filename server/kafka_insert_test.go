package server

import (
	"errors"
	"reflect"
	"testing"
)

func TestKafkaInsertCols(t *testing.T) {
	ok := []struct {
		table string
		cols  []string
		key   int
		val   int
	}{
		{"orders", []string{"value"}, -1, 0},
		{"orders", []string{"key", "value"}, 0, 1},
		{"orders", []string{"value", "key"}, 1, 0},
	}
	for _, tt := range ok {
		key, val, err := kafkaInsertCols(tt.table, tt.cols)
		if err != nil || key != tt.key || val != tt.val {
			t.Errorf("kafkaInsertCols(%q, %v) = %d,%d,%v, want %d,%d,nil",
				tt.table, tt.cols, key, val, err, tt.key, tt.val)
		}
	}
	bad := []struct {
		table string
		cols  []string
		code  uint16
	}{
		{"__consumer_offsets", []string{"value"}, 1105},
		{"orders", []string{"key"}, 1105},
		{"orders", []string{"value", "payload"}, 1054},
		{"orders", []string{"msg"}, 1054},
	}
	for _, tt := range bad {
		_, _, err := kafkaInsertCols(tt.table, tt.cols)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("kafkaInsertCols(%q, %v) = %v, want code %d", tt.table, tt.cols, err, tt.code)
		}
	}
}

func TestKafkaInsertMessage(t *testing.T) {
	msg, err := kafkaInsertMessage([]any{"k", "v"}, 0, 1, 1)
	if err != nil || string(msg.Key) != "k" || string(msg.Value) != "v" {
		t.Fatalf("key+value: %+v %v", msg, err)
	}
	msg, err = kafkaInsertMessage([]any{nil, "v"}, 0, 1, 1)
	if err != nil || msg.Key != nil || string(msg.Value) != "v" {
		t.Fatalf("null key: %+v %v", msg, err)
	}
	msg, err = kafkaInsertMessage([]any{"only"}, -1, 0, 1)
	if err != nil || msg.Key != nil || string(msg.Value) != "only" {
		t.Fatalf("value only: %+v %v", msg, err)
	}
	_, err = kafkaInsertMessage([]any{nil}, -1, 0, 2)
	var me *mysqlError
	if err == nil || !errors.As(err, &me) || me.code != 1048 {
		t.Fatalf("null value: %v, want 1048", err)
	}
}

func TestKafkaLiteralBytes(t *testing.T) {
	tests := []struct {
		in   any
		want string
	}{
		{"hi", "hi"},
		{int64(42), "42"},
		{int64(-7), "-7"},
		{1.5, "1.5"},
		{true, "true"},
		{false, "false"},
	}
	for _, tt := range tests {
		got, err := kafkaLiteralBytes(tt.in)
		if err != nil || string(got) != tt.want {
			t.Errorf("kafkaLiteralBytes(%#v) = %q %v, want %q", tt.in, got, err, tt.want)
		}
	}
}

func TestParseKafkaInsert(t *testing.T) {
	st, err := parseInsertSQL(t, "INSERT INTO orders (key, value) VALUES ('a', 'b'), (NULL, 1)")
	if err != nil {
		t.Fatal(err)
	}
	key, val, err := kafkaInsertCols(st.table, st.cols)
	if err != nil || key != 0 || val != 1 {
		t.Fatalf("cols: %d %d %v", key, val, err)
	}
	if !reflect.DeepEqual(st.rows, [][]any{{"a", "b"}, {nil, int64(1)}}) {
		t.Fatalf("rows: %#v", st.rows)
	}
	msg, err := kafkaInsertMessage(st.rows[1], key, val, 2)
	if err != nil || msg.Key != nil || string(msg.Value) != "1" {
		t.Fatalf("row2: %+v %v", msg, err)
	}
}
