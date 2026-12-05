package server

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"dataflow/app"
)

func TestCheckRabbit(t *testing.T) {
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })

	tests := []struct {
		cmd      string
		need     perm
		wantCode uint16
	}{
		{"QUEUES", permRead, 0},
		{"queues", permRead, 0},
		{"QUEUES x", perm{}, 1064},
		{"EXCHANGES", permRead, 0},
		{"exchanges", permRead, 0},
		{"EXCHANGES x", perm{}, 1064},
		{"PUBLISH q v", permWrite, 0},
		{"PUBLISH ex rk v", permWrite, 0},
		{"PUBLISH q", perm{}, 1064},
		{"PUBLISH", perm{}, 1064},
		{"CONSUME q 1", permRead, 0},
		{"CONSUME q 1 ACK", permRead, 0},
		{"CONSUME q 1 ack", permRead, 0},
		{"CONSUME q 0", perm{}, 1064},
		{"CONSUME q -1", perm{}, 1064},
		{"CONSUME q x", perm{}, 1064},
		{"CONSUME q 101", perm{}, 1105},
		{"CONSUME q 1 COMMIT", perm{}, 1064},
		{"CONSUME q 1 ACK x", perm{}, 1064},
		{"CONSUME q", perm{}, 1064},
		{"CONSUME", perm{}, 1064},
		{"DELETE testx 10", permWrite, 0},
		{"DELETE testx 1", permWrite, 0},
		{"DELETE testx 0", perm{}, 1064},
		{"DELETE testx -1", perm{}, 1064},
		{"DELETE testx x", perm{}, 1064},
		{"DELETE testx 101", perm{}, 1105},
		{"DELETE testx", perm{}, 1064},
		{"DELETE", perm{}, 1064},
		{"DELETE FROM t", perm{}, 1064},
		{"SELECT * FROM t", perm{}, 1064},
		{"TOPICS", perm{}, 1064},
		{"PRODUCE t v", perm{}, 1064},
		{"GET k", perm{}, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.cmd, func(t *testing.T) {
			got, err := checkRabbit(strings.Fields(tt.cmd))
			if code := errCode(err); code != tt.wantCode {
				t.Fatalf("checkRabbit(%q) code = %d (%v), want %d", tt.cmd, code, err, tt.wantCode)
			}
			if tt.wantCode == 0 && got != tt.need {
				t.Errorf("checkRabbit(%q) = %v, want %v", tt.cmd, got, tt.need)
			}
		})
	}
	if _, err := checkRabbit([]string{"PUBLISH", "", "v"}); errCode(err) != 1064 {
		t.Errorf("empty queue: %v", err)
	}
	if _, err := checkRabbit([]string{"CONSUME", "", "1"}); errCode(err) != 1064 {
		t.Errorf("empty consume queue: %v", err)
	}
}

func TestRabbitExchanges(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != "/api/exchanges/%2F" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		io.WriteString(w, `[
			{"name":"events","type":"fanout","durable":false,"auto_delete":true,"internal":false},
			{"name":"","type":"direct","durable":true,"auto_delete":false,"internal":false},
			{"name":"amq.topic","type":"topic","durable":true,"auto_delete":false,"internal":false},
			{"name":"orders","type":"topic","durable":true,"auto_delete":false,"internal":false}
		]`)
	}))
	t.Cleanup(srv.Close)

	db := &app.Database{Name: "rmq", Type: "rabbitmq", Rabbit: &app.RabbitClient{
		ManagementURL: srv.URL,
		HTTP:          srv.Client(),
		Vhost:         "/",
	}}

	c, buf := newTestConn(t)
	got := callRabbitExchanges(t, c, buf, db, "", false)
	wantCols := []string{"exchange", "type", "durable", "auto_delete", "internal"}
	wantRows := [][]string{
		{"events", "fanout", "false", "true", "false"},
		{"orders", "topic", "true", "false", "false"},
	}
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, wantCols) || !reflect.DeepEqual(got.rows, wantRows) {
		t.Fatalf("exchanges: %+v", got)
	}

	got = callRabbitExchanges(t, c, buf, db, "o%", true)
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"orders", "topic", "true", "false", "false"}}) {
		t.Fatalf("exchanges like: %+v", got)
	}
}

func TestShowRabbitQueueBindings(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/textx":
			io.WriteString(w, `{
				"name":"textx","state":"running","durable":true,"auto_delete":false,"exclusive":false,
				"messages":12,"messages_ready":10,"messages_unacknowledged":2,"consumers":3,"memory":4096
			}`)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/emptyq":
			io.WriteString(w, `{
				"name":"emptyq","state":"running","durable":false,"auto_delete":true,"exclusive":false,
				"messages":0,"messages_ready":0,"messages_unacknowledged":0,"consumers":0,"memory":100
			}`)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/missing":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/textx/bindings":
			io.WriteString(w, `[
				{"source":"ev.b","destination":"textx","destination_type":"queue","routing_key":"k2","properties_key":"k2"},
				{"source":"","destination":"textx","destination_type":"queue","routing_key":"textx","properties_key":"textx"},
				{"source":"ev.a","destination":"textx","destination_type":"queue","routing_key":"k1","properties_key":"k1"},
				{"source":"ev.a","destination":"textx","destination_type":"queue","routing_key":"","properties_key":"~"}
			]`)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/emptyq/bindings":
			io.WriteString(w, `[{"source":"","destination":"emptyq","destination_type":"queue","routing_key":"emptyq","properties_key":"emptyq"}]`)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, "missing "+r.URL.EscapedPath())
		}
	}))
	t.Cleanup(srv.Close)

	db := &app.Database{Name: "rmq", Type: "rabbitmq", Rabbit: &app.RabbitClient{
		ManagementURL: srv.URL,
		HTTP:          srv.Client(),
		Vhost:         "/",
	}}
	c, buf := newTestConn(t)

	buf.Reset()
	c.seq = 1
	if err := c.showRabbitQueueBindings(context.Background(), db, "textx"); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	got := parsePackets(t, buf.Bytes())
	wantCols := []string{
		"exchange", "routing_key",
		"messages", "messages_ready", "messages_unacked",
		"consumers", "state", "durable", "auto_delete", "exclusive", "memory",
	}
	stats := []string{"12", "10", "2", "3", "running", "true", "false", "false", "4096"}
	wantRows := [][]string{
		append([]string{"ev.a", ""}, stats...),
		append([]string{"ev.a", "k1"}, stats...),
		append([]string{"ev.b", "k2"}, stats...),
	}
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, wantCols) || !reflect.DeepEqual(got.rows, wantRows) {
		t.Fatalf("status textx: %+v", got)
	}

	buf.Reset()
	c.seq = 1
	if err := c.showRabbitQueueBindings(context.Background(), db, "emptyq"); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	got = parsePackets(t, buf.Bytes())
	wantEmpty := [][]string{{"NULL", "NULL", "0", "0", "0", "0", "running", "false", "true", "false", "100"}}
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, wantEmpty) {
		t.Fatalf("status emptyq: %+v", got)
	}

	buf.Reset()
	c.seq = 1
	err := c.showRabbitQueueBindings(context.Background(), db, "missing")
	if code := errCode(err); code != 1146 {
		t.Fatalf("missing queue: %v code=%d", err, code)
	}
}

func TestShowExchanges(t *testing.T) {
	c, buf := newTestConn(t)
	redisPort := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE r WITH (type='redis', host='127.0.0.1', port="+redisPort+")"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}

	tests := []struct {
		sql      string
		wantKind byte
		wantCode uint16
	}{
		{"SHOW EXCHANGES", 0xff, 1046},
		{"SHOW EXCHANGES FROM nope", 0xff, 1049},
		{"SHOW EXCHANGES FROM r", 0xff, 1105},
		{"SHOW EXCHANGES LIKE x", 0xff, 1064},
		{"SHOW EXCHANGES LIKE 'x' junk", 0xff, 1064},
		{"SHOW FULL EXCHANGES", 0xff, 1105},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d (%v)",
					tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode, got)
			}
		})
	}
}

func callRabbitExchanges(t *testing.T, c *conn, buf *bytes.Buffer, db *app.Database, like string, hasLike bool) reply {
	t.Helper()
	buf.Reset()
	c.seq = 1
	if err := c.rabbitExchanges(context.Background(), db, like, hasLike); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	return parsePackets(t, buf.Bytes())
}

func parsePackets(t *testing.T, b []byte) reply {
	t.Helper()
	var pkts [][]byte
	for len(b) > 0 {
		n := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
		pkts = append(pkts, b[4:4+n])
		b = b[4+n:]
	}
	if len(pkts) == 0 {
		t.Fatal("empty reply")
	}
	switch pkts[0][0] {
	case 0x00:
		return reply{kind: 0, affected: uint64(pkts[0][1])}
	case 0xff:
		return reply{kind: 0xff, code: uint16(pkts[0][1]) | uint16(pkts[0][2])<<8}
	}
	ncols, _, ok := readLenencInt(pkts[0])
	if !ok {
		t.Fatalf("bad column count packet %v", pkts[0])
	}
	r := reply{kind: 'r'}
	for _, p := range pkts[1 : 1+int(ncols)] {
		var name []byte
		for i := 0; i < 5; i++ {
			name, p, _ = readLenenc(p)
		}
		r.cols = append(r.cols, string(name))
	}
	for _, p := range pkts[2+int(ncols) : len(pkts)-1] {
		var row []string
		for len(p) > 0 {
			if p[0] == 0xfb {
				row = append(row, "NULL")
				p = p[1:]
				continue
			}
			var v []byte
			v, p, _ = readLenenc(p)
			row = append(row, string(v))
		}
		r.rows = append(r.rows, row)
	}
	return r
}
