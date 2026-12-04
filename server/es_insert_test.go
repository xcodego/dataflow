package server

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
)

// INSERT 转成 _bulk 请求：检查请求的路径、Content-Type 与每行的内容，以及错误的转换。
func TestInsertES(t *testing.T) {
	c, buf := newTestConn(t)
	var mu sync.Mutex
	var path, contentType string
	var lastBody []byte
	bulkStatus, bulkResp := http.StatusOK, ""
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			io.WriteString(w, `{"cluster_name":"test"}`)
		case "/logs/_mapping":
			io.WriteString(w, `{"logs":{"mappings":{"properties":{
				"msg":{"type":"text"},
				"level":{"type":"keyword"},
				"ts":{"type":"date"},
				"n":{"type":"long"},
				"ok":{"type":"boolean"},
				"user":{"properties":{"id":{"type":"long"}}}}}}}`)
		case "/logs/_bulk":
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			path, contentType, lastBody = r.URL.Path, r.Header.Get("Content-Type"), body
			status, resp := bulkStatus, bulkResp
			mu.Unlock()
			w.WriteHeader(status)
			io.WriteString(w, resp)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error":{"type":"index_not_found_exception"}}`)
		}
	}))
	t.Cleanup(es.Close)
	if got := run(t, c, buf, "CREATE DATABASE e WITH (type='elasticsearch', host='127.0.0.1', port="+itoa(es.Listener.Addr().(*net.TCPAddr).Port)+")"); got.kind != 0 {
		t.Fatalf("create es: %+v", got)
	}
	run(t, c, buf, "USE e")
	setBulk := func(status int, resp string) {
		mu.Lock()
		defer mu.Unlock()
		bulkStatus, bulkResp = status, resp
	}
	body := func() string {
		mu.Lock()
		defer mu.Unlock()
		if path != "/logs/_bulk" || contentType != "application/x-ndjson" {
			t.Fatalf("request %s %q", path, contentType)
		}
		return string(lastBody)
	}

	// 两行：_id 作为文档 id，嵌套列展开，日期按 UTC 转为 RFC 3339，TRUE 为布尔，NULL 为 null
	setBulk(http.StatusOK, `{"errors":false,"items":[{"create":{"status":201}},{"create":{"status":201}}]}`)
	got := run(t, c, buf, "INSERT INTO e.logs (_id, msg, n, ok, ts, user.id) VALUES ('d1', 'hi', 1, TRUE, '2024-01-02 03:04:05', 7), ('d2', NULL, -2.5, FALSE, '2024-01-03T00:00:00+08:00', 8)")
	if got.kind != 0 || got.affected != 2 {
		t.Fatalf("insert: %+v", got)
	}
	want := `{"create":{"_id":"d1"}}
{"msg":"hi","n":1,"ok":true,"ts":"2024-01-02T03:04:05Z","user":{"id":7}}
{"create":{"_id":"d2"}}
{"msg":null,"n":-2.5,"ok":false,"ts":"2024-01-02T16:00:00Z","user":{"id":8}}
`
	if got := body(); got != want {
		t.Errorf("bulk body:\n%s\nwant:\n%s", got, want)
	}

	// 没有 _id：由 es 生成 id
	setBulk(http.StatusOK, `{"errors":false,"items":[{"create":{"status":201}}]}`)
	if got := run(t, c, buf, "INSERT INTO logs (msg) VALUES ('x')"); got.kind != 0 || got.affected != 1 {
		t.Fatalf("insert without id: %+v", got)
	}
	if got := body(); got != "{\"create\":{}}\n{\"msg\":\"x\"}\n" {
		t.Errorf("body without id: %q", got)
	}

	// 错误：列名必须指定、列必须在 mapping 中、索引必须存在；这些错误都在请求 es 之前返回
	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"INSERT INTO logs VALUES ('x')", 1105},
		{"INSERT INTO logs (msg, nope) VALUES ('x', 1)", 1054},
		{"INSERT INTO logs (user) VALUES ('{}')", 1054},
		{"INSERT INTO nope (msg) VALUES ('x')", 1146},
	} {
		if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
	}

	// es 返回 409：_id 已存在，返回 1062
	setBulk(http.StatusOK, `{"errors":true,"items":[{"create":{"status":409,"error":{"type":"version_conflict_engine_exception","reason":"exists"}}}]}`)
	if got := run(t, c, buf, "INSERT INTO logs (_id, msg) VALUES ('d1', 'dup')"); got.kind != 0xff || got.code != 1062 {
		t.Errorf("duplicate: %+v", got)
	}
	// 其它单行错误（如类型不符）返回 1105
	setBulk(http.StatusOK, `{"errors":true,"items":[{"create":{"status":400,"error":{"type":"mapper_parsing_exception","reason":"bad"}}}]}`)
	if got := run(t, c, buf, "INSERT INTO logs (n) VALUES ('x')"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("mapping error: %+v", got)
	}
	// 整个请求失败
	setBulk(http.StatusBadRequest, `{"error":"bad"}`)
	if got := run(t, c, buf, "INSERT INTO logs (msg) VALUES ('x')"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("bulk status: %+v", got)
	}
	// 没有 WRITE 权限时在读取 mapping 之前拒绝
	c.user = "nobody"
	if got := run(t, c, buf, "INSERT INTO logs (msg) VALUES ('x')"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: %+v", got)
	}
	c.user = "root"
}

// 列名检查在写入之前完成：未知列时只读取 mapping，不发送 _bulk。
func TestInsertESNoBulkOnUnknownColumn(t *testing.T) {
	var mu sync.Mutex
	var hits []string
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			// 建连时的 ping
			io.WriteString(w, `{"cluster_name":"test"}`)
			return
		}
		mu.Lock()
		hits = append(hits, r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/logs/_mapping" {
			io.WriteString(w, `{"logs":{"mappings":{"properties":{"msg":{"type":"text"}}}}}`)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(es.Close)
	c, buf := newTestConn(t)
	if got := run(t, c, buf, "CREATE DATABASE e WITH (type='elasticsearch', host='127.0.0.1', port="+itoa(es.Listener.Addr().(*net.TCPAddr).Port)+")"); got.kind != 0 {
		t.Fatalf("create es: %+v", got)
	}
	if got := run(t, c, buf, "USE e INSERT INTO e.logs (msg, nope) VALUES ('x', 1)"); got.code != 1054 {
		t.Fatalf("unknown column: %+v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(hits, []string{"/logs/_mapping"}) {
		t.Errorf("requests %v, want only the mapping read", hits)
	}
}
