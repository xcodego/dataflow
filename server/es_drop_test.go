package server

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// DROP TABLE 转成 DELETE /index：检查路径与 IF EXISTS、不存在、权限。
func TestDropES(t *testing.T) {
	c, buf := newTestConn(t)
	var mu sync.Mutex
	var hits []string
	deleteStatus := http.StatusOK
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			io.WriteString(w, `{"cluster_name":"test"}`)
			return
		}
		mu.Lock()
		hits = append(hits, r.Method+" "+r.URL.Path)
		status := deleteStatus
		mu.Unlock()
		if r.Method == http.MethodDelete {
			w.WriteHeader(status)
			if status == http.StatusOK {
				io.WriteString(w, `{"acknowledged":true}`)
			} else if status == http.StatusNotFound {
				io.WriteString(w, `{"error":{"type":"index_not_found_exception"}}`)
			} else {
				io.WriteString(w, `{"error":"bad"}`)
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(es.Close)
	if got := run(t, c, buf, "CREATE DATABASE e WITH (type='elasticsearch', host='127.0.0.1', port="+itoa(es.Listener.Addr().(*net.TCPAddr).Port)+")"); got.kind != 0 {
		t.Fatalf("create es: %+v", got)
	}
	run(t, c, buf, "USE e")
	setStatus := func(status int) {
		mu.Lock()
		defer mu.Unlock()
		deleteStatus = status
	}
	resetHits := func() {
		mu.Lock()
		defer mu.Unlock()
		hits = nil
	}

	setStatus(http.StatusOK)
	if got := run(t, c, buf, "DROP TABLE e.logs"); got.kind != 0 {
		t.Fatalf("drop: %+v", got)
	}
	mu.Lock()
	if len(hits) == 0 || hits[len(hits)-1] != "DELETE /logs" {
		t.Errorf("hits %v", hits)
	}
	mu.Unlock()

	// 不存在：1146；IF EXISTS 成功
	setStatus(http.StatusNotFound)
	resetHits()
	if got := run(t, c, buf, "DROP TABLE logs"); got.kind != 0xff || got.code != 1146 {
		t.Errorf("missing: %+v", got)
	}
	if got := run(t, c, buf, "DROP TABLE IF EXISTS logs"); got.kind != 0 {
		t.Errorf("if exists: %+v", got)
	}

	// 其它错误
	setStatus(http.StatusBadRequest)
	if got := run(t, c, buf, "DROP TABLE logs"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("bad status: %+v", got)
	}

	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"DROP INDEX logs", 1105},
		{"DROP TABLE logs, other", 1105},
		{"DROP TABLE `a,b`", 1146}, // 逗号会匹配多个 index，当作表不存在
	} {
		resetHits()
		if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
		mu.Lock()
		if len(hits) > 0 {
			t.Errorf("%q: request sent %v", tt.sql, hits)
		}
		mu.Unlock()
	}

	// DROP DATABASE 由网关处理，不转发到 es
	resetHits()
	if got := run(t, c, buf, "DROP DATABASE e"); got.kind != 0 {
		t.Fatalf("drop database: %+v", got)
	}
	mu.Lock()
	sent := append([]string(nil), hits...)
	mu.Unlock()
	if len(sent) > 0 {
		t.Errorf("DROP DATABASE forwarded to es: %v", sent)
	}

	// 重建后测权限
	if got := run(t, c, buf, "CREATE DATABASE e WITH (type='elasticsearch', host='127.0.0.1', port="+itoa(es.Listener.Addr().(*net.TCPAddr).Port)+")"); got.kind != 0 {
		t.Fatalf("recreate es: %+v", got)
	}
	run(t, c, buf, "USE e")
	c.user = "nobody"
	if got := run(t, c, buf, "DROP TABLE logs"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: %+v", got)
	}
	c.user = "root"
}
