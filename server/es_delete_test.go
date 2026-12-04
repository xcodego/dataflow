package server

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
)

// DELETE 转成 _delete_by_query 请求：检查路径、查询，以及 es 返回结果的处理。
func TestDeleteES(t *testing.T) {
	c, buf := newTestConn(t)
	var mu sync.Mutex
	var hits []string
	var deleteURL string
	var deleteBody map[string]any
	deleteStatus, deleteResp := http.StatusOK, ""
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			io.WriteString(w, `{"cluster_name":"test"}`)
		case "/logs/_mapping":
			io.WriteString(w, `{"logs":{"mappings":{"properties":{
				"msg":{"type":"text"},
				"level":{"type":"keyword"},
				"n":{"type":"long"},
				"user":{"properties":{"id":{"type":"long"}}}}}}}`)
		case "/logs/_delete_by_query":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode body: %v", err)
			}
			mu.Lock()
			hits = append(hits, r.URL.Path)
			deleteURL, deleteBody = r.URL.RawQuery, body
			status, resp := deleteStatus, deleteResp
			mu.Unlock()
			w.WriteHeader(status)
			io.WriteString(w, resp)
		default:
			mu.Lock()
			hits = append(hits, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error":{"type":"index_not_found_exception"}}`)
		}
	}))
	t.Cleanup(es.Close)
	if got := run(t, c, buf, "CREATE DATABASE e WITH (type='elasticsearch', host='127.0.0.1', port="+itoa(es.Listener.Addr().(*net.TCPAddr).Port)+")"); got.kind != 0 {
		t.Fatalf("create es: %+v", got)
	}
	run(t, c, buf, "USE e")
	setDelete := func(status int, resp string) {
		mu.Lock()
		defer mu.Unlock()
		deleteStatus, deleteResp = status, resp
	}
	resetHits := func() {
		mu.Lock()
		defer mu.Unlock()
		hits = nil
	}

	setDelete(http.StatusOK, `{"deleted":2,"version_conflicts":0,"failures":[]}`)
	got := run(t, c, buf, "DELETE FROM e.logs WHERE level = 'warn'")
	if got.kind != 0 || got.affected != 2 {
		t.Fatalf("delete: %+v", got)
	}
	mu.Lock()
	if deleteURL != "refresh=true&conflicts=proceed" || hits[len(hits)-1] != "/logs/_delete_by_query" {
		t.Errorf("request %q %v", deleteURL, hits)
	}
	wantQuery := map[string]any{"term": map[string]any{"level": "warn"}}
	if got := deleteBody["query"]; !reflect.DeepEqual(got, wantQuery) {
		t.Errorf("query %v, want %v", got, wantQuery)
	}
	mu.Unlock()

	// 嵌套字段条件
	setDelete(http.StatusOK, `{"deleted":1,"version_conflicts":0,"failures":[]}`)
	resetHits()
	if got := run(t, c, buf, "DELETE FROM logs WHERE user.id = 7"); got.kind != 0 || got.affected != 1 {
		t.Fatalf("delete nested: %+v", got)
	}
	mu.Lock()
	if got := deleteBody["query"]; !reflect.DeepEqual(got, map[string]any{"term": map[string]any{"user.id": float64(7)}}) {
		t.Errorf("nested query %v", got)
	}
	mu.Unlock()

	setDelete(http.StatusOK, `{"deleted":1,"version_conflicts":0,"failures":[{"id":"d2","cause":{"type":"version_conflict_engine_exception","reason":"conflict"}}]}`)
	if got := run(t, c, buf, "DELETE FROM logs WHERE level = 'warn'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("failure: %+v", got)
	}
	setDelete(http.StatusOK, `{"deleted":1,"version_conflicts":2,"failures":[]}`)
	if got := run(t, c, buf, "DELETE FROM logs WHERE level = 'warn'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("version conflict: %+v", got)
	}
	setDelete(http.StatusBadRequest, `{"error":"bad"}`)
	if got := run(t, c, buf, "DELETE FROM logs WHERE level = 'warn'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("request status: %+v", got)
	}

	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"DELETE FROM logs", 1105},
		{"DELETE FROM logs WHERE nope = 1", 1054},
		{"DELETE FROM logs WHERE n + 1 = 2", 1105},
		{"DELETE FROM logs WHERE level = 'warn' LIMIT 1", 1064},
		{"DELETE FROM nope WHERE n = 1", 1146},
	} {
		resetHits()
		if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
		mu.Lock()
		if len(hits) > 0 && hits[len(hits)-1] == "/logs/_delete_by_query" {
			t.Errorf("%q: delete request sent", tt.sql)
		}
		mu.Unlock()
	}

	c.user = "nobody"
	if got := run(t, c, buf, "DELETE FROM logs WHERE level = 'warn'"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: %+v", got)
	}
	c.user = "root"
}
