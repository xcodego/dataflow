package server

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sync"
	"testing"
)

// UPDATE 转成 _update_by_query 请求：检查路径、查询与脚本、参数的转换，以及 es 返回结果的处理。
func TestUpdateES(t *testing.T) {
	c, buf := newTestConn(t)
	var mu sync.Mutex
	var hits []string
	var updateURL string
	var updateBody map[string]any
	updateStatus, updateResp := http.StatusOK, ""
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
		case "/logs/_update_by_query":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode body: %v", err)
			}
			mu.Lock()
			hits = append(hits, r.URL.Path)
			updateURL, updateBody = r.URL.RawQuery, body
			status, resp := updateStatus, updateResp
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
	setUpdate := func(status int, resp string) {
		mu.Lock()
		defer mu.Unlock()
		updateStatus, updateResp = status, resp
	}
	resetHits := func() {
		mu.Lock()
		defer mu.Unlock()
		hits = nil
	}

	// 字段值与嵌套字段：日期按 UTC 转为 RFC 3339，user.id 只改该字段，脚本中的列名经过转义
	setUpdate(http.StatusOK, `{"updated":2,"version_conflicts":0,"failures":[]}`)
	got := run(t, c, buf, "UPDATE e.logs SET msg = 'x', user.id = 7, ts = '2024-01-02 03:04:05' WHERE level = 'warn'")
	if got.kind != 0 || got.affected != 2 {
		t.Fatalf("update: %+v", got)
	}
	mu.Lock()
	if q, _ := url.ParseQuery(updateURL); q.Get("refresh") != "true" || q.Get("conflicts") != "proceed" || q.Get("max_docs") != "" ||
		hits[len(hits)-1] != "/logs/_update_by_query" {
		t.Errorf("request %q %v", updateURL, hits)
	}
	wantScript := "ctx._source['msg'] = params.v0; " +
		"if (ctx._source['user'] == null) { ctx._source['user'] = new HashMap(); } ctx._source['user']['id'] = params.v1; " +
		"ctx._source['ts'] = params.v2; "
	if got := updateBody["script"].(map[string]any)["source"]; got != wantScript {
		t.Errorf("script:\n%v\nwant:\n%s", got, wantScript)
	}
	wantParams := map[string]any{"v0": "x", "v1": float64(7), "v2": "2024-01-02T03:04:05Z"}
	if got := updateBody["script"].(map[string]any)["params"]; !reflect.DeepEqual(got, wantParams) {
		t.Errorf("params %v, want %v", got, wantParams)
	}
	wantQuery := map[string]any{"term": map[string]any{"level": "warn"}}
	if got := updateBody["query"]; !reflect.DeepEqual(got, wantQuery) {
		t.Errorf("query %v, want %v", got, wantQuery)
	}
	mu.Unlock()

	// 布尔与 NULL：TRUE、FALSE、NULL 按 JSON 原样发送；没有 WHERE 以外的条件时匹配全部文档
	setUpdate(http.StatusOK, `{"updated":0,"version_conflicts":0,"failures":[]}`)
	resetHits()
	if got := run(t, c, buf, "UPDATE logs SET ok = FALSE, msg = NULL WHERE n >= 0"); got.kind != 0 || got.affected != 0 {
		t.Fatalf("update bool and null: %+v", got)
	}
	mu.Lock()
	if got := updateBody["script"].(map[string]any)["params"]; !reflect.DeepEqual(got, map[string]any{"v0": false, "v1": nil}) {
		t.Errorf("params %v", got)
	}
	mu.Unlock()

	// es 返回单个文档失败：报告失败的文档与已更新的数量
	setUpdate(http.StatusOK, `{"updated":1,"version_conflicts":0,"failures":[{"id":"d2","cause":{"type":"mapper_parsing_exception","reason":"bad"}}]}`)
	if got := run(t, c, buf, "UPDATE logs SET n = 'x' WHERE level = 'warn'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("failure: %+v", got)
	}
	// 文档在更新期间被其它写入修改：跳过并报告
	setUpdate(http.StatusOK, `{"updated":1,"version_conflicts":2,"failures":[]}`)
	if got := run(t, c, buf, "UPDATE logs SET n = 1 WHERE level = 'warn'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("version conflict: %+v", got)
	}
	// 整个请求失败
	setUpdate(http.StatusBadRequest, `{"error":"bad"}`)
	if got := run(t, c, buf, "UPDATE logs SET n = 1 WHERE level = 'warn'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("request status: %+v", got)
	}

	// LIMIT：max_docs 生效；LIMIT 0 不发请求
	setUpdate(http.StatusOK, `{"updated":1,"version_conflicts":0,"failures":[]}`)
	resetHits()
	if got := run(t, c, buf, "UPDATE logs SET n = 1 WHERE level = 'warn' LIMIT 1"); got.kind != 0 || got.affected != 1 {
		t.Fatalf("update limit 1: %+v", got)
	}
	mu.Lock()
	if q, _ := url.ParseQuery(updateURL); q.Get("max_docs") != "1" || q.Get("refresh") != "true" {
		t.Errorf("limit 1 query %q", updateURL)
	}
	mu.Unlock()
	resetHits()
	if got := run(t, c, buf, "UPDATE logs SET n = 1 WHERE level = 'warn' LIMIT 0"); got.kind != 0 || got.affected != 0 {
		t.Fatalf("update limit 0: %+v", got)
	}
	mu.Lock()
	if len(hits) > 0 && hits[len(hits)-1] == "/logs/_update_by_query" {
		t.Errorf("limit 0: update request sent: %v", hits)
	}
	mu.Unlock()

	// 下面的错误都在发送 _update_by_query 之前返回
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })
	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"UPDATE logs SET msg = 'x'", 1105},
		{"UPDATE logs SET _id = 'x' WHERE level = 'warn'", 1105},
		{"UPDATE logs SET nope = 1 WHERE level = 'warn'", 1054},
		{"UPDATE logs SET user = 1 WHERE level = 'warn'", 1054},
		{"UPDATE logs SET n = 1 WHERE nope = 1", 1054},
		{"UPDATE logs SET n = 1 WHERE n + 1 = 2", 1105},
		{"UPDATE logs SET n = 1 WHERE level = 'warn' LIMIT 101", 1105},
		{"UPDATE logs SET n = 1 WHERE level = 'warn' LIMIT 1, 2", 1064},
		{"UPDATE nope SET n = 1 WHERE n = 1", 1146},
	} {
		resetHits()
		if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
		mu.Lock()
		if len(hits) > 0 && hits[len(hits)-1] == "/logs/_update_by_query" {
			t.Errorf("%q: update request sent", tt.sql)
		}
		mu.Unlock()
	}

	// 没有 WRITE 权限时在读取 mapping 之前拒绝
	c.user = "nobody"
	if got := run(t, c, buf, "UPDATE logs SET n = 1 WHERE level = 'warn'"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: %+v", got)
	}
	c.user = "root"
}
