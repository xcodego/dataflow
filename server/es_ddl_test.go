package server

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
)

func TestParseESColTypeAndProps(t *testing.T) {
	parse := func(sql string) ([]esColDef, error) {
		toks, err := tokenize(sql)
		if err != nil {
			t.Fatal(err)
		}
		p := &parser{toks: toks}
		if !p.kw("CREATE") || !p.kw("TABLE") {
			t.Fatal(sql)
		}
		if _, err := esIndexName(p); err != nil {
			return nil, err
		}
		cols, err := parseESColList(p)
		if err != nil {
			return nil, err
		}
		if err := parseESTableOptions(p); err != nil {
			return nil, err
		}
		return cols, nil
	}

	cols, err := parse("CREATE TABLE logs (" +
		"`it's` int DEFAULT NULL COMMENT 'es type: integer', " +
		"level VARCHAR(32) DEFAULT NULL COMMENT 'es type: keyword', " +
		"msg TEXT, n BIGINT, ok TINYINT(1), ts DATETIME(3), " +
		"`user.id` BIGINT UNSIGNED, geo JSON COMMENT 'es type: geo_point'" +
		") ENGINE=Elasticsearch DEFAULT CHARSET=utf8mb4")
	if err != nil {
		t.Fatal(err)
	}
	props, err := esMappingProps(cols)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"it's":  map[string]any{"type": "integer"},
		"level": map[string]any{"type": "keyword", "ignore_above": 32},
		"msg":   map[string]any{"type": "text"},
		"n":     map[string]any{"type": "long"},
		"ok":    map[string]any{"type": "boolean"},
		"ts":    map[string]any{"type": "date"},
		"user":  map[string]any{"properties": map[string]any{"id": map[string]any{"type": "unsigned_long"}}},
		"geo":   map[string]any{"type": "geo_point"},
	}
	if !reflect.DeepEqual(props, want) {
		t.Errorf("props %#v, want %#v", props, want)
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"CREATE TABLE t (a INT, a TEXT)", 1060},
		{"CREATE TABLE t (a INT, PRIMARY KEY (a))", 1105},
		{"CREATE TABLE t (_id TEXT)", 1105},
		{"CREATE TABLE t (a DECIMAL(10,2))", 1105},
		{"CREATE TABLE t (a INT UNSIGNED)", 1105},
		{"CREATE TABLE t (a INT, a.b TEXT)", 1105},
		{"CREATE INDEX t ON u (a)", 1105},
	}
	for _, tt := range bad {
		toks, err := tokenize(tt.sql)
		if err != nil {
			t.Fatal(err)
		}
		p := &parser{toks: toks}
		if !p.kw("CREATE") {
			t.Fatal(tt.sql)
		}
		err = func() error {
			if !p.kw("TABLE") {
				return newErr(1105, "HY000", "only CREATE TABLE is supported on elasticsearch")
			}
			if p.kw("IF") {
				if !p.kw("NOT") || !p.kw("EXISTS") {
					return syntaxErr(p.peek().text)
				}
			}
			if _, err := esIndexName(p); err != nil {
				return err
			}
			cols, err := parseESColList(p)
			if err != nil {
				return err
			}
			if _, err := esMappingProps(cols); err != nil {
				return err
			}
			return parseESTableOptions(p)
		}()
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, err, tt.code)
		}
	}
}

func TestCreateAlterES(t *testing.T) {
	c, buf := newTestConn(t)
	var mu sync.Mutex
	var hits []string
	var lastMethod, lastPath string
	var lastBody map[string]any
	putStatus, putResp := http.StatusOK, `{"acknowledged":true}`
	mappingStatus, mappingBody := http.StatusOK, `{"logs":{"mappings":{"properties":{"msg":{"type":"text"}}}}}`
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		hits = append(hits, r.Method+" "+r.URL.Path)
		lastMethod, lastPath = r.Method, r.URL.Path
		lastBody = nil
		if len(body) > 0 {
			_ = json.Unmarshal(body, &lastBody)
		}
		status, resp := putStatus, putResp
		mStatus, mBody := mappingStatus, mappingBody
		mu.Unlock()
		switch {
		case r.URL.Path == "/":
			io.WriteString(w, `{"cluster_name":"test"}`)
		case r.Method == http.MethodPut && r.URL.Path == "/logs":
			w.WriteHeader(status)
			io.WriteString(w, resp)
		case r.Method == http.MethodPut && r.URL.Path == "/logs/_mapping":
			w.WriteHeader(status)
			io.WriteString(w, resp)
		case r.Method == http.MethodGet && r.URL.Path == "/logs/_mapping":
			w.WriteHeader(mStatus)
			io.WriteString(w, mBody)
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
	setPut := func(status int, resp string) {
		mu.Lock()
		defer mu.Unlock()
		putStatus, putResp = status, resp
	}
	body := func() map[string]any {
		mu.Lock()
		defer mu.Unlock()
		return lastBody
	}

	// CREATE TABLE：嵌套字段、类型映射、表选项
	setPut(http.StatusOK, `{"acknowledged":true,"index":"logs"}`)
	got := run(t, c, buf, "CREATE TABLE e.logs (msg TEXT, level VARCHAR(32), `user.id` BIGINT, ok TINYINT(1)) ENGINE=Elasticsearch DEFAULT CHARSET=utf8mb4")
	if got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	mu.Lock()
	if lastMethod != http.MethodPut || lastPath != "/logs" {
		t.Errorf("request %s %s", lastMethod, lastPath)
	}
	mu.Unlock()
	wantProps := map[string]any{
		"msg":   map[string]any{"type": "text"},
		"level": map[string]any{"type": "keyword", "ignore_above": float64(32)},
		"user":  map[string]any{"properties": map[string]any{"id": map[string]any{"type": "long"}}},
		"ok":    map[string]any{"type": "boolean"},
	}
	if got := body()["mappings"].(map[string]any)["properties"]; !reflect.DeepEqual(got, wantProps) {
		t.Errorf("create props %#v", got)
	}

	// 已存在：1050；IF NOT EXISTS 成功
	setPut(http.StatusBadRequest, `{"error":{"type":"resource_already_exists_exception","reason":"exists"}}`)
	if got := run(t, c, buf, "CREATE TABLE logs (msg TEXT)"); got.kind != 0xff || got.code != 1050 {
		t.Errorf("exists: %+v", got)
	}
	if got := run(t, c, buf, "CREATE TABLE IF NOT EXISTS logs (msg TEXT)"); got.kind != 0 {
		t.Errorf("if not exists: %+v", got)
	}

	// ALTER TABLE ADD
	setPut(http.StatusOK, `{"acknowledged":true}`)
	got = run(t, c, buf, "ALTER TABLE logs ADD COLUMN n BIGINT, ADD `user.name` TEXT")
	if got.kind != 0 {
		t.Fatalf("alter: %+v", got)
	}
	mu.Lock()
	if lastPath != "/logs/_mapping" {
		t.Errorf("alter path %s", lastPath)
	}
	mu.Unlock()
	wantAlter := map[string]any{
		"n":    map[string]any{"type": "long"},
		"user": map[string]any{"properties": map[string]any{"name": map[string]any{"type": "text"}}},
	}
	if got := body()["properties"]; !reflect.DeepEqual(got, wantAlter) {
		t.Errorf("alter props %#v", got)
	}

	// 列已存在：1060，不发 PUT _mapping（会先 GET mapping）
	mu.Lock()
	hits = nil
	mu.Unlock()
	if got := run(t, c, buf, "ALTER TABLE logs ADD msg TEXT"); got.kind != 0xff || got.code != 1060 {
		t.Errorf("dup column: %+v", got)
	}
	mu.Lock()
	for _, h := range hits {
		if h == "PUT /logs/_mapping" {
			t.Errorf("dup column sent mapping update: %v", hits)
		}
	}
	mu.Unlock()

	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"CREATE INDEX x ON logs (msg)", 1105},
		{"ALTER TABLE logs DROP COLUMN msg", 1105},
		{"ALTER TABLE logs MODIFY msg INT", 1105},
		{"ALTER TABLE nope ADD a INT", 1146},
		{"CREATE TABLE logs (a INT, a TEXT)", 1060},
	} {
		if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
	}

	c.user = "nobody"
	if got := run(t, c, buf, "CREATE TABLE t2 (a INT)"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege create: %+v", got)
	}
	if got := run(t, c, buf, "ALTER TABLE logs ADD x INT"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege alter: %+v", got)
	}
	c.user = "root"
}
