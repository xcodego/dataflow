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

// es 库的 SELECT 转成 _search 请求：检查生成的请求体与结果转换。
func TestSelectES(t *testing.T) {
	c, buf := newTestConn(t)
	var mu sync.Mutex
	var lastBody []byte
	searchResp := `{"hits":{"total":{"value":0},"hits":[]}}`
	searchStatus := http.StatusOK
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
				"tags":{"type":"keyword"},
				"attrs":{"type":"flattened"},
				"user":{"properties":{"id":{"type":"long"}}}}}}}`)
		case "/logs/_search":
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			lastBody = body
			resp, status := searchResp, searchStatus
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
	setResp := func(status int, resp string) {
		mu.Lock()
		defer mu.Unlock()
		searchStatus, searchResp = status, resp
	}
	request := func(t *testing.T) any {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		var v any
		if err := json.Unmarshal(lastBody, &v); err != nil {
			t.Fatalf("request body %q: %v", lastBody, err)
		}
		return v
	}
	parse := func(t *testing.T, s string) any {
		t.Helper()
		var v any
		if err := json.Unmarshal([]byte(s), &v); err != nil {
			t.Fatalf("expected body %q: %v", s, err)
		}
		return v
	}

	// 请求体与结果转换
	setResp(200, `{"hits":{"total":{"value":2},"hits":[
		{"_source":{"level":"warn","user":{"id":9007199254740993},"ok":true}},
		{"_source":{"level":"info"}}]}}`)
	got := run(t, c, buf, "USE e SELECT level, user.id AS uid, ok FROM e.logs WHERE level = 'warn' AND (n >= 10 OR msg = 'hello world') "+
		"ORDER BY ts DESC, n LIMIT 5, 10")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"level", "uid", "ok"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"warn", "9007199254740993", "1"}, {"info", "NULL", "NULL"}}) {
		t.Fatalf("select: %+v", got)
	}
	want := `{"query":{"bool":{"filter":[{"term":{"level":"warn"}},{"bool":{"should":[{"range":{"n":{"gte":10}}},
		{"match_phrase":{"msg":"hello world"}}],"minimum_should_match":1}}]}},
		"from":5,"size":10,"track_total_hits":false,"_source":["level","user.id","ok"],
		"sort":[{"ts":{"order":"desc","missing":"_last"}},{"n":{"order":"asc","missing":"_first"}}]}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("body = %v\nwant %s", got, want)
	}

	// SELECT * 按 mapping 展开；object 字段取整个对象；USE 之后可省略库名
	setResp(200, `{"hits":{"total":{"value":1},"hits":[{"_source":{"level":"warn","user":{"id":7},"tags":["a"]}}]}}`)
	run(t, c, buf, "USE e")
	got = run(t, c, buf, "select * from logs limit 1")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"attrs", "level", "msg", "n", "ok", "tags", "ts", "user.id"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"NULL", "warn", "NULL", "NULL", "NULL", `["a"]`, "NULL", "7"}}) {
		t.Errorf("select *: %+v", got)
	}
	got = run(t, c, buf, "SELECT user FROM logs LIMIT 1;")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{`{"id":7}`}}) {
		t.Errorf("select object: %+v", got)
	}

	// WHERE 条件
	tests := []struct {
		where string
		query string // 空表示请求中没有 query
	}{
		{"", ""},
		{"level != 'a'", `{"bool":{"must_not":[{"term":{"level":"a"}}]}}`},
		{"level <> 'a'", `{"bool":{"must_not":[{"term":{"level":"a"}}]}}`},
		{"n < -1", `{"range":{"n":{"lt":-1}}}`},
		{"n <= 1.5", `{"range":{"n":{"lte":1.5}}}`},
		{"n > 1", `{"range":{"n":{"gt":1}}}`},
		{"n IN (1, 2)", `{"terms":{"n":[1,2]}}`},
		{"msg IN ('a', 'b')", `{"bool":{"should":[{"match_phrase":{"msg":"a"}},{"match_phrase":{"msg":"b"}}],"minimum_should_match":1}}`},
		{"n NOT IN (1)", `{"bool":{"must_not":[{"terms":{"n":[1]}}]}}`},
		{"n BETWEEN 1 AND 5", `{"range":{"n":{"gte":1,"lte":5}}}`},
		{"n not between 1 and 5", `{"bool":{"must_not":[{"range":{"n":{"gte":1,"lte":5}}}]}}`},
		{`level LIKE 'a%b_\\%*'`, `{"wildcard":{"level":{"value":"a*b?%\\*"}}}`},
		{"level NOT LIKE 'a%'", `{"bool":{"must_not":[{"wildcard":{"level":{"value":"a*"}}}]}}`},
		{"msg MATCH 'hello world'", `{"match":{"msg":"hello world"}}`},
		{"msg NOT MATCH 'x'", `{"bool":{"must_not":[{"match":{"msg":"x"}}]}}`},
		{"msg MATCH 'a' AND level = 'b'", `{"bool":{"filter":[{"match":{"msg":"a"}},{"term":{"level":"b"}}]}}`},
		{"level IS NULL", `{"bool":{"must_not":[{"exists":{"field":"level"}}]}}`},
		{"level IS NOT NULL", `{"exists":{"field":"level"}}`},
		{"NOT n = 1", `{"bool":{"must_not":[{"term":{"n":1}}]}}`},
		{"ok = 1", `{"term":{"ok":true}}`},
		{"ok = FALSE", `{"term":{"ok":false}}`},
		{"ts > '2024-01-02 03:04:05'", `{"range":{"ts":{"gt":"2024-01-02T03:04:05"}}}`},
		// JSON 取值与 object 的子字段对应，直接下推给 es
		{"JSON_EXTRACT(user, '$.id') = 7", `{"term":{"user.id":7}}`},
		{"user->>'$.id' > 5", `{"range":{"user.id":{"gt":5}}}`},
		{"JSON_UNQUOTE(JSON_EXTRACT(user, '$.id')) IN (1, 2)", `{"terms":{"user.id":[1,2]}}`},
		{"JSON_VALUE(user, '$.id') BETWEEN 1 AND 3", `{"range":{"user.id":{"gte":1,"lte":3}}}`},
		{"user->'$.id' IS NULL", `{"bool":{"must_not":[{"exists":{"field":"user.id"}}]}}`},
		{"attrs->>'$.env' = 'prod'", `{"term":{"attrs.env":"prod"}}`},
		{"JSON_CONTAINS_PATH(user, 'one', '$.id')", `{"exists":{"field":"user.id"}}`},
		{"JSON_CONTAINS_PATH(attrs, 'one', '$.a', '$.b')",
			`{"bool":{"should":[{"exists":{"field":"attrs.a"}},{"exists":{"field":"attrs.b"}}],"minimum_should_match":1}}`},
		{"JSON_CONTAINS_PATH(attrs, 'all', '$.a', '$.b')",
			`{"bool":{"filter":[{"exists":{"field":"attrs.a"}},{"exists":{"field":"attrs.b"}}]}}`},
		{"JSON_CONTAINS(tags, '\"a\"')", `{"term":{"tags":"a"}}`},
		{"JSON_CONTAINS(user, '7', '$.id')", `{"term":{"user.id":7}}`},
		{"`user.id` = 3 OR user.id = 4 OR n = 5",
			`{"bool":{"should":[{"term":{"user.id":3}},{"term":{"user.id":4}},{"term":{"n":5}}],"minimum_should_match":1}}`},
	}
	for _, tt := range tests {
		sql := "SELECT n FROM logs "
		if tt.where != "" {
			sql += "WHERE " + tt.where + " "
		}
		sql += "LIMIT 3"
		if got := run(t, c, buf, sql); got.kind != 'r' {
			t.Errorf("%q: %+v", sql, got)
			continue
		}
		wantBody := `{"from":0,"size":3,"track_total_hits":false,"_source":["n"]}`
		if tt.query != "" {
			wantBody = `{"query":` + tt.query + `,"from":0,"size":3,"track_total_hits":false,"_source":["n"]}`
		}
		if got := request(t); !reflect.DeepEqual(got, parse(t, wantBody)) {
			t.Errorf("%q: body = %v\nwant %s", sql, got, wantBody)
		}
	}

	// 聚合：没有 LIMIT 也可以
	setResp(200, `{"hits":{"total":{"value":42},"hits":[]},"aggregations":{
		"a1":{"value":3},"a2":{"value":120.0},"a3":{"value":1.7e12,"value_as_string":"2024-01-01T00:00:00.000Z"},"a4":{"value":null}}}`)
	got = run(t, c, buf, "SELECT COUNT(*), COUNT(DISTINCT level) AS d, SUM(n), MIN(ts), AVG(n) FROM logs WHERE n > 1")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"COUNT(*)", "d", "SUM(n)", "MIN(ts)", "AVG(n)"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"42", "3", "120", "2024-01-01T00:00:00.000Z", "NULL"}}) {
		t.Fatalf("aggregate: %+v", got)
	}
	want = `{"query":{"range":{"n":{"gt":1}}},"size":0,"track_total_hits":true,"aggs":{
		"a1":{"cardinality":{"field":"level"}},"a2":{"sum":{"field":"n"}},"a3":{"min":{"field":"ts"}},"a4":{"avg":{"field":"n"}}}}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("aggregate body = %v\nwant %s", got, want)
	}
	if got = run(t, c, buf, "SELECT COUNT(*) FROM logs LIMIT 0"); got.kind != 'r' || len(got.rows) != 0 {
		t.Errorf("aggregate limit 0: %+v", got)
	}

	// 表达式列：每行按 _source 求值，缺失的字段为 NULL；_source 只取查询用到的字段，去重
	setResp(200, `{"hits":{"total":{"value":2},"hits":[
		{"_source":{"level":"warn","msg":"hi there","n":3}},
		{"_source":{"level":"info"}}]}}`)
	got = run(t, c, buf, "SELECT n + 1 AS n1, UPPER(level) AS u, CONCAT(level, '-', msg), user.id * 2 FROM logs LIMIT 2")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"n1", "u", "CONCAT(level, '-', msg)", "user.id * 2"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"4", "WARN", "warn-hi there", "NULL"}, {"NULL", "INFO", "NULL", "NULL"}}) {
		t.Fatalf("expr select: %+v", got)
	}
	want = `{"from":0,"size":2,"track_total_hits":false,"_source":["n","level","msg","user.id"]}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("expr body = %v\nwant %s", got, want)
	}
	setResp(200, `{"hits":{"total":{"value":1},"hits":[{"_source":{"user":{"id":7},"n":2.5}}]}}`)
	got = run(t, c, buf, "SELECT user.id + 1 AS uid, n * 2 FROM logs LIMIT 1")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"8", "5.0"}}) {
		t.Errorf("expr nested field: %+v", got)
	}

	// JSON 取值：选择列表中在网关求值，_source 取整个 object；聚合参数对应到子字段
	setResp(200, `{"hits":{"total":{"value":1},"hits":[{"_source":{"user":{"id":7},"tags":["a","b"]}}]}}`)
	got = run(t, c, buf, "SELECT user->>'$.id' AS uid, JSON_LENGTH(tags) AS tl, user->'$.id' FROM logs LIMIT 1")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"uid", "tl", "user->'$.id'"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"7", "2", "7"}}) {
		t.Fatalf("json select: %+v", got)
	}
	want = `{"from":0,"size":1,"track_total_hits":false,"_source":["user","tags"]}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("json select body = %v\nwant %s", got, want)
	}
	setResp(200, `{"hits":{"total":{"value":2},"hits":[]},"aggregations":{"a0":{"value":14.0},"a1":{"value":2}}}`)
	got = run(t, c, buf, "SELECT SUM(user->>'$.id'), COUNT(DISTINCT JSON_EXTRACT(user, '$.id')) FROM logs")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"SUM(user.id)", "COUNT(DISTINCT user.id)"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"14", "2"}}) {
		t.Fatalf("json aggregate: %+v", got)
	}
	want = `{"size":0,"track_total_hits":true,"aggs":{"a0":{"sum":{"field":"user.id"}},"a1":{"cardinality":{"field":"user.id"}}}}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("json aggregate body = %v\nwant %s", got, want)
	}
	setResp(200, `{"hits":{"total":{"value":0},"hits":[]}}`)
	run(t, c, buf, "SELECT n FROM logs ORDER BY JSON_EXTRACT(user, '$.id') DESC, n LIMIT 3")
	want = `{"from":0,"size":3,"track_total_hits":false,"_source":["n"],"sort":[
		{"user.id":{"order":"desc","missing":"_last"}},{"n":{"order":"asc","missing":"_first"}}]}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("json order body = %v\nwant %s", got, want)
	}

	// es 无法执行的条件：能下推的部分交给 es，取回全部候选文档后在网关过滤、分页
	setResp(200, `{"hits":{"total":{"value":4},"hits":[
		{"_source":{"n":5,"msg":"m5","tags":["a"]}},
		{"_source":{"n":4,"msg":"m4","tags":["x","y"]}},
		{"_source":{"n":3,"msg":"m3","tags":["a","b","c"]}},
		{"_source":{"n":1,"msg":"m1","tags":["a","b"]}}]}}`)
	got = run(t, c, buf, "SELECT n, msg FROM logs WHERE level = 'warn' AND JSON_LENGTH(tags) > 1 ORDER BY n DESC LIMIT 1, 2")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"3", "m3"}, {"1", "m1"}}) {
		t.Fatalf("gateway filter: %+v", got)
	}
	want = `{"query":{"term":{"level":"warn"}},"from":0,"size":10000,"track_total_hits":true,"_source":["n","msg","tags"],
		"sort":[{"n":{"order":"desc","missing":"_last"}}]}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("gateway filter body = %v\nwant %s", got, want)
	}

	// 排序含表达式时，es 不排序，在网关排序（NULL 之外按值比较，DESC 反向）
	setResp(200, `{"hits":{"total":{"value":4},"hits":[{"_source":{"n":3}},{"_source":{"n":1}},{"_source":{"n":2}},{"_source":{"n":4}}]}}`)
	got = run(t, c, buf, "SELECT n FROM logs ORDER BY n % 2, n DESC LIMIT 10")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"4"}, {"2"}, {"3"}, {"1"}}) {
		t.Fatalf("gateway sort: %+v", got)
	}
	want = `{"from":0,"size":10000,"track_total_hits":true,"_source":["n"]}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("gateway sort body = %v\nwant %s", got, want)
	}
	got = run(t, c, buf, "SELECT n FROM logs ORDER BY n % 2, n DESC LIMIT 1 OFFSET 1")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"2"}}) {
		t.Errorf("gateway sort offset: %+v", got)
	}

	// OR 的任一分支在网关求值时，整个 OR 都在网关求值
	setResp(200, `{"hits":{"total":{"value":3},"hits":[
		{"_source":{"level":"warn","n":1}},{"_source":{"level":"info","n":1}},{"_source":{"level":"info","n":5}}]}}`)
	got = run(t, c, buf, "SELECT n FROM logs WHERE level = 'warn' OR n + 1 > 5 LIMIT 10")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"1"}, {"5"}}) {
		t.Fatalf("gateway or: %+v", got)
	}
	want = `{"from":0,"size":10000,"track_total_hits":true,"_source":["n","level"]}`
	if got := request(t); !reflect.DeepEqual(got, parse(t, want)) {
		t.Errorf("gateway or body = %v\nwant %s", got, want)
	}

	// 数组下标的 JSON 路径、括号表达式
	setResp(200, `{"hits":{"total":{"value":2},"hits":[
		{"_source":{"n":1,"user":{"tags":["a","b"]}}},{"_source":{"n":2,"user":{"tags":["z"]}}}]}}`)
	got = run(t, c, buf, "SELECT n FROM logs WHERE (JSON_EXTRACT(user, '$.tags[0]') = 'a') LIMIT 5")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"1"}}) {
		t.Errorf("gateway json index: %+v", got)
	}
	got = run(t, c, buf, "SELECT n FROM logs WHERE (n + 1) > 2 AND NOT n = 5 LIMIT 5")
	if got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"2"}}) {
		t.Errorf("gateway parentheses: %+v", got)
	}

	// 候选文档超过上限时报错，要求加上 es 能执行的条件
	setResp(200, `{"hits":{"total":{"value":10001},"hits":[]}}`)
	if got = run(t, c, buf, "SELECT n FROM logs WHERE n + 1 > 2 LIMIT 5"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("gateway too many: %+v", got)
	}
	setResp(200, `{"hits":{"total":{"value":1},"hits":[{"_source":{"user":{"id":7},"n":2.5}}]}}`)

	errs := []struct {
		name string
		sql  string
		code uint16
	}{
		{"no limit", "SELECT level FROM logs", 1105},
		{"limit too large", "SELECT level FROM logs LIMIT 10001", 1105},
		{"offset too large", "SELECT level FROM logs LIMIT 2000000, 1", 1105},
		{"unknown index", "SELECT level FROM nope LIMIT 1", 1146},
		{"unknown select column", "SELECT nope FROM logs LIMIT 1", 1054},
		{"unknown where column", "SELECT level FROM logs WHERE nope = 1 LIMIT 1", 1054},
		{"unknown order column", "SELECT level FROM logs ORDER BY nope LIMIT 1", 1054},
		{"unknown agg column", "SELECT SUM(nope) FROM logs", 1054},
		{"mixed", "SELECT level, COUNT(*) FROM logs", 1140},
		{"star mixed", "SELECT COUNT(*), * FROM logs", 1140},
		{"group by", "SELECT COUNT(*) FROM logs GROUP BY level", 1105},
		{"join", "SELECT level FROM logs JOIN other ON 1 LIMIT 1", 1105},
		{"distinct", "SELECT DISTINCT level FROM logs LIMIT 1", 1105},
		{"order by aggregate", "SELECT COUNT(*) FROM logs ORDER BY n", 1105},
		{"sum star", "SELECT SUM(*) FROM logs", 1064},
		{"missing index", "SELECT level FROM", 1064},
		{"missing value", "SELECT level FROM logs WHERE level = LIMIT 1", 1064},
		{"missing paren", "SELECT level FROM logs WHERE (n = 1 LIMIT 1", 1064},
		{"gateway unknown column", "SELECT level FROM logs WHERE UPPER(nope) = 'A' LIMIT 1", 1054},
		{"gateway unknown order column", "SELECT level FROM logs ORDER BY nope + 1 LIMIT 1", 1054},
		{"gateway aggregate", "SELECT COUNT(*) FROM logs WHERE n + 1 > 2", 1105},
		{"gateway match", "SELECT level FROM logs WHERE msg MATCH 'a' OR n + 1 > 2 LIMIT 1", 1105},
		{"gateway syntax", "SELECT level FROM logs WHERE n + > 2 LIMIT 1", 1064},
		{"json invalid path", "SELECT level FROM logs WHERE JSON_EXTRACT(user, 'x') = 1 LIMIT 1", 3143},
		{"json unknown column", "SELECT level FROM logs WHERE JSON_LENGTH(nope) > 1 LIMIT 1", 1054},
		{"expr unknown column", "SELECT n + nope FROM logs LIMIT 1", 1054},
		{"expr unknown function", "SELECT FOO(n) FROM logs LIMIT 1", 1305},
		{"expr arg count", "SELECT UPPER(level, n) FROM logs LIMIT 1", 1582},
		{"expr syntax", "SELECT n + ) FROM logs LIMIT 1", 1064},
		{"expr mixed aggregate", "SELECT COUNT(*), n + 1 FROM logs", 1140},
		{"like text field", "SELECT level FROM logs WHERE msg LIKE 'a%' LIMIT 1", 1105},
		{"match not string", "SELECT level FROM logs WHERE msg MATCH n LIMIT 1", 1064},
		{"match missing value", "SELECT level FROM logs WHERE msg MATCH LIMIT 1", 1064},
		{"order missing by", "SELECT level FROM logs ORDER n LIMIT 1", 1064},
		{"extra", "SELECT level FROM logs LIMIT 1 junk", 1064},
	}
	for _, tt := range errs {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
				t.Fatalf("%q: kind=%v code=%d, want code=%d", tt.sql, got.kind, got.code, tt.code)
			}
		})
	}

	// es 的错误以 1105 返回
	setResp(400, `{"error":{"type":"search_phase_execution_exception"}}`)
	if got = run(t, c, buf, "SELECT level FROM logs ORDER BY msg LIMIT 1"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("es error: %+v", got)
	}

	c.user = "nobody"
	if got = run(t, c, buf, "SELECT level FROM logs LIMIT 1"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: %+v", got)
	}
	c.user = "root"
}
