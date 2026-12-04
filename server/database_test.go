package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"dataflow/app"

	"github.com/redis/go-redis/v9"
)

// 用服务自身作为被连接的 MySQL 端：root/root 可以通过它自带的认证。
func startTarget(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	app.Config.Port = port
	if err := Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(Stop)
	return port
}

func countRecords(t *testing.T, name string) int {
	t.Helper()
	var n int
	if err := app.Meta.QueryRow(`SELECT COUNT(*) FROM databases WHERE name = ?`, name).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreateDropDatabase(t *testing.T) {
	c, buf := newTestConn(t)
	port := startTarget(t)
	create := func(name, opts string) string {
		return "CREATE DATABASE " + name + " WITH (" + opts + ")"
	}
	good := "type = 'mysql', host = '127.0.0.1', port = " + itoa(port) + ", user = 'root', password = 'root', database = 'shop'"

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
	}{
		{"create", create("db", good), 0, 0},
		{"create duplicate", create("DB", good), 0xff, 1007},
		{"create if not exists", "CREATE DATABASE IF NOT EXISTS db WITH (" + good + ")", 0, 0},
		{"wrong password", create("bad", "type='mysql', host='127.0.0.1', port="+itoa(port)+", user='root', password='x', database='shop'"), 0xff, 1105},
		{"unreachable", create("dead", "type='mysql', host='127.0.0.1', port=1, user='root', database='shop'"), 0xff, 1105},
		{"bad type", create("pg", "type='oracle', host='h', user='u', database='d'"), 0xff, 1105},
		{"missing type", create("x", "host='h', user='u', database='d'"), 0xff, 1105},
		{"missing host", create("x", "type='mysql', user='u', database='d'"), 0xff, 1105},
		{"bad port", create("x", "type='mysql', host='h', port=70000, user='u', database='d'"), 0xff, 1105},
		{"unknown option", create("x", "type='mysql', foo=1"), 0xff, 1105},
		{"duplicate option", create("x", "type='mysql', type='mysql'"), 0xff, 1105},
		{"syntax no with", "CREATE DATABASE x (type='mysql')", 0xff, 1064},
		{"syntax trailing comma", create("x", "type='mysql',"), 0xff, 1064},
		{"syntax trailing", create("x", "type='mysql'") + " junk", 0xff, 1064},
		{"drop missing", "DROP DATABASE nope", 0xff, 1008},
		{"drop if exists missing", "DROP DATABASE IF EXISTS nope", 0, 0},
		{"drop extra", "DROP DATABASE db junk", 0xff, 1064},
		{"drop", "DROP DATABASE db", 0, 0},
		{"drop again", "DROP DATABASE `db`", 0xff, 1008},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			// 创建成功后，连接可用且已落库
			if tt.name == "create" {
				db := app.GetDatabase("db")
				if db == nil || db.Type != "mysql" || db.SQL == nil || db.Redis != nil || db.SQL.Ping() != nil || countRecords(t, "db") != 1 {
					t.Fatalf("after create: db=%v records=%d", db, countRecords(t, "db"))
				}
				var pwd, createSQL string
				if err := app.Meta.QueryRow(`SELECT password, create_sql FROM databases WHERE name = 'db'`).Scan(&pwd, &createSQL); err != nil {
					t.Fatal(err)
				}
				wantSQL := "CREATE DATABASE `db` WITH (type = 'mysql', host = '127.0.0.1', port = " + itoa(port) + ", user = 'root', password = '', database = 'shop')"
				if pwd == "" || pwd == "root" || createSQL != wantSQL {
					t.Fatalf("stored password=%q create_sql=%q", pwd, createSQL)
				}
			}
			if tt.name == "drop" && (app.GetDatabase("db") != nil || countRecords(t, "db") != 0) {
				t.Fatal("database still present after drop")
			}
		})
	}
	for _, name := range []string{"bad", "dead", "pg", "x"} {
		if app.GetDatabase(name) != nil || countRecords(t, name) != 0 {
			t.Errorf("failed create left %q behind", name)
		}
	}
}

func TestDatabasePermission(t *testing.T) {
	c, buf := newTestConn(t)
	c.user = "nobody"
	for _, sql := range []string{
		"CREATE DATABASE db WITH (type='mysql', host='h', user='u', database='d')",
		"DROP DATABASE db",
	} {
		if got := run(t, c, buf, sql); got.kind != 0xff || got.code != 1227 {
			t.Errorf("%q: kind=%v code=%d, want denied", sql, got.kind, got.code)
		}
	}
}

// 数值型选项：指定的值生效、规范化后保存，未指定的使用默认值且不出现在 create_sql 中；重启后保持不变。
func TestCreateDatabaseIntOptions(t *testing.T) {
	c, buf := newTestConn(t)
	port := startTarget(t)
	sql := "CREATE DATABASE tuned WITH (type='mysql', host='127.0.0.1', port=" + itoa(port) + ", user='root', password='root', database='shop', max_open_conns='007', read_timeout=30)"
	if got := run(t, c, buf, sql); got.kind != 0 {
		t.Fatalf("create tuned: %+v", got)
	}
	if got := run(t, c, buf, "CREATE DATABASE plain WITH (type='mysql', host='127.0.0.1', port="+itoa(port)+", user='root', password='root', database='shop')"); got.kind != 0 {
		t.Fatalf("create plain: %+v", got)
	}

	check := func() {
		t.Helper()
		if db := app.GetDatabase("tuned"); db == nil || db.SQL.Stats().MaxOpenConnections != 7 {
			t.Fatalf("tuned max_open_conns not applied: %v", db)
		}
		if db := app.GetDatabase("plain"); db == nil || db.SQL.Stats().MaxOpenConnections != 100 {
			t.Fatalf("plain default max_open_conns not applied: %v", db)
		}
	}
	check()
	wantTuned := "CREATE DATABASE `tuned` WITH (type = 'mysql', host = '127.0.0.1', port = " + itoa(port) + ", user = 'root', password = '', database = 'shop', max_open_conns = '7', read_timeout = '30')"
	wantPlain := "CREATE DATABASE `plain` WITH (type = 'mysql', host = '127.0.0.1', port = " + itoa(port) + ", user = 'root', password = '', database = 'shop')"
	for name, want := range map[string]string{"tuned": wantTuned, "plain": wantPlain} {
		var createSQL string
		if err := app.Meta.QueryRow(`SELECT create_sql FROM databases WHERE name = ?`, name).Scan(&createSQL); err != nil || createSQL != want {
			t.Errorf("%s create_sql=%q (%v), want %q", name, createSQL, err, want)
		}
	}

	// 重启后从 options 列恢复，取值不变
	Stop()
	app.Stop()
	if err := app.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	check()

	for _, name := range []string{"tuned", "plain"} {
		if got := run(t, c, buf, "DROP DATABASE "+name); got.kind != 0 {
			t.Fatalf("drop %s: %+v", name, got)
		}
	}
}

// 服务重启后，databases 表中的记录会被重新连接。
func TestDatabaseReload(t *testing.T) {
	c, buf := newTestConn(t)
	port := startTarget(t)
	sql := "CREATE DATABASE keep WITH (type='mysql', host='127.0.0.1', port=" + itoa(port) + ", user='root', password='root', database='shop')"
	if got := run(t, c, buf, sql); got.kind != 0 {
		t.Fatalf("create failed: %+v", got)
	}

	Stop()
	app.Stop()
	if app.GetDatabase("keep") != nil {
		t.Fatal("connection not closed on stop")
	}
	if err := app.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	db := app.GetDatabase("keep")
	if db == nil {
		t.Fatal("connection not restored after restart")
	}
	// 重启时目标库不可达也不影响恢复，目标库回来后连接池自动重连
	app.Config.Port = port
	if err := Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.SQL.Ping(); err != nil {
		t.Fatalf("restored connection unusable: %v", err)
	}
}

func itoa(n int) string { return strconv.Itoa(n) }

// 旧版本写入的明文记录会在启动时加密，并补上去敏的 create_sql。
func TestDatabaseLegacyMigration(t *testing.T) {
	c, buf := newTestConn(t)
	port := startTarget(t)
	_, err := app.Meta.Exec(`INSERT INTO databases (name, type, host, port, account, password, db_name) VALUES ('old', 'mysql', '127.0.0.1', ?, 'root', 'root', 'shop')`, port)
	if err != nil {
		t.Fatal(err)
	}
	Stop()
	app.Stop()
	if err := app.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	app.Config.Port = port
	if err := Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	var pwd, createSQL string
	if err := app.Meta.QueryRow(`SELECT password, create_sql FROM databases WHERE name = 'old'`).Scan(&pwd, &createSQL); err != nil {
		t.Fatal(err)
	}
	if pwd == "root" || createSQL == "" || strings.Contains(createSQL, "password = 'root'") {
		t.Fatalf("legacy row not migrated: password=%q create_sql=%q", pwd, createSQL)
	}
	db := app.GetDatabase("old")
	if db == nil || db.SQL.Ping() != nil {
		t.Fatal("migrated connection unusable")
	}
	if got := run(t, c, buf, "DROP DATABASE old"); got.kind != 0 {
		t.Fatalf("drop failed: %+v", got)
	}
}

// SHOW CREATE DATABASE 返回创建时保存的去敏 create_sql，名称不区分大小写。
func TestShowCreateDatabase(t *testing.T) {
	c, buf := newTestConn(t)
	port := startTarget(t)
	create := "CREATE DATABASE Shop WITH (type='mysql', host='127.0.0.1', port=" + itoa(port) + ", user='root', password='root', database='shop')"
	if got := run(t, c, buf, create); got.kind != 0 {
		t.Fatalf("create failed: %+v", got)
	}
	want := "CREATE DATABASE `shop` WITH (type = 'mysql', host = '127.0.0.1', port = " + itoa(port) + ", user = 'root', password = '', database = 'shop')"

	for _, sql := range []string{"SHOW CREATE DATABASE shop", "show create schema `SHOP`;"} {
		got := run(t, c, buf, sql)
		if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Database", "Create Database"}) ||
			!reflect.DeepEqual(got.rows, [][]string{{"shop", want}}) {
			t.Errorf("%q: %+v, want row [shop %q]", sql, got, want)
		}
	}

	tests := []struct {
		name     string
		sql      string
		wantCode uint16
	}{
		{"unknown", "SHOW CREATE DATABASE nope", 1049},
		{"missing name", "SHOW CREATE DATABASE", 1064},
		{"extra", "SHOW CREATE DATABASE shop junk", 1064},
		// 非网关语句、未选库：鉴权后 1105
		{"table forwarded", "SHOW CREATE TABLE t", 1105},
		{"create only", "SHOW CREATE", 1105},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want code=%d", tt.sql, got.kind, got.code, tt.wantCode)
			}
		})
	}

	c.user = "nobody"
	if got := run(t, c, buf, "SHOW CREATE DATABASE shop"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: kind=%v code=%d, want 1227", got.kind, got.code)
	}
	c.user = "root"
	if got := run(t, c, buf, "DROP DATABASE shop"); got.kind != 0 {
		t.Fatalf("drop failed: %+v", got)
	}
}

// SHOW TABLES 默认返回空集合；mysql 类型的连接会转发给其背后的连接。
func TestShowTables(t *testing.T) {
	c, buf := newTestConn(t)
	port := startTarget(t)
	redisPort := itoa(startFakeRedis(t, "", ""))
	for _, sql := range []string{
		"CREATE DATABASE r WITH (type='redis', host='127.0.0.1', port=" + redisPort + ")",
		// 背后连接是服务自身，它登录时选中的库是 r，因此转发后的结果来自 r（空集合）
		"CREATE DATABASE m WITH (type='mysql', host='127.0.0.1', port=" + itoa(port) + ", user='root', password='root', database='r')",
	} {
		if got := run(t, c, buf, sql); got.kind != 0 {
			t.Fatalf("%q: %+v", sql, got)
		}
	}

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
		wantCols []string
	}{
		{"no database", "SHOW TABLES", 'r', 0, []string{"Tables_in_"}},
		{"full", "SHOW FULL TABLES", 'r', 0, []string{"Tables_in_", "Table_type"}},
		{"redis", "SHOW TABLES FROM r;", 'r', 0, []string{"Tables_in_r"}},
		{"mysql forward", "show tables in M", 'r', 0, []string{"Tables_in_r"}},
		{"status no database", "SHOW TABLE STATUS", 'r', 0, tableStatusCols},
		{"status redis", "show table status from r", 'r', 0, tableStatusCols},
		{"status mysql forward", "SHOW TABLE STATUS IN m;", 'r', 0, tableStatusCols},
		{"status unknown", "SHOW TABLE STATUS FROM nope", 0xff, 1049, nil},
		{"like", "SHOW TABLES LIKE 'x%'", 'r', 0, []string{"Tables_in_ (x%)"}},
		{"like redis", "SHOW TABLES FROM r LIKE 'x%'", 'r', 0, []string{"Tables_in_r (x%)"}},
		{"like mysql forward", "SHOW TABLES FROM m LIKE 'x%'", 'r', 0, []string{"Tables_in_r (x%)"}},
		{"like forward quote", `SHOW TABLES FROM m LIKE 'a''b\\_'`, 'r', 0, []string{`Tables_in_r (a'b\_)`}},
		{"like not string", "SHOW TABLES LIKE x", 0xff, 1064, nil},
		{"like missing", "SHOW TABLES LIKE", 0xff, 1064, nil},
		{"like extra", "SHOW TABLES LIKE 'x' junk", 0xff, 1064, nil},
		{"status like", "SHOW TABLE STATUS LIKE 'x'", 'r', 0, tableStatusCols},
		{"status like mysql forward", "SHOW TABLE STATUS FROM m LIKE 'x'", 'r', 0, tableStatusCols},
		{"status like extra", "SHOW TABLE STATUS LIKE 'x' junk", 0xff, 1064, nil},
		{"table only", "SHOW TABLE", 0xff, 1105, nil},
		{"full table status", "SHOW FULL TABLE STATUS", 0xff, 1105, nil},
		{"unknown", "SHOW TABLES FROM nope", 0xff, 1049, nil},
		{"missing name", "SHOW TABLES FROM", 0xff, 1064, nil},
		{"extra", "SHOW TABLES junk", 0xff, 1064, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantKind == 'r' && (!reflect.DeepEqual(got.cols, tt.wantCols) || len(got.rows) != 0) {
				t.Errorf("%q: cols=%v rows=%v, want %v and no rows", tt.sql, got.cols, got.rows, tt.wantCols)
			}
		})
	}

	// USE 之后不带 FROM 也按当前库处理
	run(t, c, buf, "USE m")
	if got := run(t, c, buf, "SHOW TABLES"); got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Tables_in_r"}) {
		t.Errorf("after USE: %+v", got)
	}

	c.user = "nobody"
	if got := run(t, c, buf, "SHOW TABLES"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: kind=%v code=%d, want 1227", got.kind, got.code)
	}
	c.user = "root"
}

// es 库的 SHOW TABLES、SHOW TABLE STATUS 把 index 当作表。
func TestShowTablesES(t *testing.T) {
	c, buf := newTestConn(t)
	var path string
	status := http.StatusOK
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			io.WriteString(w, `{"cluster_name":"test"}`)
			return
		}
		path = r.URL.Path
		w.WriteHeader(status)
		// 数字既可能是字符串也可能是数字；closed 索引没有统计信息
		io.WriteString(w, `[
			{"index":"logs-2","health":"yellow","status":"open","docs.count":"10","pri.store.size":"1000","creation.date":"1700000000000"},
			{"index":"app","health":"green","status":"open","docs.count":3000000000,"pri.store.size":6000000000,"creation.date":"1700000000000"},
			{"index":"old","health":null,"status":"close","docs.count":null,"pri.store.size":null,"creation.date":"1700000000000"},
			{"index":"logs-1","health":"green","status":"open","docs.count":"0","pri.store.size":"208","creation.date":null},
			{"index":".kibana","health":"green","status":"open","docs.count":"5","pri.store.size":"50","creation.date":"1700000000000"}]`)
	}))
	t.Cleanup(es.Close)
	if got := run(t, c, buf, "CREATE DATABASE e WITH (type='elasticsearch', host='127.0.0.1', port="+itoa(es.Listener.Addr().(*net.TCPAddr).Port)+")"); got.kind != 0 {
		t.Fatalf("create es: %+v", got)
	}

	got := run(t, c, buf, "SHOW TABLES FROM e")
	if want := [][]string{{"app"}, {"logs-1"}, {"logs-2"}, {"old"}}; got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Tables"}) || !reflect.DeepEqual(got.rows, want) {
		t.Errorf("show tables: %+v", got)
	}
	if path != "/_cat/indices" {
		t.Errorf("path = %q", path)
	}
	run(t, c, buf, "USE e")
	got = run(t, c, buf, "SHOW FULL TABLES LIKE 'logs-_'")
	if want := [][]string{{"logs-1", "BASE TABLE"}, {"logs-2", "BASE TABLE"}}; got.kind != 'r' ||
		!reflect.DeepEqual(got.cols, []string{"Tables", "Table_type"}) || !reflect.DeepEqual(got.rows, want) {
		t.Errorf("show full tables like: %+v", got)
	}
	if got = run(t, c, buf, "SHOW TABLES LIKE 'x'"); got.kind != 'r' || len(got.rows) != 0 {
		t.Errorf("show tables no match: %+v", got)
	}

	got = run(t, c, buf, "SHOW TABLE STATUS")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, esStatusCols) || len(got.rows) != 4 {
		t.Fatalf("show table status: %+v", got)
	}
	created := time.UnixMilli(1700000000000).Format(time.DateTime)
	wants := [][]string{
		{"app", "Elasticsearch", "3000000000", "2", "6000000000", created, "health=green, status=open"},
		{"logs-1", "Elasticsearch", "0", "NULL", "208", "NULL", "health=green, status=open"},
		{"logs-2", "Elasticsearch", "10", "100", "1000", created, "health=yellow, status=open"},
		{"old", "Elasticsearch", "NULL", "NULL", "NULL", created, "health=, status=close"},
	}
	if !reflect.DeepEqual(got.rows, wants) {
		t.Errorf("status rows:\n got %q\nwant %q", got.rows, wants)
	}
	if got = run(t, c, buf, "SHOW TABLE STATUS LIKE 'l%'"); got.kind != 'r' || len(got.rows) != 2 {
		t.Errorf("show table status like: %+v", got)
	}

	status = http.StatusForbidden
	if got = run(t, c, buf, "SHOW TABLES"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("es error: %+v", got)
	}
	c.user = "nobody"
	if got = run(t, c, buf, "SHOW TABLES"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: %+v", got)
	}
	c.user = "root"
}

// es 库的 SHOW CREATE TABLE 把 mapping 转成 MySQL 的建表语句。
func TestShowCreateTableES(t *testing.T) {
	c, buf := newTestConn(t)
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			io.WriteString(w, `{"cluster_name":"test"}`)
		case "/logs/_mapping":
			io.WriteString(w, `{"logs":{"mappings":{"properties":{
				"msg":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
				"level":{"type":"keyword","ignore_above":32},
				"tag":{"type":"keyword"},
				"ts":{"type":"date"},
				"n":{"type":"long"},
				"ok":{"type":"boolean"},
				"it's":{"type":"integer"},
				"user":{"properties":{"id":{"type":"unsigned_long"},"geo":{"type":"geo_point"}}},
				"items":{"type":"nested","properties":{"a":{"type":"keyword"}}},
				"x":{"type":"alias","path":"n"}}}}}`)
		case "/empty/_mapping":
			io.WriteString(w, `{"empty":{"mappings":{}}}`)
		case "/alias/_mapping":
			io.WriteString(w, `{"a1":{"mappings":{}},"a2":{"mappings":{}}}`)
		case "/closed/_mapping":
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":{"type":"index_closed_exception"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error":{"type":"index_not_found_exception"}}`)
		}
	}))
	t.Cleanup(es.Close)
	if got := run(t, c, buf, "CREATE DATABASE e WITH (type='elasticsearch', host='127.0.0.1', port="+itoa(es.Listener.Addr().(*net.TCPAddr).Port)+")"); got.kind != 0 {
		t.Fatalf("create es: %+v", got)
	}

	want := "CREATE TABLE `logs` (\n" +
		"  `it's` int DEFAULT NULL COMMENT 'es type: integer',\n" +
		"  `items` json DEFAULT NULL COMMENT 'es type: nested',\n" +
		"  `level` varchar(32) DEFAULT NULL COMMENT 'es type: keyword',\n" +
		"  `msg` text DEFAULT NULL COMMENT 'es type: text',\n" +
		"  `n` bigint DEFAULT NULL COMMENT 'es type: long',\n" +
		"  `ok` tinyint(1) DEFAULT NULL COMMENT 'es type: boolean',\n" +
		"  `tag` text DEFAULT NULL COMMENT 'es type: keyword',\n" +
		"  `ts` datetime(3) DEFAULT NULL COMMENT 'es type: date',\n" +
		"  `user.geo` json DEFAULT NULL COMMENT 'es type: geo_point',\n" +
		"  `user.id` bigint unsigned DEFAULT NULL COMMENT 'es type: unsigned_long'\n" +
		") ENGINE=Elasticsearch DEFAULT CHARSET=utf8mb4"
	// 无会话 USE 时：裸 SHOW 无目标库 → 1105；USE name SHOW 用 name 作目标库
	if got := run(t, c, buf, "SHOW CREATE TABLE e.logs"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("unsupported without session: %+v", got)
	}
	if got := run(t, c, buf, "USE e SHOW CREATE TABLE logs"); got.kind != 'r' || len(got.rows) != 1 ||
		got.rows[0][0] != "logs" || got.rows[0][1] != want {
		t.Errorf("USE name SHOW targets name without session: %+v", got)
	}
	run(t, c, buf, "USE e")
	for _, sql := range []string{
		"SHOW CREATE TABLE logs", "SHOW CREATE TABLE e.logs", "show create table `e`.`logs`;",
		"USE e SHOW CREATE TABLE logs", // 前缀 name 选库，网关按后端类型执行
	} {
		got := run(t, c, buf, sql)
		if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Table", "Create Table"}) || len(got.rows) != 1 ||
			got.rows[0][0] != "logs" || got.rows[0][1] != want {
			t.Errorf("%q: %+v\nwant %q", sql, got, want)
		}
	}
	if got := run(t, c, buf, "USE other SHOW CREATE TABLE logs"); got.kind != 0xff || got.code != 1049 {
		t.Errorf("USE unknown SHOW: %+v", got)
	}
	if got := run(t, c, buf, "SHOW CREATE TABLE empty"); got.kind != 'r' ||
		got.rows[0][1] != "CREATE TABLE `empty` (\n) ENGINE=Elasticsearch DEFAULT CHARSET=utf8mb4" {
		t.Errorf("empty mapping: %+v", got)
	}

	// SHOW COLUMNS：与 SHOW CREATE TABLE 同一份 mapping，列顺序一致
	for _, sql := range []string{"SHOW COLUMNS FROM logs", "show fields in e.logs;", "SHOW COLUMNS FROM `logs` FROM E", "USE e SHOW COLUMNS FROM logs"} {
		got := run(t, c, buf, sql)
		if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Field", "Type", "Null", "Key", "Default", "Extra"}) || len(got.rows) != 10 ||
			!reflect.DeepEqual(got.rows[0], []string{"it's", "int", "YES", "", "NULL", ""}) ||
			!reflect.DeepEqual(got.rows[2], []string{"level", "varchar(32)", "YES", "", "NULL", ""}) ||
			!reflect.DeepEqual(got.rows[9], []string{"user.id", "bigint unsigned", "YES", "", "NULL", ""}) {
			t.Errorf("%q: %+v", sql, got)
		}
	}
	if got := run(t, c, buf, "USE x SHOW COLUMNS FROM logs"); got.kind != 0xff || got.code != 1049 {
		t.Errorf("USE unknown SHOW COLUMNS: %+v", got)
	}
	got := run(t, c, buf, "SHOW FULL COLUMNS FROM logs LIKE 'user.%'")
	wantFull := [][]string{
		{"user.geo", "json", "NULL", "YES", "", "NULL", "", "select", "es type: geo_point"},
		{"user.id", "bigint unsigned", "NULL", "YES", "", "NULL", "", "select", "es type: unsigned_long"},
	}
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}) ||
		!reflect.DeepEqual(got.rows, wantFull) {
		t.Errorf("show full columns: %+v", got)
	}
	if got = run(t, c, buf, "SHOW FULL COLUMNS FROM logs LIKE 'msg'"); got.kind != 'r' || len(got.rows) != 1 || got.rows[0][2] != "utf8mb4_bin" {
		t.Errorf("show full columns text: %+v", got)
	}
	if got = run(t, c, buf, "SHOW COLUMNS FROM empty"); got.kind != 'r' || len(got.rows) != 0 {
		t.Errorf("show columns empty mapping: %+v", got)
	}

	// SHOW INDEX：空结果集，不检查 index 是否存在
	for _, sql := range []string{"SHOW INDEX FROM logs", "show keys in e.logs;", "SHOW INDEXES FROM nope FROM e", "USE e SHOW INDEX FROM logs"} {
		got := run(t, c, buf, sql)
		if got.kind != 'r' || !reflect.DeepEqual(got.cols, showIndexCols) || len(got.rows) != 0 {
			t.Errorf("%q: %+v", sql, got)
		}
	}
	if got := run(t, c, buf, "USE x SHOW INDEX FROM logs"); got.kind != 0xff || got.code != 1049 {
		t.Errorf("USE unknown SHOW INDEX: %+v", got)
	}

	tests := []struct {
		name     string
		sql      string
		wantCode uint16
	}{
		{"not found", "SHOW CREATE TABLE nope", 1146},
		{"index missing from", "SHOW INDEX", 1064},
		{"index missing name", "SHOW INDEX FROM", 1064},
		{"index unknown db", "SHOW INDEX FROM logs FROM nope", 1049},
		{"index extra", "SHOW INDEX FROM logs junk", 1064},
		{"columns not found", "SHOW COLUMNS FROM nope", 1146},
		{"columns multiple", "SHOW COLUMNS FROM alias", 1105},
		{"columns missing from", "SHOW COLUMNS", 1064},
		{"columns missing name", "SHOW COLUMNS FROM", 1064},
		{"columns unknown db", "SHOW COLUMNS FROM logs FROM nope", 1049},
		{"columns like not string", "SHOW COLUMNS FROM logs LIKE x", 1064},
		{"columns where", "SHOW COLUMNS FROM logs WHERE Field = 'n'", 1064},
		{"columns extra", "SHOW COLUMNS FROM logs junk", 1064},
		{"wildcard", "SHOW CREATE TABLE `lo*`", 1146},
		{"multiple", "SHOW CREATE TABLE alias", 1105},
		{"closed", "SHOW CREATE TABLE closed", 1105},
		{"missing name", "SHOW CREATE TABLE", 1064},
		{"extra", "SHOW CREATE TABLE logs junk", 1064},
		{"dot only", "SHOW CREATE TABLE e.", 1064},
		{"other statement", "DELETE FROM logs WHERE n = 1", 1105},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want code=%d", tt.sql, got.kind, got.code, tt.wantCode)
			}
		})
	}

	c.user = "nobody"
	for _, sql := range []string{"SHOW CREATE TABLE logs", "SHOW COLUMNS FROM logs", "SHOW INDEX FROM logs"} {
		if got := run(t, c, buf, sql); got.kind != 0xff || got.code != 1227 {
			t.Errorf("%q no privilege: %+v", sql, got)
		}
	}
	c.user = "root"
}

// startFakeRedis 启动最小的 RESP 服务，应答 go-redis 建连和 PING 所需的命令。
// slotsHost 非空时当作集群节点：CLUSTER SLOTS 通告 slotsHost:自身端口，模拟集群返回外网连不上的内网地址。
func startFakeRedis(t *testing.T, password, slotsHost string) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer nc.Close()
				r := bufio.NewReader(nc)
				for {
					line, err := r.ReadString('\n')
					if err != nil || len(line) < 3 {
						return
					}
					n, _ := strconv.Atoi(strings.TrimSpace(line[1:]))
					args := make([]string, n)
					for i := range args {
						hdr, err := r.ReadString('\n')
						if err != nil || len(hdr) < 3 {
							return
						}
						size, _ := strconv.Atoi(strings.TrimSpace(hdr[1:]))
						b := make([]byte, size+2)
						if _, err := io.ReadFull(r, b); err != nil {
							return
						}
						args[i] = string(b[:size])
					}
					var resp string
					switch cmd := strings.ToUpper(args[0]); {
					case cmd == "HELLO":
						resp = "-ERR unknown command 'HELLO'\r\n"
					case cmd == "AUTH" && args[len(args)-1] != password:
						resp = "-WRONGPASS invalid username-password pair\r\n"
					case cmd == "PING":
						resp = "+PONG\r\n"
					case cmd == "SELECT":
						resp = "+OK\r\n"
					case cmd == "COMMAND":
						resp = fakeCommandReply
					case cmd == "KEYS":
						resp = "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
					case cmd == "GET":
						resp = "$-1\r\n"
					case cmd == "HGETALL":
						resp = "*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\n1\r\n"
					case cmd == "ZRANGE" || cmd == "ZRANGEBYSCORE":
						// 成员 a 分数为 1，成员 b 分数为 2.5；带 WITHSCORES 时为 RESP2 的扁平 [成员, 分数, ...]
						resp = "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
						for _, a := range args[min(4, len(args)):] {
							if strings.EqualFold(a, "WITHSCORES") {
								resp = "*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$3\r\n2.5\r\n"
							}
						}
					case cmd == "SCAN" || cmd == "SSCAN":
						// 与 HSCAN 相同：游标 0 返回第一页（下一游标为 7），其余返回空的最后一页（下一游标为 0）
						cur := args[1]
						if cmd == "SSCAN" {
							cur = args[2]
						}
						if cur == "0" {
							resp = "*2\r\n$1\r\n7\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n"
						} else {
							resp = "*2\r\n$1\r\n0\r\n*0\r\n"
						}
					case cmd == "HSCAN" || cmd == "ZSCAN":
						// 游标 0 返回第一页（下一游标为 7），游标 7 返回空的最后一页（下一游标为 0）
						if args[2] == "0" {
							resp = "*2\r\n$1\r\n7\r\n*4\r\n$1\r\nf\r\n$1\r\n1\r\n$1\r\ng\r\n$1\r\n2\r\n"
						} else {
							resp = "*2\r\n$1\r\n0\r\n*0\r\n"
						}
					case cmd == "HMGET" || cmd == "MGET":
						// 字段（或 key）a 的值为 1，其余不存在
						keys := args[1:]
						if cmd == "HMGET" {
							keys = args[2:]
						}
						resp = fmt.Sprintf("*%d\r\n", len(keys))
						for _, f := range keys {
							if f == "a" {
								resp += "$1\r\n1\r\n"
							} else {
								resp += "$-1\r\n"
							}
						}
					case cmd == "SMISMEMBER":
						// 成员 a 存在，其余不存在
						resp = fmt.Sprintf("*%d\r\n", len(args)-2)
						for _, m := range args[2:] {
							if m == "a" {
								resp += ":1\r\n"
							} else {
								resp += ":0\r\n"
							}
						}
					case cmd == "HLEN" || cmd == "SCARD" || cmd == "LLEN" || cmd == "ZCARD" || cmd == "ZCOUNT" || cmd == "ZLEXCOUNT":
						// key big 有 5000 个元素，其余 5 个
						if args[1] == "big" {
							resp = ":5000\r\n"
						} else {
							resp = ":5\r\n"
						}
					case cmd == "CLUSTER" && slotsHost != "":
						resp = fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$%d\r\n%s\r\n:%d\r\n$4\r\nn001\r\n", len(slotsHost), slotsHost, port)
					case cmd == "CLUSTER":
						resp = "-ERR This instance has cluster support disabled\r\n"
					default:
						resp = "+OK\r\n"
					}
					if _, err := nc.Write([]byte(resp)); err != nil {
						return
					}
				}
			}()
		}
	}()
	return port
}

func TestCreateRedisDatabases(t *testing.T) {
	c, buf := newTestConn(t)
	single := itoa(startFakeRedis(t, "pw", ""))
	// 集群通告 internal.invalid（解析不了的“内网地址”），只有 host_from 把它换成 127.0.0.1 才连得上
	cluster := itoa(startFakeRedis(t, "pw", "internal.invalid"))
	ping := func(name string) error {
		db := app.GetDatabase(name)
		if db == nil || db.Redis == nil || db.SQL != nil {
			return errors.New("not a redis database")
		}
		ctx, cancel := context.WithTimeout(context.Background(), dbTimeout)
		defer cancel()
		return db.Redis.Ping(ctx).Err()
	}
	create := func(name, opts string) reply {
		return run(t, c, buf, "CREATE DATABASE "+name+" WITH ("+opts+")")
	}
	stored := func(name string) (createSQL, options string) {
		t.Helper()
		if err := app.Meta.QueryRow(`SELECT create_sql, options FROM databases WHERE name = ?`, name).Scan(&createSQL, &options); err != nil {
			t.Fatal(err)
		}
		return
	}

	if got := create("r", "type='redis', host='127.0.0.1', port="+single+", password='pw', database=2"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}
	if err := ping("r"); err != nil {
		t.Fatalf("redis client: %v", err)
	}
	if db := app.GetDatabase("r"); db.Type != "redis" {
		t.Fatalf("type = %q, want redis", db.Type)
	} else if _, ok := db.Redis.(*redis.Client); !ok {
		t.Fatalf("redis client is %T, want *redis.Client", db.Redis)
	}
	if sql, opts := stored("r"); sql != "CREATE DATABASE `r` WITH (type = 'redis', host = '127.0.0.1', port = "+single+", password = '', database = '2')" || opts != "" {
		t.Errorf("redis create_sql=%q options=%q", sql, opts)
	}

	hostMap := "host_from='internal.invalid', host_to='127.0.0.1'"
	if got := create("cr", "type='redis_cluster', host='127.0.0.1', port="+cluster+", password='pw', "+hostMap); got.kind != 0 {
		t.Fatalf("create redis_cluster: %+v", got)
	}
	if err := ping("cr"); err != nil {
		t.Fatalf("redis_cluster ping: %v", err)
	}
	if db := app.GetDatabase("cr"); db.Type != "redis_cluster" {
		t.Fatalf("type = %q, want redis_cluster", db.Type)
	} else if _, ok := db.Redis.(*redis.ClusterClient); !ok {
		t.Fatalf("redis_cluster client is %T, want *redis.ClusterClient", db.Redis)
	}
	sql, opts := stored("cr")
	if want := "CREATE DATABASE `cr` WITH (type = 'redis_cluster', host = '127.0.0.1', port = " + cluster + ", password = '', host_from = 'internal.invalid', host_to = '127.0.0.1')"; sql != want {
		t.Errorf("redis_cluster create_sql=%q, want %q", sql, want)
	}
	if opts != `{"host_from":"internal.invalid","host_to":"127.0.0.1"}` {
		t.Errorf("redis_cluster options=%q", opts)
	}

	// 没有 host_from 时集群通告的地址连不上，创建失败且不留记录
	if got := create("nr", "type='redis_cluster', host='127.0.0.1', port="+cluster+", password='pw'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("redis_cluster without host_from: %+v", got)
	}
	if got := create("bad", "type='redis', host='127.0.0.1', port="+single+", password='x'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("wrong password: %+v", got)
	}
	for _, name := range []string{"nr", "bad"} {
		if app.GetDatabase(name) != nil || countRecords(t, name) != 0 {
			t.Errorf("failed create left %q behind", name)
		}
	}

	// 重启后从 meta.db 恢复，host_from 仍然生效
	Stop()
	app.Stop()
	if app.GetDatabase("cr") != nil {
		t.Fatal("connection not closed on stop")
	}
	if err := app.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"r", "cr"} {
		if err := ping(name); err != nil {
			t.Errorf("%s after restart: %v", name, err)
		}
	}

	for _, name := range []string{"r", "cr"} {
		if got := run(t, c, buf, "DROP DATABASE "+name); got.kind != 0 {
			t.Fatalf("drop %s: %+v", name, got)
		}
		if app.GetDatabase(name) != nil {
			t.Errorf("%s still present after drop", name)
		}
	}
}

// 各类型的选项校验发生在连接之前。
func TestCreateDatabaseOptions(t *testing.T) {
	c, buf := newTestConn(t)
	tests := []struct {
		name string
		opts string
	}{
		{"host_from alone", "type='redis_cluster', host='h', host_from='a'"},
		{"host_to alone", "type='redis_cluster', host='h', host_to='a'"},
		{"host_from empty", "type='redis_cluster', host='h', host_from='', host_to='a'"},
		{"host_from on mysql", "type='mysql', host='h', user='u', database='d', host_from='a', host_to='b'"},
		{"host_from on redis", "type='redis', host='h', host_from='a', host_to='b'"},
		{"database on redis_cluster", "type='redis_cluster', host='h', database=1"},
		{"user missing on mysql", "type='mysql', host='h', database='d'"},
		{"redis database not number", "type='redis', host='h', database='x'"},
		{"redis database negative", "type='redis', host='h', database='-1'"},
		{"redis_cluster missing host", "type='redis_cluster', port=7001"},
		{"redis bad port", "type='redis', host='h', port=0"},
		{"mysql max_open_conns zero", "type='mysql', host='h', user='u', database='d', max_open_conns=0"},
		{"mysql max_open_conns too big", "type='mysql', host='h', user='u', database='d', max_open_conns=1001"},
		{"mysql read_timeout not number", "type='mysql', host='h', user='u', database='d', read_timeout='abc'"},
		{"mysql pool_size", "type='mysql', host='h', user='u', database='d', pool_size=10"},
		{"doris pool_size", "type='doris', host='h', user='u', database='d', pool_size=10"},
		{"doris missing user", "type='doris', host='h', database='d'"},
		{"clickhouse pool_size", "type='clickhouse', host='h', user='u', database='d', pool_size=10"},
		{"clickhouse write_timeout", "type='clickhouse', host='h', user='u', database='d', write_timeout=10"},
		{"clickhouse missing user", "type='clickhouse', host='h', database='d'"},
		{"redis conn_max_idle_time zero", "type='redis', host='h', conn_max_idle_time=0"},
		{"redis max_retries too big", "type='redis_cluster', host='h', max_retries=11"},
		{"redis max_open_conns", "type='redis', host='h', max_open_conns=1"},
		{"es missing host", "type='elasticsearch', port=9200"},
		{"es database", "type='elasticsearch', host='h', database='d'"},
		{"es scheme removed", "type='elasticsearch', host='h', scheme='https'"},
		{"es password without user", "type='elasticsearch', host='h', password='p'"},
		{"es max_idle_conns zero", "type='elasticsearch', host='h', max_idle_conns=0"},
		{"es max_open_conns", "type='elasticsearch', host='h', max_open_conns=1"},
		{"kafka missing host", "type='kafka', port=9092"},
		{"kafka database", "type='kafka', host='h', database='d'"},
		{"kafka password without user", "type='kafka', host='h', password='p'"},
		{"kafka pool_size", "type='kafka', host='h', pool_size=10"},
		{"kafka read_timeout", "type='kafka', host='h', read_timeout=10"},
		{"kafka connect_timeout zero", "type='kafka', host='h', connect_timeout=0"},
		{"kafka bad port", "type='kafka', host='h', port=0"},
		{"rabbitmq missing host", "type='rabbitmq', user='u'"},
		{"rabbitmq missing user", "type='rabbitmq', host='h'"},
		{"rabbitmq pool_size", "type='rabbitmq', host='h', user='u', pool_size=10"},
		{"rabbitmq read_timeout", "type='rabbitmq', host='h', user='u', read_timeout=10"},
		{"rabbitmq connect_timeout zero", "type='rabbitmq', host='h', user='u', connect_timeout=0"},
		{"rabbitmq management_port zero", "type='rabbitmq', host='h', user='u', management_port=0"},
		{"rabbitmq bad port", "type='rabbitmq', host='h', user='u', port=0"},
		{"s3 missing region", "type='s3', user='u', password='p'"},
		{"s3 missing user", "type='s3', password='p', region='us-east-1'"},
		{"s3 port without host", "type='s3', user='u', password='p', region='us-east-1', port=9100"},
		{"s3 bad path_style", "type='s3', user='u', password='p', region='us-east-1', path_style='maybe'"},
		{"s3 pool_size", "type='s3', user='u', password='p', region='us-east-1', pool_size=10"},
		{"s3 max_idle_conns zero", "type='s3', user='u', password='p', region='us-east-1', max_idle_conns=0"},
		{"s3 connect_timeout zero", "type='s3', user='u', password='p', region='us-east-1', connect_timeout=0"},
		{"scheme unknown", "type='mysql', host='h', user='u', database='d', scheme='http'"},
		{"tls bad value", "type='mysql', host='h', user='u', database='d', tls='maybe'"},
		{"tls_ca without tls", "type='mysql', host='h', user='u', database='d', tls_ca='/ca.pem'"},
		{"tls_insecure without tls", "type='mysql', host='h', user='u', database='d', tls_insecure='true'"},
		{"tls_cert alone", "type='mysql', host='h', user='u', database='d', tls='on', tls_cert='/c.pem'"},
		{"tls_key alone", "type='redis', host='h', tls='on', tls_key='/k.pem'"},
		{"tls_ca empty", "type='risingwave', host='h', user='u', database='d', tls='on', tls_ca=''"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, "CREATE DATABASE x WITH ("+tt.opts+")")
			if got.kind != 0xff || got.code != 1105 {
				t.Fatalf("kind=%v code=%d, want error 1105", got.kind, got.code)
			}
			if countRecords(t, "x") != 0 {
				t.Error("failed create left a record")
			}
		})
	}
}

func TestCreateDatabaseTLSOptions(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeMySQL(t))
	// 明文 fake MySQL 上 tls=on 会连接失败，但选项应被接受并在错误前完成校验；
	// 用可达的明文连接 + tls=off 验证 create_sql 可显式记录 off。
	if got := run(t, c, buf, "CREATE DATABASE plain_tls WITH (type='mysql', host='127.0.0.1', port="+port+", user='u', password='p', database='shop', tls='off')"); got.kind != 0 {
		t.Fatalf("create tls=off: %+v", got)
	}
	wantOff := "CREATE DATABASE `plain_tls` WITH (type = 'mysql', host = '127.0.0.1', port = " + port + ", user = 'u', password = '', database = 'shop', tls = 'off')"
	if got := run(t, c, buf, "SHOW CREATE DATABASE plain_tls"); got.kind != 'r' || len(got.rows) != 1 || got.rows[0][1] != wantOff {
		t.Fatalf("show create: %+v want %q", got, wantOff)
	}

	// tls=on 对明文服务应连接失败（1105），且不落库
	if got := run(t, c, buf, "CREATE DATABASE secure WITH (type='mysql', host='127.0.0.1', port="+port+", user='u', password='p', database='shop', tls='on', tls_insecure='true')"); got.kind != 0xff || got.code != 1105 {
		t.Fatalf("tls=on against plain server: %+v", got)
	}
	if countRecords(t, "secure") != 0 {
		t.Fatal("failed tls create left a record")
	}

	// es tls=on：选项校验通过后因不可达返回连接错误 1105（不是未知选项/语法错误）
	if got := run(t, c, buf, "CREATE DATABASE es_tls WITH (type='elasticsearch', host='127.0.0.1', port=1, tls='on', tls_insecure='true')"); got.kind != 0xff || got.code != 1105 {
		t.Fatalf("es tls=on: %+v", got)
	}
}

func TestCreateESDatabase(t *testing.T) {
	c, buf := newTestConn(t)
	// 模拟开启了安全认证的 ES：根路径要求 Basic 认证 elastic/pw
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); r.URL.Path != "/" || !ok || u != "elastic" || p != "pw" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		io.WriteString(w, `{"cluster_name":"test"}`)
	}))
	t.Cleanup(es.Close)
	port := es.Listener.Addr().(*net.TCPAddr).Port
	create := func(name, opts string) reply {
		return run(t, c, buf, "CREATE DATABASE "+name+" WITH ("+opts+")")
	}
	base := "type='ELASTICSEARCH', host='127.0.0.1', port=" + itoa(port)

	if got := create("e", base+", user='elastic', password='pw', read_timeout=10"); got.kind != 0 {
		t.Fatalf("create es: %+v", got)
	}
	db := app.GetDatabase("e")
	if db == nil || db.Type != "elasticsearch" || db.ES == nil || db.SQL != nil || db.Redis != nil {
		t.Fatalf("after create: %+v", db)
	}
	if err := db.Ping(context.Background()); err != nil {
		t.Fatalf("es ping: %v", err)
	}
	if want := "http://127.0.0.1:" + itoa(port); db.ES.BaseURL != want {
		t.Errorf("base url = %q, want %q", db.ES.BaseURL, want)
	}
	var createSQL, pwd string
	if err := app.Meta.QueryRow(`SELECT create_sql, password FROM databases WHERE name = 'e'`).Scan(&createSQL, &pwd); err != nil {
		t.Fatal(err)
	}
	want := "CREATE DATABASE `e` WITH (type = 'elasticsearch', host = '127.0.0.1', port = " + itoa(port) + ", user = 'elastic', password = '', read_timeout = '10')"
	if createSQL != want || pwd == "" || pwd == "pw" {
		t.Errorf("create_sql=%q password=%q, want create_sql=%q", createSQL, pwd, want)
	}

	// 转发暂不支持，返回明确的错误而不是 panic
	for _, sql := range []string{"USE e", "SELECT * FROM t LIMIT 1", "USE e GET /_cat/indices"} {
		got := run(t, c, buf, sql)
		if sql == "USE e" {
			if got.kind != 0 {
				t.Fatalf("%q: %+v", sql, got)
			}
			continue
		}
		if got.kind != 0xff || got.code != 1105 {
			t.Errorf("%q: kind=%v code=%d, want 1105", sql, got.kind, got.code)
		}
	}

	// 认证失败、地址不可达都不留记录
	if got := create("bad", base+", user='elastic', password='x'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("wrong password: %+v", got)
	}
	if got := create("noauth", base); got.kind != 0xff || got.code != 1105 {
		t.Errorf("no credentials: %+v", got)
	}
	if got := create("dead", "type='elasticsearch', host='127.0.0.1', port=1"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("unreachable: %+v", got)
	}
	for _, name := range []string{"bad", "noauth", "dead"} {
		if app.GetDatabase(name) != nil || countRecords(t, name) != 0 {
			t.Errorf("failed create left %q behind", name)
		}
	}

	// 重启后从 meta.db 恢复，凭据仍然生效
	Stop()
	app.Stop()
	if err := app.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	if db := app.GetDatabase("e"); db == nil || db.ES == nil || db.Ping(context.Background()) != nil {
		t.Fatalf("es after restart: %+v", db)
	}
	if got := run(t, c, buf, "DROP DATABASE e"); got.kind != 0 || app.GetDatabase("e") != nil {
		t.Fatalf("drop es: %+v", got)
	}
}
