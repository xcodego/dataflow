package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"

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
		{"bad type", create("pg", "type='postgres', host='h', user='u', database='d'"), 0xff, 1105},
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
		// 非网关语句需要转发，未选库时返回 1046
		{"table forwarded", "SHOW CREATE TABLE t", 1046},
		{"create only", "SHOW CREATE", 1046},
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
		"CREATE DATABASE r WITH (type='sredis', host='127.0.0.1', port=" + redisPort + ")",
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

	if got := create("r", "type='sredis', host='127.0.0.1', port="+single+", password='pw', database=2"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}
	if err := ping("r"); err != nil {
		t.Fatalf("redis client: %v", err)
	}
	if db := app.GetDatabase("r"); db.Type != "sredis" {
		t.Fatalf("type = %q, want sredis", db.Type)
	} else if _, ok := db.Redis.(*redis.Client); !ok {
		t.Fatalf("redis client is %T, want *redis.Client", db.Redis)
	}
	if sql, opts := stored("r"); sql != "CREATE DATABASE `r` WITH (type = 'sredis', host = '127.0.0.1', port = "+single+", password = '', database = '2')" || opts != "" {
		t.Errorf("redis create_sql=%q options=%q", sql, opts)
	}

	hostMap := "host_from='internal.invalid', host_to='127.0.0.1'"
	if got := create("cr", "type='credis', host='127.0.0.1', port="+cluster+", password='pw', "+hostMap); got.kind != 0 {
		t.Fatalf("create credis: %+v", got)
	}
	if err := ping("cr"); err != nil {
		t.Fatalf("credis ping: %v", err)
	}
	if db := app.GetDatabase("cr"); db.Type != "credis" {
		t.Fatalf("type = %q, want credis", db.Type)
	} else if _, ok := db.Redis.(*redis.ClusterClient); !ok {
		t.Fatalf("credis client is %T, want *redis.ClusterClient", db.Redis)
	}
	sql, opts := stored("cr")
	if want := "CREATE DATABASE `cr` WITH (type = 'credis', host = '127.0.0.1', port = " + cluster + ", password = '', host_from = 'internal.invalid', host_to = '127.0.0.1')"; sql != want {
		t.Errorf("credis create_sql=%q, want %q", sql, want)
	}
	if opts != `{"host_from":"internal.invalid","host_to":"127.0.0.1"}` {
		t.Errorf("credis options=%q", opts)
	}

	// 没有 host_from 时集群通告的地址连不上，创建失败且不留记录
	if got := create("nr", "type='credis', host='127.0.0.1', port="+cluster+", password='pw'"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("credis without host_from: %+v", got)
	}
	if got := create("bad", "type='sredis', host='127.0.0.1', port="+single+", password='x'"); got.kind != 0xff || got.code != 1105 {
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
		{"host_from alone", "type='credis', host='h', host_from='a'"},
		{"host_to alone", "type='credis', host='h', host_to='a'"},
		{"host_from empty", "type='credis', host='h', host_from='', host_to='a'"},
		{"host_from on mysql", "type='mysql', host='h', user='u', database='d', host_from='a', host_to='b'"},
		{"host_from on redis", "type='sredis', host='h', host_from='a', host_to='b'"},
		{"database on credis", "type='credis', host='h', database=1"},
		{"user missing on mysql", "type='mysql', host='h', database='d'"},
		{"redis database not number", "type='sredis', host='h', database='x'"},
		{"redis database negative", "type='sredis', host='h', database='-1'"},
		{"credis missing host", "type='credis', port=7001"},
		{"redis bad port", "type='sredis', host='h', port=0"},
		{"mysql max_open_conns zero", "type='mysql', host='h', user='u', database='d', max_open_conns=0"},
		{"mysql max_open_conns too big", "type='mysql', host='h', user='u', database='d', max_open_conns=1001"},
		{"mysql read_timeout not number", "type='mysql', host='h', user='u', database='d', read_timeout='abc'"},
		{"mysql pool_size", "type='mysql', host='h', user='u', database='d', pool_size=10"},
		{"redis conn_max_idle_time zero", "type='sredis', host='h', conn_max_idle_time=0"},
		{"redis max_retries too big", "type='credis', host='h', max_retries=11"},
		{"redis max_open_conns", "type='sredis', host='h', max_open_conns=1"},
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
