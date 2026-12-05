package server

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"

	"dataflow/app"

	"github.com/redis/go-redis/v9"
)

// fakeCommandReply 是 COMMAND 的应答，只包含测试用到的命令：get(2)、set(-3)、keys(2)、del(-2)、ping(-1)、
// select(2)、hgetall(2)、hmget(-3)，以及检查数量上限的只读命令（见 fakeReadCmds）。
var fakeCommandReply = fmt.Sprintf("*%d\r\n", 8+len(fakeReadCmds)) +
	"*6\r\n$3\r\nget\r\n:2\r\n*1\r\n$8\r\nreadonly\r\n:1\r\n:1\r\n:1\r\n" +
	"*6\r\n$3\r\nset\r\n:-3\r\n*1\r\n$5\r\nwrite\r\n:1\r\n:1\r\n:1\r\n" +
	"*6\r\n$4\r\nkeys\r\n:2\r\n*1\r\n$8\r\nreadonly\r\n:0\r\n:0\r\n:0\r\n" +
	"*6\r\n$3\r\ndel\r\n:-2\r\n*1\r\n$5\r\nwrite\r\n:1\r\n:-1\r\n:1\r\n" +
	"*6\r\n$4\r\nping\r\n:-1\r\n*1\r\n$4\r\nfast\r\n:0\r\n:0\r\n:0\r\n" +
	"*6\r\n$6\r\nselect\r\n:2\r\n*1\r\n$4\r\nfast\r\n:0\r\n:0\r\n:0\r\n" +
	"*6\r\n$7\r\nhgetall\r\n:2\r\n*1\r\n$8\r\nreadonly\r\n:1\r\n:1\r\n:1\r\n" +
	"*6\r\n$5\r\nhmget\r\n:-3\r\n*1\r\n$8\r\nreadonly\r\n:1\r\n:1\r\n:1\r\n" +
	fakeReadCmdsReply()

// fakeReadCmds 是 COMMAND 应答中额外的只读命令及其 arity。
var fakeReadCmds = map[string]int{
	"mget": -2, "lrange": 4, "smembers": 2, "smismember": -3, "zrange": -4, "zrevrange": -4,
	"zrangebyscore": -4, "zrevrangebyscore": -4,
	"scan": -2, "hscan": -3, "sscan": -3, "zscan": -3,
}

func fakeReadCmdsReply() string {
	var b strings.Builder
	for name, arity := range fakeReadCmds {
		fmt.Fprintf(&b, "*6\r\n$%d\r\n%s\r\n:%d\r\n*1\r\n$8\r\nreadonly\r\n:1\r\n:1\r\n:1\r\n", len(name), name, arity)
	}
	return b.String()
}

// startFakeMySQL 启动最小的 MySQL 协议服务，接受任意账号。
// SELECT 返回两行（第二行 name 为 NULL），INSERT 返回影响 3 行，其它语句返回 1064，用于验证转发的结果与错误。
func startFakeMySQL(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeMySQL(nc)
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func serveFakeMySQL(nc net.Conn) {
	defer nc.Close()
	c := &conn{nc: nc, r: bufio.NewReader(nc), w: bufio.NewWriter(nc)}
	caps := uint32(capLongPassword | capProtocol41 | capSecureConn | capPluginAuth)
	hs := []byte{10}
	hs = append(hs, "8.0.0-fake\x00"...)
	hs = binary.LittleEndian.AppendUint32(hs, 1)
	hs = append(hs, "abcdefgh"...)
	hs = append(hs, 0)
	hs = binary.LittleEndian.AppendUint16(hs, uint16(caps))
	hs = append(hs, charsetUTF8MB4)
	hs = binary.LittleEndian.AppendUint16(hs, statusAutocommit)
	hs = binary.LittleEndian.AppendUint16(hs, uint16(caps>>16))
	hs = append(hs, 21)
	hs = append(hs, make([]byte, 10)...)
	hs = append(hs, "ijklmnopqrst"...)
	hs = append(hs, 0)
	hs = append(hs, "mysql_native_password"...)
	hs = append(hs, 0)
	if c.writePacket(hs) != nil || c.w.Flush() != nil {
		return
	}
	if _, err := c.readPacket(); err != nil {
		return
	}
	if c.writeOK(0) != nil || c.w.Flush() != nil {
		return
	}
	for {
		pkt, err := c.readPacket()
		if err != nil || len(pkt) == 0 || pkt[0] == comQuit {
			return
		}
		var werr error
		switch {
		case pkt[0] == comPing:
			werr = c.writeOK(0)
		case pkt[0] == comQuery:
			werr = fakeMySQLReply(c, string(pkt[1:]))
		default:
			werr = c.writeErr(newErr(1047, "08S01", "Unknown command"))
		}
		if werr != nil || c.w.Flush() != nil {
			return
		}
	}
}

func fakeMySQLReply(c *conn, q string) error {
	// 与真实 MySQL 一样忽略开头的注释，按第一个关键字判断语句类型
	toks, _ := tokenize(q)
	first := ""
	if len(toks) > 0 {
		first = strings.ToUpper(toks[0].text)
	}
	switch first {
	case "SELECT":
		return c.writeResultSet([]string{"id", "name"}, [][]sql.NullString{
			{{String: "1", Valid: true}, {String: "alice", Valid: true}},
			{{String: "2", Valid: true}, {}},
		})
	case "INSERT":
		return c.writeOK(3)
	case "BEGIN", "COMMIT", "ROLLBACK", "START":
		return c.writeOK(0)
	}
	return c.writeErr(newErr(1064, "42000", "fake syntax error near '%s'", q))
}

func errCode(err error) uint16 {
	var me *mysqlError
	if errors.As(err, &me) {
		return me.code
	}
	return 0
}

func TestSplitRedisArgs(t *testing.T) {
	tests := []struct {
		in      string
		want    []string
		wantErr bool
	}{
		{"GET k", []string{"GET", "k"}, false},
		{"  SET   k  v  ", []string{"SET", "k", "v"}, false},
		{`SET k "a b\n"`, []string{"SET", "k", "a b\n"}, false},
		{`SET k 'a\'b "c"'`, []string{"SET", "k", `a'b "c"`}, false},
		{"KEYS *", []string{"KEYS", "*"}, false},
		{"GET #k", []string{"GET", "#k"}, false},
		{"", nil, false},
		{`SET k "open`, nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := splitRedisArgs(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("splitRedisArgs(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("splitRedisArgs(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestIsAlwaysGatewayStmt(t *testing.T) {
	tests := []struct {
		sql  string
		want bool
	}{
		{"CREATE DATABASE d WITH (type='mysql')", true},
		{"DROP DATABASE d", true},
		{"SHOW CREATE DATABASE d", true},
		{"SHOW CREATE SCHEMA d", true},
		{"SHOW DATABASES", true},
		{"SHOW CREATE TABLE t", true},
		{"SHOW COLUMNS FROM t", true},
		{"SHOW COLLECTIONS", true},
		{"KILL 1", true},
		{"KILL QUERY 2", true},
		{"KILL CONNECTION 3", true},
		{"SELECT DATABASE()", true},
		{"SELECT SCHEMA()", true},
		{"SELECT DATABASE() AS db", true},
		{"SELECT SCHEMA() s", true},
		{"SELECT DATABASE() LIMIT 1", true},
		{"SELECT 1", false},
		{"SELECT DATABASE() FROM t", false},
		{"SELECT USER(), DATABASE()", false},
		{"SET NAMES utf8mb4", false}, // SET 不进 always 名单，按形态在 isGatewayStmt 判断
		{"SET k v", false},
		{"CREATE USER u", false},
		{"CREATE TABLE t (a INT)", false},
		{"DROP TABLE t", false},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, err := tokenize(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			if got := isAlwaysGatewayStmt(toks); got != tt.want {
				t.Errorf("isAlwaysGatewayStmt(%q) = %v, want %v", tt.sql, got, tt.want)
			}
		})
	}
}

func TestIsGatewaySetStmt(t *testing.T) {
	tests := []struct {
		sql  string
		want bool
	}{
		{"SET NAMES utf8mb4", true},
		{"SET GLOBAL max_query_limit = 1", true},
		{"SET autocommit = 1", true},
		{"SET @@sql_mode = ''", true},
		{"SET k v", false},
		{"GET k", false},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, err := tokenize(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			if got := isGatewaySetStmt(toks); got != tt.want {
				t.Errorf("isGatewaySetStmt(%q) = %v, want %v", tt.sql, got, tt.want)
			}
		})
	}
}

func TestIsGatewayStmt(t *testing.T) {
	tests := []struct {
		sql  string
		want bool
	}{
		{"USE db", true},
		{"UNUSE", true},
		{"GRANT SELECT ON *.* TO u", true},
		{"REVOKE ALL ON *.* FROM u", true},
		{"CREATE DATABASE d WITH (type='mysql')", true},
		{"CREATE USER u", true},
		{"CREATE TABLE t (a INT)", false},
		{"DROP DATABASE d", true},
		{"DROP USER u", true},
		{"DROP TABLE t", false},
		{"ALTER USER u IDENTIFIED BY 'x'", true},
		{"ALTER TABLE t ADD c INT", false},
		{"SHOW DATABASES", true},
		{"SHOW GRANTS", true},
		{"SHOW GLOBAL VARIABLES", true},
		{"SHOW VARIABLES LIKE 'x'", true},
		{"SHOW FULL TABLES", true},
		{"SHOW TABLE STATUS", true},
		{"SHOW CREATE DATABASE d", true},
		{"SHOW CREATE TABLE t", true},
		{"SHOW COLUMNS FROM t", true},
		{"SHOW FULL COLUMNS FROM t", true},
		{"SHOW COLLECTIONS", true},
		{"show collections", true},
		{"SELECT @@version", true},
		{"SELECT 1", true},
		{"SELECT * FROM t", false},
		{"select a from t", false},
		{"SET NAMES utf8mb4", true},
		{"SET autocommit = 1", true},
		{"SET @@sql_mode = ''", true},
		{"SET GLOBAL x = 1", true},
		{"SET PASSWORD = 'x'", true},
		{"SET k v", false},
		{"GET k", false},
		{"INSERT INTO t VALUES (1)", false},
		{"PING", false},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, err := tokenize(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			if got := isGatewayStmt(toks); got != tt.want {
				t.Errorf("isGatewayStmt(%q) = %v, want %v", tt.sql, got, tt.want)
			}
		})
	}
}

func TestTxStmtKind(t *testing.T) {
	tests := []struct {
		sql  string
		want string
	}{
		{"BEGIN", "begin"},
		{"begin work", "begin"},
		{"START TRANSACTION", "begin"},
		{"START TRANSACTION READ ONLY", "begin"},
		{"COMMIT", "commit"},
		{"ROLLBACK", "rollback"},
		{"SELECT 1", ""},
		{"UPDATE t SET a=1", ""},
	}
	for _, tt := range tests {
		toks, err := tokenize(tt.sql)
		if err != nil {
			t.Fatal(err)
		}
		if got := txStmtKind(toks); got != tt.want {
			t.Errorf("txStmtKind(%q) = %q, want %q", tt.sql, got, tt.want)
		}
	}
}

func TestCheckSQL(t *testing.T) {
	tests := []struct {
		sql      string
		need     perm
		query    bool
		wantCode uint16 // 0 表示通过
	}{
		{"SELECT * FROM t WHERE a = ';'", permRead, true, 0},
		{"select count(*) from t", permRead, true, 0},
		{"SHOW COLUMNS FROM t", permRead, true, 0},
		{"INSERT INTO t VALUES (1, 'x')", permWrite, false, 0},
		{"UPDATE t SET a = 1 WHERE b = 2", permWrite, false, 0},
		{"DELETE FROM t", permWrite, false, 0},
		{"WITH x AS (SELECT 1) SELECT * FROM x", permWrite, true, 0},
		{"CREATE TABLE t (a INT, b VARCHAR(10))", permAdmin, false, 0},
		{"DROP TABLE t", permAdmin, false, 0},
		{"BEGIN", permWrite, false, 0},
		{"BEGIN WORK", permWrite, false, 0},
		{"START TRANSACTION", permWrite, false, 0},
		{"START TRANSACTION READ ONLY", permWrite, false, 0},
		{"COMMIT", permWrite, false, 0},
		{"ROLLBACK", permWrite, false, 0},
		{"`SELECT` 1", perm{}, false, 1064},
		{"GET k", perm{}, false, 1064},
		{"SET k v", perm{}, false, 1064},
		{"PING", perm{}, false, 1064},
		{"SELECT 1; SELECT 2", perm{}, false, 1064},
		{"SELECT (1", perm{}, false, 1064},
		{"SELECT 1))", perm{}, false, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, err := tokenize(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			stmt, err := checkSQL(toks)
			if code := errCode(err); code != tt.wantCode {
				t.Fatalf("checkSQL(%q) code = %d (%v), want %d", tt.sql, code, err, tt.wantCode)
			}
			if tt.wantCode == 0 && (stmt.need != tt.need || stmt.query != tt.query) {
				t.Errorf("checkSQL(%q) = %+v, want need %v query %v", tt.sql, stmt, tt.need, tt.query)
			}
		})
	}
}

func TestCheckRedis(t *testing.T) {
	cmds := map[string]*redis.CommandInfo{
		"get":    {Name: "get", Arity: 2, Flags: []string{"readonly", "fast"}},
		"set":    {Name: "set", Arity: -3, Flags: []string{"write", "denyoom"}},
		"del":    {Name: "del", Arity: -2, Flags: []string{"write"}},
		"ping":   {Name: "ping", Arity: -1, Flags: []string{"fast"}},
		"select": {Name: "select", Arity: 2, Flags: []string{"fast"}},
		"config": {Name: "config", Arity: -2, Flags: []string{"admin", "noscript"}},
	}
	tests := []struct {
		cmd      string
		table    map[string]*redis.CommandInfo
		need     perm
		wantCode uint16
	}{
		{"GET k", cmds, permRead, 0},
		{"get k", cmds, permRead, 0},
		{"GET", cmds, perm{}, 1064},
		{"GET a b", cmds, perm{}, 1064},
		{"SET k v", cmds, permWrite, 0},
		{"SET k", cmds, perm{}, 1064},
		{"DEL a b c", cmds, permWrite, 0},
		{"PING", cmds, permRead, 0},
		{"SELECT 0", cmds, permRead, 0}, // redis 选库，不是 SQL
		{"SELECT 1", cmds, permRead, 0},
		{"CONFIG GET x", cmds, perm{}, 1105},
		{"KEYS *", cmds, perm{}, 1105},
		{"FLUSHALL", cmds, perm{}, 1105},
		{"NOPE k", cmds, perm{}, 1064},
		{"SELECT * FROM t", cmds, perm{}, 1064}, // arity 不符
		{"INSERT INTO t VALUES (1)", cmds, perm{}, 1064},
		{"AUTH x", cmds, perm{}, 1105},
		{"1abc", cmds, perm{}, 1064},
		// 服务端不支持 COMMAND 时只检查名称格式，权限按管理员处理
		{"NOPE k", nil, permAdmin, 0},
		{"GET k", nil, permAdmin, 0},
		{"SELECT 1", nil, permAdmin, 0},
		{"SELECT * FROM t", nil, permAdmin, 0}, // COMMAND 不可用时无法按 arity 区分
		// 屏蔽的命令不依赖 COMMAND 表
		{"KEYS *", nil, perm{}, 1105},
		{"SHUTDOWN", nil, perm{}, 1105},
		// 阻塞命令
		{"BLPOP k 0", nil, perm{}, 1105},
		{"blmpop 0 1 k LEFT", nil, perm{}, 1105},
		{"BZPOPMIN k 0", nil, perm{}, 1105},
		{"WAIT 1 0", nil, perm{}, 1105},
		{"XREAD COUNT 1 BLOCK 0 STREAMS s $", nil, perm{}, 1105},
		{"XREADGROUP GROUP g c block 0 STREAMS s >", nil, perm{}, 1105},
		// 不带 BLOCK 的 XREAD 不阻塞；STREAMS 之后和 GROUP 名称中的 block 不是选项
		{"XREAD COUNT 1 STREAMS block $", nil, permAdmin, 0},
		{"XREADGROUP GROUP block c STREAMS s >", nil, permAdmin, 0},
	}
	for _, tt := range tests {
		t.Run(tt.cmd, func(t *testing.T) {
			got, err := checkRedis(strings.Fields(tt.cmd), tt.table)
			if code := errCode(err); code != tt.wantCode {
				t.Fatalf("checkRedis(%q) code = %d (%v), want %d", tt.cmd, code, err, tt.wantCode)
			}
			if tt.wantCode == 0 && got != tt.need {
				t.Errorf("checkRedis(%q) = %v, want %v", tt.cmd, got, tt.need)
			}
		})
	}
}

// TestForwardRedis 通过网关转发到 redis 库：命令执行、结果格式、转发前的检查与权限。
func TestForwardRedis(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE r WITH (type='redis', host='127.0.0.1', port="+port+")"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE R"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
		wantRows [][]string
	}{
		{"ping", "PING", 'r', 0, [][]string{{"PONG"}}},
		{"ping with semicolon", "ping ;", 'r', 0, [][]string{{"PONG"}}},
		{"set", `SET k "v v"`, 'r', 0, [][]string{{"OK"}}},
		{"get nil", "GET k", 'r', 0, nil},
		{"keys banned", "KEYS *", 0xff, 1105, nil},
		{"admin banned", "CONFIG GET maxmemory", 0xff, 1105, nil},
		{"flushall banned", "FLUSHALL", 0xff, 1105, nil},
		{"redis select db", "SELECT 0", 'r', 0, [][]string{{"OK"}}},
		{"sql-like select", "SELECT * FROM t", 0xff, 1064, nil}, // arity，非 SQL 关键字拒绝
		{"sql insert", "INSERT INTO t VALUES (1)", 0xff, 1064, nil},
		{"sql show", "SHOW COLUMNS FROM t", 0xff, 1064, nil},
		{"unknown command", "NOPE k", 0xff, 1064, nil},
		{"wrong arity", "GET", 0xff, 1064, nil},
		{"banned", "AUTH x", 0xff, 1105, nil},
		{"unclosed quote", `SET k "v`, 0xff, 1064, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantKind == 'r' && (!reflect.DeepEqual(got.cols, []string{"result"}) || !reflect.DeepEqual(got.rows, tt.wantRows)) {
				t.Errorf("%q: cols=%v rows=%v, want [result] %v", tt.sql, got.cols, got.rows, tt.wantRows)
			}
		})
	}

	// 网关语句不受当前库影响
	if got := run(t, c, buf, "SET NAMES utf8mb4"); got.kind != 0 {
		t.Errorf("SET NAMES after USE: %+v", got)
	}

	c.user = "nobody"
	if got := run(t, c, buf, "PING"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: kind=%v code=%d, want 1227", got.kind, got.code)
	}
	c.user = "root"
}

// TestForwardMySQL 通过网关转发到 mysql 库：结果集、影响行数、错误码透传、转发前的检查与权限。
func TestForwardMySQL(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeMySQL(t))
	if got := run(t, c, buf, "CREATE DATABASE m WITH (type='mysql', host='127.0.0.1', port="+port+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}

	// 未选库时非网关语句鉴权后返回 1105
	if got := run(t, c, buf, "SELECT id FROM users"); got.kind != 0xff || got.code != 1105 {
		t.Errorf("no database: kind=%v code=%d, want 1105", got.kind, got.code)
	}
	if got := run(t, c, buf, "USE nope"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}
	if got := run(t, c, buf, "SELECT id FROM users"); got.kind != 0xff || got.code != 1049 {
		t.Errorf("unknown database: kind=%v code=%d, want 1049", got.kind, got.code)
	}
	if got := run(t, c, buf, "USE M"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
		wantCols []string
		wantRows [][]string
	}{
		{"select", "SELECT id, name FROM users LIMIT 10", 'r', 0, []string{"id", "name"}, [][]string{{"1", "alice"}, {"2", "NULL"}}},
		{"select semicolon", "select id, name from users limit 10;", 'r', 0, []string{"id", "name"}, [][]string{{"1", "alice"}, {"2", "NULL"}}},
		{"insert", "INSERT INTO users VALUES (1)", 0, 0, nil, nil},
		{"remote error", "DELETE FROM users WHERE id = 1", 0xff, 1064, nil, nil},
		{"select without limit", "SELECT id, name FROM users", 0xff, 1105, nil, nil},
		{"select limit too large", "SELECT id, name FROM users LIMIT 10001", 0xff, 1105, nil, nil},
		{"select offset too large", "SELECT id, name FROM users LIMIT 10 OFFSET 1000001", 0xff, 1105, nil, nil},
		{"delete without where", "DELETE FROM users", 0xff, 1105, nil, nil},
		{"update without where", "UPDATE users SET name = 'x'", 0xff, 1105, nil, nil},
		{"remote create", "CREATE TABLE t (a INT)", 0xff, 1064, nil, nil},
		{"redis command", "GET k", 0xff, 1064, nil, nil},
		{"redis set", "SET k v", 0xff, 1064, nil, nil},
		{"redis ping", "PING", 0xff, 1064, nil, nil},
		{"multiple statements", "SELECT 1 FROM t LIMIT 1; SELECT 2", 0xff, 1064, nil, nil},
		{"unbalanced parentheses", "SELECT (1 FROM t LIMIT 1", 0xff, 1064, nil, nil},
		{"unclosed quote", "SELECT 'abc FROM t", 0xff, 1064, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantKind == 'r' && (!reflect.DeepEqual(got.cols, tt.wantCols) || !reflect.DeepEqual(got.rows, tt.wantRows)) {
				t.Errorf("%q: cols=%v rows=%v, want %v %v", tt.sql, got.cols, got.rows, tt.wantCols, tt.wantRows)
			}
		})
	}

	c.user = "nobody"
	if got := run(t, c, buf, "SELECT id FROM users LIMIT 1"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: kind=%v code=%d, want 1227", got.kind, got.code)
	}
	c.user = "root"
}

// TestForwardOnce USE name 语句：固定转发给 name 指定的库，只作用于这一条语句，不改变会话的当前库，
// 不受表名中库名限定的影响；语法预检与权限判断与普通转发相同。
func TestForwardOnce(t *testing.T) {
	c, buf := newTestConn(t)
	mysqlPort := itoa(startFakeMySQL(t))
	redisPort := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE om WITH (type='mysql', host='127.0.0.1', port="+mysqlPort+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create mysql: %+v", got)
	}
	if got := run(t, c, buf, "CREATE DATABASE orr WITH (type='redis', host='127.0.0.1', port="+redisPort+")"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}
	// 会话当前库是 redis，验证 USE name 语句不改变它
	if got := run(t, c, buf, "USE orr"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	selectRows := [][]string{{"1", "alice"}, {"2", "NULL"}}
	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
		wantRows [][]string
	}{
		{"mysql select", "USE om SELECT id, name FROM users LIMIT 10", 'r', 0, selectRows},
		{"mysql select semicolon", "use om select id, name from users limit 10;", 'r', 0, selectRows},
		{"mysql backtick name", "USE `OM` SELECT id FROM users LIMIT 10", 'r', 0, selectRows},
		{"mysql insert", "USE om INSERT INTO users VALUES (1)", 0, 0, nil},
		// 表名中的库名限定不影响目标：发给 om，而不是 orr
		{"mysql qualified to redis name", "USE om SELECT id FROM orr.users LIMIT 10", 'r', 0, selectRows},
		{"redis with mysql qualified", "USE orr SELECT id FROM om.users LIMIT 10", 0xff, 1064, nil},
		// 转发前的语法预检
		{"mysql unbalanced parentheses", "USE om SELECT (1 FROM t LIMIT 1", 0xff, 1064, nil},
		{"mysql multiple statements", "USE om SELECT 1 FROM t LIMIT 1; SELECT 2", 0xff, 1064, nil},
		{"mysql unknown statement", "USE om CALL p()", 0xff, 1064, nil},
		{"mysql unclosed quote", "USE om SELECT 'abc FROM t", 0xff, 1064, nil},
		{"mysql redis command", "USE om GET k", 0xff, 1064, nil},
		// name 之后只有注释与 ; 时不是语句，等同于 USE name（这里选的是当前库 orr，不改变会话状态）
		{"use name with only comment", "USE orr /* x */ ;", 0, 0, nil},
		{"mysql leading comment", "/* c */ USE om SELECT id, name FROM users LIMIT 10", 'r', 0, selectRows},
		{"mysql comments around", "USE om /* a */ SELECT id, name /* b */ FROM users LIMIT 10 -- c", 'r', 0, selectRows},
		{"mysql hash comment", "-- x\nUSE om SELECT id, name FROM users LIMIT 10 # c", 'r', 0, selectRows},
		{"mysql comment before semicolon", "USE om SELECT id, name FROM users LIMIT 10 /* c */;", 'r', 0, selectRows},
		// 拦截规则
		{"mysql without limit", "USE om SELECT id FROM users", 0xff, 1105, nil},
		{"mysql delete without where", "USE om DELETE FROM users", 0xff, 1105, nil},
		{"redis set", `USE orr SET k "v v"`, 'r', 0, [][]string{{"OK"}}},
		{"redis get", "USE orr get k", 'r', 0, nil},
		{"redis unknown command", "USE orr NOPE k", 0xff, 1064, nil},
		{"redis wrong arity", "USE orr GET", 0xff, 1064, nil},
		{"redis banned", "USE orr AUTH x", 0xff, 1105, nil},
		{"redis keys banned", "USE orr KEYS *", 0xff, 1105, nil},
		{"redis sql", "USE orr SELECT * FROM t", 0xff, 1064, nil},
		{"redis unclosed quote", `USE orr SET k "v`, 0xff, 1064, nil},
		{"unknown database", "USE nope SELECT id FROM users LIMIT 1", 0xff, 1049, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantKind == 'r' && !reflect.DeepEqual(got.rows, tt.wantRows) {
				t.Errorf("%q: rows=%v, want %v", tt.sql, got.rows, tt.wantRows)
			}
		})
	}

	// 会话当前库仍是 redis：普通 SQL 被拒绝
	if got := run(t, c, buf, "SELECT id FROM users LIMIT 10"); got.kind != 0xff || got.code != 1064 {
		t.Errorf("current database changed: kind=%v code=%d, want 1064", got.kind, got.code)
	}

	// 库名限定不改写，语句文本原样发给 MySQL（假 MySQL 的错误信息中带有收到的语句）
	err := c.query(context.Background(), "USE om DELETE FROM `orr`.`users` WHERE id = 1")
	var me *mysqlError
	if !errors.As(err, &me) {
		t.Fatalf("err = %v, want mysql error", err)
	}
	if want := "DELETE FROM `orr`.`users` WHERE id = 1"; !strings.Contains(me.msg, want) {
		t.Errorf("forwarded %q, want it to contain %q", me.msg, want)
	}

	// 权限：只读账号可以查询，不能写
	for _, q := range []string{"CREATE USER ro IDENTIFIED BY 'x'", "GRANT READ ON *.* TO ro"} {
		if got := run(t, c, buf, q); got.kind != 0 {
			t.Fatalf("%q: %+v", q, got)
		}
	}
	c.user = "ro"
	perms := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
	}{
		{"mysql read", "USE om SELECT id FROM users LIMIT 1", 'r', 0},
		{"mysql write", "USE om INSERT INTO users VALUES (1)", 0xff, 1227},
		{"mysql admin", "USE om DROP TABLE users", 0xff, 1227},
		{"redis read", "USE orr GET k", 'r', 0},
		{"redis write", "USE orr SET k v", 0xff, 1227},
	}
	for _, tt := range perms {
		t.Run("perm "+tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Errorf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
		})
	}
	c.user = "nobody"
	if got := run(t, c, buf, "USE om SELECT id FROM users LIMIT 1"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: kind=%v code=%d, want 1227", got.kind, got.code)
	}
	c.user = "root"
}

// TestForwardRedisPrivilege 只读账号可以执行读命令，写命令（SET、DEL）被拒绝；普通转发与 USE name 语句权限一致。
func TestForwardRedisPrivilege(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE pr WITH (type='redis', host='127.0.0.1', port="+port+")"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	for _, q := range []string{"CREATE USER ro IDENTIFIED BY 'x'", "GRANT READ ON *.* TO ro"} {
		if got := run(t, c, buf, q); got.kind != 0 {
			t.Fatalf("%q: %+v", q, got)
		}
	}
	if got := run(t, c, buf, "USE pr"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
	}{
		{"read", "GET k", 'r', 0},
		{"keys banned", "KEYS *", 0xff, 1105},
		{"config banned", "CONFIG GET maxmemory", 0xff, 1105},
		{"write set", "SET k v", 0xff, 1227},
		{"write del", "DEL k", 0xff, 1227},
		{"write set via use", "USE pr SET k v", 0xff, 1227},
		{"read via use", "USE pr GET k", 'r', 0},
	}
	c.user = "ro"
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Errorf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
		})
	}
	c.user = "root"
}

// TestForwardRedisHash HGETALL、HMGET、MGET 的结果为 (key, value) 两列，value 为 NULL 的行不返回；HSCAN、ZSCAN 的结果为 (cursor, key, value) 三列；SCAN、SSCAN 的结果为 (cursor, value) 两列；语法错误与其它命令一致。
func TestForwardRedisHash(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE h WITH (type='redis', host='127.0.0.1', port="+port+")"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE h"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	kv := []string{"key", "value"}
	cks := []string{"cursor", "key", "value"}
	ck := []string{"cursor", "value"}
	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
		wantCols []string
		wantRows [][]string
	}{
		// RESP2 扁平数组，按服务端返回的顺序
		{"hgetall", "HGETALL h", 'r', 0, kv, [][]string{{"b", "2"}, {"a", "1"}}},
		{"hgetall semicolon", "hgetall h;", 'r', 0, kv, [][]string{{"b", "2"}, {"a", "1"}}},
		{"hgetall via use", "USE h HGETALL h", 'r', 0, kv, [][]string{{"b", "2"}, {"a", "1"}}},
		// HMGET、MGET 的列为 key、value，value 为 NULL 的行不返回
		{"hmget", "HMGET h a b", 'r', 0, kv, [][]string{{"a", "1"}}},
		{"hmget single", "HMGET h b", 'r', 0, kv, nil},
		{"hmget via use", "USE h HMGET h a", 'r', 0, kv, [][]string{{"a", "1"}}},
		{"mget", "MGET a b", 'r', 0, kv, [][]string{{"a", "1"}}},
		{"mget single", "MGET b", 'r', 0, kv, nil},
		{"mget via use", "USE h MGET a", 'r', 0, kv, [][]string{{"a", "1"}}},
		// SMISMEMBER 的 key 为请求的成员，value 为 1 或 0，不存在的成员同样返回（value 为 0 而非 NULL）
		{"smismember", "SMISMEMBER s a b", 'r', 0, kv, [][]string{{"a", "1"}, {"b", "0"}}},
		{"smismember single", "SMISMEMBER s b", 'r', 0, kv, [][]string{{"b", "0"}}},
		{"smismember via use", "USE h SMISMEMBER s a", 'r', 0, kv, [][]string{{"a", "1"}}},
		{"smismember wrong arity", "SMISMEMBER s", 0xff, 1064, nil, nil},
		// HSCAN 每行带本次应答的游标；空页仍返回一行，游标不丢失
		{"hscan", "HSCAN h 0", 'r', 0, cks, [][]string{{"7", "f", "1"}, {"7", "g", "2"}}},
		{"hscan options", "HSCAN h 0 MATCH f* COUNT 100", 'r', 0, cks, [][]string{{"7", "f", "1"}, {"7", "g", "2"}}},
		{"hscan via use", "USE h HSCAN h 0", 'r', 0, cks, [][]string{{"7", "f", "1"}, {"7", "g", "2"}}},
		{"hscan empty page", "HSCAN h 7", 'r', 0, cks, [][]string{{"0", "NULL", "NULL"}}},
		{"hscan wrong arity", "HSCAN h", 0xff, 1064, nil, nil},
		// ZSCAN 与 HSCAN 相同：(cursor, key, value)，key 为成员，value 为分数
		{"zscan", "ZSCAN z 0", 'r', 0, cks, [][]string{{"7", "f", "1"}, {"7", "g", "2"}}},
		{"zscan via use", "USE h ZSCAN z 0", 'r', 0, cks, [][]string{{"7", "f", "1"}, {"7", "g", "2"}}},
		{"zscan empty page", "ZSCAN z 7", 'r', 0, cks, [][]string{{"0", "NULL", "NULL"}}},
		{"zscan wrong arity", "ZSCAN z", 0xff, 1064, nil, nil},
		// SCAN、SSCAN 的结果为 (cursor, value) 两列，每个元素占一行，每行带游标；空页仍返回一行，value 为 NULL
		{"scan", "SCAN 0", 'r', 0, ck, [][]string{{"7", "a"}, {"7", "b"}}},
		{"scan via use", "USE h SCAN 0 MATCH a*", 'r', 0, ck, [][]string{{"7", "a"}, {"7", "b"}}},
		{"scan empty page", "SCAN 7", 'r', 0, ck, [][]string{{"0", "NULL"}}},
		{"scan wrong arity", "SCAN", 0xff, 1064, nil, nil},
		{"sscan", "SSCAN s 0", 'r', 0, ck, [][]string{{"7", "a"}, {"7", "b"}}},
		{"sscan empty page", "SSCAN s 7", 'r', 0, ck, [][]string{{"0", "NULL"}}},
		{"sscan wrong arity", "SSCAN s", 0xff, 1064, nil, nil},
		// ZRANGE 带 WITHSCORES 时为 (key, value) 两列，key 为成员，value 为分数；不带时仍为单列 result
		{"zrange withscores", "ZRANGE z 0 -1 WITHSCORES", 'r', 0, kv, [][]string{{"a", "1"}, {"b", "2.5"}}},
		{"zrange withscores lowercase", "zrange z 0 -1 withscores", 'r', 0, kv, [][]string{{"a", "1"}, {"b", "2.5"}}},
		{"zrange withscores via use", "USE h ZRANGE z 0 -1 WITHSCORES", 'r', 0, kv, [][]string{{"a", "1"}, {"b", "2.5"}}},
		{"zrange without withscores", "ZRANGE z 0 -1", 'r', 0, []string{"result"}, [][]string{{"a"}, {"b"}}},
		// ZRANGEBYSCORE 同样：带 WITHSCORES 为 (key, value)，选项可在 LIMIT 前后
		{"zrangebyscore withscores", "ZRANGEBYSCORE z -inf +inf WITHSCORES", 'r', 0, kv, [][]string{{"a", "1"}, {"b", "2.5"}}},
		{"zrangebyscore withscores limit", "ZRANGEBYSCORE z -inf +inf WITHSCORES LIMIT 0 10", 'r', 0, kv, [][]string{{"a", "1"}, {"b", "2.5"}}},
		{"zrangebyscore withscores via use", "USE h ZRANGEBYSCORE z -inf +inf WITHSCORES", 'r', 0, kv, [][]string{{"a", "1"}, {"b", "2.5"}}},
		{"zrangebyscore without withscores", "ZRANGEBYSCORE z -inf +inf", 'r', 0, []string{"result"}, [][]string{{"a"}, {"b"}}},
		{"hgetall wrong arity", "HGETALL", 0xff, 1064, nil, nil},
		{"hmget wrong arity", "HMGET h", 0xff, 1064, nil, nil},
		{"mget wrong arity", "MGET", 0xff, 1064, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantKind == 'r' && (!reflect.DeepEqual(got.cols, tt.wantCols) || !reflect.DeepEqual(got.rows, tt.wantRows)) {
				t.Errorf("%q: cols=%v rows=%v, want %v %v", tt.sql, got.cols, got.rows, tt.wantCols, tt.wantRows)
			}
		})
	}
	c.user = "root"
}

// TestRedisMemberScoreRows 覆盖 ZRANGE WITHSCORES 的 RESP3 嵌套应答（go-redis 默认协议），假 redis 只返回 RESP2 的扁平形式。
func TestRedisMemberScoreRows(t *testing.T) {
	want := [][]sql.NullString{
		{{String: "a", Valid: true}, {String: "1", Valid: true}},
		{{String: "b", Valid: true}, {String: "2.5", Valid: true}},
	}
	tests := []struct {
		name string
		v    any
		want [][]sql.NullString
	}{
		{"resp2 flat", []any{"a", "1", "b", "2.5"}, want},
		{"resp3 nested", []any{[]any{"a", 1.0}, []any{"b", 2.5}}, want},
		{"empty", []any{}, [][]sql.NullString{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := redisMemberScoreRows(tt.v); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("redisMemberScoreRows(%v) = %v, want %v", tt.v, got, tt.want)
			}
		})
	}
}

// TestRedisPairRows 覆盖 RESP3 的 map 应答（go-redis 默认协议），测试环境中的假 redis 只返回 RESP2。
func TestRedisPairRows(t *testing.T) {
	tests := []struct {
		name string
		v    any
		want [][]sql.NullString
	}{
		{"resp2 flat", []any{"b", "2", "a", "1"}, [][]sql.NullString{
			{{String: "b", Valid: true}, {String: "2", Valid: true}},
			{{String: "a", Valid: true}, {String: "1", Valid: true}},
		}},
		{"resp3 map sorted by field", map[any]any{"b": "2", "a": "1", "c": nil}, [][]sql.NullString{
			{{String: "a", Valid: true}, {String: "1", Valid: true}},
			{{String: "b", Valid: true}, {String: "2", Valid: true}},
		}},
		{"resp2 flat skips null value", []any{"b", nil, "a", "1"}, [][]sql.NullString{
			{{String: "a", Valid: true}, {String: "1", Valid: true}},
		}},
		{"empty", []any{}, [][]sql.NullString{}},
		{"empty map", map[any]any{}, [][]sql.NullString{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := redisPairRows(tt.v); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("redisPairRows(%v) = %v, want %v", tt.v, got, tt.want)
			}
		})
	}
}

func TestCheckSQLRules(t *testing.T) {
	tests := []struct {
		sql     string
		wantErr bool
	}{
		{"SELECT * FROM t LIMIT 10", false},
		{"select * from t limit 10000", false},
		{"SELECT * FROM t LIMIT 0", false},
		{"SELECT * FROM t LIMIT 10 OFFSET 1000000", false},
		{"SELECT * FROM t LIMIT 1000000, 10", false},
		{"SELECT * FROM t WHERE a IN (SELECT a FROM u LIMIT 99999) LIMIT 5", false},
		{"SELECT * FROM t UNION SELECT * FROM u LIMIT 5", false},
		{"SELECT * FROM t LIMIT 10 FOR UPDATE", false},
		{"SELECT 1", false},
		{"SELECT 1 + 2 AS n", false},
		{"SELECT 1 LIMIT 10", false},
		{"SELECT 1 LIMIT 10001", true}, // 无 FROM 不强制 LIMIT，写了仍校验上限
		{"WITH x AS (SELECT 1 FROM t LIMIT 1) SELECT 1", false},
		{"SELECT * FROM t", true},
		{"SELECT * FROM t LIMIT 10001", true},
		{"SELECT * FROM t LIMIT 99999999999999999999999", true},
		{"SELECT * FROM t LIMIT 10 OFFSET 1000001", true},
		{"SELECT * FROM t LIMIT 1000001, 10", true},
		{"SELECT * FROM t LIMIT 5, 10001", true},
		{"SELECT * FROM t LIMIT ?", true},
		{"SELECT * FROM t LIMIT 1.5", true},
		{"SELECT * FROM t LIMIT", true},
		{"SELECT * FROM t LIMIT 10 OFFSET", true},
		{"SELECT * FROM (SELECT * FROM t LIMIT 5) x", true},
		{"SELECT * FROM t WHERE a = 'limit 5'", true},
		{"SELECT * FROM t LIMIT 10 /*! ,99999999 */", true},
		{"WITH x AS (SELECT 1 LIMIT 1) SELECT * FROM x", true},
		{"WITH x AS (SELECT 1 LIMIT 1) SELECT * FROM x LIMIT 5", false},
		{"UPDATE t SET a = 1 WHERE b = 2", false},
		{"UPDATE t SET a = 1 WHERE b = 2 LIMIT 100000", false},
		{"DELETE FROM t WHERE id IN (SELECT id FROM u)", false},
		{"UPDATE t SET a = 1", true},
		{"DELETE FROM t", true},
		{"DELETE FROM t LIMIT 10", true},
		{"UPDATE t SET a = (SELECT b FROM u WHERE c = 1)", true},
		{"UPDATE t SET a = 1 /*! WHERE b = 2 */", true},
		{"WITH x AS (SELECT 1 WHERE 1) DELETE FROM t", true},
		{"WITH x AS (SELECT 1) DELETE FROM t WHERE a = 1", false},
		{"INSERT INTO t SELECT * FROM u", false},
		{"SHOW COLUMNS FROM t", false},
		{"DROP TABLE t", false},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, err := tokenize(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			err = checkSQLRules(tt.sql, toks)
			if (err != nil) != tt.wantErr {
				t.Fatalf("checkSQLRules(%q) = %v, wantErr %v", tt.sql, err, tt.wantErr)
			}
			if err != nil && errCode(err) != 1105 && errCode(err) != 1064 {
				t.Errorf("checkSQLRules(%q) code = %d, want 1105 or 1064", tt.sql, errCode(err))
			}
		})
	}
}

// TestCheckRedisLimit 数量上限检查：假 redis 中 key big 的元素数为 5000，其余 key 为 5。上限设为 100。
func TestCheckRedisLimit(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE lr WITH (type='redis', host='127.0.0.1', port="+port+")"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE lr"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}
	if got := run(t, c, buf, "SET GLOBAL max_redis_count = 100"); got.kind != 0 {
		t.Fatalf("set limit: %+v", got)
	}
	keys := func(n int) string { return strings.Repeat(" k", n) }

	tests := []struct {
		name     string
		sql      string
		wantCode uint16
	}{
		{"mget at limit", "MGET" + keys(100), 0},
		{"mget over limit", "MGET" + keys(101), 1105},
		{"hmget at limit", "HMGET h" + keys(100), 0},
		{"hmget over limit", "HMGET h" + keys(101), 1105},
		{"hgetall small", "HGETALL h", 0},
		{"hgetall big", "HGETALL big", 1105},
		{"smembers small", "SMEMBERS s", 0},
		{"smembers big", "SMEMBERS big", 1105},

		{"lrange at limit", "LRANGE l 0 99", 0},
		{"lrange over limit", "LRANGE l 0 100", 1105},
		{"lrange offset", "LRANGE l 1000 1099", 0},
		{"lrange huge stop", "LRANGE l 0 9223372036854775807", 1105},
		{"lrange all small", "LRANGE l 0 -1", 0},
		{"lrange all big", "LRANGE big 0 -1", 1105},
		{"lrange tail small", "LRANGE big -50 -1", 0},
		{"lrange tail big", "LRANGE big -101 -1", 1105},
		{"lrange empty", "LRANGE l 5 1", 0},
		{"lrange not integer", "LRANGE l a b", 0},
		{"zrange at limit", "ZRANGE z 0 99", 0},
		{"zrange over limit", "ZRANGE z 0 100 WITHSCORES", 1105},
		{"zrange all big", "ZRANGE big 0 -1", 1105},
		{"zrange rev all big", "ZRANGE big 0 -1 REV", 1105},
		{"zrevrange over limit", "ZREVRANGE z 0 100", 1105},
		{"zrevrange all small", "ZREVRANGE z 0 -1", 0},
		{"zrevrange all big", "ZREVRANGE big 0 -1", 1105},

		{"zrangebyscore small", "ZRANGEBYSCORE z -inf +inf", 0},
		{"zrangebyscore big", "ZRANGEBYSCORE big -inf +inf", 1105},
		{"zrangebyscore limit ok", "ZRANGEBYSCORE big -inf +inf LIMIT 0 100", 0},
		{"zrangebyscore limit over", "ZRANGEBYSCORE big -inf +inf LIMIT 0 101", 1105},
		{"zrangebyscore limit all", "ZRANGEBYSCORE big -inf +inf WITHSCORES LIMIT 0 -1", 1105},
		{"zrevrangebyscore big", "ZREVRANGEBYSCORE big +inf -inf", 1105},
		{"zrevrangebyscore limit ok", "ZREVRANGEBYSCORE big +inf -inf LIMIT 0 10", 0},
		{"zrange byscore small", "ZRANGE z -inf +inf BYSCORE", 0},
		{"zrange byscore big", "ZRANGE big -inf +inf BYSCORE", 1105},
		{"zrange byscore rev big", "ZRANGE big +inf -inf BYSCORE REV", 1105},
		{"zrange byscore limit ok", "ZRANGE big -inf +inf BYSCORE LIMIT 0 100", 0},
		{"zrange bylex big", "ZRANGE big - + BYLEX", 1105},

		{"scan default", "SCAN 0", 0},
		{"scan count at limit", "SCAN 0 MATCH a* COUNT 100", 0},
		{"scan count over limit", "SCAN 0 MATCH a* COUNT 101", 1105},
		{"scan count lowercase", "scan 0 count 1000", 1105},
		{"scan count after type", "SCAN 0 TYPE string COUNT 101", 1105},
		{"scan match value is count", "SCAN 0 MATCH count", 0},
		{"scan match count value", "SCAN 0 MATCH count COUNT 10", 0},
		{"scan repeated count", "SCAN 0 COUNT 10 COUNT 1000", 1105},
		{"hscan count over limit", "HSCAN h 0 COUNT 101", 1105},
		{"hscan ok", "HSCAN h 0 MATCH f* COUNT 100", 0},
		{"sscan count over limit", "SSCAN s 0 COUNT 101", 1105},
		{"zscan count over limit", "ZSCAN z 0 COUNT 101", 1105},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.code != tt.wantCode {
				t.Fatalf("%q: code=%d, want %d", tt.sql, got.code, tt.wantCode)
			}
		})
	}

	// 上限修改后立即生效
	if got := run(t, c, buf, "SET GLOBAL max_redis_count = 6000"); got.kind != 0 {
		t.Fatalf("set limit: %+v", got)
	}
	if got := run(t, c, buf, "HGETALL big"); got.kind != 'r' {
		t.Errorf("after raising limit: %+v", got)
	}
	if got := run(t, c, buf, "SET GLOBAL max_redis_count = 0"); got.code != 1231 {
		t.Errorf("zero limit: code=%d, want 1231", got.code)
	}
}

// TestSQLLimitVars 修改变量后立即生效，并在重启（重新加载）后从 sqlite 恢复。
func TestSQLLimitVars(t *testing.T) {
	c, buf := newTestConn(t)
	if got, want := maxLimit.cur.Load(), int64(10000); got != want {
		t.Fatalf("default max_query_limit = %d, want %d", got, want)
	}
	if got, want := maxOffset.cur.Load(), int64(1000000); got != want {
		t.Fatalf("default max_query_offset = %d, want %d", got, want)
	}

	tests := []struct {
		name     string
		sql      string
		wantCode uint16
	}{
		{"session not allowed", "SET max_query_limit = 5", 1229},
		{"zero limit", "SET GLOBAL max_query_limit = 0", 1231},
		{"negative offset", "SET GLOBAL max_query_offset = -1", 1231},
		{"not a number", "SET GLOBAL max_query_limit = 'abc'", 1231},
		{"default not supported", "SET GLOBAL max_query_limit = DEFAULT", 1105},
		{"set limit", "SET GLOBAL max_query_limit = 5", 0},
		{"set offset", "SET GLOBAL max_query_offset = 0", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.code != tt.wantCode {
				t.Fatalf("%q: code=%d, want %d", tt.sql, got.code, tt.wantCode)
			}
		})
	}
	if got := maxLimit.cur.Load(); got != 5 {
		t.Errorf("max_query_limit = %d, want 5", got)
	}
	if got := maxOffset.cur.Load(); got != 0 {
		t.Errorf("max_query_offset = %d, want 0", got)
	}

	check := func(sql string, wantErr bool) {
		t.Helper()
		toks, err := tokenize(sql)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkSQLRules(sql, toks); (err != nil) != wantErr {
			t.Errorf("checkSQLRules(%q) = %v, wantErr %v", sql, err, wantErr)
		}
	}
	check("SELECT * FROM t LIMIT 5", false)
	check("SELECT * FROM t LIMIT 6", true)
	check("SELECT * FROM t LIMIT 5 OFFSET 0", false)
	check("SELECT * FROM t LIMIT 5 OFFSET 1", true)

	maxLimit.cur.Store(1)
	maxOffset.cur.Store(1)
	if err := loadSQLLimits(context.Background()); err != nil {
		t.Fatal(err)
	}
	if maxLimit.cur.Load() != 5 || maxOffset.cur.Load() != 0 {
		t.Errorf("after reload limit=%d offset=%d, want 5 and 0", maxLimit.cur.Load(), maxOffset.cur.Load())
	}

	// 变量缺失或无效时回到默认值，拦截不会失效
	if _, err := app.Meta.Exec(`DELETE FROM variables WHERE name = 'max_query_limit'`); err != nil {
		t.Fatal(err)
	}
	if _, err := app.Meta.Exec(`UPDATE variables SET value = 'bad' WHERE name = 'max_query_offset'`); err != nil {
		t.Fatal(err)
	}
	if err := loadSQLLimits(context.Background()); err != nil {
		t.Fatal(err)
	}
	if maxLimit.cur.Load() != 10000 || maxOffset.cur.Load() != 1000000 {
		t.Errorf("fallback limit=%d offset=%d, want defaults", maxLimit.cur.Load(), maxOffset.cur.Load())
	}
}

// TestDBQualifiers 只识别表名位置上的库名限定，列引用与字符串中的点号不算。
func TestDBQualifiers(t *testing.T) {
	tests := []struct {
		sql  string
		want []string
	}{
		{"SELECT * FROM `db`.`t` LIMIT 10", []string{"db"}},
		{"select * from db.t limit 10", []string{"db"}},
		{"SELECT * FROM t LIMIT 10", nil},
		{"SELECT u.id FROM users u LIMIT 10", nil},
		{"SELECT a.id FROM db1.a JOIN db2.b ON a.id = b.id LIMIT 10", []string{"db1", "db2"}},
		{"SELECT * FROM DB.t, db.u LIMIT 10", []string{"DB", "db"}},
		{"SELECT * FROM a, db2.b LIMIT 10", []string{"db2"}},
		{"SELECT * FROM a AS x, db2.b LIMIT 10", []string{"db2"}},
		{"SELECT * FROM t WHERE id IN (SELECT id FROM db3.u LIMIT 1) LIMIT 10", []string{"db3"}},
		{"SELECT db.t.id FROM t LIMIT 10", nil},
		{"SELECT * FROM t WHERE a = 'db.x' LIMIT 10", nil},
		{"SELECT * FROM t ORDER BY a DESC, db4.b LIMIT 10", nil},
		{"UPDATE db5.t SET a = b.c WHERE id = 1", []string{"db5"}},
		{"DELETE FROM db6.t WHERE id = 1", []string{"db6"}},
		{"INSERT INTO db7.t SELECT * FROM db7.u LIMIT 1", []string{"db7", "db7"}},
		{"DESC db8.t", []string{"db8"}},
		{"SHOW COLUMNS FROM db9.t", []string{"db9"}},
		{"DROP TABLE IF EXISTS db10.t", []string{"db10"}},
		{"WITH x AS (SELECT 1 FROM db11.t LIMIT 1) SELECT * FROM x LIMIT 1", []string{"db11"}},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, err := tokenize(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, i := range dbQualifiers(toks) {
				got = append(got, toks[i].text)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("dbQualifiers(%q) = %v, want %v", tt.sql, got, tt.want)
			}
		})
	}
}

// TestRewriteDBQualifiers 库名限定替换为真实库名，其余文本（包括别名、列引用、字符串）不变。
func TestRewriteDBQualifiers(t *testing.T) {
	tests := []struct {
		sql, schema, want string
		pg                bool
	}{
		{
			"SELECT * FROM `Qm`.`users` a JOIN qm.x b ON a.id = b.id WHERE a.name = 'qm.y' LIMIT 1",
			"shop",
			"SELECT * FROM `shop`.`users` a JOIN `shop`.x b ON a.id = b.id WHERE a.name = 'qm.y' LIMIT 1",
			false,
		},
		{"SELECT * FROM qm.t LIMIT 1", "a`b", "SELECT * FROM `a``b`.t LIMIT 1", false},
		{"SELECT * FROM t LIMIT 1", "shop", "SELECT * FROM t LIMIT 1", false},
		{"SELECT * FROM qm.t LIMIT 1", `a"b`, `SELECT * FROM "a""b".t LIMIT 1`, true},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, spans, err := tokenizeSpans(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			got := rewriteDBQualifiers(tt.sql, spans, dbQualifiers(toks), tt.schema, tt.pg)
			if got != tt.want {
				t.Errorf("rewrite = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestForwardRewritesSchema 网关库名与外部库的真实库名不同时，转发给 MySQL 的语句使用真实库名。
// 假 MySQL 对 UPDATE 返回 1064，错误信息中带有收到的语句，据此检查改写结果。
func TestForwardRewritesSchema(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeMySQL(t))
	if got := run(t, c, buf, "CREATE DATABASE qs WITH (type='mysql', host='127.0.0.1', port="+port+", user='u', password='p', database='shop_real')"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE qs"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}
	err := c.query(context.Background(), "UPDATE `qs`.`users` SET name = 'x' WHERE id = 1")
	var me *mysqlError
	if !errors.As(err, &me) {
		t.Fatalf("err = %v, want mysql error", err)
	}
	if want := "UPDATE `shop_real`.`users` SET name = 'x' WHERE id = 1"; !strings.Contains(me.msg, want) {
		t.Errorf("forwarded %q, want it to contain %q", me.msg, want)
	}
}

// TestForwardQualifiedDB 没有 USE name 前缀的语句只转发给会话的当前库，表名中的库名限定不能选库，
// 只能是当前库本身（否则是跨库语句）。
func TestForwardQualifiedDB(t *testing.T) {
	c, buf := newTestConn(t)
	mysqlPort := itoa(startFakeMySQL(t))
	redisPort := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE qm WITH (type='mysql', host='127.0.0.1', port="+mysqlPort+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create mysql: %+v", got)
	}
	if got := run(t, c, buf, "CREATE DATABASE qr WITH (type='redis', host='127.0.0.1', port="+redisPort+")"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}

	tests := []struct {
		name     string
		use      string
		sql      string
		wantKind byte
		wantCode uint16
	}{
		// 库名限定是当前库本身：发给当前库
		{"mysql use, self qualified", "qm", "SELECT id, name FROM `QM`.`users` LIMIT 10", 'r', 0},
		// 库名限定不是当前库：不换目标，按跨库语句拒绝
		{"redis use, mysql qualified", "qr", "SELECT id, name FROM `qm`.`users` LIMIT 10", 0xff, 1105},
		{"mysql use, redis qualified", "qm", "SELECT id FROM qr.users LIMIT 10", 0xff, 1105},
		{"unknown qualified", "qm", "SELECT id FROM nope.users LIMIT 10", 0xff, 1105},
		{"cross database", "qm", "SELECT a.id FROM qm.users a JOIN qr.x b LIMIT 1", 0xff, 1105},
		// 没有库名限定的表仍由 USE 选中的库处理
		{"unqualified table", "qm", "SELECT u.id FROM users u LIMIT 10", 'r', 0},
		// 没有库名限定时，USE 选中 redis 库仍把 SQL 拒绝
		{"unqualified redis", "qr", "SELECT id FROM users LIMIT 10", 0xff, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(t, c, buf, "USE "+tt.use); got.kind != 0 {
				t.Fatalf("use: %+v", got)
			}
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
		})
	}
}

// TestStatementFlow 语句处理流程：USE name <语句> 一律转发给 name；没有前缀的语句先判断是否归网关，
// 不归网关的转发给会话的当前库，没有选库或库不存在时报错；库的 CREATE / DROP / SHOW CREATE 不能与 USE name 连用。
func TestStatementFlow(t *testing.T) {
	c, buf := newTestConn(t)
	mysqlPort := itoa(startFakeMySQL(t))
	redisPort := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE fm WITH (type='mysql', host='127.0.0.1', port="+mysqlPort+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create mysql: %+v", got)
	}
	if got := run(t, c, buf, "CREATE DATABASE fr WITH (type='redis', host='127.0.0.1', port="+redisPort+")"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
	}{
		// 没有会话库：网关语句照常处理，其它鉴权后 1105
		{"gateway without session", "SHOW DATABASES", 'r', 0},
		{"gateway select without session", "SELECT 1", 'r', 0},
		{"sql without session", "SELECT id FROM users LIMIT 1", 0xff, 1105},
		{"redis command without session", "GET k", 0xff, 1105},
		{"qualified sql without session", "SELECT id FROM fm.users LIMIT 1", 0xff, 1105},
		// USE name <语句>：优先于会话 USE，不需要会话库
		{"use mysql", "USE fm SELECT id, name FROM users LIMIT 10", 'r', 0},
		{"use redis", "USE fr GET k", 'r', 0},
		{"use unknown", "USE nope SELECT 1 FROM t LIMIT 1", 0xff, 1049},
		// 始终网关：CREATE/DROP DATABASE 忽略 name；SHOW 用 name 作目标库（仍网关执行）
		{"use create database", "USE fm CREATE DATABASE x WITH (type='mysql')", 0xff, 1105}, // 缺必填选项
		{"use show create database", "USE fm SHOW CREATE DATABASE fm", 'r', 0},
		{"use show tables", "USE fr SHOW TABLES", 'r', 0}, // 网关按 redis 类型返回空表列表
		{"use drop if exists missing", "USE fr DROP DATABASE IF EXISTS nope_ag", 0, 0},
		{"use database still there", "USE fm SELECT id, name FROM users LIMIT 10", 'r', 0},
		// 会话库不存在：设置时不校验，转发时报错
		{"session unknown", "USE nope", 0, 0},
		{"sql with unknown session", "SELECT id FROM users LIMIT 1", 0xff, 1049},
		// 有会话库：数据语句通通转发（含无 FROM 的 SELECT）；元数据与 SELECT DATABASE() 仍留网关
		{"session mysql", "USE fm", 0, 0},
		{"sql with session", "SELECT id, name FROM users LIMIT 10", 'r', 0},
		{"select expr with session", "SELECT 1", 'r', 0},
		{"select database with session", "SELECT DATABASE()", 'r', 0},
		{"gateway meta with session", "SHOW DATABASES", 'r', 0},
		{"session redis", "USE fr", 0, 0},
		{"redis with session", "GET k", 'r', 0},
		{"select database on redis session", "SELECT DATABASE()", 'r', 0},    // 逻辑名，不转发 redis
		{"sql to redis session", "SELECT id FROM users LIMIT 1", 0xff, 1064}, // arity
		{"redis select db", "SELECT 1", 'r', 0},
		{"set names still gateway", "SET NAMES utf8mb4", 0, 0},
		{"set var still gateway", "SET autocommit = 1", 0, 0},
		// USE name SET：一律转发 name（变量形态发 mysql 会预检失败；redis SET 成功）
		{"use once set names to mysql", "USE fm SET NAMES utf8mb4", 0xff, 1064},
		{"use once set redis", "USE fr SET k v", 'r', 0},
		{"session still redis after use once set", "GET k", 'r', 0},
		// USE name SELECT DATABASE()：忽略 name，仍返回会话逻辑库
		{"use once select database", "USE fm SELECT DATABASE()", 'r', 0},
		{"session still redis after select database", "GET k", 'r', 0},
		// USE name <语句> 不改变会话库，且优先于会话 USE
		{"use other once", "USE fm SELECT id, name FROM users LIMIT 10", 'r', 0},
		{"session unchanged", "GET k", 'r', 0},
		// UNUSE 只清会话库，不影响外部库与 USE name <语句>
		{"unuse", "UNUSE", 0, 0},
		{"after unuse no session", "GET k", 0xff, 1105},
		{"use once after unuse", "USE fr GET k", 'r', 0},
		{"still no session", "GET k", 0xff, 1105},
		{"gateway after unuse", "SHOW DATABASES", 'r', 0},
		{"select expr after unuse", "SELECT 1", 'r', 0},
		{"unuse again", "UNUSE", 0, 0},
		{"unuse with arg", "UNUSE fr", 0xff, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
		})
	}
}

// TestMySQLTransaction mysql / doris 显式事务：钉住后端连接，状态带 IN_TRANS；rw 仍拒绝事务语句。
func TestMySQLTransaction(t *testing.T) {
	c, buf := newTestConn(t)
	mysqlPort := itoa(startFakeMySQL(t))
	pgPort := itoa(startFakePostgres(t))
	if got := run(t, c, buf, "CREATE DATABASE txm WITH (type='mysql', host='127.0.0.1', port="+mysqlPort+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create mysql: %+v", got)
	}
	if got := run(t, c, buf, "CREATE DATABASE txdr WITH (type='doris', host='127.0.0.1', port="+mysqlPort+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create doris: %+v", got)
	}
	if db := app.GetDatabase("txdr"); db == nil || db.Type != "doris" || db.SQL == nil {
		t.Fatalf("doris db not registered: %+v", db)
	}
	if got := run(t, c, buf, "CREATE DATABASE txr WITH (type='risingwave', host='127.0.0.1', port="+pgPort+", user='u', password='p', database='dev')"); got.kind != 0 {
		t.Fatalf("create rw: %+v", got)
	}
	if got := run(t, c, buf, "USE txm"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	if got := run(t, c, buf, "BEGIN"); got.kind != 0 {
		t.Fatalf("begin: %+v", got)
	}
	if !c.inTrans || c.sqlConn == nil || c.sqlConnDB != "txm" {
		t.Fatalf("after begin: inTrans=%v conn=%v db=%q", c.inTrans, c.sqlConn != nil, c.sqlConnDB)
	}
	if got := run(t, c, buf, "INSERT INTO t VALUES (1)"); got.kind != 0 {
		t.Fatalf("insert in tx: %+v", got)
	}
	if !c.inTrans || c.sqlConn == nil {
		t.Fatal("pin lost after insert")
	}
	if got := run(t, c, buf, "USE txm"); got.kind != 0 {
		t.Fatalf("use same db in tx: %+v, want OK", got)
	}
	if got := run(t, c, buf, "USE `TXM`"); got.kind != 0 {
		t.Fatalf("use same db (quoted/case) in tx: %+v, want OK", got)
	}
	if !c.inTrans || c.sqlConn == nil || c.sqlConnDB != "txm" {
		t.Fatalf("pin lost after use same: inTrans=%v conn=%v db=%q", c.inTrans, c.sqlConn != nil, c.sqlConnDB)
	}
	if got := run(t, c, buf, "USE txr"); got.kind != 0xff || got.code != 1105 {
		t.Fatalf("use other db in tx: %+v, want 1105", got)
	}
	if got := run(t, c, buf, "UNUSE"); got.kind != 0xff || got.code != 1105 {
		t.Fatalf("unuse in tx: %+v, want 1105", got)
	}
	if got := run(t, c, buf, "USE txm SELECT id FROM t LIMIT 1"); got.kind != 'r' {
		t.Fatalf("forwardOnce same db in tx: %+v, want resultset", got)
	}
	if !c.inTrans || c.sqlConn == nil {
		t.Fatal("pin lost after forwardOnce same db")
	}
	if got := run(t, c, buf, "USE txr SELECT 1 LIMIT 1"); got.kind != 0xff || got.code != 1105 {
		t.Fatalf("forwardOnce other db in tx: %+v, want 1105", got)
	}
	if got := run(t, c, buf, "COMMIT"); got.kind != 0 {
		t.Fatalf("commit: %+v", got)
	}
	if c.inTrans || c.sqlConn != nil {
		t.Fatalf("after commit: inTrans=%v conn=%v", c.inTrans, c.sqlConn != nil)
	}

	if got := run(t, c, buf, "START TRANSACTION"); got.kind != 0 {
		t.Fatalf("start transaction: %+v", got)
	}
	if got := run(t, c, buf, "ROLLBACK"); got.kind != 0 {
		t.Fatalf("rollback: %+v", got)
	}
	if c.inTrans || c.sqlConn != nil {
		t.Fatalf("after rollback: inTrans=%v conn=%v", c.inTrans, c.sqlConn != nil)
	}

	if got := run(t, c, buf, "USE txdr"); got.kind != 0 {
		t.Fatalf("use doris: %+v", got)
	}
	if got := run(t, c, buf, "BEGIN"); got.kind != 0 {
		t.Fatalf("doris begin: %+v", got)
	}
	if !c.inTrans || c.sqlConn == nil || c.sqlConnDB != "txdr" {
		t.Fatalf("after doris begin: inTrans=%v conn=%v db=%q", c.inTrans, c.sqlConn != nil, c.sqlConnDB)
	}
	if got := run(t, c, buf, "COMMIT"); got.kind != 0 {
		t.Fatalf("doris commit: %+v", got)
	}

	if got := run(t, c, buf, "USE txr"); got.kind != 0 {
		t.Fatalf("use rw: %+v", got)
	}
	if got := run(t, c, buf, "BEGIN"); got.kind != 0xff || got.code != 1064 {
		t.Fatalf("rw begin: %+v, want 1064", got)
	}
}
