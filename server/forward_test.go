package server

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"

	"dataflow/app"

	"github.com/redis/go-redis/v9"
)

// fakeCommandReply 是 COMMAND 的应答，只包含测试用到的命令：get(2)、set(-3)、keys(2)、del(-2)、ping(-1)。
const fakeCommandReply = "*5\r\n" +
	"*6\r\n$3\r\nget\r\n:2\r\n*1\r\n$8\r\nreadonly\r\n:1\r\n:1\r\n:1\r\n" +
	"*6\r\n$3\r\nset\r\n:-3\r\n*1\r\n$5\r\nwrite\r\n:1\r\n:1\r\n:1\r\n" +
	"*6\r\n$4\r\nkeys\r\n:2\r\n*1\r\n$8\r\nreadonly\r\n:0\r\n:0\r\n:0\r\n" +
	"*6\r\n$3\r\ndel\r\n:-2\r\n*1\r\n$5\r\nwrite\r\n:1\r\n:-1\r\n:1\r\n" +
	"*6\r\n$4\r\nping\r\n:-1\r\n*1\r\n$4\r\nfast\r\n:0\r\n:0\r\n:0\r\n"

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
	switch u := strings.ToUpper(q); {
	case strings.HasPrefix(u, "SELECT"):
		return c.writeResultSet([]string{"id", "name"}, [][]sql.NullString{
			{{String: "1", Valid: true}, {String: "alice", Valid: true}},
			{{String: "2", Valid: true}, {}},
		})
	case strings.HasPrefix(u, "INSERT"):
		return c.writeOK(3)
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

func TestIsGatewayStmt(t *testing.T) {
	tests := []struct {
		sql  string
		want bool
	}{
		{"USE db", true},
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
		{"SHOW CREATE TABLE t", false},
		{"SHOW COLUMNS FROM t", false},
		{"SHOW FULL COLUMNS FROM t", false},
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
		{"CONFIG GET x", cmds, permAdmin, 0},
		{"NOPE k", cmds, perm{}, 1064},
		{"SELECT * FROM t", cmds, perm{}, 1064},
		{"INSERT INTO t VALUES (1)", cmds, perm{}, 1064},
		{"AUTH x", cmds, perm{}, 1105},
		{"1abc", cmds, perm{}, 1064},
		// 服务端不支持 COMMAND 时只检查名称格式，权限按管理员处理
		{"NOPE k", nil, permAdmin, 0},
		{"GET k", nil, permAdmin, 0},
		{"SELECT * FROM t", nil, perm{}, 1064},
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
	if got := run(t, c, buf, "CREATE DATABASE r WITH (type='sredis', host='127.0.0.1', port="+port+")"); got.kind != 0 {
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
		{"get nil", "GET k", 'r', 0, [][]string{{"NULL"}}},
		{"keys array", "KEYS *", 'r', 0, [][]string{{"a"}, {"b"}}},
		{"sql select", "SELECT * FROM t", 0xff, 1064, nil},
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

	// 未选库时不知道语句该由谁处理
	if got := run(t, c, buf, "SELECT id FROM users"); got.kind != 0xff || got.code != 1046 {
		t.Errorf("no database: kind=%v code=%d, want 1046", got.kind, got.code)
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
	}{
		{
			"SELECT * FROM `Qm`.`users` a JOIN qm.x b ON a.id = b.id WHERE a.name = 'qm.y' LIMIT 1",
			"shop",
			"SELECT * FROM `shop`.`users` a JOIN `shop`.x b ON a.id = b.id WHERE a.name = 'qm.y' LIMIT 1",
		},
		{"SELECT * FROM qm.t LIMIT 1", "a`b", "SELECT * FROM `a``b`.t LIMIT 1"},
		{"SELECT * FROM t LIMIT 1", "shop", "SELECT * FROM t LIMIT 1"},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			toks, spans, err := tokenizeSpans(tt.sql)
			if err != nil {
				t.Fatal(err)
			}
			got := rewriteDBQualifiers(tt.sql, spans, dbQualifiers(toks), tt.schema)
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
	// 没有 USE，语句中的库名决定目标
	err := c.query(context.Background(), "UPDATE `qs`.`users` SET name = 'x' WHERE id = 1")
	var me *mysqlError
	if !errors.As(err, &me) {
		t.Fatalf("err = %v, want mysql error", err)
	}
	if want := "UPDATE `shop_real`.`users` SET name = 'x' WHERE id = 1"; !strings.Contains(me.msg, want) {
		t.Errorf("forwarded %q, want it to contain %q", me.msg, want)
	}
}

// TestForwardQualifiedDB 语句中的 db.table 决定转发目标，忽略 USE 选中的库。
func TestForwardQualifiedDB(t *testing.T) {
	c, buf := newTestConn(t)
	mysqlPort := itoa(startFakeMySQL(t))
	redisPort := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE qm WITH (type='mysql', host='127.0.0.1', port="+mysqlPort+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create mysql: %+v", got)
	}
	if got := run(t, c, buf, "CREATE DATABASE qr WITH (type='sredis', host='127.0.0.1', port="+redisPort+")"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}

	tests := []struct {
		name     string
		use      string
		sql      string
		wantKind byte
		wantCode uint16
	}{
		// 当前库是 redis，语句指定了 mysql 库：发给 mysql
		{"redis use, mysql qualified", "qr", "SELECT id, name FROM `qm`.`users` LIMIT 10", 'r', 0},
		// 当前库是 mysql，语句指定了 redis 库：SQL 不能发给 redis
		{"mysql use, redis qualified", "qm", "SELECT id FROM qr.users LIMIT 10", 0xff, 1064},
		// 语句指定的库不存在：与 USE 不存在的库一样返回 1049
		{"unknown qualified", "qm", "SELECT id FROM nope.users LIMIT 10", 0xff, 1049},
		// 一条语句不能跨库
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
