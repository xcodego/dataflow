package server

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"testing"

	"dataflow/app"

	"golang.org/x/crypto/bcrypt"
)

func TestTokenize(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    []token
		wantErr bool
	}{
		{"var and string", "SET @@global.x = 'a''b\\n'", []token{{'w', "SET"}, {'v', "@@global.x"}, {'y', "="}, {'s', "a'b\n"}}, false},
		{"comments", "/* hi */ SELECT 1 -- tail", []token{{'w', "SELECT"}, {'n', "1"}}, false},
		{"dash comment crlf", "SELECT 1 --\r\n# x\r\n", []token{{'w', "SELECT"}, {'n', "1"}}, false},
		{"slash comment", "SELECT 1 // x\n/ 2", []token{{'w', "SELECT"}, {'n', "1"}, {'y', "/"}, {'n', "2"}}, false},
		{"slash in string", "SELECT '//x'", []token{{'w', "SELECT"}, {'s', "//x"}}, false},
		{"dash without space is not comment", "SELECT 1 --1", []token{{'w', "SELECT"}, {'n', "1"}, {'y', "-"}, {'y', "-"}, {'n', "1"}}, false},
		{"quoted ident", "USE `a``b`", []token{{'w', "USE"}, {'i', "a`b"}}, false},
		{"account", "'root'@'%'", []token{{'s', "root"}, {'v', "@"}, {'s', "%"}}, false},
		{"assign op", "a:=1", []token{{'w', "a"}, {'y', ":="}, {'n', "1"}}, false},
		{"unterminated string", "SELECT 'abc", nil, true},
		{"unterminated comment", "SELECT /* abc", nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tokenize(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("tokenize(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("tokenize(%q) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestLenenc(t *testing.T) {
	for _, n := range []uint64{0, 250, 251, 65535, 65536} {
		enc := append(appendLenenc(nil, n), bytes.Repeat([]byte("x"), int(n))...)
		data, rest, ok := readLenenc(enc)
		if !ok || uint64(len(data)) != n || len(rest) != 0 {
			t.Errorf("readLenenc(n=%d) ok=%v len=%d rest=%d", n, ok, len(data), len(rest))
		}
	}
	if _, _, ok := readLenenc([]byte{0xfc, 1}); ok {
		t.Error("readLenenc should fail on truncated input")
	}
	if _, _, ok := readLenenc([]byte{5, 'a'}); ok {
		t.Error("readLenenc should fail when data is shorter than length")
	}
}

// reply 是对服务端响应包的简单解码结果。
type reply struct {
	kind     byte // 0 OK, 0xff ERR, 'r' 结果集
	code     uint16
	affected uint64 // OK 包的影响行数
	cols     []string
	rows     [][]string
}

func newTestConn(t testing.TB) (*conn, *bytes.Buffer) {
	t.Helper()
	dir := t.TempDir()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("config.yaml", []byte("port: 3206\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := app.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := loadAuditSwitch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := loadSQLLimits(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		app.Stop()
		if err := os.Chdir(wd); err != nil {
			t.Error(err)
		}
	})
	buf := &bytes.Buffer{}
	return &conn{w: bufio.NewWriter(buf), user: "root", userHost: "localhost", host: "127.0.0.1", vars: map[string]string{}}, buf
}

func run(t *testing.T, c *conn, buf *bytes.Buffer, sql string) reply {
	t.Helper()
	buf.Reset()
	c.seq = 1
	if err := c.query(context.Background(), sql); err != nil {
		var me *mysqlError
		if !errors.As(err, &me) {
			t.Fatalf("query %q internal error: %v", sql, err)
		}
		c.writeErr(me)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	var pkts [][]byte
	b := buf.Bytes()
	for len(b) > 0 {
		n := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
		pkts = append(pkts, b[4:4+n])
		b = b[4+n:]
	}
	switch pkts[0][0] {
	case 0x00:
		// 影响行数是 lenenc 整数，测试中的行数都小于 251，只取第一个字节
		return reply{kind: 0, affected: uint64(pkts[0][1])}
	case 0xff:
		return reply{kind: 0xff, code: uint16(pkts[0][1]) | uint16(pkts[0][2])<<8}
	}
	// 列数是 lenenc：零列结果集用 0xfc 0x00 0x00，避免与 OK 包的 0x00 冲突
	ncols, _, ok := readLenencInt(pkts[0])
	if !ok {
		t.Fatalf("query %q: bad column count packet %v", sql, pkts[0])
	}
	r := reply{kind: 'r'}
	for _, p := range pkts[1 : 1+int(ncols)] {
		var name []byte
		for i := 0; i < 5; i++ {
			name, p, _ = readLenenc(p)
		}
		r.cols = append(r.cols, string(name))
	}
	for _, p := range pkts[2+int(ncols) : len(pkts)-1] {
		var row []string
		for len(p) > 0 {
			if p[0] == 0xfb {
				row = append(row, "NULL")
				p = p[1:]
				continue
			}
			var v []byte
			v, p, _ = readLenenc(p)
			row = append(row, string(v))
		}
		r.rows = append(r.rows, row)
	}
	return r
}

func TestVariables(t *testing.T) {
	c, buf := newTestConn(t)

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
		wantCols []string
		wantRows [][]string
	}{
		{"select global", "SELECT @@version_comment LIMIT 1", 'r', 0, []string{"@@version_comment"}, [][]string{{"SharkFlow Data Gateway"}}},
		{"select multi alias", "select @@global.autocommit as ac, @@session.sql_mode, 1, 'x' y;", 'r', 0,
			[]string{"ac", "@@session.sql_mode", "1", "y"}, [][]string{{"1", "STRICT_TRANS_TABLES", "1", "x"}}},
		{"select unknown", "SELECT @@nope", 0xff, 1193, nil, nil},
		{"select user", "SELECT USER(), DATABASE()", 'r', 0, []string{"USER()", "DATABASE()"}, [][]string{{"root@127.0.0.1", "NULL"}}},
		{"use session", "USE demo", 0, 0, nil, nil},
		// SELECT DATABASE() 一律网关：返回会话逻辑库名，不因库不存在而 1049
		{"select after use missing db", "SELECT DATABASE()", 'r', 0, []string{"DATABASE()"}, [][]string{{"demo"}}},
		{"unuse session", "UNUSE", 0, 0, nil, nil},
		{"database after unuse", "SELECT DATABASE()", 'r', 0, []string{"DATABASE()"}, [][]string{{"NULL"}}},
		{"set session", "SET autocommit = OFF, @@sql_mode = 'ANSI'", 0, 0, nil, nil},
		{"read session", "SELECT @@autocommit, @@global.autocommit, @@sql_mode", 'r', 0, nil, [][]string{{"0", "1", "ANSI"}}},
		{"set names", "SET NAMES latin1 COLLATE latin1_bin", 0, 0, nil, nil},
		{"read names", "SELECT @@character_set_results, @@collation_connection", 'r', 0, nil, [][]string{{"latin1", "latin1_bin"}}},
		{"set global", "SET GLOBAL max_allowed_packet = 1024", 0, 0, nil, nil},
		{"read global", "SELECT @@global.max_allowed_packet, @@max_allowed_packet", 'r', 0, nil, [][]string{{"1024", "1024"}}},
		{"set default", "SET sql_mode = DEFAULT", 0, 0, nil, nil},
		{"show like", "SHOW VARIABLES LIKE 'auto%'", 'r', 0, []string{"Variable_name", "Value"}, [][]string{{"autocommit", "0"}}},
		{"show global like", "SHOW GLOBAL VARIABLES LIKE 'autocommit'", 'r', 0, nil, [][]string{{"autocommit", "1"}}},
		{"set read only", "SET GLOBAL version = '2'", 0xff, 1238, nil, nil},
		{"set unknown", "SET nope = 1", 0xff, 1193, nil, nil},
		{"set atomic", "SET GLOBAL max_allowed_packet = 1, nope = 2", 0xff, 1193, nil, nil},
		{"after failed set", "SELECT @@global.max_allowed_packet", 'r', 0, nil, [][]string{{"1024"}}},
		// 非网关语句、未选库：鉴权后返回 1105
		{"syntax", "SET autocommit", 0xff, 1105, nil, nil},
		{"from", "SELECT a FROM b", 0xff, 1105, nil, nil},
		{"empty", " ; ", 0xff, 1065, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantCols != nil && !reflect.DeepEqual(got.cols, tt.wantCols) {
				t.Errorf("%q: cols=%v, want %v", tt.sql, got.cols, tt.wantCols)
			}
			if tt.wantRows != nil && !reflect.DeepEqual(got.rows, tt.wantRows) {
				t.Errorf("%q: rows=%v, want %v", tt.sql, got.rows, tt.wantRows)
			}
		})
	}
}

func TestShowDatabases(t *testing.T) {
	c, buf := newTestConn(t)

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
	}{
		{"show database", "SHOW DATABASE", 'r', 0},
		{"show databases", "SHOW DATABASES;", 'r', 0},
		{"show schemas", "show schemas", 'r', 0},
		{"show databases like", "SHOW DATABASES LIKE 'x'", 'r', 0},
		{"show databases like not string", "SHOW DATABASES LIKE x", 0xff, 1064},
		{"show databases like missing", "SHOW DATABASES LIKE", 0xff, 1064},
		{"show databases like extra", "SHOW DATABASES LIKE 'x' junk", 0xff, 1064},
		{"show databases extra", "SHOW DATABASES junk", 0xff, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantKind == 'r' && (!reflect.DeepEqual(got.cols, []string{"Database"}) || len(got.rows) != 0) {
				t.Errorf("%q: cols=%v rows=%v, want [Database] and no rows", tt.sql, got.cols, got.rows)
			}
		})
	}
}

// SHOW DATABASES 列出 databases 表中的连接名称，按名称排序。
func TestShowDatabasesList(t *testing.T) {
	c, buf := newTestConn(t)
	if got := run(t, c, buf, "SHOW DATABASES"); got.kind != 'r' || len(got.rows) != 0 {
		t.Fatalf("empty meta: kind=%v rows=%v, want empty result set", got.kind, got.rows)
	}
	for _, name := range []string{"shop", "crm", "ana"} {
		if _, err := app.Meta.Exec(`INSERT INTO databases (name, type, host, port, account, password, db_name) VALUES (?, 'mysql', 'h', 3306, 'u', 'p', 'd')`, name); err != nil {
			t.Fatal(err)
		}
	}
	got := run(t, c, buf, "SHOW DATABASES")
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Database"}) {
		t.Fatalf("kind=%v cols=%v, want result set [Database]", got.kind, got.cols)
	}
	if want := [][]string{{"ana"}, {"crm"}, {"shop"}}; !reflect.DeepEqual(got.rows, want) {
		t.Fatalf("rows=%v, want %v", got.rows, want)
	}

	likes := []struct {
		sql  string
		want [][]string
	}{
		{"SHOW DATABASES LIKE '%'", [][]string{{"ana"}, {"crm"}, {"shop"}}},
		{"SHOW DATABASES LIKE 's%'", [][]string{{"shop"}}},
		{"SHOW SCHEMAS LIKE 'C_M'", [][]string{{"crm"}}},
		{"SHOW DATABASES LIKE 'cr'", nil},
		{"SHOW DATABASES LIKE '%o%'", [][]string{{"shop"}}},
		{"SHOW DATABASES LIKE 'nope'", nil},
	}
	for _, tt := range likes {
		got := run(t, c, buf, tt.sql)
		if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Database"}) || len(got.rows) != len(tt.want) ||
			len(tt.want) > 0 && !reflect.DeepEqual(got.rows, tt.want) {
			t.Errorf("%q: kind=%v cols=%v rows=%v, want %v", tt.sql, got.kind, got.cols, got.rows, tt.want)
		}
	}
}

func TestChangePassword(t *testing.T) {
	c, buf := newTestConn(t)
	if _, err := app.Meta.Exec(`INSERT INTO users (account, password) VALUES ('bob', 'x')`); err != nil {
		t.Fatal(err)
	}
	verify := func(user, pass string) bool {
		var hash string
		if err := app.Meta.QueryRow(`SELECT password FROM users WHERE account = ?`, user).Scan(&hash); err != nil {
			t.Fatal(err)
		}
		return bcrypt.CompareHashAndPassword([]byte(hash), []byte(pass)) == nil
	}

	tests := []struct {
		name     string
		user     string
		sql      string
		wantKind byte
		wantCode uint16
		account  string
		pass     string
	}{
		{"root alter self", "root", "ALTER USER 'root'@'localhost' IDENTIFIED BY 'r2'", 0, 0, "root", "r2"},
		{"root alter other", "root", "ALTER USER bob IDENTIFIED WITH caching_sha2_password BY 'b2'", 0, 0, "bob", "b2"},
		{"alter current_user", "bob", "ALTER USER CURRENT_USER() IDENTIFIED BY 'b3'", 0, 0, "bob", "b3"},
		{"alter user()", "bob", "ALTER USER USER() IDENTIFIED BY 'b4'", 0, 0, "bob", "b4"},
		{"set password", "bob", "SET PASSWORD = 'b5'", 0, 0, "bob", "b5"},
		{"set password for", "root", "SET PASSWORD FOR 'bob'@'localhost' = 'b6'", 0, 0, "bob", "b6"},
		{"non admin other", "bob", "ALTER USER root IDENTIFIED BY 'evil'", 0xff, 1227, "root", "r2"},
		{"missing user", "root", "ALTER USER ghost IDENTIFIED BY 'x'", 0xff, 1396, "root", "r2"},
		{"too long", "root", "ALTER USER root IDENTIFIED BY '" + string(bytes.Repeat([]byte("a"), 73)) + "'", 0xff, 1105, "root", "r2"},
		{"syntax", "root", "ALTER USER root IDENTIFIED 'x'", 0xff, 1064, "root", "r2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c.user = tt.user
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if !verify(tt.account, tt.pass) {
				t.Errorf("password of %s should be %q", tt.account, tt.pass)
			}
		})
	}
}

func TestMatchHost(t *testing.T) {
	tests := []struct {
		pattern, ip string
		want        bool
	}{
		{"localhost", "127.0.0.1", true},
		{"localhost", "::1", true},
		{"localhost", "10.0.0.1", false},
		{"127.0.0.1", "127.0.0.1", true},
		{"127.0.0.1", "127.0.0.2", false},
		{"%", "10.1.2.3", true},
		{"192.168.%", "192.168.1.5", true},
		{"192.168.%", "10.168.1.5", false},
		{"10.%.3", "10.1.2.3", true},
		{"10.%.3", "10.1.2.4", false},
		{"%.%.%", "1.2.3", true},
		{"a%a", "a", false},
	}
	for _, tt := range tests {
		if got := matchHost(tt.pattern, tt.ip); got != tt.want {
			t.Errorf("matchHost(%q, %q) = %v, want %v", tt.pattern, tt.ip, got, tt.want)
		}
	}
}

func TestCompareHostSpecificity(t *testing.T) {
	hosts := []string{"%", "192.%", "localhost", "192.168.%"}
	slices.SortFunc(hosts, compareHostSpecificity)
	want := []string{"localhost", "192.168.%", "192.%", "%"}
	if !reflect.DeepEqual(hosts, want) {
		t.Errorf("sorted hosts = %v, want %v", hosts, want)
	}
}

func TestCheckPassword(t *testing.T) {
	newTestConn(t)
	ctx := context.Background()
	hash := func(p string) string {
		h, err := bcrypt.GenerateFromPassword([]byte(p), bcrypt.MinCost)
		if err != nil {
			t.Fatal(err)
		}
		return string(h)
	}
	for _, r := range [][2]string{{"localhost", "local"}, {"%", "any"}, {"10.0.%", "net"}} {
		if _, err := app.Meta.Exec(`INSERT INTO users (account, host, password) VALUES ('u', ?, ?)`, r[0], hash(r[1])); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct {
		name, ip, pass string
		wantHost       string
		wantOK         bool
	}{
		{"loopback uses localhost row", "127.0.0.1", "local", "localhost", true},
		{"loopback does not fall through", "127.0.0.1", "any", "localhost", false},
		{"ipv6 loopback", "::1", "local", "localhost", true},
		{"wildcard net", "10.0.5.5", "net", "10.0.%", true},
		{"other ip", "8.8.8.8", "any", "%", true},
		{"wrong password", "8.8.8.8", "bad", "%", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			host, ok, err := checkPassword(ctx, "u", tt.ip, tt.pass)
			if err != nil {
				t.Fatal(err)
			}
			if host != tt.wantHost || ok != tt.wantOK {
				t.Errorf("checkPassword = (%q, %v), want (%q, %v)", host, ok, tt.wantHost, tt.wantOK)
			}
		})
	}
	// root 默认只允许本机
	if _, ok, err := checkPassword(ctx, "root", "10.0.0.1", "root"); err != nil || ok {
		t.Errorf("root from remote ip: ok=%v err=%v, want denied", ok, err)
	}
	if _, ok, err := checkPassword(ctx, "root", "127.0.0.1", "root"); err != nil || !ok {
		t.Errorf("root from loopback: ok=%v err=%v, want allowed", ok, err)
	}
}

func TestPrivileges(t *testing.T) {
	c, buf := newTestConn(t)
	as := func(user, host string) {
		c.user, c.userHost = user, host
	}
	steps := []struct {
		name     string
		user     string
		sql      string
		wantKind byte
		wantCode uint16
		wantRows [][]string
	}{
		{"create", "root", "CREATE USER 'ann'@'localhost' IDENTIFIED BY 'p'", 0, 0, nil},
		{"create dup", "root", "CREATE USER ann IDENTIFIED BY 'p'", 0xff, 1396, nil},
		{"create other host", "root", "CREATE USER ann@'10.%' IDENTIFIED BY 'p'", 0, 0, nil},
		{"no privilege read", "ann", "SELECT @@autocommit", 0xff, 1227, nil},
		{"no privilege show", "ann", "SHOW VARIABLES LIKE 'autocommit'", 0xff, 1227, nil},
		{"session set needs none", "ann", "SET autocommit = 0", 0, 0, nil},
		{"global set needs admin", "ann", "SET GLOBAL autocommit = 0", 0xff, 1227, nil},
		{"non admin cannot grant", "ann", "GRANT READ ON *.* TO ann", 0xff, 1227, nil},
		{"non admin cannot create", "ann", "CREATE USER x IDENTIFIED BY 'p'", 0xff, 1227, nil},
		{"grant read", "root", "GRANT SELECT ON *.* TO ann@localhost", 0, 0, nil},
		{"read ok", "ann", "SELECT @@global.autocommit", 'r', 0, nil},
		{"read still no admin", "ann", "SET GLOBAL autocommit = 0", 0xff, 1227, nil},
		{"show own grants", "ann", "SHOW GRANTS", 'r', 0, [][]string{{"GRANT READ ON *.* TO 'ann'@'localhost'"}}},
		{"show other grants denied", "ann", "SHOW GRANTS FOR root@localhost", 0xff, 1227, nil},
		{"grant all", "root", "GRANT ALL PRIVILEGES ON *.* TO ann", 0, 0, nil},
		{"admin set global", "ann", "SET GLOBAL autocommit = 0", 0, 0, nil},
		{"show all grants", "root", "SHOW GRANTS FOR ann", 'r', 0, [][]string{{"GRANT ADMIN, READ, WRITE ON *.* TO 'ann'@'localhost'"}}},
		{"revoke", "root", "REVOKE ADMIN, READ, WRITE ON *.* FROM ann", 0, 0, nil},
		{"revoked at once", "ann", "SELECT 1", 0xff, 1227, nil},
		{"show usage", "root", "SHOW GRANTS FOR ann", 'r', 0, [][]string{{"GRANT USAGE ON *.* TO 'ann'@'localhost'"}}},
		{"grant unknown user", "root", "GRANT READ ON *.* TO ghost", 0xff, 1133, nil},
		{"grant bad priv", "root", "GRANT FLY ON *.* TO ann", 0xff, 1064, nil},
		{"drop", "root", "DROP USER ann@'10.%'", 0, 0, nil},
		{"drop missing", "root", "DROP USER ann@'10.%'", 0xff, 1396, nil},
		{"dropped user denied", "root", "SHOW GRANTS FOR ann@'10.%'", 0xff, 1141, nil},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			as(st.user, "localhost")
			got := run(t, c, buf, st.sql)
			if got.kind != st.wantKind || got.code != st.wantCode {
				t.Fatalf("%q as %s: kind=%v code=%d, want kind=%v code=%d", st.sql, st.user, got.kind, got.code, st.wantKind, st.wantCode)
			}
			if st.wantRows != nil && !reflect.DeepEqual(got.rows, st.wantRows) {
				t.Errorf("%q: rows=%v, want %v", st.sql, got.rows, st.wantRows)
			}
		})
	}
}
