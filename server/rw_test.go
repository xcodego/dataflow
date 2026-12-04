package server

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"

	"dataflow/app"
)

// startFakePostgres 启动最小的 PostgreSQL 协议服务（RisingWave 兼容），接受任意账号。
// SELECT / SHOW 类查询返回两行（第二行 name 为 NULL），INSERT 返回影响 3 行，
// information_schema.tables 查询返回一张表 walk，其它语句返回语法错误。
func startFakePostgres(t *testing.T) int {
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
			go serveFakePostgres(nc)
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func serveFakePostgres(nc net.Conn) {
	defer nc.Close()
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := nc.Read(tmp)
		if err != nil {
			return
		}
		buf = append(buf, tmp[:n]...)
		for {
			if len(buf) < 5 {
				break
			}
			// 启动阶段没有类型字节：SSLRequest / StartupMessage 以 4 字节长度开头
			if buf[0] == 0 {
				if len(buf) < 8 {
					break
				}
				n := int(binary.BigEndian.Uint32(buf[:4]))
				if n < 8 || len(buf) < n {
					break
				}
				code := binary.BigEndian.Uint32(buf[4:8])
				buf = buf[n:]
				if code == 80877103 { // SSLRequest
					if _, err := nc.Write([]byte{'N'}); err != nil {
						return
					}
					continue
				}
				// StartupMessage：AuthenticationOk + 必要的 ParameterStatus + ReadyForQuery
				if err := pgAuthOK(nc); err != nil {
					return
				}
				continue
			}
			typ := buf[0]
			n := int(binary.BigEndian.Uint32(buf[1:5]))
			if n < 4 || len(buf) < 1+n {
				break
			}
			payload := buf[5 : 1+n]
			buf = buf[1+n:]
			switch typ {
			case 'p': // PasswordMessage
				if err := pgAuthOK(nc); err != nil {
					return
				}
			case 'Q': // Simple Query
				q := string(payload)
				if i := strings.IndexByte(q, 0); i >= 0 {
					q = q[:i]
				}
				if err := fakePostgresReply(nc, q); err != nil {
					return
				}
			case 'X': // Terminate
				return
			default:
				if err := pgError(nc, "42601", "unsupported message"); err != nil {
					return
				}
				if err := pgWrite(nc, 'Z', []byte{'I'}); err != nil {
					return
				}
			}
		}
	}
}

func pgWrite(w io.Writer, typ byte, payload []byte) error {
	msg := make([]byte, 1+4+len(payload))
	msg[0] = typ
	binary.BigEndian.PutUint32(msg[1:5], uint32(4+len(payload)))
	copy(msg[5:], payload)
	_, err := w.Write(msg)
	return err
}

// pgAuthOK 发送 AuthenticationOk、pgx 简单协议所需的 ParameterStatus，以及 ReadyForQuery。
func pgAuthOK(w io.Writer) error {
	if err := pgWrite(w, 'R', binary.BigEndian.AppendUint32(nil, 0)); err != nil {
		return err
	}
	for _, kv := range [][2]string{
		{"server_version", "16.0"},
		{"client_encoding", "UTF8"},
		{"standard_conforming_strings", "on"},
	} {
		payload := append(append([]byte(kv[0]), 0), append([]byte(kv[1]), 0)...)
		if err := pgWrite(w, 'S', payload); err != nil {
			return err
		}
	}
	return pgWrite(w, 'Z', []byte{'I'})
}

func pgError(w io.Writer, code, msg string) error {
	var b []byte
	b = append(b, 'S')
	b = append(b, "ERROR"...)
	b = append(b, 0)
	b = append(b, 'C')
	b = append(b, code...)
	b = append(b, 0)
	b = append(b, 'M')
	b = append(b, msg...)
	b = append(b, 0, 0)
	return pgWrite(w, 'E', b)
}

func pgRowDesc(w io.Writer, cols []string) error {
	var b []byte
	b = binary.BigEndian.AppendUint16(b, uint16(len(cols)))
	for _, c := range cols {
		b = append(b, c...)
		b = append(b, 0)
		b = binary.BigEndian.AppendUint32(b, 0)  // table OID
		b = binary.BigEndian.AppendUint16(b, 0)  // column attr
		b = binary.BigEndian.AppendUint32(b, 25) // text OID
		b = binary.BigEndian.AppendUint16(b, 0xffff)
		b = binary.BigEndian.AppendUint32(b, 0xffffffff)
		b = binary.BigEndian.AppendUint16(b, 0) // text format
	}
	return pgWrite(w, 'T', b)
}

func pgDataRow(w io.Writer, vals []*string) error {
	var b []byte
	b = binary.BigEndian.AppendUint16(b, uint16(len(vals)))
	for _, v := range vals {
		if v == nil {
			b = binary.BigEndian.AppendUint32(b, 0xffffffff)
			continue
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(*v)))
		b = append(b, *v...)
	}
	return pgWrite(w, 'D', b)
}

func fakePostgresReply(nc net.Conn, q string) error {
	trim := strings.TrimSpace(q)
	// pgx Ping 发送 "-- ping"；纯注释 / 空查询用 EmptyQueryResponse
	if trim == "" || strings.HasPrefix(trim, "--") {
		if err := pgWrite(nc, 'I', nil); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'I'})
	}
	upper := strings.ToUpper(trim)
	switch {
	case strings.Contains(upper, "INFORMATION_SCHEMA.TABLES"):
		if err := pgRowDesc(nc, []string{"table_name", "case"}); err != nil {
			return err
		}
		a, b := "walk", "BASE TABLE"
		if err := pgDataRow(nc, []*string{&a, &b}); err != nil {
			return err
		}
		if err := pgWrite(nc, 'C', append([]byte("SELECT 1"), 0)); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'I'})
	case strings.HasPrefix(upper, "SELECT"), strings.HasPrefix(upper, "SHOW"),
		strings.HasPrefix(upper, "WITH"), strings.HasPrefix(upper, "EXPLAIN"),
		strings.HasPrefix(upper, "DESC"), strings.HasPrefix(upper, "DESCRIBE"):
		if err := pgRowDesc(nc, []string{"id", "name"}); err != nil {
			return err
		}
		one, alice, two := "1", "alice", "2"
		if err := pgDataRow(nc, []*string{&one, &alice}); err != nil {
			return err
		}
		if err := pgDataRow(nc, []*string{&two, nil}); err != nil {
			return err
		}
		if err := pgWrite(nc, 'C', append([]byte("SELECT 2"), 0)); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'I'})
	case strings.HasPrefix(upper, "BEGIN"), strings.HasPrefix(upper, "START TRANSACTION"):
		if err := pgWrite(nc, 'C', append([]byte("BEGIN"), 0)); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'T'})
	case strings.HasPrefix(upper, "COMMIT"):
		if err := pgWrite(nc, 'C', append([]byte("COMMIT"), 0)); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'I'})
	case strings.HasPrefix(upper, "ROLLBACK"):
		if err := pgWrite(nc, 'C', append([]byte("ROLLBACK"), 0)); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'I'})
	case strings.HasPrefix(upper, "INSERT"):
		if err := pgWrite(nc, 'C', append([]byte("INSERT 0 3"), 0)); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'I'})
	case strings.HasPrefix(upper, "UPDATE"), strings.HasPrefix(upper, "DELETE"):
		if err := pgWrite(nc, 'C', append([]byte("UPDATE 1"), 0)); err != nil {
			return err
		}
		return pgWrite(nc, 'Z', []byte{'I'})
	}
	if err := pgError(nc, "42601", "fake syntax error near '"+trim+"'"); err != nil {
		return err
	}
	return pgWrite(nc, 'Z', []byte{'I'})
}

func TestCreateRWDatabase(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakePostgres(t))
	sql := "CREATE DATABASE rw WITH (type='risingwave', host='127.0.0.1', port=" + port + ", user='root', password='p', database='dev')"
	if got := run(t, c, buf, sql); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	db := app.GetDatabase("rw")
	if db == nil || db.Type != "risingwave" || db.SQL == nil || db.Redis != nil || db.Schema != "dev" {
		t.Fatalf("after create: %+v", db)
	}
	if err := db.SQL.Ping(); err != nil {
		t.Fatalf("ping: %v", err)
	}
	var createSQL string
	if err := app.Meta.QueryRow(`SELECT create_sql FROM databases WHERE name = 'rw'`).Scan(&createSQL); err != nil {
		t.Fatal(err)
	}
	wantSQL := "CREATE DATABASE `rw` WITH (type = 'risingwave', host = '127.0.0.1', port = " + port + ", user = 'root', password = '', database = 'dev')"
	if createSQL != wantSQL {
		t.Fatalf("create_sql = %q, want %q", createSQL, wantSQL)
	}
	if got := run(t, c, buf, "SHOW CREATE DATABASE rw"); got.kind != 'r' || len(got.rows) != 1 || got.rows[0][1] != wantSQL {
		t.Fatalf("show create: %+v", got)
	}
	if got := run(t, c, buf, "DROP DATABASE rw"); got.kind != 0 {
		t.Fatalf("drop: %+v", got)
	}
	if app.GetDatabase("rw") != nil {
		t.Fatal("database still present after drop")
	}
}

func TestCreateRWDatabaseValidation(t *testing.T) {
	c, buf := newTestConn(t)
	tests := []struct {
		name string
		sql  string
		code uint16
	}{
		{"missing user", "CREATE DATABASE x WITH (type='risingwave', host='h', database='d')", 1105},
		{"missing database", "CREATE DATABASE x WITH (type='risingwave', host='h', user='u')", 1105},
		{"bad port", "CREATE DATABASE x WITH (type='risingwave', host='h', port=0, user='u', database='d')", 1105},
		{"unreachable", "CREATE DATABASE x WITH (type='risingwave', host='127.0.0.1', port=1, user='u', database='d')", 1105},
		{"default port missing host connect", "CREATE DATABASE x WITH (type='risingwave', host='127.0.0.1', user='u', database='d')", 1105},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
				t.Fatalf("%q: kind=%v code=%d, want 1105", tt.sql, got.kind, got.code)
			}
			if app.GetDatabase("x") != nil {
				t.Fatal("failed create left connection behind")
			}
		})
	}
}

// TestForwardRW 通过网关转发到 RisingWave：结果集、影响行数、权限与安全规则与 mysql 一致，SQL 原样转发。
func TestForwardRW(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakePostgres(t))
	if got := run(t, c, buf, "CREATE DATABASE rw WITH (type='risingwave', host='127.0.0.1', port="+port+", user='root', password='', database='dev')"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE rw"); got.kind != 0 {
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
		{"select", "SELECT id, name FROM walk LIMIT 10", 'r', 0, []string{"id", "name"}, [][]string{{"1", "alice"}, {"2", "NULL"}}},
		{"insert", "INSERT INTO walk VALUES (1, 2)", 0, 0, nil, nil},
		{"pg create mv", "CREATE MATERIALIZED VIEW v AS SELECT 1", 0xff, 1105, nil, nil}, // fake 返回语法错
		{"select without limit", "SELECT id FROM walk", 0xff, 1105, nil, nil},
		{"delete without where", "DELETE FROM walk", 0xff, 1105, nil, nil},
		{"redis command", "GET k", 0xff, 1064, nil, nil},
		{"use once", "USE rw SELECT id, name FROM walk LIMIT 1", 'r', 0, []string{"id", "name"}, [][]string{{"1", "alice"}, {"2", "NULL"}}},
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
	if got := run(t, c, buf, "SELECT id FROM walk LIMIT 1"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: kind=%v code=%d, want 1227", got.kind, got.code)
	}
	c.user = "root"

	// SHOW TABLES 走 information_schema
	if got := run(t, c, buf, "SHOW TABLES FROM rw"); got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"Tables_in_rw"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"walk"}}) {
		t.Fatalf("show tables: %+v", got)
	}
	if got := run(t, c, buf, "SHOW FULL TABLES FROM rw LIKE 'w%'"); got.kind != 'r' ||
		!reflect.DeepEqual(got.cols, []string{"Tables_in_rw (w%)", "Table_type"}) ||
		!reflect.DeepEqual(got.rows, [][]string{{"walk", "BASE TABLE"}}) {
		t.Fatalf("show full tables like: %+v", got)
	}
}

// TestForwardRWRewritesSchema 网关库名与 RisingWave 真实库名不同时，库名限定改写为双引号形式。
func TestForwardRWRewritesSchema(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakePostgres(t))
	if got := run(t, c, buf, "CREATE DATABASE rws WITH (type='risingwave', host='127.0.0.1', port="+port+", user='root', database='dev')"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE rws"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}
	err := c.query(context.Background(), "CREATE TABLE rws.t (a INT)")
	var me *mysqlError
	if !errors.As(err, &me) {
		t.Fatalf("err = %v, want mysql error", err)
	}
	if want := `CREATE TABLE "dev".t (a INT)`; !strings.Contains(me.msg, want) {
		t.Errorf("forwarded %q, want it to contain %q", me.msg, want)
	}
}
