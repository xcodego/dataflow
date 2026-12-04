package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"dataflow/app"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestRedactSQL(t *testing.T) {
	tests := []struct {
		name       string
		in         string
		want       string
		wantSecret bool
	}{
		{"plain", "SELECT @@version", "SELECT @@version", false},
		{"literal untouched", "SHOW VARIABLES LIKE 'auto%'", "SHOW VARIABLES LIKE 'auto%'", false},
		{"create user", "CREATE USER 'bob'@'%' IDENTIFIED BY 's3cret'", "CREATE USER 'bob'@'%' IDENTIFIED BY ''", true},
		{"alter user with plugin", "alter user bob identified with caching_sha2_password by \"p'w\"", "alter user bob identified with caching_sha2_password by ''", true},
		{"set password", "SET PASSWORD FOR 'bob'@'%' = 'x\\'y'", "SET PASSWORD FOR ''@'' = ''", true},
		{"escaped quote", "CREATE USER u IDENTIFIED BY 'a''b'", "CREATE USER u IDENTIFIED BY ''", true},
		{"unterminated", "CREATE USER u IDENTIFIED BY 'abc", "CREATE USER u IDENTIFIED BY ''", true},
		{"create database password only", "CREATE DATABASE c WITH (type='mysql', password='p', user='u')", "CREATE DATABASE c WITH (type='mysql', password='', user='')", true},
		{"create database keeps host_from/host_to",
			"CREATE DATABASE redis WITH (type = 'redis_cluster', host = '203.0.113.10', port = 7001, password = 'your-redis-password', host_from = '172.16.0.10', host_to = '203.0.113.10')",
			"CREATE DATABASE redis WITH (type = 'redis_cluster', host = '203.0.113.10', port = 7001, password = '', host_from = '172.16.0.10', host_to = '203.0.113.10')", true},
		{"host_from before password untouched", "CREATE DATABASE c WITH (host_from='a', password='p')", "CREATE DATABASE c WITH (host_from='a', password='')", true},
		{"truncate", "SELECT '" + strings.Repeat("a", maxAuditSQL) + "'", "SELECT '" + strings.Repeat("a", maxAuditSQL-8) + "...(truncated)", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, secret := redactSQL(tt.in)
			if got != tt.want || secret != tt.wantSecret {
				t.Errorf("redactSQL(%q) = (%q, %v), want (%q, %v)", tt.in, got, secret, tt.want, tt.wantSecret)
			}
		})
	}
}

func TestAudit(t *testing.T) {
	c, _ := newTestConn(t)
	core, logs := observer.New(zapcore.InfoLevel)
	app.Logger = zap.New(core)
	c.id = 7
	c.db = "d"

	c.audit("SELECT 1", time.Now(), nil)
	c.audit("SELECT a FROM b", time.Now(), syntaxErr("b"))
	c.audit("CREATE USER u IDENTIFIED BY 'secret' x", time.Now(), syntaxErr("secret"))

	entries := logs.All()
	if len(entries) != 3 {
		t.Fatalf("got %d log entries, want 3", len(entries))
	}
	for _, e := range entries {
		if e.Message != "sql audit" {
			t.Errorf("message = %q", e.Message)
		}
		if strings.Contains(fmt.Sprint(e.ContextMap()), "secret") {
			t.Errorf("audit log leaks password: %v", e.ContextMap())
		}
	}
	m := entries[0].ContextMap()
	if m["conn_id"] != uint32(7) || m["user"] != "root" || m["host"] != "127.0.0.1" || m["db"] != "d" ||
		m["sql"] != "SELECT 1" || m["status"] != "ok" {
		t.Errorf("ok entry = %v", m)
	}
	m = entries[1].ContextMap()
	if m["status"] != "error" || m["error_code"] != uint16(1064) || m["error"] == "" {
		t.Errorf("error entry = %v", m)
	}
	m = entries[2].ContextMap()
	if m["sql"] != "CREATE USER u IDENTIFIED BY '' x" || m["error"] != "You have an error in your SQL syntax near '***'" {
		t.Errorf("credential entry = %v", m)
	}
}

func TestSecretValues(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{"no keyword", "SELECT 'a'", nil},
		{"empty password", "CREATE DATABASE c WITH (type = 'redis', password = '')", nil},
		{"password", "CREATE DATABASE c WITH (password = 'p')", []string{"p", "p"}},
		{"escaped", "CREATE USER u IDENTIFIED BY 'a''b'", []string{"a''b", "a'b"}},
		{"host_from kept", "CREATE DATABASE c WITH (password = 'p', host_from = '10.0.0.1')", []string{"p", "p"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := secretValues(tt.in)
			if fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Errorf("secretValues(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestAuditSwitch(t *testing.T) {
	c, buf := newTestConn(t)
	if auditOff.Load() {
		t.Fatal("audit should be enabled by default")
	}

	tests := []struct {
		name        string
		sql         string
		wantKind    byte
		wantCode    uint16
		wantEnabled bool
	}{
		{"session not allowed", "SET audit_log = 0", 0xff, 1229, true},
		{"session at sign not allowed", "SET @@session.audit_log = 0", 0xff, 1229, true},
		{"invalid value", "SET GLOBAL audit_log = 'maybe'", 0xff, 1231, true},
		{"number out of range", "SET GLOBAL audit_log = 2", 0xff, 1231, true},
		{"default not supported", "SET GLOBAL audit_log = DEFAULT", 0xff, 1105, true},
		{"turn off", "SET GLOBAL audit_log = OFF", 0, 0, false},
		{"turn on", "SET GLOBAL audit_log = 1", 0, 0, true},
		{"turn off by number", "SET @@global.audit_log = 0", 0, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if enabled := !auditOff.Load(); enabled != tt.wantEnabled {
				t.Errorf("after %q: enabled=%v, want %v", tt.sql, enabled, tt.wantEnabled)
			}
		})
	}

	// 内存值与 sqlite 一致，且重启时能从 sqlite 恢复
	var stored string
	if err := app.Meta.QueryRow(`SELECT value FROM variables WHERE name = 'audit_log'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != "0" {
		t.Errorf("stored audit_log = %q, want 0", stored)
	}
	auditOff.Store(false)
	if err := loadAuditSwitch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !auditOff.Load() {
		t.Error("loadAuditSwitch should restore the disabled state from sqlite")
	}
	if _, err := app.Meta.Exec(`DELETE FROM variables WHERE name = 'audit_log'`); err != nil {
		t.Fatal(err)
	}
	if err := loadAuditSwitch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if auditOff.Load() {
		t.Error("missing audit_log variable should default to enabled")
	}
}

func TestAuditSwitchConcurrent(t *testing.T) {
	newTestConn(t)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cc := &conn{w: bufio.NewWriter(&bytes.Buffer{}), user: "root", userHost: "localhost", host: "127.0.0.1", vars: map[string]string{}}
			if err := cc.query(context.Background(), fmt.Sprintf("SET GLOBAL audit_log = %d", i%2)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()

	var stored string
	if err := app.Meta.QueryRow(`SELECT value FROM variables WHERE name = 'audit_log'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if (stored == "0") != auditOff.Load() {
		t.Errorf("memory off=%v diverges from sqlite value %q", auditOff.Load(), stored)
	}
}
