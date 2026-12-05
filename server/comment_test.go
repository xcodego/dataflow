package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// wrapComments 把语句放在各种位置加上注释，每种写法都应与原语句的结果一致。
var wrapComments = []func(s string) string{
	func(s string) string { return "/* c */ " + s },
	func(s string) string { return s + " /* c */" },
	func(s string) string { return "-- c\n" + s },
	func(s string) string { return s + " -- c" },
	func(s string) string { return "# c\n" + s },
	func(s string) string { return s + " # c" },
	func(s string) string { return s + " ; -- c" },
	func(s string) string { return "/* a */ " + s + " /* b */" },
	func(s string) string { return "--\r\n" + s + "\r\n-- c" },
	func(s string) string { return "// c\n" + s },
	func(s string) string { return s + " // c" },
	func(s string) string { return "// a\n" + s + " ; // b" },
}

// TestStripComments 转发给 MySQL 前去掉注释：注释处替换为空格，字符串与反引号中的注释符号保持原样。
func TestStripComments(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"SELECT 1", "SELECT 1"},
		{"/* c */ SELECT 1 -- c", "SELECT 1"},
		{"SELECT a /* x */ FROM t // y\n", "SELECT a FROM t"},
		{"SELECT a\n  -- x\n  FROM t", "SELECT a FROM t"},
		{"SELECT a  ,  b # x\nFROM t", "SELECT a  ,  b FROM t"},
		{"SELECT '//x', \"-- y\", `/* z */` FROM t // c", "SELECT '//x', \"-- y\", `/* z */` FROM t"},
		{"SELECT 1 FROM t WHERE a = 'x' # c\n", "SELECT 1 FROM t WHERE a = 'x'"},
	}
	for _, tt := range tests {
		got, err := stripComments(tt.in)
		if err != nil {
			t.Fatalf("stripComments(%q): %v", tt.in, err)
		}
		if got != tt.want {
			t.Errorf("stripComments(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

// TestCommentsStrippedBeforeMySQL 转发给 MySQL 的语句已去掉注释（假 MySQL 在错误信息中回显收到的语句）。
func TestCommentsStrippedBeforeMySQL(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeMySQL(t))
	if got := run(t, c, buf, "CREATE DATABASE fm WITH (type='mysql', host='127.0.0.1', port="+port+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE fm"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}
	err := c.query(context.Background(), "DELETE FROM users // c\nWHERE id = 1 -- d")
	var me *mysqlError
	if !errors.As(err, &me) {
		t.Fatalf("err = %v, want mysql error", err)
	}
	if want := "fake syntax error near 'DELETE FROM users WHERE id = 1'"; me.msg != want {
		t.Errorf("forwarded msg = %q, want %q", me.msg, want)
	}
}

// TestStatementComments 所有语句都支持注释：加注释后结果与不加注释时相同。
func TestStatementComments(t *testing.T) {
	c, buf := newTestConn(t)
	mysqlPort := itoa(startFakeMySQL(t))
	redisPort := itoa(startFakeRedis(t, "", ""))
	if got := run(t, c, buf, "CREATE DATABASE fm WITH (type='mysql', host='127.0.0.1', port="+mysqlPort+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create mysql: %+v", got)
	}
	if got := run(t, c, buf, "CREATE DATABASE fr WITH (type='redis', host='127.0.0.1', port="+redisPort+")"); got.kind != 0 {
		t.Fatalf("create redis: %+v", got)
	}

	// 网关语句与转发给 mysql 的语句。Redis 命令没有注释语法（# 可能是 key 的一部分），不在此列。
	bases := []string{
		"SHOW DATABASES",
		"SHOW GLOBAL VARIABLES LIKE 'version'",
		"SELECT 1",
		"SELECT @@version",
		"SET NAMES utf8mb4",
		"SET autocommit = 1",
		"SHOW GRANTS",
		"USE fm",
		"USE fm SELECT id, name FROM users LIMIT 10",
		"USE fm INSERT INTO users VALUES (1)",
		"SELECT id, name FROM users LIMIT 10",
		"SELECT id FROM users LIMIT 10;",
		"INSERT INTO users VALUES (1)",
		"DELETE FROM users WHERE id = 1",
		"USE fm DELETE FROM users WHERE id = 1",
	}
	for _, b := range bases {
		run(t, c, buf, "USE fm")
		want := run(t, c, buf, b)
		for i, wrap := range wrapComments {
			sql := wrap(b)
			run(t, c, buf, "USE fm")
			got := run(t, c, buf, sql)
			if got.kind != want.kind || got.code != want.code || fmt.Sprint(got.cols) != fmt.Sprint(want.cols) || fmt.Sprint(got.rows) != fmt.Sprint(want.rows) {
				t.Errorf("wrap#%d %q: got kind=%v code=%d cols=%v rows=%v; want (as %q) kind=%v code=%d cols=%v rows=%v",
					i, sql, got.kind, got.code, got.cols, got.rows, b, want.kind, want.code, want.cols, want.rows)
			}
		}
	}

	// 库的创建与删除：每种写法都应成功，并真的生效
	create := "CREATE DATABASE fx WITH (type='mysql', host='127.0.0.1', port=" + mysqlPort + ", user='u', password='p', database='shop')"
	for i, wrap := range wrapComments {
		run(t, c, buf, "DROP DATABASE IF EXISTS fx")
		if got := run(t, c, buf, wrap(create)); got.kind != 0 {
			t.Errorf("create wrap#%d: %+v", i, got)
		}
		if got := run(t, c, buf, wrap("DROP DATABASE fx")); got.kind != 0 {
			t.Errorf("drop wrap#%d: %+v", i, got)
		}
	}
	// 账号的创建与删除
	for i, wrap := range wrapComments {
		if got := run(t, c, buf, wrap("CREATE USER zu IDENTIFIED BY 'x'")); got.kind != 0 {
			t.Errorf("create user wrap#%d: %+v", i, got)
		}
		if got := run(t, c, buf, wrap("DROP USER zu")); got.kind != 0 {
			t.Errorf("drop user wrap#%d: %+v", i, got)
		}
	}

	// 切换会话库：注释不影响结果，且之后确实生效
	for i, wrap := range wrapComments {
		run(t, c, buf, "USE fm")
		if got := run(t, c, buf, wrap("USE fr")); got.kind != 0 {
			t.Errorf("use wrap#%d: %+v", i, got)
		}
		if got := run(t, c, buf, "SHOW DATABASES"); got.kind != 'r' {
			t.Errorf("show after use wrap#%d: %+v", i, got)
		}
	}
	run(t, c, buf, "USE fm")
}

// TestShellCommentsAndSpans mongo shell 语句与 SQL 的位置信息都基于词法结果，注释不影响识别。
func TestShellCommentsAndSpans(t *testing.T) {
	for _, sql := range []string{
		"/* c */ db.users.find({}) -- c",
		"db.users.find({}) # c",
		"-- c\ndb.adminCommand({ ping: 1 }) /* c */;",
	} {
		st, ok, err := parseMongoShell(tokShell(t, sql))
		if !ok || err != nil || st == nil {
			t.Errorf("parseMongoShell(%q) = %v, %v, %v; want shell statement", sql, st, ok, err)
		}
	}

	// SELECT 的列名取表达式原文，注释不应出现在列名里
	text := "SELECT /* c */ 1 + 1 -- c\n"
	toks, spans, err := tokenizeSpans(text)
	if err != nil {
		t.Fatal(err)
	}
	p := &parser{toks: toks, src: text, spans: spans}
	if got := p.text(1, len(toks)); got != "1 + 1" {
		t.Errorf("column text = %q, want %q", got, "1 + 1")
	}
}

func TestSplitUseRest(t *testing.T) {
	text := "USE `mydb` SELECT /* c */ a FROM t;"
	toks, spans, err := tokenizeSpans(text)
	if err != nil {
		t.Fatal(err)
	}
	restText, rest, restSpans := splitUseRest(text, toks, spans)
	if !strings.HasPrefix(strings.TrimSpace(restText), "SELECT") {
		t.Fatalf("restText=%q", restText)
	}
	if len(rest) == 0 || !isWord(rest[0], "SELECT") {
		t.Fatalf("rest=%v", rest)
	}
	if len(restSpans) != len(rest) {
		t.Fatalf("spans len %d != toks %d", len(restSpans), len(rest))
	}
	for i, sp := range restSpans {
		got := restText[sp.start:sp.end]
		// 无转义 token 的 text 应与 restText 切片一致
		if rest[i].kind != 's' && rest[i].kind != 'i' && rest[i].text != got && !(rest[i].kind == 'y' && rest[i].text == got) {
			if rest[i].text != got {
				// 关键字/符号零拷贝应相等
				if rest[i].kind == 'w' || rest[i].kind == 'n' || rest[i].kind == 'y' {
					t.Errorf("token %d text=%q span=%q", i, rest[i].text, got)
				}
			}
		}
	}
	stripped := stripCommentSpans(restText, restSpans)
	if !strings.Contains(stripped, "SELECT") || strings.Contains(stripped, "/*") {
		t.Fatalf("stripCommentSpans=%q", stripped)
	}
}

// TestCommentsOnlyStatement 只有注释的输入没有语句，与空语句一样返回 1065。
func TestCommentsOnlyStatement(t *testing.T) {
	c, buf := newTestConn(t)
	for _, sql := range []string{"/* c */", "-- c", "# c", "/* a */ ; /* b */"} {
		if got := run(t, c, buf, sql); got.kind != 0xff || got.code != 1065 {
			t.Errorf("%q: kind=%v code=%d, want 1065", sql, got.kind, got.code)
		}
	}
}
