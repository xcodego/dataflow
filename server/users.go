package server

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"

	"dataflow/app"

	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"
)

// 账号标识为 account@host，省略 host 时默认 localhost（匹配所有回环地址）。
const defaultHost = "localhost"

// perm 对应 users 表中的一个权限列。管理权限隐含读写权限。
type perm struct{ col, name string }

var (
	permAdmin = perm{"perm_admin", "ADMIN"}
	permRead  = perm{"perm_read", "READ"}
	permWrite = perm{"perm_write", "WRITE"}
)

// require 实时读取当前账号的权限，保证 GRANT/REVOKE/DROP 对已有连接立即生效。
func (c *conn) require(ctx context.Context, p perm) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var admin, has bool
	// 列名只来自上面的常量
	err := app.Meta.QueryRowContext(ctx,
		`SELECT perm_admin, `+p.col+` FROM users WHERE account = ? AND host = ?`, c.user, c.userHost).Scan(&admin, &has)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("query privileges of %s@%s: %w", c.user, c.userHost, err)
	}
	if errors.Is(err, sql.ErrNoRows) || !admin && !has {
		return newErr(1227, "42000", "Access denied; you need the %s privilege for this operation", p.name)
	}
	return nil
}

// matchHost 判断客户端 IP 是否匹配 users.host：localhost 匹配所有回环地址，% 为通配符。
func matchHost(pattern, ip string) bool {
	if pattern == "localhost" {
		parsed := net.ParseIP(ip)
		return parsed != nil && parsed.IsLoopback()
	}
	parts := strings.Split(pattern, "%")
	if len(parts) == 1 {
		return pattern == ip
	}
	if !strings.HasPrefix(ip, parts[0]) {
		return false
	}
	ip = ip[len(parts[0]):]
	last := parts[len(parts)-1]
	if !strings.HasSuffix(ip, last) {
		return false
	}
	ip = ip[:len(ip)-len(last)]
	for _, mid := range parts[1 : len(parts)-1] {
		i := strings.Index(ip, mid)
		if i < 0 {
			return false
		}
		ip = ip[i+len(mid):]
	}
	return true
}

// compareHostSpecificity 无通配符的 host 优先，其次字面字符越多越优先。
func compareHostSpecificity(a, b string) int {
	wa, wb := strings.Contains(a, "%"), strings.Contains(b, "%")
	if wa != wb {
		if wb {
			return -1
		}
		return 1
	}
	la, lb := len(a)-strings.Count(a, "%"), len(b)-strings.Count(b, "%")
	if la != lb {
		return cmp.Compare(lb, la)
	}
	return cmp.Compare(a, b)
}

// parseUser 解析账号：'user'[@'host']、CURRENT_USER[()]、USER()。
func (c *conn) parseUser(p *parser) (name, host string, err error) {
	t := p.next()
	switch {
	case t.kind == 'w' && strings.EqualFold(t.text, "CURRENT_USER"):
		if p.sym("(") && !p.sym(")") {
			return "", "", syntaxErr(p.peek().text)
		}
		return c.user, c.userHost, nil
	case t.kind == 'w' && strings.EqualFold(t.text, "USER") && p.sym("("):
		if !p.sym(")") {
			return "", "", syntaxErr(p.peek().text)
		}
		return c.user, c.userHost, nil
	case t.kind == 's' || t.kind == 'w' || t.kind == 'i':
		name = t.text
	default:
		return "", "", syntaxErr(t.text)
	}
	host = defaultHost
	if v := p.peek(); v.kind == 'v' && !strings.HasPrefix(v.text, "@@") {
		p.next()
		host = v.text[1:]
		if v.text == "@" {
			h := p.next()
			if h.kind != 's' && h.kind != 'w' && h.kind != 'i' {
				return "", "", syntaxErr(h.text)
			}
			host = h.text
		}
	}
	if name == "" || host == "" {
		return "", "", syntaxErr(host)
	}
	return name, strings.ToLower(host), nil
}

// parsePassword 解析 IDENTIFIED [WITH plugin] BY 'password'，plugin 被忽略。
func parsePassword(p *parser) (string, error) {
	if !p.kw("IDENTIFIED") {
		return "", syntaxErr(p.peek().text)
	}
	if p.kw("WITH") {
		p.next()
	}
	if !p.kw("BY") {
		return "", syntaxErr(p.peek().text)
	}
	pwd := p.next()
	if pwd.kind != 's' || !p.done() {
		return "", syntaxErr(pwd.text)
	}
	return pwd.text, nil
}

func hashPassword(password string) (string, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if errors.Is(err, bcrypt.ErrPasswordTooLong) {
		return "", newErr(1105, "HY000", "password is too long (max 72 bytes)")
	}
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return string(hash), nil
}

// alterUser 处理 ALTER USER user IDENTIFIED [WITH plugin] BY 'password'。
func (c *conn) alterUser(ctx context.Context, p *parser) error {
	if !p.kw("USER") {
		return newErr(1105, "HY000", "unsupported ALTER statement")
	}
	name, host, err := c.parseUser(p)
	if err != nil {
		return err
	}
	pwd, err := parsePassword(p)
	if err != nil {
		return err
	}
	return c.changePassword(ctx, name, host, pwd)
}

// setPassword 处理 SET PASSWORD [FOR user] = 'password'。
func (c *conn) setPassword(ctx context.Context, p *parser) error {
	name, host := c.user, c.userHost
	if p.kw("FOR") {
		var err error
		if name, host, err = c.parseUser(p); err != nil {
			return err
		}
	}
	if !p.sym("=") {
		return syntaxErr(p.peek().text)
	}
	pwd := p.next()
	if pwd.kind != 's' || !p.done() {
		return syntaxErr(pwd.text)
	}
	return c.changePassword(ctx, name, host, pwd.text)
}

// changePassword 任何账号都可以修改自己的密码，修改其他账号需要管理权限。
func (c *conn) changePassword(ctx context.Context, name, host, password string) error {
	if name != c.user || host != c.userHost {
		if err := c.require(ctx, permAdmin); err != nil {
			return err
		}
	}
	hash, err := hashPassword(password)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := app.Meta.ExecContext(ctx, `UPDATE users SET password = ? WHERE account = ? AND host = ?`, hash, name, host)
	if err != nil {
		return fmt.Errorf("update password of %s@%s: %w", name, host, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("update password of %s@%s: %w", name, host, err)
	}
	if n == 0 {
		return newErr(1396, "HY000", "Operation ALTER USER failed for '%s'@'%s'", name, host)
	}
	app.Logger.Info("password changed", zap.String("operator", c.user), zap.String("target", name+"@"+host))
	return c.writeOK(0)
}

// createUser 处理 CREATE USER user IDENTIFIED [WITH plugin] BY 'password'，新账号没有任何权限。
func (c *conn) createUser(ctx context.Context, p *parser) error {
	if !p.kw("USER") {
		return newErr(1105, "HY000", "unsupported CREATE statement")
	}
	name, host, err := c.parseUser(p)
	if err != nil {
		return err
	}
	pwd, err := parsePassword(p)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	hash, err := hashPassword(pwd)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := app.Meta.ExecContext(ctx, `INSERT OR IGNORE INTO users (account, host, password) VALUES (?, ?, ?)`, name, host, hash)
	if err != nil {
		return fmt.Errorf("create user %s@%s: %w", name, host, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("create user %s@%s: %w", name, host, err)
	}
	if n == 0 {
		return newErr(1396, "HY000", "Operation CREATE USER failed for '%s'@'%s'", name, host)
	}
	app.Logger.Info("user created", zap.String("operator", c.user), zap.String("target", name+"@"+host))
	return c.writeOK(0)
}

// dropUser 处理 DROP USER user。
func (c *conn) dropUser(ctx context.Context, p *parser) error {
	if !p.kw("USER") {
		return newErr(1105, "HY000", "unsupported DROP statement")
	}
	name, host, err := c.parseUser(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := app.Meta.ExecContext(ctx, `DELETE FROM users WHERE account = ? AND host = ?`, name, host)
	if err != nil {
		return fmt.Errorf("drop user %s@%s: %w", name, host, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("drop user %s@%s: %w", name, host, err)
	}
	if n == 0 {
		return newErr(1396, "HY000", "Operation DROP USER failed for '%s'@'%s'", name, host)
	}
	app.Logger.Info("user dropped", zap.String("operator", c.user), zap.String("target", name+"@"+host))
	return c.writeOK(0)
}

// grantStmt 处理 GRANT privs ON *.* TO user 与 REVOKE privs ON *.* FROM user。
// 权限名：ADMIN、READ(SELECT)、WRITE(INSERT/UPDATE/DELETE)、ALL [PRIVILEGES]。
func (c *conn) grantStmt(ctx context.Context, p *parser, revoke bool) error {
	var perms []perm
	for {
		t := p.next()
		if t.kind != 'w' {
			return syntaxErr(t.text)
		}
		switch strings.ToUpper(t.text) {
		case "ALL":
			p.kw("PRIVILEGES")
			perms = append(perms, permAdmin, permRead, permWrite)
		case "ADMIN":
			perms = append(perms, permAdmin)
		case "READ", "SELECT":
			perms = append(perms, permRead)
		case "WRITE", "INSERT", "UPDATE", "DELETE":
			perms = append(perms, permWrite)
		default:
			return syntaxErr(t.text)
		}
		if !p.sym(",") {
			break
		}
	}
	if !p.kw("ON") || !p.sym("*") || !p.sym(".") || !p.sym("*") {
		return syntaxErr(p.peek().text)
	}
	if revoke && !p.kw("FROM") || !revoke && !p.kw("TO") {
		return syntaxErr(p.peek().text)
	}
	name, host, err := c.parseUser(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	value := 1
	if revoke {
		value = 0
	}
	sets := make([]string, 0, len(perms))
	for _, pm := range perms {
		// 列名只来自常量
		sets = append(sets, fmt.Sprintf("%s = %d", pm.col, value))
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := app.Meta.ExecContext(ctx, `UPDATE users SET `+strings.Join(sets, ", ")+` WHERE account = ? AND host = ?`, name, host)
	if err != nil {
		return fmt.Errorf("update privileges of %s@%s: %w", name, host, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("update privileges of %s@%s: %w", name, host, err)
	}
	if n == 0 {
		return newErr(1133, "42000", "Can't find any matching row in the user table")
	}
	app.Logger.Info("privileges changed", zap.String("operator", c.user), zap.String("target", name+"@"+host),
		zap.Bool("revoke", revoke), zap.Strings("sets", sets))
	return c.writeOK(0)
}

// showGrants 处理 SHOW GRANTS [FOR user]，查看其他账号需要管理权限。
func (c *conn) showGrants(ctx context.Context, p *parser) error {
	name, host := c.user, c.userHost
	if p.kw("FOR") {
		var err error
		if name, host, err = c.parseUser(p); err != nil {
			return err
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if name != c.user || host != c.userHost {
		if err := c.require(ctx, permAdmin); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var admin, read, write bool
	err := app.Meta.QueryRowContext(ctx, `SELECT perm_admin, perm_read, perm_write FROM users WHERE account = ? AND host = ?`,
		name, host).Scan(&admin, &read, &write)
	if errors.Is(err, sql.ErrNoRows) {
		return newErr(1141, "42000", "There is no such grant defined for user '%s' on host '%s'", name, host)
	}
	if err != nil {
		return fmt.Errorf("query privileges of %s@%s: %w", name, host, err)
	}
	var names []string
	for _, f := range []struct {
		on   bool
		name string
	}{{admin, "ADMIN"}, {read, "READ"}, {write, "WRITE"}} {
		if f.on {
			names = append(names, f.name)
		}
	}
	list := "USAGE"
	if len(names) > 0 {
		list = strings.Join(names, ", ")
	}
	line := fmt.Sprintf("GRANT %s ON *.* TO '%s'@'%s'", list, name, host)
	return c.writeResultSet([]string{fmt.Sprintf("Grants for %s@%s", name, host)},
		[][]sql.NullString{{{String: line, Valid: true}}})
}
