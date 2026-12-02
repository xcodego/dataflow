package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dataflow/app"

	"go.uber.org/zap"
)

const maxAuditSQL = 4096

var (
	// 出现这些关键字之后的字符串字面量都可能是密码
	secretKeywordRe = regexp.MustCompile(`(?i)\b(?:IDENTIFIED|PASSWORD)\b`)
	// 含未闭合的字符串，避免语法错误的语句泄露密码
	literalRe = regexp.MustCompile(`(?s)'(?:[^'\\]|\\.|'')*(?:'|$)|"(?:[^"\\]|\\.|"")*(?:"|$)`)
	// host_from / host_to 的值是网络地址，不是凭据，即使位于 password 之后也不打码
	plainOptionRe = regexp.MustCompile(`(?i)\b(?:host_from|host_to)\s*=\s*$`)
)

// redactSQL 清空 IDENTIFIED / PASSWORD 之后的字符串字面量（host_from / host_to 除外）并截断过长的语句，
// secret 表示语句含凭据，此时错误信息（可能回显密码）也不应记录。
func redactSQL(s string) (out string, secret bool) {
	if loc := secretKeywordRe.FindStringIndex(s); loc != nil {
		s = s[:loc[0]] + redactLiterals(s[loc[0]:])
		secret = true
	}
	if len(s) > maxAuditSQL {
		s = s[:maxAuditSQL] + "...(truncated)"
	}
	return s, secret
}

var (
	// auditOff 是全局变量 audit_log 的内存副本，零值即开启，避免审计被意外跳过。
	auditOff atomic.Bool
	// auditMu 保证修改 audit_log 时 sqlite 与内存的最终值一致。
	auditMu sync.Mutex
)

// loadAuditSwitch 启动时把 variables 表中的 audit_log 读入内存，只有明确设为 0 才关闭。
func loadAuditSwitch(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var v string
	err := app.Meta.QueryRowContext(ctx, `SELECT value FROM variables WHERE name = 'audit_log'`).Scan(&v)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read audit_log variable: %w", err)
	}
	auditOff.Store(err == nil && v == "0")
	return nil
}

// redactLiterals 把 s 中的字符串字面量替换为 ”，但紧跟在 host_from = / host_to = 之后的保留。
func redactLiterals(s string) string {
	var b strings.Builder
	last := 0
	for _, m := range literalRe.FindAllStringIndex(s, -1) {
		b.WriteString(s[last:m[0]])
		if plainOptionRe.MatchString(s[:m[0]]) {
			b.WriteString(s[m[0]:m[1]])
		} else {
			b.WriteString("''")
		}
		last = m[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

// audit 记录一条客户端执行的 SQL 及其结果，无论成功或失败。
func (c *conn) audit(text string, start time.Time, err error) {
	text, secret := redactSQL(text)
	fields := []zap.Field{
		zap.Uint32("conn_id", c.id),
		zap.String("user", c.user),
		zap.String("host", c.host),
		zap.String("db", c.db),
		zap.String("sql", text),
		zap.Duration("duration", time.Since(start)),
	}
	if err == nil {
		app.Logger.Info("sql audit", append(fields, zap.String("status", "ok"))...)
		return
	}
	code, msg := uint16(1105), err.Error()
	var me *mysqlError
	if errors.As(err, &me) {
		code, msg = me.code, me.msg
	}
	if secret {
		msg = "(hidden)"
	}
	app.Logger.Info("sql audit", append(fields, zap.String("status", "error"), zap.Uint16("error_code", code), zap.String("error", msg))...)
}
