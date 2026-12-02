package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"dataflow/app"

	"github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// forwardTimeout 是转发单条语句的超时时间，包括执行与取回全部结果。
const forwardTimeout = 30 * time.Second

// forward 把语句转发给外部库，按目标类型做语法预检后执行。
// SQL 语句中带库名的表（如 `db`.`t`）转发给该库，忽略 USE 选中的库；否则转发给 USE 选中的库。
// 库名限定会改写为外部库的真实库名（databases 表中的 database），网关库名与真实库名可以不同。
// lexErr 是 SQL 词法分析的错误；redis 不使用 SQL 词法，所以只在 mysql 类型时返回。
func (c *conn) forward(ctx context.Context, text string, toks []token, lexErr error) error {
	name := c.db
	var qual []int // 语句中库名限定的 token 下标
	if lexErr == nil && isSQLStmt(toks) {
		qual = dbQualifiers(toks)
		dbs := distinctDBs(toks, qual)
		switch {
		case len(dbs) > 1:
			return newErr(1105, "HY000", "cross-database statement is not supported: '%s' and '%s'", dbs[0].text, dbs[1].text)
		case len(dbs) == 1:
			name = dbs[0].text
		}
	}
	db := app.GetDatabase(strings.ToLower(name))
	if db != nil && db.Redis != nil {
		return c.forwardRedis(ctx, db, text)
	}
	if lexErr != nil {
		return lexErr
	}
	if name == "" {
		return newErr(1046, "3D000", "No database selected")
	}
	if db == nil {
		return newErr(1049, "42000", "Unknown database '%s'", name)
	}
	if len(qual) > 0 && db.Schema != "" {
		// 词法分析在 query 中已成功，这里对同一文本重新分析只为取得位置，不会失败
		_, spans, err := tokenizeSpans(text)
		if err != nil {
			return err
		}
		text = rewriteDBQualifiers(text, spans, qual, db.Schema)
	}
	return c.forwardSQL(ctx, db, text, toks)
}

// sqlStmt 是允许转发给 MySQL 的语句类型。
type sqlStmt struct {
	need  perm
	query bool // 返回结果集；否则返回影响的行数
}

// sqlStmts 以首个关键字区分语句类型。事务与会话状态相关的语句不转发：连接池中的连接会被多个请求复用。
var sqlStmts = map[string]sqlStmt{
	"SELECT":   {permRead, true},
	"SHOW":     {permRead, true},
	"DESC":     {permRead, true},
	"DESCRIBE": {permRead, true},
	"EXPLAIN":  {permRead, true},
	"WITH":     {permWrite, true},
	"INSERT":   {permWrite, false},
	"UPDATE":   {permWrite, false},
	"DELETE":   {permWrite, false},
	"REPLACE":  {permWrite, false},
	"CREATE":   {permAdmin, false},
	"ALTER":    {permAdmin, false},
	"DROP":     {permAdmin, false},
	"TRUNCATE": {permAdmin, false},
}

// forwardSQL 检查后把语句转发给 MySQL 类型的外部库。
// 语法只做本地预检（单条语句、语句类型、括号配对），其余由 MySQL 服务端判断，错误码原样返回。
func (c *conn) forwardSQL(ctx context.Context, db *app.Database, text string, toks []token) error {
	stmt, err := checkSQL(toks)
	if err != nil {
		return err
	}
	if err := c.require(ctx, stmt.need); err != nil {
		return err
	}
	if err := checkSQLRules(text, toks); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()

	if !stmt.query {
		res, err := db.SQL.ExecContext(qctx, text)
		if err != nil {
			return forwardErr(err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return forwardErr(err)
		}
		return c.writeOK(uint64(n))
	}

	rows, err := db.SQL.QueryContext(qctx, text)
	if err != nil {
		return forwardErr(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return forwardErr(err)
	}
	var out [][]sql.NullString
	for rows.Next() {
		row := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range row {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return forwardErr(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return forwardErr(err)
	}
	// 先读完并关闭 rows 再写网络，避免慢客户端占住外部连接
	rows.Close()
	if len(cols) == 0 {
		// 如 WITH ... UPDATE 这类不返回结果集的语句
		return c.writeOK(0)
	}
	return c.writeResultSet(cols, out)
}

// checkSQL 检查转发给 MySQL 的语句：首个关键字必须是支持的语句类型，只能有一条语句，括号必须配对。
// redis 命令（如 GET k）在这里被拒绝。toks 非空且已去掉结尾的 ;。
func checkSQL(toks []token) (sqlStmt, error) {
	first := toks[0]
	stmt, ok := sqlStmts[strings.ToUpper(first.text)]
	if first.kind != 'w' || !ok {
		return sqlStmt{}, syntaxErr(first.text)
	}
	depth := 0
	for i, t := range toks {
		if t.kind != 'y' {
			continue
		}
		switch t.text {
		case ";":
			// 结尾的 ; 已去掉，剩下的说明有多条语句
			near := ";"
			if i+1 < len(toks) {
				near = toks[i+1].text
			}
			return sqlStmt{}, syntaxErr(near)
		case "(":
			depth++
		case ")":
			depth--
			if depth < 0 {
				return sqlStmt{}, syntaxErr(t.text)
			}
		}
	}
	if depth != 0 {
		return sqlStmt{}, syntaxErr(toks[len(toks)-1].text)
	}
	return stmt, nil
}

// redisBanned 是会改变连接状态或阻塞连接的命令。连接池中的连接被多个请求复用，执行这些命令会影响其他请求。
var redisBanned = map[string]bool{
	"AUTH": true, "HELLO": true, "MULTI": true, "EXEC": true, "DISCARD": true,
	"WATCH": true, "UNWATCH": true, "MONITOR": true, "QUIT": true, "RESET": true,
	"SUBSCRIBE": true, "PSUBSCRIBE": true, "SSUBSCRIBE": true,
}

// checkRedis 检查 redis 命令：命令名必须存在，参数个数须符合 COMMAND 表中的 arity，并返回所需权限。
// cmds 为 nil（服务端不支持 COMMAND）时只检查命令名格式，权限按管理员处理。args 非空。
func checkRedis(args []string, cmds map[string]*redis.CommandInfo) (perm, error) {
	name := args[0]
	if _, ok := sqlStmts[strings.ToUpper(name)]; ok {
		return perm{}, newErr(1064, "42000", "SQL statement '%s' cannot be sent to redis database", name)
	}
	if !isRedisName(name) {
		return perm{}, syntaxErr(name)
	}
	if redisBanned[strings.ToUpper(name)] {
		return perm{}, newErr(1105, "HY000", "command '%s' is not supported", name)
	}
	if cmds == nil {
		return permAdmin, nil
	}
	info := cmds[strings.ToLower(name)]
	if info == nil {
		return perm{}, newErr(1064, "42000", "unknown redis command '%s'", name)
	}
	// arity 为正数时参数个数必须相等，为负数时表示最少参数个数（含命令名）
	n := len(args)
	if (info.Arity > 0 && n != int(info.Arity)) || (info.Arity < 0 && n < int(-info.Arity)) {
		return perm{}, newErr(1064, "42000", "wrong number of arguments for '%s' command", name)
	}
	if slices.Contains(info.Flags, "admin") || slices.Contains(info.Flags, "dangerous") {
		return permAdmin, nil
	}
	if slices.Contains(info.Flags, "write") {
		return permWrite, nil
	}
	return permRead, nil
}

// isRedisName 判断是否为合法的 redis 命令名（只含字母和下划线）。
func isRedisName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch == '_') {
			return false
		}
	}
	return true
}

// forwardRedis 把 redis 命令转发给 sredis 或 credis 类型的外部库。
// 结果统一为单列 result：数组每个元素占一行，其它应答为一行，nil 为 NULL。
func (c *conn) forwardRedis(ctx context.Context, db *app.Database, text string) error {
	args, err := splitRedisArgs(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";")))
	if err != nil {
		return err
	}
	if len(args) == 0 {
		return newErr(1065, "42000", "Query was empty")
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	cmds, err := db.RedisCommands(qctx)
	if err != nil {
		// 服务端禁用了 COMMAND 时无法校验，退化为只检查命令名格式，由服务端返回其余错误
		app.Logger.Warn("redis command table unavailable", zap.String("name", db.Name), zap.Error(err))
		cmds = nil
	}
	need, err := checkRedis(args, cmds)
	if err != nil {
		return err
	}
	if err := c.require(ctx, need); err != nil {
		return err
	}
	cmdArgs := make([]any, len(args))
	for i, a := range args {
		cmdArgs[i] = a
	}
	v, err := db.Redis.Do(qctx, cmdArgs...).Result()
	if errors.Is(err, redis.Nil) {
		v, err = nil, nil
	}
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	return c.writeResultSet([]string{"result"}, redisRows(v))
}

// redisRows 把 redis 应答转为结果行。
func redisRows(v any) [][]sql.NullString {
	list, ok := v.([]any)
	if !ok {
		return [][]sql.NullString{{redisCell(v)}}
	}
	rows := make([][]sql.NullString, 0, len(list))
	for _, e := range list {
		rows = append(rows, []sql.NullString{redisCell(e)})
	}
	return rows
}

func redisCell(v any) sql.NullString {
	switch x := v.(type) {
	case nil:
		return sql.NullString{}
	case string:
		return sql.NullString{String: x, Valid: true}
	default:
		return sql.NullString{String: fmt.Sprint(x), Valid: true}
	}
}

// splitRedisArgs 按 redis-cli 的规则切分命令：以空白分隔；"..." 中支持 \n \r \t \a \b 等转义，
// '...' 中只有 \' 是转义。引号未闭合返回语法错误。
func splitRedisArgs(s string) ([]string, error) {
	var args []string
	i := 0
	for {
		for i < len(s) && isSpace(s[i]) {
			i++
		}
		if i >= len(s) {
			return args, nil
		}
		var b strings.Builder
		for i < len(s) && !isSpace(s[i]) {
			q := s[i]
			if q != '"' && q != '\'' {
				b.WriteByte(q)
				i++
				continue
			}
			start := i
			i++
			closed := false
			for i < len(s) && !closed {
				switch {
				case s[i] == q:
					closed = true
					i++
				case q == '"' && s[i] == '\\' && i+1 < len(s):
					i++
					b.WriteByte(redisEscape(s[i]))
					i++
				case q == '\'' && s[i] == '\\' && i+1 < len(s) && s[i+1] == '\'':
					b.WriteByte('\'')
					i += 2
				default:
					b.WriteByte(s[i])
					i++
				}
			}
			if !closed {
				return nil, syntaxErr(s[start:])
			}
		}
		args = append(args, b.String())
	}
}

func isSpace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

func redisEscape(ch byte) byte {
	switch ch {
	case 'n':
		return '\n'
	case 'r':
		return '\r'
	case 't':
		return '\t'
	case 'a':
		return 7
	case 'b':
		return 8
	}
	return ch
}

// forwardErr 把外部库的错误转为客户端错误。MySQL 类型保留原始错误码与 SQLSTATE，便于客户端按原样处理。
func forwardErr(err error) error {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		state := string(me.SQLState[:])
		if me.SQLState == [5]byte{} {
			state = "HY000"
		}
		return newErr(me.Number, state, "%s", me.Message)
	}
	return newErr(1105, "HY000", "%s", err.Error())
}
