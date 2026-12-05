package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// forwardTimeout 是转发单条语句的超时时间，包括执行与取回全部结果。
const forwardTimeout = 30 * time.Second

// forwardOnce 处理 USE name <语句>（非 alwaysGatewayForms）：取得 name 指定的库及其类型，语句只作用于这一条，
// 固定转发给该库，不改变会话的当前库。不解析、不改写表名中的库名限定，语句文本原样发出。
// alwaysGatewayForms（如 CREATE/DROP DATABASE）在 query 中已剥掉 USE 前缀交网关，不会进入这里。
// ident 是 name 的原文（裸标识符或反引号标识符），text 是其后的语句原文（可以带注释）。
// 事务进行中仅允许 name 与钉住库一致（走钉住连接）；切到其它库拒绝。
// useIdentName 把 USE 目标的原文（裸标识符或反引号标识符）还原为逻辑库名。
func useIdentName(ident string) string {
	if strings.HasPrefix(ident, "`") && strings.HasSuffix(ident, "`") && len(ident) >= 2 {
		return strings.ReplaceAll(ident[1:len(ident)-1], "``", "`")
	}
	return ident
}

func (c *conn) forwardOnce(ctx context.Context, ident, text string) error {
	toks, spans, lexErr := tokenizeSpans(text)
	for len(toks) > 0 && toks[len(toks)-1].kind == 'y' && toks[len(toks)-1].text == ";" {
		toks = toks[:len(toks)-1]
		spans = spans[:len(spans)-1]
	}
	return c.forwardOnceParsed(ctx, ident, text, toks, spans, lexErr)
}

// forwardOnceParsed 同 forwardOnce，但复用调用方已有的词法结果，避免 USE name 路径二次分词。
func (c *conn) forwardOnceParsed(ctx context.Context, ident, text string, toks []token, spans []tokenSpan, lexErr error) error {
	name := useIdentName(ident)
	if err := c.ensureTxDB(name); err != nil {
		return err
	}
	db := app.GetDatabase(strings.ToLower(name))
	if db == nil {
		return newErr(1049, "42000", "Unknown database '%s'", name)
	}
	// redis / kafka / rabbitmq / s3 不使用 SQL 词法，词法错误交给 forwardTo 按类型处理；其余类型下空语句在这里拒绝
	if lexErr == nil && len(toks) == 0 && db.Redis == nil && db.Kafka == nil && db.Rabbit == nil && db.S3 == nil {
		return newErr(1065, "42000", "Query was empty")
	}
	return c.forwardTo(ctx, db, text, toks, spans, lexErr)
}

// forward 转发没有 USE name 前缀、但会话已选库的语句：目标是会话的当前库，库不存在返回 1049。
// 调用方保证 c.db 非空（无 USE 时由 query 在网关侧处理或拒绝，不再走到这里返回 1046）。
// 语句中的库名限定只能是当前库，转发前改写为外部库的真实库名（databases 表中的 database），
// 网关库名与真实库名可以不同。lexErr 是 SQL 词法分析的错误，toks/spans 已去掉结尾的 ;。
func (c *conn) forward(ctx context.Context, text string, toks []token, spans []tokenSpan, lexErr error) error {
	if c.db == "" {
		return newErr(1046, "3D000", "No database selected")
	}
	db := app.GetDatabase(strings.ToLower(c.db))
	if db == nil {
		return newErr(1049, "42000", "Unknown database '%s'", c.db)
	}
	if lexErr == nil && isSQLStmt(toks) {
		qual := dbQualifiers(toks)
		for _, t := range distinctDBs(toks, qual) {
			if !strings.EqualFold(t.text, c.db) {
				return newErr(1105, "HY000", "cross-database statement is not supported: '%s' is not the current database '%s'", t.text, c.db)
			}
		}
		if len(qual) > 0 && db.Schema != "" && db.SQL != nil && len(spans) == len(toks) {
			// mysql / doris / clickhouse 用反引号；risingwave 用双引号
			pgProto := db.Type == "risingwave"
			text = rewriteDBQualifiers(text, spans, qual, db.Schema, pgProto)
			spans = nil // 改写后位置失效，下游 strip 需重新分词
		}
	}
	return c.forwardTo(ctx, db, text, toks, spans, lexErr)
}

// forwardTo 把语句转发给 db（语句处理流程第三、四步）：按库的类型先判断是否是该类型的原生语句，
// 原生语句检查权限后原样转发；否则必须是 SQL 语句，解析 SQL、检查权限、翻译成该类型的原生语句后转发。
//   - redis / s3：语句全部是原生命令（SQL 关键字开头的语句被拒绝）；
//   - rabbitmq：CREATE / DROP EXCHANGE、CREATE / DROP QUEUE|TABLE、ALTER QUEUE|TABLE BIND|UNBIND EXCHANGE、INSERT、SELECT 为 SQL；其余为原生命令 QUEUES / EXCHANGES / PUBLISH / CONSUME / DELETE queue count（其它 SQL 关键字被拒绝；DELETE 仅 queue count 形式）；
//   - kafka：CREATE / DROP / ALTER TOPIC|TABLE、INSERT、SELECT、CONSUME n FROM topic.group、SHOW COLUMNS/CREATE/INDEX、DESCRIBE 为 SQL；其余为原生命令 TOPICS / PRODUCE / PEEK topic offset count | PEEK topic FROM partition offset count（其它 SQL 关键字被拒绝）；KILL 由网关 alwaysGateway 处理；
//   - mongo / mongo_shared：db.<...> 形式的 shell 语句是原生语句，其余是 SQL，转为 mongo 查询；
//   - es：没有原生语句，SQL 转为 _search 等请求；
//   - mysql / doris / clickhouse / risingwave：SQL 即原生语句，检查后原样转发
//     （rw 为 PostgreSQL 语法；clickhouse 为 ClickHouse SQL，均不做翻译）。
//
// toks 非空且已去掉结尾的 ;，spans 与 toks 对齐（改写库名后可为 nil）；lexErr 是 SQL 词法分析的错误；
// redis / kafka / rabbitmq / s3 不使用 SQL 词法，所以只在其它类型时返回。
func (c *conn) forwardTo(ctx context.Context, db *app.Database, text string, toks []token, spans []tokenSpan, lexErr error) error {
	if db.Redis != nil {
		return c.forwardRedis(ctx, db, text)
	}
	if db.Kafka != nil {
		return c.forwardKafka(ctx, db, text, toks, lexErr)
	}
	if db.Rabbit != nil {
		return c.forwardRabbit(ctx, db, text, toks, lexErr)
	}
	if db.S3 != nil {
		return c.forwardS3(ctx, db, text)
	}
	if lexErr != nil {
		return lexErr
	}
	if db.ES != nil {
		return c.forwardES(ctx, db, text, toks, spans)
	}
	if db.Mongo != nil {
		return c.forwardMongo(ctx, db, text, toks, spans)
	}
	return c.forwardSQL(ctx, db, text, toks, spans)
}

// errESForward 是转发给 elasticsearch 库时的错误：目前只支持 SELECT、INSERT、UPDATE、DELETE、DROP/CREATE/ALTER TABLE 与 SHOW（见 forwardES），其余语句还没有转发。
func errESForward(db *app.Database) error {
	return newErr(1105, "HY000", "forwarding statements to elasticsearch database '%s' is not supported yet", db.Name)
}

// sqlStmt 是允许转发给 MySQL 的语句类型。
type sqlStmt struct {
	need  perm
	query bool // 返回结果集；否则返回影响的行数
}

// sqlStmts 以首个关键字区分语句类型。mysql 支持显式事务（BEGIN/COMMIT 等），靠会话钉住后端连接；
// rw 仍拒绝事务语句。SAVEPOINT / XA / SET autocommit=0 隐式事务未实现。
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
	"BEGIN":    {permWrite, false},
	"COMMIT":   {permWrite, false},
	"ROLLBACK": {permWrite, false},
	"START":    {permWrite, false}, // START TRANSACTION
}

// txStmtKind 识别事务控制语句：begin / commit / rollback；其它返回空串。
func txStmtKind(toks []token) string {
	if len(toks) == 0 || toks[0].kind != 'w' {
		return ""
	}
	switch strings.ToUpper(toks[0].text) {
	case "BEGIN":
		return "begin"
	case "COMMIT":
		return "commit"
	case "ROLLBACK":
		return "rollback"
	case "START":
		// START TRANSACTION ...；其余 START 形式交给远端报错
		return "begin"
	}
	return ""
}

// ensureNoTxUSE 在事务进行中校验 USE / UNUSE / COM_INIT_DB 的目标库：与钉住库一致则放行，否则拒绝。
func (c *conn) ensureNoTxUSE(name string) error {
	if !c.inTrans {
		return nil
	}
	if strings.EqualFold(c.sqlConnDB, name) {
		return nil
	}
	return newErr(1105, "HY000", "Cannot change database while a transaction is active on '%s'", c.sqlConnDB)
}

// ensureTxDB 在事务进行中只允许访问钉住连接所属的网关库。
func (c *conn) ensureTxDB(name string) error {
	if c.sqlConn == nil || strings.EqualFold(c.sqlConnDB, name) {
		return nil
	}
	return newErr(1105, "HY000", "transaction is active on database '%s'", c.sqlConnDB)
}

// closeSQLConn 归还钉住的后端连接，不发送 ROLLBACK（调用方已结束事务或连接已在自动提交状态）。
func (c *conn) closeSQLConn() {
	if c.sqlConn == nil {
		return
	}
	_ = c.sqlConn.Close()
	c.sqlConn = nil
	c.sqlConnDB = ""
	c.inTrans = false
}

// abortSQLConn 在断开、重置连接时回滚并归还钉住的后端连接。
func (c *conn) abortSQLConn() {
	if c.sqlConn == nil {
		return
	}
	if c.inTrans {
		ctx, cancel := context.WithTimeout(context.Background(), forwardTimeout)
		_, _ = c.sqlConn.ExecContext(ctx, "ROLLBACK")
		cancel()
	}
	c.closeSQLConn()
}

// beginSQL 在 mysql / doris 上开启显式事务：从连接池取出一条连接并钉在会话上。
func (c *conn) beginSQL(ctx context.Context, db *app.Database, text string) error {
	if err := c.ensureTxDB(db.Name); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	acquired := false
	if c.sqlConn == nil {
		sc, err := db.SQL.Conn(qctx)
		if err != nil {
			return forwardErr(err)
		}
		c.sqlConn = sc
		c.sqlConnDB = db.Name
		acquired = true
	}
	if _, err := c.sqlConn.ExecContext(qctx, text); err != nil {
		if acquired {
			c.closeSQLConn()
		}
		return forwardErr(err)
	}
	c.inTrans = true
	return c.writeOK(0)
}

// endSQL 提交或回滚 mysql / doris 事务并归还钉住的连接。
func (c *conn) endSQL(ctx context.Context, db *app.Database, text string) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if c.sqlConn == nil {
		if _, err := db.SQL.ExecContext(qctx, text); err != nil {
			return forwardErr(err)
		}
		return c.writeOK(0)
	}
	if err := c.ensureTxDB(db.Name); err != nil {
		return err
	}
	if _, err := c.sqlConn.ExecContext(qctx, text); err != nil {
		return forwardErr(err)
	}
	c.inTrans = false
	c.closeSQLConn()
	return c.writeOK(0)
}

// forwardSQL 检查后把语句转发给 mysql / doris / clickhouse / risingwave 类型的外部库。
// 语法只做本地预检（单条语句、语句类型、括号配对），其余由远端服务端判断。
// mysql / doris 错误码与 SQLSTATE 原样返回；rw / clickhouse 用远端信息，错误号统一为 1105。
// mysql / doris 显式事务期间语句走会话钉住的 *sql.Conn；risingwave / clickhouse 不支持事务语句。
func (c *conn) forwardSQL(ctx context.Context, db *app.Database, text string, toks []token, spans []tokenSpan) error {
	stmt, err := checkSQL(toks)
	if err != nil {
		return err
	}
	txKind := txStmtKind(toks)
	mysqlProto := db.Type == "mysql" || db.Type == "doris"
	supportsTx := mysqlProto
	if txKind != "" && !supportsTx {
		return syntaxErr(toks[0].text)
	}
	if err := c.require(ctx, stmt.need); err != nil {
		return err
	}
	if err := checkSQLRules(text, toks); err != nil {
		return err
	}
	// 注释在网关侧已被忽略，发送前去掉：MySQL / PostgreSQL 都不认识 // 注释，去掉后各种注释写法发给远端的语句一致，
	// 也不会执行 /*! ... */ 中的内容（网关没有把它当作 SQL 检查过）
	if len(spans) == len(toks) {
		text = stripCommentSpans(text, spans)
	} else {
		text, err = stripComments(text)
		if err != nil {
			return err
		}
	}
	if supportsTx {
		switch txKind {
		case "begin":
			return c.beginSQL(ctx, db, text)
		case "commit", "rollback":
			return c.endSQL(ctx, db, text)
		}
	}
	if err := c.ensureTxDB(db.Name); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()

	exec := func(q string) (sql.Result, error) {
		if c.sqlConn != nil {
			return c.sqlConn.ExecContext(qctx, q)
		}
		return db.SQL.ExecContext(qctx, q)
	}
	query := func(q string) (*sql.Rows, error) {
		if c.sqlConn != nil {
			return c.sqlConn.QueryContext(qctx, q)
		}
		return db.SQL.QueryContext(qctx, q)
	}

	if !stmt.query {
		res, err := exec(text)
		if err != nil {
			return forwardErr(err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return forwardErr(err)
		}
		// MySQL/TiDB 自增写入会带回 last_insert_id；rw 驱动不支持时保持 0
		id, _ := res.LastInsertId()
		// DDL 在 MySQL 协议族上会隐式提交，释放钉住的连接以免池泄漏并纠正 IN_TRANS。
		if c.inTrans && mysqlProto {
			switch strings.ToUpper(toks[0].text) {
			case "CREATE", "ALTER", "DROP", "TRUNCATE":
				c.inTrans = false
				c.closeSQLConn()
			}
		}
		return c.writeOKResult(uint64(n), uint64(id))
	}

	rows, err := query(text)
	if err != nil {
		return forwardErr(err)
	}
	defer rows.Close()
	cols, err := resultColsFrom(rows)
	if err != nil {
		return forwardErr(err)
	}
	var out [][]sql.NullString
	dest := make([]any, len(cols))
	for rows.Next() {
		row := make([]sql.NullString, len(cols))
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
	return c.writeResultCols(cols, out)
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

// redisBanned 是屏蔽的命令，无论账号权限都返回 1105。分三类：
// 会改变或阻塞连接状态的命令（连接池中的连接被多个请求复用，执行这些命令会影响其他请求）；
// KEYS 会遍历整个键空间阻塞服务端，应使用 SCAN；管理命令对服务端全局生效，不对外提供。
// 服务端 COMMAND 表中带 admin 标记的命令也会屏蔽，见 checkRedis。
var redisBanned = map[string]bool{
	"AUTH": true, "HELLO": true, "MULTI": true, "EXEC": true, "DISCARD": true,
	"WATCH": true, "UNWATCH": true, "MONITOR": true, "QUIT": true, "RESET": true,
	"SUBSCRIBE": true, "PSUBSCRIBE": true, "SSUBSCRIBE": true,
	"KEYS": true,
	"ACL":  true, "BGREWRITEAOF": true, "BGSAVE": true, "CLIENT": true, "CONFIG": true,
	"DEBUG": true, "FAILOVER": true, "FLUSHALL": true, "FLUSHDB": true, "MODULE": true,
	"PSYNC": true, "REPLICAOF": true, "SAVE": true, "SHUTDOWN": true, "SLAVEOF": true,
	"SLOWLOG": true, "SYNC": true,
	// 阻塞命令：会长时间占用连接池中的连接
	"BLPOP": true, "BRPOP": true, "BRPOPLPUSH": true, "BLMOVE": true, "BLMPOP": true,
	"BZPOPMIN": true, "BZPOPMAX": true, "BZMPOP": true, "WAIT": true, "WAITAOF": true,
}

// isRedisBlocking 判断 XREAD、XREADGROUP 是否带 BLOCK 选项；这两个命令不带 BLOCK 时不阻塞，可以放行。
// 选项位于 STREAMS 之前，之后是 key 和 id，其中可能有名为 block 的 key，不能当作选项。
func isRedisBlocking(args []string) bool {
	switch strings.ToUpper(args[0]) {
	case "XREAD", "XREADGROUP":
	default:
		return false
	}
	for i := 1; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "BLOCK":
			return true
		case "STREAMS":
			return false
		case "GROUP": // GROUP group consumer
			i += 2
		case "COUNT":
			i++
		}
	}
	return false
}

// checkRedis 检查 redis 命令：命令名必须存在，参数个数须符合 COMMAND 表中的 arity，并返回所需权限。
// cmds 为 nil（服务端不支持 COMMAND）时只检查命令名格式，权限按管理员处理。args 非空。
// SELECT 是 redis 选库命令（与 SQL SELECT 同名），按 redis 命令处理，不因 SQL 关键字拒绝。
func checkRedis(args []string, cmds map[string]*redis.CommandInfo) (perm, error) {
	name := args[0]
	if upper := strings.ToUpper(name); upper != "SELECT" {
		if _, ok := sqlStmts[upper]; ok {
			return perm{}, newErr(1064, "42000", "SQL statement '%s' cannot be sent to redis database", name)
		}
	}
	if !isRedisName(name) {
		return perm{}, syntaxErr(name)
	}
	if redisBanned[strings.ToUpper(name)] || isRedisBlocking(args) {
		return perm{}, newErr(1105, "HY000", "command '%s' is not supported", name)
	}
	if cmds == nil {
		return permAdmin, nil
	}
	info := cmds[strings.ToLower(name)]
	if info == nil {
		return perm{}, newErr(1064, "42000", "unknown redis command '%s'", name)
	}
	// 服务端标记为 admin 的命令（包括 redisBanned 之外新增的管理命令）同样屏蔽
	if slices.Contains(info.Flags, "admin") {
		return perm{}, newErr(1105, "HY000", "command '%s' is not supported", name)
	}
	// arity 为正数时参数个数必须相等，为负数时表示最少参数个数（含命令名）
	n := len(args)
	if (info.Arity > 0 && n != int(info.Arity)) || (info.Arity < 0 && n < int(-info.Arity)) {
		return perm{}, newErr(1064, "42000", "wrong number of arguments for '%s' command", name)
	}
	if slices.Contains(info.Flags, "dangerous") {
		return permAdmin, nil
	}
	if slices.Contains(info.Flags, "write") {
		return permWrite, nil
	}
	return permRead, nil
}

// checkRedisLimit 在执行前检查会返回大量数据的命令，元素数不能超过 max_redis_count：
//   - MGET、HMGET：请求的 key、field 个数；
//   - HGETALL、SMEMBERS：先用 HLEN、SCARD 取元素数；
//   - LRANGE、ZRANGE、ZREVRANGE：start、stop 都不是负数时直接计算请求的范围，否则先用 LLEN、ZCARD 取长度；
//   - ZRANGEBYSCORE 等按分数（或字典序）取值的命令：LIMIT 的 count 在上限内则放行，否则用 ZCOUNT、ZLEXCOUNT 取匹配数；
//   - SCAN、HSCAN、SSCAN、ZSCAN：COUNT 不能超过上限，不带 COUNT 时服务端默认为 10。
//
// 参数个数不足或数字无法解析时不检查，由服务端返回错误。args 非空。
func checkRedisLimit(ctx context.Context, db *app.Database, args []string) error {
	cmd := strings.ToUpper(args[0])
	var n int64
	var err error
	switch {
	case cmd == "MGET":
		n = int64(len(args) - 1)
	case cmd == "HMGET":
		n = int64(len(args) - 2)
	case cmd == "HGETALL" && len(args) == 2:
		n, err = redisLen(ctx, db, "HLEN", args[1])
	case cmd == "SMEMBERS" && len(args) == 2:
		n, err = redisLen(ctx, db, "SCARD", args[1])
	case cmd == "LRANGE" && len(args) == 4:
		n, err = redisRangeCount(ctx, db, "LLEN", args[1], args[2], args[3])
	case cmd == "ZREVRANGE" && len(args) >= 4:
		n, err = redisRangeCount(ctx, db, "ZCARD", args[1], args[2], args[3])
	case cmd == "ZRANGEBYSCORE" && len(args) >= 4:
		n, err = redisMatchCount(ctx, db, "ZCOUNT", args[1], args[2], args[3], args[4:])
	case cmd == "ZREVRANGEBYSCORE" && len(args) >= 4:
		// 参数顺序为 max min
		n, err = redisMatchCount(ctx, db, "ZCOUNT", args[1], args[3], args[2], args[4:])
	case cmd == "ZRANGE" && len(args) >= 4:
		// ZRANGE 的选项决定按排名、分数还是字典序取值，REV 对分数和字典序区间的顺序为 max min
		lenCmd, byMatch, rev := "ZCARD", false, false
		for _, a := range args[4:] {
			switch strings.ToUpper(a) {
			case "BYSCORE":
				lenCmd, byMatch = "ZCOUNT", true
			case "BYLEX":
				lenCmd, byMatch = "ZLEXCOUNT", true
			case "REV":
				rev = true
			}
		}
		switch {
		case !byMatch:
			n, err = redisRangeCount(ctx, db, lenCmd, args[1], args[2], args[3])
		case rev:
			n, err = redisMatchCount(ctx, db, lenCmd, args[1], args[3], args[2], args[4:])
		default:
			n, err = redisMatchCount(ctx, db, lenCmd, args[1], args[2], args[3], args[4:])
		}
	case cmd == "SCAN" && len(args) >= 3, (cmd == "HSCAN" || cmd == "SSCAN" || cmd == "ZSCAN") && len(args) >= 4:
		// SCAN cursor [选项]，其余为 key cursor [选项]
		opts := args[2:]
		if cmd != "SCAN" {
			opts = args[3:]
		}
		for i := 0; i < len(opts); i++ {
			switch strings.ToUpper(opts[i]) {
			case "COUNT":
				if i+1 < len(opts) {
					if v, err := strconv.ParseInt(opts[i+1], 10, 64); err == nil {
						n = max(n, v)
					}
				}
				i++
			case "MATCH", "TYPE":
				i++
			}
		}
	}
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	if limit := maxRedisCount.cur.Load(); n > limit {
		return newErr(1105, "HY000", "%s requests %d elements, exceeds the maximum allowed %d (max_redis_count)", cmd, n, limit)
	}
	return nil
}

// redisLen 执行 HLEN、SCARD、LLEN、ZCARD 一类取元素数的命令，key 不存在时为 0。
func redisLen(ctx context.Context, db *app.Database, cmd string, args ...any) (int64, error) {
	return db.Redis.Do(ctx, append([]any{cmd}, args...)...).Int64()
}

// redisRangeCount 计算 LRANGE、ZRANGE 一类按下标取值的命令返回的元素数。
// start、stop 都不是负数时直接计算请求的范围；否则先用 lenCmd 取长度，把负数下标换算为正数并截到长度内。
func redisRangeCount(ctx context.Context, db *app.Database, lenCmd, key, start, stop string) (int64, error) {
	s, err1 := strconv.ParseInt(start, 10, 64)
	e, err2 := strconv.ParseInt(stop, 10, 64)
	if err1 != nil || err2 != nil {
		return 0, nil
	}
	if s < 0 || e < 0 {
		size, err := redisLen(ctx, db, lenCmd, key)
		if err != nil {
			return 0, err
		}
		if s < 0 {
			s = max(s+size, 0)
		}
		if e < 0 {
			e += size
		}
		e = min(e, size-1)
	}
	if e < s {
		return 0, nil
	}
	if e-s == math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return e - s + 1, nil
}

// redisMatchCount 计算 ZRANGEBYSCORE 一类按区间取值的命令返回的元素数。
// opts 中 LIMIT 的 count 在上限内时不用查询（count 为负数表示不限）；否则用 countCmd（ZCOUNT、ZLEXCOUNT）取区间内的元素数。
func redisMatchCount(ctx context.Context, db *app.Database, countCmd, key, lo, hi string, opts []string) (int64, error) {
	for i, o := range opts {
		if !strings.EqualFold(o, "LIMIT") || i+2 >= len(opts) {
			continue
		}
		if count, err := strconv.ParseInt(opts[i+2], 10, 64); err == nil && count >= 0 && count <= maxRedisCount.cur.Load() {
			return count, nil
		}
	}
	return redisLen(ctx, db, countCmd, key, lo, hi)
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

// forwardRedis 把 redis 命令转发给 redis 或 redis_cluster 类型的外部库。
// 结果统一为单列 result：数组每个元素占一行，其它应答为一行；应答整体为 nil（如 key 不存在）时返回零行。
// HGETALL、HMGET、MGET 例外，结果为 key、value 两列，且省略 value 为 NULL 的行（见 redisPairRows、redisFieldRows）；
// SMISMEMBER 同为 key、value 两列，key 为请求的成员，value 为 1（存在）或 0（不存在）；
// ZRANGE、ZRANGEBYSCORE 带 WITHSCORES 时同为 key、value 两列，key 为成员，value 为分数（见 redisMemberScoreRows）；
// HSCAN、ZSCAN 结果为 cursor、key、value 三列（见 redisScanRows）。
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
	if err := checkRedisLimit(qctx, db, args); err != nil {
		return err
	}
	cmdArgs := make([]any, len(args))
	for i, a := range args {
		cmdArgs[i] = a
	}
	v, err := db.Redis.Do(qctx, cmdArgs...).Result()
	if errors.Is(err, redis.Nil) {
		// key 不存在：返回零行结果集，与 SQL 查询无匹配行一致（MGET、HMGET 中缺失的元素仍是结果里的 NULL，不走这里）
		return c.writeResultSet([]string{"result"}, nil)
	}
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	switch strings.ToUpper(args[0]) {
	case "HGETALL":
		return c.writeResultSet([]string{"key", "value"}, redisPairRows(v))
	case "HMGET", "SMISMEMBER":
		return c.writeResultSet([]string{"key", "value"}, redisFieldRows(args[2:], v))
	case "MGET":
		return c.writeResultSet([]string{"key", "value"}, redisFieldRows(args[1:], v))
	case "HSCAN", "ZSCAN":
		return c.writeResultSet([]string{"cursor", "key", "value"}, redisScanRows(v))
	case "SCAN", "SSCAN":
		return c.writeResultSet([]string{"cursor", "value"}, redisScanValueRows(v))
	case "ZRANGE", "ZRANGEBYSCORE":
		// 只有带 WITHSCORES 时才是成员、分数对；选项位于 key 及两个下标或区间参数之后，即 args[4:]
		if len(args) >= 5 && slices.ContainsFunc(args[4:], func(a string) bool { return strings.EqualFold(a, "WITHSCORES") }) {
			return c.writeResultSet([]string{"key", "value"}, redisMemberScoreRows(v))
		}
	}
	return c.writeResultSet([]string{"result"}, redisRows(v))
}

// redisMemberScoreRows 把 ZRANGE、ZRANGEBYSCORE 带 WITHSCORES 的应答转为 (key, value) 行：key 为成员，value 为分数。
// RESP2 为扁平数组 [m1, s1, m2, s2, ...]；RESP3（go-redis 默认协议）为嵌套的 [[m1, s1], [m2, s2], ...]，分数为 float64。
func redisMemberScoreRows(v any) [][]sql.NullString {
	list, _ := v.([]any)
	rows := make([][]sql.NullString, 0, len(list)/2)
	if len(list) > 0 {
		if _, nested := list[0].([]any); nested {
			for _, e := range list {
				pair, _ := e.([]any)
				if len(pair) != 2 {
					continue
				}
				rows = append(rows, []sql.NullString{redisCell(pair[0]), redisCell(pair[1])})
			}
			return rows
		}
	}
	for i := 0; i+1 < len(list); i += 2 {
		rows = append(rows, []sql.NullString{redisCell(list[i]), redisCell(list[i+1])})
	}
	return rows
}

// redisScanValueRows 把 SCAN、SSCAN 的应答 [cursor, [k1, k2, ...]] 转为 (cursor, value) 行，每个元素占一行，元素放在 value 列。
// 与 redisScanRows 相同，每行都带本次应答的游标；本页没有元素时仍返回一行，value 为 NULL，保证游标不丢失。
func redisScanValueRows(v any) [][]sql.NullString {
	list, _ := v.([]any)
	if len(list) != 2 {
		return nil
	}
	cursor := redisCell(list[0])
	items, _ := list[1].([]any)
	if len(items) == 0 {
		return [][]sql.NullString{{cursor, {}}}
	}
	rows := make([][]sql.NullString, 0, len(items))
	for _, e := range items {
		rows = append(rows, []sql.NullString{cursor, redisCell(e)})
	}
	return rows
}

// redisScanRows 把 HSCAN、ZSCAN 的应答 [cursor, [k1, v1, k2, v2, ...]] 转为 (cursor, key, value) 行。
// 每行都带本次应答的游标，便于客户端取到游标后继续翻页；本页没有字段时仍返回一行，key、value 为 NULL，保证游标不丢失。
func redisScanRows(v any) [][]sql.NullString {
	list, _ := v.([]any)
	if len(list) != 2 {
		return nil
	}
	cursor := redisCell(list[0])
	items, _ := list[1].([]any)
	if len(items) == 0 {
		return [][]sql.NullString{{cursor, {}, {}}}
	}
	rows := make([][]sql.NullString, 0, len(items)/2)
	for i := 0; i+1 < len(items); i += 2 {
		rows = append(rows, []sql.NullString{cursor, redisCell(items[i]), redisCell(items[i+1])})
	}
	return rows
}

// redisPairRows 把 HGETALL 的应答转为 (key, value) 行。RESP2 为扁平数组 [k1, v1, k2, v2, ...]，
// RESP3（go-redis 默认协议）为 map，没有固定顺序，此时按字段名排序。value 为 NULL 的行不返回。
func redisPairRows(v any) [][]sql.NullString {
	switch x := v.(type) {
	case []any:
		rows := make([][]sql.NullString, 0, len(x)/2)
		for i := 0; i+1 < len(x); i += 2 {
			if x[i+1] == nil {
				continue
			}
			rows = append(rows, []sql.NullString{redisCell(x[i]), redisCell(x[i+1])})
		}
		return rows
	case map[any]any:
		rows := make([][]sql.NullString, 0, len(x))
		for k, val := range x {
			if val == nil {
				continue
			}
			rows = append(rows, []sql.NullString{redisCell(k), redisCell(val)})
		}
		slices.SortFunc(rows, func(a, b []sql.NullString) int {
			return strings.Compare(a[0].String, b[0].String)
		})
		return rows
	}
	return nil
}

// redisFieldRows 把 HMGET、MGET、SMISMEMBER 的应答转为 (key, value) 行：key 取自请求的字段名、key 或成员，与应答按位置一一对应。
// value 为 NULL（字段或 key 不存在，或 MGET 的值不是字符串）的行不返回。
func redisFieldRows(fields []string, v any) [][]sql.NullString {
	list, _ := v.([]any)
	rows := make([][]sql.NullString, 0, len(fields))
	for i, f := range fields {
		var val any
		if i < len(list) {
			val = list[i]
		}
		if val == nil {
			continue
		}
		rows = append(rows, []sql.NullString{{String: f, Valid: true}, redisCell(val)})
	}
	return rows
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

// forwardErr 把外部库的错误转为客户端错误。MySQL 类型保留原始错误码与 SQLSTATE；
// RisingWave 保留 SQLSTATE，错误号为 1105；ClickHouse 保留异常文案，错误号为 1105。
func forwardErr(err error) error {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		state := string(me.SQLState[:])
		if me.SQLState == [5]byte{} {
			state = "HY000"
		}
		return newErr(me.Number, state, "%s", me.Message)
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		state := pe.Code
		if state == "" {
			state = "HY000"
		}
		return newErr(1105, state, "%s", pe.Message)
	}
	var che *clickhouse.Exception
	if errors.As(err, &che) {
		return newErr(1105, "HY000", "%s", che.Error())
	}
	return newErr(1105, "HY000", "%s", err.Error())
}
