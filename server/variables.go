package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"go.uber.org/zap"
)

// 只读变量不允许通过 SET 修改。
var readOnlyVars = map[string]bool{
	"version":                true,
	"version_comment":        true,
	"lower_case_table_names": true,
	"lower_case_file_system": true,
}

// 全局开关变量只能通过 SET GLOBAL 修改（需要管理权限），值只能是 0 或 1，
// 避免普通用户通过会话变量关闭审计。
var globalSwitchVars = map[string]bool{
	"audit_log": true,
}

// splitVar 解析 @@[scope.]name，scope 归一化为 global 或 session。
func splitVar(text string) (scope, name string, ok bool) {
	scope, name = "session", strings.ToLower(strings.TrimPrefix(text, "@@"))
	if i := strings.IndexByte(name, '.'); i >= 0 {
		scope, name = name[:i], name[i+1:]
	}
	switch scope {
	case "local":
		scope = "session"
	case "global", "session":
	default:
		return "", "", false
	}
	return scope, name, name != ""
}

// ---------- 语句处理 ----------

// getVar 读取变量：session 作用域优先使用会话覆盖值，否则读取全局值。
func (c *conn) getVar(ctx context.Context, scope, name string) (string, error) {
	if scope == "session" {
		if v, ok := c.vars[name]; ok {
			return v, nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var v string
	err := app.Meta.QueryRowContext(ctx, `SELECT value FROM variables WHERE name = ?`, name).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", newErr(1193, "HY000", "Unknown system variable '%s'", name)
	}
	if err != nil {
		return "", fmt.Errorf("query variable %s: %w", name, err)
	}
	return v, nil
}

// showStmt 处理 SHOW：元数据类本地执行；其余有目标库时由网关按后端类型转调（forwardTo / 专用实现）。
// defaultDB 为目标逻辑库（会话 c.db，或 USE name SHOW 中的 name）。
func (c *conn) showStmt(ctx context.Context, p *parser, text string, toks []token, defaultDB string) error {
	if p.kw("GRANTS") {
		return c.showGrants(ctx, p)
	}
	if p.kw("CREATE") {
		if p.kw("DATABASE", "SCHEMA") {
			return c.showCreateDatabase(ctx, p)
		}
		return c.showForward(ctx, text, toks, defaultDB)
	}
	if p.kw("CDC", "CDCS") {
		return c.showCDCs(ctx, p)
	}
	if p.kw("DATABASE", "DATABASES", "SCHEMA", "SCHEMAS") {
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		pattern := "%"
		if p.kw("LIKE") {
			t := p.next()
			if t.kind != 's' {
				return syntaxErr(t.text)
			}
			pattern = t.text
		}
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		// 列出 databases 表中的外部连接名称。Meta 只有一个连接，同 SHOW VARIABLES 一样先读完并关闭 rows 再写网络
		qctx, cancel := context.WithTimeout(ctx, dbTimeout)
		defer cancel()
		dbRows, err := app.Meta.QueryContext(qctx, `SELECT name FROM databases WHERE name LIKE ? ESCAPE '\' ORDER BY name`, pattern)
		if err != nil {
			return fmt.Errorf("query databases: %w", err)
		}
		var rows [][]sql.NullString
		for dbRows.Next() {
			var name string
			if err := dbRows.Scan(&name); err != nil {
				dbRows.Close()
				return fmt.Errorf("scan database: %w", err)
			}
			rows = append(rows, []sql.NullString{{String: name, Valid: true}})
		}
		err = dbRows.Err()
		dbRows.Close()
		if err != nil {
			return fmt.Errorf("iterate databases: %w", err)
		}
		return c.writeResultSet([]string{"Database"}, rows)
	}
	full := p.kw("FULL")
	if p.kw("TABLES") {
		return c.showTables(ctx, p, full, false, defaultDB)
	}
	if !full && p.kw("TABLE") {
		if !p.kw("STATUS") {
			return newErr(1105, "HY000", "unsupported SHOW statement")
		}
		return c.showTables(ctx, p, false, true, defaultDB)
	}
	if !full && p.kw("EXCHANGES") {
		return c.showRabbitExchanges(ctx, p, defaultDB)
	}
	scope := "session"
	if p.kw("GLOBAL") {
		scope = "global"
	} else {
		p.kw("SESSION", "LOCAL")
	}
	if p.kw("VARIABLES") {
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		pattern := "%"
		if p.kw("LIKE") {
			t := p.next()
			if t.kind != 's' {
				return syntaxErr(t.text)
			}
			pattern = t.text
		}
		if !p.done() {
			return syntaxErr(p.peek().text)
		}

		// Meta 只有一个连接，必须先读完并关闭 rows 再写网络，避免慢客户端占住连接
		qctx, cancel := context.WithTimeout(ctx, dbTimeout)
		defer cancel()
		dbRows, err := app.Meta.QueryContext(qctx, `SELECT name, value FROM variables WHERE name LIKE ? ESCAPE '\' ORDER BY name`, pattern)
		if err != nil {
			return fmt.Errorf("query variables: %w", err)
		}
		var rows [][]sql.NullString
		for dbRows.Next() {
			var name, value string
			if err := dbRows.Scan(&name, &value); err != nil {
				dbRows.Close()
				return fmt.Errorf("scan variable: %w", err)
			}
			if v, ok := c.vars[name]; ok && scope == "session" {
				value = v
			}
			rows = append(rows, []sql.NullString{{String: name, Valid: true}, {String: value, Valid: true}})
		}
		err = dbRows.Err()
		dbRows.Close()
		if err != nil {
			return fmt.Errorf("iterate variables: %w", err)
		}
		return c.writeResultSet([]string{"Variable_name", "Value"}, rows)
	}
	// SHOW COLUMNS / INDEX / COLLECTIONS / 其它：有目标库则转调后端
	return c.showForward(ctx, text, toks, defaultDB)
}

// showForward 把需后端的 SHOW 转调到 defaultDB 对应的外部库（由网关按类型选择行为）。
func (c *conn) showForward(ctx context.Context, text string, toks []token, defaultDB string) error {
	name := defaultDB
	if name == "" {
		name = c.db
	}
	if name == "" {
		return newErr(1105, "HY000", "unsupported SHOW statement")
	}
	db := app.GetDatabase(strings.ToLower(name))
	if db == nil {
		return newErr(1049, "42000", "Unknown database '%s'", name)
	}
	return c.forwardTo(ctx, db, text, toks, nil, nil)
}

// tableStatusCols 是 SHOW TABLE STATUS 的列，用于不转发时返回空集合。
var tableStatusCols = []string{"Name", "Engine", "Version", "Row_format", "Rows", "Avg_row_length",
	"Data_length", "Max_data_length", "Index_length", "Data_free", "Auto_increment", "Create_time",
	"Update_time", "Check_time", "Collation", "Checksum", "Create_options", "Comment"}

// esStatusCols 是 es 库 SHOW TABLE STATUS 的列，只含有值的列。
var esStatusCols = []string{"Name", "Engine", "Rows", "Avg_row_length", "Data_length", "Create_time", "Comment"}

// showTables 处理 SHOW [FULL] TABLES 和 SHOW TABLE STATUS，均可带 [FROM|IN name] [LIKE 'pattern']。
// kafka 上 SHOW TABLES / SHOW TABLE STATUS（不带表名）返回各 topic 详情；SHOW TABLE STATUS [FROM|IN db] topic 返回该 topic 的 consumer group 详情。
// 默认返回空集合；name（缺省为当前库）是 mysql 类型的连接时，转发给该连接并原样返回结果；
// 是 risingwave 类型时，查 information_schema 列出表（见 showPGTables）；
// 是 elasticsearch 类型的连接时，把 index 当作表返回（见 showESIndices）；是 mongo、mongo_shared 类型的连接时，把集合当作表返回（见 showMongoCollections）。
func (c *conn) showTables(ctx context.Context, p *parser, full, status bool, defaultDB string) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	name := defaultDB
	if name == "" {
		name = c.db
	}
	if p.kw("FROM", "IN") {
		t := p.next()
		if t.kind != 'w' && t.kind != 'i' || t.text == "" {
			return syntaxErr(t.text)
		}
		name = t.text
	}
	like, hasLike := "", false
	table := ""
	if p.kw("LIKE") {
		t := p.next()
		if t.kind != 's' {
			return syntaxErr(t.text)
		}
		like, hasLike = t.text, true
	} else if status && !p.done() {
		// 表名支持 a.b.c（点是名字一部分）；kafka / rabbitmq 的 SHOW TABLE STATUS name 用。
		t := p.next()
		if !isIdentToken(t) || t.text == "" {
			return syntaxErr(t.text)
		}
		table = t.text
		for p.sym(".") {
			t = p.next()
			if !isIdentToken(t) || t.text == "" {
				return syntaxErr(t.text)
			}
			table += "." + t.text
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}

	var db *app.Database
	if name != "" {
		if db = app.GetDatabase(strings.ToLower(name)); db == nil {
			return newErr(1049, "42000", "Unknown database '%s'", name)
		}
	}
	if db != nil && db.ES != nil {
		if table != "" {
			return newErr(1105, "HY000", "SHOW TABLE STATUS <name> is only supported on kafka and rabbitmq")
		}
		return c.showESIndices(ctx, db, full, status, like, hasLike)
	}
	if db != nil && db.Mongo != nil {
		if table != "" {
			return newErr(1105, "HY000", "SHOW TABLE STATUS <name> is only supported on kafka and rabbitmq")
		}
		return c.showMongoCollections(ctx, db, full, status, like, hasLike)
	}
	if db != nil && db.Kafka != nil {
		return c.showKafkaTopics(ctx, db, full, status, like, hasLike, table)
	}
	if db != nil && db.Rabbit != nil {
		if table != "" {
			return c.showRabbitQueueBindings(ctx, db, table)
		}
		return c.showRabbitQueues(ctx, db, full, status, like, hasLike)
	}
	if db != nil && db.S3 != nil {
		if table != "" {
			return newErr(1105, "HY000", "SHOW TABLE STATUS <name> is only supported on kafka and rabbitmq")
		}
		return c.showS3Buckets(ctx, db, full, status, like, hasLike)
	}
	if db != nil && db.Type == "risingwave" {
		if table != "" {
			return newErr(1105, "HY000", "SHOW TABLE STATUS <name> is only supported on kafka and rabbitmq")
		}
		return c.showPGTables(ctx, db, full, status, like, hasLike)
	}
	if table != "" {
		return newErr(1105, "HY000", "SHOW TABLE STATUS <name> is only supported on kafka and rabbitmq")
	}
	if db == nil || db.SQL == nil {
		cols := tableStatusCols
		if !status {
			col := "Tables_in_" + name
			if hasLike {
				col += " (" + like + ")"
			}
			cols = []string{col}
			if full {
				cols = append(cols, "Table_type")
			}
		}
		return c.writeResultSet(cols, nil)
	}

	query := "SHOW TABLES"
	if full {
		query = "SHOW FULL TABLES"
	}
	if status {
		query = "SHOW TABLE STATUS"
	}
	if hasLike {
		// SHOW 不支持占位符，pattern 作为字符串字面量拼入
		query += " LIKE '" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(like) + "'"
	}
	// 先读完并关闭 rows 再写网络，避免慢客户端占住远端连接
	qctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	dbRows, err := db.SQL.QueryContext(qctx, query)
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	defer dbRows.Close()
	cols, err := resultColsFrom(dbRows)
	if err != nil {
		return fmt.Errorf("columns of database %s: %w", db.Name, err)
	}
	var rows [][]sql.NullString
	for dbRows.Next() {
		row := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range row {
			dest[i] = &row[i]
		}
		if err := dbRows.Scan(dest...); err != nil {
			return fmt.Errorf("scan tables of database %s: %w", db.Name, err)
		}
		rows = append(rows, row)
	}
	if err := dbRows.Err(); err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	dbRows.Close()
	return c.writeResultCols(cols, rows)
}

// showPGTables 处理 risingwave 库的 SHOW [FULL] TABLES / SHOW TABLE STATUS：查 information_schema，
// 排除系统 schema；LIKE 在网关侧按 MySQL 规则匹配。列名与 mysql 的 SHOW TABLES 一致。
func (c *conn) showPGTables(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	q := `SELECT table_name, CASE WHEN table_type = 'VIEW' THEN 'VIEW' ELSE 'BASE TABLE' END
FROM information_schema.tables
WHERE table_schema NOT IN ('information_schema', 'pg_catalog', 'rw_catalog', 'rw_internal')
ORDER BY table_name`
	engine := "RisingWave"
	dbRows, err := db.SQL.QueryContext(qctx, q)
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	defer dbRows.Close()
	var re *regexp.Regexp
	if hasLike {
		re = likeRegexp(like)
	}
	var names []string
	var types []string
	for dbRows.Next() {
		var name, typ string
		if err := dbRows.Scan(&name, &typ); err != nil {
			return fmt.Errorf("scan tables of database %s: %w", db.Name, err)
		}
		if re != nil && !re.MatchString(name) {
			continue
		}
		names = append(names, name)
		types = append(types, typ)
	}
	if err := dbRows.Err(); err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	dbRows.Close()

	if status {
		rows := make([][]sql.NullString, len(names))
		for i, name := range names {
			row := make([]sql.NullString, len(tableStatusCols))
			row[0] = sql.NullString{String: name, Valid: true}
			row[1] = sql.NullString{String: engine, Valid: true}
			rows[i] = row
		}
		return c.writeResultSet(tableStatusCols, rows)
	}
	col := "Tables_in_" + db.Name
	if hasLike {
		col += " (" + like + ")"
	}
	cols := []string{col}
	if full {
		cols = append(cols, "Table_type")
	}
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		row := []sql.NullString{{String: name, Valid: true}}
		if full {
			row = append(row, sql.NullString{String: types[i], Valid: true})
		}
		rows[i] = row
	}
	return c.writeResultSet(cols, rows)
}

// showESIndices 处理 elasticsearch 库的 SHOW [FULL] TABLES 和 SHOW TABLE STATUS：index 当作表，来自 _cat/indices，按名称排序。
// LIKE 在网关侧按 MySQL 规则匹配。SHOW TABLES 列名固定为 Tables（FULL 时另加 Table_type），不像 mysql 的 Tables_in_<db>。
// SHOW TABLE STATUS 只返回 elasticsearch 能提供的列（esStatusCols，列名与 MySQL 一致）：
// Rows 为文档数，Data_length 为主分片大小，Create_time 为索引创建时间，Comment 为健康状态与打开状态；
// closed 索引没有统计信息，对应单元格为 NULL。
func (c *conn) showESIndices(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	const path = "/_cat/indices?format=json&bytes=b&expand_wildcards=open,closed" +
		"&h=index,health,status,docs.count,pri.store.size,creation.date"
	resp, err := db.ES.Do(qctx, http.MethodGet, path, nil)
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	if resp.StatusCode != http.StatusOK {
		return newErr(1105, "HY000", "show tables on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(body)))
	}
	// 数值在不同版本中可能是字符串或数字，统一按 any 解码；缺失（closed 索引）为 nil
	var indices []map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber() // 避免大数被转成科学计数法
	if err := dec.Decode(&indices); err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': decode indices: %s", db.Name, err.Error())
	}
	var re *regexp.Regexp
	if hasLike {
		re = likeRegexp(like)
	}
	str := func(m map[string]any, k string) sql.NullString {
		if v := m[k]; v != nil {
			if s := fmt.Sprint(v); s != "" {
				return sql.NullString{String: s, Valid: true}
			}
		}
		return sql.NullString{}
	}
	list := indices[:0]
	for _, m := range indices {
		// 以 . 开头的是 ES 内部索引（如 .kibana），不当作表
		if name, _ := m["index"].(string); name != "" && !strings.HasPrefix(name, ".") && (re == nil || re.MatchString(name)) {
			list = append(list, m)
		}
	}
	slices.SortFunc(list, func(a, b map[string]any) int {
		return strings.Compare(a["index"].(string), b["index"].(string))
	})

	if !status {
		// elasticsearch 用固定列名 Tables（不像 mysql 的 Tables_in_<db>）。
		cols := []string{"Tables"}
		if full {
			cols = append(cols, "Table_type")
		}
		rows := make([][]sql.NullString, 0, len(list))
		for _, m := range list {
			row := []sql.NullString{str(m, "index")}
			if full {
				row = append(row, sql.NullString{String: "BASE TABLE", Valid: true})
			}
			rows = append(rows, row)
		}
		return c.writeResultSet(cols, rows)
	}

	rows := make([][]sql.NullString, 0, len(list))
	for _, m := range list {
		docs, size := str(m, "docs.count"), str(m, "pri.store.size")
		var avg, created sql.NullString
		if n, err := strconv.ParseInt(docs.String, 10, 64); err == nil && docs.Valid && size.Valid {
			if sz, err := strconv.ParseInt(size.String, 10, 64); err == nil && n > 0 {
				avg = sql.NullString{String: strconv.FormatInt(sz/n, 10), Valid: true}
			}
		}
		if ms, err := strconv.ParseInt(str(m, "creation.date").String, 10, 64); err == nil {
			created = sql.NullString{String: time.UnixMilli(ms).Format(time.DateTime), Valid: true}
		}
		rows = append(rows, []sql.NullString{
			str(m, "index"),
			{String: "Elasticsearch", Valid: true},
			docs, avg, size, created,
			{String: "health=" + str(m, "health").String + ", status=" + str(m, "status").String, Valid: true},
		})
	}
	return c.writeResultSet(esStatusCols, rows)
}

type assignment struct {
	global bool
	deflt  bool
	name   string
	value  string
}

func (c *conn) setStmt(ctx context.Context, p *parser) error {
	if p.kw("PASSWORD") {
		return c.setPassword(ctx, p)
	}
	var list []assignment
	for {
		if p.kw("NAMES") {
			cs := p.next()
			if cs.kind != 'w' && cs.kind != 'i' && cs.kind != 's' {
				return syntaxErr(cs.text)
			}
			charset := cs.text
			if cs.kind == 'w' && strings.EqualFold(charset, "DEFAULT") {
				charset = "utf8mb4"
			}
			list = append(list,
				assignment{name: "character_set_client", value: charset},
				assignment{name: "character_set_connection", value: charset},
				assignment{name: "character_set_results", value: charset})
			if p.kw("COLLATE") {
				co := p.next()
				if co.kind != 'w' && co.kind != 'i' && co.kind != 's' {
					return syntaxErr(co.text)
				}
				list = append(list, assignment{name: "collation_connection", value: co.text})
			}
		} else {
			a, err := parseAssignment(p)
			if err != nil {
				return err
			}
			list = append(list, a)
		}
		if !p.sym(",") {
			break
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	return c.applyAssignments(ctx, list)
}

func parseAssignment(p *parser) (assignment, error) {
	var a assignment
	t := p.next()
	switch {
	case t.kind == 'v':
		scope, name, ok := splitVar(t.text)
		if !ok || !strings.HasPrefix(t.text, "@@") || strings.HasPrefix(t.text, "@@@") {
			return a, newErr(1193, "HY000", "Unknown system variable '%s'", strings.TrimLeft(t.text, "@"))
		}
		a.global, a.name = scope == "global", name
	case t.kind == 'w' && (strings.EqualFold(t.text, "PERSIST") || strings.EqualFold(t.text, "PERSIST_ONLY")):
		return a, newErr(1105, "HY000", "SET %s is not supported", strings.ToUpper(t.text))
	case t.kind == 'w' || t.kind == 'i':
		if t.kind == 'w' && strings.EqualFold(t.text, "GLOBAL") {
			a.global = true
			t = p.next()
		} else if t.kind == 'w' && (strings.EqualFold(t.text, "SESSION") || strings.EqualFold(t.text, "LOCAL")) {
			t = p.next()
		}
		if t.kind != 'w' && t.kind != 'i' {
			return a, syntaxErr(t.text)
		}
		a.name = strings.ToLower(t.text)
	default:
		return a, syntaxErr(t.text)
	}
	if !p.sym("=") && !p.sym(":=") {
		return a, syntaxErr(p.peek().text)
	}
	v := p.next()
	neg := false
	if v.kind == 'y' && v.text == "-" {
		neg = true
		v = p.next()
		if v.kind != 'n' {
			return a, syntaxErr(v.text)
		}
	}
	switch v.kind {
	case 's', 'n', 'i':
		a.value = v.text
	case 'w':
		switch strings.ToUpper(v.text) {
		case "ON", "TRUE":
			a.value = "1"
		case "OFF", "FALSE":
			a.value = "0"
		case "DEFAULT":
			a.deflt = true
		default:
			a.value = v.text
		}
	default:
		return a, syntaxErr(v.text)
	}
	if neg {
		a.value = "-" + a.value
	}
	return a, nil
}

// applyAssignments 在一个事务内校验并写入全局变量；会话变量在提交成功后才生效。
func (c *conn) applyAssignments(ctx context.Context, list []assignment) error {
	for _, a := range list {
		if !a.global {
			continue
		}
		if err := c.require(ctx, permAdmin); err != nil {
			return err
		}
		break
	}
	for _, a := range list {
		if a.global && a.name == "audit_log" {
			auditMu.Lock()
			defer auditMu.Unlock()
			break
		}
	}
	for _, a := range list {
		if limitVars[a.name] != nil {
			limitMu.Lock()
			defer limitMu.Unlock()
			break
		}
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	tx, err := app.Meta.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	for _, a := range list {
		if readOnlyVars[a.name] {
			return newErr(1238, "HY000", "Variable '%s' is a read only variable", a.name)
		}
		if globalSwitchVars[a.name] {
			if !a.global {
				return newErr(1229, "HY000", "Variable '%s' is a GLOBAL variable and should be set with SET GLOBAL", a.name)
			}
			if !a.deflt && a.value != "0" && a.value != "1" {
				return newErr(1231, "42000", "Variable '%s' can't be set to the value of '%s'", a.name, a.value)
			}
		}
		if l := limitVars[a.name]; l != nil {
			if !a.global {
				return newErr(1229, "HY000", "Variable '%s' is a GLOBAL variable and should be set with SET GLOBAL", a.name)
			}
			if _, ok := l.parse(a.value); !ok && !a.deflt {
				return newErr(1231, "42000", "Variable '%s' can't be set to the value of '%s'", a.name, a.value)
			}
		}
		if a.global {
			if a.deflt {
				return newErr(1105, "HY000", "SET GLOBAL %s = DEFAULT is not supported", a.name)
			}
			res, err := tx.ExecContext(ctx, `UPDATE variables SET value = ?, update_time = CURRENT_TIMESTAMP WHERE name = ?`, a.value, a.name)
			if err != nil {
				return fmt.Errorf("update variable %s: %w", a.name, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("update variable %s: %w", a.name, err)
			}
			if n == 0 {
				return newErr(1193, "HY000", "Unknown system variable '%s'", a.name)
			}
			continue
		}
		var one int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM variables WHERE name = ?`, a.name).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return newErr(1193, "HY000", "Unknown system variable '%s'", a.name)
		}
		if err != nil {
			return fmt.Errorf("query variable %s: %w", a.name, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}

	for _, a := range list {
		switch {
		case a.global:
			if a.name == "audit_log" {
				auditOff.Store(a.value == "0")
			}
			if l := limitVars[a.name]; l != nil {
				if n, ok := l.parse(a.value); ok {
					l.cur.Store(n)
				}
			}
			app.Logger.Info("global variable changed", zap.String("user", c.user), zap.String("name", a.name), zap.String("value", a.value))
		case a.deflt:
			delete(c.vars, a.name)
		default:
			c.vars[a.name] = a.value
		}
	}
	return c.writeOK(0)
}
