package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"dataflow/app"
)

// showIndexCols 是 SHOW INDEX 的列（MySQL 8.0）。
var showIndexCols = []string{"Table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Collation",
	"Cardinality", "Sub_part", "Packed", "Null", "Index_type", "Comment", "Index_comment", "Visible", "Expression"}

// esIndexName 读取 [db.]index，库名限定已在转发前检查过（只能是当前库），这里只取最后的 index 名。
func esIndexName(p *parser) (string, error) {
	t := p.next()
	if !isIdentToken(t) || t.text == "" {
		return "", syntaxErr(t.text)
	}
	if p.sym(".") {
		if t = p.next(); !isIdentToken(t) || t.text == "" {
			return "", syntaxErr(t.text)
		}
	}
	return t.text, nil
}

// forwardES 处理转发给 es 库的语句。目前支持：
//
//	SELECT ... FROM [db.]index ...（转为 _search 请求，见 selectES）
//	INSERT [INTO] [db.]index (col, ...) VALUES (...)[, (...)]（经 _bulk 写入，见 insertES）
//	UPDATE [db.]index SET col = v[, ...] WHERE cond（经 _update_by_query 更新，见 updateES）
//	DELETE FROM [db.]index WHERE cond（经 _delete_by_query 删除，见 deleteES）
//	DROP TABLE [IF EXISTS] [db.]index（删除 index，见 dropES）
//	CREATE TABLE [IF NOT EXISTS] [db.]index (...）（创建 index 与 mapping，见 createTableES）
//	ALTER TABLE [db.]index ADD [COLUMN] ...（更新 mapping，见 alterTableES）
//	SHOW CREATE TABLE [db.]index
//	SHOW [FULL] COLUMNS|FIELDS FROM|IN [db.]index [FROM|IN db] [LIKE 'pattern']
//	SHOW INDEX|INDEXES|KEYS FROM|IN [db.]index [FROM|IN db]（空结果集）
//
// 其余返回 errESForward。text 为语句原文，toks 为其词法分析结果，非空且已去掉结尾的 ;。
func (c *conn) forwardES(ctx context.Context, db *app.Database, text string, toks []token, spans []tokenSpan) error {
	p := &parser{toks: toks}
	if p.kw("SELECT") {
		// SELECT 的列名取表达式原文，需要 token 在 text 中的位置；toks 是其前缀，下标一致
		if len(spans) != len(toks) {
			var err error
			_, spans, err = tokenizeSpans(text)
			if err != nil {
				return err
			}
		}
		p.src, p.spans = text, spans
		return c.selectES(ctx, db, p)
	}
	if p.kw("INSERT") {
		return c.insertES(ctx, db, p)
	}
	if p.kw("UPDATE") {
		return c.updateES(ctx, db, p)
	}
	if p.kw("DELETE") {
		return c.deleteES(ctx, db, p)
	}
	if p.kw("DROP") {
		return c.dropES(ctx, db, p)
	}
	if p.kw("CREATE") {
		return c.createTableES(ctx, db, p)
	}
	if p.kw("ALTER") {
		return c.alterTableES(ctx, db, p)
	}
	if !p.kw("SHOW") {
		return errESForward(db)
	}
	index := func() (string, error) { return esIndexName(p) }

	if p.kw("CREATE") {
		if !p.kw("TABLE") {
			return errESForward(db)
		}
		name, err := index()
		if err != nil {
			return err
		}
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		cols, err := esColumns(ctx, db, name)
		if err != nil {
			return err
		}
		var b strings.Builder
		b.WriteString("CREATE TABLE ")
		b.WriteString(sqlIdent(name))
		b.WriteString(" (")
		for i, col := range cols {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString("\n  ")
			b.WriteString(sqlIdent(col.name))
			b.WriteString(" ")
			b.WriteString(col.typ)
			b.WriteString(" DEFAULT NULL COMMENT ")
			b.WriteString(sqlString("es type: " + col.esType))
		}
		b.WriteString("\n) ENGINE=Elasticsearch DEFAULT CHARSET=utf8mb4")
		return c.writeResultSet([]string{"Table", "Create Table"},
			[][]sql.NullString{{{String: name, Valid: true}, {String: b.String(), Valid: true}}})
	}

	isIndex := p.kw("INDEX", "INDEXES", "KEYS")
	full := false
	if !isIndex {
		full = p.kw("FULL")
		if !p.kw("COLUMNS", "FIELDS") {
			return errESForward(db)
		}
	}
	if !p.kw("FROM", "IN") {
		return syntaxErr(p.peek().text)
	}
	name, err := index()
	if err != nil {
		return err
	}
	// FROM db 只能是当前 es 库本身；语句已按 USE 选中的库路由到这里
	if p.kw("FROM", "IN") {
		t := p.next()
		if !isIdentToken(t) || t.text == "" {
			return syntaxErr(t.text)
		}
		if !strings.EqualFold(t.text, db.Name) {
			return newErr(1049, "42000", "Unknown database '%s'", t.text)
		}
	}
	if isIndex {
		// es 没有 MySQL 意义上的索引，返回空结果集；不检查 index 是否存在
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		return c.writeResultSet(showIndexCols, nil)
	}
	var like *regexp.Regexp
	if p.kw("LIKE") {
		t := p.next()
		if t.kind != 's' {
			return syntaxErr(t.text)
		}
		like = likeRegexp(t.text)
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	list, err := esColumns(ctx, db, name)
	if err != nil {
		return err
	}

	// 与 MySQL 一致：列都可为 NULL、无键、无默认值与额外信息；FULL 多出 Collation、Privileges、Comment
	head := []string{"Field", "Type", "Null", "Key", "Default", "Extra"}
	if full {
		head = []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}
	}
	rows := make([][]sql.NullString, 0, len(list))
	for _, col := range list {
		if like != nil && !like.MatchString(col.name) {
			continue
		}
		s := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
		if !full {
			rows = append(rows, []sql.NullString{s(col.name), s(col.typ), s("YES"), s(""), {}, s("")})
			continue
		}
		var collation sql.NullString
		if strings.HasPrefix(col.typ, "varchar") || col.typ == "text" {
			collation = s("utf8mb4_bin")
		}
		rows = append(rows, []sql.NullString{s(col.name), s(col.typ), collation, s("YES"), s(""), {}, s(""),
			s("select"), s("es type: " + col.esType)})
	}
	return c.writeResultSet(head, rows)
}

// esField 是 mapping 中一个字段的定义，只取转换需要的部分。
type esField struct {
	Type        string             `json:"type"`
	IgnoreAbove int                `json:"ignore_above"`
	Properties  map[string]esField `json:"properties"`
}

// esColumn 是 mapping 转成的一列。
type esColumn struct {
	name   string
	typ    string // MySQL 列类型
	esType string // ES 字段类型
}

// esColumns 读取 index 的 mapping，转成 MySQL 的列：嵌套的 object 展开为 a.b 形式的列，
// 其余类型按 esColumnType 映射；多字段（fields）与 alias 字段不输出。列按名称排序。
func esColumns(ctx context.Context, db *app.Database, index string) ([]esColumn, error) {
	notFound := newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, index)
	// 通配符与逗号会匹配多个 index，不当作表名
	if strings.ContainsAny(index, "*,") {
		return nil, notFound
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.Do(qctx, http.MethodGet, "/"+url.PathEscape(index)+"/_mapping", nil)
	if err != nil {
		return nil, newErr(1105, "HY000", "read mapping on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, newErr(1105, "HY000", "read mapping on database '%s': %s", db.Name, err.Error())
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, notFound
	default:
		return nil, newErr(1105, "HY000", "read mapping on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(body)))
	}
	// 别名返回的是实际 index 名，匹配多个 index 时无法确定表结构
	var res map[string]struct {
		Mappings struct {
			Properties map[string]esField `json:"properties"`
		} `json:"mappings"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, newErr(1105, "HY000", "read mapping on database '%s': decode mapping: %s", db.Name, err.Error())
	}
	if len(res) != 1 {
		return nil, newErr(1105, "HY000", "read mapping on database '%s': '%s' matches %d indices", db.Name, index, len(res))
	}
	var props map[string]esField
	for _, v := range res {
		props = v.Mappings.Properties
	}

	var cols []esColumn
	var walk func(prefix string, props map[string]esField)
	walk = func(prefix string, props map[string]esField) {
		for _, name := range slices.Sorted(maps.Keys(props)) {
			f := props[name]
			if (f.Type == "" || f.Type == "object") && len(f.Properties) > 0 {
				walk(prefix+name+".", f.Properties)
				continue
			}
			if f.Type == "alias" {
				continue
			}
			esType := f.Type
			if esType == "" {
				esType = "object"
			}
			cols = append(cols, esColumn{prefix + name, esColumnType(f), esType})
		}
	}
	walk("", props)
	return cols, nil
}

// esColumnType 把 ES 字段类型映射为 MySQL 列类型。没有对应类型的（对象、数组、地理、向量、range 等）用 json。
func esColumnType(f esField) string {
	switch f.Type {
	case "keyword", "constant_keyword", "wildcard":
		// ignore_above 是字符数上限；utf8mb4 的 varchar 最长 16383 个字符
		if f.IgnoreAbove > 0 && f.IgnoreAbove <= 16383 {
			return "varchar(" + strconv.Itoa(f.IgnoreAbove) + ")"
		}
		return "text"
	case "text", "match_only_text", "search_as_you_type":
		return "text"
	case "long":
		return "bigint"
	case "unsigned_long":
		return "bigint unsigned"
	case "integer":
		return "int"
	case "short":
		return "smallint"
	case "byte":
		return "tinyint"
	case "double", "scaled_float":
		return "double"
	case "float", "half_float":
		return "float"
	case "boolean":
		return "tinyint(1)"
	case "date":
		return "datetime(3)"
	case "date_nanos":
		return "datetime(6)"
	case "ip":
		return "varchar(45)"
	case "binary":
		return "blob"
	}
	return "json"
}

// sqlIdent 返回反引号引用的标识符。
func sqlIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

// sqlString 返回单引号引用的字符串字面量。
func sqlString(s string) string {
	return fmt.Sprintf("'%s'", strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s))
}
