package server

import (
	"errors"
	"strconv"
	"strings"
)

// maxInsertRows 是一条 INSERT 最多的行数，超过返回 1105。
const maxInsertRows = 1000

// insertStmt 是解析后的 INSERT：表名、列名（按语句中的顺序）与各行的值，每行的值与列一一对应。
type insertStmt struct {
	table string
	cols  []string
	rows  [][]any
}

// parseInsert 解析 INSERT 的剩余部分（INSERT 已被读取）：
//
//	INSERT [INTO] [db.]table (col, ...) VALUES (v, ...)[, (v, ...)]
//
// 列名必须指定，列名中的 . 表示嵌套路径（如 user.id）。值只能是字面量（见 insertLiteral）。
// 同名列、_id 为 NULL、值的个数与列数不符都返回错误。
func parseInsert(p *parser) (*insertStmt, error) {
	p.kw("INTO")
	table, err := esIndexName(p)
	if err != nil {
		return nil, err
	}
	return parseInsertBody(p, table)
}

// parseRabbitInsert 解析 rabbitmq 的 INSERT：目标名为交换机，点是名字一部分（如 orders.events）。
func parseRabbitInsert(p *parser) (*insertStmt, error) {
	p.kw("INTO")
	table, err := rabbitObjectName(p)
	if err != nil {
		return nil, err
	}
	return parseInsertBody(p, table)
}

// parseInsertBody 解析 INSERT 的列名与 VALUES（表名已读完）。
func parseInsertBody(p *parser, table string) (*insertStmt, error) {
	if !p.sym("(") {
		if p.kw("SELECT") {
			return nil, newErr(1105, "HY000", "INSERT ... SELECT is not supported")
		}
		return nil, newErr(1105, "HY000", "INSERT must specify column names")
	}
	cols := make([]string, 0, 8)
	seen := make(map[string]bool, 8)
	for {
		name, err := parseColumnName(p)
		if err != nil {
			return nil, err
		}
		if seen[name] {
			return nil, newErr(1110, "42000", "Column '%s' specified twice", name)
		}
		seen[name] = true
		cols = append(cols, name)
		if p.sym(")") {
			break
		}
		if !p.sym(",") {
			return nil, syntaxErr(p.peek().text)
		}
	}
	if !p.kw("VALUES", "VALUE") {
		return nil, syntaxErr(p.peek().text)
	}
	st := &insertStmt{table: table, cols: cols, rows: make([][]any, 0, 8)}
	for {
		if !p.sym("(") {
			return nil, syntaxErr(p.peek().text)
		}
		row := make([]any, 0, len(cols))
		for {
			v, err := insertLiteral(p)
			if err != nil {
				return nil, err
			}
			row = append(row, v)
			if p.sym(")") {
				break
			}
			if !p.sym(",") {
				return nil, syntaxErr(p.peek().text)
			}
		}
		if len(row) != len(cols) {
			return nil, newErr(1136, "21S01", "Column count doesn't match value count at row %d", len(st.rows)+1)
		}
		if len(st.rows) == maxInsertRows {
			return nil, newErr(1105, "HY000", "INSERT supports at most %d rows", maxInsertRows)
		}
		st.rows = append(st.rows, row)
		if !p.sym(",") {
			break
		}
	}
	if p.kw("ON") {
		return nil, newErr(1105, "HY000", "INSERT ... ON DUPLICATE KEY UPDATE is not supported")
	}
	if !p.done() {
		return nil, syntaxErr(p.peek().text)
	}
	for i, col := range cols {
		if col != "_id" {
			continue
		}
		for _, row := range st.rows {
			if row[i] == nil {
				return nil, newErr(1048, "23000", "Column '_id' cannot be null")
			}
		}
	}
	return st, nil
}

// parseColumnName 读取一个列名（INSERT、UPDATE 共用）。列名可以不加反引号地写成 a.b.c，词法上是多个 token，结果为 a.b.c。
func parseColumnName(p *parser) (string, error) {
	t := p.next()
	if !isIdentToken(t) || t.text == "" {
		return "", syntaxErr(t.text)
	}
	name := t.text
	for p.sym(".") {
		part := p.next()
		if !isIdentToken(part) || part.text == "" {
			return "", syntaxErr(part.text)
		}
		name += "." + part.text
	}
	for _, part := range strings.Split(name, ".") {
		if part == "" {
			return "", newErr(1105, "HY000", "invalid field name '%s'", name)
		}
	}
	return name, nil
}

// insertLiteral 读取 INSERT、UPDATE 的一个值，只接受字面量：字符串、数字（可带正负号）、TRUE、FALSE、NULL。
// 返回的值分别为 string、int64（整数）、float64（小数）、bool、nil。
func insertLiteral(p *parser) (any, error) {
	t := p.next()
	neg := false
	if t.kind == 'y' && (t.text == "-" || t.text == "+") {
		neg = t.text == "-"
		if t = p.next(); t.kind != 'n' {
			return nil, syntaxErr(t.text)
		}
	}
	switch {
	case t.kind == 's' && !neg:
		return t.text, nil
	case t.kind == 'n':
		if n, err := strconv.ParseInt(t.text, 10, 64); err == nil {
			if neg {
				return -n, nil
			}
			return n, nil
		}
		// MinInt64：无符号文本 9223372036854775808 无法 ParseInt，再带 '-' 解析一次
		if neg {
			if n, err := strconv.ParseInt("-"+t.text, 10, 64); err == nil {
				return n, nil
			}
		}
		f, err := strconv.ParseFloat(t.text, 64)
		if errors.Is(err, strconv.ErrRange) {
			return nil, newErr(1264, "22003", "Out of range value '%s'", t.text)
		}
		if err != nil {
			return nil, syntaxErr(t.text)
		}
		if neg {
			return -f, nil
		}
		return f, nil
	case t.kind == 'w' && !neg:
		switch strings.ToUpper(t.text) {
		case "TRUE":
			return true, nil
		case "FALSE":
			return false, nil
		case "NULL":
			return nil, nil
		}
	}
	if t.kind == 'w' {
		return nil, newErr(1105, "HY000", "values must be literals, got '%s'", t.text)
	}
	return nil, syntaxErr(t.text)
}

// insertDoc 把一行转为文档：列名中的 . 表示嵌套，a.b 与 a 同时出现时冲突。
func insertDoc(cols []string, row []any) (map[string]any, error) {
	doc := map[string]any{}
	for i, col := range cols {
		parts := strings.Split(col, ".")
		m := doc
		for _, k := range parts[:len(parts)-1] {
			next, ok := m[k]
			if !ok {
				sub := map[string]any{}
				m[k] = sub
				m = sub
				continue
			}
			sub, ok := next.(map[string]any)
			if !ok {
				return nil, newErr(1105, "HY000", "column '%s' conflicts with another column", col)
			}
			m = sub
		}
		last := parts[len(parts)-1]
		if _, ok := m[last]; ok {
			return nil, newErr(1105, "HY000", "column '%s' conflicts with another column", col)
		}
		m[last] = row[i]
	}
	return doc, nil
}
