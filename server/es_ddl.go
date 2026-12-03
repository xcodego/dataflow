package server

import (
	"strconv"
	"strings"
)

// esColDef 是 CREATE / ALTER 中的一列：列名与要写入 mapping 的字段定义。
type esColDef struct {
	name  string
	field map[string]any // 如 {"type":"keyword","ignore_above":32}
}

// parseESColType 读取 MySQL 列类型，转为 es 的字段定义。
// 支持与 SHOW COLUMNS / SHOW CREATE TABLE 对应的类型：varchar(n)、text、bigint [unsigned]、int、
// smallint、tinyint[(1)]、bool、double、float、datetime[(n)]、date、timestamp、blob、json 等。
// 其后若有 COMMENT 'es type: T'，则以 T 为准（便于把 SHOW CREATE TABLE 的结果原样建回）。
func parseESColType(p *parser) (map[string]any, error) {
	t := p.next()
	if t.kind != 'w' {
		return nil, syntaxErr(t.text)
	}
	base := strings.ToUpper(t.text)
	if base == "DOUBLE" && p.kw("PRECISION") {
		base = "DOUBLE"
	}
	var length int
	hasLen := false
	if p.sym("(") {
		n := p.next()
		if n.kind != 'n' {
			return nil, syntaxErr(n.text)
		}
		v, err := strconv.Atoi(n.text)
		if err != nil || v < 0 {
			return nil, syntaxErr(n.text)
		}
		// DECIMAL(p,s) 等带逗号的精度不支持
		if p.sym(",") {
			return nil, newErr(1105, "HY000", "column type '%s' is not supported on elasticsearch", strings.ToLower(base))
		}
		if !p.sym(")") {
			return nil, syntaxErr(p.peek().text)
		}
		length, hasLen = v, true
	}
	unsigned := p.kw("UNSIGNED")
	p.kw("ZEROFILL") // 忽略

	field, err := mysqlToESField(base, hasLen, length, unsigned)
	if err != nil {
		return nil, err
	}
	return field, nil
}

// mysqlToESField 把 MySQL 类型名映到 es 字段。与 esColumnType 大致互逆。
func mysqlToESField(base string, hasLen bool, length int, unsigned bool) (map[string]any, error) {
	switch base {
	case "VARCHAR", "CHAR":
		if hasLen && length > 0 && length <= 16383 {
			return map[string]any{"type": "keyword", "ignore_above": length}, nil
		}
		return map[string]any{"type": "keyword"}, nil
	case "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT":
		return map[string]any{"type": "text"}, nil
	case "BIGINT":
		if unsigned {
			return map[string]any{"type": "unsigned_long"}, nil
		}
		return map[string]any{"type": "long"}, nil
	case "INT", "INTEGER", "MEDIUMINT":
		if unsigned {
			return nil, newErr(1105, "HY000", "unsigned %s is not supported on elasticsearch, use BIGINT UNSIGNED", strings.ToLower(base))
		}
		return map[string]any{"type": "integer"}, nil
	case "SMALLINT":
		if unsigned {
			return nil, newErr(1105, "HY000", "unsigned smallint is not supported on elasticsearch")
		}
		return map[string]any{"type": "short"}, nil
	case "TINYINT":
		if unsigned {
			return nil, newErr(1105, "HY000", "unsigned tinyint is not supported on elasticsearch")
		}
		if hasLen && length == 1 {
			return map[string]any{"type": "boolean"}, nil
		}
		return map[string]any{"type": "byte"}, nil
	case "BOOL", "BOOLEAN":
		return map[string]any{"type": "boolean"}, nil
	case "DOUBLE", "DOUBLE PRECISION":
		return map[string]any{"type": "double"}, nil
	case "FLOAT":
		return map[string]any{"type": "float"}, nil
	case "DATETIME", "TIMESTAMP":
		if hasLen && length >= 4 {
			return map[string]any{"type": "date_nanos"}, nil
		}
		return map[string]any{"type": "date"}, nil
	case "DATE":
		return map[string]any{"type": "date"}, nil
	case "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "BINARY", "VARBINARY":
		return map[string]any{"type": "binary"}, nil
	case "JSON":
		return map[string]any{"type": "object"}, nil
	default:
		return nil, newErr(1105, "HY000", "column type '%s' is not supported on elasticsearch", strings.ToLower(base))
	}
}

// parseESColAttrs 消费列定义中类型之后的属性：NULL、NOT NULL、DEFAULT、COMMENT。
// COMMENT 为 'es type: T' 时用 T 覆盖字段类型（SHOW CREATE TABLE 的往返）；varchar 的 ignore_above 仍保留。
// PRIMARY KEY、UNIQUE、REFERENCES 等返回 1105。
func parseESColAttrs(p *parser, field map[string]any) error {
	for {
		switch strings.ToUpper(p.peek().text) {
		case "NULL":
			p.next()
		case "NOT":
			p.next()
			if !p.kw("NULL") {
				return syntaxErr(p.peek().text)
			}
		case "DEFAULT":
			p.next()
			if _, err := insertLiteral(p); err != nil {
				return err
			}
		case "COMMENT":
			p.next()
			t := p.next()
			if t.kind != 's' {
				return syntaxErr(t.text)
			}
			if esType, ok := strings.CutPrefix(t.text, "es type: "); ok {
				esType = strings.TrimSpace(esType)
				if esType == "" || strings.ContainsAny(esType, " \t\r\n") {
					return newErr(1105, "HY000", "invalid es type in COMMENT '%s'", t.text)
				}
				ignore, hasIgnore := field["ignore_above"]
				for k := range field {
					delete(field, k)
				}
				field["type"] = esType
				if hasIgnore && (esType == "keyword" || esType == "wildcard" || esType == "constant_keyword") {
					field["ignore_above"] = ignore
				}
			}
		case "PRIMARY", "UNIQUE", "KEY", "INDEX", "REFERENCES", "CHECK", "CONSTRAINT",
			"AUTO_INCREMENT", "COLLATE", "CHARACTER":
			return newErr(1105, "HY000", "column constraint '%s' is not supported on elasticsearch", strings.ToUpper(p.peek().text))
		default:
			return nil
		}
	}
}

// parseESColDef 读取一列：name type [属性...]。
func parseESColDef(p *parser) (esColDef, error) {
	name, err := parseColumnName(p)
	if err != nil {
		return esColDef{}, err
	}
	if name == "_id" {
		return esColDef{}, newErr(1105, "HY000", "column '_id' cannot be created")
	}
	for _, part := range strings.Split(name, ".") {
		if strings.HasPrefix(part, "$") || strings.ContainsRune(part, 0) {
			return esColDef{}, newErr(1105, "HY000", "invalid field name '%s'", name)
		}
	}
	field, err := parseESColType(p)
	if err != nil {
		return esColDef{}, err
	}
	if err := parseESColAttrs(p, field); err != nil {
		return esColDef{}, err
	}
	return esColDef{name: name, field: field}, nil
}

// parseESColList 读取 (col def, ...)，至少一列；表级 PRIMARY KEY / UNIQUE / KEY / INDEX / CONSTRAINT / FOREIGN / CHECK 不支持。
func parseESColList(p *parser) ([]esColDef, error) {
	if !p.sym("(") {
		return nil, syntaxErr(p.peek().text)
	}
	var cols []esColDef
	seen := map[string]bool{}
	for {
		t := p.peek()
		if t.kind == 'w' {
			switch strings.ToUpper(t.text) {
			case "PRIMARY", "UNIQUE", "KEY", "INDEX", "CONSTRAINT", "FOREIGN", "CHECK", "FULLTEXT", "SPATIAL":
				return nil, newErr(1105, "HY000", "table constraint '%s' is not supported on elasticsearch", strings.ToUpper(t.text))
			}
		}
		col, err := parseESColDef(p)
		if err != nil {
			return nil, err
		}
		if seen[col.name] {
			return nil, newErr(1060, "42S21", "Duplicate column name '%s'", col.name)
		}
		seen[col.name] = true
		cols = append(cols, col)
		if p.sym(")") {
			break
		}
		if !p.sym(",") {
			return nil, syntaxErr(p.peek().text)
		}
		if p.sym(")") {
			return nil, syntaxErr(")")
		}
	}
	if len(cols) == 0 {
		return nil, newErr(1105, "HY000", "CREATE TABLE requires at least one column")
	}
	return cols, nil
}

// parseESTableOptions 消费建表语句末尾的 ENGINE / CHARSET / COLLATE / COMMENT，与 SHOW CREATE TABLE 输出兼容。
func parseESTableOptions(p *parser) error {
	optIdent := func() error {
		p.sym("=")
		t := p.next()
		if t.kind != 'w' && t.kind != 'i' && t.kind != 's' {
			return syntaxErr(t.text)
		}
		return nil
	}
	charset := func() error {
		if strings.EqualFold(p.toks[p.pos-1].text, "CHARACTER") && !p.kw("SET") {
			return syntaxErr(p.peek().text)
		}
		return optIdent()
	}
	for !p.done() {
		t := p.peek()
		if t.kind != 'w' {
			return syntaxErr(t.text)
		}
		switch strings.ToUpper(t.text) {
		case "ENGINE":
			p.next()
			if err := optIdent(); err != nil {
				return err
			}
		case "DEFAULT":
			p.next()
			switch strings.ToUpper(p.peek().text) {
			case "CHARSET", "CHARACTER":
				p.next()
				if err := charset(); err != nil {
					return err
				}
			case "COLLATE":
				p.next()
				if err := optIdent(); err != nil {
					return err
				}
			default:
				return syntaxErr(p.peek().text)
			}
		case "CHARSET", "CHARACTER":
			p.next()
			if err := charset(); err != nil {
				return err
			}
		case "COLLATE":
			p.next()
			if err := optIdent(); err != nil {
				return err
			}
		case "COMMENT":
			p.next()
			p.sym("=")
			s := p.next()
			if s.kind != 's' {
				return syntaxErr(s.text)
			}
		default:
			return syntaxErr(t.text)
		}
	}
	return nil
}

// esMappingProps 把扁平列名（含 a.b）建成 es mappings.properties；路径冲突时返回错误。
func esMappingProps(cols []esColDef) (map[string]any, error) {
	props := map[string]any{}
	for _, col := range cols {
		if err := esPutField(props, col.name, col.field); err != nil {
			return nil, err
		}
	}
	return props, nil
}

// esPutField 在 properties 中写入 path；中间段建为 object.properties，与叶子或其它路径冲突时失败。
func esPutField(props map[string]any, path string, field map[string]any) error {
	parts := strings.Split(path, ".")
	m := props
	for _, part := range parts[:len(parts)-1] {
		next, ok := m[part]
		if !ok {
			subProps := map[string]any{}
			m[part] = map[string]any{"properties": subProps}
			m = subProps
			continue
		}
		sub, ok := next.(map[string]any)
		if !ok {
			return newErr(1105, "HY000", "column '%s' conflicts with another column", path)
		}
		typ, hasType := sub["type"].(string)
		if hasType && typ != "object" && typ != "nested" {
			return newErr(1105, "HY000", "column '%s' conflicts with another column", path)
		}
		child, ok := sub["properties"].(map[string]any)
		if !ok {
			child = map[string]any{}
			sub["properties"] = child
			if !hasType {
				sub["type"] = "object"
			}
		}
		m = child
	}
	last := parts[len(parts)-1]
	if _, ok := m[last]; ok {
		return newErr(1105, "HY000", "column '%s' conflicts with another column", path)
	}
	m[last] = field
	return nil
}
