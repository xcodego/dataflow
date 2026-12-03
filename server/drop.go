package server

import "strings"

// dropStmt 是解析后的 DROP TABLE：表名与是否带 IF EXISTS。
type dropStmt struct {
	table    string
	ifExists bool
}

// parseDropTable 解析 DROP 的剩余部分（DROP 已被读取）：
//
//	DROP TABLE [IF EXISTS] [db.]table
//
// 只支持单表；不支持 TEMPORARY、多表、CASCADE、RESTRICT。其它 DROP（DATABASE、USER、INDEX 等）返回 1105，
// DATABASE / USER 由网关处理，不会走到这里。
func parseDropTable(p *parser) (*dropStmt, error) {
	if !p.kw("TABLE") {
		return nil, newErr(1105, "HY000", "only DROP TABLE is supported")
	}
	ifExists := false
	if p.kw("IF") {
		if !p.kw("EXISTS") {
			return nil, syntaxErr(p.peek().text)
		}
		ifExists = true
	}
	table, err := esIndexName(p)
	if err != nil {
		return nil, err
	}
	if p.sym(",") {
		return nil, newErr(1105, "HY000", "DROP TABLE supports only one table")
	}
	if !p.done() {
		t := p.peek()
		if t.kind == 'w' && (strings.EqualFold(t.text, "CASCADE") || strings.EqualFold(t.text, "RESTRICT") ||
			strings.EqualFold(t.text, "TEMPORARY")) {
			return nil, newErr(1105, "HY000", "DROP TABLE options are not supported")
		}
		return nil, syntaxErr(t.text)
	}
	return &dropStmt{table: table, ifExists: ifExists}, nil
}
