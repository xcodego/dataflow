package server

// updateStmt 是解析后的 UPDATE 的 SET 部分：表名、被设置的列（按语句中的顺序）与对应的值，值的规则同 INSERT（见 insertLiteral）。
type updateStmt struct {
	table string
	cols  []string
	vals  []any
}

// parseUpdate 解析 UPDATE 的剩余部分（UPDATE 已被读取），并消费 WHERE 关键字；条件由调用方解析（见 mongoWhere、esWhere）：
//
//	UPDATE [db.]table SET col = v[, col = v ...] WHERE cond
//
// 列名的写法与 INSERT 相同（见 parseColumnName），值只能是字面量。_id 不能更新（1105），同一列只能设置一次（1110），
// 必须带 WHERE（1105），不支持 LIMIT、ORDER BY，与 sqlguard 对 SQL 的要求一致，避免误更新整个集合或索引。
func parseUpdate(p *parser) (*updateStmt, error) {
	table, err := esIndexName(p)
	if err != nil {
		return nil, err
	}
	if !p.kw("SET") {
		return nil, syntaxErr(p.peek().text)
	}
	st := &updateStmt{table: table}
	seen := map[string]bool{}
	for {
		name, err := parseColumnName(p)
		if err != nil {
			return nil, err
		}
		if !p.sym("=") {
			return nil, syntaxErr(p.peek().text)
		}
		v, err := insertLiteral(p)
		if err != nil {
			return nil, err
		}
		if name == "_id" {
			return nil, newErr(1105, "HY000", "column '_id' cannot be updated")
		}
		if seen[name] {
			return nil, newErr(1110, "42000", "Column '%s' specified twice", name)
		}
		seen[name] = true
		st.cols = append(st.cols, name)
		st.vals = append(st.vals, v)
		if !p.sym(",") {
			break
		}
	}
	if !p.kw("WHERE") {
		if !p.done() {
			return nil, syntaxErr(p.peek().text)
		}
		return nil, newErr(1105, "HY000", "UPDATE must have a WHERE clause")
	}
	return st, nil
}
