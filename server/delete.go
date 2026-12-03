package server

// parseDelete 解析 DELETE 的剩余部分（DELETE 已被读取），并消费 WHERE 关键字；条件由调用方解析（见 mongoWhere、esWhere）：
//
//	DELETE FROM [db.]table WHERE cond
//
// 必须带 WHERE（1105），不支持 LIMIT、ORDER BY、多表删除，与 sqlguard 对 SQL 的要求一致，避免误删整个集合或索引。
func parseDelete(p *parser) (table string, err error) {
	if !p.kw("FROM") {
		return "", syntaxErr(p.peek().text)
	}
	table, err = esIndexName(p)
	if err != nil {
		return "", err
	}
	if !p.kw("WHERE") {
		if !p.done() {
			return "", syntaxErr(p.peek().text)
		}
		return "", newErr(1105, "HY000", "DELETE must have a WHERE clause")
	}
	return table, nil
}
