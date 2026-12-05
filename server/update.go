package server

import (
	"errors"
	"math"
	"strconv"
)

// updateStmt 是解析后的 UPDATE 的 SET 部分：表名、被设置的列（按语句中的顺序）与对应的值，值的规则同 INSERT（见 insertLiteral）。
type updateStmt struct {
	table string
	cols  []string
	vals  []any
}

// parseUpdate 解析 UPDATE 的剩余部分（UPDATE 已被读取），并消费 WHERE 关键字；条件与可选 LIMIT 由调用方解析（见 mongoWhere、esWhere、parseUpdateLimit）：
//
//	UPDATE [db.]table SET col = v[, col = v ...] WHERE cond [LIMIT n]
//
// 列名的写法与 INSERT 相同（见 parseColumnName），值只能是字面量。_id 不能更新（1105），同一列只能设置一次（1110），
// 必须带 WHERE（1105），不支持 ORDER BY / LIMIT m,n / OFFSET。LIMIT 是否真正限量由各引擎落实。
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

// parseUpdateLimit 在 WHERE 条件之后读取可选的 LIMIT n（仅字面量）。无 LIMIT 返回 has=false；
// 有 LIMIT 时校验 max_query_limit。不支持 LIMIT m,n / OFFSET。
func parseUpdateLimit(p *parser) (n uint64, has bool, err error) {
	if p.done() {
		return 0, false, nil
	}
	if !p.kw("LIMIT") {
		return 0, false, syntaxErr(p.peek().text)
	}
	t := p.next()
	if t.kind != 'n' {
		return 0, false, syntaxErr(t.text)
	}
	n, err = strconv.ParseUint(t.text, 10, 64)
	if errors.Is(err, strconv.ErrRange) {
		n = math.MaxUint64
	} else if err != nil {
		return 0, false, syntaxErr(t.text)
	}
	if limit := maxLimit.cur.Load(); n > uint64(limit) {
		return 0, false, newErr(1105, "HY000", "LIMIT %d exceeds the maximum allowed %d", n, limit)
	}
	if !p.done() {
		return 0, false, syntaxErr(p.peek().text)
	}
	return n, true, nil
}
