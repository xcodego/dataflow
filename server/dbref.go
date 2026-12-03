package server

import "strings"

// tableKeywords 之后的第一个标识符是表名，表名可以带库名（db.table）。
var tableKeywords = map[string]bool{
	"FROM": true, "JOIN": true, "UPDATE": true, "INTO": true, "TABLE": true,
	"TO": true, "EXISTS": true, "REFERENCES": true,
	"DESC": true, "DESCRIBE": true, "EXPLAIN": true,
}

// clauseKeywords 记录当前子句，用于判断逗号之后是否还是表名（如 FROM a, db.b）。
var clauseKeywords = map[string]bool{
	"SELECT": true, "FROM": true, "UPDATE": true, "DELETE": true, "WHERE": true,
	"GROUP": true, "HAVING": true, "ORDER": true, "LIMIT": true, "SET": true,
	"UNION": true, "INTO": true, "VALUES": true,
}

// tableClauses 中的子句里，逗号之后是表名。
var tableClauses = map[string]bool{"FROM": true, "UPDATE": true, "DELETE": true}

// dbQualifiers 返回语句中表名的库名限定（db.table 中的 db）在 toks 中的下标，按出现顺序，每次出现都返回。
// 只看表名所在的位置，列引用（如 t.id）不算，因此不会把别名误当成库名。
// 括号内的子查询同样适用。toks 为已通过 tokenize 的语句。
func dbQualifiers(toks []token) []int {
	var out []int
	clauses := []string{""} // 每层括号的当前子句
	expect := false         // 下一个 token 是表名的开头
	for i, t := range toks {
		if expect && isIdentToken(t) && i+2 < len(toks) &&
			toks[i+1].kind == 'y' && toks[i+1].text == "." && isIdentToken(toks[i+2]) {
			out = append(out, i)
		}
		expect = false
		switch {
		case t.kind == 'y' && t.text == "(":
			clauses = append(clauses, "")
		case t.kind == 'y' && t.text == ")":
			if len(clauses) > 1 {
				clauses = clauses[:len(clauses)-1]
			}
		case t.kind == 'y' && t.text == ",":
			expect = tableClauses[clauses[len(clauses)-1]]
		case t.kind == 'w':
			k := strings.ToUpper(t.text)
			expect = tableKeywords[k]
			if clauseKeywords[k] {
				clauses[len(clauses)-1] = k
			}
		}
	}
	return out
}

// distinctDBs 返回 idx 指向的库名限定中，大小写不敏感去重后的第一次出现。
func distinctDBs(toks []token, idx []int) []token {
	var out []token
	seen := map[string]bool{}
	for _, i := range idx {
		if key := strings.ToLower(toks[i].text); !seen[key] {
			seen[key] = true
			out = append(out, toks[i])
		}
	}
	return out
}

// rewriteDBQualifiers 把 idx 指向的库名限定替换为 schema，其余文本保持不变。
// pgQuote 为 false 时用 MySQL 反引号，为 true 时用 PostgreSQL 双引号（rw）。
// spans 是 text 的 token 位置，idx 按升序。
func rewriteDBQualifiers(text string, spans []tokenSpan, idx []int, schema string, pgQuote bool) string {
	var quoted string
	if pgQuote {
		quoted = `"` + strings.ReplaceAll(schema, `"`, `""`) + `"`
	} else {
		quoted = "`" + strings.ReplaceAll(schema, "`", "``") + "`"
	}
	var b strings.Builder
	last := 0
	for _, i := range idx {
		b.WriteString(text[last:spans[i].start])
		b.WriteString(quoted)
		last = spans[i].end
	}
	b.WriteString(text[last:])
	return b.String()
}

// isIdentToken 判断是否为标识符：裸标识符（含关键字）或反引号标识符。
func isIdentToken(t token) bool {
	return t.kind == 'w' || t.kind == 'i'
}

// isSQLStmt 判断语句是否以 SQL 语句关键字开头（sqlStmts 中的类型）。
func isSQLStmt(toks []token) bool {
	if len(toks) == 0 || toks[0].kind != 'w' {
		return false
	}
	_, ok := sqlStmts[strings.ToUpper(toks[0].text)]
	return ok
}
