package server

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

// WHERE 条件分两部分处理：
//   - 形如「字段 运算符 字面量」的条件转成 es 的 query DSL，由 es 执行。字段可以是 JSON 取值
//     （JSON_EXTRACT(f, '$.a.b')、f->>'$.a.b'，路径只含键），它们对应 es 中 object 的子字段 f.a.b；
//   - 其它条件（表达式、函数、无法对应到字段的 JSON 取值等）es 无法执行，保留为 esResid，
//     取回 es 的结果后在网关逐行求值。

// errNotSimple 表示条件不是可以直接转成 es 查询的形式，改为在网关求值。
var errNotSimple = errors.New("not a simple condition")

// esCond 是解析后的条件。q 是下推给 es 的查询（nil 表示没有）；resid 是需要在网关求值的条件，彼此是 AND 关系。
type esCond struct {
	q     map[string]any
	resid []esResid
}

// esResid 是在网关求值的条件：一段完整的表达式，refs 是用到的字段。
type esResid struct {
	toks []token
	refs []string
}

// esWhere 把 WHERE 条件解析为 esCond。
type esWhere struct {
	c    *conn
	ctx  context.Context
	p    *parser
	list []esColumn
	cols map[string]esColumn
}

// esContinue 跟在完整条件后面时，说明条件只是更大表达式的一部分。
var esContinue = map[string]bool{"IS": true, "IN": true, "LIKE": true, "BETWEEN": true, "NOT": true,
	"DIV": true, "MOD": true, "REGEXP": true, "RLIKE": true}

// esResolve 按字段名查找列。flattened 字段下的任意键（如 labels.env）都当作 keyword。
func esResolve(cols map[string]esColumn, name string) (esColumn, bool) {
	if col, ok := cols[name]; ok {
		return col, true
	}
	for i := 0; i < len(name); i++ {
		if name[i] == '.' && cols[name[:i]].esType == "flattened" {
			return esColumn{name: name, typ: "text", esType: "keyword"}, true
		}
	}
	return esColumn{}, false
}

// esRefCol 返回表达式解析用的列回调：校验字段存在，并记录用到的字段。LIMIT 等关键字不是列名。
func esRefCol(list []esColumn, cols map[string]esColumn, place string, refs *[]string) func(string) (sqlVal, error) {
	return func(name string) (sqlVal, error) {
		switch strings.ToUpper(name) {
		case "LIMIT", "ORDER", "GROUP", "HAVING", "UNION", "FROM", "WHERE", "SELECT", "JOIN":
			return nullVal(), syntaxErr(name)
		}
		if !esHasField(list, cols, name) {
			return nullVal(), esUnknownColumn(name, place)
		}
		*refs = append(*refs, name)
		return nullVal(), nil
	}
}

// esJSONName 把 JSON 路径转为字段名：base 加上路径中的键。路径含下标或通配符时不能转换。
func esJSONName(base, path string) (string, bool) {
	steps, wild, ok := parseJSONPath(path)
	if !ok || wild {
		return "", false
	}
	name := base
	for _, st := range steps {
		if st.kind != 'k' {
			return "", false
		}
		name += "." + st.key
	}
	return name, true
}

// esJSONPath 识别可以转成字段名的 JSON 取值：
//
//	JSON_EXTRACT(f, '$.a.b')、JSON_VALUE(f, '$.a.b')、JSON_UNQUOTE(以上或 ->)、f -> '$.a.b'、f ->> '$.a.b'
//
// 不匹配时不消费 token。
func esJSONPath(p *parser) (string, bool) {
	start := p.pos
	name, ok := jsonPathExpr(p)
	if !ok {
		p.pos = start
	}
	return name, ok
}

func jsonPathExpr(p *parser) (string, bool) {
	switch {
	case p.kw("JSON_UNQUOTE"):
		if !p.sym("(") {
			return "", false
		}
		name, ok := jsonPathExpr(p)
		return name, ok && p.sym(")")
	case p.kw("JSON_EXTRACT", "JSON_VALUE"):
		if !p.sym("(") {
			return "", false
		}
		base, err := esFieldName(p)
		if err != nil || !p.sym(",") {
			return "", false
		}
		path := p.next()
		if path.kind != 's' || !p.sym(")") {
			return "", false
		}
		return esJSONName(base, path.text)
	}
	base, err := esFieldName(p)
	if err != nil || !p.sym("-") || !p.sym(">") {
		return "", false
	}
	p.sym(">")
	path := p.next()
	if path.kind != 's' {
		return "", false
	}
	return esJSONName(base, path.text)
}

// esPathName 读取字段名或可以转成字段名的 JSON 取值。不匹配时不消费 token；字段名后面是 ( 时是函数调用，不匹配。
func esPathName(p *parser) (string, bool) {
	if name, ok := esJSONPath(p); ok {
		return name, true
	}
	start := p.pos
	if isIdentToken(p.peek()) {
		name, err := esFieldName(p)
		if t := p.peek(); err == nil && !(t.kind == 'y' && t.text == "(") {
			return name, true
		}
	}
	p.pos = start
	return "", false
}

// residual 把 [start, end) 范围内的 token 作为需要在网关求值的条件。
func (w *esWhere) residual(start, end int) (esCond, error) {
	toks := w.p.toks[start:end]
	for _, t := range toks {
		if t.kind == 'w' && strings.EqualFold(t.text, "MATCH") {
			return esCond{}, newErr(1105, "HY000", "MATCH cannot be combined with conditions that elasticsearch cannot evaluate (OR, NOT, expressions)")
		}
	}
	var refs []string
	e := &exprParser{c: w.c, ctx: w.ctx, p: &parser{toks: toks}, col: esRefCol(w.list, w.cols, "where clause", &refs)}
	if _, err := e.expr(); err != nil {
		return esCond{}, err
	}
	if !e.p.done() {
		return esCond{}, syntaxErr(e.p.peek().text)
	}
	return esCond{resid: []esResid{{toks, refs}}}, nil
}

// or 解析 OR 连接的条件。OR 的任一分支需要在网关求值时，整个 OR 都在网关求值（es 无法只取并集的一部分）。
func (w *esWhere) or() (esCond, error) {
	start := w.p.pos
	first, err := w.and()
	if err != nil {
		return esCond{}, err
	}
	conds := []esCond{first}
	for w.p.kw("OR") {
		c, err := w.and()
		if err != nil {
			return esCond{}, err
		}
		conds = append(conds, c)
	}
	if len(conds) == 1 {
		return first, nil
	}
	should := make([]any, 0, len(conds))
	for _, c := range conds {
		if len(c.resid) > 0 {
			return w.residual(start, w.p.pos)
		}
		should = append(should, c.q)
	}
	return esCond{q: map[string]any{"bool": map[string]any{"should": should, "minimum_should_match": 1}}}, nil
}

// and 解析 AND 连接的条件：可下推的合并为一个 es 查询，其余分别保留在网关求值。
func (w *esWhere) and() (esCond, error) {
	first, err := w.not()
	if err != nil {
		return esCond{}, err
	}
	conds := []esCond{first}
	for w.p.kw("AND") {
		c, err := w.not()
		if err != nil {
			return esCond{}, err
		}
		conds = append(conds, c)
	}
	if len(conds) == 1 {
		return first, nil
	}
	var out esCond
	var qs []any
	for _, c := range conds {
		if c.q != nil {
			qs = append(qs, c.q)
		}
		out.resid = append(out.resid, c.resid...)
	}
	switch len(qs) {
	case 0:
	case 1:
		out.q = qs[0].(map[string]any)
	default:
		out.q = map[string]any{"bool": map[string]any{"filter": qs}}
	}
	return out, nil
}

func esNot(q map[string]any) map[string]any {
	return map[string]any{"bool": map[string]any{"must_not": []any{q}}}
}

func (w *esWhere) not() (esCond, error) {
	start := w.p.pos
	if !w.p.kw("NOT") {
		return w.predicate()
	}
	x, err := w.not()
	if err != nil {
		return esCond{}, err
	}
	if len(x.resid) > 0 {
		return w.residual(start, w.p.pos)
	}
	return esCond{q: esNot(x.q)}, nil
}

// predicate 解析括号或一个比较条件。能转成 es 查询的下推，否则作为表达式在网关求值。
func (w *esWhere) predicate() (esCond, error) {
	p := w.p
	start := p.pos
	if p.sym("(") {
		c, err := w.or()
		var me *mysqlError
		if err != nil && !(errors.As(err, &me) && me.code == 1064) {
			return esCond{}, err
		}
		if err == nil && p.sym(")") && !w.continues() {
			return c, nil
		}
		// 括号也可能是表达式的一部分，如 (n + 1) > 2；重新按表达式解析，真正的语法错误由它报告
		p.pos = start
	} else {
		c, ok, err := w.simple()
		if err != nil || ok {
			return c, err
		}
	}
	// 先试解析一遍确定条件的范围，再作为表达式记录
	var refs []string
	e := &exprParser{c: w.c, ctx: w.ctx, p: p, col: esRefCol(w.list, w.cols, "where clause", &refs)}
	if _, err := e.predicate(); err != nil {
		return esCond{}, err
	}
	return w.residual(start, p.pos)
}

// continues 判断下一个 token 是否是运算符：是则刚解析的部分只是更大表达式的一部分。
func (w *esWhere) continues() bool {
	t := w.p.peek()
	return t.kind == 'y' && t.text != ")" || t.kind == 'w' && esContinue[strings.ToUpper(t.text)]
}

// simple 尝试把条件转成 es 查询。不是可下推的形式时返回 false，且不消费 token。
func (w *esWhere) simple() (esCond, bool, error) {
	p := w.p
	start := p.pos
	q, err := w.simpleQuery()
	if err == nil && w.continues() {
		// 后面还有运算符（如 n = 1 + 2 中的 +），整体是更大的表达式
		err = errNotSimple
	}
	if err == nil {
		return esCond{q: q}, true, nil
	}
	p.pos = start
	if errors.Is(err, errNotSimple) {
		return esCond{}, false, nil
	}
	return esCond{}, false, err
}

// simpleQuery 解析「字段 运算符 字面量」形式的条件，以及 JSON_CONTAINS_PATH、JSON_CONTAINS。
// 不是这些形式时返回 errNotSimple。
func (w *esWhere) simpleQuery() (map[string]any, error) {
	p := w.p
	start := p.pos
	if q, ok := w.jsonPredicate(); ok {
		return q, nil
	}
	p.pos = start
	name, ok := esPathName(p)
	if !ok {
		return nil, errNotSimple
	}
	col, ok := esResolve(w.cols, name)
	if !ok {
		return nil, errNotSimple
	}

	if p.kw("IS") {
		neg := p.kw("NOT")
		if !p.kw("NULL") {
			return nil, errNotSimple
		}
		q := map[string]any{"exists": map[string]any{"field": name}}
		if neg {
			return q, nil
		}
		return esNot(q), nil
	}

	op := ""
	switch {
	case p.sym("="):
		op = "="
	case p.sym("!"):
		if !p.sym("=") {
			return nil, errNotSimple
		}
		op = "!="
	case p.sym("<"):
		switch {
		case p.sym("="):
			op = "<="
		case p.sym(">"):
			op = "!="
		default:
			op = "<"
		}
	case p.sym(">"):
		op = ">"
		if p.sym("=") {
			op = ">="
		}
	}
	if op != "" {
		v, err := w.value(col)
		if err != nil {
			return nil, err
		}
		switch op {
		case "=":
			return esTerm(col, v), nil
		case "!=":
			return esNot(esTerm(col, v)), nil
		}
		key := map[string]string{"<": "lt", "<=": "lte", ">": "gt", ">=": "gte"}[op]
		return map[string]any{"range": map[string]any{name: map[string]any{key: v}}}, nil
	}

	neg := p.kw("NOT")
	var q map[string]any
	switch {
	case p.kw("IN"):
		if !p.sym("(") {
			return nil, errNotSimple
		}
		var vals []any
		for {
			v, err := w.value(col)
			if err != nil {
				return nil, err
			}
			vals = append(vals, v)
			if !p.sym(",") {
				break
			}
		}
		if !p.sym(")") {
			return nil, errNotSimple
		}
		if esIsText(col) {
			should := make([]any, len(vals))
			for i, v := range vals {
				should[i] = esTerm(col, v)
			}
			q = map[string]any{"bool": map[string]any{"should": should, "minimum_should_match": 1}}
		} else {
			q = map[string]any{"terms": map[string]any{name: vals}}
		}
	case p.kw("BETWEEN"):
		lo, err := w.value(col)
		if err != nil {
			return nil, err
		}
		if !p.kw("AND") {
			return nil, errNotSimple
		}
		hi, err := w.value(col)
		if err != nil {
			return nil, err
		}
		q = map[string]any{"range": map[string]any{name: map[string]any{"gte": lo, "lte": hi}}}
	case p.kw("LIKE"):
		// text 字段是分词的，LIKE 匹配的是词项而不是整个字段值，应使用 MATCH
		if esIsText(col) {
			return nil, newErr(1105, "HY000", "LIKE is not supported on text field '%s', use MATCH", name)
		}
		t := p.next()
		if t.kind != 's' {
			return nil, errNotSimple
		}
		q = map[string]any{"wildcard": map[string]any{name: map[string]any{"value": esWildcard(t.text)}}}
	case p.kw("MATCH"):
		// 全文检索：文本按字段的分词器切分后匹配，与 es 的 match 查询一致（默认任一词命中即可）
		t := p.next()
		if t.kind != 's' {
			return nil, syntaxErr(t.text)
		}
		q = map[string]any{"match": map[string]any{name: t.text}}
	default:
		return nil, errNotSimple
	}
	if neg {
		return esNot(q), nil
	}
	return q, nil
}

// jsonPredicate 把 JSON_CONTAINS_PATH(f, 'one'|'all', '$.a', ...) 转为 exists 查询，
// JSON_CONTAINS(f, '标量', ['$.a']) 转为精确匹配（数组字段匹配任一元素）。路径只能含键，且字段必须存在。
// 不能转换时返回 false，由调用方恢复 token 位置。
func (w *esWhere) jsonPredicate() (map[string]any, bool) {
	p := w.p
	switch {
	case p.kw("JSON_CONTAINS_PATH"):
		if !p.sym("(") {
			return nil, false
		}
		base, err := esFieldName(p)
		if err != nil || !p.sym(",") {
			return nil, false
		}
		mode := p.next()
		if mode.kind != 's' || !p.sym(",") {
			return nil, false
		}
		var qs []any
		for {
			t := p.next()
			name, ok := esJSONName(base, t.text)
			if t.kind != 's' || !ok || !esHasField(w.list, w.cols, name) {
				return nil, false
			}
			qs = append(qs, map[string]any{"exists": map[string]any{"field": name}})
			if !p.sym(",") {
				break
			}
		}
		if !p.sym(")") {
			return nil, false
		}
		switch {
		case len(qs) == 1:
			return qs[0].(map[string]any), true
		case strings.EqualFold(mode.text, "one"):
			return map[string]any{"bool": map[string]any{"should": qs, "minimum_should_match": 1}}, true
		case strings.EqualFold(mode.text, "all"):
			return map[string]any{"bool": map[string]any{"filter": qs}}, true
		}
	case p.kw("JSON_CONTAINS"):
		if !p.sym("(") {
			return nil, false
		}
		name, err := esFieldName(p)
		if err != nil || !p.sym(",") {
			return nil, false
		}
		cand := p.next()
		if cand.kind != 's' {
			return nil, false
		}
		if p.sym(",") {
			path := p.next()
			var ok bool
			if path.kind != 's' {
				return nil, false
			}
			if name, ok = esJSONName(name, path.text); !ok {
				return nil, false
			}
		}
		if !p.sym(")") {
			return nil, false
		}
		col, ok := esResolve(w.cols, name)
		doc, valid := parseJSON(cand.text)
		if !ok || !valid {
			return nil, false
		}
		switch doc.(type) {
		case string, json.Number, bool:
			return esTerm(col, doc), true
		}
	}
	return nil, false
}

// value 读取比较的字面量：字符串、数字（可带正负号）或 TRUE、FALSE；其它（列、表达式、NULL）返回 errNotSimple。
func (w *esWhere) value(col esColumn) (any, error) {
	p := w.p
	t := p.next()
	neg := false
	if t.kind == 'y' && (t.text == "-" || t.text == "+") {
		neg = t.text == "-"
		if t = p.next(); t.kind != 'n' {
			return nil, errNotSimple
		}
	}
	var v any
	switch {
	case t.kind == 's':
		s := t.text
		// MySQL 的日期时间写作 2024-01-02 03:04:05，es 默认要求 T 分隔；两者都按 UTC 解释
		if (col.esType == "date" || col.esType == "date_nanos") && len(s) > 10 && s[10] == ' ' {
			s = s[:10] + "T" + s[11:]
		}
		v = s
	case t.kind == 'n':
		s := t.text
		if neg {
			s = "-" + s
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			v = n
		} else if n, err := strconv.ParseUint(s, 10, 64); err == nil {
			v = n
		} else if f, err := strconv.ParseFloat(s, 64); err == nil {
			v = f
		} else {
			return nil, errNotSimple
		}
	case t.kind == 'w' && strings.EqualFold(t.text, "TRUE"):
		v = true
	case t.kind == 'w' && strings.EqualFold(t.text, "FALSE"):
		v = false
	default:
		return nil, errNotSimple
	}
	if n, ok := v.(int64); ok && col.esType == "boolean" {
		v = n != 0
	}
	return v, nil
}

func esIsText(col esColumn) bool {
	return col.esType == "text" || col.esType == "match_only_text" || col.esType == "search_as_you_type"
}

// esTerm 是 field = value：text 字段是分词的，用 match_phrase；其余用精确匹配 term。
func esTerm(col esColumn, v any) map[string]any {
	if esIsText(col) {
		return map[string]any{"match_phrase": map[string]any{col.name: v}}
	}
	return map[string]any{"term": map[string]any{col.name: v}}
}

// esWildcard 把 LIKE 模式转为 es 的 wildcard：% 为 *，_ 为 ?，\ 转义；模式中原有的 * ? \ 当作普通字符。
func esWildcard(pattern string) string {
	var b strings.Builder
	lit := func(c rune) {
		if c == '*' || c == '?' || c == '\\' {
			b.WriteByte('\\')
		}
		b.WriteRune(c)
	}
	rs := []rune(pattern)
	for i := 0; i < len(rs); i++ {
		switch c := rs[i]; {
		case c == '%':
			b.WriteByte('*')
		case c == '_':
			b.WriteByte('?')
		case c == '\\' && i+1 < len(rs):
			i++
			lit(rs[i])
		default:
			lit(c)
		}
	}
	return b.String()
}

// esOrderKey 是 ORDER BY 的一项。field 非空时可以交给 es 排序（字段或可转成字段的 JSON 取值）；
// 否则需要取回结果后在网关按表达式排序。
type esOrderKey struct {
	field string
	toks  []token
	refs  []string
	desc  bool
}

// orderKey 读取 ORDER BY 的一项：表达式及可选的 ASC、DESC。
func (w *esWhere) orderKey() (esOrderKey, error) {
	p := w.p
	start := p.pos
	var refs []string
	e := &exprParser{c: w.c, ctx: w.ctx, p: p, col: esRefCol(w.list, w.cols, "order clause", &refs)}
	if _, err := e.expr(); err != nil {
		return esOrderKey{}, err
	}
	key := esOrderKey{toks: p.toks[start:p.pos], refs: refs}
	sp := &parser{toks: key.toks}
	if name, ok := esPathName(sp); ok && sp.done() {
		if _, ok := esResolve(w.cols, name); ok {
			key.field = name
		}
	}
	if key.desc = p.kw("DESC"); !key.desc {
		p.kw("ASC")
	}
	return key, nil
}
