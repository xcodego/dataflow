package server

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// mongo 的 WHERE 与 es 的处理方式相同（见 es_where.go），分两部分：
//   - 形如「字段 运算符 字面量」的条件转成 mongo 的 filter，由 mongo 执行。字段可以是 JSON 取值
//     （JSON_EXTRACT(f, '$.a.b')、f->>'$.a.b'，路径只含键），它们对应文档中子文档的路径 f.a.b；
//   - 其它条件（表达式、函数、无法对应到字段的 JSON 取值等）mongo 无法执行，保留为 esResid，
//     取回 mongo 的结果后在网关逐行求值。
//
// 结果沿用 es 的 esCond（q 是 filter）与 esResid。mongo 没有 schema，字段不要求存在于采样得到的列中；
// 只有 JSON 取值要求路径存在于采样结果中，因为 JSON 文本存成字符串时（路径在文档里并不存在）只能在网关求值。

// mongoWhere 把 WHERE 条件解析为 esCond。
type mongoWhere struct {
	c      *conn
	ctx    context.Context
	p      *parser
	schema func() ([]mongoColumn, error) // 惰性采样，只在需要字段类型时才读取
}

// mongoRefCol 是表达式解析用的列回调：记录用到的字段。LIMIT 等关键字不是列名。
func mongoRefCol(refs *[]string) func(string) (sqlVal, error) {
	return func(name string) (sqlVal, error) {
		switch strings.ToUpper(name) {
		case "LIMIT", "ORDER", "GROUP", "HAVING", "UNION", "FROM", "WHERE", "SELECT", "JOIN":
			return nullVal(), syntaxErr(name)
		}
		*refs = append(*refs, name)
		return nullVal(), nil
	}
}

// mongoCheckField 拒绝以 $ 开头的路径片段：filter 中以 $ 开头的键是操作符（如 $where），聚合中 "$$" 开头是变量，
// 字段名来自用户输入，不能让它们被当作操作符。
func mongoCheckField(name string) error {
	for _, part := range strings.Split(name, ".") {
		if strings.HasPrefix(part, "$") {
			return newErr(1105, "HY000", "invalid field name '%s'", name)
		}
	}
	if strings.ContainsRune(name, 0) {
		return newErr(1105, "HY000", "invalid field name '%s'", name)
	}
	return nil
}

// mongoHasField 判断采样结果中是否有该路径：可以是叶子字段，也可以是子文档（其下有叶子字段）。
func mongoHasField(list []mongoColumn, name string) bool {
	for _, col := range list {
		if col.name == name || strings.HasPrefix(col.name, name+".") {
			return true
		}
	}
	return false
}

// hasField 判断 JSON 取值对应的路径是否存在于采样结果中，只有存在时才下推给 mongo。
func (w *mongoWhere) hasField(name string) bool {
	list, err := w.schema()
	return err == nil && mongoHasField(list, name)
}

// mongoPathName 读取字段名或可以转成字段名的 JSON 取值，viaJSON 表示是后者。不匹配时不消费 token；
// 字段名后面是 ( 时是函数调用，不匹配。
func mongoPathName(p *parser) (name string, viaJSON, ok bool) {
	if name, ok := esJSONPath(p); ok {
		return name, true, true
	}
	start := p.pos
	if isIdentToken(p.peek()) {
		name, err := esFieldName(p)
		if t := p.peek(); err == nil && !(t.kind == 'y' && t.text == "(") {
			return name, false, true
		}
	}
	p.pos = start
	return "", false, false
}

// residual 把 [start, end) 范围内的 token 作为需要在网关求值的条件。
func (w *mongoWhere) residual(start, end int) (esCond, error) {
	toks := w.p.toks[start:end]
	for _, t := range toks {
		if t.kind == 'w' && strings.EqualFold(t.text, "MATCH") {
			return esCond{}, newErr(1105, "HY000", "MATCH cannot be combined with conditions that mongodb cannot evaluate (OR, NOT, expressions)")
		}
	}
	var refs []string
	e := &exprParser{c: w.c, ctx: w.ctx, p: &parser{toks: toks}, col: mongoRefCol(&refs)}
	if _, err := e.expr(); err != nil {
		return esCond{}, err
	}
	if !e.p.done() {
		return esCond{}, syntaxErr(e.p.peek().text)
	}
	return esCond{resid: []esResid{{toks, refs}}}, nil
}

// or 解析 OR 连接的条件。OR 的任一分支需要在网关求值时，整个 OR 都在网关求值（mongo 无法只取并集的一部分）。
func (w *mongoWhere) or() (esCond, error) {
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
	return esCond{q: map[string]any{"$or": should}}, nil
}

// and 解析 AND 连接的条件：可下推的合并为一个 filter，其余分别保留在网关求值。
func (w *mongoWhere) and() (esCond, error) {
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
		out.q = map[string]any{"$and": qs}
	}
	return out, nil
}

// mongoNot 是 NOT q：$nor 只有一个条件时即取反，缺失字段的文档也会匹配。
func mongoNot(q map[string]any) map[string]any {
	return map[string]any{"$nor": []any{q}}
}

func (w *mongoWhere) not() (esCond, error) {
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
	return esCond{q: mongoNot(x.q)}, nil
}

// predicate 解析括号或一个比较条件。能转成 filter 的下推，否则作为表达式在网关求值。
func (w *mongoWhere) predicate() (esCond, error) {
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
	e := &exprParser{c: w.c, ctx: w.ctx, p: p, col: mongoRefCol(&refs)}
	if _, err := e.predicate(); err != nil {
		return esCond{}, err
	}
	return w.residual(start, p.pos)
}

// continues 判断下一个 token 是否是运算符：是则刚解析的部分只是更大表达式的一部分。
func (w *mongoWhere) continues() bool {
	t := w.p.peek()
	return t.kind == 'y' && t.text != ")" || t.kind == 'w' && esContinue[strings.ToUpper(t.text)]
}

// simple 尝试把条件转成 filter。不是可下推的形式时返回 false，且不消费 token。
func (w *mongoWhere) simple() (esCond, bool, error) {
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

// mongoEq 是 name = v。0、1 同时匹配对应的布尔值：mongo 中布尔与数字不相等，而 bool 字段在表结构里显示为 tinyint(1)，
// 用户习惯写 flag = 1。
func mongoEq(name string, v any) map[string]any {
	if alts, ok := mongoBoolAlt(v); ok {
		return map[string]any{name: map[string]any{"$in": alts}}
	}
	return map[string]any{name: v}
}

// mongoBoolAlt 返回 v 为 0、1 时需要同时匹配的值：[v, 布尔]。
func mongoBoolAlt(v any) ([]any, bool) {
	if n, ok := v.(int64); ok && (n == 0 || n == 1) {
		return []any{v, n == 1}, true
	}
	return nil, false
}

// simpleQuery 解析「字段 运算符 字面量」形式的条件，以及 JSON_CONTAINS_PATH、JSON_CONTAINS。
// 不是这些形式时返回 errNotSimple。
func (w *mongoWhere) simpleQuery() (map[string]any, error) {
	p := w.p
	start := p.pos
	if q, ok := w.jsonPredicate(); ok {
		return q, nil
	}
	p.pos = start
	name, viaJSON, ok := mongoPathName(p)
	if !ok {
		return nil, errNotSimple
	}
	if err := mongoCheckField(name); err != nil {
		return nil, err
	}
	if viaJSON && !w.hasField(name) {
		return nil, errNotSimple
	}

	if p.kw("IS") {
		neg := p.kw("NOT")
		if !p.kw("NULL") {
			return nil, errNotSimple
		}
		// {f: null} 匹配值为 null 或字段缺失的文档
		if neg {
			return map[string]any{name: map[string]any{"$ne": nil}}, nil
		}
		return map[string]any{name: nil}, nil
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
		v, err := w.value(name)
		if err != nil {
			return nil, err
		}
		switch op {
		case "=":
			return mongoEq(name, v), nil
		case "!=":
			if alts, ok := mongoBoolAlt(v); ok {
				return map[string]any{name: map[string]any{"$nin": alts}}, nil
			}
			return map[string]any{name: map[string]any{"$ne": v}}, nil
		}
		key := map[string]string{"<": "$lt", "<=": "$lte", ">": "$gt", ">=": "$gte"}[op]
		return map[string]any{name: map[string]any{key: v}}, nil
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
			v, err := w.value(name)
			if err != nil {
				return nil, err
			}
			if alts, ok := mongoBoolAlt(v); ok {
				vals = append(vals, alts...)
			} else {
				vals = append(vals, v)
			}
			if !p.sym(",") {
				break
			}
		}
		if !p.sym(")") {
			return nil, errNotSimple
		}
		if neg {
			return map[string]any{name: map[string]any{"$nin": vals}}, nil
		}
		return map[string]any{name: map[string]any{"$in": vals}}, nil
	case p.kw("BETWEEN"):
		lo, err := w.value(name)
		if err != nil {
			return nil, err
		}
		if !p.kw("AND") {
			return nil, errNotSimple
		}
		hi, err := w.value(name)
		if err != nil {
			return nil, err
		}
		q = map[string]any{name: map[string]any{"$gte": lo, "$lte": hi}}
	case p.kw("LIKE"):
		t := p.next()
		if t.kind != 's' {
			return nil, errNotSimple
		}
		q = map[string]any{name: bson.Regex{Pattern: mongoLikePattern(t.text), Options: "s"}}
	case p.kw("MATCH"):
		// 全文检索：mongo 的 $text 需要文本索引且不能指定字段，这里按空白切词，字段值包含任一词即命中（不区分大小写）
		t := p.next()
		if t.kind != 's' {
			return nil, syntaxErr(t.text)
		}
		words := strings.Fields(t.text)
		if len(words) == 0 {
			q = mongoNot(map[string]any{})
			break
		}
		for i, word := range words {
			words[i] = regexp.QuoteMeta(word)
		}
		q = map[string]any{name: bson.Regex{Pattern: strings.Join(words, "|"), Options: "i"}}
	default:
		return nil, errNotSimple
	}
	if neg {
		return mongoNot(q), nil
	}
	return q, nil
}

// mongoLikePattern 把 LIKE 模式转为正则：% 为 .*，_ 为 .，\ 转义下一个字符，其余字符按字面匹配；整体匹配，区分大小写。
func mongoLikePattern(pattern string) string {
	var b strings.Builder
	b.WriteString("^")
	rs := []rune(pattern)
	for i := 0; i < len(rs); i++ {
		switch c := rs[i]; {
		case c == '%':
			b.WriteString(".*")
		case c == '_':
			b.WriteString(".")
		case c == '\\' && i+1 < len(rs):
			i++
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	// \z 只匹配文本末尾；$ 还会匹配末尾换行符之前
	b.WriteString(`\z`)
	return b.String()
}

// jsonPredicate 把 JSON_CONTAINS_PATH(f, 'one'|'all', '$.a', ...) 转为字段非空的条件，
// JSON_CONTAINS(f, '标量', ['$.a']) 转为精确匹配（数组字段匹配任一元素）。路径只能含键，且必须存在于采样结果中。
// 不能转换时返回 false，由调用方恢复 token 位置。
func (w *mongoWhere) jsonPredicate() (map[string]any, bool) {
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
			if t.kind != 's' || !ok || mongoCheckField(name) != nil || !w.hasField(name) {
				return nil, false
			}
			qs = append(qs, map[string]any{name: map[string]any{"$ne": nil}})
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
			return map[string]any{"$or": qs}, true
		case strings.EqualFold(mode.text, "all"):
			return map[string]any{"$and": qs}, true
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
		doc, valid := parseJSON(cand.text)
		if !valid || mongoCheckField(name) != nil || !w.hasField(name) {
			return nil, false
		}
		switch x := doc.(type) {
		case string, bool:
			return map[string]any{name: x}, true
		case json.Number:
			if n, err := x.Int64(); err == nil {
				return mongoEq(name, n), true
			}
			if f, err := x.Float64(); err == nil {
				return map[string]any{name: f}, true
			}
		}
	}
	return nil, false
}

// value 读取比较的字面量：字符串、数字（可带正负号）或 TRUE、FALSE；其它（列、表达式、NULL）返回 errNotSimple。
// 字符串字面量在字段是 ObjectId、日期类型时转成对应的值，此时才需要读取字段类型。
func (w *mongoWhere) value(name string) (any, error) {
	p := w.p
	t := p.next()
	neg := false
	if t.kind == 'y' && (t.text == "-" || t.text == "+") {
		neg = t.text == "-"
		if t = p.next(); t.kind != 'n' {
			return nil, errNotSimple
		}
	}
	switch {
	case t.kind == 's':
		return w.stringValue(name, t.text)
	case t.kind == 'n':
		s := t.text
		if neg {
			s = "-" + s
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, nil
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f, nil
		}
	case t.kind == 'w' && strings.EqualFold(t.text, "TRUE"):
		return true, nil
	case t.kind == 'w' && strings.EqualFold(t.text, "FALSE"):
		return false, nil
	}
	return nil, errNotSimple
}

// stringValue 按字段类型转换字符串字面量：ObjectId 字段的 24 位十六进制串转为 ObjectId，
// 日期字段的 'YYYY-MM-DD[ HH:MM:SS[.fff]]' 按 UTC 转为日期；其余原样返回。
func (w *mongoWhere) stringValue(name, s string) (any, error) {
	var oid bson.ObjectID
	isOID := len(s) == 24
	if isOID {
		b, err := hex.DecodeString(s)
		isOID = err == nil
		copy(oid[:], b)
	}
	tm, isTime := mongoParseTime(s)
	if !isOID && !isTime {
		return s, nil
	}
	list, err := w.schema()
	if err != nil {
		return nil, err
	}
	for _, col := range list {
		if col.name != name {
			continue
		}
		switch {
		case isOID && col.bsonType == "objectId":
			return oid, nil
		case isTime && col.bsonType == "date":
			return bson.NewDateTimeFromTime(tm), nil
		}
	}
	return s, nil
}

// mongoTimeLayouts 是识别的日期字面量格式：MySQL 的 datetime 与 ISO 8601，没有时区的都按 UTC 解释。
var mongoTimeLayouts = []string{"2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", time.RFC3339Nano, "2006-01-02"}

func mongoParseTime(s string) (time.Time, bool) {
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return time.Time{}, false
	}
	for _, layout := range mongoTimeLayouts {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// orderKey 读取 ORDER BY 的一项：表达式及可选的 ASC、DESC。
func (w *mongoWhere) orderKey() (esOrderKey, error) {
	p := w.p
	start := p.pos
	var refs []string
	e := &exprParser{c: w.c, ctx: w.ctx, p: p, col: mongoRefCol(&refs)}
	if _, err := e.expr(); err != nil {
		return esOrderKey{}, err
	}
	key := esOrderKey{toks: p.toks[start:p.pos], refs: refs}
	sp := &parser{toks: key.toks}
	if name, viaJSON, ok := mongoPathName(sp); ok && sp.done() && (!viaJSON || w.hasField(name)) {
		key.field = name
	}
	if key.desc = p.kw("DESC"); !key.desc {
		p.kw("ASC")
	}
	return key, nil
}
