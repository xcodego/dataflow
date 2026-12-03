package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"dataflow/app"
)

// esAggs 是支持的聚合函数。
var esAggs = map[string]string{"COUNT": "value_count", "SUM": "sum", "AVG": "avg", "MIN": "min", "MAX": "max"}

// esItem 是选择列表中的一项：字段、聚合函数、表达式或 *。
type esItem struct {
	name     string // 结果列名
	field    string // 字段名；COUNT(*) 与表达式为空
	fn       string // 聚合函数名（大写），非聚合为空
	distinct bool   // COUNT(DISTINCT field)
	star     bool
	expr     []token  // 表达式的 token（非空表示表达式列），每行按 _source 求值
	refs     []string // 表达式用到的字段
}

// selectES 把 SELECT 转成 es 的 _search 请求：
//
//	SELECT * | expr [AS alias] | COUNT(*) | COUNT([DISTINCT] f) | SUM|AVG|MIN|MAX(f) [AS alias], ...
//	FROM [db.]index
//	[WHERE cond] [ORDER BY field [ASC|DESC], ...] [LIMIT n | LIMIT m, n | LIMIT n OFFSET m]
//
// expr 是普通表达式（见 exprParser），其中的列引用为字段名，每行按 _source 求值，因此不能与聚合函数混用。
// cond 支持 AND、OR、NOT、括号，以及 field 与字面量的 = != <> < <= > >=、[NOT] IN、[NOT] BETWEEN、[NOT] LIKE、[NOT] MATCH、IS [NOT] NULL。
// 不带聚合函数时必须带 LIMIT，上限与 MySQL 一致（max_query_limit、max_query_offset）；
// 也不支持 GROUP BY、JOIN、子查询等 es 没有对应语义的语法。p 已消费 SELECT。
func (c *conn) selectES(ctx context.Context, db *app.Database, p *parser) error {
	if p.kw("DISTINCT") {
		return errESUnsupported("DISTINCT")
	}
	var items []esItem
	for {
		it, err := c.esSelectItem(ctx, p)
		if err != nil {
			return err
		}
		items = append(items, it)
		if !p.sym(",") {
			break
		}
	}
	if !p.kw("FROM") {
		return syntaxErr(p.peek().text)
	}
	index, err := esIndexName(p)
	if err != nil {
		return err
	}
	aggregate := items[0].fn != ""
	for _, it := range items {
		if (it.fn != "") != aggregate {
			return newErr(1140, "42000", "Mixing of aggregated and non-aggregated columns is not supported on elasticsearch")
		}
	}
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	list, err := esColumns(ctx, db, index)
	if err != nil {
		return err
	}
	cols := make(map[string]esColumn, len(list))
	for _, col := range list {
		cols[col.name] = col
	}

	// 校验字段并展开 *。普通字段可以是 object 的路径（如 user），取值时为整个对象
	var out []esItem
	for _, it := range items {
		switch {
		case it.star:
			for _, col := range list {
				out = append(out, esItem{name: col.name, field: col.name})
			}
			continue
		case it.expr != nil:
			for _, ref := range it.refs {
				if !esHasField(list, cols, ref) {
					return esUnknownColumn(ref, "field list")
				}
			}
		case it.field == "":
		case aggregate:
			if _, ok := esResolve(cols, it.field); !ok {
				return esUnknownColumn(it.field, "field list")
			}
		default:
			if !esHasField(list, cols, it.field) {
				return esUnknownColumn(it.field, "field list")
			}
		}
		out = append(out, it)
	}
	items = out

	w := &esWhere{c: c, ctx: ctx, p: p, list: list, cols: cols}
	var cond esCond
	if p.kw("WHERE") {
		if cond, err = w.or(); err != nil {
			return err
		}
	}

	var keys []esOrderKey
	if p.kw("ORDER") {
		if aggregate {
			return errESUnsupported("ORDER BY with aggregate functions")
		}
		if !p.kw("BY") {
			return syntaxErr(p.peek().text)
		}
		for {
			k, err := w.orderKey()
			if err != nil {
				return err
			}
			keys = append(keys, k)
			if !p.sym(",") {
				break
			}
		}
	}
	// es 能排序的字段交给 es；有表达式时取回结果后在网关排序
	esSort := !slices.ContainsFunc(keys, func(k esOrderKey) bool { return k.field == "" })
	// 有 es 无法执行的条件或排序时，先让 es 执行其余条件，取回全部文档后在网关过滤、排序、分页
	gateway := len(cond.resid) > 0 || !esSort

	var from, size uint64
	limited := false
	if p.kw("LIMIT") {
		if err := checkLimit(p.toks[p.pos:]); err != nil {
			return err
		}
		limited = true
		num := func() (uint64, error) {
			t := p.next()
			n, err := strconv.ParseUint(t.text, 10, 64)
			if t.kind != 'n' || err != nil {
				return 0, syntaxErr(t.text)
			}
			return n, nil
		}
		if size, err = num(); err != nil {
			return err
		}
		if p.sym(",") {
			from = size
			if size, err = num(); err != nil {
				return err
			}
		} else if p.kw("OFFSET") {
			if from, err = num(); err != nil {
				return err
			}
		}
	}
	if !p.done() {
		t := p.peek()
		if t.kind == 'w' {
			switch strings.ToUpper(t.text) {
			case "GROUP", "HAVING", "JOIN", "INNER", "LEFT", "RIGHT", "CROSS", "NATURAL", "UNION":
				return errESUnsupported(strings.ToUpper(t.text))
			}
		}
		return syntaxErr(t.text)
	}
	if !aggregate && !limited {
		return newErr(1105, "HY000", "SELECT must have a LIMIT clause, limit is at most %d", maxLimit.cur.Load())
	}
	names := make([]string, len(items))
	for i, it := range items {
		names[i] = it.name
	}
	if gateway && aggregate {
		return errESUnsupported("aggregate functions with conditions that elasticsearch cannot evaluate")
	}
	if limited && aggregate && (size == 0 || from > 0) {
		return c.writeResultSet(names, nil)
	}

	body := map[string]any{}
	if cond.q != nil {
		body["query"] = cond.q
	}
	if aggregate {
		body["size"] = 0
		body["track_total_hits"] = true
		aggs := map[string]any{}
		for i, it := range items {
			if it.field == "" {
				continue
			}
			typ := esAggs[it.fn]
			if it.distinct {
				typ = "cardinality"
			}
			aggs["a"+strconv.Itoa(i)] = map[string]any{typ: map[string]any{"field": it.field}}
		}
		if len(aggs) > 0 {
			body["aggs"] = aggs
		}
	} else {
		if gateway {
			// 取回全部候选文档，分页在网关做；total 用来判断是否超出上限
			body["from"] = 0
			body["size"] = esScanLimit
			body["track_total_hits"] = true
		} else {
			body["from"] = from
			body["size"] = size
			body["track_total_hits"] = false
		}
		// _source 只取查询用到的字段：选择列表的字段与表达式用到的字段，网关求值的条件与排序用到的字段，去重
		var refs []string
		for _, it := range items {
			refs = append(append(refs, it.field), it.refs...)
		}
		for _, r := range cond.resid {
			refs = append(refs, r.refs...)
		}
		if !esSort {
			for _, k := range keys {
				refs = append(refs, k.refs...)
			}
		}
		fields := make([]string, 0, len(refs))
		seen := map[string]bool{}
		for _, f := range refs {
			if f != "" && !seen[f] {
				seen[f] = true
				fields = append(fields, f)
			}
		}
		body["_source"] = fields
		if esSort && len(keys) > 0 {
			sort := make([]any, len(keys))
			for i, k := range keys {
				// 与 MySQL 一致：升序时 NULL 在前，降序时在后
				order, missing := "asc", "_first"
				if k.desc {
					order, missing = "desc", "_last"
				}
				sort[i] = map[string]any{k.field: map[string]any{"order": order, "missing": missing}}
			}
			body["sort"] = sort
		}
	}
	data, err := json.Marshal(body)
	if err != nil {
		return newErr(1105, "HY000", "build elasticsearch request: %s", err.Error())
	}

	res, err := esSearch(ctx, db, index, data)
	if err != nil {
		return err
	}
	if !aggregate {
		hits := res.Hits.Hits
		if gateway {
			if hits, err = c.esGatewayHits(ctx, "elasticsearch", res.Hits.Total.Value, res.Hits.Hits, cond.resid, keys, esSort, from, size); err != nil {
				return err
			}
		}
		rows := make([][]sql.NullString, 0, len(hits))
		for _, h := range hits {
			row := make([]sql.NullString, len(items))
			for i, it := range items {
				if it.expr != nil {
					v, err := c.esEval(ctx, it.expr, h.Source)
					if err != nil {
						return err
					}
					row[i] = v.text()
					continue
				}
				if v, ok := esSourceValue(h.Source, it.field); ok {
					row[i] = esCell(v)
				}
			}
			rows = append(rows, row)
		}
		return c.writeResultSet(names, rows)
	}
	row := make([]sql.NullString, len(items))
	for i, it := range items {
		if it.field == "" {
			row[i] = sql.NullString{String: strconv.FormatInt(res.Hits.Total.Value, 10), Valid: true}
			continue
		}
		a := res.Aggs["a"+strconv.Itoa(i)]
		switch {
		case a.ValueAsString != "":
			// 日期的 min、max 以格式化文本返回
			row[i] = sql.NullString{String: a.ValueAsString, Valid: true}
		default:
			row[i] = esNumber(a.Value)
		}
	}
	return c.writeResultSet(names, [][]sql.NullString{row})
}

// esScanLimit 是在网关处理时最多取回的文档数，也是 es 默认的 index.max_result_window。
const esScanLimit = 10000

// esHit 是 _search 应答中的一个文档。
type esHit struct {
	Source map[string]any `json:"_source"`
}

// esGatewayHits 处理外部库返回的候选文档（total 是命中总数，hits 是取回的文档）：按 resid 过滤，
// 外部库无法排序时按 keys 在网关排序，再按 from、size 分页。engine 是外部库的名称，用于错误信息。
// 候选文档超过 esScanLimit 时返回错误，需要加上外部库能执行的条件缩小范围。
func (c *conn) esGatewayHits(ctx context.Context, engine string, total int64, hits []esHit, resid []esResid, keys []esOrderKey,
	esSort bool, from, size uint64) ([]esHit, error) {
	if total > esScanLimit {
		return nil, newErr(1105, "HY000", "%d documents match the conditions that %s can evaluate, "+
			"more than the %d the gateway can process; add conditions on fields to narrow them", total, engine, esScanLimit)
	}
	kept := make([]esHit, 0, len(hits))
	for _, h := range hits {
		ok := true
		for _, r := range resid {
			v, err := c.esEval(ctx, r.toks, h.Source)
			if err != nil {
				return nil, err
			}
			if t, null := truth(v); null || !t {
				ok = false
				break
			}
		}
		if ok {
			kept = append(kept, h)
		}
	}
	if !esSort {
		type sortRow struct {
			hit  esHit
			vals []sqlVal
		}
		rows := make([]sortRow, len(kept))
		for i, h := range kept {
			vals := make([]sqlVal, len(keys))
			for j, k := range keys {
				v, err := c.esEval(ctx, k.toks, h.Source)
				if err != nil {
					return nil, err
				}
				vals[j] = v
			}
			rows[i] = sortRow{h, vals}
		}
		slices.SortStableFunc(rows, func(a, b sortRow) int { return esCompareKeys(keys, a.vals, b.vals) })
		for i := range rows {
			kept[i] = rows[i].hit
		}
	}
	start := min(from, uint64(len(kept)))
	end := min(from+size, uint64(len(kept)))
	return kept[start:end], nil
}

// esCompareKeys 按 ORDER BY 比较两行的排序值：NULL 最小，升序时在前，降序时在后。
func esCompareKeys(keys []esOrderKey, a, b []sqlVal) int {
	for i, k := range keys {
		var c int
		switch {
		case a[i].k == kNull && b[i].k == kNull:
			continue
		case a[i].k == kNull:
			c = -1
		case b[i].k == kNull:
			c = 1
		default:
			c = cmpVals(a[i], b[i])
		}
		if c == 0 {
			continue
		}
		if k.desc {
			c = -c
		}
		return c
	}
	return 0
}

// esSearchResult 是 _search 应答中用到的部分。
type esSearchResult struct {
	Hits struct {
		Total struct {
			Value int64 `json:"value"`
		} `json:"total"`
		Hits []esHit `json:"hits"`
	} `json:"hits"`
	Aggs map[string]struct {
		Value         any    `json:"value"`
		ValueAsString string `json:"value_as_string"`
	} `json:"aggregations"`
}

// esSearch 向 index 发送 _search 请求。
func esSearch(ctx context.Context, db *app.Database, index string, body []byte) (*esSearchResult, error) {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.Do(qctx, http.MethodPost, "/"+url.PathEscape(index)+"/_search", bytes.NewReader(body))
	if err != nil {
		return nil, newErr(1105, "HY000", "search on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, newErr(1105, "HY000", "search on database '%s': %s", db.Name, err.Error())
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, index)
	default:
		return nil, newErr(1105, "HY000", "search on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber() // 保留 long 的精度
	var res esSearchResult
	if err := dec.Decode(&res); err != nil {
		return nil, newErr(1105, "HY000", "search on database '%s': decode response: %s", db.Name, err.Error())
	}
	return &res, nil
}

// esSourceValue 从 _source 中取 path 对应的值。path 中的 . 既可能是嵌套对象，也可能是字段名本身的一部分。
func esSourceValue(src map[string]any, path string) (any, bool) {
	if v, ok := src[path]; ok {
		return v, true
	}
	for i := 0; i < len(path); i++ {
		if path[i] != '.' {
			continue
		}
		if sub, ok := src[path[:i]].(map[string]any); ok {
			if v, ok := esSourceValue(sub, path[i+1:]); ok {
				return v, true
			}
		}
	}
	return nil, false
}

// esCell 把 _source 中的值转为结果单元格：布尔为 1、0（与 tinyint(1) 一致），对象与数组为 JSON 文本。
func esCell(v any) sql.NullString {
	switch x := v.(type) {
	case nil:
		return sql.NullString{}
	case string:
		return sql.NullString{String: x, Valid: true}
	case json.Number:
		return sql.NullString{String: x.String(), Valid: true}
	case bool:
		if x {
			return sql.NullString{String: "1", Valid: true}
		}
		return sql.NullString{String: "0", Valid: true}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return sql.NullString{}
	}
	return sql.NullString{String: string(b), Valid: true}
}

// esNumber 把聚合结果转为单元格：整数原样输出，es 把 sum 等返回为 12.0，这里按 DOUBLE 的习惯去掉多余的小数。
func esNumber(v any) sql.NullString {
	n, ok := v.(json.Number)
	if !ok {
		return sql.NullString{}
	}
	s := n.String()
	if strings.ContainsAny(s, ".eE") {
		if f, err := n.Float64(); err == nil {
			s = formatFloat(f)
		}
	}
	return sql.NullString{String: s, Valid: true}
}

// esHasField 判断字段是否存在：可以是叶子字段，也可以是 object（其下有叶子字段）。
func esHasField(list []esColumn, cols map[string]esColumn, name string) bool {
	if _, ok := esResolve(cols, name); ok {
		return true
	}
	for _, col := range list {
		if strings.HasPrefix(col.name, name+".") {
			return true
		}
	}
	return false
}

// esEval 按一行的 _source 求值表达式列，列引用取对应字段的值，字段缺失时为 NULL。
func (c *conn) esEval(ctx context.Context, toks []token, src map[string]any) (sqlVal, error) {
	e := &exprParser{c: c, ctx: ctx, p: &parser{toks: toks}, col: func(name string) (sqlVal, error) {
		v, _ := esSourceValue(src, name)
		return esValue(v), nil
	}}
	v, err := e.expr()
	if err != nil {
		return v, err
	}
	if !e.p.done() {
		return v, syntaxErr(e.p.peek().text)
	}
	return v, nil
}

// esValue 把 _source 中的值转为表达式的值：数字保持精度，布尔为 1、0，对象与数组为 JSON 文本。
func esValue(v any) sqlVal {
	switch x := v.(type) {
	case nil:
		return nullVal()
	case json.Number:
		if n, ok := parseNum(x.String()); ok {
			return n
		}
		return strVal(x.String())
	case string:
		return strVal(x)
	case bool:
		return boolVal(x)
	}
	return strVal(esCell(v).String)
}

func errESUnsupported(what string) error {
	return newErr(1105, "HY000", "%s is not supported on elasticsearch", what)
}

func esUnknownColumn(name, where string) error {
	return newErr(1054, "42S22", "Unknown column '%s' in '%s'", name, where)
}

// esFieldName 读取字段名，嵌套字段写作 a.b，也可以整体用反引号括起。
func esFieldName(p *parser) (string, error) {
	t := p.next()
	if !isIdentToken(t) || t.text == "" {
		return "", syntaxErr(t.text)
	}
	name := t.text
	for p.sym(".") {
		if t = p.next(); !isIdentToken(t) || t.text == "" {
			return "", syntaxErr(t.text)
		}
		name += "." + t.text
	}
	return name, nil
}

// esExprOps 是表达式中紧跟在字段后面的运算符关键字。字段后面是这些词时，整体是表达式而不是字段加别名。
var esExprOps = map[string]bool{"IS": true, "IN": true, "LIKE": true, "BETWEEN": true, "NOT": true,
	"AND": true, "OR": true, "XOR": true, "DIV": true, "MOD": true, "REGEXP": true, "RLIKE": true}

// esSimpleField 若选择项只是一个字段（可带 a.b 路径），消费它并返回 true；否则不消费，由表达式解析。
// 字段后面是逗号、FROM、AS 或别名时为字段。
func esSimpleField(p *parser) (string, bool) {
	start := p.pos
	f, err := esFieldName(p)
	t := p.peek()
	if err == nil && (t.kind == 'y' && t.text == "," || t.kind == 'i' || t.kind == 's' ||
		t.kind == 'w' && !esExprOps[strings.ToUpper(t.text)]) {
		return f, true
	}
	p.pos = start
	return "", false
}

// esSelectItem 读取选择列表的一项及其别名。没有别名时列名为字段名、聚合表达式或表达式原文。
// 表达式会在这里试解析一次，用来确定 token 范围并收集用到的字段；取值在每行求值时进行。
func (c *conn) esSelectItem(ctx context.Context, p *parser) (esItem, error) {
	var it esItem
	t := p.peek()
	switch {
	case t.kind == 'y' && t.text == "*":
		p.next()
		return esItem{name: "*", star: true}, nil
	case t.kind == 'w' && esAggs[strings.ToUpper(t.text)] != "" &&
		p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == 'y' && p.toks[p.pos+1].text == "(":
		p.next()
		p.next()
		it.fn = strings.ToUpper(t.text)
		arg := "*"
		if !p.sym("*") {
			it.distinct = it.fn == "COUNT" && p.kw("DISTINCT")
			// 聚合的参数是字段，或可以转成字段的 JSON 取值（如 SUM(JSON_EXTRACT(user, '$.id'))）
			f, ok := esPathName(p)
			if !ok {
				return it, syntaxErr(p.peek().text)
			}
			it.field, arg = f, f
			if it.distinct {
				arg = "DISTINCT " + f
			}
		} else if it.fn != "COUNT" {
			return it, syntaxErr("*")
		}
		if !p.sym(")") {
			return it, syntaxErr(p.peek().text)
		}
		it.name = it.fn + "(" + arg + ")"
	default:
		if f, ok := esSimpleField(p); ok {
			it.field, it.name = f, f
			break
		}
		start := p.pos
		var refs []string
		e := &exprParser{c: c, ctx: ctx, p: p, col: func(name string) (sqlVal, error) {
			refs = append(refs, name)
			return nullVal(), nil
		}}
		if _, err := e.expr(); err != nil {
			return it, err
		}
		it.expr, it.refs = p.toks[start:p.pos], refs
		it.name = p.text(start, p.pos)
		if p.pos-start == 1 && p.toks[start].kind == 's' {
			it.name = p.toks[start].text
		}
	}
	if p.kw("AS") {
		a := p.next()
		if a.kind != 'w' && a.kind != 'i' && a.kind != 's' {
			return it, syntaxErr(a.text)
		}
		it.name = a.text
	} else if a := p.peek(); a.kind == 'i' || a.kind == 's' || a.kind == 'w' && !strings.EqualFold(a.text, "FROM") {
		it.name = p.next().text
	}
	return it, nil
}
