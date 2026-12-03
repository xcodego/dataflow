package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"dataflow/app"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// mongoPlan 是 SELECT 转换的结果，描述对 mongo 的一次查询以及取回结果后在网关要做的处理。
type mongoPlan struct {
	coll      string
	items     []esItem // 选择列表，* 已展开
	names     []string // 结果列名
	aggregate bool
	filter    map[string]any // mongo 能执行的条件，nil 表示没有
	resid     []esResid      // 网关求值的条件，彼此是 AND 关系
	keys      []esOrderKey   // ORDER BY
	mongoSort bool           // keys 是否都由 mongo 排序；否则取回结果后在网关排序
	from      uint64
	size      uint64
	empty     bool // 结果必然为空，不需要查询
}

// gateway 表示需要取回全部候选文档，在网关过滤、排序、分页。
func (pl *mongoPlan) gateway() bool { return len(pl.resid) > 0 || !pl.mongoSort }

// selectMongo 把 SELECT 转成对 mongo 集合的查询：
//
//	SELECT * | expr [AS alias] | COUNT(*) | COUNT([DISTINCT] f) | SUM|AVG|MIN|MAX(f) [AS alias], ...
//	FROM [db.]collection
//	[WHERE cond] [ORDER BY field [ASC|DESC], ...] [LIMIT n | LIMIT m, n | LIMIT n OFFSET m]
//
// 语法与限制同 es（见 selectES），区别见 README：mongo 没有 schema，字段不要求存在，* 的列取自采样。
// 不带聚合函数时用 find，带聚合函数时用 aggregate。p 已消费 SELECT。
func (c *conn) selectMongo(ctx context.Context, db *app.Database, p *parser) error {
	pl, err := c.planMongo(ctx, p, func(coll string) ([]mongoColumn, error) { return mongoColumns(ctx, db, coll) })
	if err != nil {
		return err
	}
	if pl.empty {
		return c.writeResultSet(pl.names, nil)
	}
	docs, err := mongoFetch(ctx, db, pl)
	if err != nil {
		return err
	}
	rows, err := c.mongoRows(ctx, pl, docs)
	if err != nil {
		return err
	}
	return c.writeResultSet(pl.names, rows)
}

// planMongo 解析 SELECT 语句（p 已消费 SELECT）。load 读取集合的列，只在需要时调用：展开 *、
// 字符串字面量要按字段类型转换、JSON 取值要确认路径存在。
func (c *conn) planMongo(ctx context.Context, p *parser, load func(coll string) ([]mongoColumn, error)) (*mongoPlan, error) {
	if p.kw("DISTINCT") {
		return nil, errMongoUnsupported("DISTINCT")
	}
	var items []esItem
	for {
		it, err := c.esSelectItem(ctx, p)
		if err != nil {
			return nil, err
		}
		items = append(items, it)
		if !p.sym(",") {
			break
		}
	}
	if !p.kw("FROM") {
		return nil, syntaxErr(p.peek().text)
	}
	coll, err := esIndexName(p)
	if err != nil {
		return nil, err
	}
	pl := &mongoPlan{coll: coll, aggregate: items[0].fn != ""}
	for _, it := range items {
		if (it.fn != "") != pl.aggregate {
			return nil, newErr(1140, "42000", "Mixing of aggregated and non-aggregated columns is not supported on mongodb")
		}
	}
	if err := c.require(ctx, permRead); err != nil {
		return nil, err
	}

	var cols []mongoColumn
	var colsErr error
	loaded := false
	schema := func() ([]mongoColumn, error) {
		if !loaded {
			cols, colsErr = load(coll)
			loaded = true
		}
		return cols, colsErr
	}

	var out []esItem
	for _, it := range items {
		if !it.star {
			out = append(out, it)
			continue
		}
		list, err := schema()
		if err != nil {
			return nil, err
		}
		for _, col := range list {
			out = append(out, esItem{name: col.name, field: col.name})
		}
	}
	pl.items = out

	w := &mongoWhere{c: c, ctx: ctx, p: p, schema: schema}
	var cond esCond
	if p.kw("WHERE") {
		if cond, err = w.or(); err != nil {
			return nil, err
		}
	}
	pl.filter, pl.resid = cond.q, cond.resid

	if p.kw("ORDER") {
		if pl.aggregate {
			return nil, errMongoUnsupported("ORDER BY with aggregate functions")
		}
		if !p.kw("BY") {
			return nil, syntaxErr(p.peek().text)
		}
		for {
			k, err := w.orderKey()
			if err != nil {
				return nil, err
			}
			pl.keys = append(pl.keys, k)
			if !p.sym(",") {
				break
			}
		}
	}
	pl.mongoSort = !slices.ContainsFunc(pl.keys, func(k esOrderKey) bool { return k.field == "" })

	limited := false
	if p.kw("LIMIT") {
		if err := checkLimit(p.toks[p.pos:]); err != nil {
			return nil, err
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
		if pl.size, err = num(); err != nil {
			return nil, err
		}
		if p.sym(",") {
			pl.from = pl.size
			if pl.size, err = num(); err != nil {
				return nil, err
			}
		} else if p.kw("OFFSET") {
			if pl.from, err = num(); err != nil {
				return nil, err
			}
		}
	}
	if !p.done() {
		t := p.peek()
		if t.kind == 'w' {
			switch strings.ToUpper(t.text) {
			case "GROUP", "HAVING", "JOIN", "INNER", "LEFT", "RIGHT", "CROSS", "NATURAL", "UNION":
				return nil, errMongoUnsupported(strings.ToUpper(t.text))
			}
		}
		return nil, syntaxErr(t.text)
	}
	if !pl.aggregate && !limited {
		return nil, newErr(1105, "HY000", "SELECT must have a LIMIT clause, limit is at most %d", maxLimit.cur.Load())
	}
	if pl.gateway() && pl.aggregate {
		return nil, errMongoUnsupported("aggregate functions with conditions that mongodb cannot evaluate")
	}
	pl.empty = limited && pl.size == 0 || limited && pl.aggregate && pl.from > 0

	// 字段名会拼进 filter、投影与聚合表达式，不能是操作符或变量
	for _, it := range pl.items {
		for _, name := range append([]string{it.field}, it.refs...) {
			if err := mongoCheckField(name); err != nil {
				return nil, err
			}
		}
	}
	for _, r := range pl.resid {
		for _, name := range r.refs {
			if err := mongoCheckField(name); err != nil {
				return nil, err
			}
		}
	}
	for _, k := range pl.keys {
		for _, name := range append([]string{k.field}, k.refs...) {
			if err := mongoCheckField(name); err != nil {
				return nil, err
			}
		}
	}

	pl.names = make([]string, len(pl.items))
	for i, it := range pl.items {
		pl.names[i] = it.name
	}
	return pl, nil
}

// mongoScanLimit 是在网关处理时最多取回的文档数。
const mongoScanLimit = esScanLimit

// find 返回 find 命令的参数。不需要在网关处理时直接让 mongo 分页；否则取回至多 mongoScanLimit+1 个候选文档
// （多取一个用来判断是否超出上限），分页在网关做。
func (pl *mongoPlan) find() (filter map[string]any, projection, sort bson.D, skip, limit int64) {
	filter = pl.filter
	if filter == nil {
		filter = map[string]any{}
	}
	// 投影只取查询用到的字段：选择列表的字段与表达式用到的字段，网关求值的条件与排序用到的字段，去重
	var refs []string
	for _, it := range pl.items {
		refs = append(append(refs, it.field), it.refs...)
	}
	for _, r := range pl.resid {
		refs = append(refs, r.refs...)
	}
	if !pl.mongoSort {
		for _, k := range pl.keys {
			refs = append(refs, k.refs...)
		}
	}
	refs = slices.DeleteFunc(refs, func(f string) bool { return f == "" })
	slices.Sort(refs)
	refs = slices.Compact(refs)
	needID := slices.Contains(refs, "_id")
	// 同时投影 a 与 a.b 会报路径冲突，只保留上层的 a
	for _, f := range refs {
		if !slices.ContainsFunc(refs, func(o string) bool { return strings.HasPrefix(f, o+".") }) {
			projection = append(projection, bson.E{Key: f, Value: 1})
		}
	}
	if !needID {
		projection = append(projection, bson.E{Key: "_id", Value: 0})
		if len(projection) == 1 {
			// 没有需要的字段时（如 SELECT 1 FROM t）不能只排除 _id，否则会返回整个文档
			projection = bson.D{{Key: "_id", Value: 1}}
		}
	}
	if pl.mongoSort {
		for _, k := range pl.keys {
			// 与 MySQL 一致：升序时 NULL 在前，降序时在后，mongo 中缺失与 null 的排序也是如此
			dir := 1
			if k.desc {
				dir = -1
			}
			sort = append(sort, bson.E{Key: k.field, Value: dir})
		}
	}
	if pl.gateway() {
		return filter, projection, sort, 0, mongoScanLimit + 1
	}
	return filter, projection, sort, int64(pl.from), int64(pl.size)
}

// pipeline 返回聚合查询的管道：先 $match，再用一个 $group 计算全部聚合函数，COUNT(DISTINCT) 之后取去重集合的大小。
// 没有匹配的文档时 $group 不产生结果，由 mongoRows 补出空聚合的值。
func (pl *mongoPlan) pipeline() []bson.D {
	var stages []bson.D
	if pl.filter != nil {
		stages = append(stages, bson.D{{Key: "$match", Value: pl.filter}})
	}
	group := bson.D{{Key: "_id", Value: nil}}
	var distinct bson.D
	for i, it := range pl.items {
		key := "a" + strconv.Itoa(i)
		ref := "$" + it.field
		switch {
		case it.field == "":
			group = append(group, bson.E{Key: key, Value: bson.D{{Key: "$sum", Value: 1}}})
		case it.distinct:
			group = append(group, bson.E{Key: key, Value: bson.D{{Key: "$addToSet", Value: ref}}})
			// 去重集合里可能有 null，不计入
			distinct = append(distinct, bson.E{Key: key, Value: bson.D{{Key: "$size", Value: bson.D{{Key: "$filter", Value: bson.D{
				{Key: "input", Value: "$" + key},
				{Key: "cond", Value: bson.D{{Key: "$ne", Value: bson.A{"$$this", nil}}}},
			}}}}}})
		case it.fn == "COUNT":
			// 只统计非 NULL 的值；字段缺失与 null 都算 NULL
			group = append(group, bson.E{Key: key, Value: bson.D{{Key: "$sum", Value: bson.D{{Key: "$cond", Value: bson.A{
				bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$ifNull", Value: bson.A{ref, nil}}}, nil}}}, 0, 1}}}}}})
		default:
			group = append(group, bson.E{Key: key, Value: bson.D{{Key: "$" + strings.ToLower(it.fn), Value: ref}}})
		}
	}
	stages = append(stages, bson.D{{Key: "$group", Value: group}})
	if len(distinct) > 0 {
		stages = append(stages, bson.D{{Key: "$set", Value: distinct}})
	}
	return stages
}

// mongoFetch 执行查询，返回规范化后的文档（见 mongoNorm）。聚合查询最多一个文档。
func mongoFetch(ctx context.Context, db *app.Database, pl *mongoPlan) ([]map[string]any, error) {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	coll := db.Mongo.Database(db.Schema).Collection(pl.coll)
	var cur *mongo.Cursor
	var err error
	if pl.aggregate {
		cur, err = coll.Aggregate(qctx, pl.pipeline())
	} else {
		filter, projection, sort, skip, limit := pl.find()
		opts := options.Find().SetProjection(projection).SetSkip(skip).SetLimit(limit)
		if len(sort) > 0 {
			opts.SetSort(sort)
		}
		cur, err = coll.Find(qctx, filter, opts)
	}
	if err != nil {
		return nil, mongoErr(db, err)
	}
	var raw []bson.D
	if err := cur.All(qctx, &raw); err != nil {
		return nil, mongoErr(db, err)
	}
	docs := make([]map[string]any, len(raw))
	for i, d := range raw {
		docs[i] = mongoNorm(d).(map[string]any)
	}
	return docs, nil
}

// mongoRows 把查询结果转为结果行：在网关求值的条件、排序与分页在这里处理，选择列表的表达式按文档求值。
func (c *conn) mongoRows(ctx context.Context, pl *mongoPlan, docs []map[string]any) ([][]sql.NullString, error) {
	if pl.aggregate {
		row := make([]sql.NullString, len(pl.items))
		for i, it := range pl.items {
			var v any
			switch {
			case len(docs) > 0:
				v = docs[0]["a"+strconv.Itoa(i)]
			case it.fn == "COUNT" || it.fn == "SUM":
				// 没有匹配的文档时 $group 没有结果，COUNT 为 0；SUM 与 es 一致为 0（MySQL 为 NULL）
				v = json.Number("0")
			}
			row[i] = esCell(v)
		}
		return [][]sql.NullString{row}, nil
	}
	hits := make([]esHit, len(docs))
	for i, d := range docs {
		hits[i] = esHit{Source: d}
	}
	if pl.gateway() {
		var err error
		if hits, err = c.esGatewayHits(ctx, "mongodb", int64(len(hits)), hits, pl.resid, pl.keys, pl.mongoSort, pl.from, pl.size); err != nil {
			return nil, err
		}
	}
	rows := make([][]sql.NullString, 0, len(hits))
	for _, h := range hits {
		row := make([]sql.NullString, len(pl.items))
		for i, it := range pl.items {
			if it.expr != nil {
				v, err := c.esEval(ctx, it.expr, h.Source)
				if err != nil {
					return nil, err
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
	return rows, nil
}

func errMongoUnsupported(what string) error {
	return newErr(1105, "HY000", "%s is not supported on mongodb", what)
}
