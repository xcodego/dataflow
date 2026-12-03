package server

import (
	"context"

	"dataflow/app"
)

// deleteMongo 执行 DELETE：用 deleteMany 删除 WHERE 匹配的文档。集合不存在返回 1146。
// WHERE 的写法与 SELECT 相同，但只能是 mongo 能执行的条件，网关条件返回 1105（见 updateMongo）。
// 多文档不是原子的：遇到错误时之前的文档可能已经删除。返回的行数是实际删除的文档数。
func (c *conn) deleteMongo(ctx context.Context, db *app.Database, p *parser) error {
	table, err := parseDelete(p)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if err := mongoCheckCollection(qctx, db, table); err != nil {
		return err
	}

	var cols []mongoColumn
	var colsErr error
	loaded := false
	schema := func() ([]mongoColumn, error) {
		if !loaded {
			cols, colsErr = mongoColumns(qctx, db, table)
			loaded = true
		}
		return cols, colsErr
	}

	w := &mongoWhere{c: c, ctx: qctx, p: p, schema: schema}
	cond, err := w.or()
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if len(cond.resid) > 0 {
		return newErr(1105, "HY000", "DELETE condition cannot be evaluated by mongodb (expressions, functions, field comparisons, and OR/NOT containing them are not supported)")
	}

	filter := cond.q
	if filter == nil {
		filter = map[string]any{}
	}
	res, err := db.Mongo.Database(db.Schema).Collection(table).DeleteMany(qctx, filter)
	if err != nil {
		return mongoErr(db, err)
	}
	return c.writeOK(uint64(res.DeletedCount))
}
