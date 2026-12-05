package server

import (
	"context"

	"dataflow/app"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// updateMongo 执行 UPDATE：SET 的列用 $set 设置。列名可以是嵌套路径（如 user.id），只改该字段，其余字段保持不变。
// 集合不存在返回 1146。WHERE 的写法与 SELECT 相同，但只能是 mongo 能执行的条件，
// 网关条件（表达式、函数、字段与字段的比较，以及 OR、NOT 中含有它们）返回 1105，因为更新不能只作用于网关取回的部分文档。
// 字符串与整数字面量的转换与 INSERT 相同（见 mongoInsertValue），只有语句中有这类值时才读取采样得到的字段类型。
// 可选 LIMIT n：LIMIT 1 用 UpdateOne；无 LIMIT 或 n>1 用 UpdateMany（n>1 时语法接受但不生效，原生 UpdateMany 无限量）。
// LIMIT 0 不访问后端。多文档不是原子的：遇到错误时之前的文档可能已经更新。返回的行数是实际被修改的文档数。
func (c *conn) updateMongo(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseUpdate(p)
	if err != nil {
		return err
	}
	for _, col := range st.cols {
		if err := mongoCheckField(col); err != nil {
			return err
		}
	}
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if err := mongoCheckCollection(qctx, db, st.table); err != nil {
		return err
	}

	// 采样惰性读取：WHERE 中的 JSON 取值与需要类型转换的字面量都要用到，只读取一次
	var cols []mongoColumn
	var colsErr error
	loaded := false
	schema := func() ([]mongoColumn, error) {
		if !loaded {
			cols, colsErr = mongoColumns(qctx, db, st.table)
			loaded = true
		}
		return cols, colsErr
	}

	w := &mongoWhere{c: c, ctx: qctx, p: p, schema: schema}
	cond, err := w.or()
	if err != nil {
		return err
	}
	limit, hasLimit, err := parseUpdateLimit(p)
	if err != nil {
		return err
	}
	if hasLimit && limit == 0 {
		return c.writeOK(0)
	}
	if len(cond.resid) > 0 {
		return newErr(1105, "HY000", "UPDATE condition cannot be evaluated by mongodb (expressions, functions, field comparisons, and OR/NOT containing them are not supported)")
	}

	needSchema := false
	for _, v := range st.vals {
		switch v.(type) {
		case string, int64:
			needSchema = true
		}
	}
	bsonTypes := map[string]string{}
	if needSchema {
		list, err := schema()
		if err != nil {
			return err
		}
		for _, col := range list {
			bsonTypes[col.name] = col.bsonType
		}
	}
	set := make(bson.D, 0, len(st.cols))
	for i, col := range st.cols {
		set = append(set, bson.E{Key: col, Value: mongoInsertValue(bsonTypes[col], st.vals[i])})
	}

	filter := cond.q
	if filter == nil {
		filter = map[string]any{}
	}
	coll := db.Mongo.Database(db.Schema).Collection(st.table)
	update := bson.D{{Key: "$set", Value: set}}
	var modified int64
	if hasLimit && limit == 1 {
		res, err := coll.UpdateOne(qctx, filter, update)
		if err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return newErr(1062, "23000", "Duplicate entry on database '%s': %s", db.Name, err.Error())
			}
			return mongoErr(db, err)
		}
		modified = res.ModifiedCount
	} else {
		// 无 LIMIT，或 n>1（原生无限量，语法接受但不生效）
		res, err := coll.UpdateMany(qctx, filter, update)
		if err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return newErr(1062, "23000", "Duplicate entry on database '%s': %s", db.Name, err.Error())
			}
			return mongoErr(db, err)
		}
		modified = res.ModifiedCount
	}
	return c.writeOK(uint64(modified))
}
