package server

import (
	"context"
	"encoding/hex"

	"dataflow/app"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// insertMongo 执行 INSERT：每行一个文档，用 insertMany 按顺序写入。集合不存在时自动创建，与 mongo 一致。
// 列名可以是嵌套路径（如 user.id），_id 列作为文档的 _id，不指定时由 mongo 生成。
// 字符串字面量在采样得到的字段是 ObjectId 或日期时转换（与查询一致），整数 0、1 在字段是布尔时转为 false、true。
// 多行不是原子的：遇到错误时之前的行可能已写入。
func (c *conn) insertMongo(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseInsert(p)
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

	// 只有字符串与整数字面量可能需要转换，此时才读取采样得到的字段类型
	needSchema := false
	for _, row := range st.rows {
		for _, v := range row {
			switch v.(type) {
			case string, int64:
				needSchema = true
			}
		}
	}
	bsonTypes := map[string]string{}
	if needSchema {
		list, err := mongoColumns(qctx, db, st.table)
		if err != nil {
			return err
		}
		for _, col := range list {
			bsonTypes[col.name] = col.bsonType
		}
	}

	docs := make([]any, 0, len(st.rows))
	for _, row := range st.rows {
		for i, col := range st.cols {
			row[i] = mongoInsertValue(bsonTypes[col], row[i])
		}
		doc, err := insertDoc(st.cols, row)
		if err != nil {
			return err
		}
		docs = append(docs, doc)
	}
	res, err := db.Mongo.Database(db.Schema).Collection(st.table).InsertMany(qctx, docs)
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return newErr(1062, "23000", "Duplicate entry on database '%s': %s", db.Name, err.Error())
		}
		return mongoErr(db, err)
	}
	return c.writeOK(uint64(len(res.InsertedIDs)))
}

// mongoInsertValue 按字段的 BSON 类型转换 INSERT 的字面量：字段是 ObjectId 时 24 位十六进制串转为 ObjectId，
// 字段是日期时日期字符串按 UTC 转为日期，字段是布尔时 0、1 转为 false、true。其余原样返回。bsonType 为空表示字段未知。
func mongoInsertValue(bsonType string, v any) any {
	switch x := v.(type) {
	case string:
		if bsonType == "objectId" && len(x) == 24 {
			if b, err := hex.DecodeString(x); err == nil {
				var oid bson.ObjectID
				copy(oid[:], b)
				return oid
			}
		}
		if tm, ok := mongoParseTime(x); ok && bsonType == "date" {
			return bson.NewDateTimeFromTime(tm)
		}
	case int64:
		if bsonType == "bool" && (x == 0 || x == 1) {
			return x == 1
		}
	}
	return v
}
