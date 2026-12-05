package server

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// forwardMongo 处理转发给 mongo 库（mongo、mongo_shared）的语句，集合视为表。目前支持：
//
//	db.adminCommand({ ... }) / db.runCommand({ ... })（mongo shell 原生命令，见 forwardMongoShell）
//	db.<collection>.find(...) / findOne(...)（可链式 .sort/.skip/.limit，见 forwardMongoShell）
//	db.<collection>.countDocuments([filter])（见 forwardMongoShell）
//	db.<collection>.updateOne / updateMany(filter, update[, { upsert }])（见 forwardMongoShell）
//	db.<collection>.replaceOne(filter, replacement)（见 forwardMongoShell）
//	db.<collection>.insertOne(...) / insertMany([...])（见 forwardMongoShell）
//	db.<collection>.deleteOne / deleteMany(filter)（见 forwardMongoShell；filter 必须非空）
//	db.<collection>.drop()（见 forwardMongoShell）
//	SELECT ... FROM [db.]collection ...（转为 find 或 aggregate，见 selectMongo）
//	INSERT [INTO] [db.]collection (col, ...) VALUES (...)[, (...)]（用 insertMany 写入，见 insertMongo）
//	UPDATE [db.]collection SET col = v[, ...] WHERE cond（用 updateMany 更新，见 updateMongo）
//	DELETE FROM [db.]collection WHERE cond（用 deleteMany 删除，见 deleteMongo）
//	DROP TABLE [IF EXISTS] [db.]collection（删除集合，见 dropMongo）
//	SHOW CREATE TABLE [db.]collection
//	SHOW [FULL] COLUMNS|FIELDS FROM|IN [db.]collection [FROM|IN db] [LIKE 'pattern']
//	SHOW INDEX|INDEXES|KEYS FROM|IN [db.]collection [FROM|IN db]
//	show collections（mongo shell 助手，列出当前库集合，见 showMongoCollections）
//
// 其余返回 errMongoForward。text 为语句原文，toks 为其词法分析结果，非空且已去掉结尾的 ;。
// SQL 转换路径与 shell 原生命令互不影响：以 db. 开头的走 shell，其余仍按 SQL 关键字分发。
func (c *conn) forwardMongo(ctx context.Context, db *app.Database, text string, toks []token, spans []tokenSpan) error {
	if st, ok, err := parseMongoShell(toks); ok {
		if err != nil {
			return err
		}
		return c.forwardMongoShell(ctx, db, st)
	}
	p := &parser{toks: toks}
	if p.kw("SELECT") {
		// SELECT 的列名取表达式原文，需要 token 在 text 中的位置；toks 是其前缀，下标一致
		if len(spans) != len(toks) {
			var err error
			_, spans, err = tokenizeSpans(text)
			if err != nil {
				return err
			}
		}
		p.src, p.spans = text, spans
		return c.selectMongo(ctx, db, p)
	}
	if p.kw("INSERT") {
		return c.insertMongo(ctx, db, p)
	}
	if p.kw("UPDATE") {
		return c.updateMongo(ctx, db, p)
	}
	if p.kw("DELETE") {
		return c.deleteMongo(ctx, db, p)
	}
	if p.kw("DROP") {
		return c.dropMongo(ctx, db, p)
	}
	if !p.kw("SHOW") {
		return errMongoForward(db)
	}

	// show collections：mongo shell 助手，列出当前库集合（不含 system.），结果同 SHOW TABLES
	if p.kw("COLLECTIONS") {
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		return c.showMongoCollections(ctx, db, false, false, "", false)
	}

	if p.kw("CREATE") {
		if !p.kw("TABLE") {
			return errMongoForward(db)
		}
		name, err := esIndexName(p)
		if err != nil {
			return err
		}
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		cols, err := mongoShowColumns(ctx, db, name)
		if err != nil {
			return err
		}
		var b strings.Builder
		b.WriteString("CREATE TABLE ")
		b.WriteString(sqlIdent(name))
		b.WriteString(" (")
		for i, col := range cols {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString("\n  ")
			b.WriteString(sqlIdent(col.name))
			b.WriteString(" ")
			b.WriteString(col.typ)
			if col.name == "_id" {
				b.WriteString(" NOT NULL")
			} else {
				b.WriteString(" DEFAULT NULL")
			}
			b.WriteString(" COMMENT ")
			b.WriteString(sqlString("bson type: " + col.bsonType))
		}
		b.WriteString(",\n  PRIMARY KEY (`_id`)\n) ENGINE=MongoDB DEFAULT CHARSET=utf8mb4")
		return c.writeResultSet([]string{"Table", "Create Table"},
			[][]sql.NullString{{{String: name, Valid: true}, {String: b.String(), Valid: true}}})
	}

	isIndex := p.kw("INDEX", "INDEXES", "KEYS")
	full := false
	if !isIndex {
		full = p.kw("FULL")
		if !p.kw("COLUMNS", "FIELDS") {
			return errMongoForward(db)
		}
	}
	if !p.kw("FROM", "IN") {
		return syntaxErr(p.peek().text)
	}
	name, err := esIndexName(p)
	if err != nil {
		return err
	}
	// FROM db 只能是当前 mongo 库本身；语句已按 USE 选中的库路由到这里
	if p.kw("FROM", "IN") {
		t := p.next()
		if !isIdentToken(t) || t.text == "" {
			return syntaxErr(t.text)
		}
		if !strings.EqualFold(t.text, db.Name) {
			return newErr(1049, "42000", "Unknown database '%s'", t.text)
		}
	}
	if isIndex {
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		rows, err := mongoIndexRows(ctx, db, name)
		if err != nil {
			return err
		}
		return c.writeResultSet(showIndexCols, rows)
	}
	var like *regexp.Regexp
	if p.kw("LIKE") {
		t := p.next()
		if t.kind != 's' {
			return syntaxErr(t.text)
		}
		like = likeRegexp(t.text)
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	list, err := mongoShowColumns(ctx, db, name)
	if err != nil {
		return err
	}

	// 与 MySQL 一致：_id 不可为 NULL 且是主键，其余列都可为 NULL；FULL 多出 Collation、Privileges、Comment
	head := []string{"Field", "Type", "Null", "Key", "Default", "Extra"}
	if full {
		head = []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}
	}
	rows := make([][]sql.NullString, 0, len(list))
	for _, col := range list {
		if like != nil && !like.MatchString(col.name) {
			continue
		}
		s := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
		null, key := s("YES"), s("")
		if col.name == "_id" {
			null, key = s("NO"), s("PRI")
		}
		if !full {
			rows = append(rows, []sql.NullString{s(col.name), s(col.typ), null, key, {}, s("")})
			continue
		}
		var collation sql.NullString
		if strings.HasPrefix(col.typ, "varchar") || col.typ == "text" {
			collation = s("utf8mb4_bin")
		}
		rows = append(rows, []sql.NullString{s(col.name), s(col.typ), collation, null, key, {}, s(""),
			s("select"), s("bson type: " + col.bsonType)})
	}
	return c.writeResultSet(head, rows)
}

// errMongoForward 是转发给 mongo 库时的错误：目前只支持 shell 原生命令（db.adminCommand / db.runCommand /
// db.coll.find / findOne / countDocuments / updateOne / updateMany / replaceOne / insertOne / insertMany / deleteOne / deleteMany / drop、
// show collections）、SELECT、INSERT、UPDATE、DELETE、DROP TABLE 与 SHOW（见 forwardMongo），其余语句还没有转发。
func errMongoForward(db *app.Database) error {
	return newErr(1105, "HY000", "forwarding statements to mongodb database '%s' is not supported yet", db.Name)
}

// mongoErr 把 mongo 驱动的错误转为客户端错误。
func mongoErr(db *app.Database, err error) error {
	return newErr(1105, "HY000", "query on database '%s': %s", db.Name, err.Error())
}

// mongoColumn 是采样得到的一列。
type mongoColumn struct {
	name     string
	typ      string // MySQL 列类型
	bsonType string // BSON 类型，混合类型为 mixed
}

// mongoSampleSize 是推断表结构时读取的文档数：取集合中最先返回的这些文档，所以只出现在其余文档中的字段看不到。
const mongoSampleSize = 200

// mongoCheckCollection 检查集合是否存在，不存在时返回 1146。用于 SHOW 语句；SELECT 不检查集合是否存在，
// 与 mongo 一致，查询不存在的集合得到空结果。
func mongoCheckCollection(ctx context.Context, db *app.Database, coll string) error {
	names, err := db.Mongo.Database(db.Schema).ListCollectionNames(ctx, bson.D{{Key: "name", Value: coll}})
	if err != nil {
		return mongoErr(db, err)
	}
	if len(names) == 0 {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, coll)
	}
	return nil
}

// mongoShowColumns 返回集合的列，集合不存在时返回 1146。
func mongoShowColumns(ctx context.Context, db *app.Database, coll string) ([]mongoColumn, error) {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if err := mongoCheckCollection(qctx, db, coll); err != nil {
		return nil, err
	}
	return mongoColumns(qctx, db, coll)
}

// mongoColumns 采样集合的前 mongoSampleSize 个文档，推断表结构：子文档展开为 a.b 形式的列，数组与空子文档为 json，
// 同一字段在不同文档中类型不同时取较宽的数值类型，其余为 json。_id 排在最前，其余按名称排序。
func mongoColumns(ctx context.Context, db *app.Database, coll string) ([]mongoColumn, error) {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	cur, err := db.Mongo.Database(db.Schema).Collection(coll).Find(qctx, bson.D{}, options.Find().SetLimit(mongoSampleSize))
	if err != nil {
		return nil, mongoErr(db, err)
	}
	var docs []bson.D
	if err := cur.All(qctx, &docs); err != nil {
		return nil, mongoErr(db, err)
	}
	return mongoInferColumns(docs), nil
}

// mongoInferColumns 由样本文档推断列，规则见 mongoColumns。没有样本时只有 _id。
func mongoInferColumns(docs []bson.D) []mongoColumn {
	found := map[string]mongoColumn{}
	var walk func(prefix string, d bson.D)
	walk = func(prefix string, d bson.D) {
		for _, e := range d {
			name := prefix + e.Key
			if sub, ok := e.Value.(bson.D); ok && len(sub) > 0 {
				walk(name+".", sub)
				continue
			}
			typ, bsonType := mongoValueType(e.Value)
			col := mongoColumn{name, typ, bsonType}
			old, ok := found[name]
			switch {
			case !ok || old.bsonType == "null":
				found[name] = col
			case bsonType == "null" || old.bsonType == bsonType:
			case mongoNumRank[old.bsonType] > 0 && mongoNumRank[bsonType] > 0:
				if mongoNumRank[bsonType] > mongoNumRank[old.bsonType] {
					found[name] = col
				}
			default:
				found[name] = mongoColumn{name, "json", "mixed"}
			}
		}
	}
	for _, d := range docs {
		walk("", d)
	}
	if _, ok := found["_id"]; !ok {
		found["_id"] = mongoColumn{"_id", "varchar(24)", "objectId"}
	}
	cols := make([]mongoColumn, 0, len(found))
	for _, name := range slices.Sorted(maps.Keys(found)) {
		if name != "_id" {
			cols = append(cols, found[name])
		}
	}
	if id, ok := found["_id"]; ok {
		cols = slices.Insert(cols, 0, id)
	}
	return cols
}

// mongoNumRank 是数值类型的宽窄，类型不同的数值合并时取较宽的。
var mongoNumRank = map[string]int{"int": 1, "long": 2, "double": 3, "decimal": 4}

// mongoValueType 把 BSON 值的类型映射为 MySQL 列类型与 BSON 类型名。没有对应类型的（数组、子文档、其它）用 json 或 text。
func mongoValueType(v any) (typ, bsonType string) {
	switch x := v.(type) {
	case nil:
		return "json", "null"
	case string:
		return "text", "string"
	case int32:
		return "int", "int"
	case int64:
		return "bigint", "long"
	case float64:
		return "double", "double"
	case bson.Decimal128:
		return "decimal(65,30)", "decimal"
	case bool:
		return "tinyint(1)", "bool"
	case bson.DateTime:
		return "datetime(3)", "date"
	case bson.Timestamp:
		return "datetime", "timestamp"
	case bson.ObjectID:
		return "varchar(24)", "objectId"
	case bson.Binary:
		if x.Subtype == bson.TypeBinaryUUID && len(x.Data) == 16 {
			return "varchar(36)", "uuid"
		}
		return "blob", "binData"
	case bson.A:
		return "json", "array"
	case bson.D:
		return "json", "object"
	}
	return "text", "other"
}

// mongoNorm 把 BSON 值规范为 es 的 _source 中的形式，使表达式求值、结果转换可以复用 es 的实现（esValue、esCell）：
// 数字为 json.Number（保留精度），子文档为 map，数组为 []any，ObjectId 为十六进制串，日期为 'YYYY-MM-DD HH:MM:SS.fff'（UTC），
// UUID 为带连字符的文本，其余二进制为原始字节，Decimal128 为数字；NaN、Infinity 没有 JSON 数字形式，取文本。
func mongoNorm(v any) any {
	switch x := v.(type) {
	case nil, string, bool, json.Number:
		return x
	case int32:
		return json.Number(strconv.FormatInt(int64(x), 10))
	case int64:
		return json.Number(strconv.FormatInt(x, 10))
	case float64:
		s := strconv.FormatFloat(x, 'g', -1, 64)
		if json.Valid([]byte(s)) {
			return json.Number(formatFloat(x))
		}
		return s
	case bson.Decimal128:
		s := x.String()
		if json.Valid([]byte(s)) {
			return json.Number(s)
		}
		return s
	case bson.ObjectID:
		return x.Hex()
	case bson.DateTime:
		return x.Time().UTC().Format("2006-01-02 15:04:05.000")
	case bson.Timestamp:
		return time.Unix(int64(x.T), 0).UTC().Format(time.DateTime)
	case bson.Binary:
		if x.Subtype == bson.TypeBinaryUUID && len(x.Data) == 16 {
			h := hex.EncodeToString(x.Data)
			return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
		}
		return string(x.Data)
	case bson.Regex:
		return "/" + x.Pattern + "/" + x.Options
	case bson.D:
		m := make(map[string]any, len(x))
		for _, e := range x {
			m[e.Key] = mongoNorm(e.Value)
		}
		return m
	case bson.M:
		return mongoNorm(map[string]any(x))
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = mongoNorm(e)
		}
		return m
	case bson.A:
		return mongoNorm([]any(x))
	case []any:
		list := make([]any, len(x))
		for i, e := range x {
			list[i] = mongoNorm(e)
		}
		return list
	}
	return fmt.Sprint(v)
}

// mongoIndexRows 返回 SHOW INDEX 的行：每个索引的每个键一行。键值为 1、-1 时是升序、降序（Collation 为 A、D），
// 其余（text、hashed、2dsphere 等）是特殊索引，Collation 为 NULL，Index_type 取对应的 FULLTEXT、HASH、SPATIAL。
// _id_ 索引没有 unique 标记，但是唯一的。集合不存在时返回 1146（驱动对不存在的集合返回空列表，所以先检查）。
func mongoIndexRows(ctx context.Context, db *app.Database, coll string) ([][]sql.NullString, error) {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if err := mongoCheckCollection(qctx, db, coll); err != nil {
		return nil, err
	}
	cur, err := db.Mongo.Database(db.Schema).Collection(coll).Indexes().List(qctx)
	if err != nil {
		return nil, mongoErr(db, err)
	}
	var specs []struct {
		Name    string `bson:"name"`
		Key     bson.D `bson:"key"`
		Unique  bool   `bson:"unique"`
		Sparse  bool   `bson:"sparse"`
		TTL     any    `bson:"expireAfterSeconds"`
		Partial any    `bson:"partialFilterExpression"`
	}
	if err := cur.All(qctx, &specs); err != nil {
		return nil, mongoErr(db, err)
	}
	s := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
	var rows [][]sql.NullString
	for _, sp := range specs {
		unique := sp.Unique || sp.Name == "_id_"
		var notes []string
		if sp.Sparse {
			notes = append(notes, "sparse")
		}
		if sp.TTL != nil {
			notes = append(notes, "ttl")
		}
		if sp.Partial != nil {
			notes = append(notes, "partial")
		}
		nonUnique := "1"
		if unique {
			nonUnique = "0"
		}
		for i, k := range sp.Key {
			collation, typ := sql.NullString{}, "BTREE"
			switch v := k.Value.(type) {
			case string:
				typ = map[string]string{"text": "FULLTEXT", "hashed": "HASH", "2dsphere": "SPATIAL", "2d": "SPATIAL"}[v]
				if typ == "" {
					typ = "BTREE"
				}
			case int32, int64, float64:
				if n, _ := strconv.ParseFloat(fmt.Sprint(v), 64); n < 0 {
					collation = s("D")
				} else {
					collation = s("A")
				}
			}
			rows = append(rows, []sql.NullString{s(coll), s(nonUnique), s(sp.Name), s(strconv.Itoa(i + 1)), s(k.Key), collation,
				{}, {}, {}, s("YES"), s(typ), s(""), s(strings.Join(notes, ", ")), s("YES"), {}})
		}
	}
	return rows, nil
}

// mongoTableType 与 SHOW FULL TABLES 的 Table_type 一致：视图为 VIEW，其余为 BASE TABLE。
func mongoTableType(collType string) string {
	if collType == "view" {
		return "VIEW"
	}
	return "BASE TABLE"
}

// showMongoCollections 处理 mongo 库的 SHOW [FULL] TABLES 和 SHOW TABLE STATUS：集合当作表，按名称排序，
// 以 system. 开头的内部集合不列出。LIKE 在网关侧按 MySQL 规则匹配。
// SHOW TABLE STATUS 的列同 es（esStatusCols）：Rows 为文档数，Avg_row_length 为平均文档大小，Data_length 为数据大小，
// 分片集群中它们是各分片之和，此时 Comment 为 shards=N；Create_time 为 NULL，视图没有统计信息，对应单元格为 NULL。
// 统计信息逐个集合用 $collStats 读取，集合很多时较慢。
func (c *conn) showMongoCollections(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	cur, err := db.Mongo.Database(db.Schema).ListCollections(qctx, bson.D{})
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	var found []struct {
		Name string `bson:"name"`
		Type string `bson:"type"`
	}
	if err := cur.All(qctx, &found); err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	var re *regexp.Regexp
	if hasLike {
		re = likeRegexp(like)
	}
	list := found[:0]
	for _, f := range found {
		if !strings.HasPrefix(f.Name, "system.") && (re == nil || re.MatchString(f.Name)) {
			list = append(list, f)
		}
	}
	slices.SortFunc(list, func(a, b struct {
		Name string `bson:"name"`
		Type string `bson:"type"`
	}) int {
		return strings.Compare(a.Name, b.Name)
	})
	s := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }

	if !status {
		col := "Tables_in_" + db.Name
		if hasLike {
			col += " (" + like + ")"
		}
		cols := []string{col}
		if full {
			cols = append(cols, "Table_type")
		}
		rows := make([][]sql.NullString, 0, len(list))
		for _, f := range list {
			row := []sql.NullString{s(f.Name)}
			if full {
				row = append(row, s(mongoTableType(f.Type)))
			}
			rows = append(rows, row)
		}
		return c.writeResultSet(cols, rows)
	}

	rows := make([][]sql.NullString, 0, len(list))
	for _, f := range list {
		row := []sql.NullString{s(f.Name), s("MongoDB"), {}, {}, {}, {}, {}}
		if f.Type == "collection" {
			count, size, shards, ok := mongoStats(qctx, db, f.Name)
			if ok {
				row[2], row[4] = s(strconv.FormatInt(count, 10)), s(strconv.FormatInt(size, 10))
				if count > 0 {
					row[3] = s(strconv.FormatInt(size/count, 10))
				}
				if shards > 1 {
					row[6] = s("shards=" + strconv.Itoa(shards))
				}
			}
		}
		rows = append(rows, row)
	}
	return c.writeResultSet(esStatusCols, rows)
}

// mongoStats 用 $collStats 读取集合的文档数与数据大小。分片集群的 mongos 为每个分片返回一个文档，这里求和。
// 读取失败（如没有权限）时 ok 为 false。
func mongoStats(ctx context.Context, db *app.Database, coll string) (count, size int64, shards int, ok bool) {
	cur, err := db.Mongo.Database(db.Schema).Collection(coll).Aggregate(ctx,
		[]bson.D{{{Key: "$collStats", Value: bson.D{{Key: "storageStats", Value: bson.D{}}}}}})
	if err != nil {
		return 0, 0, 0, false
	}
	var stats []struct {
		StorageStats struct {
			Count any `bson:"count"`
			Size  any `bson:"size"`
		} `bson:"storageStats"`
	}
	if err := cur.All(ctx, &stats); err != nil || len(stats) == 0 {
		return 0, 0, 0, false
	}
	toInt := func(v any) int64 {
		switch n := v.(type) {
		case int32:
			return int64(n)
		case int64:
			return n
		case float64:
			return int64(n)
		}
		return 0
	}
	for _, st := range stats {
		count += toInt(st.StorageStats.Count)
		size += toInt(st.StorageStats.Size)
	}
	return count, size, len(stats), true
}
