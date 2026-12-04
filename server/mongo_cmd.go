package server

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// mongoShell 是解析后的 mongo shell 语句：要么是 db.adminCommand / db.runCommand，
// 要么是 db.<collection>.<method>(...)[.<chain>(...)]。
type mongoShell struct {
	admin  bool   // adminCommand
	cmd    bson.D // adminCommand / runCommand 的文档；非空表示命令形式
	coll   string
	method string
	args   []any
	limit  *int64
	skip   *int64
	sort   bson.D
	upsert bool // updateOne / updateMany 的 options.upsert
}

// forwardMongoShell 执行 mongo shell 语句。结果转为 MySQL 结果集：文档顶层字段为列，
// 对象/数组字段值为 JSON 字符串（见 mongoShellDocs）。与 SQL→mongo 转换无关。
func (c *conn) forwardMongoShell(ctx context.Context, db *app.Database, st *mongoShell) error {
	if st.cmd != nil {
		return c.forwardMongoCmd(ctx, db, st.admin, st.cmd)
	}
	switch st.method {
	case "find":
		return c.mongoShellFind(ctx, db, st, false)
	case "findOne":
		return c.mongoShellFind(ctx, db, st, true)
	case "countDocuments":
		return c.mongoShellCountDocuments(ctx, db, st)
	case "updateOne":
		return c.mongoShellUpdateOne(ctx, db, st, false)
	case "updateMany":
		return c.mongoShellUpdateOne(ctx, db, st, true)
	case "replaceOne":
		return c.mongoShellReplaceOne(ctx, db, st)
	case "insertOne":
		return c.mongoShellInsertOne(ctx, db, st)
	case "insertMany":
		return c.mongoShellInsertMany(ctx, db, st)
	case "deleteOne":
		return c.mongoShellDeleteOne(ctx, db, st, false)
	case "deleteMany":
		return c.mongoShellDeleteOne(ctx, db, st, true)
	case "drop":
		return c.mongoShellDrop(ctx, db, st)
	default:
		return newErr(1105, "HY000", "mongo shell method 'db.%s.%s' is not supported", st.coll, st.method)
	}
}

// forwardMongoCmd 处理 db.adminCommand / db.runCommand。
func (c *conn) forwardMongoCmd(ctx context.Context, db *app.Database, admin bool, cmd bson.D) error {
	if len(cmd) == 0 {
		return syntaxErr("{}")
	}
	name := cmd[0].Key
	if mongoCmdBanned[strings.ToLower(name)] {
		return newErr(1105, "HY000", "command '%s' is not supported", name)
	}
	if err := c.require(ctx, mongoCmdNeed(name)); err != nil {
		return err
	}
	target := db.Schema
	if admin {
		target = "admin"
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	var res bson.D
	if err := db.Mongo.Database(target).RunCommand(qctx, cmd).Decode(&res); err != nil {
		return mongoErr(db, err)
	}
	return c.writeResultSet(mongoShellDocs([]bson.D{res}))
}

// mongoShellCountDocuments 执行 db.coll.countDocuments([filter])，需要 READ。
// 结果为一行一列 n（文档数）；集合不存在时为 0，与 mongo 一致。不支持 options 与链式调用。
func (c *conn) mongoShellCountDocuments(ctx context.Context, db *app.Database, st *mongoShell) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	filter := bson.D{}
	// parseMongoShell 已保证 args 至多一个文档（或 null）
	if len(st.args) >= 1 && st.args[0] != nil {
		filter = st.args[0].(bson.D)
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	n, err := db.Mongo.Database(db.Schema).Collection(st.coll).CountDocuments(qctx, filter)
	if err != nil {
		return mongoErr(db, err)
	}
	return c.writeResultSet([]string{"n"}, [][]sql.NullString{{
		{String: strconv.FormatInt(n, 10), Valid: true},
	}})
}

// mongoShellUpdateOne 执行 db.coll.updateOne / updateMany(filter, update[, options])，需要 WRITE。
// 返回一行结果集，列为 acknowledged、modifiedCount、matchedCount、upsertedCount；仅当实际 upsert 插入时才多一列 upsertedId（新文档 _id），
// 未插入时没有该字段（不是 NULL），与直连 mongo 一致。无匹配时 matchedCount 为 0；匹配但值未变化时 matchedCount 为 1、modifiedCount 为 0。
// options 目前仅支持 upsert；不支持链式调用。多文档不是原子的：遇到错误时之前的文档可能已更新。
func (c *conn) mongoShellUpdateOne(ctx context.Context, db *app.Database, st *mongoShell, many bool) error {
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	// parseMongoShell 已保证 args 为 filter、update 两个文档，以及可选的 options
	coll := db.Mongo.Database(db.Schema).Collection(st.coll)
	var res *mongo.UpdateResult
	var err error
	if many {
		opts := options.UpdateMany().SetUpsert(st.upsert)
		res, err = coll.UpdateMany(qctx, st.args[0], st.args[1], opts)
	} else {
		opts := options.UpdateOne().SetUpsert(st.upsert)
		res, err = coll.UpdateOne(qctx, st.args[0], st.args[1], opts)
	}
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return newErr(1062, "23000", "Duplicate entry on database '%s': %s", db.Name, err.Error())
		}
		return mongoErr(db, err)
	}
	return c.writeMongoUpdateResult(res)
}

// mongoShellReplaceOne 执行 db.coll.replaceOne(filter, replacement)，需要 WRITE。
// 用整份文档替换匹配的第一个文档（不是 $set 局部更新）。返回一行结果集，字段与 updateOne 相同：
// acknowledged、modifiedCount、matchedCount、upsertedCount；仅当实际 upsert 插入时才多一列 upsertedId。
// 不支持 options（如 upsert）与链式调用。
func (c *conn) mongoShellReplaceOne(ctx context.Context, db *app.Database, st *mongoShell) error {
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	// parseMongoShell 已保证 args 为 filter、replacement 两个文档
	res, err := db.Mongo.Database(db.Schema).Collection(st.coll).ReplaceOne(qctx, st.args[0], st.args[1])
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return newErr(1062, "23000", "Duplicate entry on database '%s': %s", db.Name, err.Error())
		}
		return mongoErr(db, err)
	}
	return c.writeMongoUpdateResult(res)
}

// writeMongoUpdateResult 把 UpdateResult 写成与直连 mongo 一致的一行结果集：
// acknowledged、modifiedCount、matchedCount、upsertedCount；仅当 UpsertedID 非空时附加 upsertedId。
func (c *conn) writeMongoUpdateResult(res *mongo.UpdateResult) error {
	ack := "false"
	if res.Acknowledged {
		ack = "true"
	}
	cols := []string{"acknowledged", "modifiedCount", "matchedCount", "upsertedCount"}
	row := []sql.NullString{
		{String: ack, Valid: true},
		{String: strconv.FormatInt(res.ModifiedCount, 10), Valid: true},
		{String: strconv.FormatInt(res.MatchedCount, 10), Valid: true},
		{String: strconv.FormatInt(res.UpsertedCount, 10), Valid: true},
	}
	if res.UpsertedID != nil {
		cols = append(cols, "upsertedId")
		row = append(row, esCell(mongoNorm(res.UpsertedID)))
	}
	return c.writeResultSet(cols, [][]sql.NullString{row})
}

// mongoShellDrop 执行 db.coll.drop()，需要 ADMIN。删除整个集合；集合不存在时返回 false（不是 1146），与 mongo 一致。
// 返回一行一列 ok（true/false）。不支持参数与链式调用。
func (c *conn) mongoShellDrop(ctx context.Context, db *app.Database, st *mongoShell) error {
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	names, err := db.Mongo.Database(db.Schema).ListCollectionNames(qctx, bson.D{{Key: "name", Value: st.coll}})
	if err != nil {
		return mongoErr(db, err)
	}
	ok := "false"
	if len(names) > 0 {
		if err := db.Mongo.Database(db.Schema).Collection(st.coll).Drop(qctx); err != nil {
			return mongoErr(db, err)
		}
		ok = "true"
	}
	return c.writeResultSet([]string{"ok"}, [][]sql.NullString{{{String: ok, Valid: true}}})
}

// mongoShellDeleteOne 执行 db.coll.deleteOne / deleteMany(filter)，需要 WRITE。
// 返回一行结果集，列为 acknowledged、deletedCount，与直连 mongo 一致。无匹配时 deletedCount 为 0。
// filter 必须非空（解析阶段已校验），避免误清空集合。不支持 options 与链式调用。
// deleteMany 多文档不是原子的：遇到错误时之前的文档可能已删除。
func (c *conn) mongoShellDeleteOne(ctx context.Context, db *app.Database, st *mongoShell, many bool) error {
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	// parseMongoShell 已保证 args 为一个非空 filter 文档
	coll := db.Mongo.Database(db.Schema).Collection(st.coll)
	var res *mongo.DeleteResult
	var err error
	if many {
		res, err = coll.DeleteMany(qctx, st.args[0])
	} else {
		res, err = coll.DeleteOne(qctx, st.args[0])
	}
	if err != nil {
		return mongoErr(db, err)
	}
	ack := "false"
	if res.Acknowledged {
		ack = "true"
	}
	return c.writeResultSet(
		[]string{"acknowledged", "deletedCount"},
		[][]sql.NullString{{
			{String: ack, Valid: true},
			{String: strconv.FormatInt(res.DeletedCount, 10), Valid: true},
		}},
	)
}

// mongoShellInsertOne 执行 db.coll.insertOne(doc)，需要 WRITE。集合不存在时自动创建，与 mongo 一致。
// 重复 _id 返回 1062，与 INSERT 一致；成功返回影响 1 行。
func (c *conn) mongoShellInsertOne(ctx context.Context, db *app.Database, st *mongoShell) error {
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	// parseMongoShell 已保证 args 只有一个文档
	if _, err := db.Mongo.Database(db.Schema).Collection(st.coll).InsertOne(qctx, st.args[0]); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return newErr(1062, "23000", "Duplicate entry on database '%s': %s", db.Name, err.Error())
		}
		return mongoErr(db, err)
	}
	return c.writeOK(1)
}

// mongoShellInsertMany 执行 db.coll.insertMany([doc, ...])，需要 WRITE。集合不存在时自动创建，与 mongo 一致。
// 重复 _id 返回 1062，与 INSERT 一致；成功返回影响行数为写入文档数。多文档不是原子的：遇到错误时之前的文档可能已写入。
func (c *conn) mongoShellInsertMany(ctx context.Context, db *app.Database, st *mongoShell) error {
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	// parseMongoShell 已保证 args 只有一个文档数组
	arr := st.args[0].(bson.A)
	docs := make([]any, len(arr))
	copy(docs, arr)
	res, err := db.Mongo.Database(db.Schema).Collection(st.coll).InsertMany(qctx, docs)
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return newErr(1062, "23000", "Duplicate entry on database '%s': %s", db.Name, err.Error())
		}
		return mongoErr(db, err)
	}
	return c.writeOK(uint64(len(res.InsertedIDs)))
}

// mongoShellFind 执行 db.coll.find / findOne。未指定 .limit 时最多返回 max_query_limit 条。
func (c *conn) mongoShellFind(ctx context.Context, db *app.Database, st *mongoShell, one bool) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	filter, projection, err := mongoFindArgs(st.args)
	if err != nil {
		return err
	}
	maxLim := maxLimit.cur.Load()
	var lim int64 = maxLim
	if st.limit != nil {
		if *st.limit > maxLim {
			return newErr(1105, "HY000", "limit %d exceeds the maximum allowed %d (max_query_limit)", *st.limit, maxLim)
		}
		if *st.limit < 0 {
			return newErr(1064, "42000", "limit must be non-negative")
		}
		lim = *st.limit
	}
	if st.skip != nil && *st.skip > maxOffset.cur.Load() {
		return newErr(1105, "HY000", "skip %d exceeds the maximum allowed %d (max_query_offset)", *st.skip, maxOffset.cur.Load())
	}
	if one {
		lim = 1
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	opts := options.Find().SetLimit(lim)
	if projection != nil {
		opts.SetProjection(projection)
	}
	if st.sort != nil {
		opts.SetSort(st.sort)
	}
	if st.skip != nil {
		opts.SetSkip(*st.skip)
	}
	cur, err := db.Mongo.Database(db.Schema).Collection(st.coll).Find(qctx, filter, opts)
	if err != nil {
		return mongoErr(db, err)
	}
	defer cur.Close(qctx)
	var docs []bson.D
	if err := cur.All(qctx, &docs); err != nil {
		return mongoErr(db, err)
	}
	if len(docs) == 0 {
		// 无匹配：返回零行结果集；无投影时表头空白（与集合是否存在无关）。
		return c.writeResultSet(mongoShellEmptyCols(projection), nil)
	}
	return c.writeResultSet(mongoShellDocs(docs))
}

// mongoShellEmptyCols 决定 find/findOne 无匹配时的结果集列：有非空 projection 用其字段；
// 否则用一个只含空格的列名——协议不允许零列，空列名又会被客户端显示成 field1，
// 空格列名在客户端表现为表头空白的空表（集合存在与否都一样）。空投影 {} 与省略投影相同。
func mongoShellEmptyCols(projection any) []string {
	if d, ok := projection.(bson.D); ok && len(d) > 0 {
		if cols := mongoProjectionCols(d); len(cols) > 0 {
			return cols
		}
	}
	return []string{" "}
}

// mongoProjectionCols 从 find 的 projection 取出要包含的字段名（值为真的键；_id 默认包含，显式 _id:0 则去掉）。
func mongoProjectionCols(projection any) []string {
	d, ok := projection.(bson.D)
	if !ok {
		return nil
	}
	includeID := true
	var cols []string
	for _, e := range d {
		if e.Key == "_id" {
			includeID = mongoProjTruthy(e.Value)
			continue
		}
		if mongoProjTruthy(e.Value) {
			cols = append(cols, e.Key)
		}
	}
	if includeID {
		cols = append([]string{"_id"}, cols...)
	}
	return cols
}

func mongoProjTruthy(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int32:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	}
	return false
}

// mongoShellDocs 把 BSON 文档列表转为 MySQL 结果集：列名为各文档顶层字段的并集
//（_id 优先，其余按名字排序，避免 BSON 字段序/更新后字段序漂移导致列序不稳定），
// 标量按文本输出，对象与数组直接为 JSON 字符串（与 esCell 一致）。docs 必须非空（空结果见 mongoShellEmptyCols）。
func mongoShellDocs(docs []bson.D) (cols []string, rows [][]sql.NullString) {
	if len(docs) == 0 {
		return nil, nil
	}
	seen := map[string]bool{}
	for _, d := range docs {
		for _, e := range d {
			seen[e.Key] = true
		}
	}
	names := make([]string, 0, len(seen))
	for k := range seen {
		if k != "_id" {
			names = append(names, k)
		}
	}
	slices.Sort(names)
	if seen["_id"] {
		cols = append([]string{"_id"}, names...)
	} else {
		cols = names
	}
	rows = make([][]sql.NullString, 0, len(docs))
	for _, d := range docs {
		m, _ := mongoNorm(d).(map[string]any)
		row := make([]sql.NullString, len(cols))
		for i, col := range cols {
			if v, ok := m[col]; ok {
				row[i] = esCell(v)
			}
		}
		rows = append(rows, row)
	}
	return cols, rows
}

func mongoFindArgs(args []any) (filter bson.D, projection any, err error) {
	filter = bson.D{}
	if len(args) > 2 {
		return nil, nil, newErr(1064, "42000", "find takes at most 2 arguments")
	}
	if len(args) >= 1 {
		if args[0] == nil {
			filter = bson.D{}
		} else if d, ok := args[0].(bson.D); ok {
			filter = d
		} else {
			return nil, nil, newErr(1064, "42000", "find filter must be a document")
		}
	}
	if len(args) >= 2 {
		switch args[1].(type) {
		case bson.D, bson.A, nil:
			projection = args[1]
		default:
			return nil, nil, newErr(1064, "42000", "find projection must be a document")
		}
	}
	return filter, projection, nil
}

// mongoCmdBanned 屏蔽会破坏连接池复用或全局危险的命令，与权限无关。
var mongoCmdBanned = map[string]bool{
	"shutdown": true, "logout": true, "authenticate": true,
	"saslstart": true, "saslcontinue": true,
	"aborttransaction": true, "committransaction": true, "starttransaction": true,
	"getmore": true, // 游标绑定连接，连接池中不能用
}

// mongoCmdNeed 按命令首字段决定权限：只读类要 READ，写入类要 WRITE，其余要 ADMIN。
func mongoCmdNeed(name string) perm {
	switch strings.ToLower(name) {
	case "hello", "ping", "buildinfo", "ismaster", "connectionstatus",
		"listcollections", "listindexes", "listdatabases", "collstats", "dbstats",
		"datasize", "distinct", "count", "find", "aggregate", "explain",
		"getcmdlineopts", "hostinfo", "serverstatus", "top", "whatsmyuri":
		return permRead
	case "insert", "update", "delete", "findandmodify", "create", "createindexes",
		"createindex", "dropindexes", "dropindex", "renamecollection":
		return permWrite
	default:
		return permAdmin
	}
}

// parseMongoShell 识别 db.adminCommand / db.runCommand / db.<coll>.<method>(...)。
// 不是 shell 语法时 ok 为 false（交给 SQL 路径）；是 shell 语法但解析失败时返回 err。
// toks 非空且已去掉结尾的 ;。
func parseMongoShell(toks []token) (st *mongoShell, ok bool, err error) {
	if len(toks) < 4 || toks[0].kind != 'w' || toks[0].text != "db" ||
		toks[1].kind != 'y' || toks[1].text != "." || !isIdentToken(toks[2]) {
		return nil, false, nil
	}
	p := &parser{toks: toks, pos: 3}
	name := toks[2].text

	// db.adminCommand({...}) / db.runCommand({...})
	if name == "adminCommand" || name == "runCommand" {
		if !p.sym("(") {
			return nil, true, syntaxErr(p.peek().text)
		}
		v, err := p.mongoLit()
		if err != nil {
			return nil, true, err
		}
		doc, okDoc := v.(bson.D)
		if !okDoc {
			return nil, true, newErr(1064, "42000", "command argument must be a document")
		}
		if !p.sym(")") {
			return nil, true, syntaxErr(p.peek().text)
		}
		if !p.done() {
			return nil, true, syntaxErr(p.peek().text)
		}
		return &mongoShell{admin: name == "adminCommand", cmd: doc}, true, nil
	}

	// db.<coll>.<method>(...)[.<chain>(...)]
	if !p.sym(".") {
		return nil, true, newErr(1105, "HY000", "mongo shell method 'db.%s' is not supported", name)
	}
	m := p.next()
	if !isIdentToken(m) || m.text == "" {
		return nil, true, syntaxErr(m.text)
	}
	st = &mongoShell{coll: name, method: m.text}
	args, err := p.mongoCallArgs()
	if err != nil {
		return nil, true, err
	}
	st.args = args
	chained := false
	for p.sym(".") {
		chained = true
		ch := p.next()
		if !isIdentToken(ch) {
			return nil, true, syntaxErr(ch.text)
		}
		chArgs, err := p.mongoCallArgs()
		if err != nil {
			return nil, true, err
		}
		if err := st.applyChain(ch.text, chArgs); err != nil {
			return nil, true, err
		}
	}
	if !p.done() {
		return nil, true, syntaxErr(p.peek().text)
	}
	switch st.method {
	case "find", "findOne":
	case "countDocuments":
		if len(args) > 1 {
			return nil, true, newErr(1064, "42000", "countDocuments takes at most 1 argument")
		}
		if len(args) == 1 && args[0] != nil {
			if _, ok := args[0].(bson.D); !ok {
				return nil, true, newErr(1064, "42000", "countDocuments filter must be a document")
			}
		}
		if chained {
			return nil, true, newErr(1105, "HY000", "chain after 'db.%s.countDocuments' is not supported", st.coll)
		}
	case "updateOne", "updateMany":
		if len(args) < 2 || len(args) > 3 {
			return nil, true, newErr(1064, "42000", "%s takes 2 or 3 arguments", st.method)
		}
		if _, ok := args[0].(bson.D); !ok {
			return nil, true, newErr(1064, "42000", "%s filter must be a document", st.method)
		}
		if _, ok := args[1].(bson.D); !ok {
			return nil, true, newErr(1064, "42000", "%s update must be a document", st.method)
		}
		if len(args) == 3 {
			opts, ok := args[2].(bson.D)
			if !ok {
				return nil, true, newErr(1064, "42000", "%s options must be a document", st.method)
			}
			for _, e := range opts {
				switch e.Key {
				case "upsert":
					b, ok := e.Value.(bool)
					if !ok {
						return nil, true, newErr(1064, "42000", "upsert must be a boolean")
					}
					st.upsert = b
				default:
					return nil, true, newErr(1105, "HY000", "%s option '%s' is not supported", st.method, e.Key)
				}
			}
		}
		if chained {
			return nil, true, newErr(1105, "HY000", "chain after 'db.%s.%s' is not supported", st.coll, st.method)
		}
	case "replaceOne":
		if len(args) != 2 {
			return nil, true, newErr(1064, "42000", "replaceOne takes 2 arguments")
		}
		if _, ok := args[0].(bson.D); !ok {
			return nil, true, newErr(1064, "42000", "replaceOne filter must be a document")
		}
		if _, ok := args[1].(bson.D); !ok {
			return nil, true, newErr(1064, "42000", "replaceOne replacement must be a document")
		}
		if chained {
			return nil, true, newErr(1105, "HY000", "chain after 'db.%s.replaceOne' is not supported", st.coll)
		}
	case "deleteOne", "deleteMany":
		if len(args) != 1 {
			return nil, true, newErr(1064, "42000", "%s takes 1 argument", st.method)
		}
		filter, ok := args[0].(bson.D)
		if !ok {
			return nil, true, newErr(1064, "42000", "%s filter must be a document", st.method)
		}
		if len(filter) == 0 {
			return nil, true, newErr(1064, "42000", "%s filter must not be empty", st.method)
		}
		if chained {
			return nil, true, newErr(1105, "HY000", "chain after 'db.%s.%s' is not supported", st.coll, st.method)
		}
	case "insertOne":
		if len(args) != 1 {
			return nil, true, newErr(1064, "42000", "insertOne takes 1 argument")
		}
		if _, ok := args[0].(bson.D); !ok {
			return nil, true, newErr(1064, "42000", "insertOne argument must be a document")
		}
		if chained {
			return nil, true, newErr(1105, "HY000", "chain after 'db.%s.insertOne' is not supported", st.coll)
		}
	case "insertMany":
		if len(args) != 1 {
			return nil, true, newErr(1064, "42000", "insertMany takes 1 argument")
		}
		arr, ok := args[0].(bson.A)
		if !ok {
			return nil, true, newErr(1064, "42000", "insertMany argument must be an array")
		}
		if len(arr) == 0 {
			return nil, true, newErr(1064, "42000", "insertMany array must not be empty")
		}
		for _, v := range arr {
			if _, ok := v.(bson.D); !ok {
				return nil, true, newErr(1064, "42000", "insertMany array elements must be documents")
			}
		}
		if chained {
			return nil, true, newErr(1105, "HY000", "chain after 'db.%s.insertMany' is not supported", st.coll)
		}
	case "drop":
		if len(args) != 0 {
			return nil, true, newErr(1064, "42000", "drop takes no arguments")
		}
		if chained {
			return nil, true, newErr(1105, "HY000", "chain after 'db.%s.drop' is not supported", st.coll)
		}
	default:
		return nil, true, newErr(1105, "HY000", "mongo shell method 'db.%s.%s' is not supported", st.coll, st.method)
	}
	return st, true, nil
}

func (st *mongoShell) applyChain(name string, args []any) error {
	switch name {
	case "limit":
		n, err := mongoChainInt(name, args)
		if err != nil {
			return err
		}
		st.limit = &n
	case "skip":
		n, err := mongoChainInt(name, args)
		if err != nil {
			return err
		}
		st.skip = &n
	case "sort":
		if len(args) != 1 {
			return newErr(1064, "42000", "sort takes 1 argument")
		}
		d, ok := args[0].(bson.D)
		if !ok {
			return newErr(1064, "42000", "sort argument must be a document")
		}
		st.sort = d
	default:
		return newErr(1105, "HY000", "mongo shell chain '.%s' is not supported", name)
	}
	return nil
}

func mongoChainInt(name string, args []any) (int64, error) {
	if len(args) != 1 {
		return 0, newErr(1064, "42000", "%s takes 1 argument", name)
	}
	switch n := args[0].(type) {
	case int32:
		return int64(n), nil
	case int64:
		return n, nil
	case float64:
		if n != float64(int64(n)) {
			return 0, newErr(1064, "42000", "%s argument must be an integer", name)
		}
		return int64(n), nil
	default:
		return 0, newErr(1064, "42000", "%s argument must be an integer", name)
	}
}

// mongoCallArgs 解析 (...) 参数列表。
func (p *parser) mongoCallArgs() ([]any, error) {
	if !p.sym("(") {
		return nil, syntaxErr(p.peek().text)
	}
	if p.sym(")") {
		return nil, nil
	}
	var args []any
	for {
		v, err := p.mongoLit()
		if err != nil {
			return nil, err
		}
		args = append(args, v)
		if p.sym(")") {
			return args, nil
		}
		if !p.sym(",") {
			return nil, syntaxErr(p.peek().text)
		}
		if p.sym(")") { // 允许尾逗号
			return args, nil
		}
	}
}

// mongoLit 解析 JS 风格字面量：对象、数组、字符串、数字、true/false/null。
func (p *parser) mongoLit() (any, error) {
	t := p.peek()
	switch {
	case t.kind == 'y' && t.text == "{":
		return p.mongoObj()
	case t.kind == 'y' && t.text == "[":
		return p.mongoArr()
	case t.kind == 's':
		p.next()
		return t.text, nil
	case t.kind == 'n':
		p.next()
		return mongoNumber(t.text)
	case t.kind == 'y' && (t.text == "-" || t.text == "+"):
		sign := t.text
		p.next()
		n := p.next()
		if n.kind != 'n' {
			return nil, syntaxErr(n.text)
		}
		return mongoNumber(sign + n.text)
	case t.kind == 'w' && strings.EqualFold(t.text, "true"):
		p.next()
		return true, nil
	case t.kind == 'w' && strings.EqualFold(t.text, "false"):
		p.next()
		return false, nil
	case t.kind == 'w' && strings.EqualFold(t.text, "null"):
		p.next()
		return nil, nil
	case t.kind == 'w' && t.text == "new":
		return p.mongoDate()
	}
	return nil, syntaxErr(t.text)
}

// mongoDate 解析 new Date() 与 new Date('日期字符串')。无参数取当前时间；字符串按 UTC 解释（格式同 mongoParseTime）。
// 不支持数字参数（毫秒时间戳）等其它形式。
func (p *parser) mongoDate() (any, error) {
	p.next() // new
	if d := p.next(); d.kind != 'w' || d.text != "Date" {
		return nil, syntaxErr(d.text)
	}
	if !p.sym("(") {
		return nil, syntaxErr(p.peek().text)
	}
	if p.sym(")") {
		return bson.NewDateTimeFromTime(time.Now().UTC()), nil
	}
	s := p.next()
	if s.kind != 's' {
		return nil, syntaxErr(s.text)
	}
	if !p.sym(")") {
		return nil, syntaxErr(p.peek().text)
	}
	tm, ok := mongoParseTime(s.text)
	if !ok {
		return nil, newErr(1064, "42000", "invalid date '%s'", s.text)
	}
	return bson.NewDateTimeFromTime(tm), nil
}

func (p *parser) mongoObj() (bson.D, error) {
	p.next() // {
	doc := bson.D{}
	if p.sym("}") {
		return doc, nil
	}
	for {
		key, err := p.mongoKey()
		if err != nil {
			return nil, err
		}
		if !p.sym(":") {
			return nil, syntaxErr(p.peek().text)
		}
		val, err := p.mongoLit()
		if err != nil {
			return nil, err
		}
		doc = append(doc, bson.E{Key: key, Value: val})
		if p.sym("}") {
			return doc, nil
		}
		if !p.sym(",") {
			return nil, syntaxErr(p.peek().text)
		}
		if p.sym("}") { // 允许尾逗号
			return doc, nil
		}
	}
}

func (p *parser) mongoArr() (bson.A, error) {
	p.next() // [
	arr := bson.A{}
	if p.sym("]") {
		return arr, nil
	}
	for {
		val, err := p.mongoLit()
		if err != nil {
			return nil, err
		}
		arr = append(arr, val)
		if p.sym("]") {
			return arr, nil
		}
		if !p.sym(",") {
			return nil, syntaxErr(p.peek().text)
		}
		if p.sym("]") {
			return arr, nil
		}
	}
}

func (p *parser) mongoKey() (string, error) {
	t := p.next()
	switch t.kind {
	case 'w', 'i', 's':
		return t.text, nil
	case 'n':
		return t.text, nil
	}
	return "", syntaxErr(t.text)
}

func mongoNumber(s string) (any, error) {
	if strings.ContainsAny(s, ".eE") {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, syntaxErr(s)
		}
		return f, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return nil, syntaxErr(s)
	}
	if n == int64(int32(n)) {
		return int32(n), nil
	}
	return n, nil
}
