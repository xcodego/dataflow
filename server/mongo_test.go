package server

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"dataflow/app"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// mongo 库的集成测试，需要真实的 mongo，默认跳过：
//
//	DATAFLOW_TEST_RMONGO=127.0.0.1:27017 DATAFLOW_TEST_RMONGO_REPLSET=rs0 go test ./server -run MongoIntegration
//	DATAFLOW_TEST_SMONGO=127.0.0.1:27018 go test ./server -run MongoIntegration   # mongos
//
// 测试在随机命名的库里建集合，结束时删除该库。
func TestMongoIntegration(t *testing.T) {
	rmongo, smongo := os.Getenv("DATAFLOW_TEST_RMONGO"), os.Getenv("DATAFLOW_TEST_SMONGO")
	if rmongo == "" && smongo == "" {
		t.Skip("set DATAFLOW_TEST_RMONGO or DATAFLOW_TEST_SMONGO to run")
	}
	if rmongo != "" {
		extra := ""
		if rs := os.Getenv("DATAFLOW_TEST_RMONGO_REPLSET"); rs != "" {
			extra += ", replica_set='" + rs + "', read_preference='primaryPreferred'"
		}
		if u := os.Getenv("DATAFLOW_TEST_RMONGO_USER"); u != "" {
			extra += ", user='" + u + "'"
		}
		if p := os.Getenv("DATAFLOW_TEST_RMONGO_PASSWORD"); p != "" {
			extra += ", password='" + p + "'"
		}
		if from, to := os.Getenv("DATAFLOW_TEST_RMONGO_HOST_FROM"), os.Getenv("DATAFLOW_TEST_RMONGO_HOST_TO"); from != "" && to != "" {
			extra += ", host_from='" + from + "', host_to='" + to + "'"
		}
		t.Run("mongo", func(t *testing.T) { mongoScenario(t, "mongo", rmongo, extra) })
	}
	if smongo != "" {
		t.Run("mongo_shared", func(t *testing.T) { mongoScenario(t, "mongo_shared", smongo, "") })
	}
}

func mongoScenario(t *testing.T, typ, addr, extra string) {
	c, buf := newTestConn(t)
	dbName := fmt.Sprintf("dftest_%d", time.Now().UnixNano())
	got := run(t, c, buf, fmt.Sprintf("CREATE DATABASE m WITH (type='%s', host='%s', database='%s'%s)", typ, addr, dbName, extra))
	if got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	db := app.GetDatabase("m")
	if db == nil || db.Mongo == nil || db.Type != typ || db.SQL != nil || db.Redis != nil || db.ES != nil || db.Schema != dbName {
		t.Fatalf("database: %+v", db)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	t.Cleanup(func() { db.Mongo.Database(dbName).Drop(context.Background()) })

	oid := func(n int) bson.ObjectID {
		id, err := bson.ObjectIDFromHex(fmt.Sprintf("65f0c0ffee0000000000aaa%d", n))
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	day := func(s string) bson.DateTime {
		tm, err := time.Parse(time.DateTime, s)
		if err != nil {
			t.Fatal(err)
		}
		return bson.NewDateTimeFromTime(tm)
	}
	if typ == "mongo_shared" {
		// 分片集合：$collStats 在 mongos 上按分片返回多个文档，查询与采样都经过 mongos
		cmd := bson.D{{Key: "shardCollection", Value: dbName + ".logs"}, {Key: "key", Value: bson.D{{Key: "_id", Value: "hashed"}}}}
		if err := db.Mongo.Database("admin").RunCommand(ctx, cmd).Err(); err != nil {
			t.Fatalf("shard collection: %v", err)
		}
	}
	coll := db.Mongo.Database(dbName).Collection("logs")
	_, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: oid(1)}, {Key: "msg", Value: "hello world"}, {Key: "level", Value: "warn"}, {Key: "n", Value: int64(5)},
			{Key: "ok", Value: true}, {Key: "ts", Value: day("2024-01-02 03:04:05")}, {Key: "tags", Value: bson.A{"a", "b"}},
			{Key: "user", Value: bson.D{{Key: "id", Value: int32(7)}, {Key: "name", Value: "bob"}}}, {Key: "attrs", Value: bson.D{{Key: "env", Value: "prod"}}}},
		bson.D{{Key: "_id", Value: oid(2)}, {Key: "msg", Value: "Hi there"}, {Key: "level", Value: "info"}, {Key: "n", Value: int64(3)},
			{Key: "ok", Value: false}, {Key: "ts", Value: day("2024-02-01 00:00:00")}, {Key: "tags", Value: bson.A{"x"}},
			{Key: "user", Value: bson.D{{Key: "id", Value: int32(9)}}}},
		bson.D{{Key: "_id", Value: oid(3)}, {Key: "msg", Value: "foo_bar%"}, {Key: "level", Value: "info"}, {Key: "n", Value: 1.5},
			{Key: "ts", Value: day("2024-03-01 00:00:00")}, {Key: "user", Value: bson.D{{Key: "id", Value: int32(7)}}}},
		bson.D{{Key: "_id", Value: oid(4)}, {Key: "level", Value: "error"}, {Key: "n", Value: int64(10)}, {Key: "jsonText", Value: `{"a":1}`},
			{Key: "user", Value: bson.D{{Key: "id", Value: int32(7)}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coll.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "level", Value: 1}, {Key: "n", Value: -1}}}); err != nil {
		t.Fatal(err)
	}

	rows := func(sql string) [][]string {
		t.Helper()
		got := run(t, c, buf, sql)
		if got.kind != 'r' {
			t.Fatalf("%q: %+v", sql, got)
		}
		return got.rows
	}
	check := func(sql string, want [][]string) {
		t.Helper()
		if got := rows(sql); !reflect.DeepEqual(got, want) {
			t.Errorf("%q:\n got %v\nwant %v", sql, got, want)
		}
	}

	// 表与列：集合当作表，列取自采样
	check("SHOW TABLES FROM m", [][]string{{"logs"}})
	check("SHOW FULL TABLES IN m LIKE 'l%'", [][]string{{"logs", "BASE TABLE"}})
	check("SHOW TABLES FROM m LIKE 'x%'", nil)
	status := rows("SHOW TABLE STATUS FROM m")
	if len(status) != 1 || status[0][0] != "logs" || status[0][1] != "MongoDB" || status[0][2] != "4" {
		t.Errorf("table status: %v", status)
	}
	run(t, c, buf, "USE m")
	check("show collections", [][]string{{"logs"}})
	if got := run(t, c, buf, "USE m show collections"); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"logs"}}) {
		t.Errorf("USE m show collections: %+v", got)
	}
	if got := run(t, c, buf, "show collections x"); got.kind != 0xff || got.code != 1064 {
		t.Errorf("show collections extra: %+v", got)
	}
	// mongo shell 原生命令：结果为 MySQL 多列结果集，对象/数组字段为 JSON 字符串
	hello := run(t, c, buf, "db.adminCommand({ hello: 1 })")
	if hello.kind != 'r' || len(hello.rows) != 1 || !slices.Contains(hello.cols, "ok") {
		t.Errorf("adminCommand hello: %+v", hello)
	}
	ping := run(t, c, buf, "db.runCommand({ ping: 1 })")
	if ping.kind != 'r' || len(ping.rows) != 1 || !slices.Contains(ping.cols, "ok") {
		t.Errorf("runCommand ping: %+v", ping)
	}
	if got := run(t, c, buf, "USE m db.adminCommand({ hello: 1 })"); got.kind != 'r' || len(got.rows) != 1 {
		t.Errorf("USE m adminCommand: %+v", got)
	}
	found := run(t, c, buf, "db.logs.find({ level: 'warn' })")
	if found.kind != 'r' || len(found.rows) != 1 || !slices.Contains(found.cols, "msg") || !slices.Contains(found.cols, "user") {
		t.Errorf("find: %+v", found)
	} else {
		mi, ui := slices.Index(found.cols, "msg"), slices.Index(found.cols, "user")
		if found.rows[0][mi] != "hello world" || !strings.Contains(found.rows[0][ui], `"id"`) {
			t.Errorf("find cells: cols=%v row=%v", found.cols, found.rows[0])
		}
	}
	// 无匹配（集合不存在或条件没命中）：不是 1146，返回列名为空格的零行结果集（表头空白）
	if got := run(t, c, buf, `db.usersx.find({ city: "Kobe", status: 1 })`); got.kind != 'r' || len(got.rows) != 0 || !reflect.DeepEqual(got.cols, []string{" "}) {
		t.Errorf("find missing collection: %+v", got)
	}
	if got := run(t, c, buf, "db.logs.find({ level: 'nope' })"); got.kind != 'r' || len(got.rows) != 0 || !reflect.DeepEqual(got.cols, []string{" "}) {
		t.Errorf("find no match: %+v", got)
	}
	limited := rows("db.logs.find().sort({ n: 1 }).limit(2)")
	if len(limited) != 2 {
		t.Errorf("find limit: %d rows, want 2: %v", len(limited), limited)
	}
	one := run(t, c, buf, "db.logs.findOne({ level: 'error' })")
	if one.kind != 'r' || len(one.rows) != 1 {
		t.Errorf("findOne: %+v", one)
	} else if li := slices.Index(one.cols, "level"); li < 0 || one.rows[0][li] != "error" {
		t.Errorf("findOne cells: cols=%v row=%v", one.cols, one.rows[0])
	}
	check("SHOW COLUMNS FROM logs LIKE 'user%'", [][]string{
		{"user.id", "int", "YES", "", "NULL", ""}, {"user.name", "text", "YES", "", "NULL", ""}})
	cols := rows("SHOW COLUMNS FROM logs")
	if len(cols) != 11 || !reflect.DeepEqual(cols[0], []string{"_id", "varchar(24)", "NO", "PRI", "NULL", ""}) ||
		!reflect.DeepEqual(cols[5], []string{"n", "double", "YES", "", "NULL", ""}) {
		t.Errorf("show columns: %v", cols)
	}
	create := rows("SHOW CREATE TABLE logs")
	if len(create) != 1 || !strings.Contains(create[0][1], "`_id` varchar(24) NOT NULL COMMENT 'bson type: objectId'") ||
		!strings.Contains(create[0][1], "PRIMARY KEY (`_id`)") || !strings.Contains(create[0][1], "ENGINE=MongoDB") {
		t.Errorf("show create table: %v", create)
	}
	var idx, hashed [][]string
	for _, r := range rows("SHOW INDEX FROM logs") {
		if r[2] == "_id_hashed" {
			hashed = append(hashed, r)
		} else {
			idx = append(idx, r)
		}
	}
	// 分片键的 hashed 索引：特殊索引没有排序方向
	wantHashed := [][]string{}
	if typ == "mongo_shared" {
		wantHashed = [][]string{{"logs", "1", "_id_hashed", "1", "_id", "NULL", "NULL", "NULL", "NULL", "YES", "HASH", "", "", "YES", "NULL"}}
	}
	if len(hashed) != len(wantHashed) || len(hashed) > 0 && !reflect.DeepEqual(hashed, wantHashed) {
		t.Errorf("hashed index: %v, want %v", hashed, wantHashed)
	}
	wantIdx := [][]string{
		{"logs", "0", "_id_", "1", "_id", "A", "NULL", "NULL", "NULL", "YES", "BTREE", "", "", "YES", "NULL"},
		{"logs", "1", "level_1_n_-1", "1", "level", "A", "NULL", "NULL", "NULL", "YES", "BTREE", "", "", "YES", "NULL"},
		{"logs", "1", "level_1_n_-1", "2", "n", "D", "NULL", "NULL", "NULL", "YES", "BTREE", "", "", "YES", "NULL"},
	}
	if !reflect.DeepEqual(idx, wantIdx) {
		t.Errorf("show index: %v\nwant %v", idx, wantIdx)
	}
	for _, sql := range []string{"SHOW COLUMNS FROM nope", "SHOW CREATE TABLE nope", "SHOW INDEX FROM nope"} {
		if got := run(t, c, buf, sql); got.kind != 0xff || got.code != 1146 {
			t.Errorf("%q: %+v", sql, got)
		}
	}

	// 查询
	check("SELECT * FROM logs WHERE level = 'warn' LIMIT 1", [][]string{{"65f0c0ffee0000000000aaa1", "prod", "NULL", "warn", "hello world", "5", "1",
		`["a","b"]`, "2024-01-02 03:04:05.000", "7", "bob"}})
	check("SELECT level, n FROM m.logs WHERE level = 'info' ORDER BY n DESC LIMIT 5", [][]string{{"info", "3"}, {"info", "1.5"}})
	check("SELECT level FROM logs ORDER BY n LIMIT 1, 2", [][]string{{"info"}, {"warn"}})
	check("SELECT _id FROM logs WHERE _id = '65f0c0ffee0000000000aaa2' LIMIT 1", [][]string{{"65f0c0ffee0000000000aaa2"}})
	check("SELECT msg FROM logs WHERE ts > '2024-01-15' ORDER BY ts LIMIT 5", [][]string{{"Hi there"}, {"foo_bar%"}})
	check("SELECT msg FROM logs WHERE ts BETWEEN '2024-01-01' AND '2024-02-01 00:00:00' ORDER BY ts LIMIT 5", [][]string{{"hello world"}, {"Hi there"}})
	check(`SELECT msg FROM logs WHERE msg LIKE 'foo\\_bar\\%' LIMIT 5`, [][]string{{"foo_bar%"}})
	check("SELECT msg FROM logs WHERE msg LIKE 'Hi%' OR msg LIKE 'hello%' ORDER BY n DESC LIMIT 5", [][]string{{"hello world"}, {"Hi there"}})
	// NOT 与 mongo 一致，缺失字段的文档也匹配
	check("SELECT msg FROM logs WHERE msg NOT LIKE '%o%' ORDER BY n LIMIT 5", [][]string{{"Hi there"}, {"NULL"}})
	check("SELECT msg FROM logs WHERE msg MATCH 'HELLO there' ORDER BY n DESC LIMIT 5", [][]string{{"hello world"}, {"Hi there"}})
	check("SELECT level FROM logs WHERE ok = 1 LIMIT 5", [][]string{{"warn"}})
	check("SELECT level FROM logs WHERE ok = 0 LIMIT 5", [][]string{{"info"}})
	check("SELECT level FROM logs WHERE ok IS NULL ORDER BY n LIMIT 5", [][]string{{"info"}, {"error"}})
	check("SELECT level FROM logs WHERE n IN (3, 10) ORDER BY n LIMIT 5", [][]string{{"info"}, {"error"}})
	check("SELECT level FROM logs WHERE n != 3 AND NOT level = 'error' ORDER BY n LIMIT 5", [][]string{{"info"}, {"warn"}})
	check("SELECT level FROM logs WHERE tags = 'a' LIMIT 5", [][]string{{"warn"}})
	check("SELECT level FROM logs WHERE user->>'$.id' = 7 ORDER BY n LIMIT 5", [][]string{{"info"}, {"warn"}, {"error"}})
	check("SELECT level FROM logs WHERE JSON_CONTAINS_PATH(attrs, 'one', '$.env') LIMIT 5", [][]string{{"warn"}})
	check("SELECT user->>'$.name', JSON_EXTRACT(attrs, '$.env') FROM logs WHERE level = 'warn' LIMIT 1", [][]string{{"bob", `"prod"`}})
	check("SELECT level, UPPER(level), n * 2 FROM logs WHERE level = 'info' ORDER BY n LIMIT 5", [][]string{{"info", "INFO", "3.0"}, {"info", "INFO", "6"}})
	check("SELECT JSON_EXTRACT(jsonText, '$.a') FROM logs WHERE JSON_EXTRACT(jsonText, '$.a') = 1 LIMIT 5", [][]string{{"1"}})

	// 网关处理
	check("SELECT level, n FROM logs WHERE JSON_LENGTH(tags) > 1 LIMIT 5", [][]string{{"warn", "5"}})
	check("SELECT n FROM logs WHERE n + 1 > 4 ORDER BY n DESC LIMIT 1, 5", [][]string{{"5"}})
	check("SELECT n FROM logs WHERE level = 'info' OR n + 1 > 10 ORDER BY n % 4, n LIMIT 5", [][]string{{"1.5"}, {"10"}, {"3"}})
	check("SELECT n FROM logs WHERE level = 'info' ORDER BY ABS(n - 2) LIMIT 5", [][]string{{"1.5"}, {"3"}})

	// 聚合
	check("SELECT COUNT(*), COUNT(msg), COUNT(DISTINCT level), SUM(n), MIN(n), MAX(n), AVG(n) FROM logs",
		[][]string{{"4", "3", "3", "19.5", "1.5", "10", "4.875"}})
	check("SELECT COUNT(*), COUNT(msg), SUM(n), MIN(n), AVG(n) FROM logs WHERE n > 100", [][]string{{"0", "0", "0", "NULL", "NULL"}})
	check("SELECT COUNT(*) AS c, MIN(ts), SUM(user->>'$.id') FROM logs WHERE level != 'error'", [][]string{{"3", "2024-01-02 03:04:05.000", "23"}})
	check("SELECT COUNT(*) FROM logs LIMIT 0", nil)

	// 不存在的集合：与 mongo 一致，结果为空
	check("SELECT * FROM nope LIMIT 1", nil)
	check("SELECT COUNT(*) FROM nope", [][]string{{"0"}})

	// 错误
	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"SELECT level FROM logs", 1105},
		{"SELECT level FROM logs WHERE `$where` = 'x' LIMIT 1", 1105},
		{"SELECT level FROM logs ORDER BY n + LIMIT 1", 1064},
		{"INSERT INTO logs VALUES (1)", 1105},
		{"UPDATE logs SET n = 1", 1105},
		{"DELETE FROM logs", 1105},
		{"DROP INDEX logs", 1105},
		{"SHOW CREATE TABLE logs x", 1064},
		{"SELECT level FROM logs ORDER BY msg % 2 LIMIT 5", 0},
	} {
		got := run(t, c, buf, tt.sql)
		if tt.code == 0 && got.kind != 'r' || tt.code != 0 && (got.kind != 0xff || got.code != tt.code) {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
	}
	c.user = "nobody"
	if got := run(t, c, buf, "SELECT level FROM logs LIMIT 1"); got.kind != 0xff || got.code != 1227 {
		t.Errorf("no privilege: %+v", got)
	}
	c.user = "root"

	// 用 USE name <语句> 转发；没有前缀的语句只发给会话库，库名限定不能选库
	run(t, c, buf, "USE other")
	check("USE m SELECT COUNT(*) FROM logs", [][]string{{"4"}})
	if got := run(t, c, buf, "SELECT COUNT(*) FROM m.logs"); got.kind != 0xff || got.code != 1049 && got.code != 1105 {
		t.Errorf("qualified to other database: %+v", got)
	}

	// INSERT：按顺序写入，字符串按字段类型转为 ObjectId 与日期，_id 冲突返回 1062
	run(t, c, buf, "USE m")
	ins := run(t, c, buf, "INSERT INTO logs (_id, msg, n, ok, ts, user.id) VALUES ('65f0c0ffee0000000000aaa9', 'new doc', 9, 1, '2024-05-01 00:00:00', 8), "+
		"('65f0c0ffee0000000000aaaa', 'second', 10.5, 0, '2024-05-02 00:00:00', 9)")
	if ins.kind != 0 || ins.affected != 2 {
		t.Errorf("insert: %+v", ins)
	}
	check("SELECT msg, ok, ts, n, user->>'$.id' FROM logs WHERE _id = '65f0c0ffee0000000000aaa9' LIMIT 1",
		[][]string{{"new doc", "1", "2024-05-01 00:00:00.000", "9", "8"}})
	check("SELECT msg FROM logs WHERE ok = 0 AND n > 10 LIMIT 5", [][]string{{"second"}})
	if got := run(t, c, buf, "INSERT INTO logs (_id, msg) VALUES ('65f0c0ffee0000000000aaa9', 'dup')"); got.kind != 0xff || got.code != 1062 {
		t.Errorf("duplicate _id: %+v", got)
	}
	// 集合不存在时自动创建
	if got := run(t, c, buf, "INSERT INTO fresh (msg, n) VALUES ('a', 1)"); got.kind != 0 || got.affected != 1 {
		t.Errorf("insert into new collection: %+v", got)
	}
	check("SELECT msg, n FROM fresh LIMIT 5", [][]string{{"a", "1"}})

	// UPDATE：updateMany 只改 SET 的列，嵌套字段保留其余子字段，字符串按字段类型转换；只有 level = 'error' 的一个文档匹配
	upd := run(t, c, buf, "UPDATE logs SET msg = 'updated', user.id = 10, ts = '2024-06-01 00:00:00' WHERE level = 'error'")
	if upd.kind != 0 || upd.affected != 1 {
		t.Errorf("update: %+v", upd)
	}
	check("SELECT msg, user->>'$.id', user->>'$.name', ts FROM logs WHERE _id = '65f0c0ffee0000000000aaa4' LIMIT 1",
		[][]string{{"updated", "10", "NULL", "2024-06-01 00:00:00.000"}})
	// LIMIT 1 → UpdateOne：两个 info 只改一条
	updLim1 := run(t, c, buf, "UPDATE logs SET msg = 'lim1' WHERE level = 'info' LIMIT 1")
	if updLim1.kind != 0 || updLim1.affected != 1 {
		t.Errorf("update limit 1: %+v", updLim1)
	}
	check("SELECT COUNT(*) FROM logs WHERE level = 'info' AND msg = 'lim1'", [][]string{{"1"}})
	// LIMIT n>1 语法接受但不生效：UpdateMany 改掉全部匹配的 info
	updLimN := run(t, c, buf, "UPDATE logs SET msg = 'limN' WHERE level = 'info' LIMIT 10")
	if updLimN.kind != 0 || updLimN.affected != 2 {
		t.Errorf("update limit n: %+v", updLimN)
	}
	check("SELECT COUNT(*) FROM logs WHERE level = 'info' AND msg = 'limN'", [][]string{{"2"}})
	if got := run(t, c, buf, "UPDATE logs SET msg = 'x' WHERE level = 'info' LIMIT 0"); got.kind != 0 || got.affected != 0 {
		t.Errorf("update limit 0: %+v", got)
	}
	check("SELECT COUNT(*) FROM logs WHERE level = 'info' AND msg = 'limN'", [][]string{{"2"}})
	// 不能更新 _id、不能有网关条件、集合必须存在
	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"UPDATE logs SET _id = '65f0c0ffee0000000000aaa4' WHERE level = 'error'", 1105},
		{"UPDATE logs SET n = 1 WHERE n + 1 = 2", 1105},
		{"UPDATE nope SET n = 1 WHERE n = 1", 1146},
	} {
		if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
	}

	// DELETE：deleteMany 删除 WHERE 匹配的文档；level = 'info' 命中两个文档
	del := run(t, c, buf, "DELETE FROM logs WHERE level = 'info'")
	if del.kind != 0 || del.affected != 2 {
		t.Errorf("delete: %+v", del)
	}
	check("SELECT COUNT(*) FROM logs", [][]string{{"4"}}) // 原 4 + INSERT 2 - DELETE 2；error 已 UPDATE，fresh 另算
	check("SELECT msg FROM logs WHERE level = 'info' LIMIT 5", nil)
	for _, tt := range []struct {
		sql  string
		code uint16
	}{
		{"DELETE FROM logs WHERE n + 1 = 2", 1105},
		{"DELETE FROM nope WHERE n = 1", 1146},
	} {
		if got := run(t, c, buf, tt.sql); got.kind != 0xff || got.code != tt.code {
			t.Errorf("%q: %+v, want code %d", tt.sql, got, tt.code)
		}
	}

	// DROP TABLE：删除集合；IF EXISTS 对不存在的集合成功
	if got := run(t, c, buf, "DROP TABLE fresh"); got.kind != 0 {
		t.Errorf("drop table: %+v", got)
	}
	check("SHOW TABLES FROM m LIKE 'fresh'", nil)
	if got := run(t, c, buf, "DROP TABLE fresh"); got.kind != 0xff || got.code != 1146 {
		t.Errorf("drop missing: %+v", got)
	}
	if got := run(t, c, buf, "DROP TABLE IF EXISTS fresh"); got.kind != 0 {
		t.Errorf("drop if exists: %+v", got)
	}

	// db.<coll>.insertOne：集合不存在时自动创建，new Date() 写入日期，重复 _id 返回 1062
	ins1 := run(t, c, buf, "db.users.insertOne({ _id: 'shark', name: 'shark', age: 30, city: 'Kobe', tags: ['go', 'mongodb'], status: 1, create_time: new Date() })")
	if ins1.kind != 0 || ins1.affected != 1 {
		t.Errorf("insertOne: %+v", ins1)
	}
	check("SELECT name, age, city, status FROM users WHERE _id = 'shark' LIMIT 1", [][]string{{"shark", "30", "Kobe", "1"}})
	if got := rows("SELECT create_time FROM users WHERE _id = 'shark' LIMIT 1"); len(got) != 1 || got[0][0] == "NULL" {
		t.Errorf("create_time: %v", got)
	}
	if got := run(t, c, buf, "db.users.insertOne({ _id: 'shark', name: 'dup' })"); got.kind != 0xff || got.code != 1062 {
		t.Errorf("insertOne duplicate _id: %+v", got)
	}

	// db.<coll>.updateOne：更新匹配的第一个文档
	upd1 := run(t, c, buf, `db.users.updateOne({ name: "shark" }, { $set: { age: 31, city: "Osaka" } })`)
	updCols := []string{"acknowledged", "modifiedCount", "matchedCount", "upsertedCount"}
	if upd1.kind != 'r' || !reflect.DeepEqual(upd1.cols, updCols) || !reflect.DeepEqual(upd1.rows, [][]string{{"true", "1", "1", "0"}}) {
		t.Errorf("updateOne: %+v", upd1)
	}
	check("SELECT name, age, city FROM users WHERE _id = 'shark' LIMIT 1", [][]string{{"shark", "31", "Osaka"}})
	if got := run(t, c, buf, `db.users.updateOne({ name: "nobody" }, { $set: { age: 1 } })`); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"true", "0", "0", "0"}}) {
		t.Errorf("updateOne no match: %+v", got)
	}
	// 匹配但值未变化：matchedCount 为 1，modifiedCount 为 0
	if got := run(t, c, buf, `db.users.updateOne({ name: "shark" }, { $set: { age: 31, city: "Osaka" } })`); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"true", "0", "1", "0"}}) {
		t.Errorf("updateOne unchanged: %+v", got)
	}
	// upsert：不存在则插入（带 upsertedId）；再次 upsert 匹配已有文档时只更新，无 upsertedId 列
	ups := run(t, c, buf, `db.users.updateOne({ name: "Alice" }, { $set: { age: 26 } }, { upsert: true })`)
	upsCols := []string{"acknowledged", "modifiedCount", "matchedCount", "upsertedCount", "upsertedId"}
	if ups.kind != 'r' || !reflect.DeepEqual(ups.cols, upsCols) || len(ups.rows) != 1 ||
		ups.rows[0][0] != "true" || ups.rows[0][1] != "0" || ups.rows[0][2] != "0" || ups.rows[0][3] != "1" || ups.rows[0][4] == "NULL" || ups.rows[0][4] == "" {
		t.Errorf("updateOne upsert insert: %+v", ups)
	}
	aliceID := ups.rows[0][4]
	check("SELECT name, age FROM users WHERE name = 'Alice' LIMIT 1", [][]string{{"Alice", "26"}})
	ups2 := run(t, c, buf, `db.users.updateOne({ name: "Alice" }, { $set: { age: 27 } }, { upsert: true })`)
	if ups2.kind != 'r' || !reflect.DeepEqual(ups2.cols, updCols) || !reflect.DeepEqual(ups2.rows, [][]string{{"true", "1", "1", "0"}}) {
		t.Errorf("updateOne upsert match: %+v", ups2)
	}
	check("SELECT name, age FROM users WHERE _id = '"+aliceID+"' LIMIT 1", [][]string{{"Alice", "27"}})

	// db.<coll>.insertMany：批量写入，重复 _id 返回 1062
	insMany := run(t, c, buf, `db.users.insertMany([
  { _id: 'tom', name: "Tom", age: 25, city: "Tokyo", status: 1 },
  { _id: 'jack', name: "Jack", age: 28, city: "Osaka", status: 1 },
  { _id: 'lucy', name: "Lucy", age: 22, city: "Kobe", status: 0 }
])`)
	if insMany.kind != 0 || insMany.affected != 3 {
		t.Errorf("insertMany: %+v", insMany)
	}
	check("SELECT name, age, city, status FROM users WHERE _id = 'tom' LIMIT 1", [][]string{{"Tom", "25", "Tokyo", "1"}})
	check("SELECT name, city, status FROM users WHERE _id = 'lucy' LIMIT 1", [][]string{{"Lucy", "Kobe", "0"}})
	if got := run(t, c, buf, `db.users.insertMany([{ _id: 'tom', name: 'dup' }])`); got.kind != 0xff || got.code != 1062 {
		t.Errorf("insertMany duplicate _id: %+v", got)
	}

	// db.<coll>.countDocuments：返回一列 n；集合不存在为 0
	cnt := run(t, c, buf, "db.users.countDocuments({ status: 1 })")
	if cnt.kind != 'r' || !reflect.DeepEqual(cnt.cols, []string{"n"}) || !reflect.DeepEqual(cnt.rows, [][]string{{"3"}}) {
		t.Errorf("countDocuments filter: %+v", cnt)
	}
	check("db.users.countDocuments()", [][]string{{"5"}})
	check("db.users.countDocuments({ status: 0 })", [][]string{{"1"}})
	check("db.nousers.countDocuments()", [][]string{{"0"}})

	// db.<coll>.updateMany：更新全部匹配文档
	updMany := run(t, c, buf, "db.users.updateMany({ status: 1 }, { $set: { status: 2 } })")
	if updMany.kind != 'r' || !reflect.DeepEqual(updMany.rows, [][]string{{"true", "3", "3", "0"}}) {
		t.Errorf("updateMany: %+v", updMany)
	}
	check("db.users.countDocuments({ status: 2 })", [][]string{{"3"}})
	check("db.users.countDocuments({ status: 1 })", [][]string{{"0"}})
	check("SELECT name, status FROM users WHERE _id = 'lucy' LIMIT 1", [][]string{{"Lucy", "0"}})
	if got := run(t, c, buf, "db.users.updateMany({ status: 1 }, { $set: { status: 2 } })"); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"true", "0", "0", "0"}}) {
		t.Errorf("updateMany no match: %+v", got)
	}

	// db.<coll>.replaceOne：整份文档替换匹配的第一个文档；结果集与 updateOne / 直连 mongo 一致
	rep1 := run(t, c, buf, `db.users.replaceOne({ name: "Tom" }, { name: "Tom", age: 26, city: "Tokyo" })`)
	if rep1.kind != 'r' || !reflect.DeepEqual(rep1.cols, updCols) || !reflect.DeepEqual(rep1.rows, [][]string{{"true", "1", "1", "0"}}) {
		t.Errorf("replaceOne: %+v", rep1)
	}
	check("SELECT name, age, city FROM users WHERE _id = 'tom' LIMIT 1", [][]string{{"Tom", "26", "Tokyo"}})
	if got := rows("SELECT status FROM users WHERE _id = 'tom' LIMIT 1"); len(got) != 1 || got[0][0] != "NULL" {
		t.Errorf("replaceOne dropped status: %v", got)
	}
	if got := run(t, c, buf, `db.users.replaceOne({ name: "nobody" }, { name: "x" })`); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"true", "0", "0", "0"}}) {
		t.Errorf("replaceOne no match: %+v", got)
	}

	// db.<coll>.deleteOne / deleteMany：必须带非空条件；返回 acknowledged、deletedCount
	delCols := []string{"acknowledged", "deletedCount"}
	del1 := run(t, c, buf, `db.users.deleteOne({ name: "shark" })`)
	if del1.kind != 'r' || !reflect.DeepEqual(del1.cols, delCols) || !reflect.DeepEqual(del1.rows, [][]string{{"true", "1"}}) {
		t.Errorf("deleteOne: %+v", del1)
	}
	check("db.users.countDocuments({ name: 'shark' })", [][]string{{"0"}})
	if got := run(t, c, buf, `db.users.deleteOne({ name: "nobody" })`); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"true", "0"}}) {
		t.Errorf("deleteOne no match: %+v", got)
	}
	delMany := run(t, c, buf, "db.users.deleteMany({ status: 0 })")
	if delMany.kind != 'r' || !reflect.DeepEqual(delMany.cols, delCols) || !reflect.DeepEqual(delMany.rows, [][]string{{"true", "1"}}) {
		t.Errorf("deleteMany: %+v", delMany)
	}
	check("db.users.countDocuments({ status: 0 })", [][]string{{"0"}})
	if got := run(t, c, buf, "db.users.deleteMany({ status: 0 })"); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"true", "0"}}) {
		t.Errorf("deleteMany no match: %+v", got)
	}
	for _, sql := range []string{
		"db.users.deleteOne({})",
		"db.users.deleteMany({})",
		"db.users.deleteOne()",
		"db.users.deleteMany()",
	} {
		if got := run(t, c, buf, sql); got.kind != 0xff || got.code != 1064 {
			t.Errorf("%q: %+v, want 1064", sql, got)
		}
	}

	// db.<coll>.drop：删除集合；不存在返回 false（不是 1146），与 mongo 一致
	drop1 := run(t, c, buf, "db.users.drop()")
	if drop1.kind != 'r' || !reflect.DeepEqual(drop1.cols, []string{"ok"}) || !reflect.DeepEqual(drop1.rows, [][]string{{"true"}}) {
		t.Errorf("drop: %+v", drop1)
	}
	check("show collections", [][]string{{"logs"}})
	if got := run(t, c, buf, "db.users.drop()"); got.kind != 'r' || !reflect.DeepEqual(got.rows, [][]string{{"false"}}) {
		t.Errorf("drop missing: %+v", got)
	}
	if got := run(t, c, buf, "db.users.drop({})"); got.kind != 0xff || got.code != 1064 {
		t.Errorf("drop with arg: %+v", got)
	}
}

// 创建 mongo 连接时的参数校验：校验在连接之前，所以不需要真实的 mongo。
func TestCreateMongoDatabaseValidation(t *testing.T) {
	c, buf := newTestConn(t)
	tests := []struct {
		name string
		opts string
	}{
		{"missing database", "type='mongo', host='h'"},
		{"missing host", "type='mongo', database='d'"},
		{"password without user", "type='mongo', host='h', database='d', password='p'"},
		{"bad read preference", "type='mongo_shared', host='h', database='d', read_preference='bogus'"},
		{"empty replica set", "type='mongo', host='h', database='d', replica_set=''"},
		{"empty auth source", "type='mongo', host='h', database='d', auth_source=''"},
		{"replica set on mongo_shared", "type='mongo_shared', host='h', database='d', replica_set='rs0'"},
		{"unsupported option", "type='mongo', host='h', database='d', scheme='https'"},
		{"bad host", "type='mongo', host='a,,b', database='d'"},
		{"port not supported", "type='mongo', host='h', port=27017, database='d'"},
		{"host_from alone", "type='mongo', host='h', database='d', host_from='mongodb'"},
		{"bad pool size", "type='mongo', host='h', database='d', pool_size=0"},
		{"min idle option is mongo only", "type='mysql', host='h', user='u', database='d', auth_source='x'"},
		{"unreachable", "type='mongo_shared', host='127.0.0.1:1', database='d', connect_timeout=1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(t, c, buf, "CREATE DATABASE x WITH ("+tt.opts+")"); got.kind != 0xff || got.code != 1105 {
				t.Fatalf("%q: %+v, want 1105", tt.opts, got)
			}
			if app.GetDatabase("x") != nil || countRecords(t, "x") != 0 {
				t.Error("failed create left a record")
			}
		})
	}
}
