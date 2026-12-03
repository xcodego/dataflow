package server

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// 测试用的集合列，对应 logs 集合的采样结果。
var mongoTestCols = []mongoColumn{
	{"_id", "varchar(24)", "objectId"},
	{"attrs.env", "text", "string"},
	{"level", "text", "string"},
	{"msg", "text", "string"},
	{"n", "bigint", "long"},
	{"ok", "tinyint(1)", "bool"},
	{"tags", "json", "array"},
	{"ts", "datetime(3)", "date"},
	{"user.id", "bigint", "long"},
}

// planOf 解析 SELECT 语句（含 SELECT 关键字），load 记录是否读取了列。
func planOf(t *testing.T, c *conn, sql string, loaded *bool) (*mongoPlan, error) {
	t.Helper()
	toks, spans, err := tokenizeSpans(sql)
	if err != nil {
		t.Fatal(err)
	}
	p := &parser{toks: toks, src: sql, spans: spans}
	p.kw("SELECT")
	return c.planMongo(context.Background(), p, func(coll string) ([]mongoColumn, error) {
		if loaded != nil {
			*loaded = true
		}
		return mongoTestCols, nil
	})
}

// toJSON 把 BSON 文档转为宽松 Extended JSON 再解码，便于与期望值比较（map 的键序不固定）。
func toJSON(t *testing.T, v any) any {
	t.Helper()
	b, err := bson.MarshalExtJSON(v, false, false)
	if err != nil {
		t.Fatalf("marshal %v: %v", v, err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal %s: %v", b, err)
	}
	return out
}

func parseJSON1(t *testing.T, s string) any {
	t.Helper()
	var out any
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		t.Fatalf("expected %q: %v", s, err)
	}
	return out
}

// WHERE 条件转成 mongo 的 filter。
func TestPlanMongoWhere(t *testing.T) {
	c, _ := newTestConn(t)
	tests := []struct {
		where  string
		filter string // 空表示没有 filter
		schema bool   // 是否需要读取列
	}{
		{"", "", false},
		{"level = 'warn'", `{"level":"warn"}`, false},
		{"level != 'a'", `{"level":{"$ne":"a"}}`, false},
		{"level <> 'a'", `{"level":{"$ne":"a"}}`, false},
		{"n < -1", `{"n":{"$lt":-1}}`, false},
		{"n <= 1.5", `{"n":{"$lte":1.5}}`, false},
		{"n > 1", `{"n":{"$gt":1}}`, false},
		{"n >= 1 + 0", "", false}, // 表达式在网关求值，没有下推的条件
		{"n IN (2, 3)", `{"n":{"$in":[2,3]}}`, false},
		{"n NOT IN (2)", `{"n":{"$nin":[2]}}`, false},
		{"n BETWEEN 1 AND 5", `{"n":{"$gte":1,"$lte":5}}`, false},
		{"n NOT BETWEEN 1 AND 5", `{"$nor":[{"n":{"$gte":1,"$lte":5}}]}`, false},
		{"level IS NULL", `{"level":null}`, false},
		{"level IS NOT NULL", `{"level":{"$ne":null}}`, false},
		{"NOT n = 5", `{"$nor":[{"n":5}]}`, false},
		// 0、1 同时匹配布尔值
		{"ok = 1", `{"ok":{"$in":[1,true]}}`, false},
		{"ok = 0", `{"ok":{"$in":[0,false]}}`, false},
		{"ok != 1", `{"ok":{"$nin":[1,true]}}`, false},
		{"ok IN (0, 1)", `{"ok":{"$in":[0,false,1,true]}}`, false},
		{"ok = TRUE", `{"ok":true}`, false},
		{"ok = FALSE", `{"ok":false}`, false},
		// LIKE 转正则：% 为 .*，_ 为 .，\ 转义，其余按字面量
		{`level LIKE 'a%b_\\%.*'`, `{"level":{"$regularExpression":{"pattern":"^a.*b.%\\.\\*\\z","options":"s"}}}`, false},
		{"level NOT LIKE 'a%'", `{"$nor":[{"level":{"$regularExpression":{"pattern":"^a.*\\z","options":"s"}}}]}`, false},
		// MATCH：包含任一词，不区分大小写
		{"msg MATCH 'hello wor.ld'", `{"msg":{"$regularExpression":{"pattern":"hello|wor\\.ld","options":"i"}}}`, false},
		{"msg NOT MATCH 'x'", `{"$nor":[{"msg":{"$regularExpression":{"pattern":"x","options":"i"}}}]}`, false},
		{"msg MATCH ''", `{"$nor":[{}]}`, false},
		{"msg MATCH 'a' AND level = 'b'", `{"$and":[{"msg":{"$regularExpression":{"pattern":"a","options":"i"}}},{"level":"b"}]}`, false},
		{"level = 'a' OR n = 3 OR n = 2", `{"$or":[{"level":"a"},{"n":3},{"n":2}]}`, false},
		{"level = 'a' AND (n = 3 OR n = 2)", `{"$and":[{"level":"a"},{"$or":[{"n":3},{"n":2}]}]}`, false},
		// 字符串字面量按字段类型转换
		{"ts > '2024-01-02 03:04:05'", `{"ts":{"$gt":{"$date":"2024-01-02T03:04:05Z"}}}`, true},
		{"ts >= '2024-01-02'", `{"ts":{"$gte":{"$date":"2024-01-02T00:00:00Z"}}}`, true},
		{"ts < '2024-01-02T03:04:05.5Z'", `{"ts":{"$lt":{"$date":"2024-01-02T03:04:05.5Z"}}}`, true},
		{"_id = '65f0c0ffee0000000000abcd'", `{"_id":{"$oid":"65f0c0ffee0000000000abcd"}}`, true},
		{"msg = '2024-01-02'", `{"msg":"2024-01-02"}`, true}, // text 字段不转换
		{"level = '65f0c0ffee0000000000abcd'", `{"level":"65f0c0ffee0000000000abcd"}`, true},
		// JSON 取值：路径存在于采样结果中时对应子文档的路径，直接下推
		{"JSON_EXTRACT(user, '$.id') = 7", `{"user.id":7}`, true},
		{"user->>'$.id' > 5", `{"user.id":{"$gt":5}}`, true},
		{"JSON_UNQUOTE(JSON_EXTRACT(user, '$.id')) IN (3, 2)", `{"user.id":{"$in":[3,2]}}`, true},
		{"user->'$.id' IS NULL", `{"user.id":null}`, true},
		{"JSON_CONTAINS_PATH(user, 'one', '$.id')", `{"user.id":{"$ne":null}}`, true},
		{"JSON_CONTAINS_PATH(attrs, 'one', '$.env', '$.id')", "", true}, // $.id 不在采样结果中，在网关求值
		{"JSON_CONTAINS_PATH(user, 'all', '$.id')", `{"user.id":{"$ne":null}}`, true},
		{"JSON_CONTAINS(tags, '\"a\"')", `{"tags":"a"}`, true}, // 数组字段匹配任一元素
		{"JSON_CONTAINS(user, '7', '$.id')", `{"user.id":7}`, true},
		// 点号路径直接引用子文档的字段，不需要读取列
		{"`user.id` = 3 OR user.id = 4", `{"$or":[{"user.id":3},{"user.id":4}]}`, false},
		{"nope = 5", `{"nope":5}`, false}, // 字段不要求存在
		{"n = 1", `{"n":{"$in":[1,true]}}`, false},
	}
	for _, tt := range tests {
		sql := "SELECT n FROM logs "
		if tt.where != "" {
			sql += "WHERE " + tt.where + " "
		}
		sql += "LIMIT 3"
		var loaded bool
		pl, err := planOf(t, c, sql, &loaded)
		if err != nil {
			t.Errorf("%q: %v", sql, err)
			continue
		}
		var got any
		if pl.filter != nil {
			got = toJSON(t, pl.filter)
		}
		var want any
		if tt.filter != "" {
			want = parseJSON1(t, tt.filter)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%q: filter = %v\nwant %s", tt.where, got, tt.filter)
		}
		if loaded != tt.schema {
			t.Errorf("%q: loaded schema = %v, want %v", tt.where, loaded, tt.schema)
		}
	}
}

// 分页、投影、排序，以及需要在网关处理时的取数方式。
func TestPlanMongoFind(t *testing.T) {
	c, _ := newTestConn(t)
	tests := []struct {
		name    string
		sql     string
		filter  string
		proj    string
		sort    string
		skip    int64
		limit   int64
		gateway bool
	}{
		{"basic", "SELECT level, user.id AS uid, ok FROM logs WHERE level = 'warn' ORDER BY ts DESC, n LIMIT 5, 10",
			`{"level":"warn"}`, `{"level":1,"ok":1,"user.id":1,"_id":0}`, `{"ts":-1,"n":1}`, 5, 10, false},
		{"offset", "SELECT n FROM logs LIMIT 3 OFFSET 2", `{}`, `{"n":1,"_id":0}`, "", 2, 3, false},
		{"id", "SELECT _id, n FROM logs LIMIT 3", `{}`, `{"_id":1,"n":1}`, "", 0, 3, false},
		// 表达式用到的字段、网关求值的条件与排序用到的字段都要取回，去重；a 与 a.b 只保留 a
		{"expr", "SELECT n + 1 AS n1, UPPER(level), user, user.id * 2 FROM logs LIMIT 2",
			"{}", `{"level":1,"n":1,"user":1,"_id":0}`, "", 0, 2, false},
		{"no field", "SELECT 1 + 1 FROM logs LIMIT 2", "{}", `{"_id":1}`, "", 0, 2, false},
		{"json order", "SELECT n FROM logs ORDER BY JSON_EXTRACT(user, '$.id') DESC, n LIMIT 3",
			"{}", `{"n":1,"_id":0}`, `{"user.id":-1,"n":1}`, 0, 3, false},
		{"gateway filter", "SELECT n, msg FROM logs WHERE level = 'warn' AND JSON_LENGTH(tags) > 1 ORDER BY n DESC LIMIT 1, 2",
			`{"level":"warn"}`, `{"msg":1,"n":1,"tags":1,"_id":0}`, `{"n":-1}`, 0, mongoScanLimit + 1, true},
		{"gateway sort", "SELECT n FROM logs ORDER BY n % 2, n DESC LIMIT 10", "{}", `{"n":1,"_id":0}`, "", 0, mongoScanLimit + 1, true},
		{"gateway or", "SELECT n FROM logs WHERE level = 'warn' OR n + 1 > 5 LIMIT 10", "{}", `{"level":1,"n":1,"_id":0}`, "", 0, mongoScanLimit + 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pl, err := planOf(t, c, tt.sql, nil)
			if err != nil {
				t.Fatal(err)
			}
			filter, proj, sort, skip, limit := pl.find()
			if !reflect.DeepEqual(toJSON(t, filter), parseJSON1(t, tt.filter)) {
				t.Errorf("filter = %v, want %s", toJSON(t, filter), tt.filter)
			}
			if got, _ := bson.MarshalExtJSON(proj, false, false); !reflect.DeepEqual(parseJSON1(t, string(got)), parseJSON1(t, tt.proj)) {
				t.Errorf("projection = %s, want %s", got, tt.proj)
			}
			// 排序的键序有意义，按文本比较
			gotSort := "{}"
			if len(sort) > 0 {
				b, _ := bson.MarshalExtJSON(sort, false, false)
				gotSort = string(b)
			}
			if tt.sort == "" {
				tt.sort = "{}"
			}
			if gotSort != tt.sort {
				t.Errorf("sort = %s, want %s", gotSort, tt.sort)
			}
			if skip != tt.skip || limit != tt.limit || pl.gateway() != tt.gateway {
				t.Errorf("skip=%d limit=%d gateway=%v, want skip=%d limit=%d gateway=%v", skip, limit, pl.gateway(), tt.skip, tt.limit, tt.gateway)
			}
		})
	}
}

// 聚合转成 $match + $group，COUNT(DISTINCT) 之后取集合大小。
func TestPlanMongoAggregate(t *testing.T) {
	c, _ := newTestConn(t)
	pl, err := planOf(t, c, "SELECT COUNT(*), COUNT(level) AS c, COUNT(DISTINCT level) AS d, SUM(n), MIN(ts), MAX(n), AVG(user->>'$.id') FROM logs WHERE n > 1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !pl.aggregate || !reflect.DeepEqual(pl.names, []string{"COUNT(*)", "c", "d", "SUM(n)", "MIN(ts)", "MAX(n)", "AVG(user.id)"}) {
		t.Fatalf("plan: aggregate=%v names=%v", pl.aggregate, pl.names)
	}
	want := `[
		{"$match":{"n":{"$gt":1}}},
		{"$group":{"_id":null,"a0":{"$sum":1},
			"a1":{"$sum":{"$cond":[{"$eq":[{"$ifNull":["$level",null]},null]},0,1]}},
			"a2":{"$addToSet":"$level"},
			"a3":{"$sum":"$n"},"a4":{"$min":"$ts"},"a5":{"$max":"$n"},"a6":{"$avg":"$user.id"}}},
		{"$set":{"a2":{"$size":{"$filter":{"input":"$a2","cond":{"$ne":["$$this",null]}}}}}}]`
	var stages []any
	for _, s := range pl.pipeline() {
		stages = append(stages, toJSON(t, s))
	}
	if !reflect.DeepEqual(stages, parseJSON1(t, want)) {
		t.Errorf("pipeline = %v\nwant %s", stages, want)
	}

	// 没有 WHERE 时没有 $match
	pl, err = planOf(t, c, "SELECT COUNT(*) FROM logs", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := pl.pipeline(); len(got) != 1 {
		t.Errorf("pipeline without where = %v", got)
	}
	// LIMIT 0 与 OFFSET 对聚合的单行结果：不需要查询
	for _, sql := range []string{"SELECT COUNT(*) FROM logs LIMIT 0", "SELECT COUNT(*) FROM logs LIMIT 1 OFFSET 1"} {
		if pl, err = planOf(t, c, sql, nil); err != nil || !pl.empty {
			t.Errorf("%q: empty=%v err=%v", sql, pl != nil && pl.empty, err)
		}
	}
	if pl, err = planOf(t, c, "SELECT COUNT(*) FROM logs LIMIT 5", nil); err != nil || pl.empty {
		t.Errorf("limit 5: empty=%v err=%v", pl != nil && pl.empty, err)
	}
	if pl, err = planOf(t, c, "SELECT n FROM logs LIMIT 0", nil); err != nil || !pl.empty {
		t.Errorf("select limit 0: empty=%v err=%v", pl != nil && pl.empty, err)
	}
}

// SELECT * 按采样的列展开。
func TestPlanMongoStar(t *testing.T) {
	c, _ := newTestConn(t)
	var loaded bool
	pl, err := planOf(t, c, "SELECT * FROM logs LIMIT 1", &loaded)
	if err != nil || !loaded {
		t.Fatalf("plan: %v loaded=%v", err, loaded)
	}
	want := []string{"_id", "attrs.env", "level", "msg", "n", "ok", "tags", "ts", "user.id"}
	if !reflect.DeepEqual(pl.names, want) {
		t.Errorf("names = %v, want %v", pl.names, want)
	}
}

func TestPlanMongoErrors(t *testing.T) {
	c, _ := newTestConn(t)
	errs := []struct {
		name string
		sql  string
		code uint16
	}{
		{"no limit", "SELECT level FROM logs", 1105},
		{"limit too large", "SELECT level FROM logs LIMIT 10001", 1105},
		{"offset too large", "SELECT level FROM logs LIMIT 2000000, 1", 1105},
		{"mixed", "SELECT level, COUNT(*) FROM logs", 1140},
		{"star mixed", "SELECT COUNT(*), * FROM logs", 1140},
		{"expr mixed aggregate", "SELECT COUNT(*), n + 1 FROM logs", 1140},
		{"group by", "SELECT COUNT(*) FROM logs GROUP BY level", 1105},
		{"join", "SELECT level FROM logs JOIN other ON 1 LIMIT 1", 1105},
		{"distinct", "SELECT DISTINCT level FROM logs LIMIT 1", 1105},
		{"order by aggregate", "SELECT COUNT(*) FROM logs ORDER BY n", 1105},
		{"sum star", "SELECT SUM(*) FROM logs", 1064},
		{"missing collection", "SELECT level FROM", 1064},
		{"missing value", "SELECT level FROM logs WHERE level = LIMIT 1", 1064},
		{"missing paren", "SELECT level FROM logs WHERE (n = 1 LIMIT 1", 1064},
		{"gateway aggregate", "SELECT COUNT(*) FROM logs WHERE n + 1 > 2", 1105},
		{"gateway match", "SELECT level FROM logs WHERE msg MATCH 'a' OR n + 1 > 2 LIMIT 1", 1105},
		{"gateway syntax", "SELECT level FROM logs WHERE n + > 2 LIMIT 1", 1064},
		{"expr unknown function", "SELECT FOO(n) FROM logs LIMIT 1", 1305},
		{"expr arg count", "SELECT UPPER(level, n) FROM logs LIMIT 1", 1582},
		{"expr syntax", "SELECT n + ) FROM logs LIMIT 1", 1064},
		{"match not string", "SELECT level FROM logs WHERE msg MATCH n LIMIT 1", 1064},
		{"order missing by", "SELECT level FROM logs ORDER n LIMIT 1", 1064},
		{"extra", "SELECT level FROM logs LIMIT 1 junk", 1064},
		// 以 $ 开头的字段名会被 mongo 当作操作符或变量，在各个位置都拒绝
		{"operator in where", "SELECT n FROM logs WHERE `$where` = 'x' LIMIT 1", 1105},
		{"operator in json path", "SELECT n FROM logs WHERE JSON_EXTRACT(user, '$.\"$id\"') = 1 LIMIT 1", 1105},
		{"operator nested", "SELECT n FROM logs WHERE `a.$b` = 1 LIMIT 1", 1105},
		{"operator in select", "SELECT `$where` FROM logs LIMIT 1", 1105},
		{"operator in expr", "SELECT UPPER(`$x`) FROM logs LIMIT 1", 1105},
		{"operator in gateway where", "SELECT n FROM logs WHERE UPPER(`$x`) = 'A' LIMIT 1", 1105},
		{"operator in order", "SELECT n FROM logs ORDER BY `$x` LIMIT 1", 1105},
		{"operator in aggregate", "SELECT SUM(`$$ROOT`) FROM logs", 1105},
	}
	for _, tt := range errs {
		t.Run(tt.name, func(t *testing.T) {
			_, err := planOf(t, c, tt.sql, nil)
			var me *mysqlError
			if err == nil || !errors.As(err, &me) || me.code != tt.code {
				t.Fatalf("%q: err=%v, want code %d", tt.sql, err, tt.code)
			}
		})
	}

	c.user = "nobody"
	if _, err := planOf(t, c, "SELECT level FROM logs LIMIT 1", nil); err == nil {
		t.Error("no privilege: want error")
	}
	c.user = "root"
}

// 取回文档后的处理：表达式求值、网关过滤、排序与分页、聚合结果。
func TestMongoRows(t *testing.T) {
	c, _ := newTestConn(t)
	docs := func(ds ...bson.D) []map[string]any {
		out := make([]map[string]any, len(ds))
		for i, d := range ds {
			out[i] = mongoNorm(d).(map[string]any)
		}
		return out
	}
	rows := func(sql string, ds []map[string]any) [][]string {
		t.Helper()
		pl, err := planOf(t, c, sql, nil)
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		got, err := c.mongoRows(context.Background(), pl, ds)
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		var out [][]string
		for _, r := range got {
			var row []string
			for _, cell := range r {
				if cell.Valid {
					row = append(row, cell.String)
				} else {
					row = append(row, "NULL")
				}
			}
			out = append(out, row)
		}
		return out
	}

	oid, _ := bson.ObjectIDFromHex("65f0c0ffee0000000000abcd")
	ts := bson.NewDateTimeFromTime(time.Date(2024, 1, 2, 3, 4, 5, 6000000, time.UTC))
	d := docs(
		bson.D{{Key: "_id", Value: oid}, {Key: "level", Value: "warn"}, {Key: "n", Value: int64(9007199254740993)}, {Key: "ok", Value: true},
			{Key: "ts", Value: ts}, {Key: "tags", Value: bson.A{"a", "b"}}, {Key: "user", Value: bson.D{{Key: "id", Value: int32(7)}}}},
		bson.D{{Key: "level", Value: "info"}, {Key: "n", Value: 2.5}, {Key: "ok", Value: false}},
	)
	if got, want := rows("SELECT _id, level, user.id AS uid, n, ok, ts, tags, user, msg FROM logs LIMIT 5", d), [][]string{
		{"65f0c0ffee0000000000abcd", "warn", "7", "9007199254740993", "1", "2024-01-02 03:04:05.006", `["a","b"]`, `{"id":7}`, "NULL"},
		{"NULL", "info", "NULL", "2.5", "0", "NULL", "NULL", "NULL", "NULL"},
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("select: %v\nwant %v", got, want)
	}

	// 表达式列：每行按文档求值，缺失的字段为 NULL
	if got, want := rows("SELECT n * 2, UPPER(level), CONCAT(level, '-', user.id), user->>'$.id' FROM logs LIMIT 5", d), [][]string{
		{"18014398509481986", "WARN", "warn-7", "7"},
		{"5.0", "INFO", "NULL", "NULL"},
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("expr: %v\nwant %v", got, want)
	}

	// 网关过滤、排序与分页
	nums := docs(
		bson.D{{Key: "n", Value: int32(5)}, {Key: "msg", Value: "m5"}, {Key: "tags", Value: bson.A{"a"}}},
		bson.D{{Key: "n", Value: int32(4)}, {Key: "msg", Value: "m4"}, {Key: "tags", Value: bson.A{"x", "y"}}},
		bson.D{{Key: "n", Value: int32(3)}, {Key: "msg", Value: "m3"}, {Key: "tags", Value: bson.A{"a", "b", "c"}}},
		bson.D{{Key: "n", Value: int32(1)}, {Key: "msg", Value: "m1"}, {Key: "tags", Value: bson.A{"a", "b"}}},
	)
	if got, want := rows("SELECT n, msg FROM logs WHERE level = 'warn' AND JSON_LENGTH(tags) > 1 ORDER BY n DESC LIMIT 1, 2", nums),
		[][]string{{"3", "m3"}, {"1", "m1"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("gateway filter: %v\nwant %v", got, want)
	}
	shuffled := docs(bson.D{{Key: "n", Value: int32(3)}}, bson.D{{Key: "n", Value: int32(1)}}, bson.D{{Key: "n", Value: int32(2)}}, bson.D{{Key: "n", Value: int32(4)}})
	if got, want := rows("SELECT n FROM logs ORDER BY n % 2, n DESC LIMIT 10", shuffled), [][]string{{"4"}, {"2"}, {"3"}, {"1"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("gateway sort: %v", got)
	}
	if got, want := rows("SELECT n FROM logs ORDER BY n % 2, n DESC LIMIT 1 OFFSET 1", shuffled), [][]string{{"2"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("gateway sort offset: %v", got)
	}
	or := docs(bson.D{{Key: "level", Value: "warn"}, {Key: "n", Value: int32(1)}}, bson.D{{Key: "level", Value: "info"}, {Key: "n", Value: int32(1)}},
		bson.D{{Key: "level", Value: "info"}, {Key: "n", Value: int32(5)}})
	if got, want := rows("SELECT n FROM logs WHERE level = 'warn' OR n + 1 > 5 LIMIT 10", or), [][]string{{"1"}, {"5"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("gateway or: %v", got)
	}

	// 聚合：取第一个文档；没有文档时 COUNT、SUM 为 0，其余为 NULL
	agg := docs(bson.D{{Key: "a0", Value: int32(42)}, {Key: "a1", Value: int32(3)}, {Key: "a2", Value: int64(120)}, {Key: "a3", Value: ts},
		{Key: "a4", Value: nil}, {Key: "a5", Value: 2.5}})
	sql := "SELECT COUNT(*), COUNT(DISTINCT level), SUM(n), MIN(ts), AVG(n), MAX(n) FROM logs"
	if got, want := rows(sql, agg), [][]string{{"42", "3", "120", "2024-01-02 03:04:05.006", "NULL", "2.5"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("aggregate: %v\nwant %v", got, want)
	}
	if got, want := rows(sql, nil), [][]string{{"0", "0", "0", "NULL", "NULL", "NULL"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("empty aggregate: %v\nwant %v", got, want)
	}

	// JSON 函数的错误与 MySQL 一致，只在对具体行求值时触发
	pl, err := planOf(t, c, "SELECT level FROM logs WHERE JSON_EXTRACT(user, 'x') = 1 LIMIT 1", nil)
	if err != nil {
		t.Fatal(err)
	}
	var me *mysqlError
	if _, err = c.mongoRows(context.Background(), pl, d); !errors.As(err, &me) || me.code != 3143 {
		t.Errorf("invalid json path: %v", err)
	}
	if got, err := c.mongoRows(context.Background(), pl, nil); err != nil || len(got) != 0 {
		t.Errorf("invalid json path without documents: %v, %v", got, err)
	}

	// 候选文档超过上限时报错
	many := make([]map[string]any, mongoScanLimit+1)
	for i := range many {
		many[i] = map[string]any{}
	}
	pl, err = planOf(t, c, "SELECT n FROM logs WHERE n + 1 > 2 LIMIT 5", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.mongoRows(context.Background(), pl, many); err == nil || !strings.Contains(err.Error(), "10001 documents match the conditions that mongodb can evaluate") {
		t.Errorf("too many candidates: %v", err)
	}
}

// 采样推断列：子文档展开，数值取较宽的类型，类型不一致为 json。
func TestMongoInferColumns(t *testing.T) {
	oid := bson.NewObjectID()
	docs := []bson.D{
		{{Key: "_id", Value: oid}, {Key: "a", Value: int32(1)}, {Key: "b", Value: "x"}, {Key: "c", Value: nil}, {Key: "d", Value: bson.D{{Key: "e", Value: true}, {Key: "f", Value: bson.D{{Key: "g", Value: 1.5}}}}},
			{Key: "h", Value: bson.A{1}}, {Key: "i", Value: bson.D{}}, {Key: "j", Value: bson.NewDateTimeFromTime(time.Now())}},
		{{Key: "_id", Value: bson.NewObjectID()}, {Key: "a", Value: int64(2)}, {Key: "b", Value: int32(5)}, {Key: "c", Value: "now text"}, {Key: "k", Value: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}},
			{Key: "l", Value: bson.Binary{Subtype: bson.TypeBinaryGeneric, Data: []byte{1}}}, {Key: "m", Value: int32(1)}},
		{{Key: "a", Value: 3.5}, {Key: "m", Value: bson.Decimal128{}}, {Key: "n", Value: nil}},
	}
	want := []mongoColumn{
		{"_id", "varchar(24)", "objectId"},
		{"a", "double", "double"},
		{"b", "json", "mixed"},
		{"c", "text", "string"},
		{"d.e", "tinyint(1)", "bool"},
		{"d.f.g", "double", "double"},
		{"h", "json", "array"},
		{"i", "json", "object"},
		{"j", "datetime(3)", "date"},
		{"k", "varchar(36)", "uuid"},
		{"l", "blob", "binData"},
		{"m", "decimal(65,30)", "decimal"},
		{"n", "json", "null"},
	}
	if got := mongoInferColumns(docs); !reflect.DeepEqual(got, want) {
		t.Errorf("columns = %v\nwant %v", got, want)
	}
	if got := mongoInferColumns(nil); !reflect.DeepEqual(got, []mongoColumn{{"_id", "varchar(24)", "objectId"}}) {
		t.Errorf("empty collection columns = %v", got)
	}
	// _id 不是 ObjectId 时以样本为准
	if got := mongoInferColumns([]bson.D{{{Key: "_id", Value: "k1"}}}); !reflect.DeepEqual(got, []mongoColumn{{"_id", "text", "string"}}) {
		t.Errorf("string _id columns = %v", got)
	}
}

// BSON 值规范为 _source 的形式。
func TestMongoNorm(t *testing.T) {
	oid, _ := bson.ObjectIDFromHex("65f0c0ffee0000000000abcd")
	dec, _ := bson.ParseDecimal128("12.50")
	nan, _ := bson.ParseDecimal128("NaN")
	in := bson.D{
		{Key: "oid", Value: oid},
		{Key: "i32", Value: int32(-3)},
		{Key: "i64", Value: int64(9007199254740993)},
		{Key: "f", Value: 1e20},
		{Key: "fi", Value: float64(12)},
		{Key: "nan", Value: nan},
		{Key: "dec", Value: dec},
		{Key: "date", Value: bson.NewDateTimeFromTime(time.Date(2024, 1, 2, 3, 4, 5, 6000000, time.FixedZone("x", 8*3600)))},
		{Key: "uuid", Value: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte{0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00}}},
		{Key: "bin", Value: bson.Binary{Data: []byte("raw")}},
		{Key: "re", Value: bson.Regex{Pattern: "^a", Options: "i"}},
		{Key: "arr", Value: bson.A{int32(1), bson.D{{Key: "x", Value: nil}}}},
		{Key: "doc", Value: bson.M{"k": "v"}},
	}
	got := mongoNorm(in).(map[string]any)
	want := map[string]any{
		"oid": "65f0c0ffee0000000000abcd", "i32": json.Number("-3"), "i64": json.Number("9007199254740993"),
		"f": json.Number("1e20"), "fi": json.Number("12"), "nan": "NaN", "dec": json.Number("12.50"),
		"date": "2024-01-01 19:04:05.006", "uuid": "123e4567-e89b-12d3-a456-426614174000", "bin": "raw", "re": "/^a/i",
		"arr": []any{json.Number("1"), map[string]any{"x": nil}}, "doc": map[string]any{"k": "v"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("norm = %#v\nwant %#v", got, want)
	}
	// 规范后的值可以直接序列化，数字保持精度
	if b, err := json.Marshal(got["arr"]); err != nil || string(b) != `[1,{"x":null}]` {
		t.Errorf("marshal = %s, %v", b, err)
	}
}
