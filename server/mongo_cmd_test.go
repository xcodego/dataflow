package server

import (
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func tokShell(t *testing.T, s string) []token {
	t.Helper()
	toks, err := tokenize(s)
	if err != nil {
		t.Fatal(err)
	}
	for len(toks) > 0 && toks[len(toks)-1].kind == 'y' && toks[len(toks)-1].text == ";" {
		toks = toks[:len(toks)-1]
	}
	return toks
}

func TestParseMongoShell(t *testing.T) {
	i32 := func(n int64) *int64 { return &n }
	tests := []struct {
		name string
		sql  string
		ok   bool
		err  bool
		want *mongoShell
	}{
		{"admin hello", "db.adminCommand({ hello: 1 })", true, false,
			&mongoShell{admin: true, cmd: bson.D{{Key: "hello", Value: int32(1)}}}},
		{"run ping", "db.runCommand({ ping: 1 });", true, false,
			&mongoShell{cmd: bson.D{{Key: "ping", Value: int32(1)}}}},
		{"quoted key", `db.runCommand({ "ping": 1 })`, true, false,
			&mongoShell{cmd: bson.D{{Key: "ping", Value: int32(1)}}}},
		{"nested", "db.adminCommand({ hello: 1, client: { name: 'dataflow', v: 2 } })", true, false,
			&mongoShell{admin: true, cmd: bson.D{
				{Key: "hello", Value: int32(1)},
				{Key: "client", Value: bson.D{
					{Key: "name", Value: "dataflow"},
					{Key: "v", Value: int32(2)},
				}},
			}}},
		{"array", "db.runCommand({ buildInfo: 1, ok: [true, false, null] })", true, false,
			&mongoShell{cmd: bson.D{
				{Key: "buildInfo", Value: int32(1)},
				{Key: "ok", Value: bson.A{true, false, nil}},
			}}},
		{"trailing comma", "db.runCommand({ ping: 1, })", true, false,
			&mongoShell{cmd: bson.D{{Key: "ping", Value: int32(1)}}}},
		{"find empty", "db.users.find()", true, false,
			&mongoShell{coll: "users", method: "find"}},
		{"find filter", "db.users.find({ level: 'warn' })", true, false,
			&mongoShell{coll: "users", method: "find", args: []any{bson.D{{Key: "level", Value: "warn"}}}}},
		{"find proj", "db.users.find({}, { msg: 1 })", true, false,
			&mongoShell{coll: "users", method: "find", args: []any{bson.D{}, bson.D{{Key: "msg", Value: int32(1)}}}}},
		{"find chain", "db.users.find({ a: 1 }).sort({ n: -1 }).skip(2).limit(10)", true, false,
			&mongoShell{coll: "users", method: "find",
				args:  []any{bson.D{{Key: "a", Value: int32(1)}}},
				sort:  bson.D{{Key: "n", Value: int32(-1)}},
				skip:  i32(2),
				limit: i32(10)}},
		{"findOne", "db.logs.findOne({ _id: 'x' })", true, false,
			&mongoShell{coll: "logs", method: "findOne", args: []any{bson.D{{Key: "_id", Value: "x"}}}}},
		{"countDocuments", "db.users.countDocuments({ status: 1 })", true, false,
			&mongoShell{coll: "users", method: "countDocuments", args: []any{bson.D{{Key: "status", Value: int32(1)}}}}},
		{"countDocuments empty", "db.users.countDocuments()", true, false,
			&mongoShell{coll: "users", method: "countDocuments"}},
		{"countDocuments empty filter", "db.users.countDocuments({})", true, false,
			&mongoShell{coll: "users", method: "countDocuments", args: []any{bson.D{}}}},
		{"countDocuments null", "db.users.countDocuments(null)", true, false,
			&mongoShell{coll: "users", method: "countDocuments", args: []any{nil}}},
		{"countDocuments two args", "db.users.countDocuments({ a: 1 }, { limit: 1 })", true, true, nil},
		{"countDocuments not document", "db.users.countDocuments(1)", true, true, nil},
		{"countDocuments chain", "db.users.countDocuments({ a: 1 }).limit(1)", true, true, nil},
		{"backtick coll", "db.`user-logs`.find()", true, false,
			&mongoShell{coll: "user-logs", method: "find"}},
		{"not shell", "SELECT * FROM logs LIMIT 1", false, false, nil},
		{"insert sql", "INSERT INTO logs (a) VALUES (1)", false, false, nil},
		{"db method only", "db.stats()", true, true, nil},
		{"unknown coll method", "db.users.aggregate([])", true, true, nil},
		{"deleteOne", `db.users.deleteOne({ name: "shark" })`, true, false,
			&mongoShell{coll: "users", method: "deleteOne", args: []any{
				bson.D{{Key: "name", Value: "shark"}},
			}}},
		{"deleteMany", "db.users.deleteMany({ status: 0 })", true, false,
			&mongoShell{coll: "users", method: "deleteMany", args: []any{
				bson.D{{Key: "status", Value: int32(0)}},
			}}},
		{"deleteOne empty filter", "db.users.deleteOne({})", true, true, nil},
		{"deleteMany empty filter", "db.users.deleteMany({})", true, true, nil},
		{"deleteOne no args", "db.users.deleteOne()", true, true, nil},
		{"deleteMany no args", "db.users.deleteMany()", true, true, nil},
		{"deleteOne two args", "db.users.deleteOne({ a: 1 }, { a: 2 })", true, true, nil},
		{"deleteOne not document", "db.users.deleteOne(1)", true, true, nil},
		{"deleteOne chain", "db.users.deleteOne({ a: 1 }).limit(1)", true, true, nil},
		{"deleteMany chain", "db.users.deleteMany({ a: 1 }).limit(1)", true, true, nil},
		{"drop", "db.users.drop()", true, false,
			&mongoShell{coll: "users", method: "drop"}},
		{"drop with arg", "db.users.drop({})", true, true, nil},
		{"drop chain", "db.users.drop().limit(1)", true, true, nil},
		{"updateOne", `db.users.updateOne({ name: "shark" }, { $set: { age: 31, city: "Osaka" } })`, true, false,
			&mongoShell{coll: "users", method: "updateOne", args: []any{
				bson.D{{Key: "name", Value: "shark"}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "age", Value: int32(31)}, {Key: "city", Value: "Osaka"}}}},
			}}},
		{"updateMany", "db.users.updateMany({ status: 1 }, { $set: { status: 2 } })", true, false,
			&mongoShell{coll: "users", method: "updateMany", args: []any{
				bson.D{{Key: "status", Value: int32(1)}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(2)}}}},
			}}},
		{"replaceOne", `db.users.replaceOne({ name: "Tom" }, { name: "Tom", age: 26, city: "Tokyo" })`, true, false,
			&mongoShell{coll: "users", method: "replaceOne", args: []any{
				bson.D{{Key: "name", Value: "Tom"}},
				bson.D{{Key: "name", Value: "Tom"}, {Key: "age", Value: int32(26)}, {Key: "city", Value: "Tokyo"}},
			}}},
		{"replaceOne one arg", "db.users.replaceOne({ a: 1 })", true, true, nil},
		{"replaceOne chain", "db.users.replaceOne({ a: 1 }, { a: 2 }).limit(1)", true, true, nil},
		{"updateOne empty filter", "db.users.updateOne({}, { $set: { a: 1 } })", true, false,
			&mongoShell{coll: "users", method: "updateOne", args: []any{bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: int32(1)}}}}}}},
		{"updateOne one arg", "db.users.updateOne({ a: 1 })", true, true, nil},
		{"updateMany one arg", "db.users.updateMany({ a: 1 })", true, true, nil},
		{"updateOne upsert", "db.users.updateOne({ a: 1 }, { $set: { b: 2 } }, { upsert: true })", true, false,
			&mongoShell{coll: "users", method: "updateOne", upsert: true, args: []any{
				bson.D{{Key: "a", Value: int32(1)}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "b", Value: int32(2)}}}},
				bson.D{{Key: "upsert", Value: true}},
			}}},
		{"updateMany upsert false", "db.users.updateMany({ a: 1 }, { $set: { b: 2 } }, { upsert: false })", true, false,
			&mongoShell{coll: "users", method: "updateMany", args: []any{
				bson.D{{Key: "a", Value: int32(1)}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "b", Value: int32(2)}}}},
				bson.D{{Key: "upsert", Value: false}},
			}}},
		{"updateOne options empty", "db.users.updateOne({ a: 1 }, { $set: { b: 2 } }, {})", true, false,
			&mongoShell{coll: "users", method: "updateOne", args: []any{
				bson.D{{Key: "a", Value: int32(1)}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "b", Value: int32(2)}}}},
				bson.D{},
			}}},
		{"updateOne unknown option", "db.users.updateOne({ a: 1 }, { $set: { b: 2 } }, { multi: true })", true, true, nil},
		{"updateOne upsert not bool", "db.users.updateOne({ a: 1 }, { $set: { b: 2 } }, { upsert: 1 })", true, true, nil},
		{"updateOne options not doc", "db.users.updateOne({ a: 1 }, { $set: { b: 2 } }, 1)", true, true, nil},
		{"updateOne four args", "db.users.updateOne({ a: 1 }, { $set: { b: 2 } }, { upsert: true }, 1)", true, true, nil},
		{"updateOne filter not doc", "db.users.updateOne(1, { $set: { a: 1 } })", true, true, nil},
		{"updateOne update not doc", "db.users.updateOne({ a: 1 }, 1)", true, true, nil},
		{"updateOne chain", "db.users.updateOne({ a: 1 }, { $set: { b: 2 } }).limit(1)", true, true, nil},
		{"updateMany chain", "db.users.updateMany({ a: 1 }, { $set: { b: 2 } }).limit(1)", true, true, nil},
		{"insertOne", "db.users.insertOne({ name: 'shark', age: 30, city: 'Kobe', tags: ['go', 'mongodb'], status: 1 })", true, false,
			&mongoShell{coll: "users", method: "insertOne", args: []any{bson.D{
				{Key: "name", Value: "shark"}, {Key: "age", Value: int32(30)}, {Key: "city", Value: "Kobe"},
				{Key: "tags", Value: bson.A{"go", "mongodb"}}, {Key: "status", Value: int32(1)},
			}}}},
		{"insertOne empty doc", "db.users.insertOne({})", true, false,
			&mongoShell{coll: "users", method: "insertOne", args: []any{bson.D{}}}},
		{"insertOne no args", "db.users.insertOne()", true, true, nil},
		{"insertOne two args", "db.users.insertOne({ a: 1 }, { a: 2 })", true, true, nil},
		{"insertOne not document", "db.users.insertOne(1)", true, true, nil},
		{"insertOne chain", "db.users.insertOne({ a: 1 }).limit(1)", true, true, nil},
		{"insertOne bad date", "db.users.insertOne({ ts: new Date('nope') })", true, true, nil},
		{"new Date bad arg", "db.users.insertOne({ ts: new Date(1) })", true, true, nil},
		{"new Date not Date", "db.users.insertOne({ ts: new Foo() })", true, true, nil},
		{"new Date no paren", "db.users.insertOne({ ts: new Date })", true, true, nil},
		{"insertMany", `db.users.insertMany([
  { name: "Tom", age: 25, city: "Tokyo", status: 1 },
  { name: "Jack", age: 28, city: "Osaka", status: 1 },
  { name: "Lucy", age: 22, city: "Kobe", status: 0 }
])`, true, false,
			&mongoShell{coll: "users", method: "insertMany", args: []any{bson.A{
				bson.D{{Key: "name", Value: "Tom"}, {Key: "age", Value: int32(25)}, {Key: "city", Value: "Tokyo"}, {Key: "status", Value: int32(1)}},
				bson.D{{Key: "name", Value: "Jack"}, {Key: "age", Value: int32(28)}, {Key: "city", Value: "Osaka"}, {Key: "status", Value: int32(1)}},
				bson.D{{Key: "name", Value: "Lucy"}, {Key: "age", Value: int32(22)}, {Key: "city", Value: "Kobe"}, {Key: "status", Value: int32(0)}},
			}}}},
		{"insertMany one", "db.users.insertMany([{ a: 1 }])", true, false,
			&mongoShell{coll: "users", method: "insertMany", args: []any{bson.A{bson.D{{Key: "a", Value: int32(1)}}}}}},
		{"insertMany empty", "db.users.insertMany([])", true, true, nil},
		{"insertMany no args", "db.users.insertMany()", true, true, nil},
		{"insertMany not array", "db.users.insertMany({ a: 1 })", true, true, nil},
		{"insertMany elem not doc", "db.users.insertMany([1])", true, true, nil},
		{"insertMany chain", "db.users.insertMany([{ a: 1 }]).limit(1)", true, true, nil},
		{"missing paren", "db.adminCommand { hello: 1 }", true, true, nil},
		{"not document", "db.runCommand(1)", true, true, nil},
		{"extra", "db.runCommand({ ping: 1 }) x", true, true, nil},
		{"bad chain", "db.users.find().explain()", true, true, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok, err := parseMongoShell(tokShell(t, tt.sql))
			if ok != tt.ok {
				t.Fatalf("ok = %v, want %v (err=%v)", ok, tt.ok, err)
			}
			if !tt.ok {
				return
			}
			if tt.err {
				if err == nil {
					t.Fatal("want error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %#v\nwant %#v", got, tt.want)
			}
		})
	}
}

// new Date() 的值依赖当前时间，单独检查：无参数取当前时间（UTC），字符串参数按 UTC 解释。
func TestParseMongoShellDate(t *testing.T) {
	before := time.Now().UTC().Truncate(time.Millisecond)
	st, ok, err := parseMongoShell(tokShell(t, "db.users.insertOne({ create_time: new Date(), ts: new Date('2024-01-02 03:04:05') })"))
	after := time.Now().UTC()
	if !ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	doc := st.args[0].(bson.D)
	now, okNow := doc[0].Value.(bson.DateTime)
	if !okNow || now.Time().Before(before) || now.Time().After(after) {
		t.Errorf("new Date() = %v, want between %v and %v", doc[0].Value, before, after)
	}
	want := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	if got, okTs := doc[1].Value.(bson.DateTime); !okTs || !got.Time().Equal(want) {
		t.Errorf("new Date(str) = %v, want %v", doc[1].Value, want)
	}
}

func TestMongoCmdNeed(t *testing.T) {
	if got := mongoCmdNeed("hello"); got != permRead {
		t.Errorf("hello: %v", got)
	}
	if got := mongoCmdNeed("insert"); got != permWrite {
		t.Errorf("insert: %v", got)
	}
	if got := mongoCmdNeed("dropDatabase"); got != permAdmin {
		t.Errorf("dropDatabase: %v", got)
	}
}

func TestMongoShellEmptyCols(t *testing.T) {
	if got := mongoShellEmptyCols(nil); !reflect.DeepEqual(got, []string{" "}) {
		t.Fatalf("nil projection = %q", got)
	}
	if got := mongoShellEmptyCols(bson.D{}); !reflect.DeepEqual(got, []string{" "}) {
		t.Fatalf("empty projection = %q", got)
	}
	if got := mongoShellEmptyCols(bson.D{{Key: "name", Value: int32(1)}}); !reflect.DeepEqual(got, []string{"_id", "name"}) {
		t.Fatalf("projection = %q", got)
	}
}

func TestMongoShellDocs(t *testing.T) {
	cols, rows := mongoShellDocs(nil)
	if cols != nil || rows != nil {
		t.Fatalf("empty: cols=%v rows=%v", cols, rows)
	}
	if got := mongoProjectionCols(bson.D{{Key: "name", Value: int32(1)}, {Key: "age", Value: int32(1)}}); !reflect.DeepEqual(got, []string{"_id", "name", "age"}) {
		t.Fatalf("projection cols = %v", got)
	}
	if got := mongoProjectionCols(bson.D{{Key: "_id", Value: int32(0)}, {Key: "name", Value: int32(1)}}); !reflect.DeepEqual(got, []string{"name"}) {
		t.Fatalf("projection hide _id = %v", got)
	}
	docs := []bson.D{
		{{Key: "msg", Value: "hi"}, {Key: "_id", Value: "a"}, {Key: "user", Value: bson.D{{Key: "id", Value: int32(7)}}},
			{Key: "tags", Value: bson.A{"x", "y"}}, {Key: "ok", Value: true}},
		{{Key: "_id", Value: "b"}, {Key: "msg", Value: "bye"}, {Key: "n", Value: int32(3)}},
	}
	cols, rows = mongoShellDocs(docs)
	// _id 优先，其余按名字排序（与 BSON 首次出现顺序无关）
	wantCols := []string{"_id", "msg", "n", "ok", "tags", "user"}
	if !reflect.DeepEqual(cols, wantCols) {
		t.Fatalf("cols = %v, want %v", cols, wantCols)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d", len(rows))
	}
	// row0: _id=a, msg=hi, n=<null>, ok=1, tags=["x","y"], user={"id":7}
	if rows[0][0].String != "a" || rows[0][1].String != "hi" || rows[0][3].String != "1" {
		t.Errorf("row0 scalars: %v", rows[0])
	}
	if rows[0][5].String != `{"id":7}` {
		t.Errorf("user json = %q", rows[0][5].String)
	}
	if rows[0][4].String != `["x","y"]` {
		t.Errorf("tags json = %q", rows[0][4].String)
	}
	if rows[1][2].String != "3" || rows[1][4].Valid || rows[1][5].Valid {
		t.Errorf("row1: %v", rows[1])
	}
}
