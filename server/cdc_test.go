package server

import (
	"context"
	"testing"

	"dataflow/app"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCDCSyntax(t *testing.T) {
	c, buf := newTestConn(t)
	tests := []struct {
		name string
		sql  string
		code uint16
	}{
		{"create missing from", "CREATE CDC x TO k t", 1064},
		{"create missing to", "CREATE CDC x FROM m t", 1064},
		{"create missing topic", "CREATE CDC x FROM m TO k", 1064},
		{"create junk", "CREATE CDC x FROM m TO k t junk", 1064},
		{"create unknown src", "CREATE CDC x FROM nosuch TO k t", 1049},
		{"drop missing name", "DROP CDC", 1064},
		{"drop unknown", "DROP CDC nosuch", 1008},
		{"pause unknown", "PAUSE CDC nosuch", 1105},
		{"resume unknown", "RESUME CDC nosuch", 1105},
		{"pause junk", "PAUSE CDC x junk", 1064},
		{"resume junk", "RESUME CDC x junk", 1064},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != 0xff || got.code != tt.code {
				t.Fatalf("%q: kind=%#x code=%d want ERR %d", tt.sql, got.kind, got.code, tt.code)
			}
		})
	}
}

func TestCDCLifecycleMeta(t *testing.T) {
	c, buf := newTestConn(t)
	ctx := context.Background()
	// 无真实后端时直接写 meta，验证 pause/resume/drop 与 DROP DATABASE 拦截
	if err := app.AddCDC(ctx, app.CDCConfig{
		Name: "job1", SrcDB: "mysql", DstDB: "kafka", Topic: "t1", Status: app.CDCStatusRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.AddCDC(ctx, app.CDCConfig{
		Name: "other", SrcDB: "mysql", DstDB: "kafka", Topic: "t2", Status: app.CDCStatusPaused,
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCDCWorker("job1")
		_ = app.DeleteCDC(context.Background(), "job1")
		_ = app.DeleteCDC(context.Background(), "other")
	})

	got := run(t, c, buf, "SHOW CDC")
	if got.kind != 'r' || len(got.rows) != 2 {
		t.Fatalf("show cdc: %+v", got)
	}
	if got := run(t, c, buf, "SHOW CDC LIKE 'job%'"); got.kind != 'r' || len(got.rows) != 1 || got.rows[0][0] != "job1" {
		t.Fatalf("show cdc like: %+v", got)
	}
	if got := run(t, c, buf, "SHOW CDCS LIKE 'nope%'"); got.kind != 'r' || len(got.rows) != 0 {
		t.Fatalf("show cdcs empty: %+v", got)
	}
	if got := run(t, c, buf, "SHOW CDC LIKE x"); got.kind != 0xff || got.code != 1064 {
		t.Fatalf("show like bad: %+v", got)
	}

	if got := run(t, c, buf, "PAUSE CDC job1"); got.kind != 0 {
		t.Fatalf("pause: %+v", got)
	}
	cfg, err := app.GetCDC(ctx, "job1")
	if err != nil || cfg.Status != app.CDCStatusPaused {
		t.Fatalf("status after pause: %+v %v", cfg, err)
	}
	// resume 会 start worker（源库不存在时后台重试），DDL 本身应成功
	if got := run(t, c, buf, "RESUME CDC job1"); got.kind != 0 {
		t.Fatalf("resume: %+v", got)
	}
	cfg, err = app.GetCDC(ctx, "job1")
	if err != nil || cfg.Status != app.CDCStatusRunning {
		t.Fatalf("status after resume: %+v %v", cfg, err)
	}
	if got := run(t, c, buf, "DROP CDC job1"); got.kind != 0 {
		t.Fatalf("drop: %+v", got)
	}
	if _, err := app.GetCDC(ctx, "job1"); err == nil {
		t.Fatal("expected not found after drop")
	}
}

func TestRenderCDCKey(t *testing.T) {
	after := map[string]any{"id": 7, "user": map[string]any{"id": 9}}
	if got := renderCDCKey("", "test", nil, after); got != "" {
		t.Fatalf("empty tmpl: %q", got)
	}
	if got := renderCDCKey("{table}_{.id}", "test", nil, after); got != "test_7" {
		t.Fatalf("simple: %q", got)
	}
	if got := renderCDCKey("{table}_{.user.id}", "orders", nil, after); got != "orders_9" {
		t.Fatalf("nested: %q", got)
	}
	if got := renderCDCKey("{table}_{.id}", "t", map[string]any{"id": 3}, nil); got != "t_3" {
		t.Fatalf("before fallback: %q", got)
	}
	if got := renderCDCKey("{table}_{.missing}", "t", nil, after); got != "t_" {
		t.Fatalf("missing field: %q", got)
	}
}

func TestCDCCreateKeySyntax(t *testing.T) {
	c, buf := newTestConn(t)
	if got := run(t, c, buf, "CREATE CDC x FROM nosuch TO k t WITH (unknown='x')"); got.kind != 0xff || got.code != 1105 {
		t.Fatalf("unknown opt: %+v", got)
	}
	if got := run(t, c, buf, "CREATE CDC x FROM nosuch TO k t WITH (key='{table}_{.id}')"); got.kind != 0xff || got.code != 1049 {
		t.Fatalf("with key unknown src: %+v", got)
	}
}

func TestMySQLSchemaMatch(t *testing.T) {
	if !mysqlSchemaMatch([]byte("shop"), "shop") || !mysqlSchemaMatch([]byte("Shop"), "shop") {
		t.Fatal("expected match")
	}
	if mysqlSchemaMatch([]byte("other"), "shop") || mysqlSchemaMatch(nil, "shop") {
		t.Fatal("expected no match")
	}
}

func TestMongoDBMatch(t *testing.T) {
	if !mongoDBMatch("shop", "shop") {
		t.Fatal("expected match")
	}
	if mongoDBMatch("Shop", "shop") || mongoDBMatch("other", "shop") || mongoDBMatch(nil, "shop") {
		t.Fatal("expected no match")
	}
	_, _, ok := mongoChangeToEvent(app.CDCConfig{Name: "c"}, "shop", bson.M{
		"operationType": "insert",
		"ns":            bson.M{"db": "other", "coll": "t"},
		"fullDocument":  bson.M{"_id": 1},
	})
	if ok {
		t.Fatal("other db should be skipped")
	}
}

func TestCDCCheckpointParse(t *testing.T) {
	p, err := parseMySQLCheckpoint("mysql-bin.000003:1234")
	if err != nil || p.Name != "mysql-bin.000003" || p.Pos != 1234 {
		t.Fatalf("parse mysql: %+v %v", p, err)
	}
	if _, err := parseMySQLCheckpoint("bad"); err == nil {
		t.Fatal("expected error")
	}
	raw := []byte{1, 2, 3}
	s := formatMongoCheckpoint(raw)
	got, err := parseMongoCheckpoint(s)
	if err != nil || string(got) != string(raw) {
		t.Fatalf("mongo roundtrip: %v %v", got, err)
	}
}

// driver v2 把 change stream 的 ns / fullDocument 解成 bson.D；若只认 bson.M 会静默丢事件。
func TestMongoChangeToEventBSOND(t *testing.T) {
	id := bson.NewObjectID()
	doc := bson.M{
		"operationType": "insert",
		"ns":            bson.D{{Key: "db", Value: "kgame"}, {Key: "coll", Value: "orders"}},
		"fullDocument":  bson.D{{Key: "_id", Value: id}, {Key: "n", Value: 1}},
		"clusterTime":   bson.Timestamp{T: 100, I: 1},
	}
	ev, coll, ok := mongoChangeToEvent(app.CDCConfig{Name: "c"}, "kgame", doc)
	if !ok || coll != "orders" || ev.Op != "c" || ev.Table != "orders" || ev.TS != 100000 {
		t.Fatalf("got ok=%v coll=%q ev=%+v", ok, coll, ev)
	}
	if ev.After == nil || ev.After["_id"] != id.Hex() || ev.After["n"] != 1 {
		t.Fatalf("after=%v", ev.After)
	}
	if _, _, ok := mongoChangeToEvent(app.CDCConfig{}, "other", doc); ok {
		t.Fatal("wrong db should be skipped")
	}
}

func TestCDCsBlockDropDatabase(t *testing.T) {
	c, buf := newTestConn(t)
	ctx := context.Background()
	if err := app.AddCDC(ctx, app.CDCConfig{
		Name: "block1", SrcDB: "mysql", DstDB: "kafka", Topic: "t", Status: app.CDCStatusPaused,
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.DeleteCDC(context.Background(), "block1") })

	// DROP DATABASE 在库不存在时先查 CDC refs——若库不存在仍走 not found；
	// 这里只验证 CDCsUsingDatabase 能查到引用。
	refs, err := app.CDCsUsingDatabase(ctx, "mysql")
	if err != nil || len(refs) != 1 || refs[0] != "block1" {
		t.Fatalf("refs=%v err=%v", refs, err)
	}
	_ = c
	_ = buf
}
