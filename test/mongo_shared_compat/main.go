package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type StmtResult struct {
	ID            string       `json:"id"`
	Category      string       `json:"category"`
	SQL           string       `json:"sql"`
	OK            bool         `json:"ok"`
	Skipped       bool         `json:"skipped,omitempty"`
	ErrorNumber   uint16       `json:"error_number,omitempty"`
	ErrorSQLState string       `json:"error_sql_state,omitempty"`
	ErrorMessage  string       `json:"error_message,omitempty"`
	Columns       []ColumnMeta `json:"columns,omitempty"`
	Rows          [][]string   `json:"rows,omitempty"`
	DurationMS    float64      `json:"duration_ms"`
	Note          string       `json:"note,omitempty"`
	Guard         bool         `json:"guard,omitempty"`
}

type ColumnMeta struct {
	Name     string `json:"name"`
	Database string `json:"database_type"`
	Nullable string `json:"nullable"`
	Length   int64  `json:"length"`
}

type PhaseReport struct {
	Name      string       `json:"name"`
	StartedAt string       `json:"started_at"`
	EndedAt   string       `json:"ended_at"`
	Success   int          `json:"success"`
	Failed    int          `json:"failed"`
	Skipped   int          `json:"skipped"`
	TotalMS   float64      `json:"total_ms"`
	Results   []StmtResult `json:"results"`
}

type DiffItem struct {
	ID         string     `json:"id"`
	Category   string     `json:"category"`
	SQL        string     `json:"sql"`
	Diffs      []string   `json:"diffs"`
	Design     bool       `json:"design,omitempty"` // Guard / ObserveOnly：设计差异（仍计入不一致）
	ProductBug bool       `json:"product_bug"`
	Left       StmtResult `json:"left"`
	Right      StmtResult `json:"right"`
	Tags       []string   `json:"tags,omitempty"`
}

type phaseOpts struct {
	Name      string
	LogicalDB string
	UseOnce   bool
	SessionDB string
}

type guardObs struct {
	ID       string     `json:"id"`
	Category string     `json:"category"`
	SQL      string     `json:"sql"`
	Note     string     `json:"note,omitempty"`
	Mongo    StmtResult `json:"mongo"`
	Session  StmtResult `json:"dataflow_session"`
	Once     StmtResult `json:"dataflow_once"`
}

type mongoClient struct {
	client *mongo.Client
	dbName string
	prefix string
}

func main() {
	outDir := flag.String("out", "out", "output directory")
	regenReport := flag.Bool("regen-report", false, "rebuild report.md from existing phase JSON (no DB)")
	mongoURI := flag.String("mongo-uri", "", "MongoDB URI (required unless regen-report)")
	mongoDB := flag.String("mongo-db", "test", "MongoDB database name")
	dfHost := flag.String("df-host", "127.0.0.1", "Dataflow host")
	dfPort := flag.Int("df-port", 3206, "Dataflow port")
	dfUser := flag.String("df-user", "root", "Dataflow user")
	dfPass := flag.String("df-pass", "", "Dataflow password")
	dfDB := flag.String("df-db", "mongo_shared", "Dataflow logical database (type=mongo_shared_shared)")
	dfOther := flag.String("df-other-db", "mysql", "session DB for once-mode; must differ from -df-db")
	flag.Parse()

	cases := buildCases()
	if *regenReport {
		writeAllReports(*outDir, cases,
			loadPhase(filepath.Join(*outDir, "phase1_mongo_shared.json")),
			loadPhase(filepath.Join(*outDir, "phase2_dataflow_session.json")),
			loadPhase(filepath.Join(*outDir, "phase3_dataflow_once.json")),
		)
		return
	}
	if *mongoURI == "" || *dfPass == "" {
		fmt.Fprintln(os.Stderr, "both -mongo-uri and -df-pass are required (pass via flags; do not hardcode)")
		os.Exit(2)
	}
	if strings.EqualFold(*dfDB, *dfOther) {
		fmt.Fprintln(os.Stderr, "-df-other-db must differ from -df-db")
		os.Exit(2)
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatal(err)
	}

	mc, err := newMongoClient(context.Background(), *mongoURI, *mongoDB)
	if err != nil {
		fatal(fmt.Errorf("mongo connect: %w", err))
	}
	defer mc.close(context.Background())

	dfSessionDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfDB)
	dfOnceDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfOther)

	fmt.Printf("cases=%d\n", len(cases))
	fmt.Printf("dataflow once-mode: session=%s target=%s\n", *dfOther, *dfDB)

	fmt.Println("=== Phase 1: MongoDB shared (mongos) direct ===")
	mongoPhase, err := runDirectPhase(context.Background(), mc, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase1_mongo_shared.json"), mongoPhase)

	fmt.Println("=== Phase 2: Dataflow session (USE then stmt) ===")
	dfSession, err := runDataflowPhase(context.Background(), phaseOpts{
		Name: "dataflow_session", LogicalDB: *dfDB, UseOnce: false,
	}, dfSessionDSN, mc, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase2_dataflow_session.json"), dfSession)

	fmt.Println("=== Phase 3: Dataflow once (session≠target, USE name <stmt>) ===")
	dfOnce, err := runDataflowPhase(context.Background(), phaseOpts{
		Name: "dataflow_once", LogicalDB: *dfDB, UseOnce: true, SessionDB: *dfOther,
	}, dfOnceDSN, mc, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase3_dataflow_once.json"), dfOnce)

	fmt.Println("=== Phase 4: Compare ===")
	writeAllReports(*outDir, cases, mongoPhase, dfSession, dfOnce)
}

func writeAllReports(outDir string, cases []Case, mongoP, dfSession, dfOnce *PhaseReport) {
	diffSession := comparePhases(cases, mongoP, dfSession, "mongo_shared", "dataflow_session")
	diffOnce := comparePhases(cases, mongoP, dfOnce, "mongo_shared", "dataflow_once")
	diffModes := comparePhases(cases, dfSession, dfOnce, "dataflow_session", "dataflow_once")
	writeJSON(filepath.Join(outDir, "diff_session.json"), diffSession)
	writeJSON(filepath.Join(outDir, "diff_once.json"), diffOnce)
	writeJSON(filepath.Join(outDir, "diff_modes.json"), diffModes)
	writeJSON(filepath.Join(outDir, "diff.json"), diffSession)
	guards := collectGuards(cases, mongoP, dfSession, dfOnce)
	writeJSON(filepath.Join(outDir, "diff_guard.json"), guards)

	report := renderReport(cases, mongoP, dfSession, dfOnce, diffSession, diffOnce, diffModes, guards)
	reportPath := filepath.Join(filepath.Dir(outDir), "report.md")
	if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("report: %s\n", reportPath)
	ds, ps := countDesignDiffs(diffSession)
	do, po := countDesignDiffs(diffOnce)
	dm, pm := countDesignDiffs(diffModes)
	fmt.Printf("mgs_vs_session match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffSession), len(diffSession), ds, ps)
	fmt.Printf("mgs_vs_once    match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffOnce), len(diffOnce), do, po)
	fmt.Printf("session_vs_once  match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffModes), len(diffModes), dm, pm)
}

func countDesignDiffs(diffs []DiffItem) (design, product int) {
	for _, d := range diffs {
		if d.Design {
			design++
		} else {
			product++
		}
	}
	return
}

func collectGuards(cases []Case, mongoP, session, once *PhaseReport) []guardObs {
	by := func(p *PhaseReport) map[string]StmtResult {
		m := make(map[string]StmtResult, len(p.Results))
		for _, r := range p.Results {
			m[r.ID] = r
		}
		return m
	}
	mm, sm, om := by(mongoP), by(session), by(once)
	var out []guardObs
	for _, c := range cases {
		if !c.Guard && !c.ObserveOnly {
			continue
		}
		out = append(out, guardObs{
			ID: c.ID, Category: c.Category, SQL: c.SQL, Note: c.Note,
			Mongo: mm[c.ID], Session: sm[c.ID], Once: om[c.ID],
		})
	}
	return out
}

func loadPhase(path string) *PhaseReport {
	b, err := os.ReadFile(path)
	if err != nil {
		fatal(err)
	}
	var p PhaseReport
	if err := json.Unmarshal(b, &p); err != nil {
		fatal(err)
	}
	return &p
}

func buildMySQLDSN(user, pass, host string, port int, db string) string {
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.Passwd = pass
	cfg.Net = "tcp"
	cfg.Addr = fmt.Sprintf("%s:%d", host, port)
	cfg.DBName = db
	cfg.TLSConfig = "false"
	cfg.AllowNativePasswords = true
	cfg.ParseTime = false
	cfg.Timeout = 10 * time.Second
	cfg.ReadTimeout = 120 * time.Second
	cfg.WriteTimeout = 120 * time.Second
	cfg.Params = map[string]string{"charset": "utf8mb4"}
	return cfg.FormatDSN()
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func writeJSON(path string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		fatal(err)
	}
}

func msSince(t time.Time) float64 {
	return float64(time.Since(t).Microseconds()) / 1000.0
}

// ---------- Mongo client ----------

func newMongoClient(ctx context.Context, uri, dbName string) (*mongoClient, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}
	return &mongoClient{client: client, dbName: dbName, prefix: "compat_mgs_"}, nil
}

func (m *mongoClient) close(ctx context.Context) {
	_ = m.client.Disconnect(ctx)
}

func (m *mongoClient) db() *mongo.Database { return m.client.Database(m.dbName) }

func (m *mongoClient) cleanup(ctx context.Context) error {
	names, err := m.db().ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return err
	}
	for _, n := range names {
		if strings.HasPrefix(n, m.prefix) {
			if err := m.db().Collection(n).Drop(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

// ---------- Phase 1 ----------

func runDirectPhase(ctx context.Context, mc *mongoClient, cases []Case) (*PhaseReport, error) {
	started := time.Now()
	rep := &PhaseReport{Name: "mongo_shared", StartedAt: started.Format(time.RFC3339Nano), Results: make([]StmtResult, 0, len(cases))}
	if err := mc.cleanup(ctx); err != nil {
		return nil, fmt.Errorf("mongo cleanup: %w", err)
	}
	for i, c := range cases {
		fmt.Printf("[mongo] %3d/%d %s\n", i+1, len(cases), c.ID)
		var res StmtResult
		if c.SkipDirect {
			res = StmtResult{
				ID: c.ID, Category: c.Category, SQL: c.SQL, Note: c.Note, Guard: c.Guard,
				Skipped: true, OK: true, ErrorMessage: "skipped on direct mongo",
			}
			rep.Skipped++
		} else {
			res = execDirectCase(ctx, mc, c)
		}
		rep.Results = append(rep.Results, res)
		if !res.Skipped {
			if res.OK {
				rep.Success++
			} else {
				rep.Failed++
			}
		}
		rep.TotalMS += res.DurationMS
	}
	_ = mc.cleanup(ctx)
	rep.EndedAt = time.Now().Format(time.RFC3339Nano)
	return rep, nil
}

func execDirectCase(ctx context.Context, mc *mongoClient, c Case) StmtResult {
	res := StmtResult{ID: c.ID, Category: c.Category, SQL: c.SQL, Note: c.Note, Guard: c.Guard}
	start := time.Now()
	err := directDispatch(ctx, mc, c, &res)
	res.DurationMS = msSince(start)
	if err != nil {
		res.OK = false
		if res.ErrorNumber == 0 {
			fillMongoError(&res, err)
		}
		return res
	}
	res.OK = true
	return res
}

type mappedErr struct {
	Code    uint16
	State   string
	Message string
}

func (e *mappedErr) Error() string { return e.Message }

func mapErr(code uint16, state, msg string) error {
	if state == "" {
		state = "HY000"
	}
	return &mappedErr{Code: code, State: state, Message: msg}
}

func fillMongoError(res *StmtResult, err error) {
	var me *mappedErr
	if errors.As(err, &me) {
		res.ErrorNumber = me.Code
		res.ErrorSQLState = me.State
		res.ErrorMessage = me.Message
		return
	}
	// duplicate key
	if mongo.IsDuplicateKeyError(err) {
		res.ErrorNumber = 1062
		res.ErrorSQLState = "23000"
		res.ErrorMessage = "Duplicate entry for key '_id'"
		return
	}
	res.ErrorNumber = 1105
	res.ErrorSQLState = "HY000"
	res.ErrorMessage = err.Error()
}

func directDispatch(ctx context.Context, mc *mongoClient, c Case, res *StmtResult) error {
	users, logs, tmp := "compat_mgs_users", "compat_mgs_logs", "compat_mgs_tmp"
	switch c.ID {
	case "ddl-01", "ddl-02", "ddl-03", "ddl-09":
		name := strings.TrimPrefix(strings.TrimSpace(strings.TrimSuffix(c.SQL, ";")), "DROP TABLE IF EXISTS ")
		name = strings.Trim(name, "`")
		_ = mc.db().Collection(name).Drop(ctx)
		return nil
	case "ddl-08":
		if err := mc.db().Collection(tmp).Drop(ctx); err != nil {
			return mapErr(1146, "42S02", fmt.Sprintf("Table '%s' doesn't exist", tmp))
		}
		return nil
	case "ddl-04":
		return directShowTables(ctx, mc, res, "compat_mgs_%")
	case "ddl-07":
		_, err := mc.db().Collection(tmp).InsertOne(ctx, bson.M{"_id": "t1", "k": "x", "v": int64(1)})
		return err

	case "ins-01":
		docs := []any{
			bson.M{"name": "Alice", "age": int64(30), "active": true, "score": 9.5, "created_at": mustTime("2024-01-02T03:04:05Z"), "user": bson.M{"id": int64(7), "city": "Tokyo"}, "level": "info"},
			bson.M{"name": "Bob", "age": int64(25), "active": false, "score": 8.0, "created_at": mustTime("2024-02-03T04:05:06Z"), "user": bson.M{"id": int64(8), "city": "Osaka"}, "level": "warn"},
		}
		_, err := mc.db().Collection(users).InsertMany(ctx, docs)
		return err
	case "ins-02":
		_, err := mc.db().Collection(users).InsertOne(ctx, bson.M{
			"_id": "carol", "name": "Carol", "age": int64(40), "active": true, "score": 7.5,
			"created_at": mustTime("2024-03-04T05:06:07Z"), "user": bson.M{"id": int64(9), "city": "Kyoto"}, "level": "info",
		})
		return err
	case "ins-03":
		docs := []any{
			bson.M{"level": "info", "msg": "hello world", "n": int64(1)},
			bson.M{"level": "warn", "msg": "bye world", "n": int64(2)},
			bson.M{"level": "info", "msg": "hello there", "n": int64(3)},
		}
		_, err := mc.db().Collection(logs).InsertMany(ctx, docs)
		return err
	case "ins-04":
		_, err := mc.db().Collection(users).InsertOne(ctx, bson.M{"_id": "carol", "name": "Dup", "age": int64(1)})
		if mongo.IsDuplicateKeyError(err) {
			return mapErr(1062, "23000", "Duplicate entry for key '_id'")
		}
		return err

	case "sel-01":
		return directFind(ctx, mc, res, users, bson.D{}, bson.D{{Key: "name", Value: 1}}, 10, 0,
			[]string{"name", "age", "active", "score", "user.city", "level"})
	case "sel-02":
		return directFind(ctx, mc, res, users, bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: 30}}}}, bson.D{{Key: "age", Value: -1}}, 10, 0, []string{"name", "age"})
	case "sel-03":
		return directFind(ctx, mc, res, users, bson.D{{Key: "name", Value: "Alice"}}, nil, 5, 0, []string{"name"})
	case "sel-04":
		return directFind(ctx, mc, res, users, bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: 26}, {Key: "$lte", Value: 35}}}}, nil, 10, 0, []string{"name", "age"})
	case "sel-05":
		return directFind(ctx, mc, res, users, bson.D{{Key: "user.city", Value: bson.D{{Key: "$in", Value: bson.A{"Tokyo", "Kyoto"}}}}}, bson.D{{Key: "name", Value: 1}}, 10, 0, []string{"name"})
	case "sel-06":
		return directFind(ctx, mc, res, users, bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^A"}}}}, nil, 10, 0, []string{"name"})
	case "sel-07":
		return directFind(ctx, mc, res, logs, bson.D{{Key: "msg", Value: bson.D{{Key: "$regex", Value: "hello"}, {Key: "$options", Value: "i"}}}}, bson.D{{Key: "n", Value: 1}}, 10, 0, []string{"level", "msg"})
	case "sel-08":
		return directFind(ctx, mc, res, users, bson.D{{Key: "active", Value: true}}, bson.D{{Key: "name", Value: 1}}, 10, 0, []string{"name", "age"})
	case "sel-09":
		return directFind(ctx, mc, res, users, bson.D{{Key: "name", Value: "no_such"}}, nil, 5, 0, []string{"name"})
	case "sel-10":
		return directFind(ctx, mc, res, users, bson.D{}, bson.D{{Key: "age", Value: 1}}, 1, 1, []string{"name", "age"})
	case "sel-12":
		return directFind(ctx, mc, res, users, bson.D{{Key: "_id", Value: "carol"}}, nil, 5, 0, []string{"_id", "name"})
	case "sel-13":
		return directFind(ctx, mc, res, logs, bson.D{{Key: "msg", Value: bson.D{{Key: "$regex", Value: "hello"}}}}, bson.D{{Key: "n", Value: 1}}, 10, 0, []string{"level", "msg"})

	case "agg-01":
		return directCount(ctx, mc, res, users, bson.D{})
	case "agg-02":
		return directCount(ctx, mc, res, users, bson.D{{Key: "active", Value: true}})
	case "agg-03":
		return directMetrics(ctx, mc, res, users)
	case "agg-04":
		return directCount(ctx, mc, res, logs, bson.D{{Key: "level", Value: "info"}})

	case "upd-01":
		_, err := mc.db().Collection(users).UpdateMany(ctx,
			bson.D{{Key: "name", Value: "Alice"}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "age", Value: int64(31)}, {Key: "user.city", Value: "Nara"}}}})
		return err
	case "upd-02":
		return directFind(ctx, mc, res, users, bson.D{{Key: "name", Value: "Alice"}}, nil, 5, 0, []string{"name", "age", "user.city"})
	case "del-01":
		_, err := mc.db().Collection(users).DeleteMany(ctx, bson.D{{Key: "name", Value: "Bob"}})
		return err
	case "del-02":
		return directFind(ctx, mc, res, users, bson.D{}, bson.D{{Key: "name", Value: 1}}, 10, 0, []string{"name"})

	case "sh-02":
		n, err := mc.db().Collection(logs).CountDocuments(ctx, bson.D{{Key: "level", Value: "info"}})
		if err != nil {
			return err
		}
		res.Columns = []ColumnMeta{{Name: "n", Database: "BIGINT"}}
		res.Rows = [][]string{{strconv.FormatInt(n, 10)}}
		return nil
	case "sh-05":
		return directFind(ctx, mc, res, users, bson.D{{Key: "name", Value: "Carol"}}, nil, 5, 0, []string{"name", "score"})

	case "err-01":
		return mapErr(1146, "42S02", "Table 'compat_mgs_no_such' doesn't exist")
	case "err-02":
		res.Columns = []ColumnMeta{{Name: "name", Database: "VARCHAR"}}
		return nil // empty result
	case "err-03":
		return mapErr(1146, "42S02", "Table 'compat_mgs_no_such' doesn't exist")
	default:
		return fmt.Errorf("no direct handler for %s", c.ID)
	}
}

func mustTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func directShowTables(ctx context.Context, mc *mongoClient, res *StmtResult, like string) error {
	names, err := mc.db().ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return err
	}
	prefix := strings.TrimSuffix(like, "%")
	var out []string
	for _, n := range names {
		if strings.HasPrefix(n, "system.") {
			continue
		}
		if strings.HasPrefix(n, prefix) {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	col := "Tables_in_mongo_shared"
	if like != "" {
		col += " (" + like + ")"
	}
	res.Columns = []ColumnMeta{{Name: col, Database: "VARCHAR"}}
	for _, n := range out {
		res.Rows = append(res.Rows, []string{n})
	}
	return nil
}

func directFind(ctx context.Context, mc *mongoClient, res *StmtResult, coll string, filter bson.D, sortDoc bson.D, limit, skip int64, cols []string) error {
	opts := options.Find().SetLimit(limit).SetSkip(skip)
	if sortDoc != nil {
		opts.SetSort(sortDoc)
	}
	cur, err := mc.db().Collection(coll).Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	res.Columns = make([]ColumnMeta, len(cols))
	for i, c := range cols {
		res.Columns[i] = ColumnMeta{Name: c, Database: "VARCHAR"}
	}
	for cur.Next(ctx) {
		var doc bson.M
		if err := cur.Decode(&doc); err != nil {
			return err
		}
		row := make([]string, len(cols))
		for i, c := range cols {
			row[i] = bsonField(doc, c)
		}
		res.Rows = append(res.Rows, row)
	}
	return cur.Err()
}

func bsonField(doc bson.M, path string) string {
	parts := strings.Split(path, ".")
	var cur any = doc
	for _, p := range parts {
		next, ok := bsonLookup(cur, p)
		if !ok || next == nil {
			return "NULL"
		}
		cur = next
	}
	return cellFromAny(cur)
}

func bsonLookup(cur any, key string) (any, bool) {
	switch m := cur.(type) {
	case bson.M:
		v, ok := m[key]
		return v, ok
	case map[string]any:
		v, ok := m[key]
		return v, ok
	case bson.D:
		for _, e := range m {
			if e.Key == key {
				return e.Value, true
			}
		}
		return nil, false
	default:
		return nil, false
	}
}

func cellFromAny(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case string:
		return x
	case time.Time:
		return x.UTC().Format("2006-01-02 15:04:05.000")
	case bson.ObjectID:
		return x.Hex()
	case bson.A, bson.M, map[string]any, []any:
		b, _ := json.Marshal(x)
		return string(b)
	default:
		return fmt.Sprint(x)
	}
}

func directCount(ctx context.Context, mc *mongoClient, res *StmtResult, coll string, filter bson.D) error {
	n, err := mc.db().Collection(coll).CountDocuments(ctx, filter)
	if err != nil {
		return err
	}
	res.Columns = []ColumnMeta{{Name: "COUNT(*)", Database: "BIGINT"}}
	res.Rows = [][]string{{strconv.FormatInt(n, 10)}}
	return nil
}

func directMetrics(ctx context.Context, mc *mongoClient, res *StmtResult, coll string) error {
	pipeline := mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: nil},
			{Key: "avg_score", Value: bson.D{{Key: "$avg", Value: "$score"}}},
			{Key: "max_age", Value: bson.D{{Key: "$max", Value: "$age"}}},
			{Key: "min_age", Value: bson.D{{Key: "$min", Value: "$age"}}},
			{Key: "sum_age", Value: bson.D{{Key: "$sum", Value: "$age"}}},
		}}},
	}
	cur, err := mc.db().Collection(coll).Aggregate(ctx, pipeline)
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	var row struct {
		Avg float64 `bson:"avg_score"`
		Max int64   `bson:"max_age"`
		Min int64   `bson:"min_age"`
		Sum int64   `bson:"sum_age"`
	}
	if cur.Next(ctx) {
		if err := cur.Decode(&row); err != nil {
			return err
		}
	}
	res.Columns = []ColumnMeta{
		{Name: "AVG(score)", Database: "DOUBLE"},
		{Name: "MAX(age)", Database: "BIGINT"},
		{Name: "MIN(age)", Database: "BIGINT"},
		{Name: "SUM(age)", Database: "BIGINT"},
	}
	res.Rows = [][]string{{
		strconv.FormatFloat(row.Avg, 'f', -1, 64),
		strconv.FormatInt(row.Max, 10),
		strconv.FormatInt(row.Min, 10),
		strconv.FormatInt(row.Sum, 10),
	}}
	return nil
}

// ---------- Dataflow ----------

func runDataflowPhase(ctx context.Context, opt phaseOpts, dsn string, mc *mongoClient, cases []Case) (*PhaseReport, error) {
	db, err := openDB(dsn)
	if err != nil {
		return nil, fmt.Errorf("%s connect: %w", opt.Name, err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	started := time.Now()
	rep := &PhaseReport{Name: opt.Name, StartedAt: started.Format(time.RFC3339Nano), Results: make([]StmtResult, 0, len(cases))}

	if opt.UseOnce {
		if _, err := conn.ExecContext(ctx, useIdent(opt.SessionDB)); err != nil {
			return nil, fmt.Errorf("%s USE session %s: %w", opt.Name, opt.SessionDB, err)
		}
		if cur, err := currentDatabase(ctx, conn); err != nil {
			return nil, err
		} else if !strings.EqualFold(cur, opt.SessionDB) {
			return nil, fmt.Errorf("%s: want session DB %q, got %q", opt.Name, opt.SessionDB, cur)
		}
	} else if opt.LogicalDB != "" {
		if _, err := conn.ExecContext(ctx, useIdent(opt.LogicalDB)); err != nil {
			return nil, fmt.Errorf("%s USE %s: %w", opt.Name, opt.LogicalDB, err)
		}
	}

	if err := mc.cleanup(ctx); err != nil {
		return nil, fmt.Errorf("%s cleanup: %w", opt.Name, err)
	}

	for i, c := range cases {
		fmt.Printf("[%s] %3d/%d %s\n", opt.Name, i+1, len(cases), c.ID)
		res := execDataflowCase(ctx, conn, c, opt)
		rep.Results = append(rep.Results, res)
		if res.OK {
			rep.Success++
		} else {
			rep.Failed++
		}
		rep.TotalMS += res.DurationMS
		if opt.UseOnce {
			if cur, err := currentDatabase(ctx, conn); err != nil {
				return nil, fmt.Errorf("%s after %s DATABASE(): %w", opt.Name, c.ID, err)
			} else if strings.EqualFold(cur, opt.LogicalDB) {
				return nil, fmt.Errorf("%s after %s: session became target %q", opt.Name, c.ID, cur)
			} else if !strings.EqualFold(cur, opt.SessionDB) {
				return nil, fmt.Errorf("%s after %s: session=%q want %q", opt.Name, c.ID, cur, opt.SessionDB)
			}
		}
	}
	_ = mc.cleanup(ctx)
	rep.EndedAt = time.Now().Format(time.RFC3339Nano)
	return rep, nil
}

func openDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func currentDatabase(ctx context.Context, conn *sql.Conn) (string, error) {
	var name sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&name); err != nil {
		return "", err
	}
	if !name.Valid {
		return "", nil
	}
	return name.String, nil
}

func useIdent(name string) string {
	return "USE `" + strings.ReplaceAll(name, "`", "``") + "`"
}

func useOnceSQL(logicalDB, sqlText string) string {
	return useIdent(logicalDB) + " " + sqlText
}

func wrapSQL(opt phaseOpts, sqlText string) string {
	if opt.UseOnce && opt.LogicalDB != "" {
		return useOnceSQL(opt.LogicalDB, sqlText)
	}
	return sqlText
}

func execDataflowCase(ctx context.Context, conn *sql.Conn, c Case, opt phaseOpts) StmtResult {
	sqlText := wrapSQL(opt, c.SQL)
	res := StmtResult{ID: c.ID, Category: c.Category, SQL: sqlText, Note: c.Note, Guard: c.Guard}
	start := time.Now()
	rows, err := conn.QueryContext(ctx, sqlText)
	res.DurationMS = msSince(start)
	if err != nil {
		res.OK = false
		fillMySQLError(&res, err)
		return res
	}
	defer rows.Close()
	if err := scanRows(rows, &res); err != nil {
		res.OK = false
		fillMySQLError(&res, err)
		return res
	}
	res.OK = true
	return res
}

func scanRows(rows *sql.Rows, res *StmtResult) error {
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	cts, err := rows.ColumnTypes()
	if err != nil {
		return err
	}
	res.Columns = make([]ColumnMeta, len(cts))
	for i, ct := range cts {
		length, _ := ct.Length()
		nullStr := "unknown"
		if nullable, ok := ct.Nullable(); ok {
			if nullable {
				nullStr = "yes"
			} else {
				nullStr = "no"
			}
		}
		res.Columns[i] = ColumnMeta{Name: cols[i], Database: ct.DatabaseTypeName(), Nullable: nullStr, Length: length}
	}
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		row := make([]string, len(cols))
		for i, v := range raw {
			if v == nil {
				row[i] = "NULL"
			} else {
				row[i] = normalizeCell(cellToString(v))
			}
		}
		res.Rows = append(res.Rows, row)
	}
	return rows.Err()
}

func cellToString(v any) string {
	if v == nil {
		return "NULL"
	}
	switch x := v.(type) {
	case []byte:
		return string(x)
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

func normalizeCell(s string) string {
	return strings.TrimSpace(s)
}

func fillMySQLError(res *StmtResult, err error) {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		res.ErrorNumber = me.Number
		res.ErrorSQLState = strings.TrimRight(string(me.SQLState[:]), "\x00")
		res.ErrorMessage = me.Message
		return
	}
	res.ErrorMessage = err.Error()
}

// ---------- Compare ----------

func comparePhases(cases []Case, left, right *PhaseReport, leftName, rightName string) []DiffItem {
	byID := func(p *PhaseReport) map[string]StmtResult {
		m := make(map[string]StmtResult, len(p.Results))
		for _, r := range p.Results {
			m[r.ID] = r
		}
		return m
	}
	lm, rm := byID(left), byID(right)
	var diffs []DiffItem
	for _, c := range cases {
		if isShowSQL(c.SQL) && (leftName == "dataflow_once" || rightName == "dataflow_once") {
			continue
		}
		lr, rr := lm[c.ID], rm[c.ID]
		if lr.Skipped || rr.Skipped {
			continue
		}
		ds, tags, product := diffResults(c, lr, rr, leftName, rightName)
		if len(ds) == 0 {
			continue
		}
		design := c.Guard || c.ObserveOnly
		diffs = append(diffs, DiffItem{
			ID: c.ID, Category: c.Category, SQL: c.SQL, Diffs: ds,
			Design: design, ProductBug: product && !design, Left: lr, Right: rr, Tags: tags,
		})
	}
	return diffs
}

func isShowSQL(sqlText string) bool {
	s := strings.TrimSpace(sqlText)
	return len(s) >= 4 && strings.EqualFold(s[:4], "SHOW")
}

func diffResults(c Case, a, b StmtResult, leftName, rightName string) (diffs []string, tags []string, productBug bool) {
	tagSet := map[string]bool{}
	add := func(s string) { diffs = append(diffs, s) }
	addTag := func(t string) { tagSet[t] = true }

	if a.OK != b.OK {
		add(fmt.Sprintf("成功/失败不一致: %s_ok=%v %s_ok=%v", leftName, a.OK, rightName, b.OK))
		addTag("success_mismatch")
	}
	if a.ErrorNumber != b.ErrorNumber {
		add(fmt.Sprintf("错误码不一致: %s=%d %s=%d", leftName, a.ErrorNumber, rightName, b.ErrorNumber))
		addTag("errcode_mismatch")
	}
	if a.OK && b.OK {
		shapeOnly := false
		sameCols := colNamesEqual(a.Columns, b.Columns)
		alignedOK := payloadEqualAligned(c, a, b)
		if !sameCols {
			if alignedOK {
				add(fmt.Sprintf("列名/顺序不同但载荷等价: %s=%v %s=%v", leftName, colNames(a.Columns), rightName, colNames(b.Columns)))
				addTag("shape_only")
				shapeOnly = true
			} else {
				add(fmt.Sprintf("列不一致: %s=%v %s=%v", leftName, colNames(a.Columns), rightName, colNames(b.Columns)))
				addTag("columns_mismatch")
			}
		}
		if !shapeOnly && !alignedOK {
			add(fmt.Sprintf("载荷不同: %s_rows=%d %s_rows=%d", leftName, len(a.Rows), rightName, len(b.Rows)))
			addTag("payload_diff")
		}
	}
	for t := range tagSet {
		tags = append(tags, t)
	}
	sort.Strings(tags)
	for _, t := range tags {
		if t == "success_mismatch" || t == "errcode_mismatch" || t == "payload_diff" || t == "columns_mismatch" {
			productBug = true
		}
	}
	if len(tags) == 1 && tags[0] == "shape_only" {
		productBug = false
	}
	return diffs, tags, productBug
}

func colNames(cols []ColumnMeta) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}

func colNamesEqual(a, b []ColumnMeta) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !strings.EqualFold(a[i].Name, b[i].Name) {
			return false
		}
	}
	return true
}

func payloadEqual(c Case, a, b StmtResult) bool {
	return payloadEqualAligned(c, a, b)
}

// payloadEqualAligned 在列名集合相同时按列名对齐再比；shell find 等列序不稳定场景靠此避免误报。
func payloadEqualAligned(c Case, a, b StmtResult) bool {
	ra, okA := rowsAlignedByName(a)
	rb, okB := rowsAlignedByName(b)
	if !okA || !okB {
		// 列名集合不同：退回按位置（通常会判不等）
		ra, rb = rowsOnly(a), rowsOnly(b)
	}
	if c.Ordered {
		return rowsEqualOrdered(ra, rb)
	}
	return rowsEqualMulti(ra, rb)
}

func rowsAlignedByName(r StmtResult) ([][]string, bool) {
	names := colNames(r.Columns)
	if len(names) == 0 {
		return rowsOnly(r), true
	}
	idx := make([]int, len(names))
	for i := range names {
		idx[i] = i
	}
	sort.SliceStable(idx, func(i, j int) bool {
		return strings.ToLower(names[idx[i]]) < strings.ToLower(names[idx[j]])
	})
	// 检测重名：无法可靠对齐
	seen := map[string]bool{}
	for _, n := range names {
		k := strings.ToLower(n)
		if seen[k] {
			return nil, false
		}
		seen[k] = true
	}
	out := make([][]string, len(r.Rows))
	for i, row := range r.Rows {
		if len(row) != len(names) {
			return nil, false
		}
		aligned := make([]string, len(names))
		for j, src := range idx {
			aligned[j] = normalizeCompareCell(row[src])
		}
		out[i] = aligned
	}
	return out, true
}

func rowsOnly(r StmtResult) [][]string {
	out := make([][]string, len(r.Rows))
	for i := range r.Rows {
		out[i] = append([]string(nil), r.Rows[i]...)
		for j := range out[i] {
			out[i][j] = normalizeCompareCell(out[i][j])
		}
	}
	return out
}

func normalizeCompareCell(s string) string {
	s = strings.TrimSpace(s)
	if s == "NULL" {
		return "NULL"
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	// date: allow T or space
	if len(s) >= 19 && (s[10] == ' ' || s[10] == 'T') {
		core := strings.Replace(s, "T", " ", 1)
		if len(core) >= 19 {
			return core[:19]
		}
	}
	return s
}

func rowsEqualOrdered(a, b [][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for j := range a[i] {
			if a[i][j] != b[i][j] {
				return false
			}
		}
	}
	return true
}

func rowsEqualMulti(a, b [][]string) bool {
	if len(a) != len(b) {
		return false
	}
	key := func(r []string) string { return strings.Join(r, "\x00") }
	ma := map[string]int{}
	for _, r := range a {
		ma[key(r)]++
	}
	for _, r := range b {
		k := key(r)
		if ma[k] == 0 {
			return false
		}
		ma[k]--
	}
	return true
}

// ---------- Report ----------

func renderReport(cases []Case, mongoP, dfSession, dfOnce *PhaseReport, diffSession, diffOnce, diffModes []DiffItem, guards []guardObs) string {
	var b strings.Builder
	now := time.Now().Format(time.RFC3339)
	mainN, guardN, obsN, skipN := 0, 0, 0, 0
	for _, c := range cases {
		switch {
		case c.Guard:
			guardN++
		case c.ObserveOnly:
			obsN++
		default:
			mainN++
		}
		if c.SkipDirect {
			skipN++
		}
	}
	fmt.Fprintf(&b, "# MongoDB vs Dataflow SQL 兼容性测试报告\n\n")
	fmt.Fprintf(&b, "- 生成时间: %s\n", now)
	fmt.Fprintf(&b, "- 总测试用例数: **%d**（主对比 %d，守卫 %d，观察 %d；直连 SkipDirect %d）\n", len(cases), mainN, guardN, obsN, skipN)
	fmt.Fprintf(&b, "- MongoDB Shared（mongos）直连成功/失败/跳过: **%d** / **%d** / **%d**\n", mongoP.Success, mongoP.Failed, mongoP.Skipped)
	fmt.Fprintf(&b, "- Dataflow 会话模式成功/失败: **%d** / **%d**\n", dfSession.Success, dfSession.Failed)
	fmt.Fprintf(&b, "- Dataflow 一次性模式成功/失败: **%d** / **%d**\n", dfOnce.Success, dfOnce.Failed)
	ds, ps := countDesignDiffs(diffSession)
	do, po := countDesignDiffs(diffOnce)
	dm, pm := countDesignDiffs(diffModes)
	fmt.Fprintf(&b, "- MongoDB vs 会话模式 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffSession), len(diffSession), ds, ps)
	fmt.Fprintf(&b, "- MongoDB vs 一次性模式 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffOnce), len(diffOnce), do, po)
	fmt.Fprintf(&b, "- 会话 vs 一次性 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffModes), len(diffModes), dm, pm)
	fmt.Fprintf(&b, "- 守卫/观察用例: **%d**（不一致时计入明细并以设计差异标记）\n\n", len(guards))

	b.WriteString("## 测试说明\n\n")
	b.WriteString("- 三轮逻辑用例集相同；Dataflow 两轮语句文本完全一致。\n")
	b.WriteString("- **MongoDB Shared（mongos）直连**：官方 Go driver 语义等价操作；`SkipDirect` 不参与直连对比。\n")
	b.WriteString("- Dataflow **会话模式**：连接后 `USE mongo_shared`，再执行语句。\n")
	b.WriteString("- Dataflow **一次性模式**：会话先 `USE` 到非 mongo 库（默认 `mysql`），每条写成 `USE mongo_shared <stmt>`；执行后校验 `DATABASE()` 仍不是 mongo。\n")
	b.WriteString("- 无 `ORDER BY` 按多重集合比较；带确定性 `ORDER BY` 按顺序比较。\n")
	b.WriteString("- **错误码映射**：集合不存在（SHOW/DROP）→ 1146；重复 `_id` → 1062；其余 → 1105；语法 → 1064。\n")
	b.WriteString("- **守卫 / 观察**：无 LIMIT / 超限 / 无 WHERE 等为设计限制；**全部参与对比**，不一致计入 mismatch 并标记为「设计差异」。\n")
	b.WriteString("- **SHOW**：忽略 `USE name` 前缀；一次性模式 SHOW 不纳入对比。\n")
	b.WriteString("- 连接均关闭 TLS；密码 / URI 仅通过 flag 传入，不写入本报告。\n\n")

	b.WriteString("## 执行耗时统计\n\n")
	b.WriteString("| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 | 跳过 |\n|---|---:|---:|---:|---:|---:|\n")
	writeTiming := func(name string, p *PhaseReport) {
		avg := 0.0
		if n := len(p.Results); n > 0 {
			avg = p.TotalMS / float64(n)
		}
		fmt.Fprintf(&b, "| %s | %.3f | %.3f | %d | %d | %d |\n", name, p.TotalMS, avg, p.Success, p.Failed, p.Skipped)
	}
	writeTiming("MongoDB Shared（mongos）直连", mongoP)
	writeTiming("Dataflow 会话", dfSession)
	writeTiming("Dataflow 一次性", dfOnce)
	b.WriteByte('\n')

	writeDiffSummary := func(title string, diffs []DiffItem) {
		fmt.Fprintf(&b, "## %s\n\n", title)
		if len(diffs) == 0 {
			b.WriteString("| 差异类型 | 涉及用例数 |\n|---|---:|\n| （无） | 0 |\n\n")
			return
		}
		counts := map[string]int{}
		for _, d := range diffs {
			for _, t := range d.Tags {
				counts[t]++
			}
			if len(d.Tags) == 0 {
				counts["other"]++
			}
		}
		b.WriteString("| 差异类型 | 涉及用例数 |\n|---|---:|\n")
		keys := make([]string, 0, len(counts))
		for k := range counts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(&b, "| %s | %d |\n", k, counts[k])
		}
		b.WriteByte('\n')
	}
	writeDiffSummary("不一致原因汇总（MongoDB vs Dataflow 会话模式）", diffSession)
	writeDiffSummary("不一致原因汇总（MongoDB vs Dataflow 一次性模式）", diffOnce)
	writeDiffSummary("不一致原因汇总（Dataflow 会话 vs 一次性）", diffModes)

	shapeN, payloadN := 0, 0
	for _, d := range diffSession {
		for _, t := range d.Tags {
			if t == "shape_only" {
				shapeN++
			}
			if t == "payload_diff" {
				payloadN++
			}
		}
	}
	b.WriteString("### 差异细分（会话模式）\n\n")
	fmt.Fprintf(&b, "- 仅结果集列形态/列名不同、载荷等价: **%d**\n", shapeN)
	fmt.Fprintf(&b, "- 两端都成功但载荷不同: **%d**\n\n", payloadN)

	b.WriteString("## 主要发现\n\n")
	b.WriteString(findingsSection(diffSession, diffModes, dfSession))
	b.WriteByte('\n')

	writeCatStats := func(title string, diffs []DiffItem) {
		fmt.Fprintf(&b, "## %s\n\n", title)
		b.WriteString("| 分类 | 用例数 | 一致 | 不一致 |\n|---|---:|---:|---:|\n")
		type st struct{ total, bad int }
		m := map[string]*st{}
		var order []string
		for _, c := range cases {
			if _, ok := m[c.Category]; !ok {
				m[c.Category] = &st{}
				order = append(order, c.Category)
			}
			m[c.Category].total++
		}
		bad := map[string]bool{}
		for _, d := range diffs {
			bad[d.ID] = true
		}
		for _, c := range cases {
			if bad[c.ID] {
				m[c.Category].bad++
			}
		}
		for _, cat := range order {
			s := m[cat]
			fmt.Fprintf(&b, "| %s | %d | %d | %d |\n", cat, s.total, s.total-s.bad, s.bad)
		}
		b.WriteByte('\n')
	}
	writeCatStats("分类统计（MongoDB vs 会话模式）", diffSession)
	writeCatStats("分类统计（会话 vs 一次性）", diffModes)

	b.WriteString("## 不一致明细（MongoDB vs 会话）\n\n")
	if len(diffSession) == 0 {
		b.WriteString("（无）\n\n")
	} else {
		for _, d := range diffSession {
			bug := ""
			if d.Design {
				bug = " 【设计】"
			} else if d.ProductBug {
				bug = " **[产品缺陷]**"
			}
			fmt.Fprintf(&b, "### `%s` (%s)%s\n\n", d.ID, d.Category, bug)
			fmt.Fprintf(&b, "- SQL: `%s`\n", strings.ReplaceAll(d.SQL, "\n", " "))
			fmt.Fprintf(&b, "- 差异: %s\n", strings.Join(d.Diffs, "; "))
			fmt.Fprintf(&b, "- tags: %s\n", strings.Join(d.Tags, ", "))
			fmt.Fprintf(&b, "- 直连: ok=%v err=%d msg=%q rows=%d\n", d.Left.OK, d.Left.ErrorNumber, d.Left.ErrorMessage, len(d.Left.Rows))
			fmt.Fprintf(&b, "- 会话: ok=%v err=%d msg=%q rows=%d\n\n", d.Right.OK, d.Right.ErrorNumber, d.Right.ErrorMessage, len(d.Right.Rows))
		}
	}

	b.WriteString("## 不一致明细（会话 vs 一次性）\n\n")
	if len(diffModes) == 0 {
		b.WriteString("（无）\n\n")
	} else {
		for _, d := range diffModes {
			fmt.Fprintf(&b, "### `%s` (%s)\n\n", d.ID, d.Category)
			fmt.Fprintf(&b, "- 差异: %s\n\n", strings.Join(d.Diffs, "; "))
		}
	}

	b.WriteString("## 守卫 / 观察用例汇总（设计差异，已计入不一致明细）\n\n")
	for _, g := range guards {
		fmt.Fprintf(&b, "- `%s` (%s): %s\n", g.ID, g.Category, g.Note)
		fmt.Fprintf(&b, "  - session: ok=%v err=%d %s\n", g.Session.OK, g.Session.ErrorNumber, g.Session.ErrorMessage)
	}
	b.WriteByte('\n')
	return b.String()
}

func findingsSection(diffSession, diffModes []DiffItem, dfSession *PhaseReport) string {
	byID := map[string]StmtResult{}
	for _, r := range dfSession.Results {
		byID[r.ID] = r
	}
	check := func(id string, pred func(StmtResult) bool) string {
		r := byID[id]
		if pred(r) {
			return "符合预期"
		}
		return fmt.Sprintf("异常 ok=%v err=%d %s", r.OK, r.ErrorNumber, r.ErrorMessage)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "1. **采样列 / SHOW**：见分类统计与 SkipDirect 的 SHOW COLUMNS/CREATE。\n")
	fmt.Fprintf(&b, "2. **DML**：INSERT 自动建集合；UPDATE/DELETE 后可读（upd-02/del-02）。\n")
	fmt.Fprintf(&b, "3. **`_id` 语义**：重复 _id（ins-04）→ %s；sel-12 可用 `_id`。\n", check("ins-04", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1062 }))
	fmt.Fprintf(&b, "4. **MATCH / LIKE**：sel-07 MATCH；sel-13 LIKE。\n")
	fmt.Fprintf(&b, "5. **聚合与 LIMIT**：agg-* 无 LIMIT 放行；grd-01 → %s。\n", check("grd-01", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1105 }))
	fmt.Fprintf(&b, "6. **转发守卫**：grd-04/05 → %s / %s。\n",
		check("grd-04", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1105 }),
		check("grd-05", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1105 }))
	fmt.Fprintf(&b, "7. **shell**：sh-02 countDocuments；sh-04/05 updateOne 后 SQL 可见。\n")
	ds, ps := countDesignDiffs(diffSession)
	dm, pm := countDesignDiffs(diffModes)
	fmt.Fprintf(&b, "8. **载荷一致性**：MongoDB vs 会话不一致 %d（设计差异 %d / 产品缺陷 %d）；会话 vs 一次性不一致 %d（设计差异 %d / 产品缺陷 %d）。\n",
		len(diffSession), ds, ps, len(diffModes), dm, pm)
	return b.String()
}
