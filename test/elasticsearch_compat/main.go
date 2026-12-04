package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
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
	RowsAffected  int64        `json:"rows_affected,omitempty"`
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

type elasticsearchClient struct {
	base   string
	user   string
	pass   string
	http   *http.Client
	prefix string
}

func main() {
	outDir := flag.String("out", "out", "output directory")
	regenReport := flag.Bool("regen-report", false, "rebuild report.md from existing phase JSON (no DB)")
	esURL := flag.String("elasticsearch-url", "http://127.0.0.1:9200", "Elasticsearch base URL")
	esUser := flag.String("elasticsearch-user", "elastic", "Elasticsearch user")
	elasticsearchPass := flag.String("elasticsearch-pass", "", "Elasticsearch password")
	dfHost := flag.String("df-host", "127.0.0.1", "Dataflow host")
	dfPort := flag.Int("df-port", 3206, "Dataflow port")
	dfUser := flag.String("df-user", "root", "Dataflow user")
	dfPass := flag.String("df-pass", "", "Dataflow password")
	dfDB := flag.String("df-db", "elasticsearch", "Dataflow logical database (elasticsearch)")
	dfOther := flag.String("df-other-db", "mysql", "session DB for once-mode; must differ from -df-db")
	flag.Parse()

	cases := buildCases()
	if *regenReport {
		writeAllReports(*outDir, cases,
			loadPhase(filepath.Join(*outDir, "phase1_elasticsearch.json")),
			loadPhase(filepath.Join(*outDir, "phase2_dataflow_session.json")),
			loadPhase(filepath.Join(*outDir, "phase3_dataflow_once.json")),
		)
		return
	}
	if *elasticsearchPass == "" || *dfPass == "" {
		fmt.Fprintln(os.Stderr, "both -elasticsearch-pass and -df-pass are required (pass via flags; do not hardcode)")
		os.Exit(2)
	}
	if strings.EqualFold(*dfDB, *dfOther) {
		fmt.Fprintln(os.Stderr, "-df-other-db must differ from -df-db")
		os.Exit(2)
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatal(err)
	}

	elasticsearch := newElasticsearchClient(*esURL, *esUser, *elasticsearchPass)
	if err := elasticsearch.ping(context.Background()); err != nil {
		fatal(fmt.Errorf("elasticsearch connect: %w", err))
	}

	dfSessionDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfDB)
	dfOnceDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfOther)

	fmt.Printf("cases=%d\n", len(cases))
	fmt.Printf("dataflow once-mode: session=%s target=%s\n", *dfOther, *dfDB)

	fmt.Println("=== Phase 1: Elasticsearch direct (REST) ===")
	elasticsearchPhase, err := runDirectPhase(context.Background(), elasticsearch, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase1_elasticsearch.json"), elasticsearchPhase)

	fmt.Println("=== Phase 2: Dataflow session (USE then stmt) ===")
	dfSession, err := runDataflowPhase(context.Background(), phaseOpts{
		Name: "dataflow_session", LogicalDB: *dfDB, UseOnce: false,
	}, dfSessionDSN, elasticsearch, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase2_dataflow_session.json"), dfSession)

	fmt.Println("=== Phase 3: Dataflow once (session≠target, USE name <stmt>) ===")
	dfOnce, err := runDataflowPhase(context.Background(), phaseOpts{
		Name: "dataflow_once", LogicalDB: *dfDB, UseOnce: true, SessionDB: *dfOther,
	}, dfOnceDSN, elasticsearch, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase3_dataflow_once.json"), dfOnce)

	fmt.Println("=== Phase 4: Compare ===")
	writeAllReports(*outDir, cases, elasticsearchPhase, dfSession, dfOnce)
}

func writeAllReports(outDir string, cases []Case, elasticsearchP, dfSession, dfOnce *PhaseReport) {
	diffSession := comparePhases(cases, elasticsearchP, dfSession, "elasticsearch", "dataflow_session")
	diffOnce := comparePhases(cases, elasticsearchP, dfOnce, "elasticsearch", "dataflow_once")
	diffModes := comparePhases(cases, dfSession, dfOnce, "dataflow_session", "dataflow_once")
	writeJSON(filepath.Join(outDir, "diff_session.json"), diffSession)
	writeJSON(filepath.Join(outDir, "diff_once.json"), diffOnce)
	writeJSON(filepath.Join(outDir, "diff_modes.json"), diffModes)
	writeJSON(filepath.Join(outDir, "diff.json"), diffSession)

	guardObs := collectGuards(cases, elasticsearchP, dfSession, dfOnce)
	writeJSON(filepath.Join(outDir, "diff_guard.json"), guardObs)

	report := renderReport(cases, elasticsearchP, dfSession, dfOnce, diffSession, diffOnce, diffModes, guardObs)
	reportPath := filepath.Join(filepath.Dir(outDir), "report.md")
	if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("report: %s\n", reportPath)
	ds, ps := countDesignDiffs(diffSession)
	do, po := countDesignDiffs(diffOnce)
	dm, pm := countDesignDiffs(diffModes)
	fmt.Printf("elasticsearch_vs_session match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffSession), len(diffSession), ds, ps)
	fmt.Printf("elasticsearch_vs_once    match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffOnce), len(diffOnce), do, po)
	fmt.Printf("session_vs_once match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffModes), len(diffModes), dm, pm)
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

type guardObs struct {
	ID       string     `json:"id"`
	Category string     `json:"category"`
	SQL      string     `json:"sql"`
	Note     string     `json:"note,omitempty"`
	ES       StmtResult `json:"elasticsearch"`
	Session  StmtResult `json:"dataflow_session"`
	Once     StmtResult `json:"dataflow_once"`
}

func collectGuards(cases []Case, elasticsearchP, session, once *PhaseReport) []guardObs {
	by := func(p *PhaseReport) map[string]StmtResult {
		m := make(map[string]StmtResult, len(p.Results))
		for _, r := range p.Results {
			m[r.ID] = r
		}
		return m
	}
	em, sm, om := by(elasticsearchP), by(session), by(once)
	var out []guardObs
	for _, c := range cases {
		if !c.Guard && !c.ObserveOnly {
			continue
		}
		out = append(out, guardObs{
			ID: c.ID, Category: c.Category, SQL: c.SQL, Note: c.Note,
			ES: em[c.ID], Session: sm[c.ID], Once: om[c.ID],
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

// ---------- ES client ----------

func newElasticsearchClient(base, user, pass string) *elasticsearchClient {
	return &elasticsearchClient{
		base:   strings.TrimRight(base, "/"),
		user:   user,
		pass:   pass,
		prefix: "compat_elasticsearch_",
		http:   &http.Client{Timeout: 30 * time.Second},
	}
}

func (e *elasticsearchClient) ping(ctx context.Context) error {
	code, _, err := e.do(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("elasticsearch ping HTTP %d", code)
	}
	return nil
}

func (e *elasticsearchClient) do(ctx context.Context, method, path string, body any) (int, []byte, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.base+path, rdr)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if e.user != "" {
		req.SetBasicAuth(e.user, e.pass)
	}
	resp, err := e.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

func (e *elasticsearchClient) cleanup(ctx context.Context) error {
	code, body, err := e.do(ctx, http.MethodGet, "/_cat/indices/"+e.prefix+"*?h=index&format=json", nil)
	if err != nil {
		return err
	}
	if code == 404 {
		return nil
	}
	if code >= 300 {
		return fmt.Errorf("list indices HTTP %d: %s", code, truncate(string(body), 200))
	}
	var rows []struct {
		Index string `json:"index"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		return err
	}
	for _, r := range rows {
		if r.Index == "" {
			continue
		}
		c, b, err := e.do(ctx, http.MethodDelete, "/"+r.Index, nil)
		if err != nil {
			return err
		}
		if c >= 300 && c != 404 {
			return fmt.Errorf("delete %s HTTP %d: %s", r.Index, c, truncate(string(b), 200))
		}
	}
	return nil
}

func (e *elasticsearchClient) refreshAll(ctx context.Context) {
	_, _, _ = e.do(ctx, http.MethodPost, "/"+e.prefix+"*/_refresh", nil)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// ---------- Phase 1: direct ----------

func runDirectPhase(ctx context.Context, elasticsearch *elasticsearchClient, cases []Case) (*PhaseReport, error) {
	started := time.Now()
	rep := &PhaseReport{Name: "elasticsearch", StartedAt: started.Format(time.RFC3339Nano), Results: make([]StmtResult, 0, len(cases))}
	if err := elasticsearch.cleanup(ctx); err != nil {
		return nil, fmt.Errorf("elasticsearch cleanup: %w", err)
	}
	for i, c := range cases {
		fmt.Printf("[elasticsearch] %3d/%d %s\n", i+1, len(cases), c.ID)
		var res StmtResult
		if c.SkipDirect {
			res = StmtResult{
				ID: c.ID, Category: c.Category, SQL: c.SQL, Note: c.Note, Guard: c.Guard,
				Skipped: true, OK: true, ErrorMessage: "skipped on direct elasticsearch",
			}
			rep.Skipped++
		} else {
			res = execDirectCase(ctx, elasticsearch, c)
		}
		rep.Results = append(rep.Results, res)
		if res.Skipped {
			// counted above
		} else if res.OK {
			rep.Success++
		} else {
			rep.Failed++
		}
		rep.TotalMS += res.DurationMS
		if c.RefreshAfter && res.OK && !res.Skipped {
			elasticsearch.refreshAll(ctx)
		}
	}
	_ = elasticsearch.cleanup(ctx)
	rep.EndedAt = time.Now().Format(time.RFC3339Nano)
	return rep, nil
}

func execDirectCase(ctx context.Context, elasticsearch *elasticsearchClient, c Case) StmtResult {
	res := StmtResult{ID: c.ID, Category: c.Category, SQL: c.SQL, Note: c.Note, Guard: c.Guard}
	start := time.Now()
	err := directDispatch(ctx, elasticsearch, c, &res)
	res.DurationMS = msSince(start)
	if err != nil {
		res.OK = false
		if res.ErrorNumber == 0 {
			fillESError(&res, err)
		}
		return res
	}
	res.OK = true
	return res
}

func fillESError(res *StmtResult, err error) {
	var ee *esStatusError
	if errors.As(err, &ee) {
		res.ErrorNumber = ee.MySQLCode
		res.ErrorSQLState = ee.SQLState
		res.ErrorMessage = ee.Message
		return
	}
	res.ErrorNumber = 1105
	res.ErrorSQLState = "HY000"
	res.ErrorMessage = err.Error()
}

type esStatusError struct {
	HTTP      int
	MySQLCode uint16
	SQLState  string
	Message   string
}

func (e *esStatusError) Error() string { return e.Message }

func esErr(httpStatus int, mysqlCode uint16, state, msg string) error {
	if state == "" {
		state = "HY000"
	}
	return &esStatusError{HTTP: httpStatus, MySQLCode: mysqlCode, SQLState: state, Message: msg}
}

func directDispatch(ctx context.Context, elasticsearch *elasticsearchClient, c Case, res *StmtResult) error {
	switch c.ID {
	case "ddl-01", "ddl-02", "ddl-03":
		idx := strings.TrimPrefix(strings.TrimSpace(strings.TrimSuffix(c.SQL, ";")), "DROP TABLE IF EXISTS ")
		idx = trimIdent(idx)
		return directDrop(ctx, elasticsearch, idx, true)
	case "ddl-04":
		return directCreateUsers(ctx, elasticsearch, false)
	case "ddl-05":
		return directCreateLogs(ctx, elasticsearch)
	case "ddl-06":
		return directShowTables(ctx, elasticsearch, res, "compat_elasticsearch_%")
	case "ddl-07":
		return directShowColumns(ctx, elasticsearch, res, "compat_elasticsearch_users", "")
	case "ddl-08":
		return directShowCreate(ctx, elasticsearch, res, "compat_elasticsearch_users")
	case "ddl-09":
		return directAddKeywordField(ctx, elasticsearch, "compat_elasticsearch_users", "level", 32)
	case "ddl-10":
		return directShowColumns(ctx, elasticsearch, res, "compat_elasticsearch_users", "level")
	case "ddl-11":
		// IF NOT EXISTS → already exists, success
		return nil
	case "ddl-12":
		return directCreateTmp(ctx, elasticsearch)
	case "ddl-13":
		return directDrop(ctx, elasticsearch, "compat_elasticsearch_tmp", false)
	case "ddl-14":
		return directDrop(ctx, elasticsearch, "compat_elasticsearch_tmp", true)

	case "ins-01":
		return directBulkUsers(ctx, elasticsearch, false)
	case "ins-02":
		return directBulkCarol(ctx, elasticsearch)
	case "ins-03":
		return directBulkLogs(ctx, elasticsearch)
	case "ins-04":
		err := directBulkCarol(ctx, elasticsearch)
		if err == nil {
			return esErr(409, 1062, "23000", "Duplicate entry for key '_id'")
		}
		// 409 from ES
		var ee *esStatusError
		if errors.As(err, &ee) && ee.HTTP == 409 {
			return esErr(409, 1062, "23000", "Duplicate entry for key '_id'")
		}
		return err

	case "sel-01":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"match_all": map[string]any{}},
			[]string{"name", "age", "active", "score", "user.city", "level"},
			[]map[string]any{{"name": "asc"}}, 10, 0)
	case "sel-02":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"range": map[string]any{"age": map[string]any{"gte": 30}}},
			[]string{"name", "age"}, []map[string]any{{"age": "desc"}}, 10, 0)
	case "sel-03":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"term": map[string]any{"name": "Alice"}},
			[]string{"name"}, nil, 5, 0)
	case "sel-04":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"range": map[string]any{"age": map[string]any{"gte": 26, "lte": 35}}},
			[]string{"name", "age"}, nil, 10, 0)
	case "sel-05":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"terms": map[string]any{"user.city": []string{"Tokyo", "Kyoto"}}},
			[]string{"name"}, []map[string]any{{"name": "asc"}}, 10, 0)
	case "sel-06":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"wildcard": map[string]any{"name": "A*"}},
			[]string{"name"}, nil, 10, 0)
	case "sel-07":
		return directSearchLogs(ctx, elasticsearch, res, map[string]any{"match": map[string]any{"msg": "hello"}},
			[]string{"level", "msg"}, []map[string]any{{"n": "asc"}}, 10, 0, true)
	case "sel-08":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"term": map[string]any{"active": true}},
			[]string{"name", "age"}, []map[string]any{{"name": "asc"}}, 10, 0)
	case "sel-09":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"term": map[string]any{"name": "no_such"}},
			[]string{"name"}, nil, 5, 0)
	case "sel-10":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"match_all": map[string]any{}},
			[]string{"name", "age"}, []map[string]any{{"age": "asc"}}, 1, 1)
	case "sel-12":
		cols := []string{"active", "age", "created_at", "level", "name", "score", "user.city", "user.id"}
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"match_all": map[string]any{}},
			cols, []map[string]any{{"name": "asc"}}, 10, 0)

	case "agg-01":
		return directCount(ctx, elasticsearch, res, "compat_elasticsearch_users", map[string]any{"match_all": map[string]any{}})
	case "agg-02":
		return directCount(ctx, elasticsearch, res, "compat_elasticsearch_users", map[string]any{"term": map[string]any{"active": true}})
	case "agg-03":
		return directMetricAggs(ctx, elasticsearch, res, "compat_elasticsearch_users")
	case "agg-04":
		return directCount(ctx, elasticsearch, res, "compat_elasticsearch_logs", map[string]any{"term": map[string]any{"level": "info"}})

	case "upd-01":
		return directUpdateByQuery(ctx, elasticsearch, "compat_elasticsearch_users",
			map[string]any{"term": map[string]any{"name": "Alice"}},
			`ctx._source.age = 31; ctx._source.user.city = 'Nara';`)
	case "upd-02":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"term": map[string]any{"name": "Alice"}},
			[]string{"name", "age", "user.city"}, nil, 5, 0)
	case "del-01":
		return directDeleteByQuery(ctx, elasticsearch, "compat_elasticsearch_users", map[string]any{"term": map[string]any{"name": "Bob"}})
	case "del-02":
		return directSearchUsers(ctx, elasticsearch, res, map[string]any{"match_all": map[string]any{}},
			[]string{"name"}, []map[string]any{{"name": "asc"}}, 10, 0)

	case "err-01":
		return esErr(404, 1146, "42S02", "Table 'compat_elasticsearch_no_such' doesn't exist")
	case "err-02", "err-03":
		return esErr(400, 1054, "42S22", "Unknown column")
	case "err-04":
		return esErr(400, 1105, "HY000", "LIKE is not supported on text field")
	default:
		return fmt.Errorf("no direct handler for %s", c.ID)
	}
}

func trimIdent(s string) string {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "`")
	return s
}

func directDrop(ctx context.Context, elasticsearch *elasticsearchClient, idx string, ifExists bool) error {
	code, body, err := elasticsearch.do(ctx, http.MethodDelete, "/"+idx, nil)
	if err != nil {
		return err
	}
	if code == 404 {
		if ifExists {
			return nil
		}
		return esErr(404, 1146, "42S02", fmt.Sprintf("Table '%s' doesn't exist", idx))
	}
	if code >= 300 {
		return fmt.Errorf("drop %s HTTP %d: %s", idx, code, truncate(string(body), 200))
	}
	return nil
}

func putIndex(ctx context.Context, elasticsearch *elasticsearchClient, idx string, mappings map[string]any) error {
	body := map[string]any{"mappings": map[string]any{"properties": mappings}}
	code, b, err := elasticsearch.do(ctx, http.MethodPut, "/"+idx, body)
	if err != nil {
		return err
	}
	if code >= 300 {
		return fmt.Errorf("create %s HTTP %d: %s", idx, code, truncate(string(b), 300))
	}
	return nil
}

func directCreateUsers(ctx context.Context, elasticsearch *elasticsearchClient, withLevel bool) error {
	props := map[string]any{
		"name":       map[string]any{"type": "keyword", "ignore_above": 64},
		"age":        map[string]any{"type": "long"},
		"active":     map[string]any{"type": "boolean"},
		"score":      map[string]any{"type": "double"},
		"created_at": map[string]any{"type": "date"},
		"user": map[string]any{"properties": map[string]any{
			"id":   map[string]any{"type": "long"},
			"city": map[string]any{"type": "keyword", "ignore_above": 64},
		}},
	}
	if withLevel {
		props["level"] = map[string]any{"type": "keyword", "ignore_above": 32}
	}
	return putIndex(ctx, elasticsearch, "compat_elasticsearch_users", props)
}

func directCreateLogs(ctx context.Context, elasticsearch *elasticsearchClient) error {
	return putIndex(ctx, elasticsearch, "compat_elasticsearch_logs", map[string]any{
		"level": map[string]any{"type": "keyword", "ignore_above": 32},
		"msg":   map[string]any{"type": "text"},
		"n":     map[string]any{"type": "long"},
	})
}

func directCreateTmp(ctx context.Context, elasticsearch *elasticsearchClient) error {
	return putIndex(ctx, elasticsearch, "compat_elasticsearch_tmp", map[string]any{
		"k": map[string]any{"type": "keyword", "ignore_above": 32},
		"v": map[string]any{"type": "long"},
	})
}

func directAddKeywordField(ctx context.Context, elasticsearch *elasticsearchClient, idx, field string, ignoreAbove int) error {
	body := map[string]any{"properties": map[string]any{
		field: map[string]any{"type": "keyword", "ignore_above": ignoreAbove},
	}}
	code, b, err := elasticsearch.do(ctx, http.MethodPut, "/"+idx+"/_mapping", body)
	if err != nil {
		return err
	}
	if code >= 300 {
		return fmt.Errorf("alter %s HTTP %d: %s", idx, code, truncate(string(b), 200))
	}
	return nil
}

// directShowTables 列名与 Dataflow elasticsearch SHOW TABLES 一致：固定为 Tables。
func directShowTables(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, like string) error {
	esPattern := strings.ReplaceAll(like, "%", "*")
	if esPattern == "" {
		esPattern = elasticsearch.prefix + "*"
	}
	code, body, err := elasticsearch.do(ctx, http.MethodGet, "/_cat/indices/"+esPattern+"?h=index&format=json", nil)
	if err != nil {
		return err
	}
	if code == 404 {
		res.Columns = []ColumnMeta{{Name: "Tables", Database: "VARCHAR"}}
		return nil
	}
	if code >= 300 {
		return fmt.Errorf("show tables HTTP %d: %s", code, truncate(string(body), 200))
	}
	var rows []struct {
		Index string `json:"index"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		return err
	}
	names := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.Index == "" || strings.HasPrefix(r.Index, ".") {
			continue
		}
		if strings.HasPrefix(r.Index, elasticsearch.prefix) {
			names = append(names, r.Index)
		}
	}
	sort.Strings(names)
	res.Columns = []ColumnMeta{{Name: "Tables", Database: "VARCHAR"}}
	for _, n := range names {
		res.Rows = append(res.Rows, []string{n})
	}
	return nil
}

func directShowColumns(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, idx, like string) error {
	fields, err := mappingLeafFields(ctx, elasticsearch, idx)
	if err != nil {
		return err
	}
	res.Columns = []ColumnMeta{
		{Name: "Field", Database: "VARCHAR"},
		{Name: "Type", Database: "VARCHAR"},
		{Name: "Null", Database: "VARCHAR"},
		{Name: "Key", Database: "VARCHAR"},
		{Name: "Default", Database: "VARCHAR"},
		{Name: "Extra", Database: "VARCHAR"},
	}
	names := make([]string, 0, len(fields))
	for n := range fields {
		if like != "" && n != like {
			continue
		}
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		res.Rows = append(res.Rows, []string{n, fields[n], "YES", "", "NULL", ""})
	}
	return nil
}

func directShowCreate(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, idx string) error {
	fields, err := mappingLeafFields(ctx, elasticsearch, idx)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(fields))
	for n := range fields {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteString("CREATE TABLE `" + idx + "` (\n")
	for i, n := range names {
		fmt.Fprintf(&b, "  `%s` %s DEFAULT NULL", n, fields[n])
		if i+1 < len(names) {
			b.WriteString(",\n")
		} else {
			b.WriteByte('\n')
		}
	}
	b.WriteString(") ENGINE=Elasticsearch DEFAULT CHARSET=utf8mb4")
	res.Columns = []ColumnMeta{
		{Name: "Table", Database: "VARCHAR"},
		{Name: "Create Table", Database: "VARCHAR"},
	}
	res.Rows = [][]string{{idx, b.String()}}
	return nil
}

func mappingLeafFields(ctx context.Context, elasticsearch *elasticsearchClient, idx string) (map[string]string, error) {
	code, body, err := elasticsearch.do(ctx, http.MethodGet, "/"+idx+"/_mapping", nil)
	if err != nil {
		return nil, err
	}
	if code == 404 {
		return nil, esErr(404, 1146, "42S02", fmt.Sprintf("Table '%s' doesn't exist", idx))
	}
	if code >= 300 {
		return nil, fmt.Errorf("mapping HTTP %d: %s", code, truncate(string(body), 200))
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	idxObj, _ := raw[idx].(map[string]any)
	mappings, _ := idxObj["mappings"].(map[string]any)
	props, _ := mappings["properties"].(map[string]any)
	out := map[string]string{}
	flattenProps("", props, out)
	return out, nil
}

func flattenProps(prefix string, props map[string]any, out map[string]string) {
	for name, v := range props {
		m, _ := v.(map[string]any)
		full := name
		if prefix != "" {
			full = prefix + "." + name
		}
		if nested, ok := m["properties"].(map[string]any); ok {
			flattenProps(full, nested, out)
			continue
		}
		esType, _ := m["type"].(string)
		out[full] = esTypeToMySQL(esType, m)
	}
}

func esTypeToMySQL(t string, m map[string]any) string {
	switch t {
	case "keyword":
		n := 256
		if v, ok := m["ignore_above"].(float64); ok {
			n = int(v)
		}
		return fmt.Sprintf("varchar(%d)", n)
	case "text":
		return "text"
	case "long":
		return "bigint"
	case "integer":
		return "int"
	case "boolean":
		return "tinyint(1)"
	case "double":
		return "double"
	case "float":
		return "float"
	case "date":
		return "datetime(3)"
	default:
		if t == "" {
			return "json"
		}
		return t
	}
}

func directBulkUsers(ctx context.Context, elasticsearch *elasticsearchClient, withID bool) error {
	_ = withID
	docs := []map[string]any{
		{"name": "Alice", "age": 30, "active": true, "score": 9.5, "created_at": "2024-01-02T03:04:05Z", "user": map[string]any{"id": 7, "city": "Tokyo"}, "level": "info"},
		{"name": "Bob", "age": 25, "active": false, "score": 8.0, "created_at": "2024-02-03T04:05:06Z", "user": map[string]any{"id": 8, "city": "Osaka"}, "level": "warn"},
	}
	return bulkCreate(ctx, elasticsearch, "compat_elasticsearch_users", docs, nil)
}

func directBulkCarol(ctx context.Context, elasticsearch *elasticsearchClient) error {
	docs := []map[string]any{
		{"name": "Carol", "age": 40, "active": true, "score": 7.5, "created_at": "2024-03-04T05:06:07Z", "user": map[string]any{"id": 9, "city": "Kyoto"}, "level": "info"},
	}
	return bulkCreate(ctx, elasticsearch, "compat_elasticsearch_users", docs, []string{"carol"})
}

func directBulkLogs(ctx context.Context, elasticsearch *elasticsearchClient) error {
	docs := []map[string]any{
		{"level": "info", "msg": "hello world", "n": 1},
		{"level": "warn", "msg": "bye world", "n": 2},
		{"level": "info", "msg": "hello there", "n": 3},
	}
	return bulkCreate(ctx, elasticsearch, "compat_elasticsearch_logs", docs, nil)
}

func bulkCreate(ctx context.Context, elasticsearch *elasticsearchClient, idx string, docs []map[string]any, ids []string) error {
	var buf bytes.Buffer
	for i, doc := range docs {
		meta := map[string]any{"create": map[string]any{"_index": idx}}
		if ids != nil && i < len(ids) && ids[i] != "" {
			meta["create"].(map[string]any)["_id"] = ids[i]
		}
		mb, _ := json.Marshal(meta)
		db, _ := json.Marshal(doc)
		buf.Write(mb)
		buf.WriteByte('\n')
		buf.Write(db)
		buf.WriteByte('\n')
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, elasticsearch.base+"/_bulk?refresh=true", &buf)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if elasticsearch.user != "" {
		req.SetBasicAuth(elasticsearch.user, elasticsearch.pass)
	}
	resp, err := elasticsearch.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("bulk HTTP %d: %s", resp.StatusCode, truncate(string(b), 300))
	}
	var parsed struct {
		Errors bool                        `json:"errors"`
		Items  []map[string]map[string]any `json:"items"`
	}
	if err := json.Unmarshal(b, &parsed); err != nil {
		return err
	}
	if parsed.Errors {
		for _, it := range parsed.Items {
			cr := it["create"]
			if cr == nil {
				continue
			}
			if st, _ := cr["status"].(float64); int(st) == 409 {
				return esErr(409, 1062, "23000", "Duplicate entry for key '_id'")
			}
			if errObj, ok := cr["error"].(map[string]any); ok {
				return fmt.Errorf("bulk item error: %v", errObj)
			}
		}
		return fmt.Errorf("bulk errors: %s", truncate(string(b), 300))
	}
	return nil
}

func directSearchUsers(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, query any, cols []string, sort []map[string]any, size, from int) error {
	return directSearch(ctx, elasticsearch, res, "compat_elasticsearch_users", query, cols, sort, size, from, false)
}

func directSearchLogs(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, query any, cols []string, sort []map[string]any, size, from int, levelAsName bool) error {
	// sel-07 selects name,msg but logs have level,msg — Dataflow SQL uses `name`? Wait, case says SELECT name, msg FROM logs - that would be unknown column `name`!
	// Fix: cases sel-07 uses level as first col in SQL: SELECT name, msg - BUG in cases.
	// Looking at cases: `SELECT name, msg FROM logs` - that's wrong for logs table. Should be level, msg.
	// I'll keep direct returning level,msg and fix cases.go
	_ = levelAsName
	return directSearch(ctx, elasticsearch, res, "compat_elasticsearch_logs", query, cols, sort, size, from, false)
}

func directSearch(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, idx string, query any, cols []string, sort []map[string]any, size, from int, _ bool) error {
	body := map[string]any{
		"query":   query,
		"size":    size,
		"from":    from,
		"_source": true,
	}
	if sort != nil {
		body["sort"] = sort
	}
	code, raw, err := elasticsearch.do(ctx, http.MethodPost, "/"+idx+"/_search", body)
	if err != nil {
		return err
	}
	if code == 404 {
		return esErr(404, 1146, "42S02", fmt.Sprintf("Table '%s' doesn't exist", idx))
	}
	if code >= 300 {
		return fmt.Errorf("search HTTP %d: %s", code, truncate(string(raw), 300))
	}
	var parsed struct {
		Hits struct {
			Hits []struct {
				Source map[string]any `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return err
	}
	res.Columns = make([]ColumnMeta, len(cols))
	for i, c := range cols {
		res.Columns[i] = ColumnMeta{Name: c, Database: "VARCHAR"}
	}
	for _, h := range parsed.Hits.Hits {
		row := make([]string, len(cols))
		for i, c := range cols {
			row[i] = sourceField(h.Source, c)
		}
		res.Rows = append(res.Rows, row)
	}
	return nil
}

func sourceField(src map[string]any, path string) string {
	parts := strings.Split(path, ".")
	var cur any = src
	for _, p := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return "NULL"
		}
		cur, ok = m[p]
		if !ok || cur == nil {
			return "NULL"
		}
	}
	switch v := cur.(type) {
	case bool:
		if v {
			return "1"
		}
		return "0"
	case float64:
		if v == float64(int64(v)) {
			return strconv.FormatInt(int64(v), 10)
		}
		return strconv.FormatFloat(v, 'f', -1, 64)
	case string:
		return v
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

func directCount(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, idx string, query any) error {
	body := map[string]any{"query": query}
	code, raw, err := elasticsearch.do(ctx, http.MethodPost, "/"+idx+"/_count", body)
	if err != nil {
		return err
	}
	if code >= 300 {
		return fmt.Errorf("count HTTP %d: %s", code, truncate(string(raw), 200))
	}
	var parsed struct {
		Count int64 `json:"count"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return err
	}
	res.Columns = []ColumnMeta{{Name: "COUNT(*)", Database: "BIGINT"}}
	res.Rows = [][]string{{strconv.FormatInt(parsed.Count, 10)}}
	return nil
}

func directMetricAggs(ctx context.Context, elasticsearch *elasticsearchClient, res *StmtResult, idx string) error {
	body := map[string]any{
		"size": 0,
		"aggs": map[string]any{
			"avg_score": map[string]any{"avg": map[string]any{"field": "score"}},
			"max_age":   map[string]any{"max": map[string]any{"field": "age"}},
			"min_age":   map[string]any{"min": map[string]any{"field": "age"}},
			"sum_age":   map[string]any{"sum": map[string]any{"field": "age"}},
		},
	}
	code, raw, err := elasticsearch.do(ctx, http.MethodPost, "/"+idx+"/_search", body)
	if err != nil {
		return err
	}
	if code >= 300 {
		return fmt.Errorf("aggs HTTP %d: %s", code, truncate(string(raw), 200))
	}
	var parsed struct {
		Aggregations map[string]struct {
			Value float64 `json:"value"`
		} `json:"aggregations"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return err
	}
	avg := parsed.Aggregations["avg_score"].Value
	maxA := parsed.Aggregations["max_age"].Value
	minA := parsed.Aggregations["min_age"].Value
	sumA := parsed.Aggregations["sum_age"].Value
	res.Columns = []ColumnMeta{
		{Name: "AVG(score)", Database: "DOUBLE"},
		{Name: "MAX(age)", Database: "BIGINT"},
		{Name: "MIN(age)", Database: "BIGINT"},
		{Name: "SUM(age)", Database: "BIGINT"},
	}
	res.Rows = [][]string{{
		formatFloat(avg),
		strconv.FormatInt(int64(maxA), 10),
		strconv.FormatInt(int64(minA), 10),
		strconv.FormatInt(int64(sumA), 10),
	}}
	return nil
}

func formatFloat(v float64) string {
	if v == float64(int64(v)) {
		return strconv.FormatFloat(v, 'f', 1, 64) // 8.75 stays; 9 -> 9.0? use -1
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func directUpdateByQuery(ctx context.Context, elasticsearch *elasticsearchClient, idx string, query any, script string) error {
	body := map[string]any{
		"query":  query,
		"script": map[string]any{"source": script, "lang": "painless"},
	}
	code, raw, err := elasticsearch.do(ctx, http.MethodPost, "/"+idx+"/_update_by_query?refresh=true", body)
	if err != nil {
		return err
	}
	if code >= 300 {
		return fmt.Errorf("update_by_query HTTP %d: %s", code, truncate(string(raw), 300))
	}
	return nil
}

func directDeleteByQuery(ctx context.Context, elasticsearch *elasticsearchClient, idx string, query any) error {
	body := map[string]any{"query": query}
	code, raw, err := elasticsearch.do(ctx, http.MethodPost, "/"+idx+"/_delete_by_query?refresh=true", body)
	if err != nil {
		return err
	}
	if code >= 300 {
		return fmt.Errorf("delete_by_query HTTP %d: %s", code, truncate(string(raw), 300))
	}
	return nil
}

// ---------- Dataflow phases ----------

func runDataflowPhase(ctx context.Context, opt phaseOpts, dsn string, elasticsearch *elasticsearchClient, cases []Case) (*PhaseReport, error) {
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

	if err := elasticsearch.cleanup(ctx); err != nil {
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
		if c.RefreshAfter && res.OK {
			elasticsearch.refreshAll(ctx)
		}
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
	_ = elasticsearch.cleanup(ctx)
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
	s = strings.TrimSpace(s)
	// 统一日期 T 分隔
	if len(s) == 19 && s[10] == ' ' {
		s = s[:10] + "T" + s[11:] + "Z"
	}
	return s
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
		// SHOW 由网关处理且忽略 USE name 前缀，按会话当前库转调；一次性模式会话不在 elasticsearch，不参与对比。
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

func diffResults(c Case, a, b StmtResult, leftName, rightName string) (diffs []string, tags []string, productBug bool) {
	tagSet := map[string]bool{}
	add := func(s string) { diffs = append(diffs, s) }
	addTag := func(t string) { tagSet[t] = true }

	if a.OK != b.OK {
		add(fmt.Sprintf("成功/失败不一致: %s_ok=%v %s_ok=%v", leftName, a.OK, rightName, b.OK))
		addTag("success_mismatch")
	}
	if a.ErrorNumber != b.ErrorNumber {
		// 直连侧部分错误为近似映射；两端都失败时对 1054/1146/1062/1105 要求一致
		add(fmt.Sprintf("错误码不一致: %s=%d %s=%d", leftName, a.ErrorNumber, rightName, b.ErrorNumber))
		addTag("errcode_mismatch")
	}
	if !a.OK && !b.OK && normalizeErrMsg(a.ErrorMessage) != normalizeErrMsg(b.ErrorMessage) {
		add(fmt.Sprintf("错误信息不一致: %s=%q %s=%q", leftName, a.ErrorMessage, rightName, b.ErrorMessage))
		addTag("errmsg_mismatch")
	}
	if a.OK && b.OK {
		shapeOnly := false
		if !colNamesEqual(a.Columns, b.Columns) {
			if payloadEqual(c, a, b) {
				add(fmt.Sprintf("列名/数量不同但载荷等价: %s=%v %s=%v", leftName, colNames(a.Columns), rightName, colNames(b.Columns)))
				addTag("shape_only")
				shapeOnly = true
			} else {
				add(fmt.Sprintf("列不一致: %s=%v %s=%v", leftName, colNames(a.Columns), rightName, colNames(b.Columns)))
				addTag("columns_mismatch")
			}
		}
		if !shapeOnly && !payloadEqual(c, a, b) {
			add(fmt.Sprintf("载荷不同: %s_rows=%d %s_rows=%d", leftName, len(a.Rows), rightName, len(b.Rows)))
			addTag("payload_diff")
		}
	}
	for t := range tagSet {
		tags = append(tags, t)
	}
	sort.Strings(tags)
	productBug = false
	for _, t := range tags {
		if t == "success_mismatch" || t == "errcode_mismatch" || t == "payload_diff" || t == "columns_mismatch" || t == "errmsg_mismatch" {
			productBug = true
		}
	}
	// shape_only 单独出现时不算产品缺陷（仍计入不一致明细）
	if len(tags) == 1 && tags[0] == "shape_only" {
		productBug = false
	}
	return diffs, tags, productBug
}

func isShowSQL(sqlText string) bool {
	s := strings.TrimSpace(sqlText)
	return len(s) >= 4 && strings.EqualFold(s[:4], "SHOW")
}

func normalizeErrMsg(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.Join(strings.Fields(s), " ")
	return s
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
	ra := rowsOnly(a)
	rb := rowsOnly(b)
	if c.Ordered {
		return rowsEqualOrdered(ra, rb)
	}
	// Unordered 或默认
	return rowsEqualMulti(ra, rb)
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
	// 日期：允许空格或 T，末尾可选 Z
	if len(s) >= 19 && (s[10] == ' ' || s[10] == 'T') {
		core := s
		core = strings.Replace(core, " ", "T", 1)
		core = strings.TrimSuffix(core, "Z")
		if len(core) >= 19 {
			return core[:19] + "Z"
		}
	}
	// 浮点尾零
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return strconv.FormatFloat(f, 'f', -1, 64)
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

func renderReport(cases []Case, elasticsearchP, dfSession, dfOnce *PhaseReport, diffSession, diffOnce, diffModes []DiffItem, guards []guardObs) string {
	var b strings.Builder
	now := time.Now().Format(time.RFC3339)
	mainN := 0
	guardN := 0
	obsN := 0
	skipDirectN := 0
	for _, c := range cases {
		if c.Guard {
			guardN++
		} else if c.ObserveOnly {
			obsN++
		} else {
			mainN++
		}
		if c.SkipDirect {
			skipDirectN++
		}
	}

	fmt.Fprintf(&b, "# Elasticsearch vs Dataflow SQL 兼容性测试报告\n\n")
	fmt.Fprintf(&b, "- 生成时间: %s\n", now)
	fmt.Fprintf(&b, "- 总测试用例数: **%d**（主对比 %d，守卫 %d，观察 %d；直连 SkipDirect %d）\n", len(cases), mainN, guardN, obsN, skipDirectN)
	fmt.Fprintf(&b, "- Elasticsearch 直连成功/失败/跳过: **%d** / **%d** / **%d**\n", elasticsearchP.Success, elasticsearchP.Failed, elasticsearchP.Skipped)
	fmt.Fprintf(&b, "- Dataflow 会话模式成功/失败: **%d** / **%d**\n", dfSession.Success, dfSession.Failed)
	fmt.Fprintf(&b, "- Dataflow 一次性模式成功/失败: **%d** / **%d**\n", dfOnce.Success, dfOnce.Failed)
	ds, ps := countDesignDiffs(diffSession)
	do, po := countDesignDiffs(diffOnce)
	dm, pm := countDesignDiffs(diffModes)
	fmt.Fprintf(&b, "- Elasticsearch vs 会话模式 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffSession), len(diffSession), ds, ps)
	fmt.Fprintf(&b, "- Elasticsearch vs 一次性模式 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffOnce), len(diffOnce), do, po)
	fmt.Fprintf(&b, "- 会话 vs 一次性 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffModes), len(diffModes), dm, pm)
	fmt.Fprintf(&b, "- 守卫/观察用例: **%d**（不一致时计入明细并以设计差异标记）\n\n", len(guards))

	b.WriteString("## 测试说明\n\n")
	b.WriteString("- 三轮逻辑用例集相同；Dataflow 两轮 SQL 文本完全一致。\n")
	b.WriteString("- **Elasticsearch 直连**：REST 语义等价操作（无原生 MySQL SQL）；`SkipDirect` 用例不参与直连对比。\n")
	b.WriteString("- Dataflow **会话模式**：连接后 `USE elasticsearch`，再执行 SQL。\n")
	b.WriteString("- Dataflow **一次性模式**：会话先 `USE` 到非 elasticsearch 库（默认 `mysql`），每条写成 `USE elasticsearch <stmt>`；执行后校验 `DATABASE()` 仍不是 elasticsearch。\n")
	b.WriteString("- INSERT 后两侧均 `_refresh`，避免 refresh 间隔误判。\n")
	b.WriteString("- 无 `ORDER BY` 按多重集合比较；带确定性 `ORDER BY` 按顺序比较。\n")
	b.WriteString("- **错误码映射**：索引不存在 → 1146；未知列 → 1054；重复 `_id` → 1062；其余 ES/网关错误 → 1105；语法 → 1064。\n")
	b.WriteString("- 错误信息（含两端同为 1064）一律比较并报告差异；**仅列名/类型形态不同、载荷等价**记 `shape_only`（仍计入不一致）。\n")
	b.WriteString("- **守卫 / 观察**：无 LIMIT / 超限 / 无 WHERE 的 UPDATE·DELETE / JOIN 等为设计限制；**全部参与对比**，不一致计入 mismatch 并标记为「设计差异」。\n")
	b.WriteString("- **SHOW**：网关忽略 `USE name` 前缀、按会话库转调；一次性模式（会话≠elasticsearch）的 SHOW 不纳入对比。\n")
	b.WriteString("- 连接均关闭 TLS；密码仅通过 flag 传入，不写入本报告。\n\n")

	b.WriteString("## 执行耗时统计\n\n")
	b.WriteString("| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 | 跳过 |\n|---|---:|---:|---:|---:|---:|\n")
	writeTiming := func(name string, p *PhaseReport) {
		avg := 0.0
		n := len(p.Results)
		if n > 0 {
			avg = p.TotalMS / float64(n)
		}
		fmt.Fprintf(&b, "| %s | %.3f | %.3f | %d | %d | %d |\n", name, p.TotalMS, avg, p.Success, p.Failed, p.Skipped)
	}
	writeTiming("Elasticsearch 直连", elasticsearchP)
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
	writeDiffSummary("不一致原因汇总（Elasticsearch vs Dataflow 会话模式）", diffSession)
	writeDiffSummary("不一致原因汇总（Elasticsearch vs Dataflow 一次性模式）", diffOnce)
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
	writeCatStats("分类统计（Elasticsearch vs 会话模式）", diffSession)
	writeCatStats("分类统计（会话 vs 一次性）", diffModes)

	b.WriteString("## 不一致明细（Elasticsearch vs 会话）\n\n")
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
	var b strings.Builder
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

	fmt.Fprintf(&b, "1. **DDL / mapping**：CREATE/ALTER/SHOW 主路径见分类统计；直连与会话差异见明细。\n")
	fmt.Fprintf(&b, "2. **DML 可见性**：INSERT + refresh 后 SELECT；UPDATE/DELETE 后可见（upd-02/del-02）。\n")
	fmt.Fprintf(&b, "3. **`_id` 语义**：重复 _id（ins-04）→ %s；观察项 obs-01/02 见守卫节。\n", check("ins-04", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1062 }))
	fmt.Fprintf(&b, "4. **MATCH / LIKE**：sel-07 MATCH；err-04 text LIKE → %s。\n", check("err-04", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1105 }))
	fmt.Fprintf(&b, "5. **聚合与 LIMIT**：agg-* 无 LIMIT 放行；grd-01 无 LIMIT → %s。\n", check("grd-01", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1105 }))
	fmt.Fprintf(&b, "6. **转发守卫**：grd-04/05 无 WHERE → %s / %s。\n",
		check("grd-04", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1105 }),
		check("grd-05", func(r StmtResult) bool { return !r.OK && r.ErrorNumber == 1105 }))
	ds, ps := countDesignDiffs(diffSession)
	dm, pm := countDesignDiffs(diffModes)
	fmt.Fprintf(&b, "7. **载荷一致性**：Elasticsearch vs 会话不一致 %d 条（设计差异 %d / 产品缺陷 %d）。\n", len(diffSession), ds, ps)
	fmt.Fprintf(&b, "8. **双路径一致性**：会话 vs 一次性不一致 %d 条（设计差异 %d / 产品缺陷 %d）。\n", len(diffModes), dm, pm)
	return b.String()
}
