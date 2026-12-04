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
	"github.com/redis/go-redis/v9"
)

type StmtResult struct {
	ID            string       `json:"id"`
	Category      string       `json:"category"`
	Cmd           string       `json:"cmd"`
	OK            bool         `json:"ok"`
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
	TotalMS   float64      `json:"total_ms"`
	Results   []StmtResult `json:"results"`
}

type DiffItem struct {
	ID         string     `json:"id"`
	Category   string     `json:"category"`
	Cmd        string     `json:"cmd"`
	Diffs      []string   `json:"diffs"`
	Design     bool       `json:"design,omitempty"` // Guard：设计差异（仍计入不一致）
	ProductBug bool       `json:"product_bug"`
	Redis      StmtResult `json:"redis"`
	Dataflow   StmtResult `json:"dataflow"`
	Tags       []string   `json:"tags,omitempty"` // shape_only | payload_diff | ...
}

type phaseOpts struct {
	Name      string
	LogicalDB string
	UseOnce   bool
	SessionDB string
}

func main() {
	outDir := flag.String("out", "out", "output directory")
	regenReport := flag.Bool("regen-report", false, "rebuild report.md from existing phase JSON (no DB)")
	redisAddr := flag.String("redis-addr", "192.168.0.235:7001", "direct redis cluster seed host:port")
	redisUser := flag.String("redis-user", "root", "direct redis user")
	redisPass := flag.String("redis-pass", "", "direct redis password")
	dfHost := flag.String("df-host", "127.0.0.1", "Dataflow host")
	dfPort := flag.Int("df-port", 3206, "Dataflow port")
	dfUser := flag.String("df-user", "root", "Dataflow user")
	dfPass := flag.String("df-pass", "", "Dataflow password")
	dfDB := flag.String("df-db", "redis_cluster", "Dataflow logical database (type=redis_cluster)")
	dfOther := flag.String("df-other-db", "mysql", "session DB for once-mode; must differ from -df-db")
	flag.Parse()

	cases := buildCases()
	if *regenReport {
		writeAllReports(*outDir, cases,
			loadPhase(filepath.Join(*outDir, "phase1_redis_cluster.json")),
			loadPhase(filepath.Join(*outDir, "phase2_dataflow_session.json")),
			loadPhase(filepath.Join(*outDir, "phase3_dataflow_once.json")),
		)
		return
	}
	if *redisPass == "" || *dfPass == "" {
		fmt.Fprintln(os.Stderr, "both -redis-pass and -df-pass are required (pass via flags; do not hardcode)")
		os.Exit(2)
	}
	if strings.EqualFold(*dfDB, *dfOther) {
		fmt.Fprintln(os.Stderr, "-df-other-db must differ from -df-db")
		os.Exit(2)
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatal(err)
	}

	dfSessionDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfDB)
	dfOnceDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfOther)

	fmt.Printf("cases=%d\n", len(cases))
	fmt.Printf("dataflow once-mode: session=%s target=%s\n", *dfOther, *dfDB)

	fmt.Println("=== Phase 1: Redis Cluster direct ===")
	redisPhase, err := runRedisPhase(context.Background(), *redisAddr, *redisUser, *redisPass, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase1_redis_cluster.json"), redisPhase)

	fmt.Println("=== Phase 2: Dataflow session (USE then cmd) ===")
	dfSession, err := runDataflowPhase(context.Background(), phaseOpts{
		Name: "dataflow_session", LogicalDB: *dfDB, UseOnce: false,
	}, dfSessionDSN, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase2_dataflow_session.json"), dfSession)

	fmt.Println("=== Phase 3: Dataflow once (session≠target, USE name <cmd>) ===")
	dfOnce, err := runDataflowPhase(context.Background(), phaseOpts{
		Name: "dataflow_once", LogicalDB: *dfDB, UseOnce: true, SessionDB: *dfOther,
	}, dfOnceDSN, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase3_dataflow_once.json"), dfOnce)

	fmt.Println("=== Phase 4: Compare ===")
	writeAllReports(*outDir, cases, redisPhase, dfSession, dfOnce)
}

func writeAllReports(outDir string, cases []Case, redisP, dfSession, dfOnce *PhaseReport) {
	diffSession := comparePhases(cases, redisP, dfSession, "redis_cluster", "dataflow_session")
	diffOnce := comparePhases(cases, redisP, dfOnce, "redis_cluster", "dataflow_once")
	diffModes := comparePhases(cases, dfSession, dfOnce, "dataflow_session", "dataflow_once")
	writeJSON(filepath.Join(outDir, "diff_session.json"), diffSession)
	writeJSON(filepath.Join(outDir, "diff_once.json"), diffOnce)
	writeJSON(filepath.Join(outDir, "diff_modes.json"), diffModes)
	writeJSON(filepath.Join(outDir, "diff.json"), diffSession)

	report := renderReport(cases, redisP, dfSession, dfOnce, diffSession, diffOnce, diffModes)
	reportPath := filepath.Join(filepath.Dir(outDir), "report.md")
	if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("report: %s\n", reportPath)
	ds, ps := countDesignDiffs(diffSession)
	do, po := countDesignDiffs(diffOnce)
	dm, pm := countDesignDiffs(diffModes)
	fmt.Printf("cluster_vs_session match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffSession), len(diffSession), ds, ps)
	fmt.Printf("cluster_vs_once    match=%d mismatch=%d (design=%d product=%d)\n", len(cases)-len(diffOnce), len(diffOnce), do, po)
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

func countProductBugs(diffs []DiffItem) int {
	_, product := countDesignDiffs(diffs)
	return product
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

// ---------- Redis direct ----------

func newRedisCluster(addr, user, pass string) *redis.ClusterClient {
	return redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{addr},
		Username:     user,
		Password:     pass,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		PoolSize:     4,
	})
}

func runRedisPhase(ctx context.Context, addr, user, pass string, cases []Case) (*PhaseReport, error) {
	rdb := newRedisCluster(addr, user, pass)
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis_cluster connect: %w", err)
	}
	started := time.Now()
	rep := &PhaseReport{Name: "redis_cluster", StartedAt: started.Format(time.RFC3339Nano), Results: make([]StmtResult, 0, len(cases))}
	if err := cleanupCompatKeys(ctx, rdb); err != nil {
		return nil, fmt.Errorf("redis_cluster cleanup: %w", err)
	}
	for i, c := range cases {
		fmt.Printf("[redis_cluster] %3d/%d %s\n", i+1, len(cases), c.ID)
		var res StmtResult
		switch {
		case c.SkipDirect:
			res = StmtResult{
				ID: c.ID, Category: c.Category, Cmd: c.Cmd, Note: c.Note, Guard: c.Guard,
				OK: false, ErrorNumber: 0, ErrorMessage: "skipped on direct redis_cluster (blocking/SQL guard)",
			}
		case c.IsolateDirect:
			iso := newRedisCluster(addr, user, pass)
			res = execRedisCase(ctx, iso, c)
			_ = iso.Close()
		default:
			res = execRedisCase(ctx, rdb, c)
		}
		rep.Results = append(rep.Results, res)
		if res.OK {
			rep.Success++
		} else {
			rep.Failed++
		}
		rep.TotalMS += res.DurationMS
	}
	_ = cleanupCompatKeys(ctx, rdb)
	rep.EndedAt = time.Now().Format(time.RFC3339Nano)
	return rep, nil
}

func cleanupCompatKeys(ctx context.Context, rdb *redis.ClusterClient) error {
	// 集群需遍历各主节点清理；键前缀 compat:*（含 hash tag compat:{c}:）
	return rdb.ForEachMaster(ctx, func(ctx context.Context, client *redis.Client) error {
		var cursor uint64
		for {
			keys, next, err := client.Scan(ctx, cursor, "compat:{c}:*", 200).Result()
			if err != nil {
				return err
			}
			if len(keys) > 0 {
				if err := client.Del(ctx, keys...).Err(); err != nil {
					return err
				}
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
		return nil
	})
}

func execRedisCase(ctx context.Context, rdb redis.UniversalClient, c Case) StmtResult {
	res := StmtResult{ID: c.ID, Category: c.Category, Cmd: c.Cmd, Note: c.Note, Guard: c.Guard}
	start := time.Now()
	args, err := splitRedisArgs(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(c.Cmd), ";")))
	if err != nil {
		res.DurationMS = msSince(start)
		res.OK = false
		res.ErrorNumber = 1064
		res.ErrorSQLState = "42000"
		res.ErrorMessage = err.Error()
		return res
	}
	if len(args) == 0 {
		res.DurationMS = msSince(start)
		res.OK = false
		res.ErrorNumber = 1065
		res.ErrorMessage = "Query was empty"
		return res
	}
	cmdArgs := make([]any, len(args))
	for i, a := range args {
		cmdArgs[i] = a
	}
	v, err := rdb.Do(ctx, cmdArgs...).Result()
	res.DurationMS = msSince(start)
	if errors.Is(err, redis.Nil) {
		res.OK = true
		res.Columns = shapeColumns(c.Shape)
		return res
	}
	if err != nil {
		res.OK = false
		res.ErrorNumber, res.ErrorSQLState, res.ErrorMessage = mapRedisError(err)
		return res
	}
	res.OK = true
	cols, rows := shapeRedisValue(args, v)
	res.Columns = cols
	res.Rows = rows
	return res
}

func mapRedisError(err error) (uint16, string, string) {
	msg := err.Error()
	// Dataflow 对 redis 执行期错误统一 1105；语法/未知命令在网关侧多为 1064。
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "wrong number of arguments"),
		strings.Contains(lower, "unknown command"),
		strings.Contains(lower, "syntax error"):
		return 1064, "42000", msg
	default:
		// WRONGTYPE 等执行错误 → 与 Dataflow 对齐为 1105
		return 1105, "HY000", msg
	}
}

func shapeColumns(shape string) []ColumnMeta {
	switch shape {
	case "key_value":
		return []ColumnMeta{{Name: "key"}, {Name: "value"}}
	case "cursor_value":
		return []ColumnMeta{{Name: "cursor"}, {Name: "value"}}
	case "cursor_key_value":
		return []ColumnMeta{{Name: "cursor"}, {Name: "key"}, {Name: "value"}}
	default:
		return []ColumnMeta{{Name: "result"}}
	}
}

func shapeRedisValue(args []string, v any) ([]ColumnMeta, [][]string) {
	cmd := strings.ToUpper(args[0])
	switch cmd {
	case "HGETALL":
		return shapeColumns("key_value"), rowsFromNull(redisPairRows(v))
	case "HMGET", "SMISMEMBER":
		// 保留 value=NULL 行，与 Dataflow 包装差异直接报告
		return shapeColumns("key_value"), rowsFromNull(redisFieldRows(args[2:], v, true))
	case "MGET":
		return shapeColumns("key_value"), rowsFromNull(redisFieldRows(args[1:], v, true))
	case "HSCAN", "ZSCAN":
		return shapeColumns("cursor_key_value"), rowsFromNull(redisScanRows(v))
	case "SCAN", "SSCAN":
		return shapeColumns("cursor_value"), rowsFromNull(redisScanValueRows(v))
	case "ZRANGE", "ZRANGEBYSCORE":
		if len(args) >= 5 && containsFold(args[4:], "WITHSCORES") {
			return shapeColumns("key_value"), rowsFromNull(redisMemberScoreRows(v))
		}
	}
	return shapeColumns("result"), rowsFromNull(redisRows(v))
}

func containsFold(ss []string, want string) bool {
	for _, s := range ss {
		if strings.EqualFold(s, want) {
			return true
		}
	}
	return false
}

func rowsFromNull(in [][]sql.NullString) [][]string {
	out := make([][]string, len(in))
	for i, r := range in {
		row := make([]string, len(r))
		for j, c := range r {
			if !c.Valid {
				row[j] = "NULL"
			} else {
				row[j] = normalizeCell(c.String)
			}
		}
		out[i] = row
	}
	return out
}

func normalizeCell(s string) string {
	// 规范化浮点分数显示，避免 1 vs 1.0 误判
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		if strings.ContainsAny(s, ".eE") || strings.Contains(s, "Inf") {
			return strconv.FormatFloat(f, 'G', -1, 64)
		}
		// 纯整数字符串保持原样（INCR 等）
		if float64(int64(f)) == f && !strings.ContainsAny(s, ".eE") {
			return strconv.FormatInt(int64(f), 10)
		}
		return strconv.FormatFloat(f, 'G', -1, 64)
	}
	return s
}

// 以下 shaping 逻辑对齐 server/forward.go，使直连结果与 Dataflow 表格化可比。

func redisMemberScoreRows(v any) [][]sql.NullString {
	list, _ := v.([]any)
	rows := make([][]sql.NullString, 0, len(list)/2)
	if len(list) > 0 {
		if _, nested := list[0].([]any); nested {
			for _, e := range list {
				pair, _ := e.([]any)
				if len(pair) != 2 {
					continue
				}
				rows = append(rows, []sql.NullString{redisCell(pair[0]), redisCell(pair[1])})
			}
			return rows
		}
	}
	for i := 0; i+1 < len(list); i += 2 {
		rows = append(rows, []sql.NullString{redisCell(list[i]), redisCell(list[i+1])})
	}
	return rows
}

func redisScanValueRows(v any) [][]sql.NullString {
	list, _ := v.([]any)
	if len(list) != 2 {
		return nil
	}
	cursor := redisCell(list[0])
	items, _ := list[1].([]any)
	if len(items) == 0 {
		return [][]sql.NullString{{cursor, {}}}
	}
	rows := make([][]sql.NullString, 0, len(items))
	for _, e := range items {
		rows = append(rows, []sql.NullString{cursor, redisCell(e)})
	}
	return rows
}

func redisScanRows(v any) [][]sql.NullString {
	list, _ := v.([]any)
	if len(list) != 2 {
		return nil
	}
	cursor := redisCell(list[0])
	items, _ := list[1].([]any)
	if len(items) == 0 {
		return [][]sql.NullString{{cursor, {}, {}}}
	}
	rows := make([][]sql.NullString, 0, len(items)/2)
	for i := 0; i+1 < len(items); i += 2 {
		rows = append(rows, []sql.NullString{cursor, redisCell(items[i]), redisCell(items[i+1])})
	}
	return rows
}

func redisPairRows(v any) [][]sql.NullString {
	switch x := v.(type) {
	case []any:
		rows := make([][]sql.NullString, 0, len(x)/2)
		for i := 0; i+1 < len(x); i += 2 {
			if x[i+1] == nil {
				continue
			}
			rows = append(rows, []sql.NullString{redisCell(x[i]), redisCell(x[i+1])})
		}
		return rows
	case map[any]any:
		rows := make([][]sql.NullString, 0, len(x))
		for k, val := range x {
			if val == nil {
				continue
			}
			rows = append(rows, []sql.NullString{redisCell(k), redisCell(val)})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i][0].String < rows[j][0].String })
		return rows
	case map[string]any:
		rows := make([][]sql.NullString, 0, len(x))
		for k, val := range x {
			if val == nil {
				continue
			}
			rows = append(rows, []sql.NullString{{String: k, Valid: true}, redisCell(val)})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i][0].String < rows[j][0].String })
		return rows
	}
	return nil
}

// keepNull：true 时保留 value=nil 的行（直连 HMGET/MGET 对照用）；false 时与 Dataflow 一样省略。
func redisFieldRows(fields []string, v any, keepNull bool) [][]sql.NullString {
	list, _ := v.([]any)
	rows := make([][]sql.NullString, 0, len(fields))
	for i, f := range fields {
		var val any
		if i < len(list) {
			val = list[i]
		}
		if val == nil && !keepNull {
			continue
		}
		rows = append(rows, []sql.NullString{{String: f, Valid: true}, redisCell(val)})
	}
	return rows
}

func redisRows(v any) [][]sql.NullString {
	list, ok := v.([]any)
	if !ok {
		return [][]sql.NullString{{redisCell(v)}}
	}
	rows := make([][]sql.NullString, 0, len(list))
	for _, e := range list {
		rows = append(rows, []sql.NullString{redisCell(e)})
	}
	return rows
}

func redisCell(v any) sql.NullString {
	switch x := v.(type) {
	case nil:
		return sql.NullString{}
	case string:
		return sql.NullString{String: x, Valid: true}
	case []byte:
		return sql.NullString{String: string(x), Valid: true}
	case int64:
		return sql.NullString{String: strconv.FormatInt(x, 10), Valid: true}
	case float64:
		return sql.NullString{String: strconv.FormatFloat(x, 'G', -1, 64), Valid: true}
	default:
		return sql.NullString{String: fmt.Sprint(x), Valid: true}
	}
}

// splitRedisArgs 对齐 server/forward.go 的切分规则（简化版：支持 "..." / '...'）。
func splitRedisArgs(s string) ([]string, error) {
	var args []string
	i := 0
	for {
		for i < len(s) && isSpace(s[i]) {
			i++
		}
		if i >= len(s) {
			return args, nil
		}
		var b strings.Builder
		for i < len(s) && !isSpace(s[i]) {
			q := s[i]
			if q != '"' && q != '\'' {
				b.WriteByte(q)
				i++
				continue
			}
			i++
			closed := false
			for i < len(s) && !closed {
				switch {
				case s[i] == q:
					closed = true
					i++
				case q == '"' && s[i] == '\\' && i+1 < len(s):
					b.WriteByte(redisEscape(s[i+1]))
					i += 2
				case q == '\'' && s[i] == '\\' && i+1 < len(s) && s[i+1] == '\'':
					b.WriteByte('\'')
					i += 2
				default:
					b.WriteByte(s[i])
					i++
				}
			}
			if !closed {
				return nil, fmt.Errorf("unclosed quote in redis command")
			}
		}
		args = append(args, b.String())
	}
}

func isSpace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

func redisEscape(ch byte) byte {
	switch ch {
	case 'n':
		return '\n'
	case 'r':
		return '\r'
	case 't':
		return '\t'
	case 'a':
		return '\a'
	case 'b':
		return '\b'
	default:
		return ch
	}
}

func msSince(t time.Time) float64 {
	return float64(time.Since(t).Microseconds()) / 1000.0
}

// ---------- Dataflow ----------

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

func runDataflowPhase(ctx context.Context, opt phaseOpts, dsn string, cases []Case) (*PhaseReport, error) {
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
		if opt.SessionDB == "" || strings.EqualFold(opt.SessionDB, opt.LogicalDB) {
			return nil, fmt.Errorf("%s: once-mode requires SessionDB != LogicalDB", opt.Name)
		}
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

	if err := cleanupViaDataflow(ctx, conn, opt); err != nil {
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
	_ = cleanupViaDataflow(ctx, conn, opt)
	rep.EndedAt = time.Now().Format(time.RFC3339Nano)
	return rep, nil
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

func useOnceSQL(logicalDB, sql string) string {
	return useIdent(logicalDB) + " " + sql
}

func wrapCmd(opt phaseOpts, cmd string) string {
	if opt.UseOnce && opt.LogicalDB != "" {
		return useOnceSQL(opt.LogicalDB, cmd)
	}
	return cmd
}

func cleanupViaDataflow(ctx context.Context, conn *sql.Conn, opt phaseOpts) error {
	// SCAN + DEL 循环清理 compat:*
	cursor := "0"
	for {
		q := wrapCmd(opt, "SCAN "+cursor+" MATCH compat:{c}:* COUNT 200")
		rows, err := conn.QueryContext(ctx, q)
		if err != nil {
			return err
		}
		type pair struct{ cur, val string }
		var page []pair
		cols, _ := rows.Columns()
		for rows.Next() {
			raw := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range raw {
				ptrs[i] = &raw[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return err
			}
			cur := cellToString(raw[0])
			val := "NULL"
			if len(raw) > 1 {
				val = cellToString(raw[1])
			}
			page = append(page, pair{cur, val})
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		if len(page) == 0 {
			return nil
		}
		next := page[0].cur
		var keys []string
		for _, p := range page {
			if p.val != "NULL" && p.val != "" {
				keys = append(keys, p.val)
			}
		}
		if len(keys) > 0 {
			del := wrapCmd(opt, "DEL "+strings.Join(keys, " "))
			if _, err := conn.ExecContext(ctx, del); err != nil {
				// 某些驱动对结果集命令用 Query；DEL 返回 result 行，Exec 通常也可
				if _, err2 := conn.QueryContext(ctx, del); err2 != nil {
					return fmt.Errorf("DEL: %v / %v", err, err2)
				}
			}
		}
		if next == "0" {
			return nil
		}
		cursor = next
	}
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

func execDataflowCase(ctx context.Context, conn *sql.Conn, c Case, opt phaseOpts) StmtResult {
	sqlText := wrapCmd(opt, c.Cmd)
	res := StmtResult{ID: c.ID, Category: c.Category, Cmd: sqlText, Note: c.Note, Guard: c.Guard}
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
	// 规范化单元格
	for i := range res.Rows {
		for j := range res.Rows[i] {
			if res.Rows[i][j] != "NULL" {
				res.Rows[i][j] = normalizeCell(res.Rows[i][j])
			}
		}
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
		lr, rr := lm[c.ID], rm[c.ID]
		ds, tags, product := diffResults(c, lr, rr, leftName, rightName)
		if len(ds) == 0 {
			continue
		}
		diffs = append(diffs, DiffItem{
			ID: c.ID, Category: c.Category, Cmd: c.Cmd, Diffs: ds,
			Design: c.Guard, ProductBug: product && !c.Guard, Redis: lr, Dataflow: rr, Tags: tags,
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
		add(fmt.Sprintf("错误码不一致: %s=%d %s=%d", leftName, a.ErrorNumber, rightName, b.ErrorNumber))
		addTag("errcode_mismatch")
	}

	if !a.OK && !b.OK && normalizeErrMsg(a.ErrorMessage) != normalizeErrMsg(b.ErrorMessage) {
		add(fmt.Sprintf("错误信息不一致: %s=%q %s=%q", leftName, a.ErrorMessage, rightName, b.ErrorMessage))
		addTag("errmsg_mismatch")
	}

	if a.OK && b.OK {
		// 列形态
		shapeDiff := !columnsMatchShape(b, c.Shape) && strings.HasPrefix(rightName, "dataflow")
		colNameDiff := false
		if len(a.Columns) != len(b.Columns) {
			add(fmt.Sprintf("字段数量不一致: %s=%d %s=%d", leftName, len(a.Columns), rightName, len(b.Columns)))
			colNameDiff = true
			addTag("shape_diff")
		} else {
			for i := range a.Columns {
				if a.Columns[i].Name != b.Columns[i].Name {
					add(fmt.Sprintf("字段名不一致[%d]: %s=%q %s=%q", i, leftName, a.Columns[i].Name, rightName, b.Columns[i].Name))
					colNameDiff = true
					addTag("shape_diff")
				}
			}
		}
		_ = shapeDiff

		payloadEqual := false
		switch {
		case c.ID == "key-09": // TTL 动态
			payloadEqual = ttlRoughlyEqual(a.Rows, b.Rows)
		case c.ScanFamily:
			payloadEqual = scanPayloadEqual(a.Rows, b.Rows, c.Shape)
		case c.Unordered:
			payloadEqual = rowsEqual(a.Rows, b.Rows, false)
		default:
			payloadEqual = rowsEqual(a.Rows, b.Rows, true)
		}
		if !payloadEqual {
			add(fmt.Sprintf("结果集不一致: %s_rows=%d %s_rows=%d", leftName, len(a.Rows), rightName, len(b.Rows)))
			add(fmt.Sprintf("  %s=%s", leftName, compactRows(a.Rows)))
			add(fmt.Sprintf("  %s=%s", rightName, compactRows(b.Rows)))
			addTag("payload_diff")
		} else if colNameDiff {
			addTag("shape_only")
		}
	}

	// 守卫：直连成功 / DF 1105/1064，或无 FROM SELECT 的会话本地求值，视为预期
	if c.Guard {
		addTag("guard_expected")
		if isExpectedGuard(c, a, b, leftName, rightName) {
			productBug = false
		} else {
			productBug = true
		}
	} else if len(diffs) > 0 {
		productBug = true
	}

	for t := range tagSet {
		tags = append(tags, t)
	}
	sort.Strings(tags)
	return diffs, tags, productBug
}

func isExpectedGuard(c Case, a, b StmtResult, leftName, rightName string) bool {
	upper := strings.ToUpper(strings.TrimSpace(c.Cmd))
	// 会话 vs 一次性：无 FROM 的 SELECT 在会话模式走网关本地求值，一次性转发 redis → 1064，属文档约定分叉
	if !strings.HasPrefix(leftName, "redis") && !strings.HasPrefix(rightName, "redis") {
		if strings.HasPrefix(upper, "SELECT") && !strings.Contains(upper, "FROM") {
			return true
		}
		return a.OK == b.OK && a.ErrorNumber == b.ErrorNumber
	}
	var dfR StmtResult
	if strings.HasPrefix(leftName, "redis") {
		dfR = b
	} else {
		dfR = a
	}
	if !dfR.OK && (dfR.ErrorNumber == 1105 || dfR.ErrorNumber == 1064) {
		return true
	}
	// 会话模式下无 FROM 的 SELECT 由网关本地求值成功（不转发 redis），属设计
	if dfR.OK && strings.HasPrefix(upper, "SELECT") && !strings.Contains(upper, "FROM") &&
		strings.Contains(leftName+rightName, "session") {
		return true
	}
	// 直连跳过的守卫用例：只要求 Dataflow 侧按预期拒绝（或 SELECT 会话成功）
	if c.SkipDirect {
		return true
	}
	return false
}

func columnsMatchShape(r StmtResult, shape string) bool {
	names := make([]string, len(r.Columns))
	for i, c := range r.Columns {
		names[i] = c.Name
	}
	switch shape {
	case "key_value":
		return len(names) == 2 && names[0] == "key" && names[1] == "value"
	case "cursor_value":
		return len(names) == 2 && names[0] == "cursor" && names[1] == "value"
	case "cursor_key_value":
		return len(names) == 3 && names[0] == "cursor" && names[1] == "key" && names[2] == "value"
	case "result", "":
		return len(names) == 1 && names[0] == "result"
	default:
		return true
	}
}

func ttlRoughlyEqual(a, b [][]string) bool {
	if len(a) != 1 || len(b) != 1 || len(a[0]) != 1 || len(b[0]) != 1 {
		return false
	}
	ai, err1 := strconv.Atoi(a[0][0])
	bi, err2 := strconv.Atoi(b[0][0])
	if err1 != nil || err2 != nil {
		return a[0][0] == b[0][0]
	}
	// 都在 (0,60] 附近即可
	return ai > 0 && bi > 0 && ai <= 60 && bi <= 60
}

func scanPayloadEqual(a, b [][]string, shape string) bool {
	aZero, aItems := scanExtract(a, shape)
	bZero, bItems := scanExtract(b, shape)
	if aZero != bZero {
		return false
	}
	return multisetEqual(aItems, bItems)
}

func scanExtract(rows [][]string, shape string) (cursorZero bool, items []string) {
	if len(rows) == 0 {
		return true, nil
	}
	cursorZero = rows[0][0] == "0"
	for _, r := range rows {
		switch shape {
		case "cursor_value":
			if len(r) >= 2 && r[1] != "NULL" {
				items = append(items, r[1])
			}
		case "cursor_key_value":
			if len(r) >= 3 && r[1] != "NULL" {
				items = append(items, r[1]+"\x1e"+r[2])
			}
		default:
			if len(r) >= 2 && r[1] != "NULL" {
				items = append(items, strings.Join(r[1:], "\x1e"))
			}
		}
	}
	return cursorZero, items
}

func multisetEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	as, bs := append([]string{}, a...), append([]string{}, b...)
	sort.Strings(as)
	sort.Strings(bs)
	for i := range as {
		if as[i] != bs[i] {
			return false
		}
	}
	return true
}

func normalizeErrMsg(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "Error ")
	// 去掉 ERR 前缀差异
	s = strings.TrimPrefix(s, "ERR ")
	return strings.ToLower(s)
}

func rowsEqual(a, b [][]string, ordered bool) bool {
	if len(a) != len(b) {
		return false
	}
	as, bs := encodeRows(a), encodeRows(b)
	if !ordered {
		sort.Strings(as)
		sort.Strings(bs)
	}
	for i := range as {
		if as[i] != bs[i] {
			return false
		}
	}
	return true
}

func encodeRows(rows [][]string) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = strings.Join(r, "\x1e")
	}
	return out
}

func compactRows(rows [][]string) string {
	if len(rows) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(rows))
	limit := len(rows)
	if limit > 5 {
		limit = 5
	}
	for i := 0; i < limit; i++ {
		parts = append(parts, "["+strings.Join(rows[i], ", ")+"]")
	}
	if len(rows) > 5 {
		parts = append(parts, fmt.Sprintf("...(%d more)", len(rows)-5))
	}
	return strings.Join(parts, ", ")
}

// ---------- Report ----------

func renderReport(cases []Case, redisP, dfSession, dfOnce *PhaseReport, diffSession, diffOnce, diffModes []DiffItem) string {
	var b strings.Builder
	b.WriteString("# Redis Cluster vs Dataflow 命令兼容性测试报告\n\n")
	b.WriteString(fmt.Sprintf("- 生成时间: %s\n", time.Now().Format(time.RFC3339)))
	b.WriteString(fmt.Sprintf("- 总测试用例数: **%d**\n", len(cases)))
	b.WriteString(fmt.Sprintf("- Redis Cluster 直连成功/失败: **%d** / **%d**\n", redisP.Success, redisP.Failed))
	b.WriteString(fmt.Sprintf("- Dataflow 会话模式成功/失败: **%d** / **%d**\n", dfSession.Success, dfSession.Failed))
	b.WriteString(fmt.Sprintf("- Dataflow 一次性模式成功/失败: **%d** / **%d**\n", dfOnce.Success, dfOnce.Failed))

	shapeOnlySession := countTag(diffSession, "shape_only")
	payloadSession := countTag(diffSession, "payload_diff")
	guardCases := 0
	for _, c := range cases {
		if c.Guard {
			guardCases++
		}
	}
	ds, ps := countDesignDiffs(diffSession)
	do, po := countDesignDiffs(diffOnce)
	dm, pm := countDesignDiffs(diffModes)

	b.WriteString(fmt.Sprintf("- Redis vs 会话模式 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffSession), len(diffSession), ds, ps))
	b.WriteString(fmt.Sprintf("- Redis vs 一次性模式 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffOnce), len(diffOnce), do, po))
	b.WriteString(fmt.Sprintf("- 会话 vs 一次性 完全一致/不一致: **%d** / **%d**（不一致中「设计差异」%d / 「产品缺陷」%d）\n", len(cases)-len(diffModes), len(diffModes), dm, pm))
	b.WriteString(fmt.Sprintf("- 守卫用例（设计差异，已计入不一致）: **%d**\n\n", guardCases))

	b.WriteString("## 测试说明\n\n")
	b.WriteString("- 三轮使用完全相同的 Redis 命令集；每轮前用各主节点 `SCAN MATCH compat:{c}:*` + `DEL` 清理（禁止 `FLUSHDB`）。\n")
	b.WriteString("- Dataflow **会话模式**：连接后 `USE redis_cluster`，再执行命令。\n")
	b.WriteString("- Dataflow **一次性模式**：会话先 `USE` 到非 redis 库（默认 `mysql`），每条写成 `USE redis_cluster <cmd>`；执行后校验 `DATABASE()` 仍不是 redis。\n")
	b.WriteString("- 直连结果按与 Dataflow 相同的规则表格化（`result` / `key`+`value` / SCAN 列），再比较载荷。\n")
	b.WriteString("- 无序集合（`SMEMBERS`/`SINTER`）按多重集合比较；`HGETALL`/`LRANGE`/`ZRANGE` 等按顺序比较。\n")
	b.WriteString("- SCAN 族：比较本页元素多重集合与 `cursor=0` 结束条件，不要求游标数值逐步一致。\n")
	b.WriteString("- **错误码映射**：直连 Redis 执行错误（如 WRONGTYPE）对照 Dataflow **1105**；未知命令 / arity 对照 **1064**；超 `max_redis_count` 为 **1105**。\n")
	b.WriteString("- 错误信息（含两端同为 1064）一律比较并报告差异。\n")
	b.WriteString("- **守卫**：超 `max_redis_count` 等为 Dataflow 正常设计；**全部参与对比**，不一致计入 mismatch 并标记为「设计差异」。本轮不测 `KEYS`/管理命令/阻塞命令/SQL。\n")
	b.WriteString("- **HMGET/MGET NULL**：直连保留 `value=NULL` 行参与对比；若与 Dataflow 包装不同则报告为不一致。\n")
	b.WriteString("- 连接均关闭 TLS；密码仅通过 flag 传入，不写入本报告。\n\n")

	b.WriteString("## 执行耗时统计\n\n")
	b.WriteString("| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |\n|---|---:|---:|---:|---:|\n")
	b.WriteString(fmt.Sprintf("| Redis Cluster 直连 | %.3f | %.3f | %d | %d |\n", redisP.TotalMS, avg(redisP), redisP.Success, redisP.Failed))
	b.WriteString(fmt.Sprintf("| Dataflow 会话 | %.3f | %.3f | %d | %d |\n", dfSession.TotalMS, avg(dfSession), dfSession.Success, dfSession.Failed))
	b.WriteString(fmt.Sprintf("| Dataflow 一次性 | %.3f | %.3f | %d | %d |\n\n", dfOnce.TotalMS, avg(dfOnce), dfOnce.Success, dfOnce.Failed))

	b.WriteString(renderDiffSummary("Redis vs Dataflow 会话模式", diffSession))
	b.WriteString(renderDiffSummary("Redis vs Dataflow 一次性模式", diffOnce))
	b.WriteString(renderDiffSummary("Dataflow 会话 vs 一次性", diffModes))

	b.WriteString("### 差异细分（会话模式）\n\n")
	b.WriteString(fmt.Sprintf("- 仅结果集列形态/列名不同、载荷等价: **%d**\n", shapeOnlySession))
	b.WriteString(fmt.Sprintf("- 两端都成功但载荷不同: **%d**\n\n", payloadSession))

	b.WriteString("## 主要发现\n\n")
	b.WriteString(renderFindings(cases, diffSession, dfSession))
	b.WriteString("\n")

	b.WriteString("## 分类统计（Redis vs 会话模式）\n\n")
	b.WriteString(renderCategoryStats(cases, diffSession))
	b.WriteString("## 分类统计（Redis vs 一次性模式）\n\n")
	b.WriteString(renderCategoryStats(cases, diffOnce))
	b.WriteString("## 分类统计（会话 vs 一次性）\n\n")
	b.WriteString(renderCategoryStats(cases, diffModes))

	b.WriteString(renderCoverage(cases))
	b.WriteString(renderDiffDetails("Redis vs Dataflow 会话模式 — 不一致明细", "Redis", "Dataflow 会话", diffSession))
	b.WriteString(renderDiffDetails("Redis vs Dataflow 一次性模式 — 不一致明细", "Redis", "Dataflow 一次性", diffOnce))
	b.WriteString(renderDiffDetails("Dataflow 会话 vs 一次性 — 模式间差异明细", "会话模式", "一次性模式", diffModes))
	return b.String()
}

func countTag(diffs []DiffItem, tag string) int {
	n := 0
	for _, d := range diffs {
		for _, t := range d.Tags {
			if t == tag {
				n++
				break
			}
		}
	}
	return n
}

func renderFindings(cases []Case, diffs []DiffItem, dfSession *PhaseReport) string {
	byID := map[string]DiffItem{}
	for _, d := range diffs {
		byID[d.ID] = d
	}
	dfByID := map[string]StmtResult{}
	for _, r := range dfSession.Results {
		dfByID[r.ID] = r
	}
	has := func(id string) bool { _, ok := byID[id]; return ok }
	dfErr := func(id string, code uint16) bool {
		r, ok := dfByID[id]
		return ok && !r.OK && r.ErrorNumber == code
	}
	dfOKShape := func(id, shape string) bool {
		r, ok := dfByID[id]
		return ok && r.OK && columnsMatchShape(r, shape)
	}

	var b strings.Builder
	// 1 列形态
	shapeOK := dfOKShape("str-02", "result") && dfOKShape("hash-04", "key_value") &&
		dfOKShape("str-10", "key_value") && dfOKShape("set-06", "key_value") &&
		dfOKShape("zset-06", "key_value") && dfOKShape("scan-04", "cursor_value") &&
		dfOKShape("scan-06", "cursor_key_value")
	b.WriteString("1. **结果集列形态**：")
	if shapeOK {
		b.WriteString("普通命令单列 `result`；`HGETALL`/`MGET`/`HMGET`/`SMISMEMBER`/`WITHSCORES` 为 `key`/`value`；SCAN 族列名符合文档。\n")
	} else {
		b.WriteString("仍存在列形态与文档约定不符的用例，详见不一致明细。\n")
	}

	// 2 NULL
	getMiss := dfByID["str-23"]
	mget := dfByID["str-10"]
	smis := dfByID["set-06"]
	nullOK := getMiss.OK && len(getMiss.Rows) == 0 &&
		mget.OK && !rowsContainNullValue(mget) &&
		smis.OK && smisHasZero(smis)
	b.WriteString("2. **NULL / 缺失语义**：")
	if nullOK {
		b.WriteString("`GET` 不存在为零行；`MGET`/`HMGET` 的 NULL 槽位按实际行集比较（差异计入不一致）；`SMISMEMBER` 对缺失成员返回 `0`。\n")
	} else {
		b.WriteString("仍存在 NULL/缺失语义差异（已计入不一致明细）。\n")
	}

	// 3 元素数守卫
	over := dfErr("guard-02", 1105) && dfErr("guard-04", 1105) && dfErr("guard-05", 1105) &&
		dfErr("guard-06", 1105) && dfErr("guard-07", 1105)
	limitOK := dfByID["limit-ok-01"].OK && dfByID["limit-ok-02"].OK && dfByID["limit-ok-03"].OK
	b.WriteString("3. **元素数守卫**：")
	if over && limitOK {
		b.WriteString("超 `max_redis_count` 返回 1105；上限内 `HGETALL`/`LRANGE`/`ZRANGE`/`SCAN COUNT` 放行。\n")
	} else {
		b.WriteString(fmt.Sprintf("超限拒绝=%v，上限内放行=%v。\n", over, limitOK))
	}

	b.WriteString("4. **禁用命令**：本轮不测（`KEYS`/管理命令由网关屏蔽，不纳入回归用例）。\n")
	b.WriteString("5. **SQL 误发**：本轮不测（redis 路径不做 SQL 翻译，不发 SQL 语句）。\n")
	b.WriteString("6. **阻塞命令**：本轮不测（Dataflow 不支持阻塞类命令）。\n")

	// 7 引号
	quoteOK := !has("str-04") && !has("str-06") && !has("str-08")
	b.WriteString("7. **引号与参数**：")
	if quoteOK {
		b.WriteString(`含空格的 "v v"/'v v' 与含 # 参数与直连一致。` + "\n")
	} else {
		b.WriteString("引号/井号参数仍有差异。\n")
	}

	// 8 载荷
	payloadN := countTag(diffs, "payload_diff")
	payloadNonGuard := 0
	for _, d := range diffs {
		if d.Category == "GUARD" {
			continue
		}
		for _, t := range d.Tags {
			if t == "payload_diff" {
				payloadNonGuard++
				break
			}
		}
	}
	b.WriteString("8. **载荷一致性**：")
	if payloadNonGuard == 0 {
		b.WriteString("允许范围内字符串/哈希/列表/集合/zset 业务数据与直连一致（守卫类差异另以设计差异计入）。\n")
	} else {
		b.WriteString(fmt.Sprintf("允许范围内仍有 **%d** 条载荷不一致（总 payload_diff 标记 %d，含守卫设计差异）。\n", payloadNonGuard, payloadN))
	}
	_ = cases
	return b.String()
}

func rowsContainNullValue(r StmtResult) bool {
	for _, row := range r.Rows {
		for _, c := range row {
			if c == "NULL" {
				return true
			}
		}
	}
	return false
}

func smisHasZero(r StmtResult) bool {
	for _, row := range r.Rows {
		if len(row) >= 2 && row[0] == "z" && row[1] == "0" {
			return true
		}
	}
	return false
}

func renderDiffSummary(title string, diffs []DiffItem) string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("## 不一致原因汇总（%s）\n\n", title))
	reasonCnt := map[string]int{}
	for _, d := range diffs {
		seen := map[string]bool{}
		for _, x := range d.Diffs {
			if strings.HasPrefix(x, "  ") {
				continue
			}
			key := diffReasonKey(x)
			if seen[key] {
				continue
			}
			seen[key] = true
			reasonCnt[key]++
		}
	}
	type kv struct {
		k string
		v int
	}
	var kvs []kv
	for k, v := range reasonCnt {
		kvs = append(kvs, kv{k, v})
	}
	sort.Slice(kvs, func(i, j int) bool { return kvs[i].v > kvs[j].v })
	b.WriteString("| 差异类型 | 涉及用例数 |\n|---|---:|\n")
	if len(kvs) == 0 {
		b.WriteString("| （无） | 0 |\n")
	}
	for _, x := range kvs {
		b.WriteString(fmt.Sprintf("| %s | %d |\n", x.k, x.v))
	}
	b.WriteString("\n")
	return b.String()
}

func diffReasonKey(s string) string {
	switch {
	case strings.HasPrefix(s, "成功/失败不一致"):
		return "成功/失败不一致"
	case strings.HasPrefix(s, "错误码不一致"):
		return "错误码不一致"
	case strings.HasPrefix(s, "错误信息不一致"):
		return "错误信息不一致"
	case strings.HasPrefix(s, "字段数量不一致"):
		return "字段数量不一致"
	case strings.HasPrefix(s, "字段名不一致"):
		return "字段名不一致"
	case strings.HasPrefix(s, "结果集不一致"):
		return "结果集不一致"
	default:
		if i := strings.IndexByte(s, ':'); i > 0 {
			return s[:i]
		}
		return s
	}
}

func renderCategoryStats(cases []Case, diffs []DiffItem) string {
	var b strings.Builder
	b.WriteString("| 分类 | 用例数 | 一致 | 不一致 |\n|---|---:|---:|---:|\n")
	type catStat struct{ total, bad int }
	cats := map[string]*catStat{}
	order := []string{}
	diffMap := map[string]DiffItem{}
	for _, d := range diffs {
		diffMap[d.ID] = d
	}
	for _, c := range cases {
		if _, ok := cats[c.Category]; !ok {
			cats[c.Category] = &catStat{}
			order = append(order, c.Category)
		}
		cats[c.Category].total++
		if _, ok := diffMap[c.ID]; ok {
			cats[c.Category].bad++
		}
	}
	for _, name := range order {
		st := cats[name]
		b.WriteString(fmt.Sprintf("| %s | %d | %d | %d |\n", name, st.total, st.total-st.bad, st.bad))
	}
	b.WriteString("\n")
	return b.String()
}

func renderDiffDetails(title, leftLabel, rightLabel string, diffs []DiffItem) string {
	var b strings.Builder
	if len(diffs) == 0 {
		b.WriteString(fmt.Sprintf("## %s\n\n无不一致用例。\n\n", title))
		return b.String()
	}
	b.WriteString(fmt.Sprintf("## ⚠️ %s\n\n", title))
	for i, d := range diffs {
		tag := ""
		if d.Design {
			tag = "【设计】"
		}
		b.WriteString(fmt.Sprintf("### ❌ [%d] %s`%s` (%s)", i+1, tag, d.ID, d.Category))
		if len(d.Tags) > 0 {
			b.WriteString(fmt.Sprintf(" tags=%v", d.Tags))
		}
		b.WriteString("\n\n**原始命令**\n\n```\n")
		cmd := d.Cmd
		if len(cmd) > 200 {
			cmd = cmd[:200] + "...(truncated)"
		}
		b.WriteString(cmd)
		b.WriteString("\n```\n\n**具体差异**\n\n")
		for _, x := range d.Diffs {
			b.WriteString(fmt.Sprintf("- %s\n", x))
		}
		b.WriteString(fmt.Sprintf("\n**%s**\n\n", leftLabel))
		b.WriteString(formatResultMD(d.Redis))
		b.WriteString(fmt.Sprintf("\n**%s**\n\n", rightLabel))
		b.WriteString(formatResultMD(d.Dataflow))
		b.WriteString("\n---\n\n")
	}
	return b.String()
}

func renderCoverage(cases []Case) string {
	var b strings.Builder
	b.WriteString("## 用例覆盖说明\n\n")
	b.WriteString("| ID | 分类 | 说明 |\n|---|---|---|\n")
	for _, c := range cases {
		sum := c.Note
		if sum == "" {
			sum = c.Cmd
			if len(sum) > 80 {
				sum = sum[:77] + "..."
			}
		}
		sum = strings.ReplaceAll(sum, "|", "\\|")
		sum = strings.ReplaceAll(sum, "\n", " ")
		b.WriteString(fmt.Sprintf("| `%s` | %s | %s |\n", c.ID, c.Category, sum))
	}
	b.WriteString("\n")
	return b.String()
}

func avg(p *PhaseReport) float64 {
	if len(p.Results) == 0 {
		return 0
	}
	return p.TotalMS / float64(len(p.Results))
}

func formatResultMD(r StmtResult) string {
	var b strings.Builder
	b.WriteString("```\n")
	b.WriteString(fmt.Sprintf("ok=%v duration_ms=%.3f\n", r.OK, r.DurationMS))
	if !r.OK {
		b.WriteString(fmt.Sprintf("error_number=%d sql_state=%s\n", r.ErrorNumber, r.ErrorSQLState))
		msg := r.ErrorMessage
		if len(msg) > 300 {
			msg = msg[:300] + "..."
		}
		b.WriteString(fmt.Sprintf("error_message=%s\n", msg))
	} else {
		if len(r.Columns) > 0 {
			names := make([]string, len(r.Columns))
			for i, c := range r.Columns {
				names[i] = c.Name
			}
			b.WriteString(fmt.Sprintf("columns=%v\n", names))
			b.WriteString(fmt.Sprintf("rows(%d)=%s\n", len(r.Rows), compactRows(r.Rows)))
		}
	}
	b.WriteString("```\n")
	return b.String()
}
