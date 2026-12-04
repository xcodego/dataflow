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
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type StmtResult struct {
	ID            string       `json:"id"`
	Category      string       `json:"category"`
	SQL           string       `json:"sql"`
	Kind          string       `json:"kind"`
	Ordered       bool         `json:"ordered"`
	OK            bool         `json:"ok"`
	ErrorNumber   uint16       `json:"error_number,omitempty"`
	ErrorSQLState string       `json:"error_sql_state,omitempty"`
	ErrorMessage  string       `json:"error_message,omitempty"`
	RowsAffected  int64        `json:"rows_affected"`
	LastInsertID  int64        `json:"last_insert_id"`
	Columns       []ColumnMeta `json:"columns,omitempty"`
	Rows          [][]string   `json:"rows,omitempty"`
	DurationMS    float64      `json:"duration_ms"`
	Note          string       `json:"note,omitempty"`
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
	Probes    []StmtResult `json:"probes,omitempty"` // Dataflow 事务钉住 USE 探针
}

type DiffItem struct {
	ID         string     `json:"id"`
	Category   string     `json:"category"`
	SQL        string     `json:"sql"`
	Diffs      []string   `json:"diffs"`
	RisingWave StmtResult `json:"risingwave"` // 对比左侧
	Dataflow   StmtResult `json:"dataflow"`   // 对比右侧（历史字段名）
}

// phaseOpts 控制一轮执行如何访问目标库。
type phaseOpts struct {
	Name      string
	Driver    string // mysql | pgx
	DSN       string
	LogicalDB string // 语句实际目标库（Dataflow 逻辑库；RisingWave 直连可空）
	UseOnce   bool   // true：每条写成 USE logicalDB <stmt>
	// SessionDB：一次性模式下会话当前库，必须与 LogicalDB 不同，用于证明
	// USE name <stmt> 不依赖、也不应要求会话已选中 name。
	SessionDB   string
	BarrierWait time.Duration // 写成功后等待 RisingWave barrier，使后续 SELECT 可见
}

func main() {
	outDir := flag.String("out", "out", "output directory")
	regenReport := flag.Bool("regen-report", false, "rebuild REPORT.md from existing phase JSON (no DB)")
	rwHost := flag.String("rw-host", "127.0.0.1", "RisingWave host")
	rwPort := flag.Int("rw-port", 4566, "RisingWave port")
	rwUser := flag.String("rw-user", "root", "RisingWave user")
	rwPass := flag.String("rw-pass", "", "RisingWave password")
	rwDB := flag.String("rw-db", "dev", "RisingWave database")
	dfHost := flag.String("df-host", "127.0.0.1", "Dataflow host")
	dfPort := flag.Int("df-port", 3206, "Dataflow port")
	dfUser := flag.String("df-user", "root", "Dataflow user")
	dfPass := flag.String("df-pass", "", "Dataflow password")
	dfDB := flag.String("df-db", "rw", "Dataflow logical database (risingwave)")
	dfOther := flag.String("df-other-db", "mysql", "session DB for once-mode; must differ from -df-db")
	barrierWait := flag.Duration("barrier-wait", 1500*time.Millisecond, "wait after successful writes for RisingWave barrier visibility")
	flag.Parse()

	cases := buildCases()
	if *regenReport {
		writeAllReports(*outDir, cases,
			loadPhase(filepath.Join(*outDir, "phase1_risingwave.json")),
			loadPhase(filepath.Join(*outDir, "phase2_dataflow_session.json")),
			loadPhase(filepath.Join(*outDir, "phase3_dataflow_once.json")),
		)
		return
	}

	if *rwPass == "" || *dfPass == "" {
		fmt.Fprintln(os.Stderr, "both -rw-pass and -df-pass are required (passwords are CLI-only, not hardcoded)")
		os.Exit(2)
	}
	if strings.EqualFold(*dfDB, *dfOther) {
		fmt.Fprintln(os.Stderr, "-df-other-db must differ from -df-db (once-mode session must not be the target DB)")
		os.Exit(2)
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatal(err)
	}

	rwDSN := buildPostgresDSN(*rwUser, *rwPass, *rwHost, *rwPort, *rwDB)
	dfSessionDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfDB)
	dfOnceDSN := buildMySQLDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfOther)

	fmt.Printf("cases=%d barrier_wait=%s\n", len(cases), barrierWait.String())
	fmt.Printf("dataflow once-mode: session=%s target=%s (USE %s <stmt>)\n", *dfOther, *dfDB, *dfDB)

	fmt.Println("=== Phase 1: RisingWave direct (pgx) ===")
	rwPhase, err := runPhase(context.Background(), phaseOpts{
		Name: "risingwave", Driver: "pgx", DSN: rwDSN, BarrierWait: *barrierWait,
	}, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase1_risingwave.json"), rwPhase)

	fmt.Println("=== Phase 2: Dataflow session (USE then stmt) ===")
	dfSession, err := runPhase(context.Background(), phaseOpts{
		Name: "dataflow_session", Driver: "mysql", DSN: dfSessionDSN, LogicalDB: *dfDB, UseOnce: false, BarrierWait: *barrierWait,
	}, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase2_dataflow_session.json"), dfSession)
	writeJSON(filepath.Join(*outDir, "phase2_dataflow.json"), dfSession)

	fmt.Println("=== Phase 3: Dataflow once (session≠target, USE name <stmt>) ===")
	dfOnce, err := runPhase(context.Background(), phaseOpts{
		Name: "dataflow_once", Driver: "mysql", DSN: dfOnceDSN, LogicalDB: *dfDB, UseOnce: true, SessionDB: *dfOther, BarrierWait: *barrierWait,
	}, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase3_dataflow_once.json"), dfOnce)

	fmt.Println("=== Phase 4: Compare ===")
	writeAllReports(*outDir, cases, rwPhase, dfSession, dfOnce)
}

func writeAllReports(outDir string, cases []Case, rw, dfSession, dfOnce *PhaseReport) {
	mainCases := filterMainCases(cases)
	diffSession := comparePhases(mainCases, rw, dfSession, "risingwave", "dataflow_session")
	diffOnce := comparePhases(mainCases, rw, dfOnce, "risingwave", "dataflow_once")
	diffModes := comparePhases(mainCases, dfSession, dfOnce, "dataflow_session", "dataflow_once")
	guardObs := collectObservations(cases, rw, dfSession, dfOnce, true)
	rewriteObs := collectObservations(cases, rw, dfSession, dfOnce, false)

	writeJSON(filepath.Join(outDir, "diff_session.json"), diffSession)
	writeJSON(filepath.Join(outDir, "diff_once.json"), diffOnce)
	writeJSON(filepath.Join(outDir, "diff_modes.json"), diffModes)
	writeJSON(filepath.Join(outDir, "diff.json"), diffSession)
	writeJSON(filepath.Join(outDir, "diff_guard.json"), guardObs)
	writeJSON(filepath.Join(outDir, "diff_rewrite.json"), rewriteObs)

	report := renderReport(cases, rw, dfSession, dfOnce, diffSession, diffOnce, diffModes, guardObs, rewriteObs)
	reportPath := filepath.Join(outDir, "REPORT.md")
	if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("report: %s\n", reportPath)
	fmt.Printf("rw_vs_session (main) match=%d mismatch=%d\n", len(mainCases)-len(diffSession), len(diffSession))
	fmt.Printf("rw_vs_once    (main) match=%d mismatch=%d\n", len(mainCases)-len(diffOnce), len(diffOnce))
	fmt.Printf("session_vs_once (main) match=%d mismatch=%d\n", len(mainCases)-len(diffModes), len(diffModes))
}

func filterMainCases(cases []Case) []Case {
	out := make([]Case, 0, len(cases))
	for _, c := range cases {
		if c.Guard || c.ObserveOnly {
			continue
		}
		out = append(out, c)
	}
	return out
}

type Observation struct {
	ID         string     `json:"id"`
	Category   string     `json:"category"`
	SQL        string     `json:"sql"`
	Note       string     `json:"note,omitempty"`
	RisingWave StmtResult `json:"risingwave"`
	Session    StmtResult `json:"dataflow_session"`
	Once       StmtResult `json:"dataflow_once"`
}

func collectObservations(cases []Case, rw, session, once *PhaseReport, guard bool) []Observation {
	by := func(p *PhaseReport) map[string]StmtResult {
		m := make(map[string]StmtResult, len(p.Results))
		for _, r := range p.Results {
			m[r.ID] = r
		}
		return m
	}
	mm, sm, om := by(rw), by(session), by(once)
	var out []Observation
	for _, c := range cases {
		if guard {
			if !c.Guard {
				continue
			}
		} else if !c.ObserveOnly {
			continue
		}
		out = append(out, Observation{
			ID: c.ID, Category: c.Category, SQL: c.SQL, Note: c.Note,
			RisingWave: mm[c.ID], Session: sm[c.ID], Once: om[c.ID],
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

func buildPostgresDSN(user, pass, host string, port int, db string) string {
	// pgx stdlib DSN
	return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, pass, db)
}

func buildMySQLDSN(user, pass, host string, port int, db string) string {
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.Passwd = pass
	cfg.Net = "tcp"
	cfg.Addr = fmt.Sprintf("%s:%d", host, port)
	cfg.DBName = db
	cfg.TLSConfig = "false"
	// go-sql-driver/mysql v1.10+ 在非 TLS 下会自动请求服务端公钥（caching_sha2_password）
	cfg.AllowNativePasswords = true
	cfg.ParseTime = false
	cfg.Timeout = 10 * time.Second
	cfg.ReadTimeout = 60 * time.Second
	cfg.WriteTimeout = 60 * time.Second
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

func openDB(driver, dsn string) (*sql.DB, error) {
	name := driver
	if name == "pgx" {
		name = "pgx"
	} else {
		name = "mysql"
	}
	db, err := sql.Open(name, dsn)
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

func runPhase(ctx context.Context, opt phaseOpts, cases []Case) (*PhaseReport, error) {
	db, err := openDB(opt.Driver, opt.DSN)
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
	rep := &PhaseReport{
		Name:      opt.Name,
		StartedAt: started.Format(time.RFC3339Nano),
		Results:   make([]StmtResult, 0, len(cases)),
	}

	if opt.UseOnce {
		// 会话必须停在非目标库上；DSN 已选 SessionDB，这里再显式 USE 并校验。
		if opt.SessionDB == "" || strings.EqualFold(opt.SessionDB, opt.LogicalDB) {
			return nil, fmt.Errorf("%s: once-mode requires SessionDB different from LogicalDB %q", opt.Name, opt.LogicalDB)
		}
		if _, err := conn.ExecContext(ctx, useIdent(opt.SessionDB)); err != nil {
			return nil, fmt.Errorf("%s USE session %s: %w", opt.Name, opt.SessionDB, err)
		}
		if cur, err := currentDatabase(ctx, conn); err != nil {
			return nil, fmt.Errorf("%s DATABASE(): %w", opt.Name, err)
		} else if !strings.EqualFold(cur, opt.SessionDB) {
			return nil, fmt.Errorf("%s: want session DB %q, got %q", opt.Name, opt.SessionDB, cur)
		}
	} else if opt.LogicalDB != "" {
		if _, err := conn.ExecContext(ctx, useIdent(opt.LogicalDB)); err != nil {
			return nil, fmt.Errorf("%s USE %s: %w", opt.Name, opt.LogicalDB, err)
		}
	}

	if err := resetEnv(ctx, conn, opt); err != nil {
		return nil, fmt.Errorf("%s reset: %w", opt.Name, err)
	}

	prevWriteOK := false
	for i, c := range cases {
		if prevWriteOK && isReadCase(c) && opt.BarrierWait > 0 {
			time.Sleep(opt.BarrierWait)
			prevWriteOK = false
		}
		fmt.Printf("[%s] %3d/%d %s\n", opt.Name, i+1, len(cases), c.ID)
		res := execCase(ctx, conn, c, opt)
		rep.Results = append(rep.Results, res)
		if res.OK {
			rep.Success++
		} else {
			rep.Failed++
		}
		rep.TotalMS += res.DurationMS
		if res.OK && isWriteCase(c) {
			prevWriteOK = true
		} else if isReadCase(c) {
			prevWriteOK = false
		}

		// 一次性模式：每条后确认会话仍停在非目标库（USE name <stmt> 不应改会话库；DATABASE() 走网关）
		if opt.UseOnce {
			if cur, err := currentDatabase(ctx, conn); err != nil {
				return nil, fmt.Errorf("%s after %s DATABASE(): %w", opt.Name, c.ID, err)
			} else if strings.EqualFold(cur, opt.LogicalDB) {
				return nil, fmt.Errorf("%s after %s: session DB became target %q (want stay on %q)", opt.Name, c.ID, cur, opt.SessionDB)
			} else if !strings.EqualFold(cur, opt.SessionDB) {
				return nil, fmt.Errorf("%s after %s: session DB=%q, want %q", opt.Name, c.ID, cur, opt.SessionDB)
			}
		}
	}

	// risingwave 经 Dataflow 不支持事务钉住；直连 pgx 阶段也不跑 MySQL 风格探针
	if opt.LogicalDB != "" && opt.Driver == "mysql" {
		probes, err := probePinnedUSE(ctx, conn, opt)
		if err != nil {
			return nil, fmt.Errorf("%s tx-use probe: %w", opt.Name, err)
		}
		rep.Probes = probes
	}

	_ = resetEnv(ctx, conn, opt)

	rep.EndedAt = time.Now().Format(time.RFC3339Nano)
	return rep, nil
}

// probePinnedUSE 在 Dataflow 上验证事务钉住期间：同库 USE 放行、跨库 USE 拒绝。
func probePinnedUSE(ctx context.Context, conn *sql.Conn, opt phaseOpts) ([]StmtResult, error) {
	wrap := func(s string) string {
		if opt.UseOnce && opt.LogicalDB != "" {
			return useOnceSQL(opt.LogicalDB, s)
		}
		return s
	}
	run := func(id, sqlText string) StmtResult {
		res := StmtResult{ID: id, Category: "TX_PROBE", SQL: sqlText, Kind: "exec"}
		start := time.Now()
		_, err := conn.ExecContext(ctx, sqlText)
		res.DurationMS = float64(time.Since(start).Microseconds()) / 1000.0
		if err != nil {
			fillError(&res, err)
			return res
		}
		res.OK = true
		return res
	}

	var out []StmtResult
	// 同库 USE
	if r := run("probe-use-begin", wrap("BEGIN")); !r.OK {
		out = append(out, r)
		_, _ = conn.ExecContext(ctx, wrap("ROLLBACK"))
		return out, nil
	} else {
		out = append(out, r)
	}
	sameSQL := useIdent(opt.LogicalDB)
	if opt.UseOnce {
		// 一次性模式下会话不在目标库；同库探测用 USE mysql USE mysql
		sameSQL = useOnceSQL(opt.LogicalDB, useIdent(opt.LogicalDB))
	}
	out = append(out, run("probe-use-same", sameSQL))
	out = append(out, run("probe-use-rollback1", wrap("ROLLBACK")))

	// 跨库 USE
	other := opt.SessionDB
	if other == "" || strings.EqualFold(other, opt.LogicalDB) {
		other = "tidb"
		if strings.EqualFold(other, opt.LogicalDB) {
			other = "sredis"
		}
	}
	if r := run("probe-use-begin2", wrap("BEGIN")); !r.OK {
		out = append(out, r)
		_, _ = conn.ExecContext(ctx, wrap("ROLLBACK"))
		return out, nil
	} else {
		out = append(out, r)
	}
	crossSQL := useIdent(other)
	if opt.UseOnce {
		crossSQL = useOnceSQL(opt.LogicalDB, useIdent(other))
	}
	out = append(out, run("probe-use-cross", crossSQL))
	out = append(out, run("probe-use-rollback2", wrap("ROLLBACK")))

	// 同库 USE name <stmt>
	if r := run("probe-use-begin3", wrap("BEGIN")); !r.OK {
		out = append(out, r)
		_, _ = conn.ExecContext(ctx, wrap("ROLLBACK"))
		return out, nil
	} else {
		out = append(out, r)
	}
	out = append(out, run("probe-use-same-stmt", useOnceSQL(opt.LogicalDB, "SELECT 1 LIMIT 1")))
	out = append(out, run("probe-use-rollback3", wrap("ROLLBACK")))

	if opt.UseOnce {
		if cur, err := currentDatabase(ctx, conn); err != nil {
			return out, err
		} else if !strings.EqualFold(cur, opt.SessionDB) {
			return out, fmt.Errorf("after probes session DB=%q want %q", cur, opt.SessionDB)
		}
	}
	return out, nil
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

func isWriteCase(c Case) bool {
	switch c.Kind {
	case "exec", "prepare":
		u := strings.ToUpper(strings.TrimSpace(c.SQL))
		for _, p := range []string{"INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP", "TRUNCATE", "REPLACE"} {
			if strings.HasPrefix(u, p) {
				return true
			}
		}
	}
	return false
}

func isReadCase(c Case) bool {
	u := strings.ToUpper(strings.TrimSpace(c.SQL))
	for _, p := range []string{"SELECT", "SHOW", "DESC", "DESCRIBE", "EXPLAIN", "WITH"} {
		if strings.HasPrefix(u, p) {
			return true
		}
	}
	return c.Kind == "query"
}

var placeholderRe = regexp.MustCompile(`\?`)

// rewritePlaceholders 将 MySQL 风格 ? 占位符改成 PostgreSQL $1,$2,...（仅直连 pgx prepare 使用）。
func rewritePlaceholders(sql string) string {
	n := 0
	return placeholderRe.ReplaceAllStringFunc(sql, func(_ string) string {
		n++
		return "$" + strconv.Itoa(n)
	})
}

func resetEnv(ctx context.Context, conn *sql.Conn, opt phaseOpts) error {
	wrap := func(s string) string {
		if opt.UseOnce && opt.LogicalDB != "" {
			return useOnceSQL(opt.LogicalDB, s)
		}
		return s
	}
	// 退出可能残留的事务；MySQL / Dataflow(mysql) 均支持
	_, _ = conn.ExecContext(ctx, wrap("ROLLBACK"))
	for _, s := range cleanupSQLs() {
		if _, err := conn.ExecContext(ctx, wrap(s)); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

func execCase(ctx context.Context, conn *sql.Conn, c Case, opt phaseOpts) StmtResult {
	sqlText := c.SQL
	if opt.UseOnce && opt.LogicalDB != "" {
		sqlText = useOnceSQL(opt.LogicalDB, c.SQL)
	}
	res := StmtResult{
		ID:       c.ID,
		Category: c.Category,
		SQL:      sqlText, // 记录实际发出的 SQL（once 模式含 USE 前缀）
		Kind:     c.Kind,
		Ordered:  c.Ordered,
		Note:     c.Note,
	}
	start := time.Now()
	var err error
	switch c.Kind {
	case "query":
		err = runQuery(ctx, conn, sqlText, nil, &res)
	case "exec":
		err = runExec(ctx, conn, sqlText, nil, &res)
	case "prepare":
		err = runPrepare(ctx, conn, c, sqlText, opt, &res)
	default:
		err = fmt.Errorf("unknown kind %q", c.Kind)
	}
	res.DurationMS = float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		res.OK = false
		fillError(&res, err)
		return res
	}
	res.OK = true
	return res
}

func runPrepare(ctx context.Context, conn *sql.Conn, c Case, sqlText string, opt phaseOpts, res *StmtResult) error {
	prepSQL := sqlText
	if opt.Driver == "pgx" {
		// 一次性前缀里的 ? 不应出现；只改写原始语句占位符后再拼 USE（sqlText 可能已含 USE）
		if opt.UseOnce && opt.LogicalDB != "" {
			prepSQL = useOnceSQL(opt.LogicalDB, rewritePlaceholders(c.SQL))
		} else {
			prepSQL = rewritePlaceholders(c.SQL)
		}
	}
	stmt, err := conn.PrepareContext(ctx, prepSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()

	upper := strings.ToUpper(strings.TrimSpace(c.SQL))
	if strings.HasPrefix(upper, "SELECT") || strings.HasPrefix(upper, "WITH") ||
		strings.HasPrefix(upper, "SHOW") || strings.HasPrefix(upper, "DESC") || strings.HasPrefix(upper, "EXPLAIN") {
		rows, err := stmt.QueryContext(ctx, c.PrepArgs...)
		if err != nil {
			return err
		}
		defer rows.Close()
		return scanRows(rows, res)
	}
	r, err := stmt.ExecContext(ctx, c.PrepArgs...)
	if err != nil {
		return err
	}
	return fillExecResult(r, res)
}

func runQuery(ctx context.Context, conn *sql.Conn, q string, args []any, res *StmtResult) error {
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	return scanRows(rows, res)
}

func runExec(ctx context.Context, conn *sql.Conn, q string, args []any, res *StmtResult) error {
	r, err := conn.ExecContext(ctx, q, args...)
	if err != nil {
		return err
	}
	return fillExecResult(r, res)
}

func fillExecResult(r sql.Result, res *StmtResult) error {
	ra, err := r.RowsAffected()
	if err != nil {
		return err
	}
	res.RowsAffected = ra
	id, err := r.LastInsertId()
	if err != nil {
		// 某些语句不支持 last insert id，记 0
		res.LastInsertID = 0
		return nil
	}
	res.LastInsertID = id
	return nil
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
		res.Columns[i] = ColumnMeta{
			Name:     cols[i],
			Database: ct.DatabaseTypeName(),
			Nullable: nullStr,
			Length:   length,
		}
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
			row[i] = normalizeValue(v)
		}
		res.Rows = append(res.Rows, row)
	}
	return rows.Err()
}

func normalizeValue(v any) string {
	if v == nil {
		return "NULL"
	}
	switch x := v.(type) {
	case []byte:
		return string(x)
	case time.Time:
		return x.Format("2006-01-02 15:04:05.000")
	case string:
		return x
	case int64:
		return fmt.Sprintf("%d", x)
	case float64:
		return fmt.Sprintf("%g", x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	default:
		return fmt.Sprintf("%v", x)
	}
}

func fillError(res *StmtResult, err error) {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		res.ErrorNumber = me.Number
		res.ErrorSQLState = strings.TrimRight(string(me.SQLState[:]), "\x00")
		res.ErrorMessage = me.Message
		return
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		// 直连 PostgreSQL：无 MySQL errno；Dataflow 对 risingwave 统一映射为 1105 并保留 SQLSTATE。
		res.ErrorNumber = 0
		res.ErrorSQLState = pe.Code
		res.ErrorMessage = pe.Message

		return
	}
	res.ErrorMessage = err.Error()
}

func renderFindings(cases []Case, diffs []DiffItem, dfSession *PhaseReport, guardObs, rewriteObs []Observation) string {
	byID := map[string]DiffItem{}
	for _, d := range diffs {
		byID[d.ID] = d
	}
	hasDiff := func(id string, pred func(DiffItem) bool) bool {
		d, ok := byID[id]
		if !ok {
			return false
		}
		if pred == nil {
			return true
		}
		return pred(d)
	}
	hasAnyPrefix := func(d DiffItem, prefix string) bool {
		for _, x := range d.Diffs {
			if strings.HasPrefix(x, prefix) {
				return true
			}
		}
		return false
	}
	probeByID := map[string]StmtResult{}
	if dfSession != nil {
		for _, p := range dfSession.Probes {
			probeByID[p.ID] = p
		}
	}

	typeCnt := 0
	lastInsertCnt := 0
	for _, d := range diffs {
		if hasAnyPrefix(d, "字段类型不一致") {
			typeCnt++
		}
		if hasAnyPrefix(d, "LastInsertId") {
			lastInsertCnt++
		}
	}

	txRejected := 0
	for _, id := range []string{"tx-01", "tx-04", "tx-06", "tx-08", "tx-10", "tx-12"} {
		if hasDiff(id, func(d DiffItem) bool {
			return !d.Dataflow.OK || hasAnyPrefix(d, "成功/失败不一致") || hasAnyPrefix(d, "错误码不一致")
		}) {
			txRejected++
		}
	}
	txSemanticFork := hasDiff("tx-05", nil) || hasDiff("tx-13", nil)
	sameUSE := probeByID["probe-use-same"]
	crossUSE := probeByID["probe-use-cross"]
	sameStmt := probeByID["probe-use-same-stmt"]

	prepIDs := []string{"prep-01", "prep-02", "prep-03", "prep-04", "prep-05", "prep-06"}
	prepRejected := 0
	prep1295 := 0
	for _, id := range prepIDs {
		if d, ok := byID[id]; ok && d.Dataflow.ErrorNumber == 1295 {
			prepRejected++
			prep1295++
		} else if hasDiff(id, nil) {
			prepRejected++
		}
	}

	noFromIDs := []string{"type-07", "fn-03", "fn-04", "fn-07"}
	var noFromBad []string
	for _, id := range noFromIDs {
		if hasDiff(id, nil) {
			noFromBad = append(noFromBad, id)
		}
	}
	withFromOK := !hasDiff("type-08", func(d DiffItem) bool {
		return hasAnyPrefix(d, "结果集不一致") || hasAnyPrefix(d, "成功/失败不一致")
	}) && !hasDiff("fn-05", func(d DiffItem) bool {
		return hasAnyPrefix(d, "结果集不一致") || hasAnyPrefix(d, "成功/失败不一致")
	}) && !hasDiff("fn-06", func(d DiffItem) bool {
		return hasAnyPrefix(d, "结果集不一致") || hasAnyPrefix(d, "成功/失败不一致")
	}) && !hasDiff("fn-08", func(d DiffItem) bool {
		return hasAnyPrefix(d, "结果集不一致") || hasAnyPrefix(d, "成功/失败不一致")
	})

	onlyType := 0
	bothOKRowDiff := 0
	for _, d := range diffs {
		tags := map[string]bool{}
		for _, x := range d.Diffs {
			if strings.HasPrefix(x, "  ") {
				continue
			}
			tags[diffReasonKey(x)] = true
		}
		if len(tags) == 1 && tags["字段类型不一致"] {
			onlyType++
		}
		if d.RisingWave.OK && d.Dataflow.OK && tags["结果集不一致"] {
			bothOKRowDiff++
		}
	}

	var b strings.Builder
	b.WriteString(fmt.Sprintf("1. **列类型元数据**：本轮涉及字段类型差异的用例 **%d** 条。", typeCnt))
	if typeCnt > 0 {
		b.WriteString(" 典型表现是网关本地求值路径把列类型写成 `VARCHAR`，而 RisingWave 直连保留 `LONGTEXT`/`BIGINT`/`DECIMAL`/`JSON` 等。")
	} else {
		b.WriteString(" 本轮未再观察到列类型元数据不一致。")
	}
	b.WriteString("\n")

	b.WriteString(fmt.Sprintf("2. **LastInsertId**：自增写入相关不一致 **%d** 条。", lastInsertCnt))
	if lastInsertCnt > 0 {
		b.WriteString(" Dataflow 侧 LastInsertId 仍多为 0。")
	} else {
		b.WriteString(" 本轮未再观察到 LastInsertId 差异。")
	}
	b.WriteString("\n")

	b.WriteString(fmt.Sprintf("3. **事务**：事务控制语句仍被拒绝/不一致的相关检查点 **%d/6**。", txRejected))
	if txSemanticFork {
		b.WriteString(" `ROLLBACK` 后可见性（如余额/行数）仍与 RisingWave 直连事务语义分叉（Dataflow 对 risingwave 设计不转发事务）。")
	} else if txRejected == 0 {
		b.WriteString(" 本轮事务语句表现与 RisingWave 直连对齐（若经 Dataflow 仍应设计性拒绝）。")
	}
	b.WriteString(fmt.Sprintf(" 钉住连接探针：同库 `USE` ok=%v；跨库 `USE` ok=%v err=%d；同库 `USE name <stmt>` ok=%v。",
		sameUSE.OK, crossUSE.OK, crossUSE.ErrorNumber, sameStmt.OK))
	b.WriteString("\n")

	b.WriteString(fmt.Sprintf("4. **预处理**：预处理相关差异/拒绝 **%d/%d**。", prepRejected, len(prepIDs)))
	if prep1295 > 0 {
		b.WriteString(" 仍返回 1295 `prepared statements are not supported`。")
	} else if prepRejected > 0 {
		b.WriteString(" 预处理路径仍与 RisingWave 直连不一致。")
	} else {
		b.WriteString(" 本轮预处理表现与 RisingWave 直连对齐。")
	}
	b.WriteString("\n")

	b.WriteString("5. **转发守卫**：LIMIT / OFFSET / WHERE 限制为 Dataflow 正常设计；守卫边界用例见下文「守卫边界现象」，不计入主对比缺陷。\n")
	for _, g := range guardObs {
		b.WriteString(fmt.Sprintf("   - `%s`: rw_ok=%v df_session_ok=%v df_err=%d — %s\n",
			g.ID, g.RisingWave.OK, g.Session.OK, g.Session.ErrorNumber, g.Note))
	}

	b.WriteString("6. **无 FROM 的 SELECT**：")
	if len(noFromBad) == 0 {
		b.WriteString("本轮无 FROM 表达式结果与 RisingWave 直连一致。")
	} else {
		b.WriteString(fmt.Sprintf("仍不一致的无 FROM 用例 %v（网关本地求值路径）。", noFromBad))
	}
	if withFromOK {
		b.WriteString(" 对照带 `FROM` 的同表达式路径，行数据未出现额外分叉。")
	}
	b.WriteString("\n")

	b.WriteString(fmt.Sprintf("7. **行数据一致性**：仅字段类型不同、行数据相同 **%d**；两端都成功但行数据不同 **%d**。", onlyType, bothOKRowDiff))
	if bothOKRowDiff == 0 {
		b.WriteString(" 常规带 LIMIT/WHERE 的 DDL/DML/SELECT/JOIN/聚合结果与 RisingWave 对齐（忽略仅类型差异后）。")
	}
	b.WriteString("\n")

	b.WriteString("8. **双路径 / 库名限定**：非 `USE name <stmt>` 不允许指定库名（设计约束，不计入缺陷）。")
	b.WriteString(fmt.Sprintf(" 观察用例 %d 条：", len(rewriteObs)))
	for _, r := range rewriteObs {
		b.WriteString(fmt.Sprintf(" `%s` rw_ok=%v session_ok=%v/%d once_ok=%v/%d;",
			r.ID, r.RisingWave.OK, r.Session.OK, r.Session.ErrorNumber, r.Once.OK, r.Once.ErrorNumber))
	}
	b.WriteString("\n")
	_ = cases
	return b.String()
}

func comparePhases(cases []Case, left, right *PhaseReport, leftName, rightName string) []DiffItem {
	byID := func(p *PhaseReport) map[string]StmtResult {
		m := make(map[string]StmtResult, len(p.Results))
		for _, r := range p.Results {
			m[r.ID] = r
		}
		return m
	}
	lm := byID(left)
	rm := byID(right)
	diffs := make([]DiffItem, 0)
	for _, c := range cases {
		lr := lm[c.ID]
		rr := rm[c.ID]
		ds := diffResults(c, lr, rr, leftName, rightName)
		if len(ds) > 0 {
			diffs = append(diffs, DiffItem{
				ID:         c.ID,
				Category:   c.Category,
				SQL:        c.SQL,
				Diffs:      ds,
				RisingWave: lr,
				Dataflow:   rr,
			})
		}
	}
	return diffs
}

func diffResults(c Case, a, b StmtResult, leftName, rightName string) []string {
	var out []string
	if a.OK != b.OK {
		out = append(out, fmt.Sprintf("成功/失败不一致: %s_ok=%v %s_ok=%v", leftName, a.OK, rightName, b.OK))
	}
	if !errorNumbersCompatible(a, b) {
		out = append(out, fmt.Sprintf("错误码不一致: %s=%d/%s %s=%d/%s", leftName, a.ErrorNumber, a.ErrorSQLState, rightName, b.ErrorNumber, b.ErrorSQLState))
	}
	// 语法错误（1064）或不比较文案的远端错误：SQLSTATE 已对齐时不要求 message 一致。
	syntaxOnly := !a.OK && !b.OK && a.ErrorNumber == 1064 && b.ErrorNumber == 1064
	pgMapped := !a.OK && !b.OK && errorNumbersCompatible(a, b) && a.ErrorSQLState != "" && a.ErrorSQLState == b.ErrorSQLState
	if !syntaxOnly && !pgMapped && normalizeErrMsg(a.ErrorMessage) != normalizeErrMsg(b.ErrorMessage) {
		out = append(out, fmt.Sprintf("错误信息不一致: %s=%q %s=%q", leftName, a.ErrorMessage, rightName, b.ErrorMessage))
	}
	if a.OK && b.OK {
		if a.RowsAffected != b.RowsAffected {
			out = append(out, fmt.Sprintf("RowsAffected 不一致: %s=%d %s=%d", leftName, a.RowsAffected, rightName, b.RowsAffected))
		}
		if a.LastInsertID != b.LastInsertID {
			out = append(out, fmt.Sprintf("LastInsertId 不一致: %s=%d %s=%d", leftName, a.LastInsertID, rightName, b.LastInsertID))
		}
		if len(a.Columns) != len(b.Columns) {
			out = append(out, fmt.Sprintf("字段数量不一致: %s=%d %s=%d", leftName, len(a.Columns), rightName, len(b.Columns)))
		} else {
			for i := range a.Columns {
				if a.Columns[i].Name != b.Columns[i].Name {
					out = append(out, fmt.Sprintf("字段名不一致[%d]: %s=%q %s=%q", i, leftName, a.Columns[i].Name, rightName, b.Columns[i].Name))
				}
				if !typesCompatible(c.SQL, a.Columns[i].Database, b.Columns[i].Database) {
					out = append(out, fmt.Sprintf("字段类型不一致[%d:%s]: %s=%q %s=%q", i, a.Columns[i].Name, leftName, a.Columns[i].Database, rightName, b.Columns[i].Database))
				}
			}
		}
		// 有 ORDER BY：按序比较；无 ORDER BY：多重集合比较（忽略行序）。
		ordered := c.Ordered || a.Ordered
		if !rowsEqual(a.Rows, b.Rows, ordered) {
			out = append(out, fmt.Sprintf("结果集不一致: %s_rows=%d %s_rows=%d ordered=%v", leftName, len(a.Rows), rightName, len(b.Rows), ordered))
			out = append(out, fmt.Sprintf("  %s=%s", leftName, compactRows(a.Rows)))
			out = append(out, fmt.Sprintf("  %s=%s", rightName, compactRows(b.Rows)))
		}
	}
	return out
}

func errorNumbersCompatible(a, b StmtResult) bool {
	if a.ErrorNumber == b.ErrorNumber {
		return true
	}
	// RisingWave 直连无 MySQL errno（记 0）；经 Dataflow 统一为 1105，SQLSTATE 保留。
	if (a.ErrorNumber == 0 && b.ErrorNumber == 1105) || (a.ErrorNumber == 1105 && b.ErrorNumber == 0) {
		if a.ErrorSQLState != "" && a.ErrorSQLState == b.ErrorSQLState {
			return true
		}
		// 两端都失败且一侧无 SQLSTATE 时，不因 errno 映射单独判不一致（仍比 message）
		if a.ErrorSQLState == "" || b.ErrorSQLState == "" {
			return true
		}
	}
	return false
}

func normalizeErrMsg(s string) string {
	s = strings.TrimSpace(s)
	// 去掉驱动包装前缀
	s = strings.TrimPrefix(s, "Error ")
	return s
}

func diffReasonKey(s string) string {
	switch {
	case strings.HasPrefix(s, "成功/失败不一致"):
		return "成功/失败不一致"
	case strings.HasPrefix(s, "错误码不一致"):
		return "错误码不一致"
	case strings.HasPrefix(s, "错误信息不一致"):
		return "错误信息不一致"
	case strings.HasPrefix(s, "RowsAffected"):
		return "RowsAffected 不一致"
	case strings.HasPrefix(s, "LastInsertId"):
		return "LastInsertId 不一致"
	case strings.HasPrefix(s, "字段数量不一致"):
		return "字段数量不一致"
	case strings.HasPrefix(s, "字段名不一致"):
		return "字段名不一致"
	case strings.HasPrefix(s, "字段类型不一致"):
		return "字段类型不一致"
	case strings.HasPrefix(s, "结果集不一致"):
		return "结果集不一致"
	default:
		if i := strings.IndexByte(s, ':'); i > 0 {
			return s[:i]
		}
		return s
	}
}

func normalizeType(t string) string {
	t = strings.ToUpper(strings.TrimSpace(t))
	switch t {
	case "INTEGER", "INT4", "INT2", "SMALLINT", "SERIAL":
		return "INT"
	case "INT8", "BIGINT", "BIGSERIAL":
		return "BIGINT"
	case "BOOLEAN", "BOOL":
		return "BOOL"
	case "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "BYTEA":
		return "BYTEA"
	case "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "VARCHAR", "BPCHAR", "NAME":
		return "TEXT"
	case "NUMERIC", "NEWDECIMAL", "DEC", "DECIMAL":
		return "DECIMAL"
	case "FLOAT4", "REAL":
		return "FLOAT"
	case "FLOAT8", "DOUBLE", "DOUBLE PRECISION":
		return "DOUBLE"
	case "JSON", "JSONB":
		return "JSONB"
	case "TIMESTAMPTZ", "TIMESTAMP":
		return "TIMESTAMP"
	default:
		return t
	}
}

// isNoFromSelect 判断是否为无 FROM 的 SELECT（网关可能本地求值）。
func isNoFromSelect(sql string) bool {
	upper := strings.ToUpper(strings.TrimSpace(sql))
	if strings.HasPrefix(upper, "USE ") {
		// 去掉 USE name 前缀后再判断
		rest := strings.TrimSpace(upper[4:])
		if i := strings.IndexAny(rest, " \t\n`"); i >= 0 {
			rest = strings.TrimSpace(rest[i+1:])
			rest = strings.TrimLeft(rest, "`")
			if j := strings.IndexAny(rest, " \t\n`"); j >= 0 {
				rest = strings.TrimSpace(rest[j+1:])
			}
			upper = rest
		}
	}
	if !strings.HasPrefix(upper, "SELECT") && !strings.HasPrefix(upper, "WITH") {
		return false
	}
	return !strings.Contains(upper, " FROM ")
}

// typeCategory 无 FROM 场景下的粗粒度类型：string / integer / float；其它保持规范化名。
func typeCategory(t string) string {
	t = normalizeType(t)
	switch t {
	case "VARCHAR", "CHAR", "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "ENUM", "SET", "BINARY", "VARBINARY", "BYTEA":
		return "string"
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT", "YEAR", "BIT", "BOOL":
		return "integer"
	case "FLOAT", "DOUBLE", "DECIMAL", "REAL":
		return "float"
	default:
		return t
	}
}

// typesCompatible：有 FROM 时按规范化精确类型比较；无 FROM 时按 string/integer/float 归类比较。
func typesCompatible(sql, left, right string) bool {
	if isNoFromSelect(sql) {
		return typeCategory(left) == typeCategory(right)
	}
	return normalizeType(left) == normalizeType(right)
}

func rowsEqual(a, b [][]string, ordered bool) bool {
	if len(a) != len(b) {
		return false
	}
	as := encodeRows(a)
	bs := encodeRows(b)
	if ordered {
		for i := range as {
			if as[i] != bs[i] {
				return false
			}
		}
		return true
	}
	sort.Strings(as)
	sort.Strings(bs)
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

func renderReport(cases []Case, rw, dfSession, dfOnce *PhaseReport, diffSession, diffOnce, diffModes []DiffItem, guardObs, rewriteObs []Observation) string {
	mainCases := filterMainCases(cases)
	var b strings.Builder
	b.WriteString("# RisingWave vs Dataflow SQL 兼容性测试报告\n\n")
	b.WriteString(fmt.Sprintf("- 生成时间: %s\n", time.Now().Format(time.RFC3339)))
	b.WriteString(fmt.Sprintf("- 总测试用例数: **%d**（主对比 **%d**；守卫 **%d**；改写观察 **%d**）\n",
		len(cases), len(mainCases), len(guardObs), len(rewriteObs)))
	b.WriteString(fmt.Sprintf("- RisingWave 成功/失败: **%d** / **%d**\n", rw.Success, rw.Failed))
	b.WriteString(fmt.Sprintf("- Dataflow 会话模式（`USE` 后执行）成功/失败: **%d** / **%d**\n", dfSession.Success, dfSession.Failed))
	b.WriteString(fmt.Sprintf("- Dataflow 一次性模式（`USE name <stmt>`）成功/失败: **%d** / **%d**\n", dfOnce.Success, dfOnce.Failed))
	b.WriteString(fmt.Sprintf("- RisingWave vs 会话模式（主对比）完全一致/不一致: **%d** / **%d**\n", len(mainCases)-len(diffSession), len(diffSession)))
	b.WriteString(fmt.Sprintf("- RisingWave vs 一次性模式（主对比）完全一致/不一致: **%d** / **%d**\n", len(mainCases)-len(diffOnce), len(diffOnce)))
	b.WriteString(fmt.Sprintf("- 会话模式 vs 一次性模式（主对比）完全一致/不一致: **%d** / **%d**\n\n", len(mainCases)-len(diffModes), len(diffModes)))

	b.WriteString("## 测试说明\n\n")
	b.WriteString("- 三轮使用完全相同的 SQL 集；每轮前独立 `DROP TABLE IF EXISTS` 初始化。\n")
	b.WriteString("- 直连 RisingWave 库 `dev`（PostgreSQL 协议）；Dataflow 逻辑库 `rw`（`type=risingwave`）。\n")
	b.WriteString("- Dataflow **会话模式**：连接后 `USE rw`，再执行原始 stmt（PostgreSQL 方言原样转发）。\n")
	b.WriteString("- Dataflow **一次性模式**：会话先 `USE` 到**非** `rw` 的库（默认 `mysql`），每条语句写成 `USE rw <stmt>`；执行后校验 `DATABASE()` 仍为非目标库。\n")
	b.WriteString("- 有确定性 `ORDER BY` 的查询按序比较；无 `ORDER BY` 按多重集合比较。\n")
	b.WriteString("- 无 `FROM` 的 SELECT：字段类型按 string / integer / float 归类比较（`VARCHAR`/`TEXT`/`LONGTEXT` 等同；`INT`/`BIGINT` 等同；`FLOAT`/`DOUBLE`/`DECIMAL` 等同；跨类如 string vs integer 仍算不一致）。\n")
	b.WriteString("- 非 `USE name <stmt>` 的语句不允许指定库名：属设计约束，库名限定用例仅记现象、不计入缺陷。\n")
	b.WriteString("- 主对比用例均在 Dataflow 允许范围内；守卫边界单独记现象，不计入产品缺陷。\n")
	b.WriteString("- 两端同为语法错误（1064）时不比较错误文案。\n")
	b.WriteString("- 连接均关闭 TLS；密码仅通过命令行 flag 传入。\n")
	b.WriteString("- 写成功后脚手架短暂等待 RisingWave barrier；`FLUSH` 另作观察用例。\n")
	b.WriteString("- RisingWave 远端错误经 Dataflow 错误号统一为 1105（保留 SQLSTATE）；直连无 MySQL errno，对比时按 SQLSTATE 兼容。\n\n")

	b.WriteString("## 执行耗时统计\n\n")
	b.WriteString("| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |\n")
	b.WriteString("|---|---:|---:|---:|---:|\n")
	b.WriteString(fmt.Sprintf("| RisingWave 直连 | %.3f | %.3f | %d | %d |\n", rw.TotalMS, avg(rw), rw.Success, rw.Failed))
	b.WriteString(fmt.Sprintf("| Dataflow 会话 | %.3f | %.3f | %d | %d |\n", dfSession.TotalMS, avg(dfSession), dfSession.Success, dfSession.Failed))
	b.WriteString(fmt.Sprintf("| Dataflow 一次性 | %.3f | %.3f | %d | %d |\n\n", dfOnce.TotalMS, avg(dfOnce), dfOnce.Success, dfOnce.Failed))

	b.WriteString(renderDiffSummary("RisingWave vs Dataflow 会话模式（主对比）", diffSession))
	b.WriteString(renderDiffSummary("RisingWave vs Dataflow 一次性模式（主对比）", diffOnce))
	b.WriteString(renderDiffSummary("Dataflow 会话模式 vs 一次性模式", diffModes))

	b.WriteString("## 主要发现（相对 RisingWave，以会话模式为主）\n\n")
	b.WriteString(renderFindings(cases, diffSession, dfSession, guardObs, rewriteObs))
	b.WriteString("\n")
	if len(diffModes) == 0 {
		b.WriteString("**双路径一致性**：会话模式与 `USE name <stmt>` 一次性模式本轮结果完全一致。\n\n")
	} else {
		b.WriteString(fmt.Sprintf("**双路径差异**：会话模式与一次性模式有 **%d** 条不一致（详见下文「模式间差异明细」）；常见原因是无 `FROM` 的 `SELECT` 在会话模式走网关本地求值，而 `USE name <stmt>` 一律转发后端。\n\n", len(diffModes)))
	}

	b.WriteString(renderObservations("守卫边界现象（设计限制，不计入缺陷）", guardObs))
	b.WriteString(renderObservations("库名限定现象（非 USE name <stmt> 不允许指定库名，设计约束）", rewriteObs))
	b.WriteString(renderProbes("Dataflow 会话模式 — 事务钉住 USE 探针", dfSession.Probes))
	b.WriteString(renderProbes("Dataflow 一次性模式 — 事务钉住 USE 探针", dfOnce.Probes))

	b.WriteString("## 分类统计（RisingWave vs 会话模式，主对比）\n\n")
	b.WriteString(renderCategoryStats(mainCases, diffSession))
	b.WriteString("## 分类统计（RisingWave vs 一次性模式，主对比）\n\n")
	b.WriteString(renderCategoryStats(mainCases, diffOnce))
	b.WriteString("## 分类统计（会话 vs 一次性，主对比）\n\n")
	b.WriteString(renderCategoryStats(mainCases, diffModes))

	b.WriteString(renderCoverage(cases))

	b.WriteString(renderDiffDetails("RisingWave vs Dataflow 会话模式 — 不一致明细", "RisingWave", "Dataflow 会话", diffSession))
	b.WriteString(renderDiffDetails("RisingWave vs Dataflow 一次性模式 — 不一致明细", "RisingWave", "Dataflow 一次性", diffOnce))
	b.WriteString(renderDiffDetails("Dataflow 会话 vs 一次性 — 模式间差异明细", "会话模式", "一次性模式", diffModes))
	return b.String()
}

func renderObservations(title string, obs []Observation) string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("## %s\n\n", title))
	if len(obs) == 0 {
		b.WriteString("（无）\n\n")
		return b.String()
	}
	b.WriteString("| ID | RisingWave ok/err | Session ok/err | Once ok/err | 说明 |\n|---|---|---|---|---|\n")
	for _, o := range obs {
		b.WriteString(fmt.Sprintf("| `%s` | %v/%d | %v/%d | %v/%d | %s |\n",
			o.ID,
			o.RisingWave.OK, o.RisingWave.ErrorNumber,
			o.Session.OK, o.Session.ErrorNumber,
			o.Once.OK, o.Once.ErrorNumber,
			escapeMDCell(o.Note)))
	}
	b.WriteString("\n")
	return b.String()
}

func renderProbes(title string, probes []StmtResult) string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("## %s\n\n", title))
	if len(probes) == 0 {
		b.WriteString("（无探针；直连 RisingWave / 或未跑事务钉住探针）\n\n")
		return b.String()
	}
	for _, p := range probes {
		b.WriteString(fmt.Sprintf("- `%s`: ok=%v err=%d msg=%q sql=`%s`\n",
			p.ID, p.OK, p.ErrorNumber, p.ErrorMessage, p.SQL))
	}
	b.WriteString("\n")
	return b.String()
}

func renderDiffSummary(title string, diffs []DiffItem) string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("## 不一致原因汇总（%s）\n\n", title))
	reasonCnt := map[string]int{}
	onlyType := 0
	bothOKRowDiff := 0
	for _, d := range diffs {
		seen := map[string]bool{}
		tags := map[string]bool{}
		for _, x := range d.Diffs {
			if strings.HasPrefix(x, "  ") {
				continue
			}
			key := diffReasonKey(x)
			tags[key] = true
			if seen[key] {
				continue
			}
			seen[key] = true
			reasonCnt[key]++
		}
		if len(tags) == 1 && tags["字段类型不一致"] {
			onlyType++
		}
		if d.RisingWave.OK && d.Dataflow.OK && tags["结果集不一致"] {
			bothOKRowDiff++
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
	for _, x := range kvs {
		b.WriteString(fmt.Sprintf("| %s | %d |\n", x.k, x.v))
	}
	if len(kvs) == 0 {
		b.WriteString("| （无） | 0 |\n")
	}
	b.WriteString(fmt.Sprintf("\n- 仅字段类型元数据不一致（结果数据相同）: **%d**\n", onlyType))
	b.WriteString(fmt.Sprintf("- 两边都成功但结果数据不同: **%d**\n\n", bothOKRowDiff))
	return b.String()
}

func renderCategoryStats(cases []Case, diffs []DiffItem) string {
	var b strings.Builder
	b.WriteString("| 分类 | 用例数 | 一致 | 不一致 |\n")
	b.WriteString("|---|---:|---:|---:|\n")
	type catStat struct{ total, bad int }
	cats := map[string]*catStat{}
	order := []string{}
	diffSet := map[string]bool{}
	for _, d := range diffs {
		diffSet[d.ID] = true
	}
	for _, c := range cases {
		if _, ok := cats[c.Category]; !ok {
			cats[c.Category] = &catStat{}
			order = append(order, c.Category)
		}
		cats[c.Category].total++
		if diffSet[c.ID] {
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
		b.WriteString(fmt.Sprintf("### ❌ [%d] `%s` (%s)\n\n", i+1, d.ID, d.Category))
		b.WriteString("**原始 SQL**\n\n```sql\n")
		b.WriteString(d.SQL)
		b.WriteString("\n```\n\n")
		b.WriteString("**具体差异**\n\n")
		for _, x := range d.Diffs {
			b.WriteString(fmt.Sprintf("- %s\n", x))
		}
		b.WriteString(fmt.Sprintf("\n**%s 执行结果**\n\n", leftLabel))
		b.WriteString(formatResultMD(d.RisingWave))
		b.WriteString(fmt.Sprintf("\n**%s 执行结果**\n\n", rightLabel))
		b.WriteString(formatResultMD(d.Dataflow))
		b.WriteString("\n---\n\n")
	}
	return b.String()
}

// renderCoverage 生成「用例覆盖说明」：按分类汇总覆盖点，并列出全部用例清单。
func renderCoverage(cases []Case) string {
	var b strings.Builder
	b.WriteString("## 用例覆盖说明\n\n")
	b.WriteString("本套用例按分类覆盖的能力如下（不含 database 级管理语句）。\n\n")

	type cov struct {
		cat    string
		title  string
		points []string
	}
	catalog := []cov{
		{"DDL", "DDL / 元数据", []string{
			"CREATE TABLE / CREATE TABLE IF NOT EXISTS",
			"CREATE INDEX / CREATE UNIQUE INDEX / DROP INDEX",
			"ALTER TABLE：ADD/MODIFY/DROP COLUMN、ADD INDEX",
			"TRUNCATE TABLE、DROP TABLE",
			"SHOW TABLES、DESCRIBE、SHOW INDEX",
		}},
		{"DML", "DML", []string{
			"INSERT 多行 / 含 JSONB",
			"UPDATE / DELETE（均带 WHERE）",
			"INSERT ... SELECT",
			"子查询 DELETE（NOT IN SELECT）",
		}},
		{"SELECT", "SELECT", []string{
			"WHERE：比较、LIKE、IS NULL、BETWEEN、IN",
			"ORDER BY / LIMIT / OFFSET / DISTINCT",
			"无 FROM 字面量 SELECT、标量子查询",
			"投影含 CAST(JSON AS CHAR) 等",
		}},
		{"AGG", "聚合", []string{
			"COUNT / SUM / AVG / MIN / MAX",
			"GROUP BY、HAVING、ROUND(AVG(...))",
		}},
		{"JOIN", "JOIN / 子查询", []string{
			"INNER / LEFT / RIGHT JOIN",
			"IN (子查询)、相关子查询（SELECT 列表中的标量子查询）",
		}},
		{"TYPE", "数据类型", []string{
			"整数族、REAL/DOUBLE PRECISION、DECIMAL",
			"VARCHAR/TEXT/BYTEA、JSONB、DATE/TIMESTAMP、BOOLEAN、NULL",
			"JSONB ->>；无 FROM 与有 FROM 的 CAST 对照",
		}},
		{"TX", "事务（设计观察）", []string{
			"BEGIN / COMMIT / ROLLBACK（Dataflow 对 risingwave 设计返回 1064）",
		}},
		{"FLUSH", "FLUSH（设计观察）", []string{
			"RisingWave FLUSH；Dataflow 关键字白名单不含 FLUSH",
		}},
		{"PREPARE", "预处理", []string{
			"Prepare + Query（单/多参数）",
			"Prepare + Exec（UPDATE / INSERT）",
			"Prepare + DATE_FORMAT 绑定",
		}},
		{"ERROR", "边界 / 异常", []string{
			"唯一键冲突、NOT NULL、重复列、语法错误",
			"不存在的表/列、类型错误、空结果集、0 行 DML",
			"Dataflow 允许范围内的 LIMIT / WHERE 边界成功路径",
		}},
		{"FUNC", "函数 / 表达式", []string{
			"UPPER / LENGTH / COALESCE / CASE / CONCAT",
			"CAST；无 FROM 与有 FROM 对照",
		}},
		{"REWRITE", "库名限定（设计观察）", []string{
			"非 USE name <stmt> 不允许指定库名（设计约束，不计入缺陷）",
			"跨逻辑库名限定的拒绝现象记录",
		}},
		{"GUARD", "转发守卫边界", []string{
			"无 LIMIT 的 SELECT",
			"超大 LIMIT / OFFSET",
			"无 WHERE 的 UPDATE / DELETE",
		}},
	}

	b.WriteString("### 覆盖能力总览\n\n")
	present := map[string]bool{}
	for _, c := range cases {
		present[c.Category] = true
	}
	for _, item := range catalog {
		if !present[item.cat] {
			continue
		}
		b.WriteString(fmt.Sprintf("**%s**（`%s`）\n\n", item.title, item.cat))
		for _, p := range item.points {
			b.WriteString(fmt.Sprintf("- %s\n", p))
		}
		b.WriteString("\n")
	}

	b.WriteString("### 用例清单\n\n")
	b.WriteString("| ID | 分类 | 说明 |\n|---|---|---|\n")
	for _, c := range cases {
		b.WriteString(fmt.Sprintf("| `%s` | %s | %s |\n", c.ID, c.Category, caseSummary(c)))
	}
	b.WriteString("\n")
	return b.String()
}

func caseSummary(c Case) string {
	if strings.TrimSpace(c.Note) != "" {
		return escapeMDCell(c.Note)
	}
	sql := strings.Join(strings.Fields(c.SQL), " ")
	if len(sql) > 100 {
		sql = sql[:97] + "..."
	}
	return escapeMDCell(sql)
}

func escapeMDCell(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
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
		b.WriteString(fmt.Sprintf("error_message=%s\n", r.ErrorMessage))
	} else {
		b.WriteString(fmt.Sprintf("rows_affected=%d last_insert_id=%d\n", r.RowsAffected, r.LastInsertID))
		if len(r.Columns) > 0 {
			names := make([]string, len(r.Columns))
			types := make([]string, len(r.Columns))
			for i, c := range r.Columns {
				names[i] = c.Name
				types[i] = c.Database
			}
			b.WriteString(fmt.Sprintf("columns=%v\n", names))
			b.WriteString(fmt.Sprintf("types=%v\n", types))
			b.WriteString(fmt.Sprintf("rows(%d)=%s\n", len(r.Rows), compactRows(r.Rows)))
		}
	}
	b.WriteString("```\n")
	return b.String()
}
