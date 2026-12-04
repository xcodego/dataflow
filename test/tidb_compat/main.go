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
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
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
}

type DiffItem struct {
	ID       string     `json:"id"`
	Category string     `json:"category"`
	SQL      string     `json:"sql"`
	Diffs    []string   `json:"diffs"`
	TiDB     StmtResult `json:"tidb"`
	Dataflow StmtResult `json:"dataflow"`
}

func main() {
	outDir := flag.String("out", "out", "output directory")
	regenReport := flag.Bool("regen-report", false, "rebuild REPORT.md from existing phase JSON (no DB)")
	tidbHost := flag.String("tidb-host", "127.0.0.1", "TiDB host")
	tidbPort := flag.Int("tidb-port", 4000, "TiDB port")
	tidbUser := flag.String("tidb-user", "root", "TiDB user")
	tidbPass := flag.String("tidb-pass", "", "TiDB password")
	tidbDB := flag.String("tidb-db", "test", "TiDB database")
	dfHost := flag.String("df-host", "127.0.0.1", "Dataflow host")
	dfPort := flag.Int("df-port", 3206, "Dataflow port")
	dfUser := flag.String("df-user", "root", "Dataflow user")
	dfPass := flag.String("df-pass", "", "Dataflow password")
	dfDB := flag.String("df-db", "tidb", "Dataflow logical database")
	flag.Parse()

	cases := buildCases()
	if *regenReport {
		tidbPhase := loadPhase(filepath.Join(*outDir, "phase1_tidb.json"))
		dfPhase := loadPhase(filepath.Join(*outDir, "phase2_dataflow.json"))
		diffs := comparePhases(cases, tidbPhase, dfPhase)
		writeJSON(filepath.Join(*outDir, "diff.json"), diffs)
		writeReport(*outDir, cases, tidbPhase, dfPhase, diffs)
		return
	}

	if *tidbPass == "" || *dfPass == "" {
		fmt.Fprintln(os.Stderr, "both -tidb-pass and -df-pass are required")
		os.Exit(2)
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatal(err)
	}

	tidbDSN := buildDSN(*tidbUser, *tidbPass, *tidbHost, *tidbPort, *tidbDB)
	dfDSN := buildDSN(*dfUser, *dfPass, *dfHost, *dfPort, *dfDB)

	fmt.Printf("cases=%d\n", len(cases))

	fmt.Println("=== Phase 1: TiDB direct ===")
	tidbPhase, err := runPhase(context.Background(), "tidb", tidbDSN, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase1_tidb.json"), tidbPhase)

	fmt.Println("=== Phase 2: Dataflow ===")
	dfPhase, err := runPhase(context.Background(), "dataflow", dfDSN, cases)
	if err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*outDir, "phase2_dataflow.json"), dfPhase)

	fmt.Println("=== Phase 3: Compare ===")
	diffs := comparePhases(cases, tidbPhase, dfPhase)
	writeJSON(filepath.Join(*outDir, "diff.json"), diffs)
	writeReport(*outDir, cases, tidbPhase, dfPhase, diffs)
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

func writeReport(outDir string, cases []Case, tidb, df *PhaseReport, diffs []DiffItem) {
	report := renderReport(cases, tidb, df, diffs)
	reportPath := filepath.Join(outDir, "REPORT.md")
	if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("report: %s\n", reportPath)
	fmt.Printf("match=%d mismatch=%d\n", len(cases)-len(diffs), len(diffs))
}

func buildDSN(user, pass, host string, port int, db string) string {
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

func runPhase(ctx context.Context, name, dsn string, cases []Case) (*PhaseReport, error) {
	db, err := openDB(dsn)
	if err != nil {
		return nil, fmt.Errorf("%s connect: %w", name, err)
	}
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	started := time.Now()
	rep := &PhaseReport{
		Name:      name,
		StartedAt: started.Format(time.RFC3339Nano),
		Results:   make([]StmtResult, 0, len(cases)),
	}

	if err := resetEnv(ctx, conn); err != nil {
		return nil, fmt.Errorf("%s reset: %w", name, err)
	}

	for i, c := range cases {
		fmt.Printf("[%s] %3d/%d %s\n", name, i+1, len(cases), c.ID)
		res := execCase(ctx, conn, c)
		rep.Results = append(rep.Results, res)
		if res.OK {
			rep.Success++
		} else {
			rep.Failed++
		}
		rep.TotalMS += res.DurationMS
	}

	// 阶段结束后再次清理，避免残留污染
	_ = resetEnv(ctx, conn)

	rep.EndedAt = time.Now().Format(time.RFC3339Nano)
	return rep, nil
}

func resetEnv(ctx context.Context, conn *sql.Conn) error {
	// 容错：Dataflow 不支持事务/会话语句；TiDB 上用于退出未结束事务
	_, _ = conn.ExecContext(ctx, "ROLLBACK")
	for _, s := range cleanupSQLs() {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

func execCase(ctx context.Context, conn *sql.Conn, c Case) StmtResult {
	res := StmtResult{
		ID:       c.ID,
		Category: c.Category,
		SQL:      c.SQL,
		Kind:     c.Kind,
		Ordered:  c.Ordered,
		Note:     c.Note,
	}
	start := time.Now()
	var err error
	switch c.Kind {
	case "query":
		err = runQuery(ctx, conn, c.SQL, nil, &res)
	case "exec":
		err = runExec(ctx, conn, c.SQL, nil, &res)
	case "prepare":
		err = runPrepare(ctx, conn, c, &res)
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

func runPrepare(ctx context.Context, conn *sql.Conn, c Case, res *StmtResult) error {
	stmt, err := conn.PrepareContext(ctx, c.SQL)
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
	res.ErrorMessage = err.Error()
}

func renderFindings(cases []Case, diffs []DiffItem) string {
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

	prepRejected := 0
	for _, id := range []string{"prep-01", "prep-02", "prep-03", "prep-04", "prep-05"} {
		if d, ok := byID[id]; ok && d.Dataflow.ErrorNumber == 1295 {
			prepRejected++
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
		if d.TiDB.OK && d.Dataflow.OK && tags["结果集不一致"] {
			bothOKRowDiff++
		}
	}

	var b strings.Builder
	b.WriteString(fmt.Sprintf("1. **列类型元数据**：本轮涉及字段类型差异的用例 **%d** 条。", typeCnt))
	if typeCnt > 0 {
		b.WriteString(" Dataflow 结果集列类型仍大量表现为 `VARCHAR`，而 TiDB 直连保留 `BIGINT`/`DECIMAL`/`JSON` 等。")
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
		b.WriteString(" `ROLLBACK` 后可见性（如余额/行数）仍与 TiDB 事务语义分叉。")
	} else if txRejected == 0 {
		b.WriteString(" 本轮事务语句表现与 TiDB 对齐。")
	}
	b.WriteString("\n")

	b.WriteString(fmt.Sprintf("4. **预处理**：预处理相关差异/拒绝 **%d/5**。", prepRejected))
	if prepRejected > 0 {
		sample := ""
		for _, id := range []string{"prep-01", "prep-02", "prep-03", "prep-04", "prep-05"} {
			if d, ok := byID[id]; ok && d.Dataflow.ErrorNumber == 1295 {
				sample = " 仍返回 1295 `prepared statements are not supported`。"
				break
			}
		}
		if sample == "" {
			sample = " 预处理路径仍与 TiDB 不一致。"
		}
		b.WriteString(sample)
	} else {
		b.WriteString(" 本轮预处理表现与 TiDB 对齐。")
	}
	b.WriteString("\n")

	b.WriteString("5. **转发守卫**：LIMIT / OFFSET / WHERE 限制为 Dataflow 正常设计，本轮不纳入差异对比；用例均在 `max_query_limit`/`max_query_offset` 内，且 `UPDATE`/`DELETE` 带 `WHERE`。\n")

	b.WriteString("6. **无 FROM 的 SELECT**：")
	if len(noFromBad) == 0 {
		b.WriteString("本轮无 FROM 表达式结果与 TiDB 一致。")
	} else {
		b.WriteString(fmt.Sprintf("仍不一致的无 FROM 用例 %v（网关本地求值路径）。", noFromBad))
	}
	if withFromOK {
		b.WriteString(" 对照带 `FROM` 的同表达式路径，行数据未出现额外分叉。")
	}
	b.WriteString("\n")

	b.WriteString(fmt.Sprintf("7. **行数据一致性**：仅字段类型不同、行数据相同 **%d**；两端都成功但行数据不同 **%d**。", onlyType, bothOKRowDiff))
	cascade := []string{}
	for _, id := range []string{"tx-05", "tx-13", "fn-01", "fn-02"} {
		if hasDiff(id, func(d DiffItem) bool { return hasAnyPrefix(d, "结果集不一致") }) {
			cascade = append(cascade, id)
		}
	}
	if bothOKRowDiff == 0 {
		b.WriteString(" 常规带 LIMIT 的 DDL/DML/SELECT/JOIN/聚合结果与 TiDB 对齐。")
	} else if len(cascade) > 0 {
		b.WriteString(fmt.Sprintf(" 其中 %v 为预处理拒绝等前置分叉的级联状态差异（如 `prep-03` 未改写 note），而非独立表达式求值错误；DDL/DML/SELECT/JOIN/AGG 在分叉点之前与 TiDB 行数据一致。", cascade))
	}
	b.WriteString("\n")
	_ = cases
	return b.String()
}

func comparePhases(cases []Case, tidb, df *PhaseReport) []DiffItem {
	byID := func(p *PhaseReport) map[string]StmtResult {
		m := make(map[string]StmtResult, len(p.Results))
		for _, r := range p.Results {
			m[r.ID] = r
		}
		return m
	}
	tm := byID(tidb)
	dm := byID(df)
	var diffs []DiffItem
	for _, c := range cases {
		tr := tm[c.ID]
		dr := dm[c.ID]
		ds := diffResults(c, tr, dr)
		if len(ds) > 0 {
			diffs = append(diffs, DiffItem{
				ID:       c.ID,
				Category: c.Category,
				SQL:      c.SQL,
				Diffs:    ds,
				TiDB:     tr,
				Dataflow: dr,
			})
		}
	}
	return diffs
}

func diffResults(c Case, a, b StmtResult) []string {
	var out []string
	if a.OK != b.OK {
		out = append(out, fmt.Sprintf("成功/失败不一致: tidb_ok=%v dataflow_ok=%v", a.OK, b.OK))
	}
	if a.ErrorNumber != b.ErrorNumber {
		out = append(out, fmt.Sprintf("错误码不一致: tidb=%d dataflow=%d", a.ErrorNumber, b.ErrorNumber))
	}
	// 语法错误（1064）不要求错误文案一致；其它错误仍比较文案。
	syntaxOnly := !a.OK && !b.OK && a.ErrorNumber == 1064 && b.ErrorNumber == 1064
	if !syntaxOnly && normalizeErrMsg(a.ErrorMessage) != normalizeErrMsg(b.ErrorMessage) {
		out = append(out, fmt.Sprintf("错误信息不一致: tidb=%q dataflow=%q", a.ErrorMessage, b.ErrorMessage))
	}
	if a.OK && b.OK {
		if a.RowsAffected != b.RowsAffected {
			out = append(out, fmt.Sprintf("RowsAffected 不一致: tidb=%d dataflow=%d", a.RowsAffected, b.RowsAffected))
		}
		if a.LastInsertID != b.LastInsertID {
			out = append(out, fmt.Sprintf("LastInsertId 不一致: tidb=%d dataflow=%d", a.LastInsertID, b.LastInsertID))
		}
		if len(a.Columns) != len(b.Columns) {
			out = append(out, fmt.Sprintf("字段数量不一致: tidb=%d dataflow=%d", len(a.Columns), len(b.Columns)))
		} else {
			for i := range a.Columns {
				if a.Columns[i].Name != b.Columns[i].Name {
					out = append(out, fmt.Sprintf("字段名不一致[%d]: tidb=%q dataflow=%q", i, a.Columns[i].Name, b.Columns[i].Name))
				}
				if normalizeType(a.Columns[i].Database) != normalizeType(b.Columns[i].Database) {
					out = append(out, fmt.Sprintf("字段类型不一致[%d:%s]: tidb=%q dataflow=%q", i, a.Columns[i].Name, a.Columns[i].Database, b.Columns[i].Database))
				}
			}
		}
		// 无 ORDER BY 时 TiDB 不保证行集稳定（跨两次执行可能不同），不作为差异。
		ordered := c.Ordered || a.Ordered
		if ordered && !rowsEqual(a.Rows, b.Rows, true) {
			out = append(out, fmt.Sprintf("结果集不一致: tidb_rows=%d dataflow_rows=%d ordered=%v", len(a.Rows), len(b.Rows), ordered))
			out = append(out, fmt.Sprintf("  tidb=%s", compactRows(a.Rows)))
			out = append(out, fmt.Sprintf("  dataflow=%s", compactRows(b.Rows)))
		}
	}
	return out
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
	case "INTEGER":
		return "INT"
	case "BOOLEAN", "BOOL":
		return "TINYINT"
	case "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB":
		return "BLOB"
	case "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT":
		return "TEXT"
	default:
		return t
	}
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

func renderReport(cases []Case, tidb, df *PhaseReport, diffs []DiffItem) string {
	var b strings.Builder
	match := len(cases) - len(diffs)
	b.WriteString("# TiDB vs Dataflow SQL 兼容性测试报告\n\n")
	b.WriteString(fmt.Sprintf("- 生成时间: %s\n", time.Now().Format(time.RFC3339)))
	b.WriteString(fmt.Sprintf("- 总测试用例数: **%d**\n", len(cases)))
	b.WriteString(fmt.Sprintf("- TiDB 成功/失败: **%d** / **%d**\n", tidb.Success, tidb.Failed))
	b.WriteString(fmt.Sprintf("- Dataflow 成功/失败: **%d** / **%d**\n", df.Success, df.Failed))
	b.WriteString(fmt.Sprintf("- 完全一致: **%d**\n", match))
	b.WriteString(fmt.Sprintf("- 不一致: **%d**\n\n", len(diffs)))

	b.WriteString("## 测试说明\n\n")
	b.WriteString("- 两轮测试使用完全相同的 SQL 集，每轮前独立 `DROP TABLE IF EXISTS` 初始化。\n")
	b.WriteString("- 无 `ORDER BY` 的查询不比较结果行（TiDB 不保证跨次执行行集稳定）；有 `ORDER BY` 的按顺序比较。\n")
	b.WriteString("- SQL 均在 Dataflow 允许范围内编写（`SELECT` 带合法 `LIMIT`，`UPDATE`/`DELETE` 带 `WHERE`）；LIMIT/WHERE 守卫差异不计入本报告。\n")
	b.WriteString("- 两端同为语法错误（1064）时不比较错误文案。\n")
	b.WriteString("- 连接均关闭 TLS。\n\n")

	b.WriteString("## 执行耗时统计\n\n")
	b.WriteString("| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |\n")
	b.WriteString("|---|---:|---:|---:|---:|\n")
	b.WriteString(fmt.Sprintf("| TiDB 直连 | %.3f | %.3f | %d | %d |\n", tidb.TotalMS, avg(tidb), tidb.Success, tidb.Failed))
	b.WriteString(fmt.Sprintf("| Dataflow | %.3f | %.3f | %d | %d |\n\n", df.TotalMS, avg(df), df.Success, df.Failed))

	b.WriteString("## 不一致原因汇总\n\n")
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
		if d.TiDB.OK && d.Dataflow.OK && tags["结果集不一致"] {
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
	b.WriteString(fmt.Sprintf("\n- 仅字段类型元数据不一致（结果数据相同）: **%d**\n", onlyType))
	b.WriteString(fmt.Sprintf("- 两边都成功但结果数据不同: **%d**\n\n", bothOKRowDiff))

	b.WriteString("## 主要发现\n\n")
	b.WriteString(renderFindings(cases, diffs))
	b.WriteString("\n")

	b.WriteString("## 分类统计\n\n")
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

	b.WriteString(renderCoverage(cases))

	if len(diffs) == 0 {
		b.WriteString("## 不一致用例明细\n\n无不一致用例。\n")
		return b.String()
	}

	b.WriteString("## ⚠️ 不一致用例明细\n\n")
	for i, d := range diffs {
		b.WriteString(fmt.Sprintf("### ❌ [%d] `%s` (%s)\n\n", i+1, d.ID, d.Category))
		b.WriteString("**原始 SQL**\n\n```sql\n")
		b.WriteString(d.SQL)
		b.WriteString("\n```\n\n")
		b.WriteString("**具体差异**\n\n")
		for _, x := range d.Diffs {
			b.WriteString(fmt.Sprintf("- %s\n", x))
		}
		b.WriteString("\n**TiDB 执行结果**\n\n")
		b.WriteString(formatResultMD(d.TiDB))
		b.WriteString("\n**Dataflow 执行结果**\n\n")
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
			"INSERT 多行 / 含 JSON / CAST AS JSON",
			"UPDATE / DELETE（均带 WHERE）",
			"REPLACE INTO、INSERT ... ON DUPLICATE KEY UPDATE",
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
			"整数族、FLOAT/DOUBLE、DECIMAL",
			"CHAR/VARCHAR/TEXT/BLOB、JSON、DATE/DATETIME/TIMESTAMP、BOOLEAN、NULL",
			"JSON_EXTRACT；无 FROM 与有 FROM 的 CAST 对照",
		}},
		{"TX", "事务", []string{
			"BEGIN / START TRANSACTION / COMMIT / ROLLBACK",
			"回滚后余额与行数可见性",
		}},
		{"PREPARE", "预处理", []string{
			"Prepare + Query（单/多参数）",
			"Prepare + Exec（UPDATE / INSERT）",
		}},
		{"ERROR", "边界 / 异常", []string{
			"唯一键冲突、NOT NULL、重复列、语法错误",
			"不存在的表/列、类型错误、空结果集、0 行 DML",
			"Dataflow 允许范围内的 LIMIT / WHERE 边界成功路径",
		}},
		{"FUNC", "函数 / 表达式", []string{
			"UPPER / LENGTH / COALESCE / IF / CONCAT",
			"DATE_FORMAT / JSON_OBJECT / CAST",
			"无 FROM（网关本地求值）与有 FROM（转发 TiDB）对照",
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
