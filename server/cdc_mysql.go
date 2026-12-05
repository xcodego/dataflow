package server

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// runMySQLCDC 从 MySQL binlog（ROW）增量同步到 Kafka。
// 只处理源逻辑库 database 选项指定的库；其它库的 TableMap/Rows 在解码阶段跳过。
// 位点格式：file:pos。空位点时从当前 MASTER/BINARY LOG STATUS 开始（不含历史）。
// 返回值 checkpoint 是已成功写出后的位点，由调用方在 Kafka flush 后再落盘。
func runMySQLCDC(ctx context.Context, stopping <-chan struct{}, cfg app.CDCConfig, src app.DBConfig, w *kafka.Writer) (string, error) {
	schema := strings.TrimSpace(src.Database)
	if schema == "" {
		return "", fmt.Errorf("mysql source %s has empty database", cfg.SrcDB)
	}
	pos, err := mysqlStartPos(ctx, cfg)
	if err != nil {
		return "", err
	}
	tlsCfg, err := src.TLSConfig()
	if err != nil {
		return "", err
	}
	syncer := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID:        cdcServerID(cfg.Name),
		Flavor:          "mysql",
		Host:            src.Host,
		Port:            uint16(src.Port),
		User:            src.User,
		Password:        src.Password,
		TLSConfig:       tlsCfg,
		HeartbeatPeriod: 30 * time.Second,
		ReadTimeout:     90 * time.Second,
		UseDecimal:      true,
		ParseTime:       true,
		// 只解码目标库的行事件，其它库只读 header 后跳过，避免无谓解析与写出。
		RowsEventDecodeFunc: func(event *replication.RowsEvent, data []byte) error {
			pos, err := event.DecodeHeader(data)
			if err != nil {
				return err
			}
			if event.Table == nil || !mysqlSchemaMatch(event.Table.Schema, schema) {
				return nil
			}
			return event.DecodeData(pos, data)
		},
	})
	defer syncer.Close()

	streamer, err := syncer.StartSync(pos)
	if err != nil {
		return "", fmt.Errorf("start binlog sync: %w", err)
	}
	app.Logger.Info("cdc mysql binlog started",
		zap.String("name", cfg.Name), zap.String("src", cfg.SrcDB), zap.String("schema", schema),
		zap.String("file", pos.Name), zap.Uint32("pos", pos.Pos), zap.String("topic", cfg.Topic))

	colCache := map[string][]string{} // schema.table -> columns
	sqlDB := app.GetDatabase(cfg.SrcDB)
	curFile := pos.Name
	var lastSave time.Time
	var lastPos mysql.Position
	checkpointOf := func() string {
		if lastPos.Name == "" {
			return ""
		}
		return formatMySQLCheckpoint(lastPos)
	}

	for {
		if cdcShouldStop(ctx, stopping) {
			return checkpointOf(), nil
		}
		evCtx, evCancel := cdcEventWait(ctx, stopping)
		ev, err := streamer.GetEvent(evCtx)
		evCancel()
		if err != nil {
			if cdcShouldStop(ctx, stopping) {
				return checkpointOf(), nil
			}
			return checkpointOf(), err
		}
		switch e := ev.Event.(type) {
		case *replication.RotateEvent:
			curFile = string(e.NextLogName)
			lastPos = mysql.Position{Name: curFile, Pos: uint32(e.Position)}
		case *replication.RowsEvent:
			tm := e.Table
			if tm == nil || !mysqlSchemaMatch(tm.Schema, schema) {
				continue
			}
			// 未 DecodeData 的其它库事件 Rows 为空，再兜底一次。
			if len(e.Rows) == 0 {
				continue
			}
			cols := mysqlColumnNames(context.WithoutCancel(ctx), sqlDB, tm, colCache)
			if err := publishMySQLRows(ctx, w, cfg.KeyTemplate, tm, cols, e, ev.Header.EventType, ev.Header.Timestamp); err != nil {
				return checkpointOf(), err
			}
			lastPos = mysql.Position{Name: curFile, Pos: ev.Header.LogPos}
		default:
			if ev.Header.LogPos > 0 && curFile != "" {
				lastPos = mysql.Position{Name: curFile, Pos: ev.Header.LogPos}
			}
		}
		if lastPos.Name != "" && (lastSave.IsZero() || time.Since(lastSave) >= 2*time.Second) {
			saveCheckpointFlush(cfg.Name, formatMySQLCheckpoint(lastPos))
			lastSave = time.Now()
		}
	}
}

// mysqlSchemaMatch 判断 binlog 中的 schema 是否为 CDC 指定库（不区分大小写，兼容 lower_case_table_names）。
func mysqlSchemaMatch(schema []byte, want string) bool {
	return strings.EqualFold(string(schema), want)
}

func mysqlStartPos(ctx context.Context, cfg app.CDCConfig) (mysql.Position, error) {
	if cfg.Checkpoint != "" {
		return parseMySQLCheckpoint(cfg.Checkpoint)
	}
	db := app.GetDatabase(cfg.SrcDB)
	if db == nil || db.SQL == nil {
		return mysql.Position{}, fmt.Errorf("mysql source %s not connected", cfg.SrcDB)
	}
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pos, err := queryBinlogPos(qctx, db.SQL)
	if err != nil {
		return mysql.Position{}, err
	}
	saveCheckpointFlush(cfg.Name, formatMySQLCheckpoint(pos))
	return pos, nil
}

func queryBinlogPos(ctx context.Context, db *sql.DB) (mysql.Position, error) {
	var lastErr error
	for _, q := range []string{"SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"} {
		pos, err := scanBinlogPos(ctx, db, q)
		if err == nil {
			return pos, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("show master/binary log status failed")
	}
	return mysql.Position{}, lastErr
}

func scanBinlogPos(ctx context.Context, db *sql.DB, q string) (mysql.Position, error) {
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return mysql.Position{}, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return mysql.Position{}, err
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return mysql.Position{}, err
		}
		return mysql.Position{}, fmt.Errorf("empty result from %s", q)
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return mysql.Position{}, err
	}
	file := anyString(vals[0])
	pos := anyUint32(vals[1])
	if file == "" {
		return mysql.Position{}, fmt.Errorf("empty binlog file from %s", q)
	}
	return mysql.Position{Name: file, Pos: pos}, nil
}

func anyString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		if v == nil {
			return ""
		}
		return fmt.Sprint(v)
	}
}

func anyUint32(v any) uint32 {
	switch x := v.(type) {
	case int64:
		return uint32(x)
	case uint64:
		return uint32(x)
	case int32:
		return uint32(x)
	case []byte:
		n, _ := strconv.ParseUint(string(x), 10, 32)
		return uint32(n)
	case string:
		n, _ := strconv.ParseUint(x, 10, 32)
		return uint32(n)
	default:
		return 0
	}
}

func formatMySQLCheckpoint(p mysql.Position) string {
	return p.Name + ":" + strconv.FormatUint(uint64(p.Pos), 10)
}

func parseMySQLCheckpoint(s string) (mysql.Position, error) {
	i := strings.LastIndexByte(s, ':')
	if i <= 0 {
		return mysql.Position{}, fmt.Errorf("invalid mysql checkpoint %q", s)
	}
	pos, err := strconv.ParseUint(s[i+1:], 10, 32)
	if err != nil {
		return mysql.Position{}, fmt.Errorf("invalid mysql checkpoint %q: %w", s, err)
	}
	return mysql.Position{Name: s[:i], Pos: uint32(pos)}, nil
}

func mysqlColumnNames(ctx context.Context, db *app.Database, tm *replication.TableMapEvent, cache map[string][]string) []string {
	if tm.ColumnName != nil && len(tm.ColumnName) > 0 {
		out := make([]string, len(tm.ColumnName))
		ok := true
		for i, n := range tm.ColumnName {
			if len(n) == 0 {
				ok = false
				break
			}
			out[i] = string(n)
		}
		if ok {
			return out
		}
	}
	schema, table := string(tm.Schema), string(tm.Table)
	key := strings.ToLower(schema + "." + table)
	if cols, ok := cache[key]; ok {
		return cols
	}
	if db == nil || db.SQL == nil {
		return nil
	}
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := db.SQL.QueryContext(qctx,
		`SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`,
		schema, table)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil
		}
		cols = append(cols, name)
	}
	if err := rows.Err(); err != nil || len(cols) == 0 {
		return nil
	}
	cache[key] = cols
	return cols
}

func publishMySQLRows(ctx context.Context, w *kafka.Writer, keyTmpl string, tm *replication.TableMapEvent, cols []string, e *replication.RowsEvent, evType replication.EventType, ts uint32) error {
	table := string(tm.Table)
	tsMS := int64(ts) * 1000
	n := len(e.Rows)
	switch evType {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		for _, row := range e.Rows {
			after := rowToMap(cols, row)
			ev := cdcEvent{Op: "c", Table: table, TS: tsMS, After: after}
			if err := publishCDCEvent(ctx, w, renderCDCKey(keyTmpl, table, nil, after), ev); err != nil {
				return err
			}
		}
	case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		for _, row := range e.Rows {
			before := rowToMap(cols, row)
			ev := cdcEvent{Op: "d", Table: table, TS: tsMS, Before: before}
			if err := publishCDCEvent(ctx, w, renderCDCKey(keyTmpl, table, before, nil), ev); err != nil {
				return err
			}
		}
	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2:
		for i := 0; i+1 < n; i += 2 {
			before := rowToMap(cols, e.Rows[i])
			after := rowToMap(cols, e.Rows[i+1])
			ev := cdcEvent{Op: "u", Table: table, TS: tsMS, Before: before, After: after}
			if err := publishCDCEvent(ctx, w, renderCDCKey(keyTmpl, table, before, after), ev); err != nil {
				return err
			}
		}
	}
	return nil
}

func rowToMap(cols []string, row []any) map[string]any {
	m := make(map[string]any, len(row))
	for i, v := range row {
		name := "col" + strconv.Itoa(i)
		if i < len(cols) && cols[i] != "" {
			name = cols[i]
		}
		m[name] = normalizeCDCValue(v)
	}
	return m
}

func normalizeCDCValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return string(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil
		}
		return float64(x)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return x
	default:
		return v
	}
}
