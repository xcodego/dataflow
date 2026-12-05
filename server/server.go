package server

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dataflow/app"

	"go.uber.org/zap"
)

const (
	handshakeTimeout = 10 * time.Second
	idleTimeout      = 8 * time.Hour
	writeTimeout     = 30 * time.Second
	maxPacketSize    = 64 << 20

	statusInTrans    = 0x0001
	statusAutocommit = 0x0002
	charsetUTF8MB4   = 45
	charsetBinary    = 63

	comQuit = 0x01

	// MySQL 列类型码（ColumnDefinition41.type）
	mysqlTypeTiny       byte = 0x01
	mysqlTypeShort      byte = 0x02
	mysqlTypeLong       byte = 0x03
	mysqlTypeFloat      byte = 0x04
	mysqlTypeDouble     byte = 0x05
	mysqlTypeNull       byte = 0x06
	mysqlTypeTimestamp  byte = 0x07
	mysqlTypeLongLong   byte = 0x08
	mysqlTypeInt24      byte = 0x09
	mysqlTypeDate       byte = 0x0a
	mysqlTypeTime       byte = 0x0b
	mysqlTypeDateTime   byte = 0x0c
	mysqlTypeYear       byte = 0x0d
	mysqlTypeBit        byte = 0x10
	mysqlTypeJSON       byte = 0xf5
	mysqlTypeNewDecimal byte = 0xf6
	mysqlTypeTinyBlob   byte = 0xf9
	mysqlTypeMediumBlob byte = 0xfa
	mysqlTypeLongBlob   byte = 0xfb
	mysqlTypeBlob       byte = 0xfc
	mysqlTypeVarString  byte = 0xfd
	mysqlTypeString     byte = 0xfe
	mysqlTypeGeometry   byte = 0xff

	flagNotNull  uint16 = 1 << 0
	flagBlob     uint16 = 1 << 4
	flagUnsigned uint16 = 1 << 5
	flagBinary   uint16 = 1 << 7
	flagEnum     uint16 = 1 << 8
	flagSet      uint16 = 1 << 11
)

var (
	srvCancel context.CancelFunc
	listener  net.Listener
	wg        sync.WaitGroup
	connsMu   sync.Mutex
	conns     = map[net.Conn]struct{}{}
	byID      = map[uint32]*conn{}
	nextID    atomic.Uint32
)

var errPacketTooLarge = errors.New("packet too large")

// Run 按 app.Config.Port 启动 MySQL 协议服务，不阻塞。
func Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)

	if err := initAuthKey(); err != nil {
		cancel()
		return err
	}
	if err := loadAuditSwitch(ctx); err != nil {
		cancel()
		return err
	}
	if err := loadSQLLimits(ctx); err != nil {
		cancel()
		return err
	}

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", app.Config.Port))
	if err != nil {
		cancel()
		return fmt.Errorf("listen on port %d: %w", app.Config.Port, err)
	}
	listener = ln
	srvCancel = cancel
	startCDCRuntime(ctx)

	wg.Add(1)
	go acceptLoop(ctx, ln)
	app.Logger.Info("mysql server listening", zap.Int("port", app.Config.Port))
	return nil
}

// Stop 停止监听、关闭所有连接并等待处理协程退出。
func Stop() {
	if srvCancel == nil {
		return
	}
	stopCDCRuntime()
	srvCancel()
	if err := listener.Close(); err != nil {
		app.Logger.Warn("close listener", zap.Error(err))
	}
	connsMu.Lock()
	for nc := range conns {
		nc.Close()
	}
	connsMu.Unlock()
	wg.Wait()
	srvCancel = nil
	app.Logger.Info("mysql server stopped")
}

func acceptLoop(ctx context.Context, ln net.Listener) {
	defer wg.Done()
	for {
		nc, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			app.Logger.Warn("accept connection", zap.Error(err))
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		// cancel 先于 Stop 清理连接，这里加锁检查可保证不会漏关新连接
		connsMu.Lock()
		if ctx.Err() != nil {
			connsMu.Unlock()
			nc.Close()
			return
		}
		conns[nc] = struct{}{}
		connsMu.Unlock()
		wg.Add(1)
		if app.AntPool == nil {
			go serve(ctx, nc)
			continue
		}
		err = app.AntPool.Submit(func() { serve(ctx, nc) })
		if err != nil {
			wg.Done()
			connsMu.Lock()
			delete(conns, nc)
			connsMu.Unlock()
			nc.Close()
			app.Logger.Warn("ant pool full, reject connection", zap.Error(err))
		}
	}
}

type conn struct {
	nc       net.Conn
	r        *bufio.Reader
	w        *bufio.Writer
	seq      uint8
	id       uint32
	host     string
	user     string // 登录账号
	userHost string // 命中的 users.host
	db       string
	vars     map[string]string // 会话级变量覆盖
	// mysql 事务：BEGIN 后钉住一条后端连接，直到 COMMIT/ROLLBACK 或断开。
	sqlConn   *sql.Conn
	sqlConnDB string // 钉住连接所属的网关库名（小写）
	inTrans   bool
	// 预处理（会话内模拟）：COM_STMT_* 绑参插值后再走文本转发。
	stmts        map[uint32]*prepStmt
	nextStmtID   uint32
	binaryResult bool // COM_STMT_EXECUTE 期间结果集改写二进制行
	// 当前命令的取消函数，供 KILL 打断正在执行的查询。
	cancelMu    sync.Mutex
	queryCancel context.CancelFunc
	// 入站包缓冲：连接内复用，避免每条命令重新 Grow。
	readBuf []byte
}

func serve(ctx context.Context, nc net.Conn) {
	defer wg.Done()
	defer func() {
		connsMu.Lock()
		delete(conns, nc)
		connsMu.Unlock()
		nc.Close()
	}()
	host := nc.RemoteAddr().String()
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	c := &conn{
		nc:   nc,
		r:    bufio.NewReaderSize(nc, 16<<10),
		w:    bufio.NewWriterSize(nc, 16<<10),
		id:   nextID.Add(1),
		host: host,
		vars: map[string]string{},
	}
	connsMu.Lock()
	byID[c.id] = c
	connsMu.Unlock()
	defer func() {
		connsMu.Lock()
		delete(byID, c.id)
		connsMu.Unlock()
	}()
	defer c.abortSQLConn()
	defer c.clearStmts()
	defer func() {
		if r := recover(); r != nil {
			app.Logger.Error("connection panic", zap.Any("panic", r), zap.String("host", c.host))
		}
	}()

	if err := c.handshake(ctx); err != nil {
		var me *mysqlError
		if errors.As(err, &me) {
			app.Logger.Warn("login failed", zap.String("host", c.host), zap.Error(err))
		} else {
			app.Logger.Debug("handshake aborted", zap.String("host", c.host), zap.Error(err))
		}
		return
	}
	app.Logger.Info("login ok", zap.String("user", c.user), zap.String("host", c.host), zap.Uint32("conn_id", c.id))

	err := c.commandLoop(ctx)
	app.Logger.Info("connection closed", zap.String("user", c.user), zap.String("host", c.host),
		zap.Uint32("conn_id", c.id), zap.Error(err))
}

// setQueryCancel 登记当前命令的 cancel，供其它连接 KILL。
func (c *conn) setQueryCancel(cancel context.CancelFunc) {
	c.cancelMu.Lock()
	c.queryCancel = cancel
	c.cancelMu.Unlock()
}

// clearQueryCancel 清除当前命令 cancel 登记。
func (c *conn) clearQueryCancel() {
	c.cancelMu.Lock()
	c.queryCancel = nil
	c.cancelMu.Unlock()
}

// cancelCurrentQuery 取消该连接上正在执行的命令（若有）。
func (c *conn) cancelCurrentQuery() {
	c.cancelMu.Lock()
	cancel := c.queryCancel
	c.cancelMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// killByID 取消 id 对应连接的当前查询；queryOnly 为 false 时再关闭其网络连接。
func (c *conn) killByID(id uint32, queryOnly bool) error {
	connsMu.Lock()
	target := byID[id]
	connsMu.Unlock()
	if target == nil {
		return newErr(1094, "HY000", "Unknown thread id: %d", id)
	}
	target.cancelCurrentQuery()
	if queryOnly {
		return c.writeOK(0)
	}
	if target == c {
		if err := c.writeOK(0); err != nil {
			return err
		}
		_ = c.nc.Close()
		return nil
	}
	_ = target.nc.Close()
	return c.writeOK(0)
}

// commandLoop 循环处理客户端命令，返回连接断开的原因；客户端正常发送 QUIT 时返回 nil。
func (c *conn) commandLoop(ctx context.Context) error {
	nc := c.nc
	for {
		if err := nc.SetReadDeadline(time.Now().Add(idleTimeout)); err != nil {
			return fmt.Errorf("set read deadline: %w", err)
		}
		pkt, err := c.readPacket()
		if err != nil {
			return fmt.Errorf("read packet: %w", err)
		}
		if len(pkt) == 0 {
			return errors.New("empty packet")
		}
		if err := nc.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
			return fmt.Errorf("set write deadline: %w", err)
		}
		if pkt[0] == comQuit {
			return nil
		}
		// 执行前读取开关，保证 SET GLOBAL audit_log = 0 这条语句本身也会被记录
		auditing := (pkt[0] == comQuery || pkt[0] == comInitDB) && !auditOff.Load()
		start := time.Now()
		cmdCtx, cancel := context.WithCancel(ctx)
		c.setQueryCancel(cancel)
		err = c.dispatch(cmdCtx, pkt[0], pkt[1:])
		c.clearQueryCancel()
		cancel()
		if auditing {
			text := string(pkt[1:])
			if pkt[0] == comInitDB {
				text = "USE " + text
			}
			c.audit(text, start, err)
		}
		if err != nil {
			var me *mysqlError
			switch {
			case errors.As(err, &me):
			case errors.Is(err, context.Canceled):
				me = newErr(1317, "70100", "Query execution was interrupted")
			case errors.Is(err, context.DeadlineExceeded):
				me = newErr(3024, "HY000", "Query execution was interrupted, maximum statement execution time exceeded")
			default:
				app.Logger.Error("command failed", zap.String("user", c.user), zap.Error(err))
				me = newErr(1105, "HY000", "internal error")
			}
			// 响应写入 bufio，写失败会在 Flush 时暴露
			c.writeErr(me)
		}
		if err := c.w.Flush(); err != nil {
			return fmt.Errorf("flush response: %w", err)
		}
	}
}

// ---------- 数据包读写 ----------

func (c *conn) readPacket() ([]byte, error) {
	payload := c.readBuf[:0]
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
			return nil, err
		}
		n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
		c.seq = hdr[3] + 1
		if len(payload)+n > maxPacketSize {
			return nil, errPacketTooLarge
		}
		start := len(payload)
		payload = slices.Grow(payload, n)[:start+n]
		if _, err := io.ReadFull(c.r, payload[start:]); err != nil {
			return nil, err
		}
		if n < 0xffffff {
			// 偶发超大包不长期占用连接缓冲
			if cap(payload) > maxPoolBufCap {
				out := make([]byte, len(payload))
				copy(out, payload)
				c.readBuf = c.readBuf[:0]
				return out, nil
			}
			c.readBuf = payload
			return payload, nil
		}
	}
}

func (c *conn) writePacket(p []byte) error {
	for {
		n := min(len(p), 0xffffff)
		hdr := [4]byte{byte(n), byte(n >> 8), byte(n >> 16), c.seq}
		c.seq++
		if _, err := c.w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := c.w.Write(p[:n]); err != nil {
			return err
		}
		p = p[n:]
		if n < 0xffffff {
			return nil
		}
	}
}

// serverStatus 返回当前会话的 MySQL 状态标志。显式事务中只报 IN_TRANS，否则报 AUTOCOMMIT。
func (c *conn) serverStatus() uint16 {
	if c.inTrans {
		return statusInTrans
	}
	return statusAutocommit
}

func (c *conn) writeOK(affected uint64) error {
	return c.writeOKResult(affected, 0)
}

// writeOKResult 写 OK 包，带上 affected_rows 与 last_insert_id。
func (c *conn) writeOKResult(affected, lastInsertID uint64) error {
	p := []byte{0x00}
	p = appendLenenc(p, affected)
	p = appendLenenc(p, lastInsertID)
	p = binary.LittleEndian.AppendUint16(p, c.serverStatus())
	p = append(p, 0, 0)
	return c.writePacket(p)
}

func (c *conn) writeEOF() error {
	p := []byte{0xfe, 0, 0}
	p = binary.LittleEndian.AppendUint16(p, c.serverStatus())
	return c.writePacket(p)
}

func (c *conn) writeErr(me *mysqlError) error {
	p := []byte{0xff}
	p = binary.LittleEndian.AppendUint16(p, me.code)
	p = append(p, '#')
	p = append(p, me.state...)
	p = append(p, me.msg...)
	return c.writePacket(p)
}

// resultCol 是文本协议结果集的列定义。行值仍按文本发送，但列类型需与后端/表达式真实类型一致。
type resultCol struct {
	name     string
	typ      byte
	charset  uint16
	length   uint32
	flags    uint16
	decimals byte
}

func varcharCol(name string) resultCol {
	return resultCol{name: name, typ: mysqlTypeVarString, charset: charsetUTF8MB4, length: 1020}
}

// writeResultSet 以文本协议发送结果集；未提供类型时列声明为 VARCHAR。
// MySQL 客户端不接受零列结果集（列数 0 的首字节 0x00 与 OK 包冲突），没有列信息时（如 mongo 集合不存在）
// 改发 OK 包：客户端不会显示任何列，也不会出现客户端自拟的 field1 之类的列名。
func (c *conn) writeResultSet(cols []string, rows [][]sql.NullString) error {
	rc := make([]resultCol, len(cols))
	for i, name := range cols {
		rc[i] = varcharCol(name)
	}
	return c.writeResultCols(rc, rows)
}

func (c *conn) writeResultCols(cols []resultCol, rows [][]sql.NullString) error {
	if c.binaryResult {
		return c.writeBinaryResultCols(cols, rows)
	}
	if len(cols) == 0 {
		return c.writeOK(0)
	}
	if err := c.writePacket(appendLenenc(nil, uint64(len(cols)))); err != nil {
		return err
	}
	bp := getByteBuf()
	defer putByteBuf(bp)
	for _, col := range cols {
		p := (*bp)[:0]
		p = appendLenencStr(p, "def")
		p = appendLenencStr(p, "")
		p = appendLenencStr(p, "")
		p = appendLenencStr(p, "")
		p = appendLenencStr(p, col.name)
		p = appendLenencStr(p, col.name)
		p = append(p, 0x0c)
		p = binary.LittleEndian.AppendUint16(p, col.charset)
		p = binary.LittleEndian.AppendUint32(p, col.length)
		p = append(p, col.typ)
		p = binary.LittleEndian.AppendUint16(p, col.flags)
		p = append(p, col.decimals, 0, 0)
		*bp = p
		if err := c.writePacket(p); err != nil {
			return err
		}
	}
	if err := c.writeEOF(); err != nil {
		return err
	}
	for _, row := range rows {
		p := (*bp)[:0]
		for i, v := range row {
			if !v.Valid {
				p = append(p, 0xfb)
				continue
			}
			p = appendLenencStr(p, mysqlTextCell(cols[i], v.String))
		}
		*bp = p
		if err := c.writePacket(p); err != nil {
			return err
		}
	}
	return c.writeEOF()
}

// mysqlTextCell 按列类型调整文本协议单元值。
// PG BOOL 经 database/sql 扫进 NullString 会变成 "true"/"false"，而 MySQL TINYINT/BOOLEAN 客户端期望 "0"/"1"。
// PG TIMESTAMP/DATE 扫进 NullString 会变成 RFC3339（含 T/Z），MySQL 文本协议期望 "YYYY-MM-DD[ HH:MM:SS[.f]]"。
func mysqlTextCell(col resultCol, s string) string {
	switch col.typ {
	case mysqlTypeTiny:
		return normalizeMySQLTinyText(s)
	case mysqlTypeDate, mysqlTypeDateTime, mysqlTypeTimestamp, mysqlTypeTime:
		return normalizeMySQLTemporalText(col, s)
	default:
		return s
	}
}

// normalizeMySQLTinyText 将 PG bool 文本（true/false/t/f）转为 MySQL TINYINT 文本 1/0。
func normalizeMySQLTinyText(s string) string {
	switch strings.ToLower(s) {
	case "true", "t":
		return "1"
	case "false", "f":
		return "0"
	default:
		return s
	}
}

// normalizeMySQLTemporalText 将 RFC3339 / SQL 日期时间文本规范为 MySQL 文本协议形态。
func normalizeMySQLTemporalText(col resultCol, s string) string {
	t, ok := parseMySQLTemporal(s)
	if !ok {
		return s
	}
	fsp := temporalFSP(col, t)
	switch col.typ {
	case mysqlTypeDate:
		return t.Format("2006-01-02")
	case mysqlTypeTime:
		return formatTime(t, "15:04:05", fsp)
	default:
		return formatTime(t, "2006-01-02 15:04:05", fsp)
	}
}

// parseMySQLTemporal 解析 RFC3339 或 SQL 日期/时间文本；保留原有墙钟，不改时区换算。
func parseMySQLTemporal(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" || s == "0000-00-00" || s == "0000-00-00 00:00:00" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, true
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, true
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05.999999",
		"2006-01-02 15:04:05.999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"15:04:05.999999999",
		"15:04:05.999999",
		"15:04:05.999",
		"15:04:05",
	} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// temporalFSP 决定小数秒位数：列 decimals 优先；否则按实际纳秒保留最少位数（最多 6）。
func temporalFSP(col resultCol, t time.Time) int {
	if d := int(col.decimals); d > 0 && d <= 6 {
		return d
	}
	nsec := t.Nanosecond()
	if nsec == 0 {
		return 0
	}
	frac := fmt.Sprintf("%09d", nsec)[:6]
	frac = strings.TrimRight(frac, "0")
	return len(frac)
}

// resultColsFrom 从 database/sql 结果集读取列名与类型，供转发路径保留后端真实类型。
func resultColsFrom(rows *sql.Rows) ([]resultCol, error) {
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	cts, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	cols := make([]resultCol, len(names))
	for i, name := range names {
		cols[i] = resultColFromColumnType(name, cts[i])
	}
	return cols, nil
}

func resultColFromColumnType(name string, ct *sql.ColumnType) resultCol {
	col := varcharCol(name)
	rawType := strings.ToUpper(strings.TrimSpace(ct.DatabaseTypeName()))
	if rawType == "" {
		return col
	}
	dbType, unsigned := normalizeDBTypeName(rawType)
	// PG INT8 = BIGINT；ClickHouse Int8 = TINYINT。按 ScanType 区分。
	if dbType == "INT8" {
		switch columnScanKind(ct) {
		case reflect.Int8:
			dbType = "TINYINT"
		default:
			dbType = "BIGINT"
		}
	}
	col.typ, col.charset, col.length, col.flags, col.decimals = mysqlColDef(dbType)
	if unsigned {
		col.flags |= flagUnsigned
	}
	if nullable, ok := ct.Nullable(); ok && !nullable {
		col.flags |= flagNotNull
	}
	if precision, scale, ok := ct.DecimalSize(); ok {
		switch col.typ {
		case mysqlTypeNewDecimal:
			if scale >= 0 && scale <= 30 {
				col.decimals = byte(scale)
			}
			if precision > 0 {
				if scale > 0 {
					col.length = uint32(precision + 2)
				} else {
					col.length = uint32(precision + 1)
				}
			}
		case mysqlTypeFloat, mysqlTypeDouble:
			if scale >= 0 && scale <= 0x1f {
				col.decimals = byte(scale)
			} else {
				col.decimals = 0x1f
			}
		case mysqlTypeTimestamp, mysqlTypeDateTime, mysqlTypeTime:
			// DateTime64：clickhouse-go 把精度放在 precision；普通 DATETIME 用 scale。
			fsp := scale
			if strings.HasPrefix(rawType, "DATETIME64") {
				fsp = precision
			}
			if fsp >= 0 && fsp <= 6 {
				col.decimals = byte(fsp)
			}
		}
	}
	if length, ok := ct.Length(); ok && length > 0 && length <= int64(^uint32(0)) {
		col.length = uint32(length)
	}
	return col
}

// normalizeDBTypeName 规范化 database/sql 的 DatabaseTypeName：
// 去掉 Nullable/LowCardinality 包装与参数列表，并把 ClickHouse 类型名映到 mysqlColDef 已有名字。
func normalizeDBTypeName(dbType string) (name string, unsigned bool) {
	dbType = strings.ToUpper(strings.TrimSpace(dbType))
	switch {
	case strings.HasPrefix(dbType, "UNSIGNED "):
		unsigned = true
		dbType = strings.TrimPrefix(dbType, "UNSIGNED ")
	case strings.HasSuffix(dbType, " UNSIGNED"):
		unsigned = true
		dbType = strings.TrimSuffix(dbType, " UNSIGNED")
	}
	for {
		switch {
		case strings.HasPrefix(dbType, "NULLABLE(") && strings.HasSuffix(dbType, ")"):
			dbType = strings.TrimSpace(dbType[len("NULLABLE(") : len(dbType)-1])
			continue
		case strings.HasPrefix(dbType, "LOWCARDINALITY(") && strings.HasSuffix(dbType, ")"):
			dbType = strings.TrimSpace(dbType[len("LOWCARDINALITY(") : len(dbType)-1])
			continue
		}
		break
	}
	if i := strings.IndexByte(dbType, '('); i > 0 {
		dbType = dbType[:i]
	}
	switch dbType {
	case "UINT8":
		return "TINYINT", true
	case "UINT16":
		return "SMALLINT", true
	case "UINT32":
		return "INT", true
	case "UINT64":
		return "BIGINT", true
	case "INT16":
		return "SMALLINT", unsigned
	case "INT32":
		return "INT", unsigned
	case "INT64":
		return "BIGINT", unsigned
	case "FLOAT32":
		return "FLOAT", unsigned
	case "FLOAT64":
		return "DOUBLE", unsigned
	case "STRING":
		return "TEXT", unsigned
	case "FIXEDSTRING":
		return "CHAR", unsigned
	case "DATETIME64":
		return "DATETIME", unsigned
	default:
		return dbType, unsigned
	}
}

func columnScanKind(ct *sql.ColumnType) reflect.Kind {
	st := ct.ScanType()
	if st == nil {
		return reflect.Invalid
	}
	if st.Kind() == reflect.Pointer {
		st = st.Elem()
	}
	return st.Kind()
}

// mysqlColDef 把 database/sql 的 DatabaseTypeName 映到协议列定义字段。
func mysqlColDef(dbType string) (typ byte, charset uint16, length uint32, flags uint16, decimals byte) {
	switch dbType {
	case "TINYINT", "BOOL", "BOOLEAN":
		return mysqlTypeTiny, charsetBinary, 4, 0, 0
	case "SMALLINT", "INT2":
		return mysqlTypeShort, charsetBinary, 6, 0, 0
	case "MEDIUMINT":
		return mysqlTypeInt24, charsetBinary, 9, 0, 0
	case "INT", "INTEGER", "INT4":
		return mysqlTypeLong, charsetBinary, 11, 0, 0
	case "BIGINT", "INT8":
		return mysqlTypeLongLong, charsetBinary, 20, 0, 0
	case "FLOAT", "FLOAT4":
		return mysqlTypeFloat, charsetBinary, 12, 0, 0x1f
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT8", "REAL":
		return mysqlTypeDouble, charsetBinary, 22, 0, 0x1f
	case "DECIMAL", "NUMERIC", "NEWDECIMAL":
		return mysqlTypeNewDecimal, charsetBinary, 10, 0, 0
	case "BIT":
		return mysqlTypeBit, charsetBinary, 1, flagUnsigned, 0
	case "YEAR":
		return mysqlTypeYear, charsetBinary, 4, flagUnsigned, 0
	case "DATE":
		return mysqlTypeDate, charsetBinary, 10, flagBinary, 0
	case "TIME":
		return mysqlTypeTime, charsetBinary, 10, flagBinary, 0
	case "DATETIME":
		return mysqlTypeDateTime, charsetBinary, 19, flagBinary, 0
	case "TIMESTAMP":
		return mysqlTypeTimestamp, charsetBinary, 19, flagBinary, 0
	case "CHAR":
		return mysqlTypeString, charsetUTF8MB4, 1020, 0, 0
	case "VARCHAR", "CHARACTER VARYING":
		return mysqlTypeVarString, charsetUTF8MB4, 1020, 0, 0
	case "BINARY":
		return mysqlTypeString, charsetBinary, 1020, flagBinary, 0
	case "VARBINARY", "BYTEA":
		return mysqlTypeVarString, charsetBinary, 1020, flagBinary, 0
	case "TINYTEXT":
		return mysqlTypeTinyBlob, charsetUTF8MB4, 255, flagBlob, 0
	case "TEXT", "BPCHAR":
		return mysqlTypeBlob, charsetUTF8MB4, 65535, flagBlob, 0
	case "MEDIUMTEXT":
		return mysqlTypeMediumBlob, charsetUTF8MB4, 16777215, flagBlob, 0
	case "LONGTEXT", "CLOB":
		return mysqlTypeLongBlob, charsetUTF8MB4, 4294967295, flagBlob, 0
	case "TINYBLOB":
		return mysqlTypeTinyBlob, charsetBinary, 255, flagBlob | flagBinary, 0
	case "BLOB":
		return mysqlTypeBlob, charsetBinary, 65535, flagBlob | flagBinary, 0
	case "MEDIUMBLOB":
		return mysqlTypeMediumBlob, charsetBinary, 16777215, flagBlob | flagBinary, 0
	case "LONGBLOB":
		return mysqlTypeLongBlob, charsetBinary, 4294967295, flagBlob | flagBinary, 0
	case "JSON", "JSONB":
		return mysqlTypeJSON, charsetBinary, 4294967295, flagBlob | flagBinary, 0
	case "ENUM":
		return mysqlTypeString, charsetUTF8MB4, 1020, flagEnum, 0
	case "SET":
		return mysqlTypeString, charsetUTF8MB4, 1020, flagSet, 0
	case "GEOMETRY":
		return mysqlTypeGeometry, charsetBinary, 4294967295, flagBlob | flagBinary, 0
	case "NULL":
		return mysqlTypeNull, charsetBinary, 0, 0, 0
	default:
		return mysqlTypeVarString, charsetUTF8MB4, 1020, 0, 0
	}
}

func appendLenenc(b []byte, n uint64) []byte {
	switch {
	case n < 251:
		return append(b, byte(n))
	case n < 1<<16:
		return append(b, 0xfc, byte(n), byte(n>>8))
	case n < 1<<24:
		return append(b, 0xfd, byte(n), byte(n>>8), byte(n>>16))
	}
	b = append(b, 0xfe)
	return binary.LittleEndian.AppendUint64(b, n)
}

func appendLenencStr(b []byte, s string) []byte {
	b = appendLenenc(b, uint64(len(s)))
	return append(b, s...)
}

func readNul(b []byte) (string, []byte, bool) {
	i := bytes.IndexByte(b, 0)
	if i < 0 {
		return "", b, false
	}
	return string(b[:i]), b[i+1:], true
}

func readLenencInt(b []byte) (n uint64, rest []byte, ok bool) {
	if len(b) == 0 {
		return 0, b, false
	}
	var hdr int
	switch first := b[0]; {
	case first < 0xfb:
		n, hdr = uint64(first), 1
	case first == 0xfc && len(b) >= 3:
		n, hdr = uint64(binary.LittleEndian.Uint16(b[1:])), 3
	case first == 0xfd && len(b) >= 4:
		n, hdr = uint64(b[1])|uint64(b[2])<<8|uint64(b[3])<<16, 4
	case first == 0xfe && len(b) >= 9:
		n, hdr = binary.LittleEndian.Uint64(b[1:]), 9
	default:
		return 0, b, false
	}
	return n, b[hdr:], true
}

func readLenenc(b []byte) (data, rest []byte, ok bool) {
	n, rest, ok := readLenencInt(b)
	if !ok {
		return nil, b, false
	}
	if uint64(len(rest)) < n {
		return nil, b, false
	}
	return rest[:n], rest[n:], true
}

// ---------- 错误 ----------

type mysqlError struct {
	code  uint16
	state string
	msg   string
}

func (e *mysqlError) Error() string {
	return fmt.Sprintf("mysql error %d (%s): %s", e.code, e.state, e.msg)
}

func newErr(code uint16, state, format string, args ...any) *mysqlError {
	return &mysqlError{code: code, state: state, msg: fmt.Sprintf(format, args...)}
}
