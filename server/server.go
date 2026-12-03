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
	"slices"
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

	statusAutocommit = 0x0002
	charsetUTF8MB4   = 45

	comQuit = 0x01
)

var (
	srvCancel context.CancelFunc
	listener  net.Listener
	wg        sync.WaitGroup
	connsMu   sync.Mutex
	conns     = map[net.Conn]struct{}{}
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
		go serve(ctx, nc)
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
		err = c.dispatch(ctx, pkt[0], pkt[1:])
		if auditing {
			text := string(pkt[1:])
			if pkt[0] == comInitDB {
				text = "USE " + text
			}
			c.audit(text, start, err)
		}
		if err != nil {
			var me *mysqlError
			if !errors.As(err, &me) {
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
	var payload []byte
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

func (c *conn) writeOK(affected uint64) error {
	p := []byte{0x00}
	p = appendLenenc(p, affected)
	p = append(p, 0)
	p = binary.LittleEndian.AppendUint16(p, statusAutocommit)
	p = append(p, 0, 0)
	return c.writePacket(p)
}

func (c *conn) writeEOF() error {
	p := []byte{0xfe, 0, 0}
	p = binary.LittleEndian.AppendUint16(p, statusAutocommit)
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

// writeResultSet 以文本协议发送结果集，所有列均为 VARCHAR。
// MySQL 客户端不接受零列结果集（列数 0 的首字节 0x00 与 OK 包冲突），没有列信息时（如 mongo 集合不存在）
// 改发 OK 包：客户端不会显示任何列，也不会出现客户端自拟的 field1 之类的列名。
func (c *conn) writeResultSet(cols []string, rows [][]sql.NullString) error {
	if len(cols) == 0 {
		return c.writeOK(0)
	}
	if err := c.writePacket(appendLenenc(nil, uint64(len(cols)))); err != nil {
		return err
	}
	for _, name := range cols {
		p := make([]byte, 0, 64)
		p = appendLenencStr(p, "def")
		p = appendLenencStr(p, "")
		p = appendLenencStr(p, "")
		p = appendLenencStr(p, "")
		p = appendLenencStr(p, name)
		p = appendLenencStr(p, name)
		p = append(p, 0x0c)
		p = binary.LittleEndian.AppendUint16(p, charsetUTF8MB4)
		p = binary.LittleEndian.AppendUint32(p, 1020)
		p = append(p, 0xfd)
		p = append(p, 0, 0, 0, 0, 0)
		if err := c.writePacket(p); err != nil {
			return err
		}
	}
	if err := c.writeEOF(); err != nil {
		return err
	}
	for _, row := range rows {
		var p []byte
		for _, v := range row {
			if !v.Valid {
				p = append(p, 0xfb)
				continue
			}
			p = appendLenencStr(p, v.String)
		}
		if err := c.writePacket(p); err != nil {
			return err
		}
	}
	return c.writeEOF()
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
