package server

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	comStmtExecute      = 0x17
	comStmtSendLongData = 0x18
	comStmtClose        = 0x19
	comStmtReset        = 0x1a
)

// prepStmt 是会话内模拟的预处理语句：绑参后插值，再走现有文本转发路径。
type prepStmt struct {
	id     uint32
	sql    string
	params int
	types  []byte // 每个参数 2 字节（type + flags），new_params_bound 时更新
	long   map[int][]byte
}

func (c *conn) clearStmts() {
	c.stmts = nil
	c.nextStmtID = 0
}

func (c *conn) stmtPrepare(ctx context.Context, query string) error {
	_ = ctx
	toks, _, err := tokenizeSpans(query)
	if err != nil {
		return err
	}
	for len(toks) > 0 && toks[len(toks)-1].kind == 'y' && toks[len(toks)-1].text == ";" {
		toks = toks[:len(toks)-1]
	}
	if len(toks) == 0 {
		return newErr(1065, "42000", "Query was empty")
	}
	n := countPlaceholders(toks)
	if c.stmts == nil {
		c.stmts = make(map[uint32]*prepStmt)
	}
	c.nextStmtID++
	id := c.nextStmtID
	c.stmts[id] = &prepStmt{id: id, sql: query, params: n}

	// Prepare OK：num_columns=0，列定义推迟到 EXECUTE 的结果集。
	p := []byte{0x00}
	p = binary.LittleEndian.AppendUint32(p, id)
	p = binary.LittleEndian.AppendUint16(p, 0) // num_columns
	p = binary.LittleEndian.AppendUint16(p, uint16(n))
	p = append(p, 0x00) // reserved
	p = binary.LittleEndian.AppendUint16(p, 0)
	if err := c.writePacket(p); err != nil {
		return err
	}
	bp := getByteBuf()
	defer putByteBuf(bp)
	for i := 0; i < n; i++ {
		p := appendParamColDef((*bp)[:0], "?")
		*bp = p
		if err := c.writePacket(p); err != nil {
			return err
		}
	}
	if n > 0 {
		return c.writeEOF()
	}
	return nil
}

func appendParamColDef(p []byte, name string) []byte {
	p = appendLenencStr(p, "def")
	p = appendLenencStr(p, "")
	p = appendLenencStr(p, "")
	p = appendLenencStr(p, "")
	p = appendLenencStr(p, name)
	p = appendLenencStr(p, name)
	p = append(p, 0x0c)
	p = binary.LittleEndian.AppendUint16(p, charsetUTF8MB4)
	p = binary.LittleEndian.AppendUint32(p, 1020)
	p = append(p, mysqlTypeVarString)
	p = binary.LittleEndian.AppendUint16(p, 0)
	return append(p, 0, 0, 0)
}

func countPlaceholders(toks []token) int {
	n := 0
	for _, t := range toks {
		if t.kind == 'y' && t.text == "?" {
			n++
		}
	}
	return n
}

func (c *conn) stmtExecute(ctx context.Context, body []byte) error {
	if len(body) < 9 {
		return newErr(1064, "42000", "malformed COM_STMT_EXECUTE packet")
	}
	id := binary.LittleEndian.Uint32(body[0:4])
	// body[4]=flags, body[5:9]=iteration_count
	st := c.stmts[id]
	if st == nil {
		return newErr(1243, "HY000", "Unknown prepared statement handler (%d) given to mysqld_stmt_execute", id)
	}
	args, err := decodeStmtArgs(st, body[9:])
	if err != nil {
		return err
	}
	sql, err := interpolateSQL(st.sql, args)
	if err != nil {
		return err
	}
	clear(st.long)
	c.binaryResult = true
	defer func() { c.binaryResult = false }()
	return c.query(ctx, sql)
}

func (c *conn) stmtClose(body []byte) error {
	if len(body) < 4 {
		return newErr(1064, "42000", "malformed COM_STMT_CLOSE packet")
	}
	id := binary.LittleEndian.Uint32(body[0:4])
	delete(c.stmts, id)
	// COM_STMT_CLOSE 无响应包
	return nil
}

func (c *conn) stmtReset(body []byte) error {
	if len(body) < 4 {
		return newErr(1064, "42000", "malformed COM_STMT_RESET packet")
	}
	id := binary.LittleEndian.Uint32(body[0:4])
	st := c.stmts[id]
	if st == nil {
		return newErr(1243, "HY000", "Unknown prepared statement handler (%d)", id)
	}
	clear(st.long)
	return c.writeOK(0)
}

func (c *conn) stmtSendLongData(body []byte) error {
	if len(body) < 6 {
		return newErr(1064, "42000", "malformed COM_STMT_SEND_LONG_DATA packet")
	}
	id := binary.LittleEndian.Uint32(body[0:4])
	param := int(binary.LittleEndian.Uint16(body[4:6]))
	st := c.stmts[id]
	if st == nil {
		return newErr(1243, "HY000", "Unknown prepared statement handler (%d)", id)
	}
	if param < 0 || param >= st.params {
		return newErr(1064, "42000", "invalid parameter index %d", param)
	}
	if st.long == nil {
		st.long = make(map[int][]byte)
	}
	st.long[param] = append(st.long[param], body[6:]...)
	// COM_STMT_SEND_LONG_DATA 无响应包
	return nil
}

func decodeStmtArgs(st *prepStmt, rest []byte) ([]any, error) {
	if st.params == 0 {
		return nil, nil
	}
	nullBytes := (st.params + 7) / 8
	if len(rest) < nullBytes+1 {
		return nil, newErr(1064, "42000", "malformed COM_STMT_EXECUTE parameter section")
	}
	nullMask := rest[:nullBytes]
	rest = rest[nullBytes:]
	bound := rest[0]
	rest = rest[1:]
	if bound == 1 {
		if len(rest) < st.params*2 {
			return nil, newErr(1064, "42000", "malformed COM_STMT_EXECUTE parameter types")
		}
		st.types = append([]byte(nil), rest[:st.params*2]...)
		rest = rest[st.params*2:]
	} else if len(st.types) != st.params*2 {
		return nil, newErr(1064, "42000", "COM_STMT_EXECUTE missing parameter types")
	}

	args := make([]any, st.params)
	for i := 0; i < st.params; i++ {
		if nullMask[i/8]&(1<<uint(i%8)) != 0 {
			args[i] = nil
			continue
		}
		if b, ok := st.long[i]; ok {
			args[i] = append([]byte(nil), b...)
			continue
		}
		typ := st.types[i*2]
		flags := st.types[i*2+1]
		var v any
		var err error
		v, rest, err = readBinaryParam(typ, flags, rest)
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	return args, nil
}

func readBinaryParam(typ, flags byte, b []byte) (any, []byte, error) {
	unsigned := flags&0x80 != 0
	switch typ {
	case mysqlTypeTiny:
		if len(b) < 1 {
			return nil, b, newErr(1064, "42000", "truncated TINY param")
		}
		v := b[0]
		b = b[1:]
		if unsigned {
			return int64(v), b, nil
		}
		return int64(int8(v)), b, nil
	case mysqlTypeShort, mysqlTypeYear:
		if len(b) < 2 {
			return nil, b, newErr(1064, "42000", "truncated SHORT param")
		}
		v := binary.LittleEndian.Uint16(b)
		b = b[2:]
		if unsigned {
			return int64(v), b, nil
		}
		return int64(int16(v)), b, nil
	case mysqlTypeLong, mysqlTypeInt24:
		if len(b) < 4 {
			return nil, b, newErr(1064, "42000", "truncated LONG param")
		}
		v := binary.LittleEndian.Uint32(b)
		b = b[4:]
		if unsigned {
			return int64(v), b, nil
		}
		return int64(int32(v)), b, nil
	case mysqlTypeLongLong:
		if len(b) < 8 {
			return nil, b, newErr(1064, "42000", "truncated LONGLONG param")
		}
		v := binary.LittleEndian.Uint64(b)
		b = b[8:]
		if unsigned {
			if v > math.MaxInt64 {
				return strconv.FormatUint(v, 10), b, nil
			}
			return int64(v), b, nil
		}
		return int64(v), b, nil
	case mysqlTypeFloat:
		if len(b) < 4 {
			return nil, b, newErr(1064, "42000", "truncated FLOAT param")
		}
		v := math.Float32frombits(binary.LittleEndian.Uint32(b))
		return float64(v), b[4:], nil
	case mysqlTypeDouble:
		if len(b) < 8 {
			return nil, b, newErr(1064, "42000", "truncated DOUBLE param")
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(b))
		return v, b[8:], nil
	case mysqlTypeNull:
		return nil, b, nil
	default:
		// 字符串 / DECIMAL / BLOB / DATE 等：客户端常以 length-encoded string 发送
		data, rest, ok := readLenenc(b)
		if !ok {
			return nil, b, newErr(1064, "42000", "truncated string param")
		}
		return string(data), rest, nil
	}
}

func interpolateSQL(query string, args []any) (string, error) {
	toks, spans, err := tokenizeSpans(query)
	if err != nil {
		return "", err
	}
	need := countPlaceholders(toks)
	if need != len(args) {
		return "", newErr(1210, "HY000", "Incorrect arguments to mysqld_stmt_execute")
	}
	if need == 0 {
		return query, nil
	}
	var b strings.Builder
	argI := 0
	prev := 0
	for i, t := range toks {
		if t.kind != 'y' || t.text != "?" {
			continue
		}
		b.WriteString(query[prev:spans[i].start])
		lit, err := sqlLiteral(args[argI])
		if err != nil {
			return "", err
		}
		b.WriteString(lit)
		prev = spans[i].end
		argI++
	}
	b.WriteString(query[prev:])
	return b.String(), nil
}

func sqlLiteral(v any) (string, error) {
	if v == nil {
		return "NULL", nil
	}
	switch x := v.(type) {
	case int64:
		return strconv.FormatInt(x, 10), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "", newErr(1105, "HY000", "invalid float parameter")
		}
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	case bool:
		if x {
			return "1", nil
		}
		return "0", nil
	case string:
		return quoteSQLString(x), nil
	case []byte:
		if x == nil {
			return "NULL", nil
		}
		return "_binary 0x" + hex.EncodeToString(x), nil
	case time.Time:
		if x.IsZero() {
			return "'0000-00-00'", nil
		}
		return quoteSQLString(x.UTC().Format("2006-01-02 15:04:05.000000")), nil
	default:
		return "", newErr(1105, "HY000", "unsupported prepared parameter type %T", v)
	}
}

func quoteSQLString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case 0:
			b.WriteString(`\0`)
		case '\'':
			b.WriteString(`\'`)
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\x1a':
			b.WriteString(`\Z`)
		default:
			b.WriteByte(s[i])
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// writeBinaryResultCols 以二进制协议写出结果集（COM_STMT_EXECUTE 应答）。
func (c *conn) writeBinaryResultCols(cols []resultCol, rows [][]sql.NullString) error {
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
	nullBytes := (len(cols) + 7 + 2) / 8
	for _, row := range rows {
		need := 1 + nullBytes
		p := (*bp)[:0]
		if cap(p) < need {
			p = make([]byte, need)
		} else {
			p = p[:need]
			clear(p)
		}
		p[0] = 0x00
		for i, v := range row {
			if !v.Valid {
				bytePos := (i + 2) / 8
				bitPos := (i + 2) % 8
				p[1+bytePos] |= 1 << uint(bitPos)
			}
		}
		for i, v := range row {
			if !v.Valid {
				continue
			}
			var err error
			p, err = appendBinaryField(p, cols[i], v.String)
			if err != nil {
				return err
			}
		}
		*bp = p
		if err := c.writePacket(p); err != nil {
			return err
		}
	}
	return c.writeEOF()
}

func appendBinaryField(p []byte, col resultCol, s string) ([]byte, error) {
	switch col.typ {
	case mysqlTypeTiny:
		n, err := strconv.ParseInt(normalizeMySQLTinyText(s), 10, 64)
		if err != nil {
			return nil, newErr(1105, "HY000", "bad TINY value %q", s)
		}
		return append(p, byte(n)), nil
	case mysqlTypeShort, mysqlTypeYear:
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, newErr(1105, "HY000", "bad SHORT value %q", s)
		}
		return binary.LittleEndian.AppendUint16(p, uint16(n)), nil
	case mysqlTypeLong, mysqlTypeInt24:
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, newErr(1105, "HY000", "bad LONG value %q", s)
		}
		return binary.LittleEndian.AppendUint32(p, uint32(n)), nil
	case mysqlTypeLongLong:
		if col.flags&flagUnsigned != 0 {
			n, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				return nil, newErr(1105, "HY000", "bad LONGLONG value %q", s)
			}
			return binary.LittleEndian.AppendUint64(p, n), nil
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, newErr(1105, "HY000", "bad LONGLONG value %q", s)
		}
		return binary.LittleEndian.AppendUint64(p, uint64(n)), nil
	case mysqlTypeFloat:
		f, err := strconv.ParseFloat(s, 32)
		if err != nil {
			return nil, newErr(1105, "HY000", "bad FLOAT value %q", s)
		}
		return binary.LittleEndian.AppendUint32(p, math.Float32bits(float32(f))), nil
	case mysqlTypeDouble:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, newErr(1105, "HY000", "bad DOUBLE value %q", s)
		}
		return binary.LittleEndian.AppendUint64(p, math.Float64bits(f)), nil
	case mysqlTypeDate, mysqlTypeDateTime, mysqlTypeTimestamp:
		return appendBinaryDateTime(p, col.typ, normalizeMySQLTemporalText(col, s))
	case mysqlTypeTime:
		return appendBinaryTime(p, normalizeMySQLTemporalText(col, s))
	default:
		return appendLenencStr(p, s), nil
	}
}

func appendBinaryDateTime(p []byte, typ byte, s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "0000-00-00" || s == "0000-00-00 00:00:00" {
		return append(p, 0), nil
	}
	layouts := []string{
		"2006-01-02 15:04:05.000000",
		"2006-01-02 15:04:05.000",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	var t time.Time
	var err error
	for _, layout := range layouts {
		t, err = time.ParseInLocation(layout, s, time.Local)
		if err == nil {
			break
		}
	}
	if err != nil {
		return nil, newErr(1105, "HY000", "bad datetime value %q", s)
	}
	if typ == mysqlTypeDate {
		p = append(p, 4)
		p = binary.LittleEndian.AppendUint16(p, uint16(t.Year()))
		p = append(p, byte(t.Month()), byte(t.Day()))
		return p, nil
	}
	nano := t.Nanosecond()
	if nano == 0 {
		p = append(p, 7)
	} else {
		p = append(p, 11)
	}
	p = binary.LittleEndian.AppendUint16(p, uint16(t.Year()))
	p = append(p, byte(t.Month()), byte(t.Day()), byte(t.Hour()), byte(t.Minute()), byte(t.Second()))
	if nano != 0 {
		p = binary.LittleEndian.AppendUint32(p, uint32(nano/1000))
	}
	return p, nil
}

func appendBinaryTime(p []byte, s string) ([]byte, error) {
	// 简化：按字符串 length-encoded 发，并把类型当成字符串处理的调用方不会走到这里；
	// TIME 列少见，解析失败则按字符串。
	s = strings.TrimSpace(s)
	if s == "" {
		return append(p, 0), nil
	}
	neg := false
	if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	}
	var days uint32
	var h, m, sec int
	var micro uint32
	if strings.Contains(s, " ") {
		// D HH:MM:SS
		parts := strings.SplitN(s, " ", 2)
		d, err := strconv.ParseUint(parts[0], 10, 32)
		if err != nil {
			return appendLenencStr(p, s), nil
		}
		days = uint32(d)
		s = parts[1]
	}
	frac := strings.SplitN(s, ".", 2)
	hm := strings.Split(frac[0], ":")
	if len(hm) != 3 {
		return appendLenencStr(p, s), nil
	}
	h, _ = strconv.Atoi(hm[0])
	m, _ = strconv.Atoi(hm[1])
	sec, _ = strconv.Atoi(hm[2])
	if len(frac) == 2 {
		f := frac[1] + strings.Repeat("0", 6)
		u, _ := strconv.ParseUint(f[:6], 10, 32)
		micro = uint32(u)
	}
	if micro != 0 {
		p = append(p, 12)
	} else {
		p = append(p, 8)
	}
	if neg {
		p = append(p, 1)
	} else {
		p = append(p, 0)
	}
	p = binary.LittleEndian.AppendUint32(p, days)
	p = append(p, byte(h), byte(m), byte(sec))
	if micro != 0 {
		p = binary.LittleEndian.AppendUint32(p, micro)
	}
	return p, nil
}
