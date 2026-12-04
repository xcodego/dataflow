package server

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"strconv"
	"testing"
)

func TestInterpolateSQL(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		args    []any
		want    string
		wantErr bool
	}{
		{"int", "SELECT id FROM t WHERE id = ? LIMIT 1", []any{int64(1)}, "SELECT id FROM t WHERE id = 1 LIMIT 1", false},
		{"string escape", "UPDATE t SET note = ? WHERE id = ?", []any{"a'b\\c", int64(1)},
			`UPDATE t SET note = 'a\'b\\c' WHERE id = 1`, false},
		{"null", "SELECT ? LIMIT 1", []any{nil}, "SELECT NULL LIMIT 1", false},
		{"two strings", "INSERT INTO t (a,b) VALUES (?, ?)", []any{"x", "y"}, "INSERT INTO t (a,b) VALUES ('x', 'y')", false},
		{"count mismatch", "SELECT ?", []any{int64(1), int64(2)}, "", true},
		{"placeholder in string ignored", "SELECT '?' WHERE id = ?", []any{int64(3)}, "SELECT '?' WHERE id = 3", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := interpolateSQL(tt.sql, tt.args)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Fatalf("got %q want %q", got, tt.want)
			}
		})
	}
}

func TestStmtPrepareExecuteClose(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeMySQL(t))
	if got := run(t, c, buf, "CREATE DATABASE pm WITH (type='mysql', host='127.0.0.1', port="+port+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE pm"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	buf.Reset()
	c.seq = 1
	if err := c.dispatch(context.Background(), comStmtPrepare, []byte("SELECT id, name FROM users WHERE id = ? LIMIT 1")); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	pkts := splitPackets(buf.Bytes())
	if len(pkts) < 3 || pkts[0][0] != 0x00 {
		t.Fatalf("prepare packets=%d first=%v", len(pkts), pkts)
	}
	stmtID := binary.LittleEndian.Uint32(pkts[0][1:5])
	numParams := binary.LittleEndian.Uint16(pkts[0][7:9])
	if stmtID == 0 || numParams != 1 {
		t.Fatalf("stmtID=%d numParams=%d", stmtID, numParams)
	}

	exec := binary.LittleEndian.AppendUint32(nil, stmtID)
	exec = append(exec, 0x00)
	exec = binary.LittleEndian.AppendUint32(exec, 1)
	exec = append(exec, 0x00) // null bitmap
	exec = append(exec, 0x01) // new params bound
	exec = append(exec, mysqlTypeLongLong, 0x00)
	exec = binary.LittleEndian.AppendUint64(exec, 1)

	buf.Reset()
	c.seq = 1
	if err := c.dispatch(context.Background(), comStmtExecute, exec); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	got := decodeBinaryReply(t, buf.Bytes())
	if got.kind != 'r' || !reflect.DeepEqual(got.cols, []string{"id", "name"}) {
		t.Fatalf("execute reply: %+v", got)
	}
	if !reflect.DeepEqual(got.rows, [][]string{{"1", "alice"}, {"2", "NULL"}}) {
		t.Fatalf("rows=%v", got.rows)
	}

	buf.Reset()
	c.seq = 1
	closeBody := binary.LittleEndian.AppendUint32(nil, stmtID)
	if err := c.dispatch(context.Background(), comStmtClose, closeBody); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Fatalf("COM_STMT_CLOSE should have no response, got %d bytes", buf.Len())
	}
	if _, ok := c.stmts[stmtID]; ok {
		t.Fatal("stmt still registered after close")
	}
}

func TestStmtExecDML(t *testing.T) {
	c, buf := newTestConn(t)
	port := itoa(startFakeMySQL(t))
	if got := run(t, c, buf, "CREATE DATABASE pe WITH (type='mysql', host='127.0.0.1', port="+port+", user='u', password='p', database='shop')"); got.kind != 0 {
		t.Fatalf("create: %+v", got)
	}
	if got := run(t, c, buf, "USE pe"); got.kind != 0 {
		t.Fatalf("use: %+v", got)
	}

	buf.Reset()
	c.seq = 1
	if err := c.dispatch(context.Background(), comStmtPrepare, []byte("INSERT INTO users VALUES (?)")); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	_ = c.w.Flush()
	pkts := splitPackets(buf.Bytes())
	stmtID := binary.LittleEndian.Uint32(pkts[0][1:5])

	exec := binary.LittleEndian.AppendUint32(nil, stmtID)
	exec = append(exec, 0x00)
	exec = binary.LittleEndian.AppendUint32(exec, 1)
	exec = append(exec, 0x00, 0x01, mysqlTypeLongLong, 0x00)
	exec = binary.LittleEndian.AppendUint64(exec, 9)

	buf.Reset()
	c.seq = 1
	if err := c.dispatch(context.Background(), comStmtExecute, exec); err != nil {
		t.Fatalf("execute: %v", err)
	}
	_ = c.w.Flush()
	pkts = splitPackets(buf.Bytes())
	if pkts[0][0] != 0x00 {
		t.Fatalf("want OK, got %v", pkts[0])
	}
	if pkts[0][1] != 3 {
		t.Fatalf("affected=%d want 3", pkts[0][1])
	}
}

func TestStmtUnknownHandler(t *testing.T) {
	c, _ := newTestConn(t)
	exec := binary.LittleEndian.AppendUint32(nil, 99)
	exec = append(exec, 0x00)
	exec = binary.LittleEndian.AppendUint32(exec, 1)
	err := c.dispatch(context.Background(), comStmtExecute, exec)
	var me *mysqlError
	if !errors.As(err, &me) || me.code != 1243 {
		t.Fatalf("err=%v want 1243", err)
	}
}

func splitPackets(b []byte) [][]byte {
	var pkts [][]byte
	for len(b) > 0 {
		n := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
		pkts = append(pkts, b[4:4+n])
		b = b[4+n:]
	}
	return pkts
}

func decodeBinaryReply(t *testing.T, raw []byte) reply {
	t.Helper()
	pkts := splitPackets(raw)
	if len(pkts) == 0 {
		t.Fatal("empty reply")
	}
	if pkts[0][0] == 0xff {
		return reply{kind: 0xff, code: uint16(pkts[0][1]) | uint16(pkts[0][2])<<8}
	}
	if pkts[0][0] == 0x00 && len(pkts) == 1 {
		return reply{kind: 0, affected: uint64(pkts[0][1])}
	}
	ncols, _, ok := readLenencInt(pkts[0])
	if !ok {
		t.Fatalf("bad column count: %v", pkts[0])
	}
	r := reply{kind: 'r'}
	types := make([]byte, ncols)
	for i := 0; i < int(ncols); i++ {
		p := pkts[1+i]
		var name []byte
		for j := 0; j < 6; j++ { // catalog..org_name；第 5 个是 name
			var field []byte
			field, p, _ = readLenenc(p)
			if j == 4 {
				name = field
			}
		}
		r.cols = append(r.cols, string(name))
		p = p[1+2+4:] // 0x0c + charset + length
		types[i] = p[0]
	}
	for _, pkt := range pkts[2+int(ncols) : len(pkts)-1] {
		if len(pkt) == 0 || pkt[0] != 0x00 {
			t.Fatalf("bad binary row header: %v", pkt)
		}
		nullBytes := (int(ncols) + 7 + 2) / 8
		pos := 1 + nullBytes
		nullMask := pkt[1:pos]
		row := make([]string, ncols)
		for i := 0; i < int(ncols); i++ {
			if nullMask[(i+2)/8]&(1<<uint((i+2)%8)) != 0 {
				row[i] = "NULL"
				continue
			}
			switch types[i] {
			case mysqlTypeLongLong:
				n := binary.LittleEndian.Uint64(pkt[pos:])
				row[i] = strconv.FormatInt(int64(n), 10)
				pos += 8
			case mysqlTypeLong, mysqlTypeInt24:
				n := binary.LittleEndian.Uint32(pkt[pos:])
				row[i] = strconv.FormatInt(int64(int32(n)), 10)
				pos += 4
			case mysqlTypeShort, mysqlTypeYear:
				n := binary.LittleEndian.Uint16(pkt[pos:])
				row[i] = strconv.FormatInt(int64(int16(n)), 10)
				pos += 2
			case mysqlTypeTiny:
				row[i] = strconv.FormatInt(int64(int8(pkt[pos])), 10)
				pos++
			default:
				v, rest, ok := readLenenc(pkt[pos:])
				if !ok {
					t.Fatalf("bad lenenc at col %d pos %d", i, pos)
				}
				row[i] = string(v)
				pos += len(pkt[pos:]) - len(rest)
			}
		}
		r.rows = append(r.rows, row)
	}
	return r
}
