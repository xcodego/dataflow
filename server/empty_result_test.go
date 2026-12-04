package server

import (
	"encoding/binary"
	"testing"
)

func TestWriteEmptyResultSet(t *testing.T) {
	c, buf := newTestConn(t)
	if err := c.writeResultSet(nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	// 没有列信息时发 OK 包，不虚构列
	b := buf.Bytes()
	n := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
	if n != 7 || b[4] != 0x00 || b[5] != 0 {
		t.Fatalf("packet = %v, want OK packet with 0 affected rows", b[4:4+n])
	}
	if len(b) != 4+n {
		t.Fatalf("extra packets after OK: %v", b[4+n:])
	}
}

func TestWriteOKResultLastInsertID(t *testing.T) {
	c, buf := newTestConn(t)
	if err := c.writeOKResult(3, 42); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	pkts := readTestPackets(t, buf.Bytes())
	if len(pkts) != 1 || pkts[0][0] != 0x00 {
		t.Fatalf("packets=%v", pkts)
	}
	affected, rest, ok := readLenencInt(pkts[0][1:])
	if !ok || affected != 3 {
		t.Fatalf("affected=%d ok=%v", affected, ok)
	}
	lastID, rest, ok := readLenencInt(rest)
	if !ok || lastID != 42 {
		t.Fatalf("lastInsertID=%d ok=%v", lastID, ok)
	}
	if len(rest) < 4 {
		t.Fatalf("missing status/warnings: %v", rest)
	}
	if binary.LittleEndian.Uint16(rest[:2]) != statusAutocommit {
		t.Fatalf("status=%d", binary.LittleEndian.Uint16(rest[:2]))
	}
}

func TestWriteOKStatusInTrans(t *testing.T) {
	c, buf := newTestConn(t)
	c.inTrans = true
	if err := c.writeOK(0); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	pkts := readTestPackets(t, buf.Bytes())
	if len(pkts) != 1 || pkts[0][0] != 0x00 {
		t.Fatalf("packets=%v", pkts)
	}
	_, rest, ok := readLenencInt(pkts[0][1:])
	if !ok {
		t.Fatal("affected")
	}
	_, rest, ok = readLenencInt(rest)
	if !ok {
		t.Fatal("lastInsertID")
	}
	if got := binary.LittleEndian.Uint16(rest[:2]); got != statusInTrans {
		t.Fatalf("status=%d, want IN_TRANS", got)
	}
}

func TestWriteResultColsTypes(t *testing.T) {
	c, buf := newTestConn(t)
	cols := []resultCol{
		{name: "id", typ: mysqlTypeLongLong, charset: charsetBinary, length: 20},
		{name: "name", typ: mysqlTypeVarString, charset: charsetUTF8MB4, length: 100},
		{name: "bal", typ: mysqlTypeNewDecimal, charset: charsetBinary, length: 12, decimals: 4},
		{name: "j", typ: mysqlTypeJSON, charset: charsetBinary, length: 4294967295, flags: flagBlob | flagBinary},
		{name: "n", typ: mysqlTypeNull, charset: charsetBinary},
	}
	if err := c.writeResultCols(cols, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	pkts := readTestPackets(t, buf.Bytes())
	if len(pkts) != 1+len(cols)+2 { // column count + defs + EOF + EOF
		t.Fatalf("packets=%d, want %d", len(pkts), 1+len(cols)+2)
	}
	ncols, _, ok := readLenencInt(pkts[0])
	if !ok || ncols != uint64(len(cols)) {
		t.Fatalf("ncols=%d ok=%v", ncols, ok)
	}
	for i, want := range cols {
		gotTyp, gotCharset, gotLen, gotFlags, gotDec := parseColumnDefMeta(t, pkts[1+i])
		if gotTyp != want.typ || gotCharset != want.charset || gotLen != want.length || gotFlags != want.flags || gotDec != want.decimals {
			t.Fatalf("col[%d] typ/charset/len/flags/dec = %d/%d/%d/%d/%d, want %d/%d/%d/%d/%d",
				i, gotTyp, gotCharset, gotLen, gotFlags, gotDec,
				want.typ, want.charset, want.length, want.flags, want.decimals)
		}
	}
}

func TestExprColumnTypes(t *testing.T) {
	c, buf := newTestConn(t)
	got := run(t, c, buf, "SELECT 1 AS a, 'x' AS b, NULL AS c, 1.5 AS d")
	if got.kind != 'r' {
		t.Fatalf("kind=%v code=%d", got.kind, got.code)
	}
	pkts := readTestPackets(t, buf.Bytes())
	wantTypes := []byte{mysqlTypeLongLong, mysqlTypeVarString, mysqlTypeNull, mysqlTypeNewDecimal}
	for i, want := range wantTypes {
		gotTyp, _, _, _, _ := parseColumnDefMeta(t, pkts[1+i])
		if gotTyp != want {
			t.Fatalf("col[%d] type=%d, want %d", i, gotTyp, want)
		}
	}
}

func TestMysqlColDefMapping(t *testing.T) {
	tests := []struct {
		name    string
		wantTyp byte
	}{
		{"BIGINT", mysqlTypeLongLong},
		{"INT", mysqlTypeLong},
		{"DECIMAL", mysqlTypeNewDecimal},
		{"JSON", mysqlTypeJSON},
		{"TEXT", mysqlTypeBlob},
		{"MEDIUMTEXT", mysqlTypeMediumBlob},
		{"FLOAT", mysqlTypeFloat},
		{"DOUBLE", mysqlTypeDouble},
		{"DATETIME", mysqlTypeDateTime},
		{"CHAR", mysqlTypeString},
		{"VARCHAR", mysqlTypeVarString},
		{"NULL", mysqlTypeNull},
		{"TINYINT", mysqlTypeTiny},
		{"SMALLINT", mysqlTypeShort},
	}
	for _, tt := range tests {
		typ, _, _, _, _ := mysqlColDef(tt.name)
		if typ != tt.wantTyp {
			t.Fatalf("%s: typ=%d, want %d", tt.name, typ, tt.wantTyp)
		}
	}

	col := varcharCol("x")
	dbType := "UNSIGNED BIGINT"
	unsigned := false
	if len(dbType) >= 9 && dbType[:9] == "UNSIGNED " {
		unsigned = true
		dbType = dbType[9:]
	}
	col.typ, col.charset, col.length, col.flags, col.decimals = mysqlColDef(dbType)
	if unsigned {
		col.flags |= flagUnsigned
	}
	if col.typ != mysqlTypeLongLong || col.flags&flagUnsigned == 0 {
		t.Fatalf("unsigned bigint: typ=%d flags=%d", col.typ, col.flags)
	}
}

func readTestPackets(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var pkts [][]byte
	for len(b) > 0 {
		if len(b) < 4 {
			t.Fatalf("truncated packet header: %v", b)
		}
		n := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
		if len(b) < 4+n {
			t.Fatalf("truncated packet body: need %d, have %d", 4+n, len(b))
		}
		pkts = append(pkts, b[4:4+n])
		b = b[4+n:]
	}
	return pkts
}

func parseColumnDefMeta(t *testing.T, p []byte) (typ byte, charset uint16, length uint32, flags uint16, decimals byte) {
	t.Helper()
	for i := 0; i < 6; i++ {
		_, p, _ = readLenenc(p)
	}
	if len(p) < 1+2+4+1+2+1+2 || p[0] != 0x0c {
		t.Fatalf("bad column meta: %v", p)
	}
	p = p[1:]
	charset = binary.LittleEndian.Uint16(p)
	length = binary.LittleEndian.Uint32(p[2:])
	typ = p[6]
	flags = binary.LittleEndian.Uint16(p[7:])
	decimals = p[9]
	return
}
