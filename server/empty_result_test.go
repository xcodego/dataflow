package server

import (
	"database/sql"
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

func TestNormalizeMySQLTemporalText(t *testing.T) {
	ts := resultCol{name: "dt", typ: mysqlTypeTimestamp}
	dt := resultCol{name: "dt", typ: mysqlTypeDateTime}
	date := resultCol{name: "d", typ: mysqlTypeDate}
	ts3 := resultCol{name: "dt", typ: mysqlTypeTimestamp, decimals: 3}

	tests := []struct {
		col  resultCol
		in   string
		want string
	}{
		{ts, "2024-12-31T23:59:59Z", "2024-12-31 23:59:59"},
		{ts, "2024-12-31T23:59:59.000Z", "2024-12-31 23:59:59"},
		{ts, "2024-01-02T03:04:05.123Z", "2024-01-02 03:04:05.123"},
		{ts, "2024-12-31 23:59:59", "2024-12-31 23:59:59"},
		{dt, "2024-12-31T23:59:59Z", "2024-12-31 23:59:59"},
		{date, "2024-01-02T00:00:00Z", "2024-01-02"},
		{ts3, "2024-12-31T23:59:59Z", "2024-12-31 23:59:59.000"},
		{ts, "not-a-time", "not-a-time"},
	}
	for _, tt := range tests {
		if got := normalizeMySQLTemporalText(tt.col, tt.in); got != tt.want {
			t.Fatalf("normalizeMySQLTemporalText(%q)=%q, want %q", tt.in, got, tt.want)
		}
	}
	if got := mysqlTextCell(ts, "2024-12-31T23:59:59Z"); got != "2024-12-31 23:59:59" {
		t.Fatalf("mysqlTextCell timestamp=%q", got)
	}
}

func TestNormalizeMySQLTinyText(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"true", "1"},
		{"TRUE", "1"},
		{"t", "1"},
		{"false", "0"},
		{"FALSE", "0"},
		{"f", "0"},
		{"1", "1"},
		{"0", "0"},
		{"2", "2"},
		{"yes", "yes"},
	}
	for _, tt := range tests {
		if got := normalizeMySQLTinyText(tt.in); got != tt.want {
			t.Fatalf("normalizeMySQLTinyText(%q)=%q, want %q", tt.in, got, tt.want)
		}
	}
	tiny := resultCol{name: "b", typ: mysqlTypeTiny}
	if got := mysqlTextCell(tiny, "true"); got != "1" {
		t.Fatalf("mysqlTextCell tiny true=%q", got)
	}
	varchar := resultCol{name: "s", typ: mysqlTypeVarString}
	if got := mysqlTextCell(varchar, "true"); got != "true" {
		t.Fatalf("mysqlTextCell varchar true=%q", got)
	}
}

func TestWriteResultColsBoolAsTiny(t *testing.T) {
	c, buf := newTestConn(t)
	cols := []resultCol{{name: "c_bool", typ: mysqlTypeTiny, charset: charsetBinary, length: 4}}
	rows := [][]sql.NullString{
		{{String: "true", Valid: true}},
		{{String: "false", Valid: true}},
		{{}},
	}
	if err := c.writeResultCols(cols, rows); err != nil {
		t.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatal(err)
	}
	pkts := readTestPackets(t, buf.Bytes())
	// column count + def + EOF + 3 rows + EOF
	if len(pkts) != 7 {
		t.Fatalf("packets=%d, want 7", len(pkts))
	}
	wantRows := []string{"1", "0", "NULL"}
	for i, want := range wantRows {
		pkt := pkts[3+i]
		if want == "NULL" {
			if len(pkt) != 1 || pkt[0] != 0xfb {
				t.Fatalf("row[%d]=%v, want NULL", i, pkt)
			}
			continue
		}
		v, rest, ok := readLenenc(pkt)
		if !ok || len(rest) != 0 || string(v) != want {
			t.Fatalf("row[%d]=%q rest=%v, want %q", i, v, rest, want)
		}
	}
}

func TestAppendBinaryFieldBool(t *testing.T) {
	col := resultCol{typ: mysqlTypeTiny}
	for _, tt := range []struct {
		in   string
		want byte
	}{
		{"true", 1},
		{"false", 0},
		{"t", 1},
		{"f", 0},
		{"1", 1},
		{"0", 0},
	} {
		got, err := appendBinaryField(nil, col, tt.in)
		if err != nil || len(got) != 1 || got[0] != tt.want {
			t.Fatalf("appendBinaryField(%q)=%v err=%v, want [%d]", tt.in, got, err, tt.want)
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
		{"BOOL", mysqlTypeTiny},
		{"BOOLEAN", mysqlTypeTiny},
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

func TestNormalizeDBTypeNameClickHouse(t *testing.T) {
	tests := []struct {
		in       string
		want     string
		unsigned bool
	}{
		{"UInt64", "BIGINT", true},
		{"Int32", "INT", false},
		{"Decimal(18, 4)", "DECIMAL", false},
		{"Nullable(String)", "TEXT", false},
		{"Nullable(Int32)", "INT", false},
		{"FixedString(8)", "CHAR", false},
		{"DateTime64(3)", "DATETIME", false},
		{"Float64", "DOUBLE", false},
		{"Bool", "BOOL", false},
		{"LowCardinality(String)", "TEXT", false},
		{"UNSIGNED BIGINT", "BIGINT", true},
	}
	for _, tt := range tests {
		got, unsigned := normalizeDBTypeName(tt.in)
		if got != tt.want || unsigned != tt.unsigned {
			t.Fatalf("%s: got %s/%v, want %s/%v", tt.in, got, unsigned, tt.want, tt.unsigned)
		}
		typ, _, _, _, _ := mysqlColDef(got)
		if typ == mysqlTypeVarString && tt.want != "VARCHAR" {
			t.Fatalf("%s: mysqlColDef(%s) still VARCHAR", tt.in, got)
		}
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
