package server

import "testing"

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
