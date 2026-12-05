package server

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestKillByIDUnknown(t *testing.T) {
	c, buf := newTestConn(t)
	err := c.killByID(99999, false)
	if errCode(err) != 1094 {
		t.Fatalf("code = %d (%v), want 1094", errCode(err), err)
	}
	if buf.Len() != 0 {
		t.Fatalf("unexpected write before error: %v", buf.Bytes())
	}
}

func TestKillQueryCancels(t *testing.T) {
	killer, buf := newTestConn(t)
	killer.id = 1

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	target := &conn{nc: server, id: 42}
	connsMu.Lock()
	byID[42] = target
	connsMu.Unlock()
	t.Cleanup(func() {
		connsMu.Lock()
		delete(byID, 42)
		connsMu.Unlock()
	})

	ctx, cancel := context.WithCancel(context.Background())
	target.setQueryCancel(cancel)

	if err := killer.killByID(42, true); err != nil {
		t.Fatal(err)
	}
	if err := killer.w.Flush(); err != nil {
		t.Fatal(err)
	}
	pkts := readTestPackets(t, buf.Bytes())
	if len(pkts) != 1 || pkts[0][0] != 0x00 {
		t.Fatalf("want OK packet, got %v", pkts)
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("target query was not canceled")
	}
	// QUERY 不断开连接：对端仍可读
	readDone := make(chan error, 1)
	go func() {
		var b [1]byte
		_, err := server.Read(b[:])
		readDone <- err
	}()
	if _, err := client.Write([]byte{1}); err != nil {
		t.Fatalf("pipe should still be open: %v", err)
	}
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("QUERY kill closed the connection: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read timed out")
	}
}

func TestKillConnectionCloses(t *testing.T) {
	killer, buf := newTestConn(t)
	killer.id = 1

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close() })
	target := &conn{nc: server, id: 43}
	connsMu.Lock()
	byID[43] = target
	connsMu.Unlock()
	t.Cleanup(func() {
		connsMu.Lock()
		delete(byID, 43)
		connsMu.Unlock()
	})

	ctx, cancel := context.WithCancel(context.Background())
	target.setQueryCancel(cancel)

	if err := killer.killByID(43, false); err != nil {
		t.Fatal(err)
	}
	if err := killer.w.Flush(); err != nil {
		t.Fatal(err)
	}
	pkts := readTestPackets(t, buf.Bytes())
	if len(pkts) != 1 || pkts[0][0] != 0x00 {
		t.Fatalf("want OK packet, got %v", pkts)
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("target query was not canceled")
	}
	_ = client.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	var b [1]byte
	if _, err := client.Read(b[:]); err == nil {
		t.Fatal("expected closed pipe after KILL CONNECTION")
	}
}

func TestKillStmtSyntax(t *testing.T) {
	c, _ := newTestConn(t)
	for _, sql := range []string{"KILL", "KILL x", "KILL QUERY", "KILL 1 extra"} {
		toks, err := tokenize(sql)
		if err != nil {
			t.Fatalf("%s: tokenize: %v", sql, err)
		}
		p := &parser{toks: toks}
		if !p.kw("KILL") {
			t.Fatalf("%s: expected KILL", sql)
		}
		if err := c.killStmt(context.Background(), p); errCode(err) != 1064 {
			t.Fatalf("%s: code = %d (%v), want 1064", sql, errCode(err), err)
		}
	}
}
