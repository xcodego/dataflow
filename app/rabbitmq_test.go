package app

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOpenRabbitDefaults(t *testing.T) {
	c := DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1", Port: 5672, User: "root"}
	r, err := openRabbit(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Vhost != "/" {
		t.Errorf("default vhost = %q, want /", r.Vhost)
	}
	if r.ManagementURL != "http://127.0.0.1:15672" {
		t.Errorf("management url = %s", r.ManagementURL)
	}
	if len(r.addrs) != 1 || r.addrs[0] != "127.0.0.1:5672" {
		t.Errorf("addrs = %v", r.addrs)
	}
	if r.uri.Scheme != "amqp" || r.uri.Username != "root" {
		t.Errorf("uri = %+v", r.uri)
	}
}

func TestOpenRabbitMultiAddr(t *testing.T) {
	r, err := openRabbit(DBConfig{
		Name: "rmq", Type: "rabbitmq",
		Host: "127.0.0.1:5672, 127.0.0.1:5673,127.0.0.1:5674",
		Port: 5672, User: "root", Database: "app",
		Options: map[string]string{"management_port": "15672"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	want := []string{"127.0.0.1:5672", "127.0.0.1:5673", "127.0.0.1:5674"}
	if len(r.addrs) != len(want) {
		t.Fatalf("addrs = %v, want %v", r.addrs, want)
	}
	for i := range want {
		if r.addrs[i] != want[i] {
			t.Fatalf("addrs = %v, want %v", r.addrs, want)
		}
	}
	if r.Vhost != "app" || r.ManagementURL != "http://127.0.0.1:15672" {
		t.Errorf("vhost=%s url=%s", r.Vhost, r.ManagementURL)
	}
}

func TestRabbitDialTriesAll(t *testing.T) {
	r, err := openRabbit(DBConfig{
		Host: "127.0.0.1:1,127.0.0.1:2", Port: 5672, User: "u", Password: "p",
		Options: map[string]string{"connect_timeout": "1"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = r.Ping(ctx)
	if err == nil {
		t.Fatal("expected dial failure")
	}
	msg := err.Error()
	if !strings.Contains(msg, "127.0.0.1:1") || !strings.Contains(msg, "127.0.0.1:2") {
		t.Fatalf("error should mention both addrs: %v", err)
	}
}

// 节点通告内网主机名 internal.invalid（解析不了），只有 host_from 把它换成 127.0.0.1 才能拨通。
func TestOpenRabbitHostMap(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	addr := net.JoinHostPort("internal.invalid", port)

	r, err := openRabbit(DBConfig{Name: "rmq", Type: "rabbitmq", Host: addr, Port: 5672, User: "u",
		Options: map[string]string{"host_from": "internal.invalid", "host_to": "127.0.0.1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.hostFrom != "internal.invalid" || r.hostTo != "127.0.0.1" {
		t.Fatalf("host map = %q -> %q", r.hostFrom, r.hostTo)
	}
	tr, ok := r.HTTP.Transport.(*http.Transport)
	if !ok || tr.DialContext == nil {
		t.Fatal("http transport dial missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// Management HTTP 拨号应经过地址替换
	conn, err := tr.DialContext(ctx, "tcp", addr)
	if err != nil {
		t.Fatalf("http dial: %v", err)
	}
	conn.Close()
	// AMQP Dial 同样替换：连上后因不是 AMQP 对端会失败，但错误不应是 DNS 解析失败
	err = r.Ping(ctx)
	if err == nil {
		t.Fatal("expected amqp handshake failure")
	}
	if strings.Contains(err.Error(), "no such host") || strings.Contains(err.Error(), "not know") {
		t.Fatalf("amqp dial should have remapped host: %v", err)
	}
}

func TestOpenRabbitWithoutHostMap(t *testing.T) {
	r, err := openRabbit(DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1:5672", Port: 5672, User: "u"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.hostFrom != "" || r.hostTo != "" {
		t.Errorf("host map set without options: %q -> %q", r.hostFrom, r.hostTo)
	}
}

func TestListQueuesAndExchanges(t *testing.T) {
	var gotEscaped string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotEscaped = r.URL.EscapedPath()
		u, p, ok := r.BasicAuth()
		if !ok || u != "root" || p != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch gotEscaped {
		case "/api/queues/%2F":
			io.WriteString(w, `[{"name":"q2"},{"name":"q1"}]`)
		case "/api/exchanges/%2F":
			io.WriteString(w, `[
				{"name":"","type":"direct","durable":true,"auto_delete":false,"internal":false},
				{"name":"amq.topic","type":"topic","durable":true,"auto_delete":false,"internal":false},
				{"name":"events","type":"fanout","durable":false,"auto_delete":true,"internal":true}
			]`)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, "missing")
		}
	}))
	t.Cleanup(srv.Close)

	r, err := openRabbit(DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1:5672", Port: 5672,
		User: "root", Password: "secret"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.ManagementURL = srv.URL
	r.HTTP = srv.Client()

	ctx := context.Background()
	queues, err := r.ListQueues(ctx)
	if err != nil {
		t.Fatalf("ListQueues: %v", err)
	}
	if gotEscaped != "/api/queues/%2F" {
		t.Errorf("queues path = %q", gotEscaped)
	}
	if len(queues) != 2 || queues[0] != "q2" || queues[1] != "q1" {
		t.Errorf("queues = %v", queues)
	}

	exchanges, err := r.ListExchanges(ctx)
	if err != nil {
		t.Fatalf("ListExchanges: %v", err)
	}
	if gotEscaped != "/api/exchanges/%2F" {
		t.Errorf("exchanges path = %q", gotEscaped)
	}
	want := []RabbitExchange{
		{Name: "events", Type: "fanout", AutoDelete: true, Internal: true},
	}
	if len(exchanges) != len(want) {
		t.Fatalf("exchanges = %+v, want %+v", exchanges, want)
	}
	for i := range want {
		if exchanges[i] != want[i] {
			t.Errorf("exchanges[%d] = %+v, want %+v", i, exchanges[i], want[i])
		}
	}
	if !IsBuiltinExchange("") || !IsBuiltinExchange("amq.direct") || IsBuiltinExchange("events") {
		t.Errorf("IsBuiltinExchange: empty/amq.direct should be true, events false")
	}

	r.ManagementURL = srv.URL + "/nope"
	if _, err := r.ListExchanges(ctx); err == nil {
		t.Fatal("expected management error")
	}
}

func TestQueueExistsAndDropQueue(t *testing.T) {
	var methods []string
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		paths = append(paths, r.URL.EscapedPath())
		switch {
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/orders":
			io.WriteString(w, `{"name":"orders"}`)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/missing":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodDelete && r.URL.EscapedPath() == "/api/queues/%2F/orders":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, "missing "+r.URL.EscapedPath())
		}
	}))
	t.Cleanup(srv.Close)

	r, err := openRabbit(DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1:5672", Port: 5672, User: "u"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.ManagementURL = srv.URL
	r.HTTP = srv.Client()

	ctx := context.Background()
	ok, err := r.QueueExists(ctx, "orders")
	if err != nil || !ok {
		t.Fatalf("QueueExists orders: %v %v", ok, err)
	}
	ok, err = r.QueueExists(ctx, "missing")
	if err != nil || ok {
		t.Fatalf("QueueExists missing: %v %v", ok, err)
	}

	methods, paths = nil, nil
	if err := r.DropQueue(ctx, "orders"); err != nil {
		t.Fatalf("DropQueue: %v", err)
	}
	if len(methods) != 1 || methods[0] != http.MethodDelete || paths[0] != "/api/queues/%2F/orders" {
		t.Fatalf("drop calls=%v %v", methods, paths)
	}
	if err := r.DropQueue(ctx, ""); err == nil {
		t.Fatal("expected empty queue name error")
	}
}

func TestUnbindAllQueueFromExchange(t *testing.T) {
	var methods []string
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		paths = append(paths, r.URL.EscapedPath())
		switch {
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/queues/%2F/q1/bindings":
			io.WriteString(w, `[
				{"source":"ev","destination":"q1","destination_type":"queue","routing_key":"a","properties_key":"a"},
				{"source":"other","destination":"q1","destination_type":"queue","routing_key":"x","properties_key":"x"},
				{"source":"ev","destination":"q1","destination_type":"queue","routing_key":"b","properties_key":"b"}
			]`)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.EscapedPath(), "/api/bindings/%2F/e/ev/q/q1/"):
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, "missing "+r.URL.EscapedPath())
		}
	}))
	t.Cleanup(srv.Close)

	r, err := openRabbit(DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1:5672", Port: 5672, User: "u"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.ManagementURL = srv.URL
	r.HTTP = srv.Client()

	if err := r.UnbindAllQueueFromExchange(context.Background(), "q1", "ev"); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"GET /api/queues/%2F/q1/bindings",
		"DELETE /api/bindings/%2F/e/ev/q/q1/a",
		"DELETE /api/bindings/%2F/e/ev/q/q1/b",
	}
	if len(methods) != len(want) {
		t.Fatalf("calls=%v %v, want %v", methods, paths, want)
	}
	for i, w := range want {
		got := methods[i] + " " + paths[i]
		if got != w {
			t.Errorf("call[%d]=%s, want %s", i, got, w)
		}
	}
}

func TestDropExchangeUnbindsQueues(t *testing.T) {
	var methods []string
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		paths = append(paths, r.URL.EscapedPath())
		switch {
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/exchanges/%2F/events":
			io.WriteString(w, `{"name":"events","type":"fanout","durable":true,"auto_delete":false,"internal":false}`)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/exchanges/%2F/missing":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/exchanges/%2F/events/bindings/source":
			io.WriteString(w, `[
				{"source":"events","destination":"q1","destination_type":"queue","routing_key":"rk1","properties_key":"rk1"},
				{"source":"events","destination":"other","destination_type":"exchange","routing_key":"","properties_key":"~"},
				{"source":"events","destination":"q2","destination_type":"queue","routing_key":"","properties_key":"~"}
			]`)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.EscapedPath(), "/api/bindings/%2F/e/events/q/"):
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.EscapedPath() == "/api/exchanges/%2F/events":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, "missing "+r.URL.EscapedPath())
		}
	}))
	t.Cleanup(srv.Close)

	r, err := openRabbit(DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1:5672", Port: 5672, User: "u"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.ManagementURL = srv.URL
	r.HTTP = srv.Client()

	ctx := context.Background()
	ex, err := r.GetExchange(ctx, "events")
	if err != nil || ex == nil || ex.Type != "fanout" {
		t.Fatalf("GetExchange: %+v err=%v", ex, err)
	}
	missing, err := r.GetExchange(ctx, "missing")
	if err != nil || missing != nil {
		t.Fatalf("GetExchange missing: %+v err=%v", missing, err)
	}

	if err := r.DropExchange(ctx, "amq.topic"); err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("DropExchange builtin: %v", err)
	}

	methods, paths = nil, nil
	if err := r.DropExchange(ctx, "events"); err != nil {
		t.Fatalf("DropExchange: %v", err)
	}
	want := []string{
		"GET /api/exchanges/%2F/events/bindings/source",
		"DELETE /api/bindings/%2F/e/events/q/q1/rk1",
		"DELETE /api/bindings/%2F/e/events/q/q2/~",
		"DELETE /api/exchanges/%2F/events",
	}
	if len(methods) != len(want) {
		t.Fatalf("calls=%v %v, want %v", methods, paths, want)
	}
	for i, w := range want {
		got := methods[i] + " " + paths[i]
		if got != w {
			t.Errorf("call[%d]=%s, want %s", i, got, w)
		}
	}
}
