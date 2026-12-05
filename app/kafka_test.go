package app

import (
	"context"
	"net"
	"reflect"
	"testing"
	"time"
)

func TestSplitHostPorts(t *testing.T) {
	tests := []struct {
		host string
		port int
		want []string
	}{
		{"", 9092, nil},
		{"broker", 9092, []string{"broker:9092"}},
		{"a:9092,b:9094", 9092, []string{"a:9092", "b:9094"}},
		{" a , b:1 ", 9092, []string{"a:9092", "b:1"}},
		{"[::1]:9092", 9092, []string{"[::1]:9092"}},
		{"127.0.0.1:5672,127.0.0.1:5673", 5672, []string{"127.0.0.1:5672", "127.0.0.1:5673"}},
	}
	for _, tt := range tests {
		got := splitHostPorts(tt.host, tt.port)
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("splitHostPorts(%q, %d) = %v, want %v", tt.host, tt.port, got, tt.want)
		}
	}
}

// broker 通告内网主机名 internal.invalid（解析不了），只有 host_from 把它换成 127.0.0.1 才能拨通。
func TestOpenKafkaHostMap(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	k, err := openKafka(DBConfig{Name: "k", Type: "kafka", Host: addr, Port: 9092,
		Options: map[string]string{"host_from": "internal.invalid", "host_to": "127.0.0.1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	// Dialer（元数据、消费）与 Transport（生产）都应经过地址替换
	conn, err := k.Dialer.DialFunc(ctx, "tcp", addr)
	if err != nil {
		t.Fatalf("dialer: %v", err)
	}
	conn.Close()
	conn, err = k.Transport.Dial(ctx, "tcp", addr)
	if err != nil {
		t.Fatalf("transport: %v", err)
	}
	conn.Close()
}

func TestOpenKafkaWithoutHostMap(t *testing.T) {
	k, err := openKafka(DBConfig{Name: "k", Type: "kafka", Host: "127.0.0.1:9092", Port: 9092}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	if k.Dialer.DialFunc != nil {
		t.Error("DialFunc set without host_from/host_to")
	}
}
