package app

import (
	"context"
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
