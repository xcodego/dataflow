package app

import (
	"testing"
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
	if r.uri.Scheme != "amqp" || r.uri.Username != "root" {
		t.Errorf("uri = %+v", r.uri)
	}
}
