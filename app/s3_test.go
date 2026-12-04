package app

import (
	"strings"
	"testing"
	"time"
)

func TestOpenS3AWS(t *testing.T) {
	c := DBConfig{Name: "s3", Type: "s3", User: "AKIA", Password: "secret",
		Options: map[string]string{"region": "ap-northeast-1", "read_timeout": "7"}}
	s, err := openS3(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Region != "ap-northeast-1" || s.Endpoint != "" {
		t.Errorf("aws s3: region=%s endpoint=%s", s.Region, s.Endpoint)
	}
	if s.HTTP.Timeout != 7*time.Second {
		t.Errorf("timeout = %v", s.HTTP.Timeout)
	}
}

func TestOpenS3CustomEndpoint(t *testing.T) {
	c := DBConfig{Name: "minio", Type: "s3", Host: "127.0.0.1", Port: 9100, User: "root", Password: "p",
		Options: map[string]string{"region": "us-east-1"}}
	s, err := openS3(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Endpoint != "http://127.0.0.1:9100" {
		t.Errorf("endpoint = %s", s.Endpoint)
	}
	c.Options["path_style"] = "off"
	s2, err := openS3(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	c.Options["path_style"] = "maybe"
	if _, err := openS3(c, nil); err == nil || !strings.Contains(err.Error(), "path_style") {
		t.Errorf("want path_style error, got %v", err)
	}
}
