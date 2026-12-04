package app

import (
	"reflect"
	"testing"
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
