package server

import (
	"strings"
	"testing"
)

func TestCheckKafka(t *testing.T) {
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })

	tests := []struct {
		cmd      string
		need     perm
		wantCode uint16
	}{
		{"TOPICS", permRead, 0},
		{"topics", permRead, 0},
		{"TOPICS x", perm{}, 1064},
		{"PRODUCE t v", permWrite, 0},
		{"PRODUCE t k v", permWrite, 0},
		{"PRODUCE t", perm{}, 1064},
		{"PRODUCE", perm{}, 1064},
		{"CONSUME t 1", permRead, 0},
		{"CONSUME t 0 5", permRead, 0},
		{"CONSUME t 0", perm{}, 1064},
		{"CONSUME t -1", perm{}, 1064},
		{"CONSUME t x", perm{}, 1064},
		{"CONSUME t -1 5", perm{}, 1064},
		{"CONSUME t 101", perm{}, 1105},
		{"CONSUME", perm{}, 1064},
		{"SELECT * FROM t", perm{}, 1064},
		{"INSERT INTO t VALUES (1)", perm{}, 1064},
		{"GET k", perm{}, 1064},
		{"NOPE", perm{}, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.cmd, func(t *testing.T) {
			got, err := checkKafka(strings.Fields(tt.cmd))
			if code := errCode(err); code != tt.wantCode {
				t.Fatalf("checkKafka(%q) code = %d (%v), want %d", tt.cmd, code, err, tt.wantCode)
			}
			if tt.wantCode == 0 && got != tt.need {
				t.Errorf("checkKafka(%q) = %v, want %v", tt.cmd, got, tt.need)
			}
		})
	}
	if _, err := checkKafka([]string{"PRODUCE", "", "v"}); errCode(err) != 1064 {
		t.Errorf("empty topic: %v", err)
	}
	if _, err := checkKafka([]string{"CONSUME", "", "1"}); errCode(err) != 1064 {
		t.Errorf("empty consume topic: %v", err)
	}
}
