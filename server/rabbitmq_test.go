package server

import (
	"strings"
	"testing"
)

func TestCheckRabbit(t *testing.T) {
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })

	tests := []struct {
		cmd      string
		need     perm
		wantCode uint16
	}{
		{"QUEUES", permRead, 0},
		{"queues", permRead, 0},
		{"QUEUES x", perm{}, 1064},
		{"PUBLISH q v", permWrite, 0},
		{"PUBLISH ex rk v", permWrite, 0},
		{"PUBLISH q", perm{}, 1064},
		{"PUBLISH", perm{}, 1064},
		{"CONSUME q 1", permRead, 0},
		{"CONSUME q 0", perm{}, 1064},
		{"CONSUME q -1", perm{}, 1064},
		{"CONSUME q x", perm{}, 1064},
		{"CONSUME q 101", perm{}, 1105},
		{"CONSUME q", perm{}, 1064},
		{"CONSUME", perm{}, 1064},
		{"SELECT * FROM t", perm{}, 1064},
		{"TOPICS", perm{}, 1064},
		{"PRODUCE t v", perm{}, 1064},
		{"GET k", perm{}, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.cmd, func(t *testing.T) {
			got, err := checkRabbit(strings.Fields(tt.cmd))
			if code := errCode(err); code != tt.wantCode {
				t.Fatalf("checkRabbit(%q) code = %d (%v), want %d", tt.cmd, code, err, tt.wantCode)
			}
			if tt.wantCode == 0 && got != tt.need {
				t.Errorf("checkRabbit(%q) = %v, want %v", tt.cmd, got, tt.need)
			}
		})
	}
	if _, err := checkRabbit([]string{"PUBLISH", "", "v"}); errCode(err) != 1064 {
		t.Errorf("empty queue: %v", err)
	}
	if _, err := checkRabbit([]string{"CONSUME", "", "1"}); errCode(err) != 1064 {
		t.Errorf("empty consume queue: %v", err)
	}
}
