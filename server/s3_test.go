package server

import (
	"strings"
	"testing"
)

func TestCheckS3(t *testing.T) {
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })

	tests := []struct {
		cmd      string
		need     perm
		wantCode uint16
	}{
		{"BUCKETS", permRead, 0},
		{"buckets", permRead, 0},
		{"BUCKETS x", perm{}, 1064},
		{"LS b", permRead, 0},
		{"LS b pref", permRead, 0},
		{"LS b 10", permRead, 0},
		{"LS b pref 10", permRead, 0},
		{"LS b pref 101", perm{}, 1105},
		{"LS b 101", perm{}, 1105},
		{"LS", perm{}, 1064},
		{"GET b k", permRead, 0},
		{"GET b", perm{}, 1064},
		{"PUT b k v", permWrite, 0},
		{"PUT b k", perm{}, 1064},
		{"RM b k", permWrite, 0},
		{"RM b", perm{}, 1064},
		{"DELETE b k", perm{}, 1064}, // SQL keyword
		{"SELECT * FROM t", perm{}, 1064},
		{"QUEUES", perm{}, 1064},
	}
	for _, tt := range tests {
		t.Run(tt.cmd, func(t *testing.T) {
			got, err := checkS3(strings.Fields(tt.cmd))
			if code := errCode(err); code != tt.wantCode {
				t.Fatalf("checkS3(%q) code = %d (%v), want %d", tt.cmd, code, err, tt.wantCode)
			}
			if tt.wantCode == 0 && got != tt.need {
				t.Errorf("checkS3(%q) = %v, want %v", tt.cmd, got, tt.need)
			}
		})
	}
	if _, err := checkS3([]string{"GET", "", "k"}); errCode(err) != 1064 {
		t.Errorf("empty bucket: %v", err)
	}
	big := strings.Repeat("x", s3MaxObjectBytes+1)
	if _, err := checkS3([]string{"PUT", "b", "k", big}); errCode(err) != 1105 {
		t.Errorf("oversized put: %v", err)
	}
}
