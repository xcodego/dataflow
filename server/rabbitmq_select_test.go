package server

import (
	"testing"
)

func TestParseRabbitSelect(t *testing.T) {
	ok := []struct {
		sql   string
		queue string
		cols  []string
		size  uint64
	}{
		{"SELECT * FROM q LIMIT 10", "q", rabbitSelectColumns, 10},
		{"SELECT body FROM q LIMIT 0, 5", "q", []string{"body"}, 5},
		{"SELECT queue AS qname, body FROM db.q LIMIT 3 OFFSET 100", "q", []string{"qname", "body"}, 3},
		{"SELECT * FROM `my-q` LIMIT 1", "my-q", rabbitSelectColumns, 1},
	}
	for _, tt := range ok {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			t.Fatalf("%q: %v", tt.sql, err)
		}
		if !p.kw("SELECT") {
			t.Fatalf("%q: expected SELECT", tt.sql)
		}
		items, err := parseRabbitSelectItems(p)
		if err != nil {
			t.Fatalf("%q: items: %v", tt.sql, err)
		}
		if !p.kw("FROM") {
			t.Fatalf("%q: expected FROM", tt.sql)
		}
		queue, err := esIndexName(p)
		if err != nil || queue != tt.queue {
			t.Fatalf("%q: queue=%q err=%v", tt.sql, queue, err)
		}
		if !p.kw("LIMIT") {
			t.Fatalf("%q: expected LIMIT", tt.sql)
		}
		if err := checkLimit(p.toks[p.pos:]); err != nil {
			t.Fatalf("%q: checkLimit: %v", tt.sql, err)
		}
		_, size, err := parseLimitNums(p)
		if err != nil || !p.done() || size != tt.size {
			t.Fatalf("%q: size=%d err=%v done=%v", tt.sql, size, err, p.done())
		}
		if len(items) != len(tt.cols) {
			t.Fatalf("%q: items=%v want %v", tt.sql, items, tt.cols)
		}
		for i := range tt.cols {
			if items[i].name != tt.cols[i] {
				t.Errorf("%q: col[%d]=%q want %q", tt.sql, i, items[i].name, tt.cols[i])
			}
		}
	}

	bad := []struct {
		sql      string
		wantCode uint16
	}{
		{"SELECT * FROM q", 1105},
		{"SELECT * FROM q WHERE x = 1 LIMIT 1", 1105},
		{"SELECT * FROM q ORDER BY body LIMIT 1", 1105},
		{"SELECT DISTINCT * FROM q LIMIT 1", 1105},
		{"SELECT *, body FROM q LIMIT 1", 1105},
		{"SELECT nope FROM q LIMIT 1", 1054},
		{"SELECT * FROM q LIMIT 1 junk", 1064},
	}
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(1000)
	t.Cleanup(func() { maxLimit.cur.Store(old) })
	for _, tt := range bad {
		p, err := parseRabbitDDL(t, tt.sql)
		if err != nil {
			if errCode(err) != tt.wantCode {
				t.Errorf("%q: tokenize code=%d want %d", tt.sql, errCode(err), tt.wantCode)
			}
			continue
		}
		var got error
		if !p.kw("SELECT") {
			got = syntaxErr(p.peek().text)
		} else if p.kw("DISTINCT") {
			got = newErr(1105, "HY000", "DISTINCT is not supported on rabbitmq")
		} else if _, got = parseRabbitSelectItems(p); got == nil {
			if !p.kw("FROM") {
				got = syntaxErr(p.peek().text)
			} else if _, got = esIndexName(p); got == nil {
				if p.kw("WHERE") {
					got = newErr(1105, "HY000", "WHERE is not supported on rabbitmq")
				} else if p.kw("ORDER") {
					got = newErr(1105, "HY000", "ORDER BY is not supported on rabbitmq")
				} else if !p.kw("LIMIT") {
					got = newErr(1105, "HY000", "SELECT must have a LIMIT clause, limit is at most %d", maxLimit.cur.Load())
				} else if got = checkLimit(p.toks[p.pos:]); got == nil {
					if _, _, got = parseLimitNums(p); got == nil && !p.done() {
						got = syntaxErr(p.peek().text)
					}
				}
			}
		}
		if code := errCode(got); code != tt.wantCode {
			t.Errorf("%q: code=%d (%v), want %d", tt.sql, code, got, tt.wantCode)
		}
	}
}
