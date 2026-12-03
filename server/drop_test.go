package server

import (
	"errors"
	"testing"
)

func parseDropSQL(t *testing.T, sql string) (*dropStmt, error) {
	t.Helper()
	toks, err := tokenize(sql)
	if err != nil {
		t.Fatalf("tokenize %q: %v", sql, err)
	}
	p := &parser{toks: toks}
	if !p.kw("DROP") {
		t.Fatalf("%q is not a DROP", sql)
	}
	return parseDropTable(p)
}

func TestParseDropTable(t *testing.T) {
	ok := []struct {
		sql      string
		table    string
		ifExists bool
	}{
		{"DROP TABLE logs", "logs", false},
		{"drop table if exists db.logs", "logs", true},
		{"DROP TABLE `logs`", "logs", false},
		{"DROP TABLE IF EXISTS `my-index`", "my-index", true},
	}
	for _, tt := range ok {
		st, err := parseDropSQL(t, tt.sql)
		if err != nil {
			t.Errorf("%q: %v", tt.sql, err)
			continue
		}
		if st.table != tt.table || st.ifExists != tt.ifExists {
			t.Errorf("%q: %+v, want table %q ifExists %v", tt.sql, st, tt.table, tt.ifExists)
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"DROP DATABASE logs", 1105},
		{"DROP INDEX logs", 1105},
		{"DROP USER u", 1105},
		{"DROP TABLE", 1064},
		{"DROP TABLE IF logs", 1064},
		{"DROP TABLE logs, other", 1105},
		{"DROP TABLE logs CASCADE", 1105},
		{"DROP TABLE logs RESTRICT", 1105},
		{"DROP TABLE logs junk", 1064},
		{"DROP TEMPORARY TABLE logs", 1105},
	}
	for _, tt := range bad {
		_, err := parseDropSQL(t, tt.sql)
		var me *mysqlError
		if err == nil || !errors.As(err, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, err, tt.code)
		}
	}
}
