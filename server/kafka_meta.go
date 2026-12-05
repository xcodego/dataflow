package server

import (
	"context"
	"database/sql"
	"strings"

	"dataflow/app"
)

// kafkaColumnMeta 是消息表的固定列（与 SELECT * / PEEK / CONSUME 一致），供 Navicat 等客户端打开表。
var kafkaColumnMeta = []struct {
	name string
	typ  string
	null string // YES / NO
}{
	{"topic", "varchar(255)", "NO"},
	{"partition", "int", "NO"},
	{"offset", "bigint", "NO"},
	{"key", "text", "YES"},
	{"value", "text", "NO"},
}

// forwardKafkaShow 处理 SHOW CREATE TABLE / SHOW [FULL] COLUMNS / SHOW INDEX（由 showForward 转入）。
func (c *conn) forwardKafkaShow(ctx context.Context, db *app.Database, p *parser) error {
	if p.kw("CREATE") {
		if !p.kw("TABLE") {
			return newErr(1105, "HY000", "unsupported SHOW statement on kafka")
		}
		name, err := kafkaTopicName(p)
		if err != nil {
			return err
		}
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		if err := kafkaTopicMustExist(ctx, db, name); err != nil {
			return err
		}
		var b strings.Builder
		b.WriteString("CREATE TABLE ")
		b.WriteString(sqlIdent(name))
		b.WriteString(" (\n")
		for i, col := range kafkaColumnMeta {
			if i > 0 {
				b.WriteString(",\n")
			}
			b.WriteString("  ")
			b.WriteString(sqlIdent(col.name))
			b.WriteString(" ")
			b.WriteString(col.typ)
			if col.null == "YES" {
				b.WriteString(" DEFAULT NULL")
			} else {
				b.WriteString(" NOT NULL")
			}
		}
		b.WriteString("\n) ENGINE=Kafka DEFAULT CHARSET=utf8mb4")
		return c.writeResultSet([]string{"Table", "Create Table"},
			[][]sql.NullString{{{String: name, Valid: true}, {String: b.String(), Valid: true}}})
	}

	isIndex := p.kw("INDEX", "INDEXES", "KEYS")
	full := false
	if !isIndex {
		full = p.kw("FULL")
		if !p.kw("COLUMNS", "FIELDS") {
			return newErr(1105, "HY000", "unsupported SHOW statement on kafka")
		}
	}
	if !p.kw("FROM", "IN") {
		return syntaxErr(p.peek().text)
	}
	name, err := kafkaTopicName(p)
	if err != nil {
		return err
	}
	if p.kw("FROM", "IN") {
		t := p.next()
		if !isIdentToken(t) || t.text == "" {
			return syntaxErr(t.text)
		}
		if !strings.EqualFold(t.text, db.Name) {
			return newErr(1049, "42000", "Unknown database '%s'", t.text)
		}
	}
	if isIndex {
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.require(ctx, permRead); err != nil {
			return err
		}
		return c.writeResultSet(showIndexCols, nil)
	}
	var like string
	hasLike := false
	if p.kw("LIKE") {
		t := p.next()
		if t.kind != 's' {
			return syntaxErr(t.text)
		}
		like, hasLike = t.text, true
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	if err := kafkaTopicMustExist(ctx, db, name); err != nil {
		return err
	}
	return c.writeKafkaColumns(full, like, hasLike)
}

// describeKafka 处理 DESCRIBE|DESC [db.]topic，结果同 SHOW COLUMNS。
func (c *conn) describeKafka(ctx context.Context, db *app.Database, p *parser) error {
	name, err := kafkaTopicName(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	if err := kafkaTopicMustExist(ctx, db, name); err != nil {
		return err
	}
	return c.writeKafkaColumns(false, "", false)
}

func (c *conn) writeKafkaColumns(full bool, like string, hasLike bool) error {
	var re interface{ MatchString(string) bool }
	if hasLike {
		re = likeRegexp(like)
	}
	head := []string{"Field", "Type", "Null", "Key", "Default", "Extra"}
	if full {
		head = []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}
	}
	s := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
	rows := make([][]sql.NullString, 0, len(kafkaColumnMeta))
	for _, col := range kafkaColumnMeta {
		if re != nil && !re.MatchString(col.name) {
			continue
		}
		if !full {
			rows = append(rows, []sql.NullString{s(col.name), s(col.typ), s(col.null), s(""), {}, s("")})
			continue
		}
		var collation sql.NullString
		if strings.HasPrefix(col.typ, "varchar") || col.typ == "text" {
			collation = s("utf8mb4_bin")
		}
		rows = append(rows, []sql.NullString{
			s(col.name), s(col.typ), collation, s(col.null), s(""), {}, s(""), s("select"), s(""),
		})
	}
	return c.writeResultSet(head, rows)
}

func kafkaTopicMustExist(ctx context.Context, db *app.Database, topic string) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	_, err := kafkaTopicPartitions(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	return nil
}
