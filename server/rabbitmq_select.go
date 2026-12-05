package server

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"dataflow/app"
)

// rabbitSelectColumns 是 SELECT * 展开顺序，与 CONSUME 结果列一致。
var rabbitSelectColumns = []string{"queue", "exchange", "routing_key", "delivery_tag", "body"}

type rabbitSelectItem struct {
	name string // 结果列名
	col  string // 底层列
}

// selectRabbit 从队列头 peek 消息（不消费）：
//
//	SELECT * | col [AS alias], ...
//	FROM [db.]queue
//	LIMIT n | LIMIT m, n | LIMIT n OFFSET m
//
// 列只允许 queue、exchange、routing_key、delivery_tag、body。
// 必须带 LIMIT；offset / LIMIT 的起始位移语法接受但不生效，只取 count 条。
// 不支持 WHERE / ORDER BY / JOIN / GROUP BY / DISTINCT / 表达式。
// 需要 READ；队列不存在返回 1146。
func (c *conn) selectRabbit(ctx context.Context, db *app.Database, p *parser) error {
	if p.kw("DISTINCT") {
		return newErr(1105, "HY000", "DISTINCT is not supported on rabbitmq")
	}
	items, err := parseRabbitSelectItems(p)
	if err != nil {
		return err
	}
	if !p.kw("FROM") {
		return syntaxErr(p.peek().text)
	}
	queue, err := esIndexName(p) // [db.]queue，点分隔时取最后一段为队列名
	if err != nil {
		return err
	}
	if queue == "" {
		return newErr(1105, "HY000", "invalid queue name '%s'", queue)
	}
	if p.kw("WHERE") {
		return newErr(1105, "HY000", "WHERE is not supported on rabbitmq")
	}
	if p.kw("ORDER") {
		return newErr(1105, "HY000", "ORDER BY is not supported on rabbitmq")
	}
	if !p.kw("LIMIT") {
		return newErr(1105, "HY000", "SELECT must have a LIMIT clause, limit is at most %d", maxLimit.cur.Load())
	}
	if err := checkLimit(p.toks[p.pos:]); err != nil {
		return err
	}
	_, size, err := parseLimitNums(p) // offset 语法接受但不生效
	if err != nil {
		return err
	}
	if !p.done() {
		t := p.peek()
		if t.kind == 'w' {
			switch strings.ToUpper(t.text) {
			case "GROUP", "HAVING", "JOIN", "INNER", "LEFT", "RIGHT", "CROSS", "NATURAL", "UNION":
				return newErr(1105, "HY000", "%s is not supported on rabbitmq", strings.ToUpper(t.text))
			}
		}
		return syntaxErr(t.text)
	}
	if err := c.require(ctx, permRead); err != nil {
		return err
	}

	names := make([]string, len(items))
	for i, it := range items {
		names[i] = it.name
	}
	if size == 0 {
		return c.writeResultSet(names, nil)
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	exists, err := db.Rabbit.QueueExists(qctx, queue)
	if err != nil {
		return newErr(1105, "HY000", "select on database '%s': %s", db.Name, err.Error())
	}
	if !exists {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, queue)
	}
	msgs, err := db.Rabbit.PeekQueue(qctx, queue, int(size))
	if err != nil {
		return newErr(1105, "HY000", "select on database '%s': %s", db.Name, err.Error())
	}
	rows := make([][]sql.NullString, len(msgs))
	for i, msg := range msgs {
		rows[i] = rabbitSelectRow(queue, msg, items)
	}
	return c.writeResultSet(names, rows)
}

func parseRabbitSelectItems(p *parser) ([]rabbitSelectItem, error) {
	var items []rabbitSelectItem
	for {
		if p.sym("*") {
			if len(items) > 0 {
				return nil, newErr(1105, "HY000", "'*' cannot be mixed with other columns on rabbitmq")
			}
			for _, col := range rabbitSelectColumns {
				items = append(items, rabbitSelectItem{name: col, col: col})
			}
			if p.sym(",") {
				return nil, newErr(1105, "HY000", "'*' cannot be mixed with other columns on rabbitmq")
			}
			return items, nil
		}
		t := p.next()
		if !isIdentToken(t) || t.text == "" {
			return nil, syntaxErr(t.text)
		}
		col := t.text
		if !rabbitSelectHasCol(col) {
			return nil, newErr(1054, "42S22", "Unknown column '%s' in 'field list'", col)
		}
		name := col
		if p.kw("AS") {
			a := p.next()
			if !isIdentToken(a) || a.text == "" {
				return nil, syntaxErr(a.text)
			}
			name = a.text
		} else if isIdentToken(p.peek()) && !rabbitSelectKeyword(p.peek().text) {
			a := p.next()
			name = a.text
		}
		items = append(items, rabbitSelectItem{name: name, col: col})
		if !p.sym(",") {
			break
		}
	}
	if len(items) == 0 {
		return nil, syntaxErr(p.peek().text)
	}
	return items, nil
}

func rabbitSelectHasCol(name string) bool {
	for _, c := range rabbitSelectColumns {
		if strings.EqualFold(c, name) {
			return true
		}
	}
	return false
}

func rabbitSelectKeyword(s string) bool {
	switch strings.ToUpper(s) {
	case "FROM", "WHERE", "LIMIT", "ORDER", "GROUP", "HAVING", "UNION", "AS":
		return true
	}
	return false
}

func rabbitSelectRow(queue string, msg app.RabbitMessage, items []rabbitSelectItem) []sql.NullString {
	vals := map[string]sql.NullString{
		"queue":        {String: queue, Valid: true},
		"exchange":     {String: msg.Exchange, Valid: true},
		"routing_key":  {String: msg.RoutingKey, Valid: true},
		"delivery_tag": {String: strconv.FormatUint(msg.DeliveryTag, 10), Valid: true},
		"body":         {String: string(msg.Body), Valid: true},
	}
	row := make([]sql.NullString, len(items))
	for i, it := range items {
		for k, v := range vals {
			if strings.EqualFold(k, it.col) {
				row[i] = v
				break
			}
		}
	}
	return row
}
