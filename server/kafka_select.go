package server

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
)

// kafkaSelectColumns 是 SELECT * 展开顺序，与 PEEK / CONSUME 结果列一致。
var kafkaSelectColumns = []string{"topic", "partition", "offset", "key", "value"}

type kafkaSelectItem struct {
	name string // 结果列名
	col  string // 底层列：topic / partition / offset / key / value / consumer
}

// selectKafka 支持两类 SELECT：
//
// 读消息（对齐 PEEK）：
//
//	SELECT * | col [AS alias], ...
//	FROM [db.]topic
//	[WHERE partition = n]
//	LIMIT n | LIMIT m, n | LIMIT n OFFSET m
//
// 列只允许 topic、partition、offset、key、value。WHERE 只支持 partition = n（默认 0）。
//
// 列 consumer（不可与消息列混用）：
//
//	SELECT consumer [AS alias] FROM [db.]topic LIMIT ...
//
// 列出与该 topic 相关的 consumer group（组成员订阅/分配了该 topic，或对其有已提交 offset）。
// 不支持 WHERE。两组都必须带 LIMIT；不支持 ORDER BY / JOIN / GROUP BY / DISTINCT / 表达式。
// 需要 READ；内部 topic（__ 前缀）不允许。
func (c *conn) selectKafka(ctx context.Context, db *app.Database, p *parser) error {
	if p.kw("DISTINCT") {
		return newErr(1105, "HY000", "DISTINCT is not supported on kafka")
	}
	items, err := parseKafkaSelectItems(p)
	if err != nil {
		return err
	}
	consumerMode, err := kafkaSelectMode(items)
	if err != nil {
		return err
	}
	if !p.kw("FROM") {
		return syntaxErr(p.peek().text)
	}
	topic, err := kafkaTopicName(p)
	if err != nil {
		return err
	}
	partition := -1 // -1 表示读全部可用分区（Navicat 点表常用 SELECT * FROM db.topic LIMIT 0,n）
	if p.kw("WHERE") {
		if consumerMode {
			return newErr(1105, "HY000", "WHERE is not supported on SELECT consumer")
		}
		partition, err = parseKafkaSelectWhere(p)
		if err != nil {
			return err
		}
	}
	if p.kw("ORDER") {
		return newErr(1105, "HY000", "ORDER BY is not supported on kafka")
	}
	if !p.kw("LIMIT") {
		return newErr(1105, "HY000", "SELECT must have a LIMIT clause, limit is at most %d", maxLimit.cur.Load())
	}
	if err := checkLimit(p.toks[p.pos:]); err != nil {
		return err
	}
	from, size, err := parseLimitNums(p)
	if err != nil {
		return err
	}
	if !p.done() {
		t := p.peek()
		if t.kind == 'w' {
			switch strings.ToUpper(t.text) {
			case "GROUP", "HAVING", "JOIN", "INNER", "LEFT", "RIGHT", "CROSS", "NATURAL", "UNION":
				return newErr(1105, "HY000", "%s is not supported on kafka", strings.ToUpper(t.text))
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
	if consumerMode {
		return c.selectKafkaConsumers(ctx, db, topic, items, names, from, size)
	}
	return c.selectKafkaMessages(ctx, db, topic, partition, items, names, from, size)
}

func kafkaSelectMode(items []kafkaSelectItem) (consumer bool, err error) {
	var hasConsumer, hasMessage bool
	for _, it := range items {
		if it.col == "consumer" {
			hasConsumer = true
		} else {
			hasMessage = true
		}
	}
	if hasConsumer && hasMessage {
		return false, newErr(1105, "HY000", "column 'consumer' cannot be mixed with message columns on kafka")
	}
	return hasConsumer, nil
}

func (c *conn) selectKafkaConsumers(ctx context.Context, db *app.Database, topic string, items []kafkaSelectItem, names []string, from, size uint64) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	groups, err := kafkaListConsumers(qctx, db, topic)
	if err != nil {
		if errors.Is(err, kafka.UnknownTopicOrPartition) {
			return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, topic)
		}
		return newErr(1105, "HY000", "select consumer on database '%s': %s", db.Name, err.Error())
	}
	if from >= uint64(len(groups)) {
		return c.writeResultSet(names, nil)
	}
	groups = groups[from:]
	if uint64(len(groups)) > size {
		groups = groups[:size]
	}
	rows := make([][]sql.NullString, len(groups))
	for i, g := range groups {
		row := make([]sql.NullString, len(items))
		for j := range items {
			row[j] = sql.NullString{String: g, Valid: true}
		}
		rows[i] = row
	}
	return c.writeResultSet(names, rows)
}

func (c *conn) selectKafkaMessages(ctx context.Context, db *app.Database, topic string, partition int, items []kafkaSelectItem, names []string, from, size uint64) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	parts, err := kafkaTopicPartitions(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	if partition >= 0 {
		ok := false
		for _, p := range parts {
			if p == partition {
				ok = true
				break
			}
		}
		if !ok {
			return newErr(1105, "HY000", "partition %d does not exist on topic '%s'", partition, topic)
		}
		parts = []int{partition}
	}
	skip := from
	need := size
	rows := make([][]sql.NullString, 0, need)
	for _, part := range parts {
		if need == 0 {
			break
		}
		got, err := kafkaReadPartition(qctx, db, topic, part, skip+need)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			return newErr(1105, "HY000", "select on database '%s': %s", db.Name, err.Error())
		}
		for _, msg := range got {
			if skip > 0 {
				skip--
				continue
			}
			rows = append(rows, kafkaSelectRow(topic, msg, items))
			need--
			if need == 0 {
				break
			}
		}
	}
	return c.writeResultSet(names, rows)
}

// kafkaReadPartition 从某分区起始 offset（earliest）顺序读取至多 limit 条；空分区快速返回。
func kafkaReadPartition(ctx context.Context, db *app.Database, topic string, partition int, limit uint64) ([]kafka.Message, error) {
	return kafkaReadPartitionFrom(ctx, db, topic, partition, kafka.FirstOffset, limit)
}

// kafkaReadPartitionFrom 从 startOffset 起顺序读至多 limit 条存量消息。
// startOffset 为 kafka.FirstOffset 时从日志头开始；为绝对 offset 时从该位置开始（若小于 first 则钳到 first）。
// 先读水位 [first, last)，只拉存量，避免 ReadMessage 在日志末尾阻塞等待新消息。
func kafkaReadPartitionFrom(ctx context.Context, db *app.Database, topic string, partition int, startOffset int64, limit uint64) ([]kafka.Message, error) {
	if limit == 0 {
		return nil, nil
	}
	conn, err := db.Kafka.Dialer.DialLeader(ctx, "tcp", db.Kafka.Brokers[0], topic, partition)
	if err != nil {
		return nil, err
	}
	first, last, err := conn.ReadOffsets()
	conn.Close()
	if err != nil {
		return nil, err
	}
	if first >= last {
		return nil, nil
	}
	from := first
	if startOffset != kafka.FirstOffset {
		from = startOffset
		if from < first {
			from = first
		}
	}
	if from >= last {
		return nil, nil
	}
	available := uint64(last - from)
	if available < limit {
		limit = available
	}
	// 无 GroupID 时 ReaderConfig.StartOffset 会被忽略，NewReader 固定从 FirstOffset 起步，必须 SetOffset。
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   db.Kafka.Brokers,
		Topic:     topic,
		Partition: partition,
		MinBytes:  1,
		MaxBytes:  10e6,
		Dialer:    db.Kafka.Dialer,
		MaxWait:   200 * time.Millisecond,
	})
	defer r.Close()
	if err := r.SetOffset(from); err != nil {
		return nil, err
	}
	out := make([]kafka.Message, 0, limit)
	for uint64(len(out)) < limit {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			if len(out) > 0 {
				// 已读到存量；末尾/空洞处不再等新消息
				break
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}
		out = append(out, msg)
		// 已到读水位时的高水位前一条，无需再 fetch
		if msg.Offset+1 >= last {
			break
		}
	}
	return out, nil
}

func parseKafkaSelectItems(p *parser) ([]kafkaSelectItem, error) {
	var items []kafkaSelectItem
	for {
		if p.sym("*") {
			if len(items) > 0 {
				return nil, newErr(1105, "HY000", "'*' cannot be mixed with other columns on kafka")
			}
			// SELECT * , ... 不允许；单独 * 后再跟逗号也不允许
			for _, col := range kafkaSelectColumns {
				items = append(items, kafkaSelectItem{name: col, col: col})
			}
			if p.sym(",") {
				return nil, newErr(1105, "HY000", "'*' cannot be mixed with other columns on kafka")
			}
			return items, nil
		}
		t := p.next()
		if !isIdentToken(t) || t.text == "" {
			return nil, syntaxErr(t.text)
		}
		col := t.text
		if !kafkaSelectHasCol(col) {
			return nil, newErr(1054, "42S22", "Unknown column '%s' in 'field list'", col)
		}
		name := col
		if p.kw("AS") {
			a := p.next()
			if !isIdentToken(a) || a.text == "" {
				return nil, syntaxErr(a.text)
			}
			name = a.text
		} else if isIdentToken(p.peek()) && !kafkaSelectKeyword(p.peek().text) {
			// 可选别名（无 AS）
			a := p.next()
			name = a.text
		}
		items = append(items, kafkaSelectItem{name: name, col: col})
		if !p.sym(",") {
			break
		}
	}
	if len(items) == 0 {
		return nil, syntaxErr(p.peek().text)
	}
	return items, nil
}

func kafkaSelectHasCol(name string) bool {
	if name == "consumer" {
		return true
	}
	for _, c := range kafkaSelectColumns {
		if c == name {
			return true
		}
	}
	return false
}

func kafkaSelectKeyword(s string) bool {
	switch strings.ToUpper(s) {
	case "FROM", "WHERE", "LIMIT", "ORDER", "GROUP", "HAVING", "UNION", "AS":
		return true
	}
	return false
}

// parseKafkaSelectWhere 只接受 partition = n。
func parseKafkaSelectWhere(p *parser) (int, error) {
	t := p.next()
	if !isIdentToken(t) || !strings.EqualFold(t.text, "partition") || !p.sym("=") {
		return 0, newErr(1105, "HY000", "kafka SELECT WHERE only supports partition = n")
	}
	v := p.next()
	n, err := strconv.Atoi(v.text)
	if v.kind != 'n' || err != nil || n < 0 {
		return 0, newErr(1105, "HY000", "invalid partition '%s', must be a non-negative integer", v.text)
	}
	if p.kw("AND") || p.kw("OR") {
		return 0, newErr(1105, "HY000", "kafka SELECT WHERE only supports partition = n")
	}
	return n, nil
}

// parseLimitNums 在 LIMIT 已被消费且 checkLimit 已通过后，读取 from/size。
func parseLimitNums(p *parser) (from, size uint64, err error) {
	num := func() (uint64, error) {
		t := p.next()
		n, err := strconv.ParseUint(t.text, 10, 64)
		if t.kind != 'n' || err != nil {
			return 0, syntaxErr(t.text)
		}
		return n, nil
	}
	if size, err = num(); err != nil {
		return 0, 0, err
	}
	if p.sym(",") {
		from = size
		if size, err = num(); err != nil {
			return 0, 0, err
		}
		return from, size, nil
	}
	if p.kw("OFFSET") {
		if from, err = num(); err != nil {
			return 0, 0, err
		}
	}
	return from, size, nil
}

func kafkaSelectRow(topic string, msg kafka.Message, items []kafkaSelectItem) []sql.NullString {
	vals := map[string]sql.NullString{
		"topic":     {String: topic, Valid: true},
		"partition": {String: strconv.Itoa(msg.Partition), Valid: true},
		"offset":    {String: strconv.FormatInt(msg.Offset, 10), Valid: true},
		"key":       {String: string(msg.Key), Valid: msg.Key != nil},
		"value":     {String: string(msg.Value), Valid: true},
	}
	row := make([]sql.NullString, len(items))
	for i, it := range items {
		row[i] = vals[it.col]
	}
	return row
}
