package server

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
)

// checkKafka 校验 kafka 命令参数与权限。命令按空白切分（与 redis 相同，复用 splitRedisArgs）。
//
//	TOPICS
//	PRODUCE topic value
//	PRODUCE topic key value
//	PEEK topic offset count
//	PEEK topic FROM partition offset count
func checkKafka(args []string) (perm, error) {
	if len(args) == 0 {
		return perm{}, newErr(1065, "42000", "Query was empty")
	}
	cmd := strings.ToUpper(args[0])
	if _, sqlKw := sqlStmts[cmd]; sqlKw {
		return perm{}, newErr(1064, "42000", "SQL statement '%s' cannot be sent to kafka database", args[0])
	}
	switch cmd {
	case "TOPICS":
		if len(args) != 1 {
			return perm{}, newErr(1064, "42000", "TOPICS takes no arguments")
		}
		return permRead, nil
	case "PRODUCE":
		if len(args) != 3 && len(args) != 4 {
			return perm{}, newErr(1064, "42000", "PRODUCE topic [key] value")
		}
		if args[1] == "" {
			return perm{}, newErr(1064, "42000", "PRODUCE topic must not be empty")
		}
		return permWrite, nil
	case "PEEK":
		_, _, _, _, err := parseKafkaPeekArgs(args)
		if err != nil {
			return perm{}, err
		}
		return permRead, nil
	default:
		return perm{}, newErr(1064, "42000", "unknown kafka command '%s', supported: TOPICS, PRODUCE, PEEK", args[0])
	}
}

// parseKafkaPeekArgs 解析 PEEK 参数：
//
//	PEEK topic offset count                 → partition 0
//	PEEK topic FROM partition offset count
func parseKafkaPeekArgs(args []string) (topic string, partition int, offset, count int64, err error) {
	const usage = "PEEK topic offset count | PEEK topic FROM partition offset count"
	if len(args) != 4 && !(len(args) == 6 && strings.EqualFold(args[2], "FROM")) {
		return "", 0, 0, 0, newErr(1064, "42000", "%s", usage)
	}
	topic = args[1]
	if topic == "" {
		return "", 0, 0, 0, newErr(1064, "42000", "PEEK topic must not be empty")
	}
	offArg, countArg := args[2], args[3]
	if len(args) == 6 {
		p, perr := strconv.Atoi(args[3])
		if perr != nil || p < 0 {
			return "", 0, 0, 0, newErr(1064, "42000", "PEEK partition must be a non-negative integer")
		}
		partition = p
		offArg, countArg = args[4], args[5]
	}
	offset, err = strconv.ParseInt(offArg, 10, 64)
	if err != nil || offset < 0 {
		return "", 0, 0, 0, newErr(1064, "42000", "PEEK offset must be a non-negative integer")
	}
	count, err = strconv.ParseInt(countArg, 10, 64)
	if err != nil || count < 1 {
		return "", 0, 0, 0, newErr(1064, "42000", "PEEK count must be a positive integer")
	}
	if count > maxLimit.cur.Load() {
		return "", 0, 0, 0, newErr(1105, "HY000", "PEEK count %d exceeds the maximum allowed %d (max_query_limit)", count, maxLimit.cur.Load())
	}
	return topic, partition, offset, count, nil
}

// forwardKafka 把命令转发给 kafka 类型的外部库。
// CREATE / DROP / ALTER / INSERT / SELECT / CONSUME n FROM topic.group 走 SQL；
// 其余为原生命令（TOPICS / PRODUCE / PEEK）。
// KILL 由网关 alwaysGateway 处理，不会进入此路径。
func (c *conn) forwardKafka(ctx context.Context, db *app.Database, text string, toks []token, lexErr error) error {
	if len(toks) > 0 && toks[0].kind == 'w' {
		switch strings.ToUpper(toks[0].text) {
		case "CREATE", "DROP", "ALTER":
			if lexErr != nil {
				return lexErr
			}
			return c.forwardKafkaDDL(ctx, db, toks)
		case "INSERT":
			if lexErr != nil {
				return lexErr
			}
			p := &parser{toks: toks}
			if !p.kw("INSERT") {
				return newErr(1064, "42000", "expected INSERT")
			}
			return c.insertKafka(ctx, db, p)
		case "SELECT":
			if lexErr != nil {
				return lexErr
			}
			p := &parser{toks: toks}
			if !p.kw("SELECT") {
				return newErr(1064, "42000", "expected SELECT")
			}
			return c.selectKafka(ctx, db, p)
		case "CONSUME":
			// 仅 CONSUME n FROM topic.group [COMMIT]；按分区 peek 用 PEEK。
			if !isKafkaConsumeFromGroup(toks) {
				return newErr(1064, "42000", "CONSUME n FROM topic.group [COMMIT]; for partition peek use PEEK topic offset count | PEEK topic FROM partition offset count")
			}
			if lexErr != nil {
				return lexErr
			}
			return c.consumeKafkaFromGroup(ctx, db, &parser{toks: toks})
		case "DESCRIBE", "DESC":
			if lexErr != nil {
				return lexErr
			}
			p := &parser{toks: toks}
			p.next() // DESCRIBE|DESC
			return c.describeKafka(ctx, db, p)
		case "SHOW":
			if lexErr != nil {
				return lexErr
			}
			p := &parser{toks: toks}
			if !p.kw("SHOW") {
				return newErr(1064, "42000", "expected SHOW")
			}
			return c.forwardKafkaShow(ctx, db, p)
		}
	}
	args, err := splitRedisArgs(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";")))
	if err != nil {
		return err
	}
	need, err := checkKafka(args)
	if err != nil {
		return err
	}
	if err := c.require(ctx, need); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()

	switch strings.ToUpper(args[0]) {
	case "TOPICS":
		return c.kafkaTopics(qctx, db)
	case "PRODUCE":
		topic := args[1]
		key, value := "", args[2]
		if len(args) == 4 {
			key, value = args[2], args[3]
		}
		return c.kafkaProduce(qctx, db, topic, key, value)
	case "PEEK":
		topic, partition, offset, count, _ := parseKafkaPeekArgs(args)
		return c.kafkaPeek(qctx, db, topic, partition, offset, int(count))
	default:
		return newErr(1064, "42000", "unknown kafka command '%s'", args[0])
	}
}

func (c *conn) kafkaTopics(ctx context.Context, db *app.Database) error {
	conn, err := db.Kafka.Dialer.DialContext(ctx, "tcp", db.Kafka.Brokers[0])
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	defer conn.Close()
	parts, err := conn.ReadPartitions()
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	seen := map[string]struct{}{}
	var names []string
	for _, p := range parts {
		if _, ok := seen[p.Topic]; ok {
			continue
		}
		seen[p.Topic] = struct{}{}
		names = append(names, p.Topic)
	}
	slices.Sort(names)
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		rows[i] = []sql.NullString{{String: name, Valid: true}}
	}
	return c.writeResultSet([]string{"topic"}, rows)
}

func (c *conn) kafkaProduce(ctx context.Context, db *app.Database, topic, key, value string) error {
	w := &kafka.Writer{
		Addr:         kafka.TCP(db.Kafka.Brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		Transport:    db.Kafka.Transport,
		RequiredAcks: kafka.RequireOne,
		BatchSize:    1,
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,
	}
	defer w.Close()
	msg := kafka.Message{Value: []byte(value)}
	if key != "" {
		msg.Key = []byte(key)
	}
	var written kafka.Message
	w.Completion = func(messages []kafka.Message, err error) {
		if err == nil && len(messages) > 0 {
			written = messages[0]
		}
	}
	if err := w.WriteMessages(ctx, msg); err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	return c.writeResultSet([]string{"topic", "partition", "offset"}, [][]sql.NullString{{
		{String: topic, Valid: true},
		{String: strconv.Itoa(written.Partition), Valid: true},
		{String: strconv.FormatInt(written.Offset, 10), Valid: true},
	}})
}

// kafkaPeek 从指定分区的绝对 offset 起读至多 count 条（不提交 offset，不使用 consumer group）。
// offset 小于日志头时钳到 earliest。
func (c *conn) kafkaPeek(ctx context.Context, db *app.Database, topic string, partition int, startOffset int64, count int) error {
	if count <= 0 {
		return c.writeResultSet([]string{"topic", "partition", "offset", "key", "value"}, nil)
	}
	msgs, err := kafkaReadPartitionFrom(ctx, db, topic, partition, startOffset, uint64(count))
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	rows := make([][]sql.NullString, 0, len(msgs))
	for _, msg := range msgs {
		rows = append(rows, []sql.NullString{
			{String: topic, Valid: true},
			{String: strconv.Itoa(msg.Partition), Valid: true},
			{String: strconv.FormatInt(msg.Offset, 10), Valid: true},
			{String: string(msg.Key), Valid: msg.Key != nil},
			{String: string(msg.Value), Valid: true},
		})
	}
	return c.writeResultSet([]string{"topic", "partition", "offset", "key", "value"}, rows)
}

// kafkaTopicStatusCols 是 SHOW TABLES / SHOW TABLE STATUS（不带 topic）的列：每个 topic 一行详情。
var kafkaTopicStatusCols = []string{
	"topic", "partitions", "replicas", "messages",
	"retention_ms", "retention_bytes", "cleanup_policy",
}

// showKafkaTopics 处理 kafka 库的 SHOW [FULL] TABLES / SHOW TABLE STATUS：topic 当作表。
// SHOW TABLES / SHOW TABLE STATUS（不带表名）返回各 topic 详情；SHOW TABLE STATUS topic 返回该 topic 的 consumer group 详情。
func (c *conn) showKafkaTopics(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool, table string) error {
	if status && table != "" {
		return c.showKafkaTopicConsumers(ctx, db, table)
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	conn, err := db.Kafka.Dialer.DialContext(qctx, "tcp", db.Kafka.Brokers[0])
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	defer conn.Close()
	parts, err := conn.ReadPartitions()
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	byTopic := map[string][]kafka.Partition{}
	var names []string
	for _, p := range parts {
		// 以 __ 开头的是 Kafka 内部 topic（如 __consumer_offsets），不当作表
		if strings.HasPrefix(p.Topic, "__") {
			continue
		}
		if _, ok := byTopic[p.Topic]; !ok {
			names = append(names, p.Topic)
		}
		byTopic[p.Topic] = append(byTopic[p.Topic], p)
	}
	slices.Sort(names)
	if hasLike {
		re := likeRegexp(like)
		filtered := names[:0]
		for _, name := range names {
			if re.MatchString(name) {
				filtered = append(filtered, name)
			}
		}
		names = filtered
	}
	rows, err := kafkaTopicStatusRows(qctx, db, names, byTopic)
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	return c.writeResultSet(kafkaTopicStatusCols, rows)
}

// kafkaTopicStatusRows 为 SHOW TABLES / SHOW TABLE STATUS（不带 topic）生成每个 topic 一行详情。
func kafkaTopicStatusRows(ctx context.Context, db *app.Database, names []string, byTopic map[string][]kafka.Partition) ([][]sql.NullString, error) {
	if len(names) == 0 {
		return nil, nil
	}
	cfgs, err := kafkaTopicConfigs(ctx, db, names)
	if err != nil {
		return nil, err
	}
	msgs, err := kafkaTopicMessageCounts(ctx, db, names, byTopic)
	if err != nil {
		return nil, err
	}
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		ps := byTopic[name]
		row := make([]sql.NullString, len(kafkaTopicStatusCols))
		row[0] = sql.NullString{String: name, Valid: true}
		row[1] = sql.NullString{String: strconv.Itoa(len(ps)), Valid: true}
		if len(ps) > 0 {
			row[2] = sql.NullString{String: strconv.Itoa(len(ps[0].Replicas)), Valid: true}
		}
		if n, ok := msgs[name]; ok {
			row[3] = sql.NullString{String: strconv.FormatInt(n, 10), Valid: true}
		}
		if c := cfgs[name]; c != nil {
			if v, ok := c["retention.ms"]; ok {
				row[4] = sql.NullString{String: formatKafkaRetentionMs(v), Valid: true}
			}
			if v, ok := c["retention.bytes"]; ok {
				row[5] = sql.NullString{String: formatKafkaRetentionBytes(v), Valid: true}
			}
			if v, ok := c["cleanup.policy"]; ok {
				row[6] = sql.NullString{String: v, Valid: true}
			}
		}
		rows[i] = row
	}
	return rows, nil
}

// formatKafkaRetentionMs 把 retention.ms 转成易读时长（如 7d、1h30m）；-1 为 unlimited。
func formatKafkaRetentionMs(s string) string {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return s
	}
	if n < 0 {
		return "unlimited"
	}
	if n == 0 {
		return "0ms"
	}
	type unit struct {
		name string
		ms   int64
	}
	units := []unit{{"d", 86400000}, {"h", 3600000}, {"m", 60000}, {"s", 1000}}
	var b strings.Builder
	rest := n
	for _, u := range units {
		if rest < u.ms {
			continue
		}
		v := rest / u.ms
		rest %= u.ms
		b.WriteString(strconv.FormatInt(v, 10))
		b.WriteString(u.name)
	}
	if rest > 0 || b.Len() == 0 {
		b.WriteString(strconv.FormatInt(rest, 10))
		b.WriteString("ms")
	}
	return b.String()
}

// formatKafkaRetentionBytes 把 retention.bytes 转成易读大小（如 1GiB、512MiB）；-1 为 unlimited。
func formatKafkaRetentionBytes(s string) string {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return s
	}
	if n < 0 {
		return "unlimited"
	}
	if n == 0 {
		return "0B"
	}
	const (
		kib = 1024
		mib = kib * 1024
		gib = mib * 1024
		tib = gib * 1024
	)
	switch {
	case n >= tib && n%tib == 0:
		return strconv.FormatInt(n/tib, 10) + "TiB"
	case n >= tib:
		return trimFloat(float64(n)/float64(tib)) + "TiB"
	case n >= gib && n%gib == 0:
		return strconv.FormatInt(n/gib, 10) + "GiB"
	case n >= gib:
		return trimFloat(float64(n)/float64(gib)) + "GiB"
	case n >= mib && n%mib == 0:
		return strconv.FormatInt(n/mib, 10) + "MiB"
	case n >= mib:
		return trimFloat(float64(n)/float64(mib)) + "MiB"
	case n >= kib && n%kib == 0:
		return strconv.FormatInt(n/kib, 10) + "KiB"
	case n >= kib:
		return trimFloat(float64(n)/float64(kib)) + "KiB"
	default:
		return strconv.FormatInt(n, 10) + "B"
	}
}

func trimFloat(v float64) string {
	s := fmt.Sprintf("%.2f", v)
	s = strings.TrimRight(s, "0")
	return strings.TrimRight(s, ".")
}

// kafkaTopicConfigs 批量拉取各 topic 的常用配置。
func kafkaTopicConfigs(ctx context.Context, db *app.Database, names []string) (map[string]map[string]string, error) {
	client := kafkaAdminClient(db)
	resources := make([]kafka.DescribeConfigRequestResource, len(names))
	for i, name := range names {
		resources[i] = kafka.DescribeConfigRequestResource{
			ResourceType: kafka.ResourceTypeTopic,
			ResourceName: name,
			ConfigNames:  []string{"retention.ms", "retention.bytes", "cleanup.policy"},
		}
	}
	resp, err := client.DescribeConfigs(ctx, &kafka.DescribeConfigsRequest{Resources: resources})
	if err != nil {
		return nil, err
	}
	out := make(map[string]map[string]string, len(names))
	for _, r := range resp.Resources {
		if r.Error != nil {
			continue
		}
		m := make(map[string]string, len(r.ConfigEntries))
		for _, e := range r.ConfigEntries {
			m[e.ConfigName] = e.ConfigValue
		}
		out[r.ResourceName] = m
	}
	return out, nil
}

// kafkaTopicMessageCounts 用各分区 first/last offset 估算 topic 消息条数（last-first 之和）。
func kafkaTopicMessageCounts(ctx context.Context, db *app.Database, names []string, byTopic map[string][]kafka.Partition) (map[string]int64, error) {
	client := kafkaAdminClient(db)
	topics := make(map[string][]kafka.OffsetRequest, len(names))
	for _, name := range names {
		ps := byTopic[name]
		reqs := make([]kafka.OffsetRequest, 0, len(ps)*2)
		for _, p := range ps {
			reqs = append(reqs, kafka.FirstOffsetOf(p.ID), kafka.LastOffsetOf(p.ID))
		}
		topics[name] = reqs
	}
	resp, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: topics})
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(names))
	for _, name := range names {
		var n int64
		ok := false
		for _, p := range resp.Topics[name] {
			if p.Error != nil || p.FirstOffset < 0 || p.LastOffset < 0 {
				continue
			}
			ok = true
			if d := p.LastOffset - p.FirstOffset; d > 0 {
				n += d
			}
		}
		if ok {
			out[name] = n
		}
	}
	return out, nil
}
