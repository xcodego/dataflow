package server

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
)

// kafkaTopicOpts 是 CREATE / ALTER 解析后的选项。
// partitions / replicas 仅 CREATE 使用。
type kafkaTopicOpts struct {
	partitions int
	replicas   int
	configs    []kafka.ConfigEntry
	seen       map[string]struct{}
}

// kafkaConfigNames 把 SQL 侧选项名映射到 Kafka topic config 名。
var kafkaConfigNames = map[string]string{
	"retention_ms":    "retention.ms",
	"retention_bytes": "retention.bytes",
	"cleanup_policy":  "cleanup.policy",
}

// forwardKafkaDDL 处理 kafka 库上的 CREATE / DROP / ALTER TOPIC|TABLE，以及 CREATE / DROP / ALTER CONSUMER。
func (c *conn) forwardKafkaDDL(ctx context.Context, db *app.Database, toks []token) error {
	p := &parser{toks: toks}
	switch {
	case p.kw("CREATE"):
		if p.kw("CONSUMER") {
			return c.createKafkaConsumer(ctx, db, p)
		}
		return c.createKafkaTopic(ctx, db, p)
	case p.kw("DROP"):
		if p.kw("CONSUMER") {
			return c.dropKafkaConsumer(ctx, db, p)
		}
		return c.dropKafkaTopic(ctx, db, p)
	case p.kw("ALTER"):
		if p.kw("CONSUMER") {
			return c.alterKafkaConsumer(ctx, db, p)
		}
		return c.alterKafkaTopic(ctx, db, p)
	default:
		return newErr(1064, "42000", "unknown kafka DDL")
	}
}

func kafkaAdminClient(db *app.Database) *kafka.Client {
	return &kafka.Client{
		Addr:      kafka.TCP(db.Kafka.Brokers...),
		Transport: db.Kafka.Transport,
		Timeout:   forwardTimeout,
	}
}

func kafkaTopicName(p *parser) (string, error) {
	name, err := esIndexName(p)
	if err != nil {
		return "", err
	}
	if name == "" || strings.ContainsAny(name, "*,") {
		return "", newErr(1105, "HY000", "invalid topic name '%s'", name)
	}
	if strings.HasPrefix(name, "__") {
		return "", newErr(1105, "HY000", "internal topic '%s' is not allowed", name)
	}
	return name, nil
}

// parseKafkaTopicOpts 解析 WITH|SET (key = value, ...)。
// allowStructural 为 true 时接受 partitions / replicas（CREATE）；false 时拒绝（ALTER）。
// 空括号列表返回 1105。
func parseKafkaTopicOpts(p *parser, allowStructural bool) (*kafkaTopicOpts, error) {
	if !p.sym("(") {
		return nil, syntaxErr(p.peek().text)
	}
	if p.sym(")") {
		return nil, newErr(1105, "HY000", "option list must not be empty")
	}
	opts := &kafkaTopicOpts{partitions: -1, replicas: -1, seen: map[string]struct{}{}}
	for {
		k := p.next()
		if k.kind != 'w' && k.kind != 'i' || !p.sym("=") {
			return nil, syntaxErr(k.text)
		}
		val, err := kafkaOptValue(p)
		if err != nil {
			return nil, err
		}
		key := strings.ToLower(k.text)
		if _, dup := opts.seen[key]; dup {
			return nil, newErr(1105, "HY000", "duplicate option '%s'", k.text)
		}
		opts.seen[key] = struct{}{}
		switch key {
		case "partitions", "replicas":
			if !allowStructural {
				return nil, newErr(1105, "HY000", "ALTER TOPIC cannot change '%s'", key)
			}
			n, err := strconv.Atoi(val)
			if err != nil || n < 1 {
				return nil, newErr(1105, "HY000", "invalid %s '%s', must be a positive integer", key, val)
			}
			if key == "partitions" {
				opts.partitions = n
			} else {
				opts.replicas = n
			}
		case "retention_ms":
			raw, err := parseKafkaRetentionMsValue(val)
			if err != nil {
				return nil, newErr(1105, "HY000", "invalid %s '%s'", key, val)
			}
			opts.configs = append(opts.configs, kafka.ConfigEntry{
				ConfigName:  kafkaConfigNames[key],
				ConfigValue: raw,
			})
		case "retention_bytes":
			raw, err := parseKafkaRetentionBytesValue(val)
			if err != nil {
				return nil, newErr(1105, "HY000", "invalid %s '%s'", key, val)
			}
			opts.configs = append(opts.configs, kafka.ConfigEntry{
				ConfigName:  kafkaConfigNames[key],
				ConfigValue: raw,
			})
		case "cleanup_policy":
			switch strings.ToLower(val) {
			case "delete", "compact", "compact,delete", "delete,compact":
			default:
				return nil, newErr(1105, "HY000", "invalid cleanup_policy '%s', must be delete, compact, or compact,delete", val)
			}
			opts.configs = append(opts.configs, kafka.ConfigEntry{
				ConfigName:  kafkaConfigNames[key],
				ConfigValue: strings.ToLower(val),
			})
		default:
			return nil, newErr(1105, "HY000", "unknown option '%s'", k.text)
		}
		if !p.sym(",") {
			break
		}
	}
	if !p.sym(")") {
		return nil, syntaxErr(p.peek().text)
	}
	return opts, nil
}

// kafkaRequiredCreateOpts 是 CREATE TOPIC WITH 必填项。
var kafkaRequiredCreateOpts = []string{"partitions", "replicas", "retention_ms", "retention_bytes"}

func checkKafkaCreateOpts(opts *kafkaTopicOpts) error {
	for _, key := range kafkaRequiredCreateOpts {
		if _, ok := opts.seen[key]; !ok {
			return newErr(1105, "HY000", "option '%s' is required", key)
		}
	}
	return nil
}

// kafkaOptValue 读取选项值：字符串、标识符、或可选负号的整数（词法上 -1 是 '-' 与 '1'）。
func kafkaOptValue(p *parser) (string, error) {
	if p.sym("-") {
		v := p.next()
		if v.kind != 'n' {
			return "", syntaxErr(v.text)
		}
		return "-" + v.text, nil
	}
	v := p.next()
	if v.kind != 's' && v.kind != 'n' && v.kind != 'w' {
		return "", syntaxErr(v.text)
	}
	return v.text, nil
}

// parseKafkaRetentionMsValue 解析 retention_ms：整数、unlimited，或易读时长（如 7d、1h30m）。
func parseKafkaRetentionMsValue(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", strconv.ErrSyntax
	}
	if strings.EqualFold(s, "unlimited") {
		return "-1", nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.FormatInt(n, 10), nil
	}
	var total int64
	rest := strings.ToLower(s)
	for rest != "" {
		i := 0
		for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
			i++
		}
		if i == 0 {
			return "", strconv.ErrSyntax
		}
		n, err := strconv.ParseInt(rest[:i], 10, 64)
		if err != nil {
			return "", err
		}
		rest = rest[i:]
		switch {
		case strings.HasPrefix(rest, "ms"):
			total += n
			rest = rest[2:]
		case strings.HasPrefix(rest, "d"):
			total += n * 86400000
			rest = rest[1:]
		case strings.HasPrefix(rest, "h"):
			total += n * 3600000
			rest = rest[1:]
		case strings.HasPrefix(rest, "m"):
			total += n * 60000
			rest = rest[1:]
		case strings.HasPrefix(rest, "s"):
			total += n * 1000
			rest = rest[1:]
		default:
			return "", strconv.ErrSyntax
		}
	}
	return strconv.FormatInt(total, 10), nil
}

// parseKafkaRetentionBytesValue 解析 retention_bytes：整数、unlimited，或易读大小（如 1GiB、512MiB）。
func parseKafkaRetentionBytesValue(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", strconv.ErrSyntax
	}
	if strings.EqualFold(s, "unlimited") {
		return "-1", nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.FormatInt(n, 10), nil
	}
	lower := strings.ToLower(s)
	type unit struct {
		suf string
		mul int64
	}
	units := []unit{
		{"tib", 1024 * 1024 * 1024 * 1024},
		{"gib", 1024 * 1024 * 1024},
		{"mib", 1024 * 1024},
		{"kib", 1024},
		{"tb", 1000 * 1000 * 1000 * 1000},
		{"gb", 1000 * 1000 * 1000},
		{"mb", 1000 * 1000},
		{"kb", 1000},
		{"b", 1},
	}
	for _, u := range units {
		if !strings.HasSuffix(lower, u.suf) {
			continue
		}
		num := strings.TrimSpace(s[:len(s)-len(u.suf)])
		if num == "" {
			return "", strconv.ErrSyntax
		}
		if strings.Contains(num, ".") {
			f, err := strconv.ParseFloat(num, 64)
			if err != nil || f < 0 {
				return "", strconv.ErrSyntax
			}
			return strconv.FormatInt(int64(f*float64(u.mul)+0.5), 10), nil
		}
		n, err := strconv.ParseInt(num, 10, 64)
		if err != nil || n < 0 {
			return "", err
		}
		return strconv.FormatInt(n*u.mul, 10), nil
	}
	return "", strconv.ErrSyntax
}

// createKafkaConsumer 执行 CREATE CONSUMER [IF NOT EXISTS] name FROM [db.]topic [WITH (offset = ...)]。
// 通过对该 topic 各分区提交 offset 创建（或关联）consumer group；默认 offset=earliest。
func (c *conn) createKafkaConsumer(ctx context.Context, db *app.Database, p *parser) error {
	ifNotExists := false
	if p.kw("IF") {
		if !p.kw("NOT") || !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifNotExists = true
	}
	group, err := kafkaConsumerName(p)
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
	offsetMode := "earliest"
	var absolute *int64
	if p.kw("WITH") {
		offsetMode, absolute, err = parseKafkaConsumerOffsetOpts(p)
		if err != nil {
			return err
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	parts, err := kafkaTopicPartitions(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	related, err := kafkaListConsumers(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	for _, g := range related {
		if g == group {
			if ifNotExists {
				return c.writeOK(0)
			}
			return newErr(1050, "42S01", "Consumer '%s' already exists on topic '%s'", group, topic)
		}
	}
	if err := kafkaCommitConsumerOffsets(qctx, db, group, topic, parts, offsetMode, absolute); err != nil {
		return newErr(1105, "HY000", "create consumer on database '%s': %s", db.Name, err.Error())
	}
	return c.writeOK(0)
}

// alterKafkaConsumer 执行 ALTER CONSUMER name FROM [db.]topic SET (offset = ...)。
// 重置已有 consumer group 在该 topic 上的提交 offset；组必须已与 topic 相关。
func (c *conn) alterKafkaConsumer(ctx context.Context, db *app.Database, p *parser) error {
	group, err := kafkaConsumerName(p)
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
	if !p.kw("SET") {
		return syntaxErr(p.peek().text)
	}
	offsetMode, absolute, err := parseKafkaConsumerOffsetOpts(p)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	parts, err := kafkaTopicPartitions(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	related, err := kafkaListConsumers(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	found := false
	for _, g := range related {
		if g == group {
			found = true
			break
		}
	}
	if !found {
		return newErr(1105, "HY000", "consumer group '%s' is not related to topic '%s'", group, topic)
	}
	if err := kafkaCommitConsumerOffsets(qctx, db, group, topic, parts, offsetMode, absolute); err != nil {
		return newErr(1105, "HY000", "alter consumer on database '%s': %s", db.Name, err.Error())
	}
	return c.writeOK(0)
}

// kafkaCommitConsumerOffsets 向 group 提交 topic 各分区 offset（admin 方式，GenerationID=-1）。
func kafkaCommitConsumerOffsets(ctx context.Context, db *app.Database, group, topic string, parts []int, mode string, absolute *int64) error {
	offsets, err := kafkaTopicOffsetBounds(ctx, db, topic, parts)
	if err != nil {
		return err
	}
	commits := make([]kafka.OffsetCommit, 0, len(parts))
	for _, part := range parts {
		b := offsets[part]
		var off int64
		switch {
		case absolute != nil:
			off = *absolute
		case mode == "latest":
			off = b.last
		default: // earliest
			off = b.first
		}
		commits = append(commits, kafka.OffsetCommit{Partition: part, Offset: off})
	}
	client := kafkaAdminClient(db)
	res, err := client.OffsetCommit(ctx, &kafka.OffsetCommitRequest{
		GroupID:      group,
		GenerationID: -1,
		Topics:       map[string][]kafka.OffsetCommit{topic: commits},
	})
	if err != nil {
		return err
	}
	for _, p := range res.Topics[topic] {
		if p.Error != nil {
			return p.Error
		}
	}
	return nil
}

// parseKafkaConsumerOffsetOpts 解析 WITH|SET (offset = ...)。
// offset 可为 earliest|latest|beginning|end，或非负整数（各分区提交同一值）。
func parseKafkaConsumerOffsetOpts(p *parser) (mode string, absolute *int64, err error) {
	if !p.sym("(") {
		return "", nil, syntaxErr(p.peek().text)
	}
	if p.sym(")") {
		return "", nil, newErr(1105, "HY000", "option list must not be empty")
	}
	seen := false
	mode = "earliest"
	for {
		k := p.next()
		if k.kind != 'w' && k.kind != 'i' || !p.sym("=") {
			return "", nil, syntaxErr(k.text)
		}
		if !strings.EqualFold(k.text, "offset") {
			return "", nil, newErr(1105, "HY000", "unknown option '%s'", k.text)
		}
		if seen {
			return "", nil, newErr(1105, "HY000", "duplicate option 'offset'")
		}
		seen = true
		val, err := kafkaOptValue(p)
		if err != nil {
			return "", nil, err
		}
		switch strings.ToLower(val) {
		case "earliest", "beginning", "first":
			mode = "earliest"
		case "latest", "end":
			mode = "latest"
		default:
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < 0 {
				return "", nil, newErr(1105, "HY000", "invalid offset '%s', must be earliest, latest, or a non-negative integer", val)
			}
			absolute = &n
			mode = "absolute"
		}
		if !p.sym(",") {
			break
		}
	}
	if !p.sym(")") {
		return "", nil, syntaxErr(p.peek().text)
	}
	return mode, absolute, nil
}

type kafkaOffsetBound struct {
	first, last int64
}

// kafkaTopicOffsetBounds 返回各分区的 first/last offset。
func kafkaTopicOffsetBounds(ctx context.Context, db *app.Database, topic string, parts []int) (map[int]kafkaOffsetBound, error) {
	client := kafkaAdminClient(db)
	reqs := make([]kafka.OffsetRequest, 0, len(parts)*2)
	for _, p := range parts {
		reqs = append(reqs, kafka.FirstOffsetOf(p), kafka.LastOffsetOf(p))
	}
	resp, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{
		Topics: map[string][]kafka.OffsetRequest{topic: reqs},
	})
	if err != nil {
		return nil, err
	}
	out := make(map[int]kafkaOffsetBound, len(parts))
	for _, p := range resp.Topics[topic] {
		if p.Error != nil {
			continue
		}
		out[p.Partition] = kafkaOffsetBound{first: p.FirstOffset, last: p.LastOffset}
	}
	for _, part := range parts {
		if _, ok := out[part]; !ok {
			return nil, fmt.Errorf("missing offsets for partition %d", part)
		}
	}
	return out, nil
}

// createKafkaTopic 执行 CREATE TOPIC|TABLE [IF NOT EXISTS] name WITH (...)。
// WITH 必填，且必须包含 partitions、replicas、retention_ms、retention_bytes；cleanup_policy 可选。
func (c *conn) createKafkaTopic(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("TOPIC", "TABLE") {
		return newErr(1105, "HY000", "only CREATE TOPIC, CREATE TABLE or CREATE CONSUMER is supported on kafka")
	}
	ifNotExists := false
	if p.kw("IF") {
		if !p.kw("NOT") || !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifNotExists = true
	}
	name, err := kafkaTopicName(p)
	if err != nil {
		return err
	}
	if !p.kw("WITH") {
		return newErr(1105, "HY000", "CREATE TOPIC requires WITH (partitions, replicas, retention_ms, retention_bytes)")
	}
	opts, err := parseKafkaTopicOpts(p, true)
	if err != nil {
		return err
	}
	if err := checkKafkaCreateOpts(opts); err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	client := kafkaAdminClient(db)
	res, err := client.CreateTopics(qctx, &kafka.CreateTopicsRequest{
		Topics: []kafka.TopicConfig{{
			Topic:             name,
			NumPartitions:     opts.partitions,
			ReplicationFactor: opts.replicas,
			ConfigEntries:     opts.configs,
		}},
	})
	if err != nil {
		return newErr(1105, "HY000", "create topic on database '%s': %s", db.Name, err.Error())
	}
	if terr := res.Errors[name]; terr != nil {
		if errors.Is(terr, kafka.TopicAlreadyExists) {
			if ifNotExists {
				return c.writeOK(0)
			}
			return newErr(1050, "42S01", "Table '%s.%s' already exists", db.Name, name)
		}
		return newErr(1105, "HY000", "create topic on database '%s': %s", db.Name, terr.Error())
	}
	return c.writeOK(0)
}

// dropKafkaConsumer 执行 DROP CONSUMER [IF EXISTS] name FROM [db.]topic：删除与该 topic 相关的 consumer group。
// 组内仍有在线成员时 Kafka 会拒绝（NonEmptyGroup）。
func (c *conn) dropKafkaConsumer(ctx context.Context, db *app.Database, p *parser) error {
	ifExists := false
	if p.kw("IF") {
		if !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifExists = true
	}
	group, err := kafkaConsumerName(p)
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
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	related, err := kafkaListConsumers(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	found := false
	for _, g := range related {
		if g == group {
			found = true
			break
		}
	}
	if !found {
		if ifExists {
			return c.writeOK(0)
		}
		return newErr(1105, "HY000", "consumer group '%s' is not related to topic '%s'", group, topic)
	}

	client := kafkaAdminClient(db)
	res, err := client.DeleteGroups(qctx, &kafka.DeleteGroupsRequest{GroupIDs: []string{group}})
	if err != nil {
		return newErr(1105, "HY000", "drop consumer on database '%s': %s", db.Name, err.Error())
	}
	if terr := res.Errors[group]; terr != nil {
		if errors.Is(terr, kafka.GroupIdNotFound) {
			if ifExists {
				return c.writeOK(0)
			}
			return newErr(1105, "HY000", "consumer group '%s' does not exist", group)
		}
		if errors.Is(terr, kafka.NonEmptyGroup) {
			return newErr(1105, "HY000", "consumer group '%s' is not empty", group)
		}
		return newErr(1105, "HY000", "drop consumer on database '%s': %s", db.Name, terr.Error())
	}
	return c.writeOK(0)
}

// kafkaConsumerName 读取 consumer group id（单词或反引号标识符）。
func kafkaConsumerName(p *parser) (string, error) {
	t := p.next()
	if !isIdentToken(t) || t.text == "" {
		return "", syntaxErr(t.text)
	}
	return t.text, nil
}

// dropKafkaTopic 执行 DROP TOPIC|TABLE [IF EXISTS] name。
func (c *conn) dropKafkaTopic(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("TOPIC", "TABLE") {
		return newErr(1105, "HY000", "only DROP TOPIC, DROP TABLE or DROP CONSUMER is supported on kafka")
	}
	ifExists := false
	if p.kw("IF") {
		if !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifExists = true
	}
	name, err := kafkaTopicName(p)
	if err != nil {
		return err
	}
	if p.sym(",") {
		return newErr(1105, "HY000", "DROP TOPIC supports only one topic")
	}
	if !p.done() {
		t := p.peek()
		if t.kind == 'w' && (strings.EqualFold(t.text, "CASCADE") || strings.EqualFold(t.text, "RESTRICT") ||
			strings.EqualFold(t.text, "TEMPORARY")) {
			return newErr(1105, "HY000", "DROP TOPIC options are not supported")
		}
		return syntaxErr(t.text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	client := kafkaAdminClient(db)
	res, err := client.DeleteTopics(qctx, &kafka.DeleteTopicsRequest{Topics: []string{name}})
	if err != nil {
		return newErr(1105, "HY000", "drop topic on database '%s': %s", db.Name, err.Error())
	}
	if terr := res.Errors[name]; terr != nil {
		if errors.Is(terr, kafka.UnknownTopicOrPartition) {
			if ifExists {
				return c.writeOK(0)
			}
			return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, name)
		}
		return newErr(1105, "HY000", "drop topic on database '%s': %s", db.Name, terr.Error())
	}
	return c.writeOK(0)
}

// alterKafkaTopic 执行 ALTER TOPIC|TABLE name SET (...)。只改常用配置，不能改 partitions / replicas。
func (c *conn) alterKafkaTopic(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("TOPIC", "TABLE") {
		return newErr(1105, "HY000", "only ALTER TOPIC, ALTER TABLE or ALTER CONSUMER is supported on kafka")
	}
	name, err := kafkaTopicName(p)
	if err != nil {
		return err
	}
	if !p.kw("SET") {
		return syntaxErr(p.peek().text)
	}
	opts, err := parseKafkaTopicOpts(p, false)
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	cfgs := make([]kafka.AlterConfigRequestConfig, len(opts.configs))
	for i, e := range opts.configs {
		cfgs[i] = kafka.AlterConfigRequestConfig{Name: e.ConfigName, Value: e.ConfigValue}
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	client := kafkaAdminClient(db)
	res, err := client.AlterConfigs(qctx, &kafka.AlterConfigsRequest{
		Resources: []kafka.AlterConfigRequestResource{{
			ResourceType: kafka.ResourceTypeTopic,
			ResourceName: name,
			Configs:      cfgs,
		}},
	})
	if err != nil {
		return newErr(1105, "HY000", "alter topic on database '%s': %s", db.Name, err.Error())
	}
	key := kafka.AlterConfigsResponseResource{Type: int8(kafka.ResourceTypeTopic), Name: name}
	if terr := res.Errors[key]; terr != nil {
		if errors.Is(terr, kafka.UnknownTopicOrPartition) {
			return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, name)
		}
		return newErr(1105, "HY000", "alter topic on database '%s': %s", db.Name, terr.Error())
	}
	return c.writeOK(0)
}
