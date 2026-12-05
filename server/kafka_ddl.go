package server

import (
	"context"
	"errors"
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

// forwardKafkaDDL 处理 kafka 库上的 CREATE / DROP / ALTER TOPIC|TABLE。
func (c *conn) forwardKafkaDDL(ctx context.Context, db *app.Database, toks []token) error {
	p := &parser{toks: toks}
	switch {
	case p.kw("CREATE"):
		return c.createKafkaTopic(ctx, db, p)
	case p.kw("DROP"):
		return c.dropKafkaTopic(ctx, db, p)
	case p.kw("ALTER"):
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
		case "retention_ms", "retention_bytes":
			if _, err := strconv.ParseInt(val, 10, 64); err != nil {
				return nil, newErr(1105, "HY000", "invalid %s '%s'", key, val)
			}
			opts.configs = append(opts.configs, kafka.ConfigEntry{
				ConfigName:  kafkaConfigNames[key],
				ConfigValue: val,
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

// createKafkaTopic 执行 CREATE TOPIC|TABLE [IF NOT EXISTS] name WITH (...)。
// WITH 必填，且必须包含 partitions、replicas、retention_ms、retention_bytes；cleanup_policy 可选。
func (c *conn) createKafkaTopic(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("TOPIC", "TABLE") {
		return newErr(1105, "HY000", "only CREATE TOPIC or CREATE TABLE is supported on kafka")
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

// dropKafkaTopic 执行 DROP TOPIC|TABLE [IF EXISTS] name。
func (c *conn) dropKafkaTopic(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("TOPIC", "TABLE") {
		return newErr(1105, "HY000", "only DROP TOPIC or DROP TABLE is supported on kafka")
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
		return newErr(1105, "HY000", "only ALTER TOPIC or ALTER TABLE is supported on kafka")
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
