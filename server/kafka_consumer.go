package server

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
)

// isKafkaConsumeFromGroup 判断是否为 CONSUME n FROM topic.group [COMMIT]（第三词为 FROM）。
func isKafkaConsumeFromGroup(toks []token) bool {
	return len(toks) >= 3 &&
		toks[0].kind == 'w' && strings.EqualFold(toks[0].text, "CONSUME") &&
		toks[2].kind == 'w' && strings.EqualFold(toks[2].text, "FROM")
}

// consumeKafkaFromGroup 执行 CONSUME n FROM topic.group [COMMIT]：
// 从 consumer group 在该 topic 上的已提交 offset 起读至多 n 条（READ；结果列同 PEEK）；
// 带 COMMIT 时把各分区提交到已读消息的下一条 offset。不阻塞等待新消息。
func (c *conn) consumeKafkaFromGroup(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("CONSUME") {
		return newErr(1064, "42000", "expected CONSUME")
	}
	countTok := p.next()
	if countTok.kind != 'n' {
		return newErr(1064, "42000", "CONSUME count must be a positive integer")
	}
	n, err := strconv.ParseInt(countTok.text, 10, 64)
	if err != nil || n < 1 {
		return newErr(1064, "42000", "CONSUME count must be a positive integer")
	}
	if n > maxLimit.cur.Load() {
		return newErr(1105, "HY000", "CONSUME count %d exceeds the maximum allowed %d (max_query_limit)", n, maxLimit.cur.Load())
	}
	if !p.kw("FROM") {
		return syntaxErr(p.peek().text)
	}
	topic, group, err := kafkaTopicGroupName(p)
	if err != nil {
		return err
	}
	doCommit := p.kw("COMMIT")
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permRead); err != nil {
		return err
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	parts, err := kafkaTopicPartitions(qctx, db, topic)
	if err != nil {
		return mapKafkaTopicExistErr(db, topic, err)
	}
	slices.Sort(parts)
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

	committed, err := kafkaFetchCommittedOffsets(qctx, db, group, topic, parts)
	if err != nil {
		return newErr(1105, "HY000", "consume on database '%s': %s", db.Name, err.Error())
	}

	need := uint64(n)
	rows := make([][]sql.NullString, 0, need)
	nextCommit := map[int]int64{} // partition -> next offset to commit after read
	for _, part := range parts {
		if need == 0 {
			break
		}
		start := committed[part]
		if start < 0 {
			start = kafka.FirstOffset
		}
		msgs, err := kafkaReadPartitionFrom(qctx, db, topic, part, start, need)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			return newErr(1105, "HY000", "consume on database '%s': %s", db.Name, err.Error())
		}
		for _, msg := range msgs {
			rows = append(rows, []sql.NullString{
				{String: topic, Valid: true},
				{String: strconv.Itoa(msg.Partition), Valid: true},
				{String: strconv.FormatInt(msg.Offset, 10), Valid: true},
				{String: string(msg.Key), Valid: msg.Key != nil},
				{String: string(msg.Value), Valid: true},
			})
			nextCommit[part] = msg.Offset + 1
			need--
			if need == 0 {
				break
			}
		}
	}
	if doCommit && len(nextCommit) > 0 {
		if err := kafkaCommitPartitionOffsets(qctx, db, group, topic, nextCommit); err != nil {
			return newErr(1105, "HY000", "consume commit on database '%s': %s", db.Name, err.Error())
		}
	}
	return c.writeResultSet([]string{"topic", "partition", "offset", "key", "value"}, rows)
}

// kafkaTopicGroupName 解析 topic.group（两段标识符，topic 不能以 __ 开头）。
func kafkaTopicGroupName(p *parser) (topic, group string, err error) {
	t := p.next()
	if !isIdentToken(t) || t.text == "" {
		return "", "", syntaxErr(t.text)
	}
	if !p.sym(".") {
		return "", "", newErr(1064, "42000", "CONSUME FROM requires topic.group")
	}
	g := p.next()
	if !isIdentToken(g) || g.text == "" {
		return "", "", syntaxErr(g.text)
	}
	if strings.HasPrefix(t.text, "__") {
		return "", "", newErr(1105, "HY000", "internal topic '%s' is not allowed", t.text)
	}
	if t.text == "" || strings.ContainsAny(t.text, "*,") {
		return "", "", newErr(1105, "HY000", "invalid topic name '%s'", t.text)
	}
	return t.text, g.text, nil
}

// kafkaFetchCommittedOffsets 返回 group 在 topic 各分区的已提交 offset；无提交为 -1。
func kafkaFetchCommittedOffsets(ctx context.Context, db *app.Database, group, topic string, parts []int) (map[int]int64, error) {
	client := kafkaAdminClient(db)
	of, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: group,
		Topics:  map[string][]int{topic: parts},
	})
	if err != nil {
		return nil, err
	}
	if of.Error != nil {
		return nil, of.Error
	}
	out := make(map[int]int64, len(parts))
	for _, part := range parts {
		out[part] = -1
	}
	for _, p := range of.Topics[topic] {
		if p.Error != nil {
			continue
		}
		out[p.Partition] = p.CommittedOffset
	}
	return out, nil
}

// kafkaCommitPartitionOffsets 向 group 提交指定分区的 offset（admin，GenerationID=-1）。
func kafkaCommitPartitionOffsets(ctx context.Context, db *app.Database, group, topic string, offsets map[int]int64) error {
	if len(offsets) == 0 {
		return nil
	}
	parts := make([]int, 0, len(offsets))
	for p := range offsets {
		parts = append(parts, p)
	}
	slices.Sort(parts)
	commits := make([]kafka.OffsetCommit, 0, len(parts))
	for _, p := range parts {
		commits = append(commits, kafka.OffsetCommit{Partition: p, Offset: offsets[p]})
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

// kafkaConsumerStatusCols 是 SHOW TABLE STATUS topic 的列：按 group × partition 展开详情。
var kafkaConsumerStatusCols = []string{
	"consumer", "state", "members", "partition",
	"committed_offset", "log_end_offset", "lag",
	"member_id", "client_id", "client_host",
}

// showKafkaTopicConsumers 实现 SHOW TABLE STATUS topic：返回该 topic 相关 consumer group 的详情
// （state、成员数、各分区 committed/log_end/lag，以及分区上的 member）。
func (c *conn) showKafkaTopicConsumers(ctx context.Context, db *app.Database, topic string) error {
	if strings.HasPrefix(topic, "__") {
		return newErr(1105, "HY000", "internal topic '%s' is not allowed", topic)
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	rows, err := kafkaConsumerStatus(qctx, db, topic)
	if err != nil {
		if errors.Is(err, kafka.UnknownTopicOrPartition) {
			return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, topic)
		}
		return newErr(1105, "HY000", "show table status on database '%s': %s", db.Name, err.Error())
	}
	return c.writeResultSet(kafkaConsumerStatusCols, rows)
}

// kafkaTopicPartitions 返回 topic 的分区 id 列表；不存在时返回 UnknownTopicOrPartition。
func kafkaTopicPartitions(ctx context.Context, db *app.Database, topic string) ([]int, error) {
	client := kafkaAdminClient(db)
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return nil, err
	}
	for _, t := range meta.Topics {
		if t.Name != topic {
			continue
		}
		if t.Error != nil {
			return nil, t.Error
		}
		parts := make([]int, len(t.Partitions))
		for i, p := range t.Partitions {
			parts[i] = p.ID
		}
		return parts, nil
	}
	return nil, kafka.UnknownTopicOrPartition
}

func mapKafkaTopicExistErr(db *app.Database, topic string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, kafka.UnknownTopicOrPartition) {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, topic)
	}
	return newErr(1105, "HY000", "on database '%s': %s", db.Name, err.Error())
}

// kafkaListConsumers 列出与 topic 相关的 consumer group id（已排序、去重）。
// 相关：组成员 metadata/assignment 含该 topic，或对该 topic 有已提交 offset。
func kafkaListConsumers(ctx context.Context, db *app.Database, topic string) ([]string, error) {
	groups, err := kafkaRelatedGroups(ctx, db, topic)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(groups))
	for i, g := range groups {
		out[i] = g.GroupID
	}
	return out, nil
}

// kafkaRelatedGroup 是与某 topic 相关的 consumer group（DescribeGroups 结果）。
type kafkaRelatedGroup struct {
	GroupID string
	State   string
	Members []kafka.DescribeGroupsResponseMember
}

// kafkaRelatedGroups 返回与 topic 相关的 group（按 GroupID 排序）。
func kafkaRelatedGroups(ctx context.Context, db *app.Database, topic string) ([]kafkaRelatedGroup, error) {
	client := kafkaAdminClient(db)
	parts, err := kafkaTopicPartitions(ctx, db, topic)
	if err != nil {
		return nil, err
	}
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{})
	if err != nil {
		return nil, err
	}

	seen := map[string]struct{}{}
	var groupIDs []string
	for _, b := range meta.Brokers {
		addr := kafka.TCP(net.JoinHostPort(b.Host, strconv.Itoa(b.Port)))
		resp, err := client.ListGroups(ctx, &kafka.ListGroupsRequest{Addr: addr})
		if err != nil {
			return nil, err
		}
		if resp.Error != nil {
			return nil, resp.Error
		}
		for _, g := range resp.Groups {
			if g.ProtocolType != "" && !strings.EqualFold(g.ProtocolType, "consumer") {
				continue
			}
			if _, ok := seen[g.GroupID]; ok {
				continue
			}
			seen[g.GroupID] = struct{}{}
			groupIDs = append(groupIDs, g.GroupID)
		}
	}
	if len(groupIDs) == 0 {
		return nil, nil
	}

	desc, err := client.DescribeGroups(ctx, &kafka.DescribeGroupsRequest{GroupIDs: groupIDs})
	if err != nil {
		return nil, err
	}
	related := map[string]kafkaRelatedGroup{}
	var pending []kafkaRelatedGroup
	for _, g := range desc.Groups {
		if g.Error != nil {
			continue
		}
		info := kafkaRelatedGroup{GroupID: g.GroupID, State: g.GroupState, Members: g.Members}
		if kafkaGroupHasTopic(g, topic) {
			related[g.GroupID] = info
			continue
		}
		pending = append(pending, info)
	}

	topicsReq := map[string][]int{topic: parts}
	for _, info := range pending {
		of, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
			GroupID: info.GroupID,
			Topics:  topicsReq,
		})
		if err != nil || of.Error != nil {
			continue
		}
		for _, p := range of.Topics[topic] {
			if p.Error == nil && p.CommittedOffset >= 0 {
				related[info.GroupID] = info
				break
			}
		}
	}

	out := make([]kafkaRelatedGroup, 0, len(related))
	for _, g := range related {
		out = append(out, g)
	}
	slices.SortFunc(out, func(a, b kafkaRelatedGroup) int {
		return strings.Compare(a.GroupID, b.GroupID)
	})
	return out, nil
}

// kafkaTopicLogEnds 返回 topic 各分区的 log end offset（LastOffset）。
func kafkaTopicLogEnds(ctx context.Context, db *app.Database, topic string, parts []int) (map[int]int64, error) {
	client := kafkaAdminClient(db)
	reqs := make([]kafka.OffsetRequest, len(parts))
	for i, p := range parts {
		reqs[i] = kafka.LastOffsetOf(p)
	}
	resp, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{
		Topics: map[string][]kafka.OffsetRequest{topic: reqs},
	})
	if err != nil {
		return nil, err
	}
	out := make(map[int]int64, len(parts))
	for _, p := range resp.Topics[topic] {
		if p.Error != nil {
			continue
		}
		out[p.Partition] = p.LastOffset
	}
	return out, nil
}

// kafkaConsumerStatus 生成 SHOW TABLE STATUS topic 的结果行（每 group × partition 一行）。
func kafkaConsumerStatus(ctx context.Context, db *app.Database, topic string) ([][]sql.NullString, error) {
	parts, err := kafkaTopicPartitions(ctx, db, topic)
	if err != nil {
		return nil, err
	}
	slices.Sort(parts)
	groups, err := kafkaRelatedGroups(ctx, db, topic)
	if err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return nil, nil
	}
	logEnds, err := kafkaTopicLogEnds(ctx, db, topic, parts)
	if err != nil {
		return nil, err
	}
	client := kafkaAdminClient(db)
	topicsReq := map[string][]int{topic: parts}
	rows := make([][]sql.NullString, 0, len(groups)*len(parts))
	for _, g := range groups {
		committed := map[int]int64{}
		of, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
			GroupID: g.GroupID,
			Topics:  topicsReq,
		})
		if err == nil && of.Error == nil {
			for _, p := range of.Topics[topic] {
				if p.Error == nil {
					committed[p.Partition] = p.CommittedOffset
				}
			}
		}
		assign := kafkaGroupPartitionMembers(g.Members, topic)
		for _, part := range parts {
			row := make([]sql.NullString, len(kafkaConsumerStatusCols))
			row[0] = sql.NullString{String: g.GroupID, Valid: true}
			row[1] = sql.NullString{String: g.State, Valid: g.State != ""}
			row[2] = sql.NullString{String: strconv.Itoa(len(g.Members)), Valid: true}
			row[3] = sql.NullString{String: strconv.Itoa(part), Valid: true}
			if off, ok := committed[part]; ok && off >= 0 {
				row[4] = sql.NullString{String: strconv.FormatInt(off, 10), Valid: true}
				if end, ok := logEnds[part]; ok {
					lag := end - off
					if lag < 0 {
						lag = 0
					}
					row[6] = sql.NullString{String: strconv.FormatInt(lag, 10), Valid: true}
				}
			}
			if end, ok := logEnds[part]; ok {
				row[5] = sql.NullString{String: strconv.FormatInt(end, 10), Valid: true}
			}
			if m, ok := assign[part]; ok {
				row[7] = sql.NullString{String: m.MemberID, Valid: m.MemberID != ""}
				row[8] = sql.NullString{String: m.ClientID, Valid: m.ClientID != ""}
				row[9] = sql.NullString{String: m.ClientHost, Valid: m.ClientHost != ""}
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

// kafkaGroupPartitionMembers 返回 topic 上 partition -> 负责该分区的 member。
func kafkaGroupPartitionMembers(members []kafka.DescribeGroupsResponseMember, topic string) map[int]kafka.DescribeGroupsResponseMember {
	out := map[int]kafka.DescribeGroupsResponseMember{}
	for _, m := range members {
		for _, t := range m.MemberAssignments.Topics {
			if t.Topic != topic {
				continue
			}
			for _, p := range t.Partitions {
				out[p] = m
			}
		}
	}
	return out
}

func kafkaGroupHasTopic(g kafka.DescribeGroupsResponseGroup, topic string) bool {
	for _, m := range g.Members {
		for _, t := range m.MemberMetadata.Topics {
			if t == topic {
				return true
			}
		}
		for _, t := range m.MemberAssignments.Topics {
			if t.Topic == topic {
				return true
			}
		}
	}
	return false
}
