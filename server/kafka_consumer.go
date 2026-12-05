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

// showKafkaTopicConsumers 实现 SHOW TABLE STATUS topic，结果同 SELECT consumer FROM topic。
func (c *conn) showKafkaTopicConsumers(ctx context.Context, db *app.Database, topic string) error {
	if strings.HasPrefix(topic, "__") {
		return newErr(1105, "HY000", "internal topic '%s' is not allowed", topic)
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	groups, err := kafkaListConsumers(qctx, db, topic)
	if err != nil {
		if errors.Is(err, kafka.UnknownTopicOrPartition) {
			return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, topic)
		}
		return newErr(1105, "HY000", "show table status on database '%s': %s", db.Name, err.Error())
	}
	rows := make([][]sql.NullString, len(groups))
	for i, g := range groups {
		rows[i] = []sql.NullString{{String: g, Valid: true}}
	}
	return c.writeResultSet([]string{"consumer"}, rows)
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
	related := map[string]struct{}{}
	var pending []string
	for _, g := range desc.Groups {
		if g.Error != nil {
			continue
		}
		if kafkaGroupHasTopic(g, topic) {
			related[g.GroupID] = struct{}{}
			continue
		}
		pending = append(pending, g.GroupID)
	}

	topicsReq := map[string][]int{topic: parts}
	for _, gid := range pending {
		of, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
			GroupID: gid,
			Topics:  topicsReq,
		})
		if err != nil || of.Error != nil {
			continue
		}
		for _, p := range of.Topics[topic] {
			if p.Error == nil && p.CommittedOffset >= 0 {
				related[gid] = struct{}{}
				break
			}
		}
	}

	out := make([]string, 0, len(related))
	for id := range related {
		out = append(out, id)
	}
	slices.Sort(out)
	return out, nil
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
