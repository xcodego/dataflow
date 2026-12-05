package server

import (
	"errors"
	"strconv"
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestIsKafkaConsumeFromGroup(t *testing.T) {
	yes := []string{
		"CONSUME 5 FROM orders.cg1",
		"consume 1 from `t`.`g` COMMIT",
		"CONSUME 10 FROM t.g COMMIT",
	}
	for _, sql := range yes {
		toks, err := tokenize(sql)
		if err != nil {
			t.Fatalf("tokenize %q: %v", sql, err)
		}
		if !isKafkaConsumeFromGroup(toks) {
			t.Errorf("%q: want from-group form", sql)
		}
	}
	no := []string{
		"CONSUME orders 5",
		"CONSUME orders 0 5",
		"CONSUME 5",
		"PEEK orders 0 5",
		"SELECT * FROM t",
	}
	for _, sql := range no {
		toks, err := tokenize(sql)
		if err != nil {
			t.Fatalf("tokenize %q: %v", sql, err)
		}
		if isKafkaConsumeFromGroup(toks) {
			t.Errorf("%q: unexpected from-group form", sql)
		}
	}
}

func TestParseKafkaConsumeFromGroup(t *testing.T) {
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(100)
	t.Cleanup(func() { maxLimit.cur.Store(old) })

	ok := []struct {
		sql          string
		n            int64
		topic, group string
		commit       bool
	}{
		{"CONSUME 5 FROM orders.cg1", 5, "orders", "cg1", false},
		{"consume 1 from `my-topic`.`df-cg` COMMIT", 1, "my-topic", "df-cg", true},
		{"CONSUME 10 FROM t.g commit", 10, "t", "g", true},
	}
	for _, tt := range ok {
		toks, err := tokenize(tt.sql)
		if err != nil {
			t.Fatalf("tokenize %q: %v", tt.sql, err)
		}
		p := &parser{toks: toks}
		if !p.kw("CONSUME") {
			t.Fatalf("%q: expected CONSUME", tt.sql)
		}
		countTok := p.next()
		n, err := strconv.ParseInt(countTok.text, 10, 64)
		if err != nil || n != tt.n {
			t.Fatalf("%q: count=%v err=%v", tt.sql, countTok.text, err)
		}
		if !p.kw("FROM") {
			t.Fatalf("%q: expected FROM", tt.sql)
		}
		topic, group, err := kafkaTopicGroupName(p)
		if err != nil || topic != tt.topic || group != tt.group {
			t.Fatalf("%q: topic=%q group=%q err=%v", tt.sql, topic, group, err)
		}
		gotCommit := p.kw("COMMIT")
		if gotCommit != tt.commit || !p.done() {
			t.Errorf("%q: commit=%v done=%v", tt.sql, gotCommit, p.done())
		}
	}

	bad := []struct {
		sql  string
		code uint16
	}{
		{"CONSUME FROM orders.cg1", 1064},
		{"CONSUME 0 FROM orders.cg1", 1064},
		{"CONSUME x FROM orders.cg1", 1064},
		{"CONSUME 5 FROM orders", 1064},
		{"CONSUME 5 FROM __x.g", 1105},
		{"CONSUME 5 FROM orders.cg1 EXTRA", 1064},
		{"CONSUME 101 FROM orders.cg1", 1105},
	}
	for _, tt := range bad {
		toks, err := tokenize(tt.sql)
		if err != nil {
			t.Fatalf("tokenize %q: %v", tt.sql, err)
		}
		got := parseConsumeFromGroupErr(toks)
		var me *mysqlError
		if got == nil || !errors.As(got, &me) || me.code != tt.code {
			t.Errorf("%q: %v, want code %d", tt.sql, got, tt.code)
		}
	}
}

func parseConsumeFromGroupErr(toks []token) error {
	p := &parser{toks: toks}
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
	_, _, err = kafkaTopicGroupName(p)
	if err != nil {
		return err
	}
	_ = p.kw("COMMIT")
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	return nil
}

func TestParseShowTableStatusTopic(t *testing.T) {
	parse := func(sql string) (table string, err error) {
		toks, err := tokenize(sql)
		if err != nil {
			t.Fatalf("tokenize %q: %v", sql, err)
		}
		p := &parser{toks: toks}
		if !p.kw("SHOW") || !p.kw("TABLE") || !p.kw("STATUS") {
			t.Fatalf("%q: not SHOW TABLE STATUS", sql)
		}
		if p.kw("FROM", "IN") {
			t := p.next()
			if t.kind != 'w' && t.kind != 'i' || t.text == "" {
				return "", syntaxErr(t.text)
			}
		}
		if p.kw("LIKE") {
			t := p.next()
			if t.kind != 's' {
				return "", syntaxErr(t.text)
			}
			if !p.done() {
				return "", syntaxErr(p.peek().text)
			}
			return "", nil
		}
		if !p.done() {
			t := p.next()
			if !isIdentToken(t) || t.text == "" {
				return "", syntaxErr(t.text)
			}
			table = t.text
		}
		if !p.done() {
			return "", syntaxErr(p.peek().text)
		}
		return table, nil
	}

	if got, err := parse("SHOW TABLE STATUS orders"); err != nil || got != "orders" {
		t.Fatalf("topic: got %q err %v", got, err)
	}
	if got, err := parse("SHOW TABLE STATUS FROM k `my-topic`"); err != nil || got != "my-topic" {
		t.Fatalf("from db topic: got %q err %v", got, err)
	}
	if got, err := parse("SHOW TABLE STATUS LIKE 'o%'"); err != nil || got != "" {
		t.Fatalf("like: got %q err %v", got, err)
	}
	if got, err := parse("SHOW TABLE STATUS"); err != nil || got != "" {
		t.Fatalf("plain: got %q err %v", got, err)
	}
	_, err := parse("SHOW TABLE STATUS orders junk")
	var me *mysqlError
	if err == nil || !errors.As(err, &me) || me.code != 1064 {
		t.Fatalf("extra: %v", err)
	}
}

func TestKafkaGroupHasTopic(t *testing.T) {
	g := kafka.DescribeGroupsResponseGroup{
		GroupID: "g1",
		Members: []kafka.DescribeGroupsResponseMember{{
			MemberMetadata: kafka.DescribeGroupsResponseMemberMetadata{
				Topics: []string{"orders", "payments"},
			},
		}},
	}
	if !kafkaGroupHasTopic(g, "orders") || kafkaGroupHasTopic(g, "other") {
		t.Fatalf("metadata topics: %+v", g)
	}
	g = kafka.DescribeGroupsResponseGroup{
		GroupID: "g2",
		Members: []kafka.DescribeGroupsResponseMember{{
			MemberAssignments: kafka.DescribeGroupsResponseAssignments{
				Topics: []kafka.GroupMemberTopic{{Topic: "orders", Partitions: []int{0, 1}}},
			},
		}},
	}
	if !kafkaGroupHasTopic(g, "orders") || kafkaGroupHasTopic(g, "x") {
		t.Fatalf("assignments: %+v", g)
	}
	if kafkaGroupHasTopic(kafka.DescribeGroupsResponseGroup{GroupID: "empty"}, "orders") {
		t.Fatal("empty group should not match")
	}
}

func TestKafkaTopicStatusCols(t *testing.T) {
	want := []string{"topic", "partitions", "replicas", "messages", "retention_ms", "retention_bytes", "cleanup_policy"}
	if len(kafkaTopicStatusCols) != len(want) {
		t.Fatalf("cols len = %d, want %d", len(kafkaTopicStatusCols), len(want))
	}
	for i := range want {
		if kafkaTopicStatusCols[i] != want[i] {
			t.Fatalf("cols[%d] = %q, want %q", i, kafkaTopicStatusCols[i], want[i])
		}
	}
}

func TestFormatKafkaRetentionMs(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"-1", "unlimited"},
		{"0", "0ms"},
		{"500", "500ms"},
		{"1000", "1s"},
		{"1500", "1s500ms"},
		{"60000", "1m"},
		{"90000", "1m30s"},
		{"3600000", "1h"},
		{"86400000", "1d"},
		{"604800000", "7d"},
		{"90061001", "1d1h1m1s1ms"},
		{"not-a-number", "not-a-number"},
	}
	for _, tt := range tests {
		if got := formatKafkaRetentionMs(tt.in); got != tt.want {
			t.Errorf("formatKafkaRetentionMs(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestFormatKafkaRetentionBytes(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"-1", "unlimited"},
		{"0", "0B"},
		{"512", "512B"},
		{"1024", "1KiB"},
		{"1536", "1.5KiB"},
		{"1048576", "1MiB"},
		{"1073741824", "1GiB"},
		{"1610612736", "1.5GiB"},
		{"bogus", "bogus"},
	}
	for _, tt := range tests {
		if got := formatKafkaRetentionBytes(tt.in); got != tt.want {
			t.Errorf("formatKafkaRetentionBytes(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestKafkaGroupPartitionMembers(t *testing.T) {
	m0 := kafka.DescribeGroupsResponseMember{
		MemberID: "m0", ClientID: "c0", ClientHost: "/10.0.0.1",
		MemberAssignments: kafka.DescribeGroupsResponseAssignments{
			Topics: []kafka.GroupMemberTopic{{Topic: "orders", Partitions: []int{0, 2}}},
		},
	}
	m1 := kafka.DescribeGroupsResponseMember{
		MemberID: "m1", ClientID: "c1", ClientHost: "/10.0.0.2",
		MemberAssignments: kafka.DescribeGroupsResponseAssignments{
			Topics: []kafka.GroupMemberTopic{{Topic: "orders", Partitions: []int{1}}},
		},
	}
	got := kafkaGroupPartitionMembers([]kafka.DescribeGroupsResponseMember{m0, m1}, "orders")
	if len(got) != 3 || got[0].MemberID != "m0" || got[1].MemberID != "m1" || got[2].MemberID != "m0" {
		t.Fatalf("got %+v", got)
	}
	if len(kafkaGroupPartitionMembers([]kafka.DescribeGroupsResponseMember{m0}, "other")) != 0 {
		t.Fatal("other topic should be empty")
	}
}
