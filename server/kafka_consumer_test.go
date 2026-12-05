package server

import (
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
)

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
