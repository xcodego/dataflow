package app

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// KafkaClient 是到 Kafka 集群的连接配置（按需拨号，不长期占连接）。
type KafkaClient struct {
	Brokers   []string
	Dialer    *kafka.Dialer
	Transport *kafka.Transport
}

// Close 释放空闲连接；KafkaClient 本身没有必须关闭的句柄。
func (k *KafkaClient) Close() {
	if k == nil || k.Transport == nil {
		return
	}
	k.Transport.CloseIdleConnections()
}

// Ping 拨号首个 broker 并拉取 broker 列表，验证连通与认证。
func (k *KafkaClient) Ping(ctx context.Context) error {
	if k == nil || len(k.Brokers) == 0 {
		return fmt.Errorf("no kafka brokers")
	}
	conn, err := k.Dialer.DialContext(ctx, "tcp", k.Brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.Brokers()
	return err
}

// splitHostPorts 解析 host：逗号分隔；每项可以是 host 或 host:port，无端口时用 port。
// kafka / rabbitmq 共用。
func splitHostPorts(host string, port int) []string {
	var out []string
	for _, p := range strings.Split(host, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(p); err == nil {
			out = append(out, p)
			continue
		}
		out = append(out, net.JoinHostPort(p, strconv.Itoa(port)))
	}
	return out
}

func openKafka(c DBConfig, tlsCfg *tls.Config) (*KafkaClient, error) {
	brokers := splitHostPorts(c.Host, c.Port)
	if len(brokers) == 0 {
		return nil, fmt.Errorf("empty kafka brokers")
	}
	dialTimeout := c.durOpt("connect_timeout")
	idle := c.durOpt("conn_max_idle_time")
	dialer := &kafka.Dialer{
		Timeout:   dialTimeout,
		DualStack: true,
	}
	transport := &kafka.Transport{
		Dial:        (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
		DialTimeout: dialTimeout,
		IdleTimeout: idle,
	}
	if c.User != "" {
		mech := plain.Mechanism{Username: c.User, Password: c.Password}
		dialer.SASLMechanism = mech
		transport.SASL = mech
	}
	if tlsCfg != nil {
		dialer.TLS = tlsCfg
		transport.TLS = tlsCfg
	}
	return &KafkaClient{Brokers: brokers, Dialer: dialer, Transport: transport}, nil
}
