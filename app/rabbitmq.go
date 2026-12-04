package app

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// RabbitClient 是到 RabbitMQ 的 AMQP 连接，并用 Management HTTP API 列队列。
type RabbitClient struct {
	mu             sync.Mutex
	conn           *amqp.Connection
	uri            amqp.URI
	tlsCfg         *tls.Config
	dialTimeout    time.Duration
	ManagementURL  string // 如 http://127.0.0.1:15672
	user, password string
	HTTP           *http.Client
	Vhost          string
}

// Close 关闭 AMQP 连接与 HTTP 空闲连接。
func (r *RabbitClient) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conn != nil {
		_ = r.conn.Close()
		r.conn = nil
	}
	if r.HTTP != nil {
		r.HTTP.CloseIdleConnections()
	}
}

// Ping 验证 AMQP 连通；连接已断开时尝试重拨。
func (r *RabbitClient) Ping(ctx context.Context) error {
	ch, err := r.Channel(ctx)
	if err != nil {
		return err
	}
	defer ch.Close()
	return nil
}

// Channel 返回一条可用 channel；必要时重连。
func (r *RabbitClient) Channel(ctx context.Context) (*amqp.Channel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conn == nil || r.conn.IsClosed() {
		if err := r.dialLocked(ctx); err != nil {
			return nil, err
		}
	}
	return r.conn.Channel()
}

func (r *RabbitClient) dialLocked(ctx context.Context) error {
	if r.conn != nil {
		_ = r.conn.Close()
		r.conn = nil
	}
	deadline := r.dialTimeout
	if deadline <= 0 {
		deadline = 5 * time.Second
	}
	if dl, ok := ctx.Deadline(); ok {
		if d := time.Until(dl); d > 0 && d < deadline {
			deadline = d
		}
	}
	cfg := amqp.Config{
		Vhost: r.uri.Vhost,
		Dial: func(network, addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: deadline}
			return d.DialContext(ctx, network, addr)
		},
		Heartbeat:       10 * time.Second,
		Locale:          "en_US",
		TLSClientConfig: r.tlsCfg,
	}
	conn, err := amqp.DialConfig(r.uri.String(), cfg)
	if err != nil {
		return err
	}
	r.conn = conn
	return nil
}

// ListQueues 经 Management API 列出当前 vhost 的队列名。
func (r *RabbitClient) ListQueues(ctx context.Context) ([]string, error) {
	path := "/api/queues/" + url.PathEscape(r.Vhost)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(r.ManagementURL, "/")+path, nil)
	if err != nil {
		return nil, err
	}
	if r.user != "" {
		req.SetBasicAuth(r.user, r.password)
	}
	resp, err := r.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("management %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var items []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(body, &items); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(items))
	for _, it := range items {
		names = append(names, it.Name)
	}
	return names, nil
}

func openRabbit(c DBConfig, tlsCfg *tls.Config) (*RabbitClient, error) {
	vhost := c.Database
	if vhost == "" {
		vhost = "/"
	}
	scheme := "amqp"
	mgmtScheme := "http"
	if tlsCfg != nil {
		scheme = "amqps"
		mgmtScheme = "https"
	}
	uri := amqp.URI{
		Scheme:   scheme,
		Host:     c.Host,
		Port:     c.Port,
		Username: c.User,
		Password: c.Password,
		Vhost:    vhost,
	}
	mgmtPort := c.intOpt("management_port")
	dialTimeout := c.durOpt("connect_timeout")
	httpTimeout := dialTimeout
	if httpTimeout < 5*time.Second {
		httpTimeout = 5 * time.Second
	}
	transport := &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: dialTimeout}).DialContext,
		TLSHandshakeTimeout: dialTimeout,
		IdleConnTimeout:     c.durOpt("conn_max_idle_time"),
		TLSClientConfig:     tlsCfg,
	}
	return &RabbitClient{
		uri:           uri,
		tlsCfg:        tlsCfg,
		dialTimeout:   dialTimeout,
		ManagementURL: fmt.Sprintf("%s://%s", mgmtScheme, net.JoinHostPort(c.Host, strconv.Itoa(mgmtPort))),
		user:          c.User,
		password:      c.Password,
		HTTP:          &http.Client{Timeout: httpTimeout, Transport: transport},
		Vhost:         vhost,
	}, nil
}
