package app

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// RabbitClient 是到 RabbitMQ 的 AMQP 连接，并用 Management HTTP API 列队列与交换机。
// addrs 可含多个节点（host:port）；每次拨号随机打乱顺序再依次尝试，连上其一即可。
type RabbitClient struct {
	mu             sync.Mutex
	conn           *amqp.Connection
	addrs          []string // host:port，拨号候选
	uri            amqp.URI // 用户/密码/vhost/scheme；Host/Port 在拨号时按当前地址填充
	tlsCfg         *tls.Config
	dialTimeout    time.Duration
	hostFrom       string // 拨号时把地址主机从 hostFrom 换成 hostTo（空表示不替换）
	hostTo         string
	ManagementURL  string // 如 http://127.0.0.1:15672（取首个地址的主机 + management_port）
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
	if len(r.addrs) == 0 {
		return fmt.Errorf("no rabbitmq addresses")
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
	order := append([]string(nil), r.addrs...)
	rand.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	var errs []string
	for _, addr := range order {
		host, portStr, err := net.SplitHostPort(addr)
		if err != nil {
			errs = append(errs, addr+": "+err.Error())
			continue
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			errs = append(errs, addr+": bad port")
			continue
		}
		uri := r.uri
		uri.Host = host
		uri.Port = port
		cfg := amqp.Config{
			Vhost: uri.Vhost,
			Dial: func(network, a string) (net.Conn, error) {
				d := net.Dialer{Timeout: deadline}
				if r.hostFrom != "" {
					return hostMapDialer{from: r.hostFrom, to: r.hostTo, d: d}.DialContext(ctx, network, a)
				}
				return d.DialContext(ctx, network, a)
			},
			Heartbeat:       10 * time.Second,
			Locale:          "en_US",
			TLSClientConfig: r.tlsCfg,
		}
		conn, err := amqp.DialConfig(uri.String(), cfg)
		if err != nil {
			errs = append(errs, addr+": "+err.Error())
			continue
		}
		r.conn = conn
		r.uri = uri
		return nil
	}
	return fmt.Errorf("rabbitmq dial: %s", strings.Join(errs, "; "))
}

// ListQueues 经 Management API 列出当前 vhost 的队列名。
func (r *RabbitClient) ListQueues(ctx context.Context) ([]string, error) {
	var items []struct {
		Name string `json:"name"`
	}
	if err := r.managementGet(ctx, "/api/queues/"+url.PathEscape(r.Vhost), &items); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(items))
	for _, it := range items {
		names = append(names, it.Name)
	}
	return names, nil
}

// RabbitQueue 是 Management API 返回的队列摘要。
type RabbitQueue struct {
	Name            string
	State           string
	Durable         bool
	AutoDelete      bool
	Exclusive       bool
	Messages        int64
	MessagesReady   int64
	MessagesUnacked int64
	Consumers       int64
	Memory          int64
}

// QueueExists 经 Management API 判断队列是否存在。
func (r *RabbitClient) QueueExists(ctx context.Context, name string) (bool, error) {
	q, err := r.GetQueue(ctx, name)
	if err != nil {
		return false, err
	}
	return q != nil, nil
}

// GetQueue 经 Management API 取单个队列详情；不存在返回 (nil, nil)。
func (r *RabbitClient) GetQueue(ctx context.Context, name string) (*RabbitQueue, error) {
	path := "/api/queues/" + url.PathEscape(r.Vhost) + "/" + url.PathEscape(name)
	status, body, err := r.managementDo(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("management %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
	}
	q, err := parseRabbitQueueJSON(body)
	if err != nil {
		return nil, err
	}
	return &q, nil
}

// ListQueueDetails 经 Management API 列出当前 vhost 的队列详情。
func (r *RabbitClient) ListQueueDetails(ctx context.Context) ([]RabbitQueue, error) {
	status, body, err := r.managementDo(ctx, http.MethodGet, "/api/queues/"+url.PathEscape(r.Vhost), nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("management %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
	}
	var items []json.RawMessage
	if err := json.Unmarshal(body, &items); err != nil {
		return nil, err
	}
	out := make([]RabbitQueue, 0, len(items))
	for _, raw := range items {
		q, err := parseRabbitQueueJSON(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, nil
}

func parseRabbitQueueJSON(body []byte) (RabbitQueue, error) {
	var it struct {
		Name                   string  `json:"name"`
		State                  string  `json:"state"`
		Durable                bool    `json:"durable"`
		AutoDelete             bool    `json:"auto_delete"`
		Exclusive              bool    `json:"exclusive"`
		Messages               float64 `json:"messages"`
		MessagesReady          float64 `json:"messages_ready"`
		MessagesUnacknowledged float64 `json:"messages_unacknowledged"`
		Consumers              float64 `json:"consumers"`
		Memory                 float64 `json:"memory"`
	}
	if err := json.Unmarshal(body, &it); err != nil {
		return RabbitQueue{}, err
	}
	return RabbitQueue{
		Name:            it.Name,
		State:           it.State,
		Durable:         it.Durable,
		AutoDelete:      it.AutoDelete,
		Exclusive:       it.Exclusive,
		Messages:        int64(it.Messages),
		MessagesReady:   int64(it.MessagesReady),
		MessagesUnacked: int64(it.MessagesUnacknowledged),
		Consumers:       int64(it.Consumers),
		Memory:          int64(it.Memory),
	}, nil
}

// DeclareQueue 经 AMQP 声明队列。
func (r *RabbitClient) DeclareQueue(ctx context.Context, name string, durable, autoDelete bool) error {
	if name == "" {
		return fmt.Errorf("queue name must not be empty")
	}
	ch, err := r.Channel(ctx)
	if err != nil {
		return err
	}
	defer ch.Close()
	_, err = ch.QueueDeclare(name, durable, autoDelete, false, false, nil)
	return err
}

// RabbitMessage 是从队列取到的一条消息。
type RabbitMessage struct {
	Exchange    string
	RoutingKey  string
	DeliveryTag uint64
	Body        []byte
}

// PeekQueue 从队列头非阻塞读取至多 count 条消息，读完后全部 requeue（不真正消费）。
func (r *RabbitClient) PeekQueue(ctx context.Context, queue string, count int) ([]RabbitMessage, error) {
	return r.ConsumeQueue(ctx, queue, count, false)
}

// ConsumeQueue 从队列头非阻塞取至多 count 条。
// ack 为 true 时确认消费；为 false 时全部 nack 并 requeue（与 PeekQueue 相同）。
// 中途出错但已取到消息时返回已取到的部分（调用方按成功处理）；完全失败才返回 error。
func (r *RabbitClient) ConsumeQueue(ctx context.Context, queue string, count int, ack bool) ([]RabbitMessage, error) {
	if queue == "" {
		return nil, fmt.Errorf("queue name must not be empty")
	}
	if count < 1 {
		return nil, nil
	}
	ch, err := r.Channel(ctx)
	if err != nil {
		return nil, err
	}
	defer ch.Close()

	var held []amqp.Delivery
	done := false
	defer func() {
		if !done {
			for i := len(held) - 1; i >= 0; i-- {
				_ = held[i].Nack(false, true)
			}
			return
		}
		if ack {
			for _, d := range held {
				_ = d.Ack(false)
			}
			return
		}
		for i := len(held) - 1; i >= 0; i-- {
			_ = held[i].Nack(false, true)
		}
	}()
	out := make([]RabbitMessage, 0, count)
	for len(out) < count {
		if err := ctx.Err(); err != nil {
			if len(out) > 0 {
				break
			}
			return nil, err
		}
		msg, ok, err := ch.Get(queue, false)
		if err != nil {
			if len(out) > 0 {
				break
			}
			return nil, err
		}
		if !ok {
			break
		}
		held = append(held, msg)
		body := make([]byte, len(msg.Body))
		copy(body, msg.Body)
		out = append(out, RabbitMessage{
			Exchange:    msg.Exchange,
			RoutingKey:  msg.RoutingKey,
			DeliveryTag: msg.DeliveryTag,
			Body:        body,
		})
	}
	done = true
	return out, nil
}

// DropQueue 经 Management API 删除队列（连带其绑定）。
func (r *RabbitClient) DropQueue(ctx context.Context, name string) error {
	if name == "" {
		return fmt.Errorf("queue name must not be empty")
	}
	path := "/api/queues/" + url.PathEscape(r.Vhost) + "/" + url.PathEscape(name)
	status, body, err := r.managementDo(ctx, http.MethodDelete, path, nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound || status == http.StatusOK || status == http.StatusNoContent {
		return nil
	}
	return fmt.Errorf("management %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
}

// RabbitExchange 是 Management API 返回的交换机摘要。
type RabbitExchange struct {
	Name       string
	Type       string
	Durable    bool
	AutoDelete bool
	Internal   bool
}

// IsBuiltinExchange 判断是否为 AMQP/RabbitMQ 预置交换机（默认交换机 "" 与 amq.*）。
func IsBuiltinExchange(name string) bool {
	return name == "" || strings.HasPrefix(strings.ToLower(name), "amq.")
}

// ListExchanges 经 Management API 列出当前 vhost 的交换机（不含预置交换机）。
func (r *RabbitClient) ListExchanges(ctx context.Context) ([]RabbitExchange, error) {
	var items []struct {
		Name       string `json:"name"`
		Type       string `json:"type"`
		Durable    bool   `json:"durable"`
		AutoDelete bool   `json:"auto_delete"`
		Internal   bool   `json:"internal"`
	}
	if err := r.managementGet(ctx, "/api/exchanges/"+url.PathEscape(r.Vhost), &items); err != nil {
		return nil, err
	}
	out := make([]RabbitExchange, 0, len(items))
	for _, it := range items {
		if IsBuiltinExchange(it.Name) {
			continue
		}
		out = append(out, RabbitExchange{
			Name:       it.Name,
			Type:       it.Type,
			Durable:    it.Durable,
			AutoDelete: it.AutoDelete,
			Internal:   it.Internal,
		})
	}
	return out, nil
}

// GetExchange 经 Management API 取单个交换机；不存在返回 (nil, nil)。
func (r *RabbitClient) GetExchange(ctx context.Context, name string) (*RabbitExchange, error) {
	path := "/api/exchanges/" + url.PathEscape(r.Vhost) + "/" + url.PathEscape(name)
	status, body, err := r.managementDo(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("management %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
	}
	var it struct {
		Name       string `json:"name"`
		Type       string `json:"type"`
		Durable    bool   `json:"durable"`
		AutoDelete bool   `json:"auto_delete"`
		Internal   bool   `json:"internal"`
	}
	if err := json.Unmarshal(body, &it); err != nil {
		return nil, err
	}
	return &RabbitExchange{
		Name:       it.Name,
		Type:       it.Type,
		Durable:    it.Durable,
		AutoDelete: it.AutoDelete,
		Internal:   it.Internal,
	}, nil
}

// DeclareExchange 经 AMQP 声明交换机；预置交换机（"" / amq.*）不允许声明。
func (r *RabbitClient) DeclareExchange(ctx context.Context, name, kind string, durable, autoDelete, internal bool) error {
	if IsBuiltinExchange(name) {
		return fmt.Errorf("reserved exchange %q cannot be declared", name)
	}
	ch, err := r.Channel(ctx)
	if err != nil {
		return err
	}
	defer ch.Close()
	return ch.ExchangeDeclare(name, kind, durable, autoDelete, internal, false, nil)
}

// RabbitBinding 是 Management API 返回的绑定摘要。
type RabbitBinding struct {
	Source          string
	Destination     string
	DestinationType string // queue / exchange
	RoutingKey      string
	PropertiesKey   string
}

// ListExchangeSourceBindings 列出以该交换机为 source 的绑定。
func (r *RabbitClient) ListExchangeSourceBindings(ctx context.Context, exchange string) ([]RabbitBinding, error) {
	path := "/api/exchanges/" + url.PathEscape(r.Vhost) + "/" + url.PathEscape(exchange) + "/bindings/source"
	var items []struct {
		Source          string `json:"source"`
		Destination     string `json:"destination"`
		DestinationType string `json:"destination_type"`
		RoutingKey      string `json:"routing_key"`
		PropertiesKey   string `json:"properties_key"`
	}
	if err := r.managementGet(ctx, path, &items); err != nil {
		return nil, err
	}
	out := make([]RabbitBinding, 0, len(items))
	for _, it := range items {
		out = append(out, RabbitBinding{
			Source:          it.Source,
			Destination:     it.Destination,
			DestinationType: it.DestinationType,
			RoutingKey:      it.RoutingKey,
			PropertiesKey:   it.PropertiesKey,
		})
	}
	return out, nil
}

// BindQueue 经 AMQP 把 queue 绑定到 exchange（routingKey 可为 ""）。
func (r *RabbitClient) BindQueue(ctx context.Context, queue, exchange, routingKey string) error {
	if queue == "" {
		return fmt.Errorf("queue name must not be empty")
	}
	if exchange == "" {
		return fmt.Errorf("exchange name must not be empty")
	}
	ch, err := r.Channel(ctx)
	if err != nil {
		return err
	}
	defer ch.Close()
	return ch.QueueBind(queue, routingKey, exchange, false, nil)
}

// UnbindQueueKey 经 AMQP 解除 queue 与 exchange 在指定 routingKey 上的绑定（无 arguments）。
func (r *RabbitClient) UnbindQueueKey(ctx context.Context, queue, exchange, routingKey string) error {
	if queue == "" {
		return fmt.Errorf("queue name must not be empty")
	}
	if exchange == "" {
		return fmt.Errorf("exchange name must not be empty")
	}
	ch, err := r.Channel(ctx)
	if err != nil {
		return err
	}
	defer ch.Close()
	return ch.QueueUnbind(queue, routingKey, exchange, nil)
}

// ListQueueBindings 列出以该 queue 为 destination 的绑定。
func (r *RabbitClient) ListQueueBindings(ctx context.Context, queue string) ([]RabbitBinding, error) {
	path := "/api/queues/" + url.PathEscape(r.Vhost) + "/" + url.PathEscape(queue) + "/bindings"
	var items []struct {
		Source          string `json:"source"`
		Destination     string `json:"destination"`
		DestinationType string `json:"destination_type"`
		RoutingKey      string `json:"routing_key"`
		PropertiesKey   string `json:"properties_key"`
	}
	if err := r.managementGet(ctx, path, &items); err != nil {
		return nil, err
	}
	out := make([]RabbitBinding, 0, len(items))
	for _, it := range items {
		out = append(out, RabbitBinding{
			Source:          it.Source,
			Destination:     it.Destination,
			DestinationType: it.DestinationType,
			RoutingKey:      it.RoutingKey,
			PropertiesKey:   it.PropertiesKey,
		})
	}
	return out, nil
}

// UnbindQueue 删除 queue 到 exchange 的一条绑定（Management DELETE，按 properties_key）。
func (r *RabbitClient) UnbindQueue(ctx context.Context, exchange, queue, propertiesKey string) error {
	path := "/api/bindings/" + url.PathEscape(r.Vhost) + "/e/" + url.PathEscape(exchange) +
		"/q/" + url.PathEscape(queue) + "/" + url.PathEscape(propertiesKey)
	status, body, err := r.managementDo(ctx, http.MethodDelete, path, nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound || status == http.StatusOK || status == http.StatusNoContent {
		return nil
	}
	return fmt.Errorf("management %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
}

// UnbindAllQueueFromExchange 解除 queue 与指定 exchange 的全部绑定。
func (r *RabbitClient) UnbindAllQueueFromExchange(ctx context.Context, queue, exchange string) error {
	bindings, err := r.ListQueueBindings(ctx, queue)
	if err != nil {
		return err
	}
	for _, b := range bindings {
		if b.Source != exchange {
			continue
		}
		if err := r.UnbindQueue(ctx, exchange, queue, b.PropertiesKey); err != nil {
			return fmt.Errorf("unbind queue %q from exchange %q key %q: %w", queue, exchange, b.PropertiesKey, err)
		}
	}
	return nil
}

// DropExchange 先解绑所有绑定到该交换机的 queue，再经 Management API 删除交换机。
// 预置交换机（"" / amq.*）不允许删除。
func (r *RabbitClient) DropExchange(ctx context.Context, name string) error {
	if IsBuiltinExchange(name) {
		return fmt.Errorf("reserved exchange %q cannot be dropped", name)
	}
	bindings, err := r.ListExchangeSourceBindings(ctx, name)
	if err != nil {
		return err
	}
	for _, b := range bindings {
		if !strings.EqualFold(b.DestinationType, "queue") {
			continue
		}
		if err := r.UnbindQueue(ctx, name, b.Destination, b.PropertiesKey); err != nil {
			return fmt.Errorf("unbind queue %q from exchange %q: %w", b.Destination, name, err)
		}
	}
	path := "/api/exchanges/" + url.PathEscape(r.Vhost) + "/" + url.PathEscape(name)
	status, body, err := r.managementDo(ctx, http.MethodDelete, path, nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound || status == http.StatusOK || status == http.StatusNoContent {
		return nil
	}
	return fmt.Errorf("management %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
}

// managementGet 请求 Management HTTP API 并将 JSON 解到 dest。
func (r *RabbitClient) managementGet(ctx context.Context, path string, dest any) error {
	status, body, err := r.managementDo(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("management %s: %s", http.StatusText(status), strings.TrimSpace(string(body)))
	}
	return json.Unmarshal(body, dest)
}

// managementDo 发 Management HTTP 请求，返回状态码与响应体（最多 8MiB）。
func (r *RabbitClient) managementDo(ctx context.Context, method, path string, reqBody any) (int, []byte, error) {
	var reader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(r.ManagementURL, "/")+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.user != "" {
		req.SetBasicAuth(r.user, r.password)
	}
	resp, err := r.HTTP.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, body, nil
}

func openRabbit(c DBConfig, tlsCfg *tls.Config) (*RabbitClient, error) {
	addrs := splitHostPorts(c.Host, c.Port)
	if len(addrs) == 0 {
		return nil, fmt.Errorf("empty rabbitmq addresses")
	}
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
	mgmtHost, _, err := net.SplitHostPort(addrs[0])
	if err != nil {
		return nil, fmt.Errorf("rabbitmq address %q: %w", addrs[0], err)
	}
	uri := amqp.URI{
		Scheme:   scheme,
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
	netDialer := net.Dialer{Timeout: dialTimeout}
	dialCtx := netDialer.DialContext
	from, to := c.Options["host_from"], c.Options["host_to"]
	if from != "" && to != "" {
		// 节点地址可能是内网主机名，外网连不上：AMQP 与 Management HTTP 拨号时都把 host_from 换成 host_to。
		dialCtx = hostMapDialer{from: from, to: to, d: netDialer}.DialContext
	}
	transport := &http.Transport{
		Proxy:               nil,
		DialContext:         dialCtx,
		TLSHandshakeTimeout: dialTimeout,
		IdleConnTimeout:     c.durOpt("conn_max_idle_time"),
		TLSClientConfig:     tlsCfg,
	}
	return &RabbitClient{
		addrs:         addrs,
		uri:           uri,
		tlsCfg:        tlsCfg,
		dialTimeout:   dialTimeout,
		hostFrom:      from,
		hostTo:        to,
		ManagementURL: fmt.Sprintf("%s://%s", mgmtScheme, net.JoinHostPort(mgmtHost, strconv.Itoa(mgmtPort))),
		user:          c.User,
		password:      c.Password,
		HTTP:          &http.Client{Timeout: httpTimeout, Transport: transport},
		Vhost:         vhost,
	}, nil
}
