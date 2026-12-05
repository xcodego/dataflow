package app

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.uber.org/zap"
)

// DBConfig 描述一个外部数据库连接，对应 databases 表中的一行。
// 各类型通用的字段放在固定列；类型专属的选项（如 redis_cluster 的 host_from）放在 Options，
// 以 JSON 存入 options 列，新增类型不需要再改表结构。
type DBConfig struct {
	Name     string
	Type     string
	Host     string
	Port     int
	User     string
	Password string
	Database string
	Options  map[string]string
}

// DBIntOption 是数值型可选项的默认值与取值范围（闭区间）。
type DBIntOption struct{ Default, Min, Max int }

// DBIntOptions 按类型列出数值型可选项，时间单位为秒。未指定时使用默认值，取值范围由服务端校验。
// 默认值取一般线上配置：超时避免请求长时间挂起，连接池足够常规并发使用，空闲连接及时回收以免被中间的负载均衡器断开。
// mysqlIntOptions 供 mysql / doris（MySQL 协议）共用。
var mysqlIntOptions = map[string]DBIntOption{
	"connect_timeout":    {5, 1, 300},
	"read_timeout":       {30, 1, 3600},
	"write_timeout":      {30, 1, 3600},
	"max_open_conns":     {100, 1, 1000},
	"max_idle_conns":     {50, 0, 1000},
	"conn_max_lifetime":  {1800, 0, 86400},
	"conn_max_idle_time": {300, 0, 86400},
}

// pgIntOptions 供 risingwave（PostgreSQL 协议）使用。
var pgIntOptions = map[string]DBIntOption{
	"connect_timeout":    {5, 1, 300},
	"max_open_conns":     {100, 1, 1000},
	"max_idle_conns":     {50, 0, 1000},
	"conn_max_lifetime":  {1800, 0, 86400},
	"conn_max_idle_time": {300, 0, 86400},
}

// clickhouseIntOptions：原生协议有 DialTimeout / ReadTimeout；写超时由转发 context 控制。
var clickhouseIntOptions = map[string]DBIntOption{
	"connect_timeout":    {5, 1, 300},
	"read_timeout":       {30, 1, 3600},
	"max_open_conns":     {100, 1, 1000},
	"max_idle_conns":     {50, 0, 1000},
	"conn_max_lifetime":  {1800, 0, 86400},
	"conn_max_idle_time": {300, 0, 86400},
}

var DBIntOptions = map[string]map[string]DBIntOption{
	"mysql":      mysqlIntOptions,
	"doris":      mysqlIntOptions,
	"clickhouse": clickhouseIntOptions,
	// risingwave 走 PostgreSQL 协议：连接池参数与 mysql 相同；单次查询超时由转发 context 控制，没有独立的读写超时选项。
	"risingwave": pgIntOptions,
	// kafka 按需拨号；connect_timeout 用于建连与 ping，conn_max_idle_time 是 Transport 空闲断开时间。
	"kafka": {
		"connect_timeout":    {5, 1, 300},
		"conn_max_idle_time": {300, 0, 86400},
	},
	// rabbitmq：AMQP 建连；management_port 供 QUEUES / EXCHANGES / SHOW TABLES / SHOW EXCHANGES 走 Management HTTP API。
	"rabbitmq": {
		"connect_timeout":    {5, 1, 300},
		"conn_max_idle_time": {300, 0, 86400},
		"management_port":    {15672, 1, 65535},
	},
	// s3：AWS S3 / S3 兼容（MinIO 等）；read_timeout 为单个 HTTP 请求总超时。
	"s3": {
		"connect_timeout":    {5, 1, 300},
		"read_timeout":       {30, 1, 3600},
		"max_idle_conns":     {50, 1, 1000},
		"conn_max_idle_time": {300, 0, 86400},
	},
	"redis": {
		"connect_timeout":    {5, 1, 300},
		"read_timeout":       {3, 1, 300},
		"write_timeout":      {3, 1, 300},
		"pool_size":          {100, 1, 1000},
		"min_idle_conns":     {10, 0, 1000},
		"max_retries":        {3, 0, 10},
		"conn_max_idle_time": {300, 1, 86400},
	},
	"redis_cluster": {
		"connect_timeout":    {5, 1, 300},
		"read_timeout":       {3, 1, 300},
		"write_timeout":      {3, 1, 300},
		"pool_size":          {100, 1, 1000},
		"min_idle_conns":     {10, 0, 1000},
		"max_retries":        {3, 0, 10},
		"conn_max_idle_time": {300, 1, 86400},
	},
	// elasticsearch 基于 net/http：read_timeout 是单个请求的总超时；max_idle_conns 同时是总空闲连接数与单个主机的空闲连接数，
	// 标准库中 0 表示不限，所以下限为 1。
	"elasticsearch": {
		"connect_timeout":    {5, 1, 300},
		"read_timeout":       {30, 1, 3600},
		"max_idle_conns":     {50, 1, 1000},
		"conn_max_idle_time": {300, 0, 86400},
	},
	// mongo 驱动没有按连接的读写超时，单次操作的超时由转发语句的 context 控制；connect_timeout 同时是选择节点的超时。
	// pool_size、min_idle_conns 是每个节点各自的连接池大小。
	"mongo":        mongoIntOptions,
	"mongo_shared": mongoIntOptions,
}

var mongoIntOptions = map[string]DBIntOption{
	"connect_timeout":    {5, 1, 300},
	"pool_size":          {100, 1, 1000},
	"min_idle_conns":     {0, 0, 1000},
	"conn_max_idle_time": {300, 0, 86400},
}

// MongoReadPreferences 是 read_preference 的取值（不区分大小写，键为小写），值是规范写法。
var MongoReadPreferences = map[string]string{
	"primary": "primary", "primarypreferred": "primaryPreferred", "secondary": "secondary",
	"secondarypreferred": "secondaryPreferred", "nearest": "nearest",
}

var (
	ErrDatabaseExists   = errors.New("database connection already exists")
	ErrDatabaseNotFound = errors.New("database connection not found")
	ErrDatabaseConnect  = errors.New("connect database failed")
)

const (
	dbTimeout = 5 * time.Second
	keyFile   = "meta.key"
)

// dbAEAD 用于加密 databases 表中的密码，密钥保存在 keyFile，由 Init 加载。
var dbAEAD cipher.AEAD

var (
	// dbMu 同时保护 databases 表与 dbs，保证 sqlite 与内存中的连接一致。
	dbMu sync.RWMutex
	dbs  = map[string]*Database{}
)

// loadKey 读取密钥文件，不存在则生成。密钥文件丢失后已加密的密码无法恢复。
func loadKey() error {
	key, err := os.ReadFile(keyFile)
	if errors.Is(err, os.ErrNotExist) {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return fmt.Errorf("generate %s: %w", keyFile, err)
		}
		f, err := os.OpenFile(keyFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return fmt.Errorf("create %s: %w", keyFile, err)
		}
		_, err = f.Write(key)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return fmt.Errorf("write %s: %w", keyFile, err)
		}
	} else if err != nil {
		return fmt.Errorf("read %s: %w", keyFile, err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return fmt.Errorf("invalid %s: %w", keyFile, err)
	}
	dbAEAD, err = cipher.NewGCM(block)
	if err != nil {
		return fmt.Errorf("init cipher: %w", err)
	}
	return nil
}

// encryptPassword 用 AES-GCM 加密，name 作为附加数据，防止密文被挪到别的记录上。
func encryptPassword(name, password string) (string, error) {
	nonce := make([]byte, dbAEAD.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(dbAEAD.Seal(nonce, nonce, []byte(password), []byte(name))), nil
}

func decryptPassword(name, enc string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(enc)
	if err != nil {
		return "", err
	}
	n := dbAEAD.NonceSize()
	if len(raw) < n {
		return "", errors.New("ciphertext too short")
	}
	pt, err := dbAEAD.Open(nil, raw[:n], raw[n:], []byte(name))
	return string(pt), err
}

// createSQL 生成去敏的 CREATE DATABASE 语句，密码固定显示为空字符串。
// user、database 为空（如 redis）时省略；类型专属选项按名称排序附在最后。
// s3 连 AWS 默认端点时可不填 host，此时省略 host / port。
func (c DBConfig) createSQL() string {
	quote := func(s string) string {
		return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
	}
	opts := []string{"type = " + quote(c.Type)}
	if !(c.Type == "s3" && c.Host == "") {
		opts = append(opts, "host = "+quote(c.Host))
	}
	// mongo 的端口写在 host 里；s3 无自定义 host 时也不输出 port
	if c.Type != "mongo" && c.Type != "mongo_shared" && !(c.Type == "s3" && c.Host == "") {
		opts = append(opts, "port = "+strconv.Itoa(c.Port))
	}
	if c.User != "" {
		opts = append(opts, "user = "+quote(c.User))
	}
	opts = append(opts, "password = ''")
	if c.Database != "" {
		opts = append(opts, "database = "+quote(c.Database))
	}
	for _, k := range slices.Sorted(maps.Keys(c.Options)) {
		opts = append(opts, k+" = "+quote(c.Options[k]))
	}
	return "CREATE DATABASE `" + strings.ReplaceAll(c.Name, "`", "``") + "` WITH (" + strings.Join(opts, ", ") + ")"
}

// intOpt 返回数值型选项的值。未指定（包括旧版本写入的记录）时使用默认值。
func (c DBConfig) intOpt(key string) int {
	if n, err := strconv.Atoi(c.Options[key]); err == nil {
		return n
	}
	return DBIntOptions[c.Type][key].Default
}

// durOpt 返回以秒为单位的选项对应的时长。
func (c DBConfig) durOpt(key string) time.Duration {
	return time.Duration(c.intOpt(key)) * time.Second
}

// ESClient 是 Elasticsearch 的 HTTP 客户端，自带连接池与超时，并发安全。
type ESClient struct {
	HTTP     *http.Client
	BaseURL  string // 形如 http://host:9200，不含凭据
	user     string
	password string
}

// Do 向 Elasticsearch 发送请求，path 以 / 开头，user 非空时带 Basic 认证，调用方负责关闭响应体。
// 请求带 JSON 的 Content-Type；超时由 ctx 与客户端的 read_timeout 共同决定。
func (e *ESClient) Do(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	return e.do(ctx, method, path, "application/json", body)
}

// DoNDJSON 同 Do，请求体为 NDJSON（Content-Type: application/x-ndjson），用于 _bulk 等接口。
func (e *ESClient) DoNDJSON(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	return e.do(ctx, method, path, "application/x-ndjson", body)
}

func (e *ESClient) do(ctx context.Context, method, path, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, e.BaseURL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	if e.user != "" {
		req.SetBasicAuth(e.user, e.password)
	}
	return e.HTTP.Do(req)
}

// Database 是一个已建立的外部数据库连接。按 Type 判断该用哪个客户端字段，其余字段为 nil：
//
//	mysql, doris, clickhouse, risingwave -> SQL
//	（doris 为 MySQL 协议；clickhouse 为原生协议经 clickhouse-go；risingwave 为 PostgreSQL 协议经 pgx/stdlib）
//	redis, redis_cluster           -> Redis（redis 实际是 *redis.Client，redis_cluster 是 *redis.ClusterClient）
//	elasticsearch                  -> ES（Elasticsearch 的 HTTP 客户端）
//	mongo, mongo_shared            -> Mongo（mongo 连副本集，mongo_shared 连分片集群的 mongos，都是 *mongo.Client）
//	kafka                          -> Kafka（*KafkaClient，segmentio/kafka-go）
//	rabbitmq                       -> Rabbit（*RabbitClient，amqp091-go + Management HTTP）
//	s3                             -> S3（*S3Client，aws-sdk-go-v2；含 MinIO 等兼容端点）
type Database struct {
	Name string
	Type string
	// Schema 是外部库中的库名（DBConfig.Database），语句中以网关库名限定的表会改写为它。为空时不改写。
	Schema string
	SQL    *sql.DB
	Redis  redis.UniversalClient
	ES     *ESClient
	Mongo  *mongo.Client
	Kafka  *KafkaClient
	Rabbit *RabbitClient
	S3     *S3Client
	// cmds 缓存 redis 服务端的 COMMAND 表，首次成功读取后不再变化。
	cmds atomic.Pointer[map[string]*redis.CommandInfo]
}

// RedisCommands 返回服务端的命令表（小写命令名 -> 元信息）。读取成功后缓存；失败不缓存，下次再试。
func (d *Database) RedisCommands(ctx context.Context) (map[string]*redis.CommandInfo, error) {
	if p := d.cmds.Load(); p != nil {
		return *p, nil
	}
	cmds, err := d.Redis.Command(ctx).Result()
	if err != nil {
		return nil, fmt.Errorf("command table of %s: %w", d.Name, err)
	}
	d.cmds.Store(&cmds)
	return cmds, nil
}

// GetDatabase 返回名为 name 的外部数据库连接，不存在时返回 nil。
func GetDatabase(name string) *Database {
	dbMu.RLock()
	defer dbMu.RUnlock()
	return dbs[name]
}

// Close 关闭底层客户端。
func (d *Database) Close() error {
	if d.SQL != nil {
		return d.SQL.Close()
	}
	if d.Redis != nil {
		return d.Redis.Close()
	}
	if d.ES != nil {
		d.ES.HTTP.CloseIdleConnections()
	}
	if d.Mongo != nil {
		ctx, cancel := context.WithTimeout(context.Background(), dbTimeout)
		defer cancel()
		return d.Mongo.Disconnect(ctx)
	}
	if d.Kafka != nil {
		d.Kafka.Close()
	}
	if d.Rabbit != nil {
		d.Rabbit.Close()
	}
	if d.S3 != nil {
		d.S3.Close()
	}
	return nil
}

// Ping 验证连接可用。集群会逐个 ping 所有主节点，因此也能验证 host_from 替换后的地址可达。
func (d *Database) Ping(ctx context.Context) error {
	if d.SQL != nil {
		return d.SQL.PingContext(ctx)
	}
	if cc, ok := d.Redis.(*redis.ClusterClient); ok {
		return cc.ForEachMaster(ctx, func(ctx context.Context, c *redis.Client) error {
			return c.Ping(ctx).Err()
		})
	}
	if d.Redis != nil {
		return d.Redis.Ping(ctx).Err()
	}
	if d.ES != nil {
		resp, err := d.ES.Do(ctx, http.MethodGet, "/", nil)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("elasticsearch responded %s", resp.Status)
		}
		return nil
	}
	if d.Mongo != nil {
		return d.Mongo.Ping(ctx, nil)
	}
	if d.Kafka != nil {
		return d.Kafka.Ping(ctx)
	}
	if d.Rabbit != nil {
		return d.Rabbit.Ping(ctx)
	}
	if d.S3 != nil {
		return d.S3.Ping(ctx)
	}
	return fmt.Errorf("database %s has no client", d.Name)
}

// openDatabase 创建客户端，不会立即建立网络连接。
func openDatabase(c DBConfig) (*Database, error) {
	d := &Database{Name: c.Name, Type: c.Type, Schema: c.Database}
	addr := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	tlsCfg, err := c.TLSConfig()
	if err != nil {
		return nil, err
	}
	switch c.Type {
	case "mysql", "doris":
		// doris 走 MySQL 协议，驱动与连接参数同 mysql。
		cfg := mysql.NewConfig()
		cfg.User = c.User
		cfg.Passwd = c.Password
		cfg.Net = "tcp"
		cfg.Addr = addr
		cfg.DBName = c.Database
		cfg.Timeout = c.durOpt("connect_timeout")
		cfg.ReadTimeout = c.durOpt("read_timeout")
		cfg.WriteTimeout = c.durOpt("write_timeout")
		cfg.TLS = tlsCfg
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			return nil, err
		}
		d.SQL = sql.OpenDB(connector)
		d.SQL.SetMaxOpenConns(c.intOpt("max_open_conns"))
		d.SQL.SetMaxIdleConns(c.intOpt("max_idle_conns"))
		d.SQL.SetConnMaxLifetime(c.durOpt("conn_max_lifetime"))
		d.SQL.SetConnMaxIdleTime(c.durOpt("conn_max_idle_time"))
		return d, nil
	case "clickhouse":
		// ClickHouse 原生协议（默认端口 9000）；tls=on 时启用 TLS。
		d.SQL = clickhouse.OpenDB(&clickhouse.Options{
			Addr: []string{addr},
			Auth: clickhouse.Auth{
				Database: c.Database,
				Username: c.User,
				Password: c.Password,
			},
			TLS:         tlsCfg,
			DialTimeout: c.durOpt("connect_timeout"),
			ReadTimeout: c.durOpt("read_timeout"),
		})
		d.SQL.SetMaxOpenConns(c.intOpt("max_open_conns"))
		d.SQL.SetMaxIdleConns(c.intOpt("max_idle_conns"))
		d.SQL.SetConnMaxLifetime(c.durOpt("conn_max_lifetime"))
		d.SQL.SetConnMaxIdleTime(c.durOpt("conn_max_idle_time"))
		return d, nil
	case "risingwave":
		// RisingWave（PostgreSQL 协议）；默认 sslmode=disable，tls=on 时启用 TLS。
		sslmode := "disable"
		if tlsCfg != nil {
			if tlsCfg.InsecureSkipVerify {
				sslmode = "require"
			} else {
				sslmode = "verify-full"
			}
		}
		cfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%d user=%s dbname=%s sslmode=%s",
			c.Host, c.Port, c.User, c.Database, sslmode))
		if err != nil {
			return nil, err
		}
		cfg.Password = c.Password
		cfg.ConnectTimeout = c.durOpt("connect_timeout")
		if tlsCfg != nil {
			cfg.TLSConfig = tlsCfg
		}
		// 简单协议转发任意 SQL，避免扩展协议对非常规语句（如 WITH connector 选项）不兼容。
		cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
		d.SQL = stdlib.OpenDB(*cfg)
		d.SQL.SetMaxOpenConns(c.intOpt("max_open_conns"))
		d.SQL.SetMaxIdleConns(c.intOpt("max_idle_conns"))
		d.SQL.SetConnMaxLifetime(c.durOpt("conn_max_lifetime"))
		d.SQL.SetConnMaxIdleTime(c.durOpt("conn_max_idle_time"))
		return d, nil
	case "kafka":
		d.Kafka, err = openKafka(c, tlsCfg)
		if err != nil {
			return nil, err
		}
		return d, nil
	case "rabbitmq":
		d.Rabbit, err = openRabbit(c, tlsCfg)
		if err != nil {
			return nil, err
		}
		return d, nil
	case "s3":
		d.S3, err = openS3(c, tlsCfg)
		if err != nil {
			return nil, err
		}
		return d, nil
	case "redis":
		index := 0
		if c.Database != "" {
			var err error
			if index, err = strconv.Atoi(c.Database); err != nil || index < 0 {
				return nil, fmt.Errorf("invalid redis database %q", c.Database)
			}
		}
		retries := c.intOpt("max_retries")
		if retries == 0 {
			retries = -1 // go-redis 中 0 表示默认的 3 次，-1 才是不重试
		}
		d.Redis = redis.NewClient(&redis.Options{
			Addr:            addr,
			Username:        c.User,
			Password:        c.Password,
			DB:              index,
			DialTimeout:     c.durOpt("connect_timeout"),
			ReadTimeout:     c.durOpt("read_timeout"),
			WriteTimeout:    c.durOpt("write_timeout"),
			PoolSize:        c.intOpt("pool_size"),
			MinIdleConns:    c.intOpt("min_idle_conns"),
			MaxRetries:      retries,
			ConnMaxIdleTime: c.durOpt("conn_max_idle_time"),
			TLSConfig:       tlsCfg,
		})
		return d, nil
	case "redis_cluster":
		retries := c.intOpt("max_retries")
		if retries == 0 {
			retries = -1 // go-redis 中 0 表示默认的 3 次，-1 才是不重试
		}
		opt := &redis.ClusterOptions{
			Addrs:           []string{addr},
			Username:        c.User,
			Password:        c.Password,
			DialTimeout:     c.durOpt("connect_timeout"),
			ReadTimeout:     c.durOpt("read_timeout"),
			WriteTimeout:    c.durOpt("write_timeout"),
			PoolSize:        c.intOpt("pool_size"),
			MinIdleConns:    c.intOpt("min_idle_conns"),
			MaxRetries:      retries,
			ConnMaxIdleTime: c.durOpt("conn_max_idle_time"),
			TLSConfig:       tlsCfg,
		}
		// 集群返回的节点地址可能是内网 IP，外网连不上：拨号时把 host_from 换成 host_to。
		// 种子地址、MOVED/ASK 重定向、CLUSTER SLOTS 返回的节点都经过这个 Dialer。
		from, to := c.Options["host_from"], c.Options["host_to"]
		if from != "" && to != "" {
			dialer := &net.Dialer{Timeout: dbTimeout, KeepAlive: 30 * time.Second}
			opt.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if h, p, err := net.SplitHostPort(addr); err == nil && h == from {
					addr = net.JoinHostPort(to, p)
				}
				return dialer.DialContext(ctx, network, addr)
			}
		}
		d.Redis = redis.NewClusterClient(opt)
		return d, nil
	case "elasticsearch":
		scheme := "http"
		if tlsCfg != nil {
			scheme = "https"
		}
		idle := c.intOpt("max_idle_conns")
		tr := &http.Transport{
			DialContext:         (&net.Dialer{Timeout: c.durOpt("connect_timeout"), KeepAlive: 30 * time.Second}).DialContext,
			TLSHandshakeTimeout: c.durOpt("connect_timeout"),
			MaxIdleConns:        idle,
			MaxIdleConnsPerHost: idle,
			IdleConnTimeout:     c.durOpt("conn_max_idle_time"),
		}
		if tlsCfg != nil {
			tr.TLSClientConfig = tlsCfg
		}
		d.ES = &ESClient{
			BaseURL:  scheme + "://" + addr,
			user:     c.User,
			password: c.Password,
			HTTP: &http.Client{
				Timeout:   c.durOpt("read_timeout"),
				Transport: tr,
			},
		}
		return d, nil
	case "mongo", "mongo_shared":
		hosts, err := mongoHosts(c.Host)
		if err != nil {
			return nil, err
		}
		opt := options.Client().
			SetAppName("dataflow").
			SetHosts(hosts).
			SetConnectTimeout(c.durOpt("connect_timeout")).
			SetServerSelectionTimeout(c.durOpt("connect_timeout")).
			SetMaxPoolSize(uint64(c.intOpt("pool_size"))).
			SetMinPoolSize(uint64(c.intOpt("min_idle_conns"))).
			SetMaxConnIdleTime(c.durOpt("conn_max_idle_time"))
		if tlsCfg != nil {
			opt.SetTLSConfig(tlsCfg)
		}
		// 副本集/分片通告的节点地址可能是内网主机名（如 Docker 里的 mongodb），外网解析不了：
		// 拨号时把 host_from 换成 host_to（与 redis_cluster 相同）。
		from, to := c.Options["host_from"], c.Options["host_to"]
		if from != "" && to != "" {
			opt.SetDialer(hostMapDialer{
				from: from,
				to:   to,
				d:    net.Dialer{Timeout: c.durOpt("connect_timeout"), KeepAlive: 30 * time.Second},
			})
		}
		if c.User != "" {
			source := c.Options["auth_source"]
			if source == "" {
				source = "admin"
			}
			opt.SetAuth(options.Credential{Username: c.User, Password: c.Password, PasswordSet: c.Password != "", AuthSource: source})
		}
		if rs := c.Options["replica_set"]; rs != "" && c.Type == "mongo" {
			opt.SetReplicaSet(rs)
		}
		if mode := c.Options["read_preference"]; mode != "" {
			m, err := readpref.ModeFromString(mode)
			if err != nil {
				return nil, err
			}
			rp, err := readpref.New(m)
			if err != nil {
				return nil, err
			}
			opt.SetReadPreference(rp)
		}
		d.Mongo, err = mongo.Connect(opt)
		if err != nil {
			return nil, err
		}
		return d, nil
	}
	return nil, fmt.Errorf("unsupported database type %q", c.Type)
}

// hostMapDialer 在拨号前把地址中的主机从 from 换成 to，端口不变；用于 mongo 副本集通告内网主机名的场景。
type hostMapDialer struct {
	from, to string
	d        net.Dialer
}

func (h hostMapDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if host, port, err := net.SplitHostPort(address); err == nil && host == h.from {
		address = net.JoinHostPort(h.to, port)
	}
	return h.d.DialContext(ctx, network, address)
}

// mongoHosts 把 host 拆成节点地址列表：host 可以是逗号分隔的多个节点（副本集成员或 mongos），
// 节点应自带端口（如 host:27017）；没有写端口的节点默认 27017。
func mongoHosts(host string) ([]string, error) {
	var hosts []string
	for _, h := range strings.Split(host, ",") {
		h = strings.TrimSpace(h)
		if h == "" {
			return nil, fmt.Errorf("invalid mongo host %q", host)
		}
		if _, _, err := net.SplitHostPort(h); err == nil {
			hosts = append(hosts, h)
			continue
		}
		hosts = append(hosts, net.JoinHostPort(strings.Trim(h, "[]"), "27017"))
	}
	return hosts, nil
}

// AddDatabase 连接外部数据库，成功后持久化到 databases 表并注册到内存。
func AddDatabase(ctx context.Context, c DBConfig) error {
	db, err := openDatabase(c)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrDatabaseConnect, err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, c.durOpt("connect_timeout"))
	err = db.Ping(pingCtx)
	cancel()
	if err != nil {
		db.Close()
		return fmt.Errorf("%w: %w", ErrDatabaseConnect, err)
	}
	options := ""
	if len(c.Options) > 0 {
		b, err := json.Marshal(c.Options)
		if err != nil {
			db.Close()
			return fmt.Errorf("encode options of %s: %w", c.Name, err)
		}
		options = string(b)
	}

	encrypted, err := encryptPassword(c.Name, c.Password)
	if err != nil {
		db.Close()
		return fmt.Errorf("encrypt password of %s: %w", c.Name, err)
	}

	dbMu.Lock()
	defer dbMu.Unlock()
	ctx, cancel = context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := Meta.ExecContext(ctx,
		`INSERT OR IGNORE INTO databases (name, type, host, port, account, password, db_name, create_sql, options) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		c.Name, c.Type, c.Host, c.Port, c.User, encrypted, c.Database, c.createSQL(), options)
	if err != nil {
		db.Close()
		return fmt.Errorf("save database %s: %w", c.Name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		db.Close()
		return fmt.Errorf("save database %s: %w", c.Name, err)
	}
	if n == 0 {
		db.Close()
		return ErrDatabaseExists
	}
	dbs[c.Name] = db
	return nil
}

// DropDatabase 删除记录并关闭连接。
func DropDatabase(ctx context.Context, name string) error {
	db, err := deleteDatabase(ctx, name)
	if err != nil {
		return err
	}
	if db != nil {
		if err := db.Close(); err != nil {
			Logger.Warn("close database", zap.String("name", name), zap.Error(err))
		}
	}
	return nil
}

// deleteDatabase 在锁内删除记录并摘除连接，关闭连接放在锁外。
func deleteDatabase(ctx context.Context, name string) (*Database, error) {
	dbMu.Lock()
	defer dbMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := Meta.ExecContext(ctx, `DELETE FROM databases WHERE name = ?`, name)
	if err != nil {
		return nil, fmt.Errorf("delete database %s: %w", name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("delete database %s: %w", name, err)
	}
	if n == 0 {
		return nil, ErrDatabaseNotFound
	}
	db := dbs[name]
	delete(dbs, name)
	return db, nil
}

// loadDatabases 读取 databases 表并重新建立所有连接。
// 单个库加载失败（创建客户端、解密密码）会 panic；外部库暂时不可达只告警，连接池会在其恢复后自动重连。
func loadDatabases(ctx context.Context) error {
	qctx, cancel := context.WithTimeout(ctx, dbTimeout)
	rows, err := Meta.QueryContext(qctx, `SELECT name, type, host, port, account, password, db_name, create_sql, options FROM databases`)
	if err != nil {
		cancel()
		return fmt.Errorf("query databases: %w", err)
	}
	var list []DBConfig
	// create_sql 为空表示旧版本写入的记录，其密码是明文
	var legacy []DBConfig
	for rows.Next() {
		var c DBConfig
		var createSQL, options string
		if err = rows.Scan(&c.Name, &c.Type, &c.Host, &c.Port, &c.User, &c.Password, &c.Database, &createSQL, &options); err != nil {
			break
		}
		if options != "" {
			if err = json.Unmarshal([]byte(options), &c.Options); err != nil {
				err = fmt.Errorf("decode options of %s: %w", c.Name, err)
				break
			}
		}
		if createSQL == "" {
			legacy = append(legacy, c)
		} else if c.Password, err = decryptPassword(c.Name, c.Password); err != nil {
			Logger.Error("load database failed, decrypt password, check "+keyFile, zap.String("name", c.Name), zap.Error(err))
			panic(fmt.Sprintf("load database %s: decrypt password: %v", c.Name, err))
		}
		list = append(list, c)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	cancel()
	if err != nil {
		return fmt.Errorf("read databases: %w", err)
	}

	for _, c := range legacy {
		encrypted, err := encryptPassword(c.Name, c.Password)
		if err == nil {
			uctx, cancel := context.WithTimeout(ctx, dbTimeout)
			_, err = Meta.ExecContext(uctx, `UPDATE databases SET password = ?, create_sql = ? WHERE name = ?`, encrypted, c.createSQL(), c.Name)
			cancel()
		}
		if err != nil {
			return fmt.Errorf("encrypt legacy password of %s: %w", c.Name, err)
		}
		Logger.Info("database password encrypted", zap.String("name", c.Name))
	}

	loaded := make(map[string]*Database, len(list))
	for _, c := range list {
		db, err := openDatabase(c)
		if err != nil {
			Logger.Error("load database failed", zap.String("name", c.Name), zap.Error(err))
			panic(fmt.Sprintf("load database %s: %v", c.Name, err))
		}
		pingCtx, cancel := context.WithTimeout(ctx, c.durOpt("connect_timeout"))
		err = db.Ping(pingCtx)
		cancel()
		if err != nil {
			Logger.Warn("database unreachable, will retry on use", zap.String("name", c.Name),
				zap.String("host", c.Host), zap.Int("port", c.Port), zap.Error(err))
		}
		loaded[c.Name] = db
		Logger.Info("database loaded", zap.String("name", c.Name), zap.String("type", c.Type),
			zap.String("host", c.Host), zap.Int("port", c.Port))
	}
	dbMu.Lock()
	dbs = loaded
	dbMu.Unlock()
	return nil
}

// closeDatabases 关闭并清空所有外部数据库连接，不删除记录。
func closeDatabases() {
	dbMu.Lock()
	old := dbs
	dbs = map[string]*Database{}
	dbMu.Unlock()
	for name, db := range old {
		if err := db.Close(); err != nil {
			Logger.Warn("close database", zap.String("name", name), zap.Error(err))
		}
	}
}
