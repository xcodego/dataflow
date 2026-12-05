package app

import (
	"context"
	"net"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestCreateSQL(t *testing.T) {
	tests := []struct {
		name string
		in   DBConfig
		want string
	}{
		{"full", DBConfig{Name: "db", Type: "mysql", Host: "127.0.0.1", Port: 3306, User: "root", Password: "123456", Database: "shop"},
			"CREATE DATABASE `db` WITH (type = 'mysql', host = '127.0.0.1', port = 3306, user = 'root', password = '', database = 'shop')"},
		{"doris", DBConfig{Name: "doris", Type: "doris", Host: "127.0.0.1", Port: 9030, User: "root", Password: "p", Database: "test"},
			"CREATE DATABASE `doris` WITH (type = 'doris', host = '127.0.0.1', port = 9030, user = 'root', password = '', database = 'test')"},
		{"clickhouse", DBConfig{Name: "ch", Type: "clickhouse", Host: "127.0.0.1", Port: 9000, User: "root", Password: "p", Database: "default"},
			"CREATE DATABASE `ch` WITH (type = 'clickhouse', host = '127.0.0.1', port = 9000, user = 'root', password = '', database = 'default')"},
		{"rw", DBConfig{Name: "rw", Type: "risingwave", Host: "127.0.0.1", Port: 4566, User: "root", Password: "p", Database: "dev"},
			"CREATE DATABASE `rw` WITH (type = 'risingwave', host = '127.0.0.1', port = 4566, user = 'root', password = '', database = 'dev')"},
		{"no password", DBConfig{Name: "db", Type: "mysql", Host: "h", Port: 1, User: "u", Database: "d"},
			"CREATE DATABASE `db` WITH (type = 'mysql', host = 'h', port = 1, user = 'u', password = '', database = 'd')"},
		{"redis no user", DBConfig{Name: "r", Type: "redis", Host: "h", Port: 6379, Password: "p", Database: "2"},
			"CREATE DATABASE `r` WITH (type = 'redis', host = 'h', port = 6379, password = '', database = '2')"},
		{"redis_cluster options sorted", DBConfig{Name: "c", Type: "redis_cluster", Host: "h", Port: 7001, Password: "p0",
			Options: map[string]string{"host_to": "8.8.8.8", "host_from": "10.0.0.1"}},
			"CREATE DATABASE `c` WITH (type = 'redis_cluster', host = 'h', port = 7001, password = '', host_from = '10.0.0.1', host_to = '8.8.8.8')"},
		{"es", DBConfig{Name: "e", Type: "elasticsearch", Host: "h", Port: 9200, User: "elastic", Password: "p0", Options: map[string]string{"tls": "on"}},
			"CREATE DATABASE `e` WITH (type = 'elasticsearch', host = 'h', port = 9200, user = 'elastic', password = '', tls = 'on')"},
		{"kafka", DBConfig{Name: "k", Type: "kafka", Host: "a:9092,b:9094", Port: 9092, User: "root", Password: "p0"},
			"CREATE DATABASE `k` WITH (type = 'kafka', host = 'a:9092,b:9094', port = 9092, user = 'root', password = '')"},
		{"kafka host_from", DBConfig{Name: "k", Type: "kafka", Host: "203.0.113.10:9092", Port: 9092,
			Options: map[string]string{"host_to": "203.0.113.10", "host_from": "172.16.0.10"}},
			"CREATE DATABASE `k` WITH (type = 'kafka', host = '203.0.113.10:9092', port = 9092, password = '', host_from = '172.16.0.10', host_to = '203.0.113.10')"},
		{"rabbitmq", DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1", Port: 5672, User: "root", Password: "p0", Database: "/"},
			"CREATE DATABASE `rmq` WITH (type = 'rabbitmq', host = '127.0.0.1', port = 5672, user = 'root', password = '', database = '/')"},
		{"rabbitmq multi host", DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1:5672,127.0.0.1:5673", Port: 5672, User: "root", Password: "p0"},
			"CREATE DATABASE `rmq` WITH (type = 'rabbitmq', host = '127.0.0.1:5672,127.0.0.1:5673', port = 5672, user = 'root', password = '')"},
		{"rabbitmq options", DBConfig{Name: "rmq", Type: "rabbitmq", Host: "h", Port: 5672, User: "u", Password: "p",
			Options: map[string]string{"management_port": "15673", "connect_timeout": "7"}},
			"CREATE DATABASE `rmq` WITH (type = 'rabbitmq', host = 'h', port = 5672, user = 'u', password = '', connect_timeout = '7', management_port = '15673')"},
		{"rabbitmq host_from", DBConfig{Name: "rmq", Type: "rabbitmq", Host: "203.0.113.10:5672", Port: 5672, User: "u",
			Options: map[string]string{"host_to": "203.0.113.10", "host_from": "rabbitmq"}},
			"CREATE DATABASE `rmq` WITH (type = 'rabbitmq', host = '203.0.113.10:5672', port = 5672, user = 'u', password = '', host_from = 'rabbitmq', host_to = '203.0.113.10')"},
		{"s3 aws", DBConfig{Name: "s3", Type: "s3", User: "AKIA", Password: "p0", Options: map[string]string{"region": "ap-northeast-1"}},
			"CREATE DATABASE `s3` WITH (type = 's3', user = 'AKIA', password = '', region = 'ap-northeast-1')"},
		{"s3 minio", DBConfig{Name: "s3", Type: "s3", Host: "127.0.0.1", Port: 9100, User: "root", Password: "p0",
			Options: map[string]string{"region": "us-east-1", "path_style": "on"}},
			"CREATE DATABASE `s3` WITH (type = 's3', host = '127.0.0.1', port = 9100, user = 'root', password = '', path_style = 'on', region = 'us-east-1')"},
		{"mongo", DBConfig{Name: "m", Type: "mongo", Host: "a:27017,b:27017", User: "u", Password: "p0", Database: "shop",
			Options: map[string]string{"replica_set": "rs0", "auth_source": "admin", "read_preference": "secondaryPreferred", "host_from": "mongodb", "host_to": "127.0.0.1"}},
			"CREATE DATABASE `m` WITH (type = 'mongo', host = 'a:27017,b:27017', user = 'u', password = '', database = 'shop', auth_source = 'admin', host_from = 'mongodb', host_to = '127.0.0.1', read_preference = 'secondaryPreferred', replica_set = 'rs0')"},
		{"quoting", DBConfig{Name: "a`b", Type: "mysql", Host: "h", Port: 1, User: `o'x\`, Password: "p", Database: "d"},
			"CREATE DATABASE `a``b` WITH (type = 'mysql', host = 'h', port = 1, user = 'o''x\\\\', password = '', database = 'd')"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.in.createSQL()
			if got != tt.want {
				t.Errorf("createSQL() = %s, want %s", got, tt.want)
			}
			if tt.in.Password != "" && strings.Contains(got, tt.in.Password) && tt.in.Password != "p" {
				t.Errorf("createSQL() leaks password: %s", got)
			}
		})
	}
}

// 未指定或非法的数值选项回退到默认值（旧版本记录没有这些选项，也走这里）。
func TestIntOptionDefaults(t *testing.T) {
	c := DBConfig{Name: "m", Type: "mysql"}
	if got := c.intOpt("max_open_conns"); got != 100 {
		t.Errorf("default max_open_conns = %d, want 100", got)
	}
	c.Options = map[string]string{"max_open_conns": "7", "read_timeout": "x"}
	if got := c.intOpt("max_open_conns"); got != 7 {
		t.Errorf("max_open_conns = %d, want 7", got)
	}
	if got := c.intOpt("read_timeout"); got != 30 {
		t.Errorf("invalid read_timeout = %d, want default 30", got)
	}
}

// 连接参数真正应用到客户端上；默认值与 redis 的 max_retries 0 -> -1 换算。
func TestOpenDatabaseOptions(t *testing.T) {
	m, err := openDatabase(DBConfig{Name: "m", Type: "mysql", Host: "127.0.0.1", Port: 3306, User: "u",
		Options: map[string]string{"max_open_conns": "7", "conn_max_lifetime": "600"}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if got := m.SQL.Stats().MaxOpenConnections; got != 7 {
		t.Errorf("mysql max_open_conns = %d, want 7", got)
	}

	dr, err := openDatabase(DBConfig{Name: "dr", Type: "doris", Host: "127.0.0.1", Port: 9030, User: "root", Database: "test",
		Options: map[string]string{"max_open_conns": "6"}})
	if err != nil {
		t.Fatal(err)
	}
	defer dr.Close()
	if dr.SQL == nil || dr.Schema != "test" || dr.SQL.Stats().MaxOpenConnections != 6 {
		t.Errorf("doris: fields=%+v max_open=%d", dr, dr.SQL.Stats().MaxOpenConnections)
	}

	ch, err := openDatabase(DBConfig{Name: "ch", Type: "clickhouse", Host: "127.0.0.1", Port: 9000, User: "root", Database: "default",
		Options: map[string]string{"max_open_conns": "12", "read_timeout": "45"}})
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	if ch.SQL == nil || ch.Schema != "default" || ch.SQL.Stats().MaxOpenConnections != 12 {
		t.Errorf("clickhouse: fields=%+v max_open=%d", ch, ch.SQL.Stats().MaxOpenConnections)
	}

	rw, err := openDatabase(DBConfig{Name: "rw", Type: "risingwave", Host: "127.0.0.1", Port: 4566, User: "root", Database: "dev",
		Options: map[string]string{"max_open_conns": "9"}})
	if err != nil {
		t.Fatal(err)
	}
	defer rw.Close()
	if rw.SQL == nil || rw.Schema != "dev" || rw.SQL.Stats().MaxOpenConnections != 9 {
		t.Errorf("rw: fields=%+v max_open=%d", rw, rw.SQL.Stats().MaxOpenConnections)
	}

	r, err := openDatabase(DBConfig{Name: "r", Type: "redis", Host: "127.0.0.1", Port: 6379,
		Options: map[string]string{"pool_size": "9", "max_retries": "0"}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// go-redis 把配置的 -1 规范化为 0，即不重试
	if o := r.Redis.(*redis.Client).Options(); o.PoolSize != 9 || o.MaxRetries != 0 || o.DialTimeout != 5*time.Second || o.MinIdleConns != 10 {
		t.Errorf("redis options: pool=%d retries=%d dial=%v minIdle=%d", o.PoolSize, o.MaxRetries, o.DialTimeout, o.MinIdleConns)
	}

	cr, err := openDatabase(DBConfig{Name: "cr", Type: "redis_cluster", Host: "127.0.0.1", Port: 7001})
	if err != nil {
		t.Fatal(err)
	}
	defer cr.Close()
	e, err := openDatabase(DBConfig{Name: "e", Type: "elasticsearch", Host: "::1", Port: 9200, Options: map[string]string{"tls": "on", "tls_insecure": "true", "read_timeout": "7"}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if e.ES.BaseURL != "https://[::1]:9200" || e.ES.HTTP.Timeout != 7*time.Second || e.ES.HTTP.Transport.(*http.Transport).MaxIdleConnsPerHost != 50 {
		t.Errorf("es client: url=%s timeout=%v", e.ES.BaseURL, e.ES.HTTP.Timeout)
	}
	eHTTP, err := openDatabase(DBConfig{Name: "e2", Type: "elasticsearch", Host: "127.0.0.1", Port: 9200})
	if err != nil {
		t.Fatal(err)
	}
	defer eHTTP.Close()
	if eHTTP.ES.BaseURL != "http://127.0.0.1:9200" {
		t.Errorf("es default http: url=%s", eHTTP.ES.BaseURL)
	}

	k, err := openDatabase(DBConfig{Name: "k", Type: "kafka", Host: "a:9092,b", Port: 9094, User: "root", Password: "p",
		Options: map[string]string{"connect_timeout": "7", "conn_max_idle_time": "60"}})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	if k.Kafka == nil || !reflect.DeepEqual(k.Kafka.Brokers, []string{"a:9092", "b:9094"}) {
		t.Errorf("kafka brokers = %v", k.Kafka)
	} else if k.Kafka.Dialer.Timeout != 7*time.Second || k.Kafka.Transport.IdleTimeout != time.Minute {
		t.Errorf("kafka timeouts: dial=%v idle=%v", k.Kafka.Dialer.Timeout, k.Kafka.Transport.IdleTimeout)
	} else if k.Kafka.Dialer.SASLMechanism == nil || k.Kafka.Transport.SASL == nil {
		t.Error("kafka SASL not set when user is present")
	}

	rmq, err := openDatabase(DBConfig{Name: "rmq", Type: "rabbitmq", Host: "127.0.0.1:5672,127.0.0.1:5673", Port: 5672, User: "root", Password: "p",
		Options: map[string]string{"connect_timeout": "7", "management_port": "15673"}})
	if err != nil {
		t.Fatal(err)
	}
	defer rmq.Close()
	if rmq.Rabbit == nil || rmq.Rabbit.Vhost != "/" || rmq.Rabbit.ManagementURL != "http://127.0.0.1:15673" ||
		len(rmq.Rabbit.addrs) != 2 {
		t.Errorf("rabbitmq client: %+v addrs=%v", rmq.Rabbit, rmq.Rabbit.addrs)
	}
	rmqTLS, err := openDatabase(DBConfig{Name: "rmq2", Type: "rabbitmq", Host: "h", Port: 5671, User: "u", Database: "app",
		Options: map[string]string{"tls": "on", "tls_insecure": "true"}})
	if err != nil {
		t.Fatal(err)
	}
	defer rmqTLS.Close()
	if rmqTLS.Rabbit.Vhost != "app" || !strings.HasPrefix(rmqTLS.Rabbit.ManagementURL, "https://") {
		t.Errorf("rabbitmq tls: vhost=%s url=%s", rmqTLS.Rabbit.Vhost, rmqTLS.Rabbit.ManagementURL)
	}

	s3aws, err := openDatabase(DBConfig{Name: "s3", Type: "s3", User: "AKIA", Password: "p",
		Options: map[string]string{"region": "us-west-2", "read_timeout": "9"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s3aws.Close()
	if s3aws.S3 == nil || s3aws.S3.Region != "us-west-2" || s3aws.S3.Endpoint != "" || s3aws.S3.HTTP.Timeout != 9*time.Second {
		t.Errorf("s3 aws: %+v", s3aws.S3)
	}
	s3m, err := openDatabase(DBConfig{Name: "minio", Type: "s3", Host: "127.0.0.1", Port: 9100, User: "root", Password: "p",
		Options: map[string]string{"region": "us-east-1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s3m.Close()
	if s3m.S3.Endpoint != "http://127.0.0.1:9100" {
		t.Errorf("s3 minio endpoint = %s", s3m.S3.Endpoint)
	}

	if o := cr.Redis.(*redis.ClusterClient).Options(); o.PoolSize != 100 || o.MaxRetries != 3 || o.ConnMaxIdleTime != 5*time.Minute {
		t.Errorf("redis_cluster defaults: pool=%d retries=%d idle=%v", o.PoolSize, o.MaxRetries, o.ConnMaxIdleTime)
	}
}

func TestPasswordEncryption(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := loadKey(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(keyFile); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("key file: %v, %v", info, err)
	}
	enc, err := encryptPassword("db", "123456")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(enc, "123456") {
		t.Fatal("ciphertext contains plaintext")
	}
	if got, err := decryptPassword("db", enc); err != nil || got != "123456" {
		t.Fatalf("decrypt = %q, %v", got, err)
	}
	if _, err := decryptPassword("other", enc); err == nil {
		t.Error("ciphertext must be bound to the record name")
	}
	enc2, err := encryptPassword("db", "123456")
	if err != nil || enc == enc2 {
		t.Errorf("nonce must be random: %v", err)
	}

	// 同一个密钥文件重新加载后仍能解密，重新生成密钥则不能
	if err := loadKey(); err != nil {
		t.Fatal(err)
	}
	if got, err := decryptPassword("db", enc); err != nil || got != "123456" {
		t.Fatalf("decrypt after reload = %q, %v", got, err)
	}
	os.Remove(keyFile)
	if err := loadKey(); err != nil {
		t.Fatal(err)
	}
	if _, err := decryptPassword("db", enc); err == nil {
		t.Error("decrypt with a new key must fail")
	}
}

func TestMongoHosts(t *testing.T) {
	tests := []struct {
		host    string
		want    []string
		wantErr bool
	}{
		{"h", []string{"h:27017"}, false},
		{"h:1", []string{"h:1"}, false},
		{"a, b:2 ,[::1]", []string{"a:27017", "b:2", "[::1]:27017"}, false},
		{"::1", []string{"[::1]:27017"}, false},
		{"[::1]:3", []string{"[::1]:3"}, false},
		{"a,,b", nil, true},
		{"", nil, true},
		{"a,", nil, true},
	}
	for _, tt := range tests {
		got, err := mongoHosts(tt.host)
		if (err != nil) != tt.wantErr || !reflect.DeepEqual(got, tt.want) {
			t.Errorf("mongoHosts(%q) = %v, %v; want %v, err=%v", tt.host, got, err, tt.want, tt.wantErr)
		}
	}
}

// mongo 客户端只创建，不会立即连接；类型对应的字段只设置 Mongo。
func TestOpenMongoDatabase(t *testing.T) {
	for _, typ := range []string{"mongo", "mongo_shared"} {
		d, err := openDatabase(DBConfig{Name: "m", Type: typ, Host: "127.0.0.1,127.0.0.2:27018", User: "u", Password: "p", Database: "shop",
			Options: map[string]string{"replica_set": "rs0", "read_preference": "nearest", "pool_size": "9"}})
		if err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		if d.Mongo == nil || d.SQL != nil || d.Redis != nil || d.ES != nil || d.Schema != "shop" {
			t.Errorf("%s: database fields: %+v", typ, d)
		}
		if err := d.Close(); err != nil {
			t.Errorf("%s: close: %v", typ, err)
		}
	}
	if _, err := openDatabase(DBConfig{Name: "m", Type: "mongo", Host: "h", Options: map[string]string{"read_preference": "bogus"}}); err == nil {
		t.Error("invalid read_preference: want error")
	}
	if _, err := openDatabase(DBConfig{Name: "m", Type: "mongo", Host: "a,,b"}); err == nil {
		t.Error("invalid host: want error")
	}
	// host_from / host_to 只影响拨号，创建客户端本身不报错
	d, err := openDatabase(DBConfig{Name: "m", Type: "mongo", Host: "127.0.0.1:27017",
		Options: map[string]string{"host_from": "mongodb", "host_to": "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	d.Close()
}

func TestHostMapDialer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err == nil {
			c.Close()
		}
	}()
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	d := hostMapDialer{from: "mongodb", to: "127.0.0.1", d: net.Dialer{Timeout: time.Second}}
	c, err := d.DialContext(context.Background(), "tcp", net.JoinHostPort("mongodb", port))
	if err != nil {
		t.Fatalf("dial rewritten addr: %v", err)
	}
	c.Close()
}
