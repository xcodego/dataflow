package app

import (
	"net/http"
	"os"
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
		{"no password", DBConfig{Name: "db", Type: "mysql", Host: "h", Port: 1, User: "u", Database: "d"},
			"CREATE DATABASE `db` WITH (type = 'mysql', host = 'h', port = 1, user = 'u', password = '', database = 'd')"},
		{"redis no user", DBConfig{Name: "r", Type: "sredis", Host: "h", Port: 6379, Password: "p", Database: "2"},
			"CREATE DATABASE `r` WITH (type = 'sredis', host = 'h', port = 6379, password = '', database = '2')"},
		{"credis options sorted", DBConfig{Name: "c", Type: "credis", Host: "h", Port: 7001, Password: "p0",
			Options: map[string]string{"host_to": "8.8.8.8", "host_from": "10.0.0.1"}},
			"CREATE DATABASE `c` WITH (type = 'credis', host = 'h', port = 7001, password = '', host_from = '10.0.0.1', host_to = '8.8.8.8')"},
		{"es", DBConfig{Name: "e", Type: "es", Host: "h", Port: 9200, User: "elastic", Password: "p0", Options: map[string]string{"scheme": "https"}},
			"CREATE DATABASE `e` WITH (type = 'es', host = 'h', port = 9200, user = 'elastic', password = '', scheme = 'https')"},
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

	r, err := openDatabase(DBConfig{Name: "r", Type: "sredis", Host: "127.0.0.1", Port: 6379,
		Options: map[string]string{"pool_size": "9", "max_retries": "0"}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// go-redis 把配置的 -1 规范化为 0，即不重试
	if o := r.Redis.(*redis.Client).Options(); o.PoolSize != 9 || o.MaxRetries != 0 || o.DialTimeout != 5*time.Second || o.MinIdleConns != 10 {
		t.Errorf("sredis options: pool=%d retries=%d dial=%v minIdle=%d", o.PoolSize, o.MaxRetries, o.DialTimeout, o.MinIdleConns)
	}

	cr, err := openDatabase(DBConfig{Name: "cr", Type: "credis", Host: "127.0.0.1", Port: 7001})
	if err != nil {
		t.Fatal(err)
	}
	defer cr.Close()
	e, err := openDatabase(DBConfig{Name: "e", Type: "es", Host: "::1", Port: 9200, Options: map[string]string{"scheme": "https", "read_timeout": "7"}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if e.ES.BaseURL != "https://[::1]:9200" || e.ES.HTTP.Timeout != 7*time.Second || e.ES.HTTP.Transport.(*http.Transport).MaxIdleConnsPerHost != 50 {
		t.Errorf("es client: url=%s timeout=%v", e.ES.BaseURL, e.ES.HTTP.Timeout)
	}

	if o := cr.Redis.(*redis.ClusterClient).Options(); o.PoolSize != 100 || o.MaxRetries != 3 || o.ConnMaxIdleTime != 5*time.Minute {
		t.Errorf("credis defaults: pool=%d retries=%d idle=%v", o.PoolSize, o.MaxRetries, o.ConnMaxIdleTime)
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
