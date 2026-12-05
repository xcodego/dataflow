package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"dataflow/app"

	"go.uber.org/zap"
)

// dbTypes 是支持的外部数据库类型：默认端口、必填选项和可选选项（type 对所有类型必填，不列在内）。
// 数值型可选项（超时、连接池等）登记在 app.DBIntOptions 中，这里不重复列出。
// 新增类型时在这里登记，并在 app.openDatabase 中实现连接。
// tlsOpts 是所有 type 共用的 TLS 可选项，挂到各类型的 optional 上。
var tlsOpts = []string{"tls", "tls_ca", "tls_cert", "tls_key", "tls_insecure", "tls_server_name"}

func withTLS(opts ...string) []string {
	return append(append([]string{}, opts...), tlsOpts...)
}

var dbTypes = map[string]struct {
	port     int
	required []string
	optional []string
}{
	"mysql":         {3306, []string{"host", "user", "database"}, withTLS("port", "password")},
	"doris":         {9030, []string{"host", "user", "database"}, withTLS("port", "password")},                         // Apache Doris（MySQL 协议）
	"clickhouse":    {9000, []string{"host", "user", "database"}, withTLS("port", "password")},                         // ClickHouse 原生协议
	"risingwave":    {4566, []string{"host", "user", "database"}, withTLS("port", "password")},                         // RisingWave，PostgreSQL 协议
	"kafka":         {9092, []string{"host"}, withTLS("port", "user", "password", "host_from", "host_to")},             // Kafka；host 可逗号分隔多个 broker（可带 :port）
	"rabbitmq":      {5672, []string{"host", "user"}, withTLS("port", "password", "database", "host_from", "host_to")}, // RabbitMQ；host 可逗号多地址（可带 :port），拨号随机顺序；database 为 vhost（默认 /）
	"s3":            {443, []string{"user", "password", "region"}, withTLS("host", "port", "path_style")},              // AWS S3 / 兼容存储；host 空则用 AWS 默认端点
	"redis":         {6379, []string{"host"}, withTLS("port", "user", "password", "database")},
	"redis_cluster": {6379, []string{"host"}, withTLS("port", "user", "password", "host_from", "host_to")},
	"elasticsearch": {9200, []string{"host"}, withTLS("port", "user", "password")},
	// mongo 的 host 自带端口（如 host:27017），可写多个节点逗号分隔；database 是 mongo 中的库名，转发的语句都在它里面执行
	"mongo":        {0, []string{"host", "database"}, withTLS("user", "password", "replica_set", "auth_source", "read_preference", "host_from", "host_to")},
	"mongo_shared": {0, []string{"host", "database"}, withTLS("user", "password", "auth_source", "read_preference", "host_from", "host_to")},
}

// createDatabase 处理 CREATE DATABASE [IF NOT EXISTS] name WITH (key = value, ...)。
// 它创建的是到外部数据库的连接，而不是 MySQL 语义下的库。
// 可用选项因 type 而异，见 dbTypes。
func (c *conn) createDatabase(ctx context.Context, p *parser) error {
	ifNotExists := false
	if p.kw("IF") {
		if !p.kw("NOT") || !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifNotExists = true
	}
	name := p.next()
	if name.kind != 'w' && name.kind != 'i' || name.text == "" {
		return syntaxErr(name.text)
	}
	if !p.kw("WITH") || !p.sym("(") {
		return syntaxErr(p.peek().text)
	}
	opts := map[string]string{}
	for {
		k := p.next()
		if k.kind != 'w' && k.kind != 'i' || !p.sym("=") {
			return syntaxErr(k.text)
		}
		v := p.next()
		if v.kind != 's' && v.kind != 'n' && v.kind != 'w' {
			return syntaxErr(v.text)
		}
		key := strings.ToLower(k.text)
		switch key {
		case "type", "host", "port", "user", "password", "database", "host_from", "host_to",
			"replica_set", "auth_source", "read_preference", "region", "path_style",
			"tls", "tls_ca", "tls_cert", "tls_key", "tls_insecure", "tls_server_name",
			"connect_timeout", "read_timeout", "write_timeout", "max_open_conns", "max_idle_conns",
			"conn_max_lifetime", "conn_max_idle_time", "pool_size", "min_idle_conns", "max_retries",
			"management_port":
		default:
			return newErr(1105, "HY000", "unknown option '%s'", k.text)
		}
		if _, dup := opts[key]; dup {
			return newErr(1105, "HY000", "duplicate option '%s'", k.text)
		}
		opts[key] = v.text
		if !p.sym(",") {
			break
		}
	}
	if !p.sym(")") || !p.done() {
		return syntaxErr(p.peek().text)
	}

	cfg := app.DBConfig{
		// lower_case_table_names=1，名称不区分大小写
		Name:     strings.ToLower(name.text),
		Type:     strings.ToLower(opts["type"]),
		Host:     opts["host"],
		Password: opts["password"],
		User:     opts["user"],
		Database: opts["database"],
	}
	spec, ok := dbTypes[cfg.Type]
	if !ok {
		return newErr(1105, "HY000", "unsupported database type '%s', supported: mysql, doris, clickhouse, risingwave, kafka, rabbitmq, s3, redis, redis_cluster, elasticsearch, mongo, mongo_shared", opts["type"])
	}
	cfg.Port = spec.port
	intOpts := app.DBIntOptions[cfg.Type]
	for key := range opts {
		_, isInt := intOpts[key]
		if key != "type" && !slices.Contains(spec.required, key) && !slices.Contains(spec.optional, key) && !isInt {
			return newErr(1105, "HY000", "option '%s' is not supported by type '%s'", key, cfg.Type)
		}
	}
	for _, key := range spec.required {
		if opts[key] == "" {
			return newErr(1105, "HY000", "option '%s' is required", key)
		}
	}
	if s, ok := opts["port"]; ok {
		port, err := strconv.Atoi(s)
		if err != nil || port < 1 || port > 65535 {
			return newErr(1105, "HY000", "invalid port '%s'", s)
		}
		cfg.Port = port
	}
	if s := opts["database"]; cfg.Type == "redis" && s != "" {
		if n, err := strconv.Atoi(s); err != nil || n < 0 {
			return newErr(1105, "HY000", "invalid redis database '%s', must be a non-negative integer", s)
		}
	}
	if cfg.Type == "elasticsearch" || cfg.Type == "kafka" {
		if opts["password"] != "" && opts["user"] == "" {
			return newErr(1105, "HY000", "option 'password' requires option 'user'")
		}
	}
	if cfg.Type == "s3" {
		if opts["host"] == "" && opts["port"] != "" {
			return newErr(1105, "HY000", "option 'port' requires option 'host'")
		}
		if cfg.Options == nil {
			cfg.Options = map[string]string{}
		}
		cfg.Options["region"] = opts["region"]
		if v, ok := opts["path_style"]; ok {
			switch strings.ToLower(v) {
			case "on", "true", "1":
				cfg.Options["path_style"] = "on"
			case "off", "false", "0":
				cfg.Options["path_style"] = "off"
			default:
				return newErr(1105, "HY000", "invalid path_style '%s', must be on/off", v)
			}
		}
	}
	if cfg.Type == "mongo" || cfg.Type == "mongo_shared" {
		if opts["password"] != "" && opts["user"] == "" {
			return newErr(1105, "HY000", "option 'password' requires option 'user'")
		}
		for _, key := range []string{"replica_set", "auth_source"} {
			if v, ok := opts[key]; ok {
				if v == "" {
					return newErr(1105, "HY000", "option '%s' must not be empty", key)
				}
				if cfg.Options == nil {
					cfg.Options = map[string]string{}
				}
				cfg.Options[key] = v
			}
		}
		if v, ok := opts["read_preference"]; ok {
			mode, valid := app.MongoReadPreferences[strings.ToLower(v)]
			if !valid {
				return newErr(1105, "HY000", "invalid read_preference '%s', must be one of: primary, primaryPreferred, secondary, secondaryPreferred, nearest", v)
			}
			if cfg.Options == nil {
				cfg.Options = map[string]string{}
			}
			cfg.Options["read_preference"] = mode
		}
	}
	// host_from / host_to 必须成对出现，都没填就不替换（redis_cluster / mongo / mongo_shared / kafka / rabbitmq）
	if (opts["host_from"] == "") != (opts["host_to"] == "") {
		return newErr(1105, "HY000", "options 'host_from' and 'host_to' must be used together")
	}
	if opts["host_from"] != "" {
		if cfg.Options == nil {
			cfg.Options = map[string]string{}
		}
		cfg.Options["host_from"] = opts["host_from"]
		cfg.Options["host_to"] = opts["host_to"]
	}
	if err := applyTLSOptions(&cfg, opts); err != nil {
		return err
	}
	// 数值型选项：未指定的不保存，由 app 在连接时取默认值；指定的按整数规范化后保存（如 '050' 存为 '50'）
	for _, key := range slices.Sorted(maps.Keys(intOpts)) {
		s, ok := opts[key]
		if !ok {
			continue
		}
		o := intOpts[key]
		n, err := strconv.Atoi(s)
		if err != nil || n < o.Min || n > o.Max {
			return newErr(1105, "HY000", "invalid %s '%s', must be an integer in [%d, %d]", key, s, o.Min, o.Max)
		}
		if cfg.Options == nil {
			cfg.Options = map[string]string{}
		}
		cfg.Options[key] = strconv.Itoa(n)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	err := app.AddDatabase(ctx, cfg)
	switch {
	case errors.Is(err, app.ErrDatabaseExists):
		if ifNotExists {
			return c.writeOK(0)
		}
		return newErr(1007, "HY000", "Can't create database '%s'; database exists", cfg.Name)
	case errors.Is(err, app.ErrDatabaseConnect):
		return newErr(1105, "HY000", "%s", err.Error())
	case err != nil:
		return err
	}
	app.Logger.Info("database created", zap.String("operator", c.user), zap.String("name", cfg.Name),
		zap.String("type", cfg.Type), zap.String("host", cfg.Host), zap.Int("port", cfg.Port),
		zap.String("user", cfg.User), zap.String("database", cfg.Database))
	return c.writeOK(0)
}

// applyTLSOptions 校验并写入 TLS 相关 Options。所有 type 共用；elasticsearch 的 http/https 由 tls 决定。
func applyTLSOptions(cfg *app.DBConfig, opts map[string]string) error {
	ensure := func() {
		if cfg.Options == nil {
			cfg.Options = map[string]string{}
		}
	}
	enabled := false
	if s, ok := opts["tls"]; ok {
		v, valid := app.ParseBoolOption(s)
		if !valid {
			return newErr(1105, "HY000", "invalid tls '%s', must be on/off (or true/false)", s)
		}
		enabled = v
		ensure()
		if v {
			cfg.Options["tls"] = "on"
		} else {
			cfg.Options["tls"] = "off"
		}
	}
	if s, ok := opts["tls_insecure"]; ok {
		v, valid := app.ParseBoolOption(s)
		if !valid {
			return newErr(1105, "HY000", "invalid tls_insecure '%s', must be true/false", s)
		}
		if !enabled {
			return newErr(1105, "HY000", "option 'tls_insecure' requires tls='on'")
		}
		ensure()
		if v {
			cfg.Options["tls_insecure"] = "true"
		} else {
			cfg.Options["tls_insecure"] = "false"
		}
	}
	if (opts["tls_cert"] == "") != (opts["tls_key"] == "") {
		return newErr(1105, "HY000", "options 'tls_cert' and 'tls_key' must be used together")
	}
	for _, key := range []string{"tls_ca", "tls_cert", "tls_key", "tls_server_name"} {
		v, ok := opts[key]
		if !ok {
			continue
		}
		if v == "" {
			return newErr(1105, "HY000", "option '%s' must not be empty", key)
		}
		if !enabled {
			return newErr(1105, "HY000", "option '%s' requires tls='on'", key)
		}
		ensure()
		cfg.Options[key] = v
	}
	return nil
}

// dropDatabase 处理 DROP DATABASE [IF EXISTS] name，关闭连接并删除记录。
func (c *conn) dropDatabase(ctx context.Context, p *parser) error {
	ifExists := false
	if p.kw("IF") {
		if !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifExists = true
	}
	t := p.next()
	if t.kind != 'w' && t.kind != 'i' || t.text == "" || !p.done() {
		return syntaxErr(t.text)
	}
	name := strings.ToLower(t.text)
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	if refs, err := app.CDCsUsingDatabase(ctx, name); err != nil {
		return err
	} else if len(refs) > 0 {
		return newErr(1105, "HY000", "Can't drop database '%s'; used by cdc %s", name, strings.Join(refs, ", "))
	}

	err := app.DropDatabase(ctx, name)
	switch {
	case errors.Is(err, app.ErrDatabaseNotFound):
		if ifExists {
			return c.writeOK(0)
		}
		return newErr(1008, "HY000", "Can't drop database '%s'; database doesn't exist", name)
	case err != nil:
		return err
	}
	app.Logger.Info("database dropped", zap.String("operator", c.user), zap.String("name", name))
	return c.writeOK(0)
}

// showCreateDatabase 处理 SHOW CREATE DATABASE|SCHEMA name，返回创建时保存的 create_sql。
func (c *conn) showCreateDatabase(ctx context.Context, p *parser) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	t := p.next()
	if t.kind != 'w' && t.kind != 'i' || t.text == "" || !p.done() {
		return syntaxErr(t.text)
	}
	name := strings.ToLower(t.text)

	qctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var createSQL string
	err := app.Meta.QueryRowContext(qctx, `SELECT create_sql FROM databases WHERE name = ?`, name).Scan(&createSQL)
	if errors.Is(err, sql.ErrNoRows) {
		return newErr(1049, "42000", "Unknown database '%s'", name)
	}
	if err != nil {
		return fmt.Errorf("query database %s: %w", name, err)
	}
	return c.writeResultSet([]string{"Database", "Create Database"},
		[][]sql.NullString{{{String: name, Valid: true}, {String: createSQL, Valid: true}}})
}
