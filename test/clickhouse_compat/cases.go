package main

// Case 定义一条顺序依赖的 SQL 用例。同一阶段内按切片顺序执行。
// SQL 为 ClickHouse 方言；经 Dataflow 时原样转发（不做翻译）。
type Case struct {
	ID       string
	Category string
	SQL      string
	// Kind: query | exec | prepare
	Kind string
	// Ordered: 结果集是否有确定性顺序（含 ORDER BY / 单行聚合等）
	Ordered bool
	// PrepArgs 仅 Kind=prepare 时使用（占位符写 ?；直连 clickhouse-go 与 Dataflow MySQL 均用 ?）
	PrepArgs []any
	Note     string
	// Guard: 转发守卫边界用例；不一致计入 mismatch，标记为设计差异
	Guard bool
	// ObserveOnly: 库名改写 / 事务设计差异 / 裸 UPDATE 等；不一致计入 mismatch，标记为设计差异
	ObserveOnly bool
}

func buildCases() []Case {
	return []Case{
		// ---------- DDL（MergeTree） ----------
		{ID: "ddl-01", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_users (
  id UInt64,
  name String,
  age Int32 DEFAULT 0,
  balance Decimal(18, 4) DEFAULT 0,
  profile Nullable(String),
  created_at DateTime,
  updated_at Nullable(DateTime),
  note Nullable(String),
  active Bool DEFAULT true
) ENGINE = MergeTree ORDER BY id`},
		{ID: "ddl-02", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_orders (
  id UInt64,
  user_id UInt64,
  amount Decimal(12, 2),
  status String DEFAULT 'new',
  meta Nullable(String),
  created_at DateTime
) ENGINE = MergeTree ORDER BY id`},
		{ID: "ddl-03", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_types (
  id Int32,
  c_tiny Int8,
  c_small Int16,
  c_int Int32,
  c_big Int64,
  c_float Float32,
  c_double Float64,
  c_dec Decimal(10, 3),
  c_fixed FixedString(8),
  c_string String,
  c_json Nullable(String),
  c_date Date,
  c_datetime DateTime,
  c_bool Bool,
  c_null_int Nullable(Int32)
) ENGINE = MergeTree ORDER BY id`},
		{ID: "ddl-04", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE IF NOT EXISTS compat_users (
  id UInt64
) ENGINE = MergeTree ORDER BY id`},
		{ID: "ddl-05", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_users ADD INDEX idx_users_name name TYPE bloom_filter GRANULARITY 1`},
		{ID: "ddl-06", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_users ADD COLUMN email Nullable(String)`},
		{ID: "ddl-07", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_empty (id UInt64, v String) ENGINE = MergeTree ORDER BY id`},
		{ID: "ddl-08", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_child (
  id UInt64,
  user_id UInt64,
  tag String
) ENGINE = MergeTree ORDER BY id`},

		// ---------- DML ----------
		{ID: "dml-01", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, age, balance, profile, created_at, note, active) VALUES
(1, 'alice', 20, 100.5000, '{"role":"admin","tags":["a","b"]}', '2024-01-02 03:04:05', 'first', true),
(2, 'bob', 30, 200.0000, '{"role":"user"}', '2024-01-02 03:04:05', NULL, true),
(3, 'carol', 25, 50.2500, NULL, '2024-01-02 03:04:05', 'third', true)`},
		{ID: "dml-02", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, email, age, balance, profile, created_at, active) VALUES
(4, 'dave', 'dave@example.com', 40, 0, '{"role":"guest","score":1.5}', '2024-01-02 03:04:05', true)`},
		{ID: "dml-03", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_orders (id, user_id, amount, status, meta, created_at) VALUES
(1, 1, 19.99, 'paid', '{"sku":"A1"}', '2024-01-02 03:04:05'),
(2, 1, 5.00, 'new', NULL, '2024-01-02 03:04:05'),
(3, 2, 100.00, 'paid', '{"sku":"B2","qty":2}', '2024-01-02 03:04:05'),
(4, 3, 7.50, 'cancelled', '{"reason":"timeout"}', '2024-01-02 03:04:05'),
(5, 4, 0.01, 'paid', '{}', '2024-01-02 03:04:05')`},
		{ID: "dml-04", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_types VALUES
(1, 1, 2, 3, 4, 1.5, 2.5, 12.345, 'abcd', 'hello', '{"k":1}', '2024-01-02', '2024-01-02 03:04:05', true, NULL),
(2, -1, -2, -3, -4, -1.25, -2.5, -0.001, '', '', '[]', '1970-01-01', '1970-01-01 00:00:00', false, 0),
(3, 0, 0, 0, 0, 0, 0, 0, '', '', NULL, '1970-01-01', '1970-01-01 00:00:00', false, NULL)`},
		{ID: "dml-05", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_child (id, user_id, tag) VALUES (1,1,'x'),(2,1,'y'),(3,2,'z'),(4,99,'orphan')`},
		{ID: "dml-06", Category: "DML", Kind: "exec", SQL: `ALTER TABLE compat_users UPDATE balance = balance + 10.0000, updated_at = toDateTime('2025-06-01 12:00:00') WHERE name = 'alice' SETTINGS mutations_sync = 1`},
		{ID: "dml-07", Category: "DML", Kind: "exec", SQL: `ALTER TABLE compat_orders UPDATE status = 'shipped' WHERE id = 2 SETTINGS mutations_sync = 1`},
		{ID: "dml-08", Category: "DML", Kind: "exec", SQL: `ALTER TABLE compat_users UPDATE note = NULL WHERE name = 'carol' SETTINGS mutations_sync = 1`},
		{ID: "dml-09", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_orders WHERE status = 'cancelled'`},
		{ID: "dml-10", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_empty (id, v) VALUES (1, 'a')`},
		{ID: "dml-11", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_empty WHERE id = 1`},
		{ID: "dml-12", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_orders (id, user_id, amount, status, created_at)
SELECT 6, id, 1.00, 'new', toDateTime('2024-01-02 03:04:05') FROM compat_users WHERE id = 1`},
		{ID: "dml-13", Category: "DML", Kind: "exec", SQL: `ALTER TABLE compat_orders UPDATE amount = amount * 2 WHERE status = 'new' SETTINGS mutations_sync = 1`},
		{ID: "dml-14", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_child WHERE user_id NOT IN (SELECT id FROM compat_users)`},

		// ---------- SELECT（带 LIMIT，符合 Dataflow 转发规则） ----------
		{ID: "sel-01", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name, age, balance FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "sel-02", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE age >= 30 ORDER BY id LIMIT 10000`},
		{ID: "sel-03", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT DISTINCT status FROM compat_orders ORDER BY status LIMIT 10000`},
		{ID: "sel-04", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, amount FROM compat_orders ORDER BY amount DESC, id ASC LIMIT 3`},
		{ID: "sel-05", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE name LIKE 'a%' ORDER BY id LIMIT 10000`},
		{ID: "sel-06", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name, note FROM compat_users WHERE note IS NULL ORDER BY id LIMIT 10000`},
		{ID: "sel-07", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE age BETWEEN 20 AND 30 ORDER BY id LIMIT 10000`},
		{ID: "sel-08", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE id IN (1,3,4) ORDER BY id LIMIT 10000`},
		{ID: "sel-09", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE active = true ORDER BY id LIMIT 10000`},
		{ID: "sel-10", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT 1 AS a, 'x' AS b, CAST(NULL AS Nullable(Int32)) AS c, 1.23 AS d LIMIT 1`},
		{ID: "sel-11", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*) AS cnt FROM compat_users LIMIT 1`},
		{ID: "sel-12", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users ORDER BY id LIMIT 2 OFFSET 1`},
		{ID: "sel-13", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name, age, balance, profile, note FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "sel-14", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, user_id, amount, status, meta FROM compat_orders ORDER BY id LIMIT 10000`},
		{ID: "sel-15", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*) AS users, (SELECT COUNT(*) FROM compat_orders) AS orders FROM compat_users LIMIT 1`},
		{ID: "sel-16", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, amount, status FROM compat_orders WHERE status = 'new' ORDER BY id LIMIT 10000`},
		{ID: "sel-17", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, user_id FROM compat_child ORDER BY id LIMIT 10000`},
		{ID: "sel-18", Category: "SELECT", Kind: "query", Ordered: false, SQL: `SELECT name, age FROM compat_users WHERE age >= 20 LIMIT 10000`, Note: "无 ORDER BY：多重集合比较"},
		{ID: "sel-19", Category: "SELECT", Kind: "query", Ordered: false, SQL: `SELECT status FROM compat_orders WHERE amount > 0 LIMIT 10000`, Note: "无 ORDER BY：多重集合比较"},

		// ---------- 聚合 ----------
		{ID: "agg-01", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*) AS c, SUM(balance) AS s, AVG(age) AS a, MIN(age) AS mn, MAX(age) AS mx FROM compat_users LIMIT 1`},
		{ID: "agg-02", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT user_id, COUNT(*) AS cnt, SUM(amount) AS total FROM compat_orders GROUP BY user_id ORDER BY user_id LIMIT 10000`},
		{ID: "agg-03", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT user_id, COUNT(*) AS cnt FROM compat_orders GROUP BY user_id HAVING COUNT(*) > 1 ORDER BY user_id LIMIT 10000`},
		{ID: "agg-04", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT status, round(AVG(amount), 2) AS avg_amt FROM compat_orders GROUP BY status ORDER BY status LIMIT 10000`},

		// ---------- JOIN / 子查询 ----------
		{ID: "join-01", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT u.id, u.name, o.id AS oid, o.amount
FROM compat_users AS u
INNER JOIN compat_orders AS o ON u.id = o.user_id
ORDER BY u.id, o.id
LIMIT 10000`},
		{ID: "join-02", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT u.id, u.name, o.id AS oid
FROM compat_users AS u
LEFT JOIN compat_orders AS o ON u.id = o.user_id
ORDER BY u.id, o.id
LIMIT 10000`},
		{ID: "join-03", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT o.id, o.user_id, u.name
FROM compat_orders AS o
RIGHT JOIN compat_users AS u ON u.id = o.user_id
ORDER BY u.id, o.id
LIMIT 10000`},
		{ID: "join-04", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users
WHERE id IN (SELECT user_id FROM compat_orders WHERE amount > 10)
ORDER BY id
LIMIT 10000`},
		{ID: "join-05", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT u.id, u.name, count(o.id) AS order_cnt
FROM compat_users AS u
LEFT JOIN compat_orders AS o ON o.user_id = u.id
GROUP BY u.id, u.name
ORDER BY u.id
LIMIT 10000`},
		{ID: "join-06", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT c.id, c.tag, u.name
FROM compat_child AS c
LEFT JOIN compat_users AS u ON c.user_id = u.id
ORDER BY c.id
LIMIT 10000`},

		// ---------- 数据类型 ----------
		{ID: "type-01", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, c_tiny, c_small, c_int, c_big, c_float, c_double, c_dec FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-02", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, hex(c_fixed) AS fixed_hex, c_string FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-03", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, c_json, toString(c_date) AS c_date, toString(c_datetime) AS c_datetime, c_bool, c_null_int FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-04", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, JSONExtractString(profile, 'role') AS role FROM compat_users WHERE profile IS NOT NULL ORDER BY id LIMIT 10000`},
		{ID: "type-05", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, balance FROM compat_users WHERE balance = 110.5000 ORDER BY id LIMIT 10000`},
		{ID: "type-06", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE profile IS NULL ORDER BY id LIMIT 10000`},
		{ID: "type-07", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT CAST('2024-12-31 23:59:59' AS DateTime) AS dt, CAST(123.456 AS Decimal(10, 3)) AS d, CAST(NULL AS Nullable(String)) AS n LIMIT 1`, Note: "无 FROM：会话模式可能由 Dataflow 网关本地求值"},
		{ID: "type-08", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT CAST('2024-12-31 23:59:59' AS DateTime) AS dt, CAST(123.456 AS Decimal(10, 3)) AS d, CAST(NULL AS Nullable(String)) AS n FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 ClickHouse"},

		// ---------- 事务（Dataflow 对 clickhouse 设计上不转发，观察用例） ----------
		{ID: "tx-01", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `BEGIN TRANSACTION`, Note: "直连 CH 通常 NOT_IMPLEMENTED；经 Dataflow 设计返回 1064"},
		{ID: "tx-02", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `ALTER TABLE compat_users UPDATE balance = balance + 1 WHERE id = 1 SETTINGS mutations_sync = 1`},
		{ID: "tx-03", Category: "TX", Kind: "query", Ordered: true, ObserveOnly: true, SQL: `SELECT balance FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "tx-04", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `ROLLBACK`, Note: "无事务时直连也可能失败"},
		{ID: "tx-05", Category: "TX", Kind: "query", Ordered: true, ObserveOnly: true, SQL: `SELECT balance FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "tx-06", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `COMMIT`, Note: "无匹配 BEGIN 时直连也可能失败"},
		{ID: "tx-07", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `START TRANSACTION`, Note: "直连 CH 通常 NOT_IMPLEMENTED；经 Dataflow 设计返回 1064"},

		// ---------- 预处理 ----------
		{ID: "prep-01", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE id = ? LIMIT 1`, PrepArgs: []any{uint64(1)}},
		{ID: "prep-02", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT id, name, age FROM compat_users WHERE name = ? AND age > ? LIMIT 1`, PrepArgs: []any{"alice", int32(10)}},
		{ID: "prep-03", Category: "PREPARE", Kind: "prepare", SQL: `ALTER TABLE compat_users UPDATE note = ? WHERE id = ? SETTINGS mutations_sync = 1`, PrepArgs: []any{"prepared", uint64(1)}},
		{ID: "prep-04", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT note FROM compat_users WHERE id = ? LIMIT 1`, PrepArgs: []any{uint64(1)}},
		{ID: "prep-05", Category: "PREPARE", Kind: "prepare", SQL: `INSERT INTO compat_empty (id, v) VALUES (?, ?)`, PrepArgs: []any{uint64(20), "prep"}},

		// ---------- 边界 / 异常 ----------
		{ID: "err-01", Category: "ERROR", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, age, balance, created_at, active) VALUES ('not-a-number', 'alice2', 20, 1, '2024-01-02 03:04:05', true)`, Note: "id 类型错误，两端应失败"},
		{ID: "err-02", Category: "ERROR", Kind: "query", SQL: `SELECT * FROM compat_no_such_table LIMIT 1`},
		{ID: "err-03", Category: "ERROR", Kind: "exec", SQL: `ALTER TABLE compat_users UPDATE no_such_col = 1 WHERE id = 1 SETTINGS mutations_sync = 1`},
		{ID: "err-04", Category: "ERROR", Kind: "query", SQL: `SELEC id FROM compat_users LIMIT 1`},
		{ID: "err-05", Category: "ERROR", Kind: "exec", SQL: `DELETE FROM compat_users WHERE id = 99999`, Note: "0 rows affected ok"},
		{ID: "err-06", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users WHERE 1 = 0 ORDER BY id LIMIT 10000`},
		{ID: "err-07", Category: "ERROR", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, created_at, active) VALUES (99, NULL, '2024-01-02 03:04:05', true)`, Note: "非 Nullable String 插 NULL"},
		{ID: "err-08", Category: "ERROR", Kind: "exec", SQL: `ALTER TABLE compat_users ADD COLUMN name String`, Note: "duplicate column"},
		{ID: "err-09", Category: "ERROR", Kind: "exec", SQL: `DROP TABLE compat_no_such_table`},
		{ID: "err-10", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 10000`, Note: "LIMIT=max_query_limit 边界成功"},
		{ID: "err-11", Category: "ERROR", Kind: "exec", SQL: `ALTER TABLE compat_users UPDATE age = age WHERE id = 1 SETTINGS mutations_sync = 1`, Note: "带 WHERE 的幂等 UPDATE"},
		{ID: "err-12", Category: "ERROR", Kind: "exec", SQL: `DELETE FROM compat_empty WHERE id < 0`, Note: "带 WHERE 的 0 行 DELETE"},
		{ID: "err-13", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 0`, Note: "LIMIT/OFFSET 在允许范围内"},

		// ---------- 更多 DDL / 元数据 ----------
		{ID: "ddl-09", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_child DROP COLUMN tag`},
		{ID: "ddl-10", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_child ADD COLUMN tag String DEFAULT ''`},
		{ID: "ddl-11", Category: "DDL", Kind: "query", Ordered: false, SQL: `SHOW TABLES`},
		{ID: "ddl-12", Category: "DDL", Kind: "query", Ordered: false, SQL: `DESCRIBE compat_users`},
		{ID: "ddl-13", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_tmp_drop (id UInt64, v String) ENGINE = MergeTree ORDER BY id`},
		{ID: "ddl-14", Category: "DDL", Kind: "exec", SQL: `DROP TABLE compat_tmp_drop`},
		{ID: "ddl-15", Category: "DDL", Kind: "query", Ordered: false, SQL: `SHOW TABLES`},
		{ID: "ddl-16", Category: "DDL", Kind: "exec", SQL: `TRUNCATE TABLE compat_empty`},

		// ---------- 函数 / 表达式 ----------
		{ID: "fn-01", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT upper(name) AS n, length(name) AS l, ifNull(note, 'none') AS note FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "fn-02", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT id, if(age >= 30, 'senior', 'junior') AS g FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "fn-03", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT concat('a', '-', 'b') AS c LIMIT 1`, Note: "无 FROM：网关本地求值"},
		{ID: "fn-04", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(1 AS Int32) AS i, CAST(1.5 AS Decimal(10, 1)) AS d LIMIT 1`, Note: "无 FROM：裸 CAST"},
		{ID: "fn-05", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT concat('a', '-', 'b') AS c FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 ClickHouse"},
		{ID: "fn-06", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(1 AS Int32) AS i, CAST(1.5 AS Decimal(10, 1)) AS d FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 ClickHouse"},

		// ---------- 库名限定（设计：非 USE name <stmt> 不允许指定库名） ----------
		{ID: "rw-01", Category: "REWRITE", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  "SELECT id, name FROM `clickhouse`.`compat_users` WHERE id = 1 LIMIT 1",
			Note: "非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异"},
		{ID: "rw-02", Category: "REWRITE", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  "SELECT id FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1",
			Note: "跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异"},

		// ---------- 裸 UPDATE（ClickHouse 不支持；两端应同失败或设计分叉） ----------
		{ID: "upd-01", Category: "UPDATE", Kind: "exec", ObserveOnly: true,
			SQL:  `UPDATE compat_users SET age = age WHERE id = 1`,
			Note: "CH 不支持裸 UPDATE；Dataflow 预检放行后由远端失败，或守卫路径差异"},

		// ---------- 守卫边界 ----------
		{ID: "guard-01", Category: "GUARD", Kind: "query", Guard: true,
			SQL: `SELECT id FROM compat_users`, Note: "无 LIMIT 的 SELECT"},
		{ID: "guard-02", Category: "GUARD", Kind: "query", Guard: true,
			SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 10001`, Note: "LIMIT 超过 max_query_limit"},
		{ID: "guard-03", Category: "GUARD", Kind: "query", Guard: true,
			SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 1000001`, Note: "OFFSET 超过 max_query_offset"},
		{ID: "guard-04", Category: "GUARD", Kind: "exec", Guard: true,
			SQL: `UPDATE compat_users SET age = age`, Note: "无 WHERE 的 UPDATE"},
		{ID: "guard-05", Category: "GUARD", Kind: "exec", Guard: true,
			SQL: `DELETE FROM compat_empty`, Note: "无 WHERE 的 DELETE"},
	}
}

func cleanupSQLs() []string {
	return []string{
		"DROP TABLE IF EXISTS compat_tmp_drop",
		"DROP TABLE IF EXISTS compat_child",
		"DROP TABLE IF EXISTS compat_empty",
		"DROP TABLE IF EXISTS compat_types",
		"DROP TABLE IF EXISTS compat_orders",
		"DROP TABLE IF EXISTS compat_users",
	}
}
