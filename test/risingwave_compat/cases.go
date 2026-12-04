package main

// Case 定义一条顺序依赖的 SQL 用例。同一阶段内按切片顺序执行。
// SQL 为 RisingWave / PostgreSQL 方言；经 Dataflow 时原样转发（不做翻译）。
type Case struct {
	ID       string
	Category string
	SQL      string
	// Kind: query | exec | prepare
	Kind string
	// Ordered: 结果集是否有确定性顺序（含 ORDER BY / 单行聚合等）
	Ordered bool
	// PrepArgs 仅 Kind=prepare 时使用（占位符在用例里写 ?；直连 pgx 时脚手架改写为 $n）
	PrepArgs []any
	Note     string
	// Guard: 转发守卫边界用例；不一致计入 mismatch，标记为设计差异
	Guard bool
	// ObserveOnly: 库名改写 / FLUSH / SHOW TABLES 列名 / 事务设计差异等；不一致计入 mismatch，标记为设计差异
	ObserveOnly bool
}

func buildCases() []Case {
	return []Case{
		// ---------- DDL ----------
		{ID: "ddl-01", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_users (
  id BIGINT PRIMARY KEY,
  name VARCHAR NOT NULL,
  age INT DEFAULT 0,
  balance DECIMAL NOT NULL DEFAULT 0,
  profile JSONB,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  note VARCHAR,
  active BOOLEAN NOT NULL DEFAULT true
)`},
		{ID: "ddl-02", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_orders (
  id BIGINT PRIMARY KEY,
  user_id BIGINT NOT NULL,
  amount DECIMAL NOT NULL,
  status VARCHAR NOT NULL DEFAULT 'new',
  meta JSONB,
  created_at TIMESTAMP NOT NULL
)`},
		{ID: "ddl-03", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_types (
  id INT PRIMARY KEY,
  c_small SMALLINT,
  c_int INT,
  c_big BIGINT,
  c_float REAL,
  c_double DOUBLE PRECISION,
  c_dec DECIMAL,
  c_varchar VARCHAR,
  c_text TEXT,
  c_bytea BYTEA,
  c_json JSONB,
  c_date DATE,
  c_timestamp TIMESTAMP,
  c_bool BOOLEAN,
  c_null_int INT
)`},
		{ID: "ddl-04", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE IF NOT EXISTS compat_users (
  id BIGINT PRIMARY KEY
)`},
		{ID: "ddl-05", Category: "DDL", Kind: "exec", SQL: `CREATE INDEX idx_users_name ON compat_users (name)`},
		{ID: "ddl-06", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_users ADD COLUMN email VARCHAR`},
		{ID: "ddl-07", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_empty (id INT PRIMARY KEY, v VARCHAR)`},
		{ID: "ddl-08", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_child (
  id INT PRIMARY KEY,
  user_id BIGINT NOT NULL,
  tag VARCHAR
)`},

		// ---------- DML ----------
		{ID: "dml-01", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, age, balance, profile, created_at, note, active) VALUES
(1, 'alice', 20, 100.5, '{"role":"admin","tags":["a","b"]}'::jsonb, TIMESTAMP '2024-01-02 03:04:05', 'first', true),
(2, 'bob', 30, 200.0, '{"role":"user"}'::jsonb, TIMESTAMP '2024-01-02 03:04:05', NULL, true),
(3, 'carol', 25, 50.25, NULL, TIMESTAMP '2024-01-02 03:04:05', 'third', true)`},
		{ID: "dml-02", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, email, age, balance, profile, created_at, active) VALUES
(4, 'dave', 'dave@example.com', 40, 0, '{"role":"guest","score":1.5}'::jsonb, TIMESTAMP '2024-01-02 03:04:05', true)`},
		{ID: "dml-03", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_orders (id, user_id, amount, status, meta, created_at) VALUES
(1, 1, 19.99, 'paid', '{"sku":"A1"}'::jsonb, TIMESTAMP '2024-01-02 03:04:05'),
(2, 1, 5.00, 'new', NULL, TIMESTAMP '2024-01-02 03:04:05'),
(3, 2, 100.00, 'paid', '{"sku":"B2","qty":2}'::jsonb, TIMESTAMP '2024-01-02 03:04:05'),
(4, 3, 7.50, 'cancelled', '{"reason":"timeout"}'::jsonb, TIMESTAMP '2024-01-02 03:04:05'),
(5, 4, 0.01, 'paid', '{}'::jsonb, TIMESTAMP '2024-01-02 03:04:05')`},
		{ID: "dml-04", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_types VALUES
(1, 2, 3, 4, 1.5, 2.5, 12.345, 'hello', 'text-val', '\x010203'::bytea, '{"k":1}'::jsonb, DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05.123', true, NULL),
(2, -2, -3, -4, -1.25, -2.5, -0.001, '', '', ''::bytea, '[]'::jsonb, DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00', false, 0),
(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`},
		{ID: "dml-05", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_child (id, user_id, tag) VALUES (1,1,'x'),(2,1,'y'),(3,2,'z'),(4,99,'orphan')`},
		{ID: "dml-06", Category: "DML", Kind: "exec", SQL: `UPDATE compat_users SET balance = balance + 10, updated_at = TIMESTAMP '2025-06-01 12:00:00' WHERE name = 'alice'`},
		{ID: "dml-07", Category: "DML", Kind: "exec", SQL: `UPDATE compat_orders SET status = 'shipped' WHERE id = 2`},
		{ID: "dml-08", Category: "DML", Kind: "exec", SQL: `UPDATE compat_users SET note = NULL WHERE name = 'carol'`},
		{ID: "dml-09", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_orders WHERE status = 'cancelled'`},
		{ID: "dml-10", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_empty (id, v) VALUES (1, 'a')`},
		{ID: "dml-11", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_empty WHERE id = 1`},
		{ID: "dml-12", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_orders (id, user_id, amount, status, created_at)
SELECT 6, id, 1.00, 'new', TIMESTAMP '2024-01-02 03:04:05' FROM compat_users WHERE id = 1`},
		{ID: "dml-13", Category: "DML", Kind: "exec", SQL: `UPDATE compat_orders SET amount = amount * 2 WHERE status = 'new'`},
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
		{ID: "sel-10", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT 1 AS a, 'x' AS b, NULL AS c, 1.23 AS d LIMIT 1`},
		{ID: "sel-11", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*)::bigint AS cnt FROM compat_users LIMIT 1`},
		{ID: "sel-12", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users ORDER BY id LIMIT 2 OFFSET 1`},
		{ID: "sel-13", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name, age, balance, profile::text AS profile, note FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "sel-14", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, user_id, amount, status, meta::text AS meta FROM compat_orders ORDER BY id LIMIT 10000`},
		{ID: "sel-15", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*)::bigint AS users, (SELECT COUNT(*)::bigint FROM compat_orders) AS orders FROM compat_users LIMIT 1`},
		{ID: "sel-16", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, amount, status FROM compat_orders WHERE status = 'new' ORDER BY id LIMIT 10000`},
		{ID: "sel-17", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, user_id FROM compat_child ORDER BY id LIMIT 10000`},
		{ID: "sel-18", Category: "SELECT", Kind: "query", Ordered: false, SQL: `SELECT name, age FROM compat_users WHERE age >= 20 LIMIT 10000`, Note: "无 ORDER BY：多重集合比较"},
		{ID: "sel-19", Category: "SELECT", Kind: "query", Ordered: false, SQL: `SELECT status FROM compat_orders WHERE amount > 0 LIMIT 10000`, Note: "无 ORDER BY：多重集合比较"},

		// ---------- 聚合 ----------
		{ID: "agg-01", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*)::bigint AS c, SUM(balance) AS s, AVG(age) AS a, MIN(age) AS mn, MAX(age) AS mx FROM compat_users LIMIT 1`},
		{ID: "agg-02", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT user_id, COUNT(*)::bigint AS cnt, SUM(amount) AS total FROM compat_orders GROUP BY user_id ORDER BY user_id LIMIT 10000`},
		{ID: "agg-03", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT user_id, COUNT(*)::bigint AS cnt FROM compat_orders GROUP BY user_id HAVING COUNT(*) > 1 ORDER BY user_id LIMIT 10000`},
		{ID: "agg-04", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT status, ROUND(AVG(amount)::float, 2) AS avg_amt FROM compat_orders GROUP BY status ORDER BY status LIMIT 10000`},

		// ---------- JOIN / 子查询 ----------
		{ID: "join-01", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT u.id, u.name, o.id AS oid, o.amount
FROM compat_users u
INNER JOIN compat_orders o ON u.id = o.user_id
ORDER BY u.id, o.id
LIMIT 10000`},
		{ID: "join-02", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT u.id, u.name, o.id AS oid
FROM compat_users u
LEFT JOIN compat_orders o ON u.id = o.user_id
ORDER BY u.id, o.id
LIMIT 10000`},
		{ID: "join-03", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT o.id, o.user_id, u.name
FROM compat_orders o
RIGHT JOIN compat_users u ON u.id = o.user_id
ORDER BY u.id, o.id
LIMIT 10000`},
		{ID: "join-04", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users
WHERE id IN (SELECT user_id FROM compat_orders WHERE amount > 10)
ORDER BY id
LIMIT 10000`},
		{ID: "join-05", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT u.id, u.name,
  (SELECT COUNT(*)::bigint FROM compat_orders o WHERE o.user_id = u.id) AS order_cnt
FROM compat_users u
ORDER BY u.id
LIMIT 10000`},
		{ID: "join-06", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT c.id, c.tag, u.name
FROM compat_child c
LEFT JOIN compat_users u ON c.user_id = u.id
ORDER BY c.id
LIMIT 10000`},

		// ---------- 数据类型 ----------
		{ID: "type-01", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, c_small, c_int, c_big, c_float, c_double, c_dec FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-02", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, c_varchar, c_text, encode(c_bytea, 'hex') AS blob_hex FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-03", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, c_json::text AS j, c_date::text AS c_date, c_timestamp::text AS c_timestamp, c_bool, c_null_int FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-04", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, profile->>'role' AS role FROM compat_users WHERE profile IS NOT NULL ORDER BY id LIMIT 10000`},
		{ID: "type-05", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, balance FROM compat_users WHERE balance = 110.5 ORDER BY id LIMIT 10000`},
		{ID: "type-06", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE profile IS NULL ORDER BY id LIMIT 10000`},
		{ID: "type-07", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT CAST('2024-12-31 23:59:59' AS TIMESTAMP) AS dt, CAST(123.456 AS DECIMAL) AS d, CAST(NULL AS VARCHAR) AS n LIMIT 1`, Note: "无 FROM：会话模式可能由 Dataflow 网关本地求值"},
		{ID: "type-08", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT CAST('2024-12-31 23:59:59' AS TIMESTAMP) AS dt, CAST(123.456 AS DECIMAL) AS d, CAST(NULL AS VARCHAR) AS n FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 RisingWave"},

		// ---------- 事务（Dataflow 对 risingwave 设计上不转发，观察用例） ----------
		{ID: "tx-01", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `BEGIN`, Note: "risingwave 经 Dataflow 设计返回 1064"},
		{ID: "tx-02", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `UPDATE compat_users SET balance = balance + 1 WHERE id = 1`},
		{ID: "tx-03", Category: "TX", Kind: "query", Ordered: true, ObserveOnly: true, SQL: `SELECT balance FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "tx-04", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `ROLLBACK`},
		{ID: "tx-05", Category: "TX", Kind: "query", Ordered: true, ObserveOnly: true, SQL: `SELECT balance FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "tx-06", Category: "TX", Kind: "exec", ObserveOnly: true, SQL: `COMMIT`, Note: "无匹配 BEGIN 时直连也可能失败"},

		// ---------- 预处理 ----------
		{ID: "prep-01", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE id = ? LIMIT 1`, PrepArgs: []any{int64(1)}},
		{ID: "prep-02", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT id, name, age FROM compat_users WHERE name = ? AND age > ? LIMIT 1`, PrepArgs: []any{"alice", int64(10)}},
		{ID: "prep-03", Category: "PREPARE", Kind: "prepare", SQL: `UPDATE compat_users SET note = ? WHERE id = ?`, PrepArgs: []any{"prepared", int64(1)}},
		{ID: "prep-04", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT note FROM compat_users WHERE id = ? LIMIT 1`, PrepArgs: []any{int64(1)}},
		{ID: "prep-05", Category: "PREPARE", Kind: "prepare", SQL: `INSERT INTO compat_empty (id, v) VALUES (?, ?)`, PrepArgs: []any{int64(20), "prep"}},

		// ---------- 边界 / 异常 ----------
		{ID: "err-01", Category: "ERROR", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, age, balance, active) VALUES (1, 'alice2', 20, 1, true)`, Note: "primary key conflict"},
		{ID: "err-02", Category: "ERROR", Kind: "query", SQL: `SELECT * FROM compat_no_such_table LIMIT 1`},
		{ID: "err-03", Category: "ERROR", Kind: "exec", SQL: `UPDATE compat_users SET no_such_col = 1 WHERE id = 1`},
		{ID: "err-04", Category: "ERROR", Kind: "query", SQL: `SELEC id FROM compat_users LIMIT 1`},
		{ID: "err-05", Category: "ERROR", Kind: "exec", SQL: `DELETE FROM compat_users WHERE id = 99999`, Note: "0 rows affected ok"},
		{ID: "err-06", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users WHERE 1 = 0 ORDER BY id LIMIT 10000`},
		{ID: "err-07", Category: "ERROR", Kind: "exec", SQL: `INSERT INTO compat_users (id, name) VALUES (99, NULL)`, Note: "NOT NULL violation"},
		{ID: "err-08", Category: "ERROR", Kind: "exec", SQL: `ALTER TABLE compat_users ADD COLUMN name VARCHAR`, Note: "duplicate column"},
		{ID: "err-09", Category: "ERROR", Kind: "exec", SQL: `DROP TABLE compat_no_such_table`},
		{ID: "err-10", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 10000`, Note: "LIMIT=max_query_limit 边界成功"},
		{ID: "err-11", Category: "ERROR", Kind: "exec", SQL: `UPDATE compat_users SET age = age WHERE id = 1`, Note: "带 WHERE 的幂等 UPDATE"},
		{ID: "err-12", Category: "ERROR", Kind: "exec", SQL: `DELETE FROM compat_empty WHERE id < 0`, Note: "带 WHERE 的 0 行 DELETE"},
		{ID: "err-13", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 0`, Note: "LIMIT/OFFSET 在允许范围内"},

		// ---------- 更多 DDL / 元数据 ----------
		{ID: "ddl-09", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_child DROP COLUMN tag`},
		{ID: "ddl-10", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_child ADD COLUMN tag VARCHAR`},
		{ID: "ddl-11", Category: "DDL", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  `SHOW TABLES`,
			Note: "直连列名 Name；Dataflow 网关为 Tables_in_<logicalDB>（设计差异）"},
		{ID: "ddl-12", Category: "DDL", Kind: "query", Ordered: false, SQL: `DESCRIBE compat_users`},
		{ID: "ddl-13", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_tmp_drop (id INT PRIMARY KEY, v VARCHAR)`},
		{ID: "ddl-14", Category: "DDL", Kind: "exec", SQL: `DROP TABLE compat_tmp_drop`},
		{ID: "ddl-15", Category: "DDL", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  `SHOW TABLES`,
			Note: "DROP 后列表；列名设计差异见 ddl-11"},

		// ---------- 函数 / 表达式 ----------
		{ID: "fn-01", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT UPPER(name) AS n, LENGTH(name) AS l, COALESCE(note, 'none') AS note FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "fn-02", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT id, CASE WHEN age >= 30 THEN 'senior' ELSE 'junior' END AS g FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "fn-03", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CONCAT('a', '-', 'b') AS c LIMIT 1`, Note: "无 FROM：网关本地求值"},
		{ID: "fn-04", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(1 AS INT) AS i, CAST(1.5 AS DECIMAL) AS d LIMIT 1`, Note: "无 FROM：裸 CAST"},
		{ID: "fn-05", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CONCAT('a', '-', 'b') AS c FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 RisingWave"},
		{ID: "fn-06", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(1 AS INT) AS i, CAST(1.5 AS DECIMAL) AS d FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 RisingWave"},

		// ---------- 库名限定（设计：非 USE name <stmt> 不允许指定库名） ----------
		{ID: "rw-01", Category: "REWRITE", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  "SELECT id, name FROM `risingwave`.`compat_users` WHERE id = 1 LIMIT 1",
			Note: "非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异"},
		{ID: "rw-02", Category: "REWRITE", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  "SELECT id FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1",
			Note: "跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异"},

		// ---------- FLUSH（RisingWave 语义；Dataflow 关键字白名单不含 FLUSH） ----------
		{ID: "flush-01", Category: "FLUSH", Kind: "exec", ObserveOnly: true,
			SQL: `FLUSH`, Note: "Dataflow 设计上 1064；直连 RisingWave 成功"},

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
