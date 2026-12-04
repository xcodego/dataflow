package main

// Case 定义一条顺序依赖的 SQL 用例。同一阶段内按切片顺序执行。
// SQL 使用 Apache Doris 方言（UNIQUE KEY 模型、DISTRIBUTED BY、无 MySQL REPLACE/ON DUPLICATE KEY 等）。
type Case struct {
	ID       string
	Category string
	SQL      string
	// Kind: query | exec | prepare
	Kind string
	// Ordered: 结果集是否有确定性顺序（含 ORDER BY / 单行聚合等）
	Ordered bool
	// PrepArgs 仅 Kind=prepare 时使用
	PrepArgs []any
	Note     string
	// Guard: 转发守卫边界用例；不一致计入 mismatch，标记为设计差异
	Guard bool
	// ObserveOnly: 库名改写等两端语义本就不对称的用例；不一致计入 mismatch，标记为设计差异
	ObserveOnly bool
}

func buildCases() []Case {
	return []Case{
		// ---------- DDL（Doris UNIQUE KEY + 单副本） ----------
		{ID: "ddl-01", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_users (
  id BIGINT NOT NULL AUTO_INCREMENT,
  name VARCHAR(64) NOT NULL,
  age INT DEFAULT 0,
  balance DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  profile JSON NULL,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME NULL,
  note STRING NULL,
  active TINYINT NOT NULL DEFAULT 1
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1")`},
		{ID: "ddl-02", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_orders (
  id BIGINT NOT NULL AUTO_INCREMENT,
  user_id BIGINT NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'new',
  meta JSON NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1")`},
		{ID: "ddl-03", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_types (
  id INT NOT NULL,
  c_tiny TINYINT,
  c_small SMALLINT,
  c_int INT,
  c_big BIGINT,
  c_float FLOAT,
  c_double DOUBLE,
  c_dec DECIMAL(10,3),
  c_char CHAR(8),
  c_varchar VARCHAR(255),
  c_text STRING,
  c_json JSON,
  c_date DATE,
  c_datetime DATETIME,
  c_bool BOOLEAN,
  c_null_int INT
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1")`},
		{ID: "ddl-04", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE IF NOT EXISTS compat_users (
  id BIGINT NOT NULL
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1")`},
		{ID: "ddl-05", Category: "DDL", Kind: "exec", SQL: `CREATE INDEX idx_users_name ON compat_users (name) USING INVERTED`},
		// Doris 不支持 CREATE UNIQUE INDEX；UNIQUE KEY 模型下同键 INSERT 即 upsert
		{ID: "ddl-06", Category: "DDL", Kind: "exec", ObserveOnly: true,
			SQL:  `CREATE UNIQUE INDEX uk_users_name_age ON compat_users (name, age)`,
			Note: "Doris 不支持 CREATE UNIQUE INDEX；记现象"},
		{ID: "ddl-07", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_users ADD COLUMN email VARCHAR(128) NULL`},
		{ID: "ddl-08", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_users MODIFY COLUMN email VARCHAR(256) NULL`,
			Note: "Doris 限制 nullable→NOT NULL；改为扩长 VARCHAR"},
		{ID: "ddl-09", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_users ADD INDEX idx_users_active (active) USING INVERTED`},
		{ID: "ddl-10", Category: "DDL", Kind: "exec", SQL: `DROP INDEX idx_users_active ON compat_users`},
		{ID: "ddl-11", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_empty (
  id INT NOT NULL,
  v VARCHAR(10)
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1")`},
		{ID: "ddl-12", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_child (
  id INT NOT NULL,
  user_id BIGINT NOT NULL,
  tag VARCHAR(32)
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1")`},

		// ---------- DML ----------
		{ID: "dml-01", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (name, age, balance, profile, note) VALUES
('alice', 20, 100.5000, '{"role":"admin","tags":["a","b"]}', 'first'),
('bob', 30, 200.0000, '{"role":"user"}', NULL),
('carol', 25, 50.2500, NULL, 'third')`},
		{ID: "dml-02", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (name, email, age, balance, profile) VALUES
('dave', 'dave@example.com', 40, 0, CAST('{"role":"guest","score":1.5}' AS JSON))`},
		{ID: "dml-03", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_orders (user_id, amount, status, meta) VALUES
(1, 19.99, 'paid', '{"sku":"A1"}'),
(1, 5.00, 'new', NULL),
(2, 100.00, 'paid', '{"sku":"B2","qty":2}'),
(3, 7.50, 'cancelled', '{"reason":"timeout"}'),
(4, 0.01, 'paid', '{}')`},
		{ID: "dml-04", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_types VALUES
(1, 1, 2, 3, 4, 1.5, 2.5, 12.345, 'abcd', 'hello', 'text-val', '{"k":1}', '2024-01-02', '2024-01-02 03:04:05', 1, NULL),
(2, -1, -2, -3, -4, -1.25, -2.5, -0.001, '', '', '', '[]', '1970-01-01', '1970-01-01 00:00:00', 0, 0),
(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`},
		{ID: "dml-05", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_child (id, user_id, tag) VALUES (1,1,'x'),(2,1,'y'),(3,2,'z'),(4,99,'orphan')`},
		{ID: "dml-06", Category: "DML", Kind: "exec", SQL: `UPDATE compat_users SET balance = balance + 10.0000, updated_at = '2025-06-01 12:00:00' WHERE name = 'alice'`},
		{ID: "dml-07", Category: "DML", Kind: "exec", SQL: `UPDATE compat_orders SET status = 'shipped' WHERE id = 2`},
		{ID: "dml-08", Category: "DML", Kind: "exec", SQL: `UPDATE compat_users SET note = NULL WHERE name = 'carol'`},
		{ID: "dml-09", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_orders WHERE status = 'cancelled'`},
		// Doris 无 MySQL REPLACE INTO；UNIQUE KEY 下同键 INSERT 即 upsert
		{ID: "dml-10", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, age, balance) VALUES (2, 'bob', 31, 210.0000)`,
			Note: "UNIQUE KEY upsert（替代 MySQL REPLACE）"},
		{ID: "dml-11", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, age, balance) VALUES (3, 'carol', 26, 60.0000)`,
			Note: "UNIQUE KEY upsert（替代 ON DUPLICATE KEY UPDATE）"},
		{ID: "dml-12", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_empty (id, v) VALUES (1, 'a')`},
		{ID: "dml-13", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_empty WHERE id = 1`},
		{ID: "dml-14", Category: "DML", Kind: "exec", SQL: `INSERT INTO compat_orders (user_id, amount, status) SELECT id, 1.00, 'new' FROM compat_users WHERE id = 1`},
		{ID: "dml-15", Category: "DML", Kind: "exec", SQL: `UPDATE compat_orders SET amount = amount * 2 WHERE status = 'new'`},
		{ID: "dml-16", Category: "DML", Kind: "exec", SQL: `DELETE FROM compat_child WHERE user_id NOT IN (SELECT id FROM compat_users)`},

		// ---------- SELECT（带 LIMIT，符合 Dataflow 转发规则） ----------
		{ID: "sel-01", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name, age, balance FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "sel-02", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE age >= 30 ORDER BY id LIMIT 10000`},
		{ID: "sel-03", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT DISTINCT status FROM compat_orders ORDER BY status LIMIT 10000`},
		{ID: "sel-04", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, amount FROM compat_orders ORDER BY amount DESC, id ASC LIMIT 3`},
		{ID: "sel-05", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE name LIKE 'a%' ORDER BY id LIMIT 10000`},
		{ID: "sel-06", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name, note FROM compat_users WHERE note IS NULL ORDER BY id LIMIT 10000`},
		{ID: "sel-07", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE age BETWEEN 20 AND 30 ORDER BY id LIMIT 10000`},
		{ID: "sel-08", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE id IN (1,3,4) ORDER BY id LIMIT 10000`},
		{ID: "sel-09", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE active = 1 ORDER BY id LIMIT 10000`},
		{ID: "sel-10", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT 1 AS a, 'x' AS b, NULL AS c, 1.23 AS d LIMIT 1`},
		{ID: "sel-11", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*) AS cnt FROM compat_users LIMIT 1`},
		{ID: "sel-12", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users ORDER BY id LIMIT 2 OFFSET 1`},
		{ID: "sel-13", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, name, age, balance, CAST(profile AS STRING) AS profile, note FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "sel-14", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, user_id, amount, status, CAST(meta AS STRING) AS meta FROM compat_orders ORDER BY id LIMIT 10000`},
		{ID: "sel-15", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*) AS users, (SELECT COUNT(*) FROM compat_orders) AS orders FROM compat_users LIMIT 1`},
		{ID: "sel-16", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, amount, status FROM compat_orders WHERE status = 'new' ORDER BY id LIMIT 10000`},
		{ID: "sel-17", Category: "SELECT", Kind: "query", Ordered: true, SQL: `SELECT id, user_id FROM compat_child ORDER BY id LIMIT 10000`},
		{ID: "sel-18", Category: "SELECT", Kind: "query", Ordered: false, SQL: `SELECT name, age FROM compat_users WHERE age >= 20 LIMIT 10000`, Note: "无 ORDER BY：多重集合比较"},
		{ID: "sel-19", Category: "SELECT", Kind: "query", Ordered: false, SQL: `SELECT status FROM compat_orders WHERE amount > 0 LIMIT 10000`, Note: "无 ORDER BY：多重集合比较"},

		// ---------- 聚合 ----------
		{ID: "agg-01", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*) AS c, SUM(balance) AS s, AVG(age) AS a, MIN(age) AS mn, MAX(age) AS mx FROM compat_users LIMIT 1`},
		{ID: "agg-02", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT user_id, COUNT(*) AS cnt, SUM(amount) AS total FROM compat_orders GROUP BY user_id ORDER BY user_id LIMIT 10000`},
		{ID: "agg-03", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT user_id, COUNT(*) AS cnt FROM compat_orders GROUP BY user_id HAVING COUNT(*) > 1 ORDER BY user_id LIMIT 10000`},
		{ID: "agg-04", Category: "AGG", Kind: "query", Ordered: true, SQL: `SELECT status, ROUND(AVG(amount), 2) AS avg_amt FROM compat_orders GROUP BY status ORDER BY status LIMIT 10000`},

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
  (SELECT COUNT(*) FROM compat_orders o WHERE o.user_id = u.id) AS order_cnt
FROM compat_users u
ORDER BY u.id
LIMIT 10000`},
		{ID: "join-06", Category: "JOIN", Kind: "query", Ordered: true, SQL: `SELECT c.id, c.tag, u.name
FROM compat_child c
LEFT JOIN compat_users u ON c.user_id = u.id
ORDER BY c.id
LIMIT 10000`},

		// ---------- 数据类型 ----------
		{ID: "type-01", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, c_tiny, c_small, c_int, c_big, c_float, c_double, c_dec FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-02", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, c_char, c_varchar, c_text FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-03", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, CAST(c_json AS STRING) AS j, c_date, c_datetime, c_bool, c_null_int FROM compat_types ORDER BY id LIMIT 10000`},
		{ID: "type-04", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, json_extract_string(profile, '$.role') AS role FROM compat_users WHERE profile IS NOT NULL ORDER BY id LIMIT 10000`},
		{ID: "type-05", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, balance FROM compat_users WHERE balance = 110.5000 ORDER BY id LIMIT 10000`},
		{ID: "type-06", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE profile IS NULL ORDER BY id LIMIT 10000`},
		{ID: "type-07", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT CAST('2024-12-31 23:59:59' AS DATETIME) AS dt, CAST(123.456 AS DECIMAL(10,3)) AS d, CAST(NULL AS STRING) AS n LIMIT 1`, Note: "无 FROM：由 Dataflow 网关本地求值"},
		{ID: "type-08", Category: "TYPE", Kind: "query", Ordered: true, SQL: `SELECT CAST('2024-12-31 23:59:59' AS DATETIME) AS dt, CAST(123.456 AS DECIMAL(10,3)) AS d, CAST(NULL AS STRING) AS n FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 Doris"},

		// ---------- 事务（doris 类型支持显式事务；事务内仅允许 DML） ----------
		{ID: "tx-01", Category: "TX", Kind: "exec", SQL: `BEGIN`},
		{ID: "tx-02", Category: "TX", Kind: "exec", SQL: `UPDATE compat_users SET balance = balance + 1 WHERE id = 1`},
		// Doris 事务内不允许 SELECT；两端应同失败
		{ID: "tx-03", Category: "TX", Kind: "query", Ordered: true, SQL: `SELECT balance FROM compat_users WHERE id = 1 LIMIT 1`,
			Note: "Doris 事务内禁止 SELECT，预期失败"},
		{ID: "tx-04", Category: "TX", Kind: "exec", SQL: `ROLLBACK`},
		{ID: "tx-05", Category: "TX", Kind: "query", Ordered: true, SQL: `SELECT balance FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "tx-06", Category: "TX", Kind: "exec", SQL: `START TRANSACTION`},
		{ID: "tx-07", Category: "TX", Kind: "exec", SQL: `UPDATE compat_users SET age = age + 1 WHERE id = 4`},
		{ID: "tx-08", Category: "TX", Kind: "exec", SQL: `COMMIT`},
		{ID: "tx-09", Category: "TX", Kind: "query", Ordered: true, SQL: `SELECT id, age FROM compat_users WHERE id = 4 LIMIT 1`},
		{ID: "tx-10", Category: "TX", Kind: "exec", SQL: `BEGIN`},
		{ID: "tx-11", Category: "TX", Kind: "exec", SQL: `INSERT INTO compat_empty (id, v) VALUES (10, 'tx')`},
		{ID: "tx-12", Category: "TX", Kind: "exec", SQL: `ROLLBACK`},
		{ID: "tx-13", Category: "TX", Kind: "query", Ordered: true, SQL: `SELECT COUNT(*) AS c FROM compat_empty LIMIT 1`},

		// ---------- 预处理（客户端 binary prepare；Doris FE 可能不支持） ----------
		{ID: "prep-01", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT id, name FROM compat_users WHERE id = ? LIMIT 1`, PrepArgs: []any{1}},
		{ID: "prep-02", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT id, name, age FROM compat_users WHERE name = ? AND age > ? LIMIT 1`, PrepArgs: []any{"alice", 10}},
		{ID: "prep-03", Category: "PREPARE", Kind: "prepare", SQL: `UPDATE compat_users SET note = ? WHERE id = ?`, PrepArgs: []any{"prepared", 1}},
		{ID: "prep-04", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT note FROM compat_users WHERE id = ? LIMIT 1`, PrepArgs: []any{1}},
		{ID: "prep-05", Category: "PREPARE", Kind: "prepare", SQL: `INSERT INTO compat_empty (id, v) VALUES (?, ?)`, PrepArgs: []any{20, "prep"}},
		{ID: "prep-06", Category: "PREPARE", Kind: "prepare", Ordered: true, SQL: `SELECT DATE_FORMAT(?, '%Y-%m-%d') AS d, id FROM compat_users WHERE id = ? LIMIT 1`, PrepArgs: []any{"2024-05-06 07:08:09", 1}, Note: "Prepare + DATE_FORMAT 绑定"},

		// ---------- 边界 / 异常 ----------
		{ID: "err-01", Category: "ERROR", Kind: "exec", SQL: `INSERT INTO compat_users (id, name, age) VALUES (1, 'alice2', 99)`,
			Note: "UNIQUE KEY 同 id upsert（Doris 不报唯一冲突，记结果）"},
		{ID: "err-02", Category: "ERROR", Kind: "query", SQL: `SELECT * FROM compat_no_such_table LIMIT 1`},
		{ID: "err-03", Category: "ERROR", Kind: "exec", SQL: `UPDATE compat_users SET no_such_col = 1 WHERE id = 1`},
		{ID: "err-04", Category: "ERROR", Kind: "query", SQL: `SELEC id FROM compat_users LIMIT 1`},
		{ID: "err-05", Category: "ERROR", Kind: "exec", SQL: `INSERT INTO compat_types (id, c_dec) VALUES (10, 'not-a-decimal')`},
		{ID: "err-06", Category: "ERROR", Kind: "exec", SQL: `DELETE FROM compat_users WHERE id = 99999`, Note: "0 rows affected ok"},
		{ID: "err-07", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users WHERE 1 = 0 ORDER BY id LIMIT 10000`},
		{ID: "err-08", Category: "ERROR", Kind: "exec", SQL: `INSERT INTO compat_users (name) VALUES (NULL)`, Note: "NOT NULL violation"},
		{ID: "err-09", Category: "ERROR", Kind: "exec", SQL: `ALTER TABLE compat_users ADD COLUMN name VARCHAR(10)`, Note: "duplicate column"},
		{ID: "err-10", Category: "ERROR", Kind: "exec", SQL: `DROP TABLE compat_no_such_table`},
		{ID: "err-11", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 10000`, Note: "LIMIT=max_query_limit 边界成功"},
		{ID: "err-12", Category: "ERROR", Kind: "exec", SQL: `UPDATE compat_users SET age = age WHERE id = 1`, Note: "带 WHERE 的幂等 UPDATE"},
		{ID: "err-13", Category: "ERROR", Kind: "exec", SQL: `DELETE FROM compat_empty WHERE id < 0`, Note: "带 WHERE 的 0 行 DELETE"},
		{ID: "err-14", Category: "ERROR", Kind: "query", Ordered: true, SQL: `SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 0`, Note: "LIMIT/OFFSET 在允许范围内"},

		// ---------- 更多 DDL / 元数据 ----------
		{ID: "ddl-13", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_child DROP COLUMN tag`},
		{ID: "ddl-14", Category: "DDL", Kind: "exec", SQL: `ALTER TABLE compat_child ADD COLUMN tag VARCHAR(32) NULL`},
		{ID: "ddl-15", Category: "DDL", Kind: "query", Ordered: true, SQL: `SHOW TABLES LIKE 'compat_%'`},
		{ID: "ddl-16", Category: "DDL", Kind: "query", Ordered: false, SQL: `DESCRIBE compat_users`},
		{ID: "ddl-17", Category: "DDL", Kind: "query", Ordered: false, SQL: `SHOW INDEX FROM compat_users`},
		{ID: "ddl-18", Category: "DDL", Kind: "exec", SQL: `TRUNCATE TABLE compat_empty`},
		{ID: "ddl-19", Category: "DDL", Kind: "exec", SQL: `CREATE TABLE compat_tmp_drop (
  id INT NOT NULL,
  v VARCHAR(8)
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1")`},
		{ID: "ddl-20", Category: "DDL", Kind: "exec", SQL: `DROP TABLE compat_tmp_drop`},
		{ID: "ddl-21", Category: "DDL", Kind: "query", Ordered: true, SQL: `SHOW TABLES LIKE 'compat_tmp_drop'`},

		// ---------- 函数 / 表达式 ----------
		{ID: "fn-01", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT UPPER(name) AS n, LENGTH(name) AS l, COALESCE(note, 'none') AS note FROM compat_users WHERE id = 1 LIMIT 1`},
		{ID: "fn-02", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT id, IF(age >= 30, 'senior', 'junior') AS g FROM compat_users ORDER BY id LIMIT 10000`},
		{ID: "fn-03", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT DATE_FORMAT('2024-05-06 07:08:09', '%Y-%m-%d') AS d, CONCAT('a', '-', 'b') AS c LIMIT 1`, Note: "无 FROM：网关本地求值"},
		{ID: "fn-04", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(json_object('a', 1, 'b', 'x') AS STRING) AS j LIMIT 1`, Note: "无 FROM：网关本地求值"},
		{ID: "fn-05", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT DATE_FORMAT('2024-05-06 07:08:09', '%Y-%m-%d') AS d, CONCAT('a', '-', 'b') AS c FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 Doris"},
		{ID: "fn-06", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(json_object('a', 1, 'b', 'x') AS STRING) AS j FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 Doris"},
		{ID: "fn-07", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(1 AS INT) AS i, CAST(1.5 AS DECIMAL(4,1)) AS d LIMIT 1`, Note: "无 FROM：裸 CAST"},
		{ID: "fn-08", Category: "FUNC", Kind: "query", Ordered: true, SQL: `SELECT CAST(1 AS INT) AS i, CAST(1.5 AS DECIMAL(4,1)) AS d FROM compat_users WHERE id = 1 LIMIT 1`, Note: "有 FROM：转发 Doris"},

		// ---------- 库名限定（设计观察） ----------
		{ID: "rw-01", Category: "REWRITE", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  "SELECT id, name FROM `doris`.`compat_users` WHERE id = 1 LIMIT 1",
			Note: "非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异"},
		{ID: "rw-02", Category: "REWRITE", Kind: "query", Ordered: true, ObserveOnly: true,
			SQL:  "SELECT id FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1",
			Note: "跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异"},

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
	// Doris 不支持 DROP TABLE a, b 多表语法
	return []string{
		"DROP TABLE IF EXISTS compat_tmp_drop",
		"DROP TABLE IF EXISTS compat_child",
		"DROP TABLE IF EXISTS compat_empty",
		"DROP TABLE IF EXISTS compat_types",
		"DROP TABLE IF EXISTS compat_orders",
		"DROP TABLE IF EXISTS compat_users",
	}
}
