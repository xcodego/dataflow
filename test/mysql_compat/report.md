# MySQL vs Dataflow SQL 兼容性测试报告

- 生成时间: 2026-12-04T18:48:02+08:00
- 总测试用例数: **122**（常规 **115**；守卫 **5**；改写观察 **2**）
- MySQL 成功/失败: **112** / **10**
- Dataflow 会话模式（`USE` 后执行）成功/失败: **108** / **14**
- Dataflow 一次性模式（`USE name <stmt>`）成功/失败: **107** / **15**
- MySQL vs 会话模式 完全一致/不一致: **114** / **8**（不一致中「设计差异」7 / 「产品缺陷」1）
- MySQL vs 一次性模式 完全一致/不一致: **116** / **6**（不一致中「设计差异」5 / 「产品缺陷」1）
- 会话模式 vs 一次性模式 完全一致/不一致: **120** / **2**（不一致中「设计差异」2 / 「产品缺陷」0）

## 测试说明

- 三轮使用完全相同的 SQL 集；每轮前独立 `DROP TABLE IF EXISTS` 初始化。
- 直连 MySQL 业务库 `test`；Dataflow 逻辑库 `mysql`（后端 mysql/`test`）。
- Dataflow **会话模式**：连接后 `USE mysql`，再执行原始 stmt。
- Dataflow **一次性模式**：会话先 `USE` 到**非** `mysql` 的库（`tidb`），每条语句写成 `USE mysql <stmt>`；执行后校验 `DATABASE()` 仍为非目标库。
- 有确定性 `ORDER BY` 的查询按序比较；无 `ORDER BY` 按多重集合比较。
- 字段类型按 `normalizeType` 规范化后比较（如 `INTEGER`→`INT`）；无 FROM 的 SELECT 也不再按 string/integer/float 粗粒度归类抹平。
- 错误信息（含两端同为 1064）一律比较并报告差异。
- 守卫 / 库名限定等设计约束用例**全部参与对比**；若不一致计入 mismatch，并标记为「设计差异」（非「产品缺陷」）。
- 连接均关闭 TLS；密码仅通过命令行 flag 传入。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |
|---|---:|---:|---:|---:|
| MySQL 直连 | 172.602 | 1.415 | 112 | 10 |
| Dataflow 会话 | 118.562 | 0.972 | 108 | 14 |
| Dataflow 一次性 | 133.694 | 1.096 | 107 | 15 |

## 不一致原因汇总（MySQL vs Dataflow 会话模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 8 |
| 错误码不一致 | 7 |
| 成功/失败不一致 | 6 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 不一致原因汇总（MySQL vs Dataflow 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 6 |
| 错误码不一致 | 5 |
| 成功/失败不一致 | 5 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 不一致原因汇总（Dataflow 会话模式 vs 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误码不一致 | 2 |
| 错误信息不一致 | 2 |
| 成功/失败不一致 | 1 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 主要发现（相对 MySQL，以会话模式为主）

1. **列类型元数据**：本轮涉及字段类型差异的用例 **0** 条。 本轮未再观察到列类型元数据不一致。
2. **LastInsertId**：自增写入相关不一致 **0** 条。 本轮未再观察到 LastInsertId 差异。
3. **事务**：事务控制语句仍被拒绝/不一致的相关检查点 **0/6**。 本轮事务语句表现与 MySQL 对齐。 钉住连接探针：同库 `USE` ok=true；跨库 `USE` ok=false err=1105；同库 `USE name <stmt>` ok=true。
4. **预处理**：预处理相关差异/拒绝 **0/6**。 本轮预处理表现与 MySQL 对齐。
5. **转发守卫**：LIMIT / OFFSET / WHERE 限制为 Dataflow 正常设计；守卫边界若与直连不一致，计入不一致并以「设计差异」标记（见下文汇总与明细）。
   - `guard-01`: mysql_ok=true df_session_ok=false df_err=1105 — 无 LIMIT 的 SELECT
   - `guard-02`: mysql_ok=true df_session_ok=false df_err=1105 — LIMIT 超过 max_query_limit
   - `guard-03`: mysql_ok=true df_session_ok=false df_err=1105 — OFFSET 超过 max_query_offset
   - `guard-04`: mysql_ok=true df_session_ok=false df_err=1105 — 无 WHERE 的 UPDATE
   - `guard-05`: mysql_ok=true df_session_ok=false df_err=1105 — 无 WHERE 的 DELETE
6. **无 FROM 的 SELECT**：本轮无 FROM 表达式结果与 MySQL 一致。 对照带 `FROM` 的同表达式路径，行数据未出现额外分叉。
7. **行数据一致性**：仅字段类型不同、行数据相同 **0**（已计入不一致）；两端都成功但行数据不同 **0**。 常规带 LIMIT/WHERE 的 DDL/DML/SELECT/JOIN/聚合结果与 MySQL 对齐。
8. **双路径 / 库名限定**：非 `USE name <stmt>` 不允许指定库名（设计约束）；相关不一致计入并以「设计差异」标记。 观察用例 2 条： `rw-01` mysql_ok=false session_ok=true/0 once_ok=false/1146; `rw-02` mysql_ok=false session_ok=false/1105 once_ok=false/1049;

**双路径差异**：会话模式与一次性模式有 **2** 条不一致（详见下文「模式间差异明细」）；常见原因是无 `FROM` 的 `SELECT` 在会话模式走网关本地求值，而 `USE name <stmt>` 一律转发后端。

## 守卫边界汇总（设计差异，已计入不一致明细）

| ID | MySQL ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `guard-01` | true/0 | false/1105 | false/1105 | 无 LIMIT 的 SELECT |
| `guard-02` | true/0 | false/1105 | false/1105 | LIMIT 超过 max_query_limit |
| `guard-03` | true/0 | false/1105 | false/1105 | OFFSET 超过 max_query_offset |
| `guard-04` | true/0 | false/1105 | false/1105 | 无 WHERE 的 UPDATE |
| `guard-05` | true/0 | false/1105 | false/1105 | 无 WHERE 的 DELETE |

## 库名限定汇总（设计差异，已计入不一致明细）

| ID | MySQL ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `rw-01` | false/1146 | true/0 | false/1146 | 非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异 |
| `rw-02` | false/1049 | false/1105 | false/1049 | 跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异 |

## Dataflow 会话模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=true err=0 msg="" sql=`BEGIN`
- `probe-use-same`: ok=true err=0 msg="" sql=`USE `mysql``
- `probe-use-rollback1`: ok=true err=0 msg="" sql=`ROLLBACK`
- `probe-use-begin2`: ok=true err=0 msg="" sql=`BEGIN`
- `probe-use-cross`: ok=false err=1105 msg="Cannot change database while a transaction is active on 'mysql'" sql=`USE `tidb``
- `probe-use-rollback2`: ok=true err=0 msg="" sql=`ROLLBACK`
- `probe-use-begin3`: ok=true err=0 msg="" sql=`BEGIN`
- `probe-use-same-stmt`: ok=true err=0 msg="" sql=`USE `mysql` SELECT 1 LIMIT 1`
- `probe-use-rollback3`: ok=true err=0 msg="" sql=`ROLLBACK`

## Dataflow 一次性模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=true err=0 msg="" sql=`USE `mysql` BEGIN`
- `probe-use-same`: ok=false err=1064 msg="You have an error in your SQL syntax near 'USE'" sql=`USE `mysql` USE `mysql``
- `probe-use-rollback1`: ok=true err=0 msg="" sql=`USE `mysql` ROLLBACK`
- `probe-use-begin2`: ok=true err=0 msg="" sql=`USE `mysql` BEGIN`
- `probe-use-cross`: ok=false err=1064 msg="You have an error in your SQL syntax near 'USE'" sql=`USE `mysql` USE `tidb``
- `probe-use-rollback2`: ok=true err=0 msg="" sql=`USE `mysql` ROLLBACK`
- `probe-use-begin3`: ok=true err=0 msg="" sql=`USE `mysql` BEGIN`
- `probe-use-same-stmt`: ok=true err=0 msg="" sql=`USE `mysql` SELECT 1 LIMIT 1`
- `probe-use-rollback3`: ok=true err=0 msg="" sql=`USE `mysql` ROLLBACK`

## 分类统计（MySQL vs 会话模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 21 | 21 | 0 |
| DML | 16 | 16 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 8 | 0 |
| TX | 13 | 13 | 0 |
| PREPARE | 6 | 6 | 0 |
| ERROR | 14 | 13 | 1 |
| FUNC | 8 | 8 | 0 |
| REWRITE | 2 | 0 | 2 |
| GUARD | 5 | 0 | 5 |

## 分类统计（MySQL vs 一次性模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 21 | 21 | 0 |
| DML | 16 | 16 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 8 | 0 |
| TX | 13 | 13 | 0 |
| PREPARE | 6 | 6 | 0 |
| ERROR | 14 | 13 | 1 |
| FUNC | 8 | 8 | 0 |
| REWRITE | 2 | 2 | 0 |
| GUARD | 5 | 0 | 5 |

## 分类统计（会话 vs 一次性）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 21 | 21 | 0 |
| DML | 16 | 16 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 8 | 0 |
| TX | 13 | 13 | 0 |
| PREPARE | 6 | 6 | 0 |
| ERROR | 14 | 14 | 0 |
| FUNC | 8 | 8 | 0 |
| REWRITE | 2 | 0 | 2 |
| GUARD | 5 | 5 | 0 |

## 用例覆盖说明

本套用例按分类覆盖的能力如下（不含 database 级管理语句）。

### 覆盖能力总览

**DDL / 元数据**（`DDL`）

- CREATE TABLE / CREATE TABLE IF NOT EXISTS
- CREATE INDEX / CREATE UNIQUE INDEX / DROP INDEX
- ALTER TABLE：ADD/MODIFY/DROP COLUMN、ADD INDEX
- TRUNCATE TABLE、DROP TABLE
- SHOW TABLES、DESCRIBE、SHOW INDEX

**DML**（`DML`）

- INSERT 多行 / 含 JSON / CAST AS JSON
- UPDATE / DELETE（均带 WHERE）
- REPLACE INTO、INSERT ... ON DUPLICATE KEY UPDATE
- INSERT ... SELECT
- 子查询 DELETE（NOT IN SELECT）

**SELECT**（`SELECT`）

- WHERE：比较、LIKE、IS NULL、BETWEEN、IN
- ORDER BY / LIMIT / OFFSET / DISTINCT
- 无 FROM 字面量 SELECT、标量子查询
- 投影含 CAST(JSON AS CHAR) 等

**聚合**（`AGG`）

- COUNT / SUM / AVG / MIN / MAX
- GROUP BY、HAVING、ROUND(AVG(...))

**JOIN / 子查询**（`JOIN`）

- INNER / LEFT / RIGHT JOIN
- IN (子查询)、相关子查询（SELECT 列表中的标量子查询）

**数据类型**（`TYPE`）

- 整数族、FLOAT/DOUBLE、DECIMAL
- CHAR/VARCHAR/TEXT/BLOB、JSON、DATE/DATETIME/TIMESTAMP、BOOLEAN、NULL
- JSON_EXTRACT；无 FROM 与有 FROM 的 CAST 对照

**事务**（`TX`）

- BEGIN / START TRANSACTION / COMMIT / ROLLBACK
- 回滚后余额与行数可见性

**预处理**（`PREPARE`）

- Prepare + Query（单/多参数）
- Prepare + Exec（UPDATE / INSERT）
- Prepare + DATE_FORMAT 绑定

**边界 / 异常**（`ERROR`）

- 唯一键冲突、NOT NULL、重复列、语法错误
- 不存在的表/列、类型错误、空结果集、0 行 DML
- Dataflow 允许范围内的 LIMIT / WHERE 边界成功路径

**函数 / 表达式**（`FUNC`）

- UPPER / LENGTH / COALESCE / IF / CONCAT
- DATE_FORMAT / JSON_OBJECT / CAST
- 无 FROM（网关本地求值）与有 FROM（转发 MySQL）对照

**库名限定（设计差异）**（`REWRITE`）

- 非 USE name <stmt> 不允许指定库名（设计约束；不一致计入并标记为设计差异）
- 跨逻辑库名限定的拒绝现象记录

**转发守卫边界（设计差异）**（`GUARD`）

- 无 LIMIT 的 SELECT
- 超大 LIMIT / OFFSET
- 无 WHERE 的 UPDATE / DELETE

### 用例清单

| ID | 分类 | 说明 |
|---|---|---|
| `ddl-01` | DDL | CREATE TABLE compat_users ( id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(64) NOT NULL, age ... |
| `ddl-02` | DDL | CREATE TABLE compat_orders ( id BIGINT PRIMARY KEY AUTO_INCREMENT, user_id BIGINT NOT NULL, amoun... |
| `ddl-03` | DDL | CREATE TABLE compat_types ( id INT PRIMARY KEY, c_tiny TINYINT, c_small SMALLINT, c_int INT, c_bi... |
| `ddl-04` | DDL | CREATE TABLE IF NOT EXISTS compat_users ( id BIGINT PRIMARY KEY ) |
| `ddl-05` | DDL | CREATE INDEX idx_users_name ON compat_users (name) |
| `ddl-06` | DDL | CREATE UNIQUE INDEX uk_users_name_age ON compat_users (name, age) |
| `ddl-07` | DDL | ALTER TABLE compat_users ADD COLUMN email VARCHAR(128) NULL AFTER name |
| `ddl-08` | DDL | ALTER TABLE compat_users MODIFY COLUMN age INT NOT NULL DEFAULT 18 |
| `ddl-09` | DDL | ALTER TABLE compat_users ADD INDEX idx_users_active (active) |
| `ddl-10` | DDL | DROP INDEX idx_users_active ON compat_users |
| `ddl-11` | DDL | CREATE TABLE compat_empty (id INT PRIMARY KEY, v VARCHAR(10)) |
| `ddl-12` | DDL | CREATE TABLE compat_child ( id INT PRIMARY KEY, user_id BIGINT NOT NULL, tag VARCHAR(32) ) |
| `dml-01` | DML | INSERT INTO compat_users (name, age, balance, profile, note) VALUES ('alice', 20, 100.5000, '{"ro... |
| `dml-02` | DML | INSERT INTO compat_users (name, email, age, balance, profile) VALUES ('dave', 'dave@example.com',... |
| `dml-03` | DML | INSERT INTO compat_orders (user_id, amount, status, meta) VALUES (1, 19.99, 'paid', '{"sku":"A1"}... |
| `dml-04` | DML | INSERT INTO compat_types VALUES (1, 1, 2, 3, 4, 1.5, 2.5, 12.345, 'abcd', 'hello', 'text-val', X'... |
| `dml-05` | DML | INSERT INTO compat_child (id, user_id, tag) VALUES (1,1,'x'),(2,1,'y'),(3,2,'z'),(4,99,'orphan') |
| `dml-06` | DML | UPDATE compat_users SET balance = balance + 10.0000, updated_at = '2025-06-01 12:00:00' WHERE nam... |
| `dml-07` | DML | UPDATE compat_orders SET status = 'shipped' WHERE id = 2 |
| `dml-08` | DML | UPDATE compat_users SET note = NULL WHERE name = 'carol' |
| `dml-09` | DML | DELETE FROM compat_orders WHERE status = 'cancelled' |
| `dml-10` | DML | REPLACE INTO compat_users (id, name, age, balance) VALUES (2, 'bob', 31, 210.0000) |
| `dml-11` | DML | INSERT INTO compat_users (id, name, age, balance) VALUES (3, 'carol', 26, 60.0000) ON DUPLICATE K... |
| `dml-12` | DML | INSERT INTO compat_empty (id, v) VALUES (1, 'a') |
| `dml-13` | DML | DELETE FROM compat_empty WHERE id = 1 |
| `dml-14` | DML | INSERT INTO compat_orders (user_id, amount, status) SELECT id, 1.00, 'new' FROM compat_users WHER... |
| `dml-15` | DML | UPDATE compat_orders SET amount = amount * 2 WHERE status = 'new' |
| `dml-16` | DML | DELETE FROM compat_child WHERE user_id NOT IN (SELECT id FROM compat_users) |
| `sel-01` | SELECT | SELECT id, name, age, balance FROM compat_users ORDER BY id LIMIT 10000 |
| `sel-02` | SELECT | SELECT id, name FROM compat_users WHERE age >= 30 ORDER BY id LIMIT 10000 |
| `sel-03` | SELECT | SELECT DISTINCT status FROM compat_orders ORDER BY status LIMIT 10000 |
| `sel-04` | SELECT | SELECT id, amount FROM compat_orders ORDER BY amount DESC, id ASC LIMIT 3 |
| `sel-05` | SELECT | SELECT id, name FROM compat_users WHERE name LIKE 'a%' ORDER BY id LIMIT 10000 |
| `sel-06` | SELECT | SELECT id, name, note FROM compat_users WHERE note IS NULL ORDER BY id LIMIT 10000 |
| `sel-07` | SELECT | SELECT id, name FROM compat_users WHERE age BETWEEN 20 AND 30 ORDER BY id LIMIT 10000 |
| `sel-08` | SELECT | SELECT id, name FROM compat_users WHERE id IN (1,3,4) ORDER BY id LIMIT 10000 |
| `sel-09` | SELECT | SELECT id, name FROM compat_users WHERE active = 1 ORDER BY id LIMIT 10000 |
| `sel-10` | SELECT | SELECT 1 AS a, 'x' AS b, NULL AS c, 1.23 AS d LIMIT 1 |
| `sel-11` | SELECT | SELECT COUNT(*) AS cnt FROM compat_users LIMIT 1 |
| `sel-12` | SELECT | SELECT id, name FROM compat_users ORDER BY id LIMIT 2 OFFSET 1 |
| `sel-13` | SELECT | SELECT id, name, age, balance, CAST(profile AS CHAR) AS profile, note FROM compat_users ORDER BY ... |
| `sel-14` | SELECT | SELECT id, user_id, amount, status, CAST(meta AS CHAR) AS meta FROM compat_orders ORDER BY id LIM... |
| `sel-15` | SELECT | SELECT COUNT(*) AS users, (SELECT COUNT(*) FROM compat_orders) AS orders FROM compat_users LIMIT 1 |
| `sel-16` | SELECT | SELECT id, amount, status FROM compat_orders WHERE status = 'new' ORDER BY id LIMIT 10000 |
| `sel-17` | SELECT | SELECT id, user_id FROM compat_child ORDER BY id LIMIT 10000 |
| `sel-18` | SELECT | 无 ORDER BY：多重集合比较 |
| `sel-19` | SELECT | 无 ORDER BY：多重集合比较 |
| `agg-01` | AGG | SELECT COUNT(*) AS c, SUM(balance) AS s, AVG(age) AS a, MIN(age) AS mn, MAX(age) AS mx FROM compa... |
| `agg-02` | AGG | SELECT user_id, COUNT(*) AS cnt, SUM(amount) AS total FROM compat_orders GROUP BY user_id ORDER B... |
| `agg-03` | AGG | SELECT user_id, COUNT(*) AS cnt FROM compat_orders GROUP BY user_id HAVING COUNT(*) > 1 ORDER BY ... |
| `agg-04` | AGG | SELECT status, ROUND(AVG(amount), 2) AS avg_amt FROM compat_orders GROUP BY status ORDER BY statu... |
| `join-01` | JOIN | SELECT u.id, u.name, o.id AS oid, o.amount FROM compat_users u INNER JOIN compat_orders o ON u.id... |
| `join-02` | JOIN | SELECT u.id, u.name, o.id AS oid FROM compat_users u LEFT JOIN compat_orders o ON u.id = o.user_i... |
| `join-03` | JOIN | SELECT o.id, o.user_id, u.name FROM compat_orders o RIGHT JOIN compat_users u ON u.id = o.user_id... |
| `join-04` | JOIN | SELECT id, name FROM compat_users WHERE id IN (SELECT user_id FROM compat_orders WHERE amount > 1... |
| `join-05` | JOIN | SELECT u.id, u.name, (SELECT COUNT(*) FROM compat_orders o WHERE o.user_id = u.id) AS order_cnt F... |
| `join-06` | JOIN | SELECT c.id, c.tag, u.name FROM compat_child c LEFT JOIN compat_users u ON c.user_id = u.id ORDER... |
| `type-01` | TYPE | SELECT id, c_tiny, c_small, c_int, c_big, c_float, c_double, c_dec FROM compat_types ORDER BY id ... |
| `type-02` | TYPE | SELECT id, c_char, c_varchar, c_text, HEX(c_blob) AS blob_hex FROM compat_types ORDER BY id LIMIT... |
| `type-03` | TYPE | SELECT id, CAST(c_json AS CHAR) AS j, c_date, c_datetime, c_timestamp, c_bool, c_null_int FROM co... |
| `type-04` | TYPE | SELECT id, JSON_EXTRACT(profile, '$.role') AS role FROM compat_users WHERE profile IS NOT NULL OR... |
| `type-05` | TYPE | SELECT id, balance FROM compat_users WHERE balance = 110.5000 ORDER BY id LIMIT 10000 |
| `type-06` | TYPE | SELECT id, name FROM compat_users WHERE profile IS NULL ORDER BY id LIMIT 10000 |
| `type-07` | TYPE | 无 FROM：由 Dataflow 网关本地求值 |
| `type-08` | TYPE | 有 FROM：转发 MySQL |
| `tx-01` | TX | BEGIN |
| `tx-02` | TX | UPDATE compat_users SET balance = balance + 1 WHERE id = 1 |
| `tx-03` | TX | SELECT balance FROM compat_users WHERE id = 1 LIMIT 1 |
| `tx-04` | TX | ROLLBACK |
| `tx-05` | TX | SELECT balance FROM compat_users WHERE id = 1 LIMIT 1 |
| `tx-06` | TX | START TRANSACTION |
| `tx-07` | TX | UPDATE compat_users SET age = age + 1 WHERE id = 4 |
| `tx-08` | TX | COMMIT |
| `tx-09` | TX | SELECT id, age FROM compat_users WHERE id = 4 LIMIT 1 |
| `tx-10` | TX | BEGIN |
| `tx-11` | TX | INSERT INTO compat_empty (id, v) VALUES (10, 'tx') |
| `tx-12` | TX | ROLLBACK |
| `tx-13` | TX | SELECT COUNT(*) AS c FROM compat_empty LIMIT 1 |
| `prep-01` | PREPARE | SELECT id, name FROM compat_users WHERE id = ? LIMIT 1 |
| `prep-02` | PREPARE | SELECT id, name, age FROM compat_users WHERE name = ? AND age > ? LIMIT 1 |
| `prep-03` | PREPARE | UPDATE compat_users SET note = ? WHERE id = ? |
| `prep-04` | PREPARE | SELECT note FROM compat_users WHERE id = ? LIMIT 1 |
| `prep-05` | PREPARE | INSERT INTO compat_empty (id, v) VALUES (?, ?) |
| `prep-06` | PREPARE | Prepare + DATE_FORMAT 绑定 |
| `err-01` | ERROR | unique key (name,age) conflict |
| `err-02` | ERROR | SELECT * FROM compat_no_such_table LIMIT 1 |
| `err-03` | ERROR | UPDATE compat_users SET no_such_col = 1 WHERE id = 1 |
| `err-04` | ERROR | SELEC id FROM compat_users LIMIT 1 |
| `err-05` | ERROR | INSERT INTO compat_types (id, c_dec) VALUES (10, 'not-a-decimal') |
| `err-06` | ERROR | 0 rows affected ok |
| `err-07` | ERROR | SELECT id FROM compat_users WHERE 1 = 0 ORDER BY id LIMIT 10000 |
| `err-08` | ERROR | NOT NULL violation |
| `err-09` | ERROR | duplicate column |
| `err-10` | ERROR | DROP TABLE compat_no_such_table |
| `err-11` | ERROR | LIMIT=max_query_limit 边界成功 |
| `err-12` | ERROR | 带 WHERE 的幂等 UPDATE |
| `err-13` | ERROR | 带 WHERE 的 0 行 DELETE |
| `err-14` | ERROR | LIMIT/OFFSET 在允许范围内 |
| `ddl-13` | DDL | ALTER TABLE compat_child DROP COLUMN tag |
| `ddl-14` | DDL | ALTER TABLE compat_child ADD COLUMN tag VARCHAR(32) NULL |
| `ddl-15` | DDL | SHOW TABLES LIKE 'compat_%' |
| `ddl-16` | DDL | DESCRIBE compat_users |
| `ddl-17` | DDL | SHOW INDEX FROM compat_users |
| `ddl-18` | DDL | TRUNCATE TABLE compat_empty |
| `ddl-19` | DDL | CREATE TABLE compat_tmp_drop (id INT PRIMARY KEY, v VARCHAR(8)) |
| `ddl-20` | DDL | DROP TABLE compat_tmp_drop |
| `ddl-21` | DDL | SHOW TABLES LIKE 'compat_tmp_drop' |
| `fn-01` | FUNC | SELECT UPPER(name) AS n, LENGTH(name) AS l, COALESCE(note, 'none') AS note FROM compat_users WHER... |
| `fn-02` | FUNC | SELECT id, IF(age >= 30, 'senior', 'junior') AS g FROM compat_users ORDER BY id LIMIT 10000 |
| `fn-03` | FUNC | 无 FROM：网关本地求值 |
| `fn-04` | FUNC | 无 FROM：网关本地求值 |
| `fn-05` | FUNC | 有 FROM：转发 MySQL |
| `fn-06` | FUNC | 有 FROM：转发 MySQL |
| `fn-07` | FUNC | 无 FROM：裸 CAST |
| `fn-08` | FUNC | 有 FROM：转发 MySQL |
| `rw-01` | REWRITE | 非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异 |
| `rw-02` | REWRITE | 跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异 |
| `guard-01` | GUARD | 无 LIMIT 的 SELECT |
| `guard-02` | GUARD | LIMIT 超过 max_query_limit |
| `guard-03` | GUARD | OFFSET 超过 max_query_offset |
| `guard-04` | GUARD | 无 WHERE 的 UPDATE |
| `guard-05` | GUARD | 无 WHERE 的 DELETE |

## ⚠️ MySQL vs Dataflow 会话模式 — 不一致明细

### ❌ [1] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误信息不一致: mysql="You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'SELEC id FROM compat_users LIMIT 1' at line 1" dataflow_session="You have an error in your SQL syntax near 'SELEC'"

**MySQL 执行结果**

```
ok=false duration_ms=0.428
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'SELEC id FROM compat_users LIMIT 1' at line 1
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.143
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

### ❌ [2] 【设计】`rw-01` (REWRITE)

**原始 SQL**

```sql
SELECT id, name FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 成功/失败不一致: mysql_ok=false dataflow_session_ok=true
- 错误码不一致: mysql=1146 dataflow_session=0
- 错误信息不一致: mysql="Table 'mysql.compat_users' doesn't exist" dataflow_session=""

**MySQL 执行结果**

```
ok=false duration_ms=0.223
error_number=1146 sql_state=42S02
error_message=Table 'mysql.compat_users' doesn't exist
```

**Dataflow 会话 执行结果**

```
ok=true duration_ms=0.299
rows_affected=0 last_insert_id=0
columns=[id name]
types=[BIGINT VARCHAR]
rows(1)=[1, alice]
```

---

### ❌ [3] 【设计】`rw-02` (REWRITE)

**原始 SQL**

```sql
SELECT id FROM `tidb`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 错误码不一致: mysql=1049 dataflow_session=1105
- 错误信息不一致: mysql="Unknown database 'tidb'" dataflow_session="cross-database statement is not supported: 'tidb' is not the current database 'mysql'"

**MySQL 执行结果**

```
ok=false duration_ms=0.196
error_number=1049 sql_state=42000
error_message=Unknown database 'tidb'
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.052
error_number=1105 sql_state=HY000
error_message=cross-database statement is not supported: 'tidb' is not the current database 'mysql'
```

---

### ❌ [4] 【设计】`guard-01` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_session_ok=false
- 错误码不一致: mysql=0 dataflow_session=1105
- 错误信息不一致: mysql="" dataflow_session="SELECT must have a LIMIT clause, limit is at most 10000"

**MySQL 执行结果**

```
ok=true duration_ms=0.220
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[1], [2], [3], [4]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.059
error_number=1105 sql_state=HY000
error_message=SELECT must have a LIMIT clause, limit is at most 10000
```

---

### ❌ [5] 【设计】`guard-02` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 10001
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_session_ok=false
- 错误码不一致: mysql=0 dataflow_session=1105
- 错误信息不一致: mysql="" dataflow_session="LIMIT 10001 exceeds the maximum allowed 10000"

**MySQL 执行结果**

```
ok=true duration_ms=0.172
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[1], [2], [3], [4]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.067
error_number=1105 sql_state=HY000
error_message=LIMIT 10001 exceeds the maximum allowed 10000
```

---

### ❌ [6] 【设计】`guard-03` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 1000001
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_session_ok=false
- 错误码不一致: mysql=0 dataflow_session=1105
- 错误信息不一致: mysql="" dataflow_session="OFFSET 1000001 exceeds the maximum allowed 1000000"

**MySQL 执行结果**

```
ok=true duration_ms=0.157
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(0)=[]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.058
error_number=1105 sql_state=HY000
error_message=OFFSET 1000001 exceeds the maximum allowed 1000000
```

---

### ❌ [7] 【设计】`guard-04` (GUARD)

**原始 SQL**

```sql
UPDATE compat_users SET age = age
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_session_ok=false
- 错误码不一致: mysql=0 dataflow_session=1105
- 错误信息不一致: mysql="" dataflow_session="UPDATE must have a WHERE clause"

**MySQL 执行结果**

```
ok=true duration_ms=0.228
rows_affected=0 last_insert_id=0
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.060
error_number=1105 sql_state=HY000
error_message=UPDATE must have a WHERE clause
```

---

### ❌ [8] 【设计】`guard-05` (GUARD)

**原始 SQL**

```sql
DELETE FROM compat_empty
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_session_ok=false
- 错误码不一致: mysql=0 dataflow_session=1105
- 错误信息不一致: mysql="" dataflow_session="DELETE must have a WHERE clause"

**MySQL 执行结果**

```
ok=true duration_ms=0.344
rows_affected=0 last_insert_id=0
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.061
error_number=1105 sql_state=HY000
error_message=DELETE must have a WHERE clause
```

---

## ⚠️ MySQL vs Dataflow 一次性模式 — 不一致明细

### ❌ [1] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误信息不一致: mysql="You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'SELEC id FROM compat_users LIMIT 1' at line 1" dataflow_once="You have an error in your SQL syntax near 'SELEC'"

**MySQL 执行结果**

```
ok=false duration_ms=0.428
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'SELEC id FROM compat_users LIMIT 1' at line 1
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.036
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

### ❌ [2] 【设计】`guard-01` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_once_ok=false
- 错误码不一致: mysql=0 dataflow_once=1105
- 错误信息不一致: mysql="" dataflow_once="SELECT must have a LIMIT clause, limit is at most 10000"

**MySQL 执行结果**

```
ok=true duration_ms=0.220
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[1], [2], [3], [4]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.079
error_number=1105 sql_state=HY000
error_message=SELECT must have a LIMIT clause, limit is at most 10000
```

---

### ❌ [3] 【设计】`guard-02` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 10001
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_once_ok=false
- 错误码不一致: mysql=0 dataflow_once=1105
- 错误信息不一致: mysql="" dataflow_once="LIMIT 10001 exceeds the maximum allowed 10000"

**MySQL 执行结果**

```
ok=true duration_ms=0.172
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[1], [2], [3], [4]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.084
error_number=1105 sql_state=HY000
error_message=LIMIT 10001 exceeds the maximum allowed 10000
```

---

### ❌ [4] 【设计】`guard-03` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 1000001
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_once_ok=false
- 错误码不一致: mysql=0 dataflow_once=1105
- 错误信息不一致: mysql="" dataflow_once="OFFSET 1000001 exceeds the maximum allowed 1000000"

**MySQL 执行结果**

```
ok=true duration_ms=0.157
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(0)=[]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.064
error_number=1105 sql_state=HY000
error_message=OFFSET 1000001 exceeds the maximum allowed 1000000
```

---

### ❌ [5] 【设计】`guard-04` (GUARD)

**原始 SQL**

```sql
UPDATE compat_users SET age = age
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_once_ok=false
- 错误码不一致: mysql=0 dataflow_once=1105
- 错误信息不一致: mysql="" dataflow_once="UPDATE must have a WHERE clause"

**MySQL 执行结果**

```
ok=true duration_ms=0.228
rows_affected=0 last_insert_id=0
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.070
error_number=1105 sql_state=HY000
error_message=UPDATE must have a WHERE clause
```

---

### ❌ [6] 【设计】`guard-05` (GUARD)

**原始 SQL**

```sql
DELETE FROM compat_empty
```

**具体差异**

- 成功/失败不一致: mysql_ok=true dataflow_once_ok=false
- 错误码不一致: mysql=0 dataflow_once=1105
- 错误信息不一致: mysql="" dataflow_once="DELETE must have a WHERE clause"

**MySQL 执行结果**

```
ok=true duration_ms=0.344
rows_affected=0 last_insert_id=0
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.057
error_number=1105 sql_state=HY000
error_message=DELETE must have a WHERE clause
```

---

## ⚠️ Dataflow 会话 vs 一次性 — 模式间差异明细

### ❌ [1] 【设计】`rw-01` (REWRITE)

**原始 SQL**

```sql
SELECT id, name FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 成功/失败不一致: dataflow_session_ok=true dataflow_once_ok=false
- 错误码不一致: dataflow_session=0 dataflow_once=1146
- 错误信息不一致: dataflow_session="" dataflow_once="Table 'mysql.compat_users' doesn't exist"

**会话模式 执行结果**

```
ok=true duration_ms=0.299
rows_affected=0 last_insert_id=0
columns=[id name]
types=[BIGINT VARCHAR]
rows(1)=[1, alice]
```

**一次性模式 执行结果**

```
ok=false duration_ms=0.465
error_number=1146 sql_state=42S02
error_message=Table 'mysql.compat_users' doesn't exist
```

---

### ❌ [2] 【设计】`rw-02` (REWRITE)

**原始 SQL**

```sql
SELECT id FROM `tidb`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 错误码不一致: dataflow_session=1105 dataflow_once=1049
- 错误信息不一致: dataflow_session="cross-database statement is not supported: 'tidb' is not the current database 'mysql'" dataflow_once="Unknown database 'tidb'"

**会话模式 执行结果**

```
ok=false duration_ms=0.052
error_number=1105 sql_state=HY000
error_message=cross-database statement is not supported: 'tidb' is not the current database 'mysql'
```

**一次性模式 执行结果**

```
ok=false duration_ms=0.528
error_number=1049 sql_state=42000
error_message=Unknown database 'tidb'
```

---

