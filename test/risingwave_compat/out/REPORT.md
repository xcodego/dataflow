# RisingWave vs Dataflow SQL 兼容性测试报告

- 生成时间: 2026-12-04T14:09:41+08:00
- 总测试用例数: **104**（主对比 **88**；守卫 **5**；改写观察 **11**）
- RisingWave 成功/失败: **95** / **9**
- Dataflow 会话模式（`USE` 后执行）成功/失败: **85** / **19**
- Dataflow 一次性模式（`USE name <stmt>`）成功/失败: **85** / **19**
- RisingWave vs 会话模式（主对比）完全一致/不一致: **84** / **4**
- RisingWave vs 一次性模式（主对比）完全一致/不一致: **84** / **4**
- 会话模式 vs 一次性模式（主对比）完全一致/不一致: **88** / **0**

## 测试说明

- 三轮使用完全相同的 SQL 集；每轮前独立 `DROP TABLE IF EXISTS` 初始化。
- 直连 RisingWave 库 `dev`（PostgreSQL 协议）；Dataflow 逻辑库 `rw`（`type=risingwave`）。
- Dataflow **会话模式**：连接后 `USE rw`，再执行原始 stmt（PostgreSQL 方言原样转发）。
- Dataflow **一次性模式**：会话先 `USE` 到**非** `rw` 的库（默认 `mysql`），每条语句写成 `USE rw <stmt>`；执行后校验 `DATABASE()` 仍为非目标库。
- 有确定性 `ORDER BY` 的查询按序比较；无 `ORDER BY` 按多重集合比较。
- 无 `FROM` 的 SELECT：字段类型按 string / integer / float 归类比较（`VARCHAR`/`TEXT`/`LONGTEXT` 等同；`INT`/`BIGINT` 等同；`FLOAT`/`DOUBLE`/`DECIMAL` 等同；跨类如 string vs integer 仍算不一致）。
- 非 `USE name <stmt>` 的语句不允许指定库名：属设计约束，库名限定用例仅记现象、不计入缺陷。
- 主对比用例均在 Dataflow 允许范围内；守卫边界单独记现象，不计入产品缺陷。
- 两端同为语法错误（1064）时不比较错误文案。
- 连接均关闭 TLS；密码仅通过命令行 flag 传入。
- 写成功后脚手架短暂等待 RisingWave barrier；`FLUSH` 另作观察用例。
- RisingWave 远端错误经 Dataflow 错误号统一为 1105（保留 SQLSTATE）；直连无 MySQL errno，对比时按 SQLSTATE 兼容。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |
|---|---:|---:|---:|---:|
| RisingWave 直连 | 2405.300 | 23.128 | 95 | 9 |
| Dataflow 会话 | 2734.433 | 26.293 | 85 | 19 |
| Dataflow 一次性 | 2791.947 | 26.846 | 85 | 19 |

## 不一致原因汇总（RisingWave vs Dataflow 会话模式（主对比））

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 2 |
| 结果集不一致 | 2 |
| 成功/失败不一致 | 1 |
| 错误码不一致 | 1 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **2**

## 不一致原因汇总（RisingWave vs Dataflow 一次性模式（主对比））

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 2 |
| 结果集不一致 | 2 |
| 错误码不一致 | 1 |
| 成功/失败不一致 | 1 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **2**

## 不一致原因汇总（Dataflow 会话模式 vs 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| （无） | 0 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 主要发现（相对 RisingWave，以会话模式为主）

1. **列类型元数据**：本轮涉及字段类型差异的用例 **0** 条。 本轮未再观察到列类型元数据不一致。
2. **LastInsertId**：自增写入相关不一致 **0** 条。 本轮未再观察到 LastInsertId 差异。
3. **事务**：事务控制语句仍被拒绝/不一致的相关检查点 **0/6**。 本轮事务语句表现与 RisingWave 直连对齐（若经 Dataflow 仍应设计性拒绝）。 钉住连接探针：同库 `USE` ok=false；跨库 `USE` ok=false err=0；同库 `USE name <stmt>` ok=false。
4. **预处理**：预处理相关差异/拒绝 **0/6**。 本轮预处理表现与 RisingWave 直连对齐。
5. **转发守卫**：LIMIT / OFFSET / WHERE 限制为 Dataflow 正常设计；守卫边界用例见下文「守卫边界现象」，不计入主对比缺陷。
   - `guard-01`: rw_ok=true df_session_ok=false df_err=1105 — 无 LIMIT 的 SELECT
   - `guard-02`: rw_ok=true df_session_ok=false df_err=1105 — LIMIT 超过 max_query_limit
   - `guard-03`: rw_ok=true df_session_ok=false df_err=1105 — OFFSET 超过 max_query_offset
   - `guard-04`: rw_ok=true df_session_ok=false df_err=1105 — 无 WHERE 的 UPDATE
   - `guard-05`: rw_ok=true df_session_ok=false df_err=1105 — 无 WHERE 的 DELETE
6. **无 FROM 的 SELECT**：仍不一致的无 FROM 用例 [type-07]（网关本地求值路径）。
7. **行数据一致性**：仅字段类型不同、行数据相同 **0**；两端都成功但行数据不同 **2**。
8. **双路径 / 库名限定**：非 `USE name <stmt>` 不允许指定库名（设计约束，不计入缺陷）。 观察用例 11 条： `tx-01` rw_ok=true session_ok=false/1064 once_ok=false/1064; `tx-02` rw_ok=true session_ok=true/0 once_ok=true/0; `tx-03` rw_ok=true session_ok=true/0 once_ok=true/0; `tx-04` rw_ok=true session_ok=false/1064 once_ok=false/1064; `tx-05` rw_ok=true session_ok=true/0 once_ok=true/0; `tx-06` rw_ok=true session_ok=false/1064 once_ok=false/1064; `ddl-11` rw_ok=true session_ok=true/0 once_ok=true/0; `ddl-15` rw_ok=true session_ok=true/0 once_ok=true/0; `rw-01` rw_ok=false session_ok=false/1105 once_ok=false/1105; `rw-02` rw_ok=false session_ok=false/1105 once_ok=false/1105; `flush-01` rw_ok=true session_ok=false/1064 once_ok=false/1064;

**双路径一致性**：会话模式与 `USE name <stmt>` 一次性模式本轮结果完全一致。

## 守卫边界现象（设计限制，不计入缺陷）

| ID | RisingWave ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `guard-01` | true/0 | false/1105 | false/1105 | 无 LIMIT 的 SELECT |
| `guard-02` | true/0 | false/1105 | false/1105 | LIMIT 超过 max_query_limit |
| `guard-03` | true/0 | false/1105 | false/1105 | OFFSET 超过 max_query_offset |
| `guard-04` | true/0 | false/1105 | false/1105 | 无 WHERE 的 UPDATE |
| `guard-05` | true/0 | false/1105 | false/1105 | 无 WHERE 的 DELETE |

## 库名限定现象（非 USE name <stmt> 不允许指定库名，设计约束）

| ID | RisingWave ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `tx-01` | true/0 | false/1064 | false/1064 | risingwave 经 Dataflow 设计返回 1064 |
| `tx-02` | true/0 | true/0 | true/0 |  |
| `tx-03` | true/0 | true/0 | true/0 |  |
| `tx-04` | true/0 | false/1064 | false/1064 |  |
| `tx-05` | true/0 | true/0 | true/0 |  |
| `tx-06` | true/0 | false/1064 | false/1064 | 无匹配 BEGIN 时直连也可能失败 |
| `ddl-11` | true/0 | true/0 | true/0 | 直连列名 Name；Dataflow 网关为 Tables_in_rw（设计差异） |
| `ddl-15` | true/0 | true/0 | true/0 | DROP 后列表；列名设计差异见 ddl-11 |
| `rw-01` | false/0 | false/1105 | false/1105 | 非 USE name <stmt> 带库名限定：设计上不允许，记现象不计入缺陷 |
| `rw-02` | false/0 | false/1105 | false/1105 | 跨逻辑库名限定：设计上不允许/应拒绝，记现象不计入缺陷 |
| `flush-01` | true/0 | false/1064 | false/1064 | Dataflow 设计上 1064；直连 RisingWave 成功 |

## Dataflow 会话模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=false err=1064 msg="You have an error in your SQL syntax near 'BEGIN'" sql=`BEGIN`

## Dataflow 一次性模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=false err=1064 msg="You have an error in your SQL syntax near 'BEGIN'" sql=`USE `rw` BEGIN`

## 分类统计（RisingWave vs 会话模式，主对比）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 13 | 13 | 0 |
| DML | 14 | 14 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 5 | 3 |
| PREPARE | 5 | 5 | 0 |
| ERROR | 13 | 12 | 1 |
| FUNC | 6 | 6 | 0 |

## 分类统计（RisingWave vs 一次性模式，主对比）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 13 | 13 | 0 |
| DML | 14 | 14 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 5 | 3 |
| PREPARE | 5 | 5 | 0 |
| ERROR | 13 | 12 | 1 |
| FUNC | 6 | 6 | 0 |

## 分类统计（会话 vs 一次性，主对比）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 13 | 13 | 0 |
| DML | 14 | 14 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 8 | 0 |
| PREPARE | 5 | 5 | 0 |
| ERROR | 13 | 13 | 0 |
| FUNC | 6 | 6 | 0 |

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

- INSERT 多行 / 含 JSONB
- UPDATE / DELETE（均带 WHERE）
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

- 整数族、REAL/DOUBLE PRECISION、DECIMAL
- VARCHAR/TEXT/BYTEA、JSONB、DATE/TIMESTAMP、BOOLEAN、NULL
- JSONB ->>；无 FROM 与有 FROM 的 CAST 对照

**事务（设计观察）**（`TX`）

- BEGIN / COMMIT / ROLLBACK（Dataflow 对 risingwave 设计返回 1064）

**FLUSH（设计观察）**（`FLUSH`）

- RisingWave FLUSH；Dataflow 关键字白名单不含 FLUSH

**预处理**（`PREPARE`）

- Prepare + Query（单/多参数）
- Prepare + Exec（UPDATE / INSERT）
- Prepare + DATE_FORMAT 绑定

**边界 / 异常**（`ERROR`）

- 唯一键冲突、NOT NULL、重复列、语法错误
- 不存在的表/列、类型错误、空结果集、0 行 DML
- Dataflow 允许范围内的 LIMIT / WHERE 边界成功路径

**函数 / 表达式**（`FUNC`）

- UPPER / LENGTH / COALESCE / CASE / CONCAT
- CAST；无 FROM 与有 FROM 对照

**库名限定（设计观察）**（`REWRITE`）

- 非 USE name <stmt> 不允许指定库名（设计约束，不计入缺陷）
- 跨逻辑库名限定的拒绝现象记录

**转发守卫边界**（`GUARD`）

- 无 LIMIT 的 SELECT
- 超大 LIMIT / OFFSET
- 无 WHERE 的 UPDATE / DELETE

### 用例清单

| ID | 分类 | 说明 |
|---|---|---|
| `ddl-01` | DDL | CREATE TABLE compat_users ( id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, age INT DEFAULT 0, bala... |
| `ddl-02` | DDL | CREATE TABLE compat_orders ( id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, amount DECIMAL NOT N... |
| `ddl-03` | DDL | CREATE TABLE compat_types ( id INT PRIMARY KEY, c_small SMALLINT, c_int INT, c_big BIGINT, c_floa... |
| `ddl-04` | DDL | CREATE TABLE IF NOT EXISTS compat_users ( id BIGINT PRIMARY KEY ) |
| `ddl-05` | DDL | CREATE INDEX idx_users_name ON compat_users (name) |
| `ddl-06` | DDL | ALTER TABLE compat_users ADD COLUMN email VARCHAR |
| `ddl-07` | DDL | CREATE TABLE compat_empty (id INT PRIMARY KEY, v VARCHAR) |
| `ddl-08` | DDL | CREATE TABLE compat_child ( id INT PRIMARY KEY, user_id BIGINT NOT NULL, tag VARCHAR ) |
| `dml-01` | DML | INSERT INTO compat_users (id, name, age, balance, profile, created_at, note, active) VALUES (1, '... |
| `dml-02` | DML | INSERT INTO compat_users (id, name, email, age, balance, profile, created_at, active) VALUES (4, ... |
| `dml-03` | DML | INSERT INTO compat_orders (id, user_id, amount, status, meta, created_at) VALUES (1, 1, 19.99, 'p... |
| `dml-04` | DML | INSERT INTO compat_types VALUES (1, 2, 3, 4, 1.5, 2.5, 12.345, 'hello', 'text-val', '\x010203'::b... |
| `dml-05` | DML | INSERT INTO compat_child (id, user_id, tag) VALUES (1,1,'x'),(2,1,'y'),(3,2,'z'),(4,99,'orphan') |
| `dml-06` | DML | UPDATE compat_users SET balance = balance + 10, updated_at = TIMESTAMP '2025-06-01 12:00:00' WHER... |
| `dml-07` | DML | UPDATE compat_orders SET status = 'shipped' WHERE id = 2 |
| `dml-08` | DML | UPDATE compat_users SET note = NULL WHERE name = 'carol' |
| `dml-09` | DML | DELETE FROM compat_orders WHERE status = 'cancelled' |
| `dml-10` | DML | INSERT INTO compat_empty (id, v) VALUES (1, 'a') |
| `dml-11` | DML | DELETE FROM compat_empty WHERE id = 1 |
| `dml-12` | DML | INSERT INTO compat_orders (id, user_id, amount, status, created_at) SELECT 6, id, 1.00, 'new', TI... |
| `dml-13` | DML | UPDATE compat_orders SET amount = amount * 2 WHERE status = 'new' |
| `dml-14` | DML | DELETE FROM compat_child WHERE user_id NOT IN (SELECT id FROM compat_users) |
| `sel-01` | SELECT | SELECT id, name, age, balance FROM compat_users ORDER BY id LIMIT 10000 |
| `sel-02` | SELECT | SELECT id, name FROM compat_users WHERE age >= 30 ORDER BY id LIMIT 10000 |
| `sel-03` | SELECT | SELECT DISTINCT status FROM compat_orders ORDER BY status LIMIT 10000 |
| `sel-04` | SELECT | SELECT id, amount FROM compat_orders ORDER BY amount DESC, id ASC LIMIT 3 |
| `sel-05` | SELECT | SELECT id, name FROM compat_users WHERE name LIKE 'a%' ORDER BY id LIMIT 10000 |
| `sel-06` | SELECT | SELECT id, name, note FROM compat_users WHERE note IS NULL ORDER BY id LIMIT 10000 |
| `sel-07` | SELECT | SELECT id, name FROM compat_users WHERE age BETWEEN 20 AND 30 ORDER BY id LIMIT 10000 |
| `sel-08` | SELECT | SELECT id, name FROM compat_users WHERE id IN (1,3,4) ORDER BY id LIMIT 10000 |
| `sel-09` | SELECT | SELECT id, name FROM compat_users WHERE active = true ORDER BY id LIMIT 10000 |
| `sel-10` | SELECT | SELECT 1 AS a, 'x' AS b, NULL AS c, 1.23 AS d LIMIT 1 |
| `sel-11` | SELECT | SELECT COUNT(*)::bigint AS cnt FROM compat_users LIMIT 1 |
| `sel-12` | SELECT | SELECT id, name FROM compat_users ORDER BY id LIMIT 2 OFFSET 1 |
| `sel-13` | SELECT | SELECT id, name, age, balance, profile::text AS profile, note FROM compat_users ORDER BY id LIMIT... |
| `sel-14` | SELECT | SELECT id, user_id, amount, status, meta::text AS meta FROM compat_orders ORDER BY id LIMIT 10000 |
| `sel-15` | SELECT | SELECT COUNT(*)::bigint AS users, (SELECT COUNT(*)::bigint FROM compat_orders) AS orders FROM com... |
| `sel-16` | SELECT | SELECT id, amount, status FROM compat_orders WHERE status = 'new' ORDER BY id LIMIT 10000 |
| `sel-17` | SELECT | SELECT id, user_id FROM compat_child ORDER BY id LIMIT 10000 |
| `sel-18` | SELECT | 无 ORDER BY：多重集合比较 |
| `sel-19` | SELECT | 无 ORDER BY：多重集合比较 |
| `agg-01` | AGG | SELECT COUNT(*)::bigint AS c, SUM(balance) AS s, AVG(age) AS a, MIN(age) AS mn, MAX(age) AS mx FR... |
| `agg-02` | AGG | SELECT user_id, COUNT(*)::bigint AS cnt, SUM(amount) AS total FROM compat_orders GROUP BY user_id... |
| `agg-03` | AGG | SELECT user_id, COUNT(*)::bigint AS cnt FROM compat_orders GROUP BY user_id HAVING COUNT(*) > 1 O... |
| `agg-04` | AGG | SELECT status, ROUND(AVG(amount)::float, 2) AS avg_amt FROM compat_orders GROUP BY status ORDER B... |
| `join-01` | JOIN | SELECT u.id, u.name, o.id AS oid, o.amount FROM compat_users u INNER JOIN compat_orders o ON u.id... |
| `join-02` | JOIN | SELECT u.id, u.name, o.id AS oid FROM compat_users u LEFT JOIN compat_orders o ON u.id = o.user_i... |
| `join-03` | JOIN | SELECT o.id, o.user_id, u.name FROM compat_orders o RIGHT JOIN compat_users u ON u.id = o.user_id... |
| `join-04` | JOIN | SELECT id, name FROM compat_users WHERE id IN (SELECT user_id FROM compat_orders WHERE amount > 1... |
| `join-05` | JOIN | SELECT u.id, u.name, (SELECT COUNT(*)::bigint FROM compat_orders o WHERE o.user_id = u.id) AS ord... |
| `join-06` | JOIN | SELECT c.id, c.tag, u.name FROM compat_child c LEFT JOIN compat_users u ON c.user_id = u.id ORDER... |
| `type-01` | TYPE | SELECT id, c_small, c_int, c_big, c_float, c_double, c_dec FROM compat_types ORDER BY id LIMIT 10000 |
| `type-02` | TYPE | SELECT id, c_varchar, c_text, encode(c_bytea, 'hex') AS blob_hex FROM compat_types ORDER BY id LI... |
| `type-03` | TYPE | SELECT id, c_json::text AS j, c_date::text AS c_date, c_timestamp::text AS c_timestamp, c_bool, c... |
| `type-04` | TYPE | SELECT id, profile->>'role' AS role FROM compat_users WHERE profile IS NOT NULL ORDER BY id LIMIT... |
| `type-05` | TYPE | SELECT id, balance FROM compat_users WHERE balance = 110.5 ORDER BY id LIMIT 10000 |
| `type-06` | TYPE | SELECT id, name FROM compat_users WHERE profile IS NULL ORDER BY id LIMIT 10000 |
| `type-07` | TYPE | 无 FROM：会话模式可能由 Dataflow 网关本地求值 |
| `type-08` | TYPE | 有 FROM：转发 RisingWave |
| `tx-01` | TX | risingwave 经 Dataflow 设计返回 1064 |
| `tx-02` | TX | UPDATE compat_users SET balance = balance + 1 WHERE id = 1 |
| `tx-03` | TX | SELECT balance FROM compat_users WHERE id = 1 LIMIT 1 |
| `tx-04` | TX | ROLLBACK |
| `tx-05` | TX | SELECT balance FROM compat_users WHERE id = 1 LIMIT 1 |
| `tx-06` | TX | 无匹配 BEGIN 时直连也可能失败 |
| `prep-01` | PREPARE | SELECT id, name FROM compat_users WHERE id = ? LIMIT 1 |
| `prep-02` | PREPARE | SELECT id, name, age FROM compat_users WHERE name = ? AND age > ? LIMIT 1 |
| `prep-03` | PREPARE | UPDATE compat_users SET note = ? WHERE id = ? |
| `prep-04` | PREPARE | SELECT note FROM compat_users WHERE id = ? LIMIT 1 |
| `prep-05` | PREPARE | INSERT INTO compat_empty (id, v) VALUES (?, ?) |
| `err-01` | ERROR | primary key conflict |
| `err-02` | ERROR | SELECT * FROM compat_no_such_table LIMIT 1 |
| `err-03` | ERROR | UPDATE compat_users SET no_such_col = 1 WHERE id = 1 |
| `err-04` | ERROR | SELEC id FROM compat_users LIMIT 1 |
| `err-05` | ERROR | 0 rows affected ok |
| `err-06` | ERROR | SELECT id FROM compat_users WHERE 1 = 0 ORDER BY id LIMIT 10000 |
| `err-07` | ERROR | NOT NULL violation |
| `err-08` | ERROR | duplicate column |
| `err-09` | ERROR | DROP TABLE compat_no_such_table |
| `err-10` | ERROR | LIMIT=max_query_limit 边界成功 |
| `err-11` | ERROR | 带 WHERE 的幂等 UPDATE |
| `err-12` | ERROR | 带 WHERE 的 0 行 DELETE |
| `err-13` | ERROR | LIMIT/OFFSET 在允许范围内 |
| `ddl-09` | DDL | ALTER TABLE compat_child DROP COLUMN tag |
| `ddl-10` | DDL | ALTER TABLE compat_child ADD COLUMN tag VARCHAR |
| `ddl-11` | DDL | 直连列名 Name；Dataflow 网关为 Tables_in_rw（设计差异） |
| `ddl-12` | DDL | DESCRIBE compat_users |
| `ddl-13` | DDL | CREATE TABLE compat_tmp_drop (id INT PRIMARY KEY, v VARCHAR) |
| `ddl-14` | DDL | DROP TABLE compat_tmp_drop |
| `ddl-15` | DDL | DROP 后列表；列名设计差异见 ddl-11 |
| `fn-01` | FUNC | SELECT UPPER(name) AS n, LENGTH(name) AS l, COALESCE(note, 'none') AS note FROM compat_users WHER... |
| `fn-02` | FUNC | SELECT id, CASE WHEN age >= 30 THEN 'senior' ELSE 'junior' END AS g FROM compat_users ORDER BY id... |
| `fn-03` | FUNC | 无 FROM：网关本地求值 |
| `fn-04` | FUNC | 无 FROM：裸 CAST |
| `fn-05` | FUNC | 有 FROM：转发 RisingWave |
| `fn-06` | FUNC | 有 FROM：转发 RisingWave |
| `rw-01` | REWRITE | 非 USE name <stmt> 带库名限定：设计上不允许，记现象不计入缺陷 |
| `rw-02` | REWRITE | 跨逻辑库名限定：设计上不允许/应拒绝，记现象不计入缺陷 |
| `flush-01` | FLUSH | Dataflow 设计上 1064；直连 RisingWave 成功 |
| `guard-01` | GUARD | 无 LIMIT 的 SELECT |
| `guard-02` | GUARD | LIMIT 超过 max_query_limit |
| `guard-03` | GUARD | OFFSET 超过 max_query_offset |
| `guard-04` | GUARD | 无 WHERE 的 UPDATE |
| `guard-05` | GUARD | 无 WHERE 的 DELETE |

## ⚠️ RisingWave vs Dataflow 会话模式 — 不一致明细

### ❌ [1] `type-03` (TYPE)

**原始 SQL**

```sql
SELECT id, c_json::text AS j, c_date::text AS c_date, c_timestamp::text AS c_timestamp, c_bool, c_null_int FROM compat_types ORDER BY id LIMIT 10000
```

**具体差异**

- 成功/失败不一致: risingwave_ok=true dataflow_session_ok=false
- 错误信息不一致: risingwave="" dataflow_session="strconv.ParseInt: parsing \"true\": invalid syntax"

**RisingWave 执行结果**

```
ok=true duration_ms=2.408
rows_affected=0 last_insert_id=0
columns=[id j c_date c_timestamp c_bool c_null_int]
types=[INT4 VARCHAR VARCHAR VARCHAR BOOL INT4]
rows(3)=[1, {"k": 1}, 2024-01-02, 2024-01-02 03:04:05.123, 1, NULL], [2, [], 1970-01-01, 1970-01-01 00:00:00, 0, 0], [3, NULL, NULL, NULL, NULL, NULL]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=3.174
error_number=0 sql_state=
error_message=strconv.ParseInt: parsing "true": invalid syntax
```

---

### ❌ [2] `type-07` (TYPE)

**原始 SQL**

```sql
SELECT CAST('2024-12-31 23:59:59' AS TIMESTAMP) AS dt, CAST(123.456 AS DECIMAL) AS d, CAST(NULL AS VARCHAR) AS n LIMIT 1
```

**具体差异**

- 结果集不一致: risingwave_rows=1 dataflow_session_rows=1 ordered=true
-   risingwave=[2024-12-31 23:59:59.000, 123.456, NULL]
-   dataflow_session=[2024-12-31T23:59:59Z, 123.456, NULL]

**RisingWave 执行结果**

```
ok=true duration_ms=2.559
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP NUMERIC VARCHAR]
rows(1)=[2024-12-31 23:59:59.000, 123.456, NULL]
```

**Dataflow 会话 执行结果**

```
ok=true duration_ms=0.865
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP DECIMAL VARCHAR]
rows(1)=[2024-12-31T23:59:59Z, 123.456, NULL]
```

---

### ❌ [3] `type-08` (TYPE)

**原始 SQL**

```sql
SELECT CAST('2024-12-31 23:59:59' AS TIMESTAMP) AS dt, CAST(123.456 AS DECIMAL) AS d, CAST(NULL AS VARCHAR) AS n FROM compat_users WHERE id = 1 LIMIT 1
```

**具体差异**

- 结果集不一致: risingwave_rows=1 dataflow_session_rows=1 ordered=true
-   risingwave=[2024-12-31 23:59:59.000, 123.456, NULL]
-   dataflow_session=[2024-12-31T23:59:59Z, 123.456, NULL]

**RisingWave 执行结果**

```
ok=true duration_ms=1.551
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP NUMERIC VARCHAR]
rows(1)=[2024-12-31 23:59:59.000, 123.456, NULL]
```

**Dataflow 会话 执行结果**

```
ok=true duration_ms=2.037
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP DECIMAL VARCHAR]
rows(1)=[2024-12-31T23:59:59Z, 123.456, NULL]
```

---

### ❌ [4] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误码不一致: risingwave=0/XX000 dataflow_session=1064/42000
- 错误信息不一致: risingwave="Failed to prepare the statement\n\nCaused by:\n  sql parser error: expected statement, found: SELEC\nLINE 1: SELEC id FROM compat_users LIMIT 1\n        ^\n" dataflow_session="You have an error in your SQL syntax near 'SELEC'"

**RisingWave 执行结果**

```
ok=false duration_ms=0.325
error_number=0 sql_state=XX000
error_message=Failed to prepare the statement

Caused by:
  sql parser error: expected statement, found: SELEC
LINE 1: SELEC id FROM compat_users LIMIT 1
        ^

```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.131
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

## ⚠️ RisingWave vs Dataflow 一次性模式 — 不一致明细

### ❌ [1] `type-03` (TYPE)

**原始 SQL**

```sql
SELECT id, c_json::text AS j, c_date::text AS c_date, c_timestamp::text AS c_timestamp, c_bool, c_null_int FROM compat_types ORDER BY id LIMIT 10000
```

**具体差异**

- 成功/失败不一致: risingwave_ok=true dataflow_once_ok=false
- 错误信息不一致: risingwave="" dataflow_once="strconv.ParseInt: parsing \"true\": invalid syntax"

**RisingWave 执行结果**

```
ok=true duration_ms=2.408
rows_affected=0 last_insert_id=0
columns=[id j c_date c_timestamp c_bool c_null_int]
types=[INT4 VARCHAR VARCHAR VARCHAR BOOL INT4]
rows(3)=[1, {"k": 1}, 2024-01-02, 2024-01-02 03:04:05.123, 1, NULL], [2, [], 1970-01-01, 1970-01-01 00:00:00, 0, 0], [3, NULL, NULL, NULL, NULL, NULL]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=4.068
error_number=0 sql_state=
error_message=strconv.ParseInt: parsing "true": invalid syntax
```

---

### ❌ [2] `type-07` (TYPE)

**原始 SQL**

```sql
SELECT CAST('2024-12-31 23:59:59' AS TIMESTAMP) AS dt, CAST(123.456 AS DECIMAL) AS d, CAST(NULL AS VARCHAR) AS n LIMIT 1
```

**具体差异**

- 结果集不一致: risingwave_rows=1 dataflow_once_rows=1 ordered=true
-   risingwave=[2024-12-31 23:59:59.000, 123.456, NULL]
-   dataflow_once=[2024-12-31T23:59:59Z, 123.456, NULL]

**RisingWave 执行结果**

```
ok=true duration_ms=2.559
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP NUMERIC VARCHAR]
rows(1)=[2024-12-31 23:59:59.000, 123.456, NULL]
```

**Dataflow 一次性 执行结果**

```
ok=true duration_ms=1.196
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP DECIMAL VARCHAR]
rows(1)=[2024-12-31T23:59:59Z, 123.456, NULL]
```

---

### ❌ [3] `type-08` (TYPE)

**原始 SQL**

```sql
SELECT CAST('2024-12-31 23:59:59' AS TIMESTAMP) AS dt, CAST(123.456 AS DECIMAL) AS d, CAST(NULL AS VARCHAR) AS n FROM compat_users WHERE id = 1 LIMIT 1
```

**具体差异**

- 结果集不一致: risingwave_rows=1 dataflow_once_rows=1 ordered=true
-   risingwave=[2024-12-31 23:59:59.000, 123.456, NULL]
-   dataflow_once=[2024-12-31T23:59:59Z, 123.456, NULL]

**RisingWave 执行结果**

```
ok=true duration_ms=1.551
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP NUMERIC VARCHAR]
rows(1)=[2024-12-31 23:59:59.000, 123.456, NULL]
```

**Dataflow 一次性 执行结果**

```
ok=true duration_ms=1.836
rows_affected=0 last_insert_id=0
columns=[dt d n]
types=[TIMESTAMP DECIMAL VARCHAR]
rows(1)=[2024-12-31T23:59:59Z, 123.456, NULL]
```

---

### ❌ [4] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误码不一致: risingwave=0/XX000 dataflow_once=1064/42000
- 错误信息不一致: risingwave="Failed to prepare the statement\n\nCaused by:\n  sql parser error: expected statement, found: SELEC\nLINE 1: SELEC id FROM compat_users LIMIT 1\n        ^\n" dataflow_once="You have an error in your SQL syntax near 'SELEC'"

**RisingWave 执行结果**

```
ok=false duration_ms=0.325
error_number=0 sql_state=XX000
error_message=Failed to prepare the statement

Caused by:
  sql parser error: expected statement, found: SELEC
LINE 1: SELEC id FROM compat_users LIMIT 1
        ^

```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.152
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

## Dataflow 会话 vs 一次性 — 模式间差异明细

无不一致用例。

