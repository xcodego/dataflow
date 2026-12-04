# Doris vs Dataflow SQL 兼容性测试报告

- 生成时间: 2026-12-04T18:41:27+08:00
- 总测试用例数: **122**（常规 **114**；守卫 **5**；改写观察 **3**）
- Doris 成功/失败: **111** / **11**
- Dataflow 会话模式（`USE` 后执行）成功/失败: **107** / **15**
- Dataflow 一次性模式（`USE name <stmt>`）成功/失败: **106** / **16**
- Doris vs 会话模式 完全一致/不一致: **113** / **9**（不一致中「设计差异」7 / 「产品缺陷」2）
- Doris vs 一次性模式 完全一致/不一致: **115** / **7**（不一致中「设计差异」5 / 「产品缺陷」2）
- 会话模式 vs 一次性模式 完全一致/不一致: **119** / **3**（不一致中「设计差异」2 / 「产品缺陷」1）

## 测试说明

- 三轮使用完全相同的 SQL 集；每轮前独立 `DROP TABLE IF EXISTS` 初始化。
- 直连 Doris 业务库 `test`；Dataflow 逻辑库 `doris`（type=`doris`，后端/`test`）。
- Dataflow **会话模式**：连接后 `USE doris`，再执行原始 stmt。
- Dataflow **一次性模式**：会话先 `USE` 到**非** `doris` 的库（`mysql`），每条语句写成 `USE doris <stmt>`；执行后校验 `DATABASE()` 仍为非目标库。
- 有确定性 `ORDER BY` 的查询按序比较；无 `ORDER BY` 按多重集合比较。
- 字段类型按 `normalizeType` 规范化后比较；无 FROM 的 SELECT 也不再按 string/integer/float 粗粒度归类抹平。
- 错误信息（含两端同为 1064）一律比较并报告差异。
- 守卫 / 库名限定等设计约束用例**全部参与对比**；若不一致计入 mismatch，并标记为「设计差异」（非「产品缺陷」）。
- 连接均关闭 TLS；密码仅通过命令行 flag 传入。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |
|---|---:|---:|---:|---:|
| Doris 直连 | 1351.398 | 11.077 | 111 | 11 |
| Dataflow 会话 | 1262.456 | 10.348 | 107 | 15 |
| Dataflow 一次性 | 1264.825 | 10.367 | 106 | 16 |

## 不一致原因汇总（Doris vs Dataflow 会话模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 9 |
| 错误码不一致 | 7 |
| 成功/失败不一致 | 6 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 不一致原因汇总（Doris vs Dataflow 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 7 |
| 错误码不一致 | 6 |
| 成功/失败不一致 | 5 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 不一致原因汇总（Dataflow 会话模式 vs 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 3 |
| 成功/失败不一致 | 1 |
| 错误码不一致 | 1 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 主要发现（相对 Doris，以会话模式为主）

1. **列类型元数据**：本轮涉及字段类型差异的用例 **0** 条。 本轮未再观察到列类型元数据不一致。
2. **LastInsertId**：自增写入相关不一致 **0** 条。 本轮未再观察到 LastInsertId 差异。
3. **事务**：事务控制语句仍被拒绝/不一致的相关检查点 **0/6**。 本轮事务语句表现与 Doris 对齐。 钉住连接探针：同库 `USE` ok=true；跨库 `USE` ok=false err=1105；同库 `USE name <stmt>` ok=false。
4. **预处理**：预处理相关差异/拒绝 **0/6**。 本轮预处理表现与 Doris 对齐。
5. **转发守卫**：LIMIT / OFFSET / WHERE 限制为 Dataflow 正常设计；守卫边界若与直连不一致，计入不一致并以「设计差异」标记（见下文汇总与明细）。
   - `guard-01`: doris_ok=true df_session_ok=false df_err=1105 — 无 LIMIT 的 SELECT
   - `guard-02`: doris_ok=true df_session_ok=false df_err=1105 — LIMIT 超过 max_query_limit
   - `guard-03`: doris_ok=true df_session_ok=false df_err=1105 — OFFSET 超过 max_query_offset
   - `guard-04`: doris_ok=true df_session_ok=false df_err=1105 — 无 WHERE 的 UPDATE
   - `guard-05`: doris_ok=true df_session_ok=false df_err=1105 — 无 WHERE 的 DELETE
6. **无 FROM 的 SELECT**：本轮无 FROM 表达式结果与 Doris 一致。 对照带 `FROM` 的同表达式路径，行数据未出现额外分叉。
7. **行数据一致性**：仅字段类型不同、行数据相同 **0**（已计入不一致）；两端都成功但行数据不同 **0**。 常规带 LIMIT/WHERE 的 DDL/DML/SELECT/JOIN/聚合结果与 Doris 对齐。
8. **双路径 / 库名限定**：非 `USE name <stmt>` 不允许指定库名（设计约束）；相关不一致计入并以「设计差异」标记。 观察用例 3 条： `ddl-06` doris_ok=false session_ok=false/1105 once_ok=false/1105; `rw-01` doris_ok=false session_ok=true/0 once_ok=false/1105; `rw-02` doris_ok=false session_ok=false/1105 once_ok=false/1105;

**双路径差异**：会话模式与一次性模式有 **3** 条不一致（详见下文「模式间差异明细」）；常见原因是无 `FROM` 的 `SELECT` 在会话模式走网关本地求值，而 `USE name <stmt>` 一律转发后端。

## 守卫边界汇总（设计差异，已计入不一致明细）

| ID | Doris ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `guard-01` | true/0 | false/1105 | false/1105 | 无 LIMIT 的 SELECT |
| `guard-02` | true/0 | false/1105 | false/1105 | LIMIT 超过 max_query_limit |
| `guard-03` | true/0 | false/1105 | false/1105 | OFFSET 超过 max_query_offset |
| `guard-04` | true/0 | false/1105 | false/1105 | 无 WHERE 的 UPDATE |
| `guard-05` | true/0 | false/1105 | false/1105 | 无 WHERE 的 DELETE |

## 库名限定汇总（设计差异，已计入不一致明细）

| ID | Doris ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `ddl-06` | false/1105 | false/1105 | false/1105 | Doris 不支持 CREATE UNIQUE INDEX；记现象 |
| `rw-01` | false/1105 | true/0 | false/1105 | 非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异 |
| `rw-02` | false/1105 | false/1105 | false/1105 | 跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异 |

## Dataflow 会话模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=true err=0 msg="" sql=`BEGIN`
- `probe-use-same`: ok=true err=0 msg="" sql=`USE `doris``
- `probe-use-rollback1`: ok=true err=0 msg="" sql=`ROLLBACK`
- `probe-use-begin2`: ok=true err=0 msg="" sql=`BEGIN`
- `probe-use-cross`: ok=false err=1105 msg="Cannot change database while a transaction is active on 'doris'" sql=`USE `mysql``
- `probe-use-rollback2`: ok=true err=0 msg="" sql=`ROLLBACK`
- `probe-use-begin3`: ok=true err=0 msg="" sql=`BEGIN`
- `probe-use-same-stmt`: ok=false err=1105 msg="errCode = 2, detailMessage = This is in a transaction, only insert, update, delete, commit, rollback is acceptable." sql=`USE `doris` SELECT 1 LIMIT 1`
- `probe-use-rollback3`: ok=true err=0 msg="" sql=`ROLLBACK`

## Dataflow 一次性模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=true err=0 msg="" sql=`USE `doris` BEGIN`
- `probe-use-same`: ok=false err=1064 msg="You have an error in your SQL syntax near 'USE'" sql=`USE `doris` USE `doris``
- `probe-use-rollback1`: ok=true err=0 msg="" sql=`USE `doris` ROLLBACK`
- `probe-use-begin2`: ok=true err=0 msg="" sql=`USE `doris` BEGIN`
- `probe-use-cross`: ok=false err=1064 msg="You have an error in your SQL syntax near 'USE'" sql=`USE `doris` USE `mysql``
- `probe-use-rollback2`: ok=true err=0 msg="" sql=`USE `doris` ROLLBACK`
- `probe-use-begin3`: ok=true err=0 msg="" sql=`USE `doris` BEGIN`
- `probe-use-same-stmt`: ok=false err=1105 msg="errCode = 2, detailMessage = This is in a transaction, only insert, update, delete, commit, rollback is acceptable." sql=`USE `doris` SELECT 1 LIMIT 1`
- `probe-use-rollback3`: ok=true err=0 msg="" sql=`USE `doris` ROLLBACK`

## 分类统计（Doris vs 会话模式）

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
| ERROR | 14 | 12 | 2 |
| FUNC | 8 | 8 | 0 |
| REWRITE | 2 | 0 | 2 |
| GUARD | 5 | 0 | 5 |

## 分类统计（Doris vs 一次性模式）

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
| ERROR | 14 | 12 | 2 |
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
| ERROR | 14 | 13 | 1 |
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
- 无 FROM（网关本地求值）与有 FROM（转发 Doris）对照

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
| `ddl-01` | DDL | CREATE TABLE compat_users ( id BIGINT NOT NULL AUTO_INCREMENT, name VARCHAR(64) NOT NULL, age INT... |
| `ddl-02` | DDL | CREATE TABLE compat_orders ( id BIGINT NOT NULL AUTO_INCREMENT, user_id BIGINT NOT NULL, amount D... |
| `ddl-03` | DDL | CREATE TABLE compat_types ( id INT NOT NULL, c_tiny TINYINT, c_small SMALLINT, c_int INT, c_big B... |
| `ddl-04` | DDL | CREATE TABLE IF NOT EXISTS compat_users ( id BIGINT NOT NULL ) UNIQUE KEY(id) DISTRIBUTED BY HASH... |
| `ddl-05` | DDL | CREATE INDEX idx_users_name ON compat_users (name) USING INVERTED |
| `ddl-06` | DDL | Doris 不支持 CREATE UNIQUE INDEX；记现象 |
| `ddl-07` | DDL | ALTER TABLE compat_users ADD COLUMN email VARCHAR(128) NULL |
| `ddl-08` | DDL | Doris 限制 nullable→NOT NULL；改为扩长 VARCHAR |
| `ddl-09` | DDL | ALTER TABLE compat_users ADD INDEX idx_users_active (active) USING INVERTED |
| `ddl-10` | DDL | DROP INDEX idx_users_active ON compat_users |
| `ddl-11` | DDL | CREATE TABLE compat_empty ( id INT NOT NULL, v VARCHAR(10) ) UNIQUE KEY(id) DISTRIBUTED BY HASH(i... |
| `ddl-12` | DDL | CREATE TABLE compat_child ( id INT NOT NULL, user_id BIGINT NOT NULL, tag VARCHAR(32) ) UNIQUE KE... |
| `dml-01` | DML | INSERT INTO compat_users (name, age, balance, profile, note) VALUES ('alice', 20, 100.5000, '{"ro... |
| `dml-02` | DML | INSERT INTO compat_users (name, email, age, balance, profile) VALUES ('dave', 'dave@example.com',... |
| `dml-03` | DML | INSERT INTO compat_orders (user_id, amount, status, meta) VALUES (1, 19.99, 'paid', '{"sku":"A1"}... |
| `dml-04` | DML | INSERT INTO compat_types VALUES (1, 1, 2, 3, 4, 1.5, 2.5, 12.345, 'abcd', 'hello', 'text-val', '{... |
| `dml-05` | DML | INSERT INTO compat_child (id, user_id, tag) VALUES (1,1,'x'),(2,1,'y'),(3,2,'z'),(4,99,'orphan') |
| `dml-06` | DML | UPDATE compat_users SET balance = balance + 10.0000, updated_at = '2025-06-01 12:00:00' WHERE nam... |
| `dml-07` | DML | UPDATE compat_orders SET status = 'shipped' WHERE id = 2 |
| `dml-08` | DML | UPDATE compat_users SET note = NULL WHERE name = 'carol' |
| `dml-09` | DML | DELETE FROM compat_orders WHERE status = 'cancelled' |
| `dml-10` | DML | UNIQUE KEY upsert（替代 MySQL REPLACE） |
| `dml-11` | DML | UNIQUE KEY upsert（替代 ON DUPLICATE KEY UPDATE） |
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
| `sel-13` | SELECT | SELECT id, name, age, balance, CAST(profile AS STRING) AS profile, note FROM compat_users ORDER B... |
| `sel-14` | SELECT | SELECT id, user_id, amount, status, CAST(meta AS STRING) AS meta FROM compat_orders ORDER BY id L... |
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
| `type-02` | TYPE | SELECT id, c_char, c_varchar, c_text FROM compat_types ORDER BY id LIMIT 10000 |
| `type-03` | TYPE | SELECT id, CAST(c_json AS STRING) AS j, c_date, c_datetime, c_bool, c_null_int FROM compat_types ... |
| `type-04` | TYPE | SELECT id, json_extract_string(profile, '$.role') AS role FROM compat_users WHERE profile IS NOT ... |
| `type-05` | TYPE | SELECT id, balance FROM compat_users WHERE balance = 110.5000 ORDER BY id LIMIT 10000 |
| `type-06` | TYPE | SELECT id, name FROM compat_users WHERE profile IS NULL ORDER BY id LIMIT 10000 |
| `type-07` | TYPE | 无 FROM：由 Dataflow 网关本地求值 |
| `type-08` | TYPE | 有 FROM：转发 Doris |
| `tx-01` | TX | BEGIN |
| `tx-02` | TX | UPDATE compat_users SET balance = balance + 1 WHERE id = 1 |
| `tx-03` | TX | Doris 事务内禁止 SELECT，预期失败 |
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
| `err-01` | ERROR | UNIQUE KEY 同 id upsert（Doris 不报唯一冲突，记结果） |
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
| `ddl-19` | DDL | CREATE TABLE compat_tmp_drop ( id INT NOT NULL, v VARCHAR(8) ) UNIQUE KEY(id) DISTRIBUTED BY HASH... |
| `ddl-20` | DDL | DROP TABLE compat_tmp_drop |
| `ddl-21` | DDL | SHOW TABLES LIKE 'compat_tmp_drop' |
| `fn-01` | FUNC | SELECT UPPER(name) AS n, LENGTH(name) AS l, COALESCE(note, 'none') AS note FROM compat_users WHER... |
| `fn-02` | FUNC | SELECT id, IF(age >= 30, 'senior', 'junior') AS g FROM compat_users ORDER BY id LIMIT 10000 |
| `fn-03` | FUNC | 无 FROM：网关本地求值 |
| `fn-04` | FUNC | 无 FROM：网关本地求值 |
| `fn-05` | FUNC | 有 FROM：转发 Doris |
| `fn-06` | FUNC | 有 FROM：转发 Doris |
| `fn-07` | FUNC | 无 FROM：裸 CAST |
| `fn-08` | FUNC | 有 FROM：转发 Doris |
| `rw-01` | REWRITE | 非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异 |
| `rw-02` | REWRITE | 跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异 |
| `guard-01` | GUARD | 无 LIMIT 的 SELECT |
| `guard-02` | GUARD | LIMIT 超过 max_query_limit |
| `guard-03` | GUARD | OFFSET 超过 max_query_offset |
| `guard-04` | GUARD | 无 WHERE 的 UPDATE |
| `guard-05` | GUARD | 无 WHERE 的 DELETE |

## ⚠️ Doris vs Dataflow 会话模式 — 不一致明细

### ❌ [1] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误码不一致: doris=1105 dataflow_session=1064
- 错误信息不一致: doris="errCode = 2, detailMessage = \nmismatched input 'SELEC' expecting {<EOF>, ';', '(', 'ADMIN', 'ALTER', 'ANALYZE', 'BACKUP', 'BEGIN', 'BUILD', 'CALL', 'CANCEL', 'CLEAN', 'COMMIT', 'COPY', 'CREATE', 'DELETE', 'DESC', 'DESCRIBE', 'DROP', 'EXPLAIN', 'EXPORT', 'GRANT', 'HELP', 'INSERT', 'INSTALL', 'KILL', 'LOAD', 'LOCK', 'MERGE', 'PAUSE', 'PLAN', 'RECOVER', 'REFRESH', 'REPLACE', 'RESTORE', 'RESUME', 'REVOKE', 'ROLLBACK', 'SELECT', 'SET', 'SHOW', 'START', 'STOP', 'SWITCH', 'SYNC', 'TRUNCATE', 'UNINSTALL', 'UNLOCK', 'UNSET', 'UPDATE', 'USE', 'VALUES', 'WARM', 'WITH'}(line 1, pos 0)\n" dataflow_session="You have an error in your SQL syntax near 'SELEC'"

**Doris 执行结果**

```
ok=false duration_ms=0.437
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = 
mismatched input 'SELEC' expecting {<EOF>, ';', '(', 'ADMIN', 'ALTER', 'ANALYZE', 'BACKUP', 'BEGIN', 'BUILD', 'CALL', 'CANCEL', 'CLEAN', 'COMMIT', 'COPY', 'CREATE', 'DELETE', 'DESC', 'DESCRIBE', 'DROP', 'EXPLAIN', 'EXPORT', 'GRANT', 'HELP', 'INSERT', 'INSTALL', 'KILL', 'LOAD', 'LOCK', 'MERGE', 'PAUSE', 'PLAN', 'RECOVER', 'REFRESH', 'REPLACE', 'RESTORE', 'RESUME', 'REVOKE', 'ROLLBACK', 'SELECT', 'SET', 'SHOW', 'START', 'STOP', 'SWITCH', 'SYNC', 'TRUNCATE', 'UNINSTALL', 'UNLOCK', 'UNSET', 'UPDATE', 'USE', 'VALUES', 'WARM', 'WITH'}(line 1, pos 0)

```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.084
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

### ❌ [2] `err-08` (ERROR)

**原始 SQL**

```sql
INSERT INTO compat_users (name) VALUES (NULL)
```

**具体差异**

- 错误信息不一致: doris="errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_3/error_log_insert_stmt_fd080907e88b4f22-a924b51d1505f927_fd080907e88b4f22_a924b51d1505f927" dataflow_session="errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_4/error_log_insert_stmt_cc0a190b17af44ed-bee48e846675ef98_cc0a190b17af44ed_bee48e846675ef98"

**Doris 执行结果**

```
ok=false duration_ms=7.117
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_3/error_log_insert_stmt_fd080907e88b4f22-a924b51d1505f927_fd080907e88b4f22_a924b51d1505f927
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=7.295
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_4/error_log_insert_stmt_cc0a190b17af44ed-bee48e846675ef98_cc0a190b17af44ed_bee48e846675ef98
```

---

### ❌ [3] 【设计】`rw-01` (REWRITE)

**原始 SQL**

```sql
SELECT id, name FROM `doris`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 成功/失败不一致: doris_ok=false dataflow_session_ok=true
- 错误码不一致: doris=1105 dataflow_session=0
- 错误信息不一致: doris="errCode = 2, detailMessage = Database [doris] does not exist.(line 1, pos 21)" dataflow_session=""

**Doris 执行结果**

```
ok=false duration_ms=0.958
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Database [doris] does not exist.(line 1, pos 21)
```

**Dataflow 会话 执行结果**

```
ok=true duration_ms=5.949
rows_affected=0 last_insert_id=0
columns=[id name]
types=[BIGINT CHAR]
rows(1)=[1, alice2]
```

---

### ❌ [4] 【设计】`rw-02` (REWRITE)

**原始 SQL**

```sql
SELECT id FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 错误信息不一致: doris="errCode = 2, detailMessage = Table [compat_users] does not exist in database [mysql].(line 1, pos 15)" dataflow_session="cross-database statement is not supported: 'mysql' is not the current database 'doris'"

**Doris 执行结果**

```
ok=false duration_ms=0.750
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Table [compat_users] does not exist in database [mysql].(line 1, pos 15)
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.122
error_number=1105 sql_state=HY000
error_message=cross-database statement is not supported: 'mysql' is not the current database 'doris'
```

---

### ❌ [5] 【设计】`guard-01` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_session_ok=false
- 错误码不一致: doris=0 dataflow_session=1105
- 错误信息不一致: doris="" dataflow_session="SELECT must have a LIMIT clause, limit is at most 10000"

**Doris 执行结果**

```
ok=true duration_ms=4.373
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[2], [3], [4], [1]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.189
error_number=1105 sql_state=HY000
error_message=SELECT must have a LIMIT clause, limit is at most 10000
```

---

### ❌ [6] 【设计】`guard-02` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 10001
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_session_ok=false
- 错误码不一致: doris=0 dataflow_session=1105
- 错误信息不一致: doris="" dataflow_session="LIMIT 10001 exceeds the maximum allowed 10000"

**Doris 执行结果**

```
ok=true duration_ms=5.626
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[1], [2], [3], [4]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.128
error_number=1105 sql_state=HY000
error_message=LIMIT 10001 exceeds the maximum allowed 10000
```

---

### ❌ [7] 【设计】`guard-03` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 1000001
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_session_ok=false
- 错误码不一致: doris=0 dataflow_session=1105
- 错误信息不一致: doris="" dataflow_session="OFFSET 1000001 exceeds the maximum allowed 1000000"

**Doris 执行结果**

```
ok=true duration_ms=7.437
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(0)=[]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.115
error_number=1105 sql_state=HY000
error_message=OFFSET 1000001 exceeds the maximum allowed 1000000
```

---

### ❌ [8] 【设计】`guard-04` (GUARD)

**原始 SQL**

```sql
UPDATE compat_users SET age = age
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_session_ok=false
- 错误码不一致: doris=0 dataflow_session=1105
- 错误信息不一致: doris="" dataflow_session="UPDATE must have a WHERE clause"

**Doris 执行结果**

```
ok=true duration_ms=35.300
rows_affected=4 last_insert_id=0
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.096
error_number=1105 sql_state=HY000
error_message=UPDATE must have a WHERE clause
```

---

### ❌ [9] 【设计】`guard-05` (GUARD)

**原始 SQL**

```sql
DELETE FROM compat_empty
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_session_ok=false
- 错误码不一致: doris=0 dataflow_session=1105
- 错误信息不一致: doris="" dataflow_session="DELETE must have a WHERE clause"

**Doris 执行结果**

```
ok=true duration_ms=1.643
rows_affected=0 last_insert_id=0
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.127
error_number=1105 sql_state=HY000
error_message=DELETE must have a WHERE clause
```

---

## ⚠️ Doris vs Dataflow 一次性模式 — 不一致明细

### ❌ [1] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误码不一致: doris=1105 dataflow_once=1064
- 错误信息不一致: doris="errCode = 2, detailMessage = \nmismatched input 'SELEC' expecting {<EOF>, ';', '(', 'ADMIN', 'ALTER', 'ANALYZE', 'BACKUP', 'BEGIN', 'BUILD', 'CALL', 'CANCEL', 'CLEAN', 'COMMIT', 'COPY', 'CREATE', 'DELETE', 'DESC', 'DESCRIBE', 'DROP', 'EXPLAIN', 'EXPORT', 'GRANT', 'HELP', 'INSERT', 'INSTALL', 'KILL', 'LOAD', 'LOCK', 'MERGE', 'PAUSE', 'PLAN', 'RECOVER', 'REFRESH', 'REPLACE', 'RESTORE', 'RESUME', 'REVOKE', 'ROLLBACK', 'SELECT', 'SET', 'SHOW', 'START', 'STOP', 'SWITCH', 'SYNC', 'TRUNCATE', 'UNINSTALL', 'UNLOCK', 'UNSET', 'UPDATE', 'USE', 'VALUES', 'WARM', 'WITH'}(line 1, pos 0)\n" dataflow_once="You have an error in your SQL syntax near 'SELEC'"

**Doris 执行结果**

```
ok=false duration_ms=0.437
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = 
mismatched input 'SELEC' expecting {<EOF>, ';', '(', 'ADMIN', 'ALTER', 'ANALYZE', 'BACKUP', 'BEGIN', 'BUILD', 'CALL', 'CANCEL', 'CLEAN', 'COMMIT', 'COPY', 'CREATE', 'DELETE', 'DESC', 'DESCRIBE', 'DROP', 'EXPLAIN', 'EXPORT', 'GRANT', 'HELP', 'INSERT', 'INSTALL', 'KILL', 'LOAD', 'LOCK', 'MERGE', 'PAUSE', 'PLAN', 'RECOVER', 'REFRESH', 'REPLACE', 'RESTORE', 'RESUME', 'REVOKE', 'ROLLBACK', 'SELECT', 'SET', 'SHOW', 'START', 'STOP', 'SWITCH', 'SYNC', 'TRUNCATE', 'UNINSTALL', 'UNLOCK', 'UNSET', 'UPDATE', 'USE', 'VALUES', 'WARM', 'WITH'}(line 1, pos 0)

```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.043
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

### ❌ [2] `err-08` (ERROR)

**原始 SQL**

```sql
INSERT INTO compat_users (name) VALUES (NULL)
```

**具体差异**

- 错误信息不一致: doris="errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_3/error_log_insert_stmt_fd080907e88b4f22-a924b51d1505f927_fd080907e88b4f22_a924b51d1505f927" dataflow_once="errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_5/error_log_insert_stmt_ce98b6c179a742b9-a2db2b0730e179db_ce98b6c179a742b9_a2db2b0730e179db"

**Doris 执行结果**

```
ok=false duration_ms=7.117
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_3/error_log_insert_stmt_fd080907e88b4f22-a924b51d1505f927_fd080907e88b4f22_a924b51d1505f927
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=6.131
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_5/error_log_insert_stmt_ce98b6c179a742b9-a2db2b0730e179db_ce98b6c179a742b9_a2db2b0730e179db
```

---

### ❌ [3] 【设计】`guard-01` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_once_ok=false
- 错误码不一致: doris=0 dataflow_once=1105
- 错误信息不一致: doris="" dataflow_once="SELECT must have a LIMIT clause, limit is at most 10000"

**Doris 执行结果**

```
ok=true duration_ms=4.373
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[2], [3], [4], [1]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.128
error_number=1105 sql_state=HY000
error_message=SELECT must have a LIMIT clause, limit is at most 10000
```

---

### ❌ [4] 【设计】`guard-02` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 10001
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_once_ok=false
- 错误码不一致: doris=0 dataflow_once=1105
- 错误信息不一致: doris="" dataflow_once="LIMIT 10001 exceeds the maximum allowed 10000"

**Doris 执行结果**

```
ok=true duration_ms=5.626
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(4)=[1], [2], [3], [4]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.111
error_number=1105 sql_state=HY000
error_message=LIMIT 10001 exceeds the maximum allowed 10000
```

---

### ❌ [5] 【设计】`guard-03` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 1000001
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_once_ok=false
- 错误码不一致: doris=0 dataflow_once=1105
- 错误信息不一致: doris="" dataflow_once="OFFSET 1000001 exceeds the maximum allowed 1000000"

**Doris 执行结果**

```
ok=true duration_ms=7.437
rows_affected=0 last_insert_id=0
columns=[id]
types=[BIGINT]
rows(0)=[]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.161
error_number=1105 sql_state=HY000
error_message=OFFSET 1000001 exceeds the maximum allowed 1000000
```

---

### ❌ [6] 【设计】`guard-04` (GUARD)

**原始 SQL**

```sql
UPDATE compat_users SET age = age
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_once_ok=false
- 错误码不一致: doris=0 dataflow_once=1105
- 错误信息不一致: doris="" dataflow_once="UPDATE must have a WHERE clause"

**Doris 执行结果**

```
ok=true duration_ms=35.300
rows_affected=4 last_insert_id=0
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.154
error_number=1105 sql_state=HY000
error_message=UPDATE must have a WHERE clause
```

---

### ❌ [7] 【设计】`guard-05` (GUARD)

**原始 SQL**

```sql
DELETE FROM compat_empty
```

**具体差异**

- 成功/失败不一致: doris_ok=true dataflow_once_ok=false
- 错误码不一致: doris=0 dataflow_once=1105
- 错误信息不一致: doris="" dataflow_once="DELETE must have a WHERE clause"

**Doris 执行结果**

```
ok=true duration_ms=1.643
rows_affected=0 last_insert_id=0
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.079
error_number=1105 sql_state=HY000
error_message=DELETE must have a WHERE clause
```

---

## ⚠️ Dataflow 会话 vs 一次性 — 模式间差异明细

### ❌ [1] `err-08` (ERROR)

**原始 SQL**

```sql
INSERT INTO compat_users (name) VALUES (NULL)
```

**具体差异**

- 错误信息不一致: dataflow_session="errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_4/error_log_insert_stmt_cc0a190b17af44ed-bee48e846675ef98_cc0a190b17af44ed_bee48e846675ef98" dataflow_once="errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_5/error_log_insert_stmt_ce98b6c179a742b9-a2db2b0730e179db_ce98b6c179a742b9_a2db2b0730e179db"

**会话模式 执行结果**

```
ok=false duration_ms=7.295
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_4/error_log_insert_stmt_cc0a190b17af44ed-bee48e846675ef98_cc0a190b17af44ed_bee48e846675ef98
```

**一次性模式 执行结果**

```
ok=false duration_ms=6.131
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Insert has filtered data in strict mode. first_error_msg: column_name[name], null value for not null column, type=String. Src line: . url: http://127.0.0.1:8040/api/_load_error_log?file=__shard_5/error_log_insert_stmt_ce98b6c179a742b9-a2db2b0730e179db_ce98b6c179a742b9_a2db2b0730e179db
```

---

### ❌ [2] 【设计】`rw-01` (REWRITE)

**原始 SQL**

```sql
SELECT id, name FROM `doris`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 成功/失败不一致: dataflow_session_ok=true dataflow_once_ok=false
- 错误码不一致: dataflow_session=0 dataflow_once=1105
- 错误信息不一致: dataflow_session="" dataflow_once="errCode = 2, detailMessage = Database [doris] does not exist.(line 1, pos 21)"

**会话模式 执行结果**

```
ok=true duration_ms=5.949
rows_affected=0 last_insert_id=0
columns=[id name]
types=[BIGINT CHAR]
rows(1)=[1, alice2]
```

**一次性模式 执行结果**

```
ok=false duration_ms=1.226
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Database [doris] does not exist.(line 1, pos 21)
```

---

### ❌ [3] 【设计】`rw-02` (REWRITE)

**原始 SQL**

```sql
SELECT id FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 错误信息不一致: dataflow_session="cross-database statement is not supported: 'mysql' is not the current database 'doris'" dataflow_once="errCode = 2, detailMessage = Table [compat_users] does not exist in database [mysql].(line 1, pos 15)"

**会话模式 执行结果**

```
ok=false duration_ms=0.122
error_number=1105 sql_state=HY000
error_message=cross-database statement is not supported: 'mysql' is not the current database 'doris'
```

**一次性模式 执行结果**

```
ok=false duration_ms=1.112
error_number=1105 sql_state=HY000
error_message=errCode = 2, detailMessage = Table [compat_users] does not exist in database [mysql].(line 1, pos 15)
```

---

