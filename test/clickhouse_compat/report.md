# ClickHouse vs Dataflow SQL 兼容性测试报告

- 生成时间: 2026-12-04T19:08:55+08:00
- 总测试用例数: **106**（常规 **91**；守卫 **5**；改写观察 **10**）
- ClickHouse 成功/失败: **91** / **15**
- Dataflow 会话模式（`USE` 后执行）成功/失败: **89** / **17**
- Dataflow 一次性模式（`USE name <stmt>`）成功/失败: **88** / **18**
- ClickHouse vs 会话模式 完全一致/不一致: **94** / **12**（不一致中「设计差异」11 / 「产品缺陷」1）
- ClickHouse vs 一次性模式 完全一致/不一致: **96** / **10**（不一致中「设计差异」9 / 「产品缺陷」1）
- 会话模式 vs 一次性模式 完全一致/不一致: **104** / **2**（不一致中「设计差异」2 / 「产品缺陷」0）

## 测试说明

- 三轮使用完全相同的 SQL 集；每轮前独立 `DROP TABLE IF EXISTS` 初始化。
- 直连 ClickHouse 库 `default`（ClickHouse 原生协议）；Dataflow 逻辑库 `clickhouse`（`type=clickhouse`）。
- Dataflow **会话模式**：连接后 `USE clickhouse`，再执行原始 stmt（ClickHouse 方言原样转发）。
- Dataflow **一次性模式**：会话先 `USE` 到**非** `clickhouse` 的库（`mysql`），每条语句写成 `USE clickhouse <stmt>`；执行后校验 `DATABASE()` 仍为非目标库。
- 有确定性 `ORDER BY` 的查询按序比较；无 `ORDER BY` 按多重集合比较。
- 字段类型按 `normalizeType` 规范化后比较；无 FROM 的 SELECT 也不再按 string/integer/float 粗粒度归类抹平。
- 错误信息（含两端同为 1064）一律比较并报告差异。
- 守卫 / 库名限定 / 事务 / 裸 UPDATE 设计等用例**全部参与对比**；若不一致计入 mismatch，并标记为「设计差异」（非「产品缺陷」）。
- 连接均关闭 TLS；密码仅通过命令行 flag 传入。
- ClickHouse `ALTER UPDATE` 用例带 `mutations_sync=1`；裸 `UPDATE` 作观察用例。
- ClickHouse 远端错误经 Dataflow 错误号统一为 1105（保留 SQLSTATE）；直连无 MySQL errno，对比时按 SQLSTATE 兼容。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |
|---|---:|---:|---:|---:|
| ClickHouse 直连 | 402.854 | 3.801 | 91 | 15 |
| Dataflow 会话 | 510.147 | 4.813 | 89 | 17 |
| Dataflow 一次性 | 511.890 | 4.829 | 88 | 18 |

## 不一致原因汇总（ClickHouse vs Dataflow 会话模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 12 |
| 错误码不一致 | 5 |
| 成功/失败不一致 | 4 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 不一致原因汇总（ClickHouse vs Dataflow 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 10 |
| 错误码不一致 | 5 |
| 成功/失败不一致 | 3 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 不一致原因汇总（Dataflow 会话模式 vs 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 错误信息不一致 | 2 |
| 成功/失败不一致 | 1 |

- 仅字段类型元数据不一致（结果数据相同）: **0**
- 两边都成功但结果数据不同: **0**

## 主要发现（相对 ClickHouse，以会话模式为主）

1. **列类型元数据**：本轮涉及字段类型差异的用例 **0** 条。 本轮未再观察到列类型元数据不一致。
2. **LastInsertId**：自增写入相关不一致 **0** 条。 本轮未再观察到 LastInsertId 差异。
3. **事务**：事务控制语句仍被拒绝/不一致的相关检查点 **3/6**。 钉住连接探针：同库 `USE` ok=false；跨库 `USE` ok=false err=0；同库 `USE name <stmt>` ok=false。
4. **预处理**：预处理相关差异/拒绝 **0/6**。 本轮预处理表现与 ClickHouse 直连对齐。
5. **转发守卫**：LIMIT / OFFSET / WHERE 限制为 Dataflow 正常设计；守卫边界若与直连不一致，计入不一致并以「设计差异」标记（见下文汇总与明细）。
   - `guard-01`: ch_ok=true df_session_ok=false df_err=1105 — 无 LIMIT 的 SELECT
   - `guard-02`: ch_ok=true df_session_ok=false df_err=1105 — LIMIT 超过 max_query_limit
   - `guard-03`: ch_ok=true df_session_ok=false df_err=1105 — OFFSET 超过 max_query_offset
   - `guard-04`: ch_ok=false df_session_ok=false df_err=1105 — 无 WHERE 的 UPDATE
   - `guard-05`: ch_ok=false df_session_ok=false df_err=1105 — 无 WHERE 的 DELETE
6. **无 FROM 的 SELECT**：本轮无 FROM 表达式结果与 ClickHouse 直连一致。 对照带 `FROM` 的同表达式路径，行数据未出现额外分叉。
7. **行数据一致性**：仅字段类型不同、行数据相同 **0**（已计入不一致）；两端都成功但行数据不同 **0**。 常规带 LIMIT/WHERE 的 DDL/DML/SELECT/JOIN/聚合结果与 ClickHouse 对齐。
8. **双路径 / 库名限定**：非 `USE name <stmt>` 不允许指定库名（设计约束）；相关不一致计入并以「设计差异」标记。 观察用例 10 条： `tx-01` ch_ok=false session_ok=false/1064 once_ok=false/1064; `tx-02` ch_ok=true session_ok=true/0 once_ok=true/0; `tx-03` ch_ok=true session_ok=true/0 once_ok=true/0; `tx-04` ch_ok=false session_ok=false/1064 once_ok=false/1064; `tx-05` ch_ok=true session_ok=true/0 once_ok=true/0; `tx-06` ch_ok=false session_ok=false/1064 once_ok=false/1064; `tx-07` ch_ok=false session_ok=false/1064 once_ok=false/1064; `rw-01` ch_ok=false session_ok=true/0 once_ok=false/1105; `rw-02` ch_ok=false session_ok=false/1105 once_ok=false/1105; `upd-01` ch_ok=false session_ok=false/1105 once_ok=false/1105;

**双路径差异**：会话模式与一次性模式有 **2** 条不一致（详见下文「模式间差异明细」）；常见原因是无 `FROM` 的 `SELECT` 在会话模式走网关本地求值，而 `USE name <stmt>` 一律转发后端。

## 守卫边界汇总（设计差异，已计入不一致明细）

| ID | ClickHouse ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `guard-01` | true/0 | false/1105 | false/1105 | 无 LIMIT 的 SELECT |
| `guard-02` | true/0 | false/1105 | false/1105 | LIMIT 超过 max_query_limit |
| `guard-03` | true/0 | false/1105 | false/1105 | OFFSET 超过 max_query_offset |
| `guard-04` | false/0 | false/1105 | false/1105 | 无 WHERE 的 UPDATE |
| `guard-05` | false/0 | false/1105 | false/1105 | 无 WHERE 的 DELETE |

## 库名限定/观察汇总（设计差异，已计入不一致明细）

| ID | ClickHouse ok/err | Session ok/err | Once ok/err | 说明 |
|---|---|---|---|---|
| `tx-01` | false/0 | false/1064 | false/1064 | 直连 CH 通常 NOT_IMPLEMENTED；经 Dataflow 设计返回 1064 |
| `tx-02` | true/0 | true/0 | true/0 |  |
| `tx-03` | true/0 | true/0 | true/0 |  |
| `tx-04` | false/0 | false/1064 | false/1064 | 无事务时直连也可能失败 |
| `tx-05` | true/0 | true/0 | true/0 |  |
| `tx-06` | false/0 | false/1064 | false/1064 | 无匹配 BEGIN 时直连也可能失败 |
| `tx-07` | false/0 | false/1064 | false/1064 | 直连 CH 通常 NOT_IMPLEMENTED；经 Dataflow 设计返回 1064 |
| `rw-01` | false/0 | true/0 | false/1105 | 非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异 |
| `rw-02` | false/0 | false/1105 | false/1105 | 跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异 |
| `upd-01` | false/0 | false/1105 | false/1105 | CH 不支持裸 UPDATE；Dataflow 预检放行后由远端失败，或守卫路径差异 |

## Dataflow 会话模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=false err=1064 msg="You have an error in your SQL syntax near 'BEGIN'" sql=`BEGIN`

## Dataflow 一次性模式 — 事务钉住 USE 探针

- `probe-use-begin`: ok=false err=1064 msg="You have an error in your SQL syntax near 'BEGIN'" sql=`USE `clickhouse` BEGIN`

## 分类统计（ClickHouse vs 会话模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 16 | 16 | 0 |
| DML | 14 | 14 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 8 | 0 |
| TX | 7 | 3 | 4 |
| PREPARE | 5 | 5 | 0 |
| ERROR | 13 | 12 | 1 |
| FUNC | 6 | 6 | 0 |
| REWRITE | 2 | 0 | 2 |
| UPDATE | 1 | 1 | 0 |
| GUARD | 5 | 0 | 5 |

## 分类统计（ClickHouse vs 一次性模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 16 | 16 | 0 |
| DML | 14 | 14 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 8 | 0 |
| TX | 7 | 3 | 4 |
| PREPARE | 5 | 5 | 0 |
| ERROR | 13 | 12 | 1 |
| FUNC | 6 | 6 | 0 |
| REWRITE | 2 | 2 | 0 |
| UPDATE | 1 | 1 | 0 |
| GUARD | 5 | 0 | 5 |

## 分类统计（会话 vs 一次性）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 16 | 16 | 0 |
| DML | 14 | 14 | 0 |
| SELECT | 19 | 19 | 0 |
| AGG | 4 | 4 | 0 |
| JOIN | 6 | 6 | 0 |
| TYPE | 8 | 8 | 0 |
| TX | 7 | 7 | 0 |
| PREPARE | 5 | 5 | 0 |
| ERROR | 13 | 13 | 0 |
| FUNC | 6 | 6 | 0 |
| REWRITE | 2 | 0 | 2 |
| UPDATE | 1 | 1 | 0 |
| GUARD | 5 | 5 | 0 |

## 用例覆盖说明

本套用例按分类覆盖的能力如下（不含 database 级管理语句）。

### 覆盖能力总览

**DDL / 元数据**（`DDL`）

- CREATE TABLE / CREATE TABLE IF NOT EXISTS（MergeTree）
- ALTER TABLE：ADD/DROP COLUMN、ADD INDEX bloom_filter
- TRUNCATE TABLE、DROP TABLE
- SHOW TABLES、DESCRIBE

**DML**（`DML`）

- INSERT 多行 / JSON 文本
- ALTER UPDATE（mutations_sync）/ DELETE（均带 WHERE）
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

- 整数族、Float32/Float64、Decimal
- String/FixedString、JSON 文本、Date/DateTime、Bool、Nullable
- JSONExtractString；无 FROM 与有 FROM 的 CAST 对照

**事务（设计差异）**（`TX`）

- BEGIN TRANSACTION / START TRANSACTION / COMMIT / ROLLBACK（Dataflow 对 clickhouse 设计返回 1064）

**裸 UPDATE（观察）**（`UPDATE`）

- ClickHouse 不支持裸 UPDATE；记两端现象

**预处理**（`PREPARE`）

- Prepare + Query（单/多参数）
- Prepare + Exec（ALTER UPDATE / INSERT）

**边界 / 异常**（`ERROR`）

- 唯一键冲突、NOT NULL、重复列、语法错误
- 不存在的表/列、类型错误、空结果集、0 行 DML
- Dataflow 允许范围内的 LIMIT / WHERE 边界成功路径

**函数 / 表达式**（`FUNC`）

- upper / length / ifNull / if / concat
- CAST；无 FROM 与有 FROM 对照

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
| `ddl-01` | DDL | CREATE TABLE compat_users ( id UInt64, name String, age Int32 DEFAULT 0, balance Decimal(18, 4) D... |
| `ddl-02` | DDL | CREATE TABLE compat_orders ( id UInt64, user_id UInt64, amount Decimal(12, 2), status String DEFA... |
| `ddl-03` | DDL | CREATE TABLE compat_types ( id Int32, c_tiny Int8, c_small Int16, c_int Int32, c_big Int64, c_flo... |
| `ddl-04` | DDL | CREATE TABLE IF NOT EXISTS compat_users ( id UInt64 ) ENGINE = MergeTree ORDER BY id |
| `ddl-05` | DDL | ALTER TABLE compat_users ADD INDEX idx_users_name name TYPE bloom_filter GRANULARITY 1 |
| `ddl-06` | DDL | ALTER TABLE compat_users ADD COLUMN email Nullable(String) |
| `ddl-07` | DDL | CREATE TABLE compat_empty (id UInt64, v String) ENGINE = MergeTree ORDER BY id |
| `ddl-08` | DDL | CREATE TABLE compat_child ( id UInt64, user_id UInt64, tag String ) ENGINE = MergeTree ORDER BY id |
| `dml-01` | DML | INSERT INTO compat_users (id, name, age, balance, profile, created_at, note, active) VALUES (1, '... |
| `dml-02` | DML | INSERT INTO compat_users (id, name, email, age, balance, profile, created_at, active) VALUES (4, ... |
| `dml-03` | DML | INSERT INTO compat_orders (id, user_id, amount, status, meta, created_at) VALUES (1, 1, 19.99, 'p... |
| `dml-04` | DML | INSERT INTO compat_types VALUES (1, 1, 2, 3, 4, 1.5, 2.5, 12.345, 'abcd', 'hello', '{"k":1}', '20... |
| `dml-05` | DML | INSERT INTO compat_child (id, user_id, tag) VALUES (1,1,'x'),(2,1,'y'),(3,2,'z'),(4,99,'orphan') |
| `dml-06` | DML | ALTER TABLE compat_users UPDATE balance = balance + 10.0000, updated_at = toDateTime('2025-06-01 ... |
| `dml-07` | DML | ALTER TABLE compat_orders UPDATE status = 'shipped' WHERE id = 2 SETTINGS mutations_sync = 1 |
| `dml-08` | DML | ALTER TABLE compat_users UPDATE note = NULL WHERE name = 'carol' SETTINGS mutations_sync = 1 |
| `dml-09` | DML | DELETE FROM compat_orders WHERE status = 'cancelled' |
| `dml-10` | DML | INSERT INTO compat_empty (id, v) VALUES (1, 'a') |
| `dml-11` | DML | DELETE FROM compat_empty WHERE id = 1 |
| `dml-12` | DML | INSERT INTO compat_orders (id, user_id, amount, status, created_at) SELECT 6, id, 1.00, 'new', to... |
| `dml-13` | DML | ALTER TABLE compat_orders UPDATE amount = amount * 2 WHERE status = 'new' SETTINGS mutations_sync... |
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
| `sel-10` | SELECT | SELECT 1 AS a, 'x' AS b, CAST(NULL AS Nullable(Int32)) AS c, 1.23 AS d LIMIT 1 |
| `sel-11` | SELECT | SELECT COUNT(*) AS cnt FROM compat_users LIMIT 1 |
| `sel-12` | SELECT | SELECT id, name FROM compat_users ORDER BY id LIMIT 2 OFFSET 1 |
| `sel-13` | SELECT | SELECT id, name, age, balance, profile, note FROM compat_users ORDER BY id LIMIT 10000 |
| `sel-14` | SELECT | SELECT id, user_id, amount, status, meta FROM compat_orders ORDER BY id LIMIT 10000 |
| `sel-15` | SELECT | SELECT COUNT(*) AS users, (SELECT COUNT(*) FROM compat_orders) AS orders FROM compat_users LIMIT 1 |
| `sel-16` | SELECT | SELECT id, amount, status FROM compat_orders WHERE status = 'new' ORDER BY id LIMIT 10000 |
| `sel-17` | SELECT | SELECT id, user_id FROM compat_child ORDER BY id LIMIT 10000 |
| `sel-18` | SELECT | 无 ORDER BY：多重集合比较 |
| `sel-19` | SELECT | 无 ORDER BY：多重集合比较 |
| `agg-01` | AGG | SELECT COUNT(*) AS c, SUM(balance) AS s, AVG(age) AS a, MIN(age) AS mn, MAX(age) AS mx FROM compa... |
| `agg-02` | AGG | SELECT user_id, COUNT(*) AS cnt, SUM(amount) AS total FROM compat_orders GROUP BY user_id ORDER B... |
| `agg-03` | AGG | SELECT user_id, COUNT(*) AS cnt FROM compat_orders GROUP BY user_id HAVING COUNT(*) > 1 ORDER BY ... |
| `agg-04` | AGG | SELECT status, round(AVG(amount), 2) AS avg_amt FROM compat_orders GROUP BY status ORDER BY statu... |
| `join-01` | JOIN | SELECT u.id, u.name, o.id AS oid, o.amount FROM compat_users AS u INNER JOIN compat_orders AS o O... |
| `join-02` | JOIN | SELECT u.id, u.name, o.id AS oid FROM compat_users AS u LEFT JOIN compat_orders AS o ON u.id = o.... |
| `join-03` | JOIN | SELECT o.id, o.user_id, u.name FROM compat_orders AS o RIGHT JOIN compat_users AS u ON u.id = o.u... |
| `join-04` | JOIN | SELECT id, name FROM compat_users WHERE id IN (SELECT user_id FROM compat_orders WHERE amount > 1... |
| `join-05` | JOIN | SELECT u.id, u.name, count(o.id) AS order_cnt FROM compat_users AS u LEFT JOIN compat_orders AS o... |
| `join-06` | JOIN | SELECT c.id, c.tag, u.name FROM compat_child AS c LEFT JOIN compat_users AS u ON c.user_id = u.id... |
| `type-01` | TYPE | SELECT id, c_tiny, c_small, c_int, c_big, c_float, c_double, c_dec FROM compat_types ORDER BY id ... |
| `type-02` | TYPE | SELECT id, hex(c_fixed) AS fixed_hex, c_string FROM compat_types ORDER BY id LIMIT 10000 |
| `type-03` | TYPE | SELECT id, c_json, toString(c_date) AS c_date, toString(c_datetime) AS c_datetime, c_bool, c_null... |
| `type-04` | TYPE | SELECT id, JSONExtractString(profile, 'role') AS role FROM compat_users WHERE profile IS NOT NULL... |
| `type-05` | TYPE | SELECT id, balance FROM compat_users WHERE balance = 110.5000 ORDER BY id LIMIT 10000 |
| `type-06` | TYPE | SELECT id, name FROM compat_users WHERE profile IS NULL ORDER BY id LIMIT 10000 |
| `type-07` | TYPE | 无 FROM：会话模式可能由 Dataflow 网关本地求值 |
| `type-08` | TYPE | 有 FROM：转发 ClickHouse |
| `tx-01` | TX | 直连 CH 通常 NOT_IMPLEMENTED；经 Dataflow 设计返回 1064 |
| `tx-02` | TX | ALTER TABLE compat_users UPDATE balance = balance + 1 WHERE id = 1 SETTINGS mutations_sync = 1 |
| `tx-03` | TX | SELECT balance FROM compat_users WHERE id = 1 LIMIT 1 |
| `tx-04` | TX | 无事务时直连也可能失败 |
| `tx-05` | TX | SELECT balance FROM compat_users WHERE id = 1 LIMIT 1 |
| `tx-06` | TX | 无匹配 BEGIN 时直连也可能失败 |
| `tx-07` | TX | 直连 CH 通常 NOT_IMPLEMENTED；经 Dataflow 设计返回 1064 |
| `prep-01` | PREPARE | SELECT id, name FROM compat_users WHERE id = ? LIMIT 1 |
| `prep-02` | PREPARE | SELECT id, name, age FROM compat_users WHERE name = ? AND age > ? LIMIT 1 |
| `prep-03` | PREPARE | ALTER TABLE compat_users UPDATE note = ? WHERE id = ? SETTINGS mutations_sync = 1 |
| `prep-04` | PREPARE | SELECT note FROM compat_users WHERE id = ? LIMIT 1 |
| `prep-05` | PREPARE | INSERT INTO compat_empty (id, v) VALUES (?, ?) |
| `err-01` | ERROR | id 类型错误，两端应失败 |
| `err-02` | ERROR | SELECT * FROM compat_no_such_table LIMIT 1 |
| `err-03` | ERROR | ALTER TABLE compat_users UPDATE no_such_col = 1 WHERE id = 1 SETTINGS mutations_sync = 1 |
| `err-04` | ERROR | SELEC id FROM compat_users LIMIT 1 |
| `err-05` | ERROR | 0 rows affected ok |
| `err-06` | ERROR | SELECT id FROM compat_users WHERE 1 = 0 ORDER BY id LIMIT 10000 |
| `err-07` | ERROR | 非 Nullable String 插 NULL |
| `err-08` | ERROR | duplicate column |
| `err-09` | ERROR | DROP TABLE compat_no_such_table |
| `err-10` | ERROR | LIMIT=max_query_limit 边界成功 |
| `err-11` | ERROR | 带 WHERE 的幂等 UPDATE |
| `err-12` | ERROR | 带 WHERE 的 0 行 DELETE |
| `err-13` | ERROR | LIMIT/OFFSET 在允许范围内 |
| `ddl-09` | DDL | ALTER TABLE compat_child DROP COLUMN tag |
| `ddl-10` | DDL | ALTER TABLE compat_child ADD COLUMN tag String DEFAULT '' |
| `ddl-11` | DDL | SHOW TABLES |
| `ddl-12` | DDL | DESCRIBE compat_users |
| `ddl-13` | DDL | CREATE TABLE compat_tmp_drop (id UInt64, v String) ENGINE = MergeTree ORDER BY id |
| `ddl-14` | DDL | DROP TABLE compat_tmp_drop |
| `ddl-15` | DDL | SHOW TABLES |
| `ddl-16` | DDL | TRUNCATE TABLE compat_empty |
| `fn-01` | FUNC | SELECT upper(name) AS n, length(name) AS l, ifNull(note, 'none') AS note FROM compat_users WHERE ... |
| `fn-02` | FUNC | SELECT id, if(age >= 30, 'senior', 'junior') AS g FROM compat_users ORDER BY id LIMIT 10000 |
| `fn-03` | FUNC | 无 FROM：网关本地求值 |
| `fn-04` | FUNC | 无 FROM：裸 CAST |
| `fn-05` | FUNC | 有 FROM：转发 ClickHouse |
| `fn-06` | FUNC | 有 FROM：转发 ClickHouse |
| `rw-01` | REWRITE | 非 USE name <stmt> 带库名限定：设计上不允许，不一致记为设计差异 |
| `rw-02` | REWRITE | 跨逻辑库名限定：设计上不允许/应拒绝，不一致记为设计差异 |
| `upd-01` | UPDATE | CH 不支持裸 UPDATE；Dataflow 预检放行后由远端失败，或守卫路径差异 |
| `guard-01` | GUARD | 无 LIMIT 的 SELECT |
| `guard-02` | GUARD | LIMIT 超过 max_query_limit |
| `guard-03` | GUARD | OFFSET 超过 max_query_offset |
| `guard-04` | GUARD | 无 WHERE 的 UPDATE |
| `guard-05` | GUARD | 无 WHERE 的 DELETE |

## ⚠️ ClickHouse vs Dataflow 会话模式 — 不一致明细

### ❌ [1] 【设计】`tx-01` (TX)

**原始 SQL**

```sql
BEGIN TRANSACTION
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_session=1064/42000
- 错误信息不一致: clickhouse="code: 48, message: Transactions are not supported" dataflow_session="You have an error in your SQL syntax near 'BEGIN'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.748
error_number=0 sql_state=
error_message=code: 48, message: Transactions are not supported
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.071
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'BEGIN'
```

---

### ❌ [2] 【设计】`tx-04` (TX)

**原始 SQL**

```sql
ROLLBACK
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_session=1064/42000
- 错误信息不一致: clickhouse="code: 649, message: There is no current transaction" dataflow_session="You have an error in your SQL syntax near 'ROLLBACK'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.982
error_number=0 sql_state=
error_message=code: 649, message: There is no current transaction
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.062
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'ROLLBACK'
```

---

### ❌ [3] 【设计】`tx-06` (TX)

**原始 SQL**

```sql
COMMIT
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_session=1064/42000
- 错误信息不一致: clickhouse="code: 649, message: There is no current transaction" dataflow_session="You have an error in your SQL syntax near 'COMMIT'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.796
error_number=0 sql_state=
error_message=code: 649, message: There is no current transaction
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.062
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'COMMIT'
```

---

### ❌ [4] 【设计】`tx-07` (TX)

**原始 SQL**

```sql
START TRANSACTION
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_session=1064/42000
- 错误信息不一致: clickhouse="code: 48, message: Transactions are not supported" dataflow_session="You have an error in your SQL syntax near 'START'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.595
error_number=0 sql_state=
error_message=code: 48, message: Transactions are not supported
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.063
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'START'
```

---

### ❌ [5] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_session=1064/42000
- 错误信息不一致: clickhouse="code: 62, message: Syntax error: failed at position 1 ('SELEC'): SELEC id FROM compat_users LIMIT 1. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE" dataflow_session="You have an error in your SQL syntax near 'SELEC'"

**ClickHouse 执行结果**

```
ok=false duration_ms=1.129
error_number=0 sql_state=
error_message=code: 62, message: Syntax error: failed at position 1 ('SELEC'): SELEC id FROM compat_users LIMIT 1. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.064
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

### ❌ [6] 【设计】`rw-01` (REWRITE)

**原始 SQL**

```sql
SELECT id, name FROM `clickhouse`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 成功/失败不一致: clickhouse_ok=false dataflow_session_ok=true
- 错误信息不一致: clickhouse="code: 81, message: Database clickhouse does not exist" dataflow_session=""

**ClickHouse 执行结果**

```
ok=false duration_ms=0.824
error_number=0 sql_state=
error_message=code: 81, message: Database clickhouse does not exist
```

**Dataflow 会话 执行结果**

```
ok=true duration_ms=4.110
rows_affected=0 last_insert_id=0
columns=[id name]
types=[UNSIGNED BIGINT TEXT]
rows(1)=[1, alice]
```

---

### ❌ [7] 【设计】`rw-02` (REWRITE)

**原始 SQL**

```sql
SELECT id FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 错误信息不一致: clickhouse="code: 81, message: Database mysql does not exist" dataflow_session="cross-database statement is not supported: 'mysql' is not the current database 'clickhouse'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.700
error_number=0 sql_state=
error_message=code: 81, message: Database mysql does not exist
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.083
error_number=1105 sql_state=HY000
error_message=cross-database statement is not supported: 'mysql' is not the current database 'clickhouse'
```

---

### ❌ [8] 【设计】`guard-01` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users
```

**具体差异**

- 成功/失败不一致: clickhouse_ok=true dataflow_session_ok=false
- 错误信息不一致: clickhouse="" dataflow_session="SELECT must have a LIMIT clause, limit is at most 10000"

**ClickHouse 执行结果**

```
ok=true duration_ms=1.950
rows_affected=0 last_insert_id=0
columns=[id]
types=[UInt64]
rows(5)=[1], [2], [3], [99], [4]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.234
error_number=1105 sql_state=HY000
error_message=SELECT must have a LIMIT clause, limit is at most 10000
```

---

### ❌ [9] 【设计】`guard-02` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 10001
```

**具体差异**

- 成功/失败不一致: clickhouse_ok=true dataflow_session_ok=false
- 错误信息不一致: clickhouse="" dataflow_session="LIMIT 10001 exceeds the maximum allowed 10000"

**ClickHouse 执行结果**

```
ok=true duration_ms=2.201
rows_affected=0 last_insert_id=0
columns=[id]
types=[UInt64]
rows(5)=[1], [2], [3], [4], [99]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.224
error_number=1105 sql_state=HY000
error_message=LIMIT 10001 exceeds the maximum allowed 10000
```

---

### ❌ [10] 【设计】`guard-03` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 1000001
```

**具体差异**

- 成功/失败不一致: clickhouse_ok=true dataflow_session_ok=false
- 错误信息不一致: clickhouse="" dataflow_session="OFFSET 1000001 exceeds the maximum allowed 1000000"

**ClickHouse 执行结果**

```
ok=true duration_ms=1.856
rows_affected=0 last_insert_id=0
columns=[id]
types=[UInt64]
rows(0)=[]
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.121
error_number=1105 sql_state=HY000
error_message=OFFSET 1000001 exceeds the maximum allowed 1000000
```

---

### ❌ [11] 【设计】`guard-04` (GUARD)

**原始 SQL**

```sql
UPDATE compat_users SET age = age
```

**具体差异**

- 错误信息不一致: clickhouse="code: 62, message: Syntax error: failed at position 1 ('UPDATE'): UPDATE compat_users SET age = age. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE" dataflow_session="UPDATE must have a WHERE clause"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.658
error_number=0 sql_state=
error_message=code: 62, message: Syntax error: failed at position 1 ('UPDATE'): UPDATE compat_users SET age = age. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.118
error_number=1105 sql_state=HY000
error_message=UPDATE must have a WHERE clause
```

---

### ❌ [12] 【设计】`guard-05` (GUARD)

**原始 SQL**

```sql
DELETE FROM compat_empty
```

**具体差异**

- 错误信息不一致: clickhouse="code: 62, message: Syntax error: failed at position 25 (end of query): . Expected one of: ON, WHERE" dataflow_session="DELETE must have a WHERE clause"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.578
error_number=0 sql_state=
error_message=code: 62, message: Syntax error: failed at position 25 (end of query): . Expected one of: ON, WHERE
```

**Dataflow 会话 执行结果**

```
ok=false duration_ms=0.094
error_number=1105 sql_state=HY000
error_message=DELETE must have a WHERE clause
```

---

## ⚠️ ClickHouse vs Dataflow 一次性模式 — 不一致明细

### ❌ [1] 【设计】`tx-01` (TX)

**原始 SQL**

```sql
BEGIN TRANSACTION
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_once=1064/42000
- 错误信息不一致: clickhouse="code: 48, message: Transactions are not supported" dataflow_once="You have an error in your SQL syntax near 'BEGIN'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.748
error_number=0 sql_state=
error_message=code: 48, message: Transactions are not supported
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.078
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'BEGIN'
```

---

### ❌ [2] 【设计】`tx-04` (TX)

**原始 SQL**

```sql
ROLLBACK
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_once=1064/42000
- 错误信息不一致: clickhouse="code: 649, message: There is no current transaction" dataflow_once="You have an error in your SQL syntax near 'ROLLBACK'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.982
error_number=0 sql_state=
error_message=code: 649, message: There is no current transaction
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.054
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'ROLLBACK'
```

---

### ❌ [3] 【设计】`tx-06` (TX)

**原始 SQL**

```sql
COMMIT
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_once=1064/42000
- 错误信息不一致: clickhouse="code: 649, message: There is no current transaction" dataflow_once="You have an error in your SQL syntax near 'COMMIT'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.796
error_number=0 sql_state=
error_message=code: 649, message: There is no current transaction
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.058
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'COMMIT'
```

---

### ❌ [4] 【设计】`tx-07` (TX)

**原始 SQL**

```sql
START TRANSACTION
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_once=1064/42000
- 错误信息不一致: clickhouse="code: 48, message: Transactions are not supported" dataflow_once="You have an error in your SQL syntax near 'START'"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.595
error_number=0 sql_state=
error_message=code: 48, message: Transactions are not supported
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.054
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'START'
```

---

### ❌ [5] `err-04` (ERROR)

**原始 SQL**

```sql
SELEC id FROM compat_users LIMIT 1
```

**具体差异**

- 错误码不一致: clickhouse=0/ dataflow_once=1064/42000
- 错误信息不一致: clickhouse="code: 62, message: Syntax error: failed at position 1 ('SELEC'): SELEC id FROM compat_users LIMIT 1. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE" dataflow_once="You have an error in your SQL syntax near 'SELEC'"

**ClickHouse 执行结果**

```
ok=false duration_ms=1.129
error_number=0 sql_state=
error_message=code: 62, message: Syntax error: failed at position 1 ('SELEC'): SELEC id FROM compat_users LIMIT 1. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.055
error_number=1064 sql_state=42000
error_message=You have an error in your SQL syntax near 'SELEC'
```

---

### ❌ [6] 【设计】`guard-01` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users
```

**具体差异**

- 成功/失败不一致: clickhouse_ok=true dataflow_once_ok=false
- 错误信息不一致: clickhouse="" dataflow_once="SELECT must have a LIMIT clause, limit is at most 10000"

**ClickHouse 执行结果**

```
ok=true duration_ms=1.950
rows_affected=0 last_insert_id=0
columns=[id]
types=[UInt64]
rows(5)=[1], [2], [3], [99], [4]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.093
error_number=1105 sql_state=HY000
error_message=SELECT must have a LIMIT clause, limit is at most 10000
```

---

### ❌ [7] 【设计】`guard-02` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 10001
```

**具体差异**

- 成功/失败不一致: clickhouse_ok=true dataflow_once_ok=false
- 错误信息不一致: clickhouse="" dataflow_once="LIMIT 10001 exceeds the maximum allowed 10000"

**ClickHouse 执行结果**

```
ok=true duration_ms=2.201
rows_affected=0 last_insert_id=0
columns=[id]
types=[UInt64]
rows(5)=[1], [2], [3], [4], [99]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.082
error_number=1105 sql_state=HY000
error_message=LIMIT 10001 exceeds the maximum allowed 10000
```

---

### ❌ [8] 【设计】`guard-03` (GUARD)

**原始 SQL**

```sql
SELECT id FROM compat_users ORDER BY id LIMIT 1 OFFSET 1000001
```

**具体差异**

- 成功/失败不一致: clickhouse_ok=true dataflow_once_ok=false
- 错误信息不一致: clickhouse="" dataflow_once="OFFSET 1000001 exceeds the maximum allowed 1000000"

**ClickHouse 执行结果**

```
ok=true duration_ms=1.856
rows_affected=0 last_insert_id=0
columns=[id]
types=[UInt64]
rows(0)=[]
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.068
error_number=1105 sql_state=HY000
error_message=OFFSET 1000001 exceeds the maximum allowed 1000000
```

---

### ❌ [9] 【设计】`guard-04` (GUARD)

**原始 SQL**

```sql
UPDATE compat_users SET age = age
```

**具体差异**

- 错误信息不一致: clickhouse="code: 62, message: Syntax error: failed at position 1 ('UPDATE'): UPDATE compat_users SET age = age. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE" dataflow_once="UPDATE must have a WHERE clause"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.658
error_number=0 sql_state=
error_message=code: 62, message: Syntax error: failed at position 1 ('UPDATE'): UPDATE compat_users SET age = age. Expected one of: Query, Query with output, EXPLAIN, EXPLAIN, SELECT query, possibly with UNION, list of union elements, SELECT query, subquery, possibly with UNION, SELECT subquery, SELECT query, WITH, FROM, SELECT, SHOW CREATE QUOTA query, SHOW CREATE, SHOW [FULL] [TEMPORARY] TABLES|DATABASES|CLUSTERS|CLUSTER|MERGES 'name' [[NOT] [I]LIKE 'str'] [LIMIT expr], SHOW, SHOW COLUMNS query, SHOW ENGINES query, SHOW ENGINES, SHOW FUNCTIONS query, SHOW FUNCTIONS, SHOW INDEXES query, SHOW SETTING query, SHOW SETTING, EXISTS or SHOW CREATE query, EXISTS, DESCRIBE FILESYSTEM CACHE query, DESCRIBE, DESC, DESCRIBE query, SHOW PROCESSLIST query, SHOW PROCESSLIST, CREATE TABLE or ATTACH TABLE query, CREATE, ATTACH, REPLACE, CREATE DATABASE query, CREATE VIEW query, CREATE DICTIONARY, CREATE LIVE VIEW query, CREATE WINDOW VIEW query, ALTER query, ALTER TABLE, ALTER TEMPORARY TABLE, ALTER DATABASE, RENAME query, RENAME DATABASE, RENAME TABLE, EXCHANGE TABLES, RENAME DICTIONARY, EXCHANGE DICTIONARIES, RENAME, DROP query, DROP, DETACH, TRUNCATE, UNDROP query, UNDROP, CHECK ALL TABLES, CHECK TABLE, KILL QUERY query, KILL, OPTIMIZE query, OPTIMIZE TABLE, WATCH query, WATCH, SHOW ACCESS query, SHOW ACCESS, ShowAccessEntitiesQuery, SHOW GRANTS query, SHOW GRANTS, SHOW PRIVILEGES query, SHOW PRIVILEGES, BACKUP or RESTORE query, BACKUP, RESTORE, INSERT query, INSERT INTO, USE query, USE, SET ROLE or SET DEFAULT ROLE query, SET ROLE DEFAULT, SET ROLE, SET DEFAULT ROLE, SET query, SET, SYSTEM query, SYSTEM, CREATE USER or ALTER USER query, ALTER USER, CREATE USER, CREATE ROLE or ALTER ROLE query, ALTER ROLE, CREATE ROLE, CREATE QUOTA or ALTER QUOTA query, ALTER QUOTA, CREATE QUOTA, CREATE ROW POLICY or ALTER ROW POLICY query, ALTER POLICY, ALTER ROW POLICY, CREATE POLICY, CREATE ROW POLICY, CREATE SETTINGS PROFILE or ALTER SETTINGS PROFILE query, ALTER SETTINGS PROFILE, ALTER PROFILE, CREATE SETTINGS PROFILE, CREATE PROFILE, CREATE FUNCTION query, DROP FUNCTION query, CREATE NAMED COLLECTION, DROP NAMED COLLECTION query, Alter NAMED COLLECTION query, ALTER, CREATE INDEX query, DROP INDEX query, DROP access entity query, MOVE access entity query, MOVE, GRANT or REVOKE query, REVOKE, GRANT, EXTERNAL DDL query, EXTERNAL DDL FROM, TCL query, BEGIN TRANSACTION, START TRANSACTION, COMMIT, ROLLBACK, SET TRANSACTION SNAPSHOT, Delete query, DELETE
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.062
error_number=1105 sql_state=HY000
error_message=UPDATE must have a WHERE clause
```

---

### ❌ [10] 【设计】`guard-05` (GUARD)

**原始 SQL**

```sql
DELETE FROM compat_empty
```

**具体差异**

- 错误信息不一致: clickhouse="code: 62, message: Syntax error: failed at position 25 (end of query): . Expected one of: ON, WHERE" dataflow_once="DELETE must have a WHERE clause"

**ClickHouse 执行结果**

```
ok=false duration_ms=0.578
error_number=0 sql_state=
error_message=code: 62, message: Syntax error: failed at position 25 (end of query): . Expected one of: ON, WHERE
```

**Dataflow 一次性 执行结果**

```
ok=false duration_ms=0.076
error_number=1105 sql_state=HY000
error_message=DELETE must have a WHERE clause
```

---

## ⚠️ Dataflow 会话 vs 一次性 — 模式间差异明细

### ❌ [1] 【设计】`rw-01` (REWRITE)

**原始 SQL**

```sql
SELECT id, name FROM `clickhouse`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 成功/失败不一致: dataflow_session_ok=true dataflow_once_ok=false
- 错误信息不一致: dataflow_session="" dataflow_once="code: 81, message: Database clickhouse does not exist"

**会话模式 执行结果**

```
ok=true duration_ms=4.110
rows_affected=0 last_insert_id=0
columns=[id name]
types=[UNSIGNED BIGINT TEXT]
rows(1)=[1, alice]
```

**一次性模式 执行结果**

```
ok=false duration_ms=1.474
error_number=1105 sql_state=HY000
error_message=code: 81, message: Database clickhouse does not exist
```

---

### ❌ [2] 【设计】`rw-02` (REWRITE)

**原始 SQL**

```sql
SELECT id FROM `mysql`.`compat_users` WHERE id = 1 LIMIT 1
```

**具体差异**

- 错误信息不一致: dataflow_session="cross-database statement is not supported: 'mysql' is not the current database 'clickhouse'" dataflow_once="code: 81, message: Database mysql does not exist"

**会话模式 执行结果**

```
ok=false duration_ms=0.083
error_number=1105 sql_state=HY000
error_message=cross-database statement is not supported: 'mysql' is not the current database 'clickhouse'
```

**一次性模式 执行结果**

```
ok=false duration_ms=0.932
error_number=1105 sql_state=HY000
error_message=code: 81, message: Database mysql does not exist
```

---

