# Elasticsearch vs Dataflow SQL 兼容性测试报告

- 生成时间: 2026-12-04T18:41:34+08:00
- 总测试用例数: **52**（主对比 44，守卫 6，观察 2；直连 SkipDirect 12）
- Elasticsearch 直连成功/失败/跳过: **35** / **5** / **12**
- Dataflow 会话模式成功/失败: **37** / **15**
- Dataflow 一次性模式成功/失败: **37** / **15**
- Elasticsearch vs 会话模式 完全一致/不一致: **47** / **5**（不一致中「设计差异」0 / 「产品缺陷」5）
- Elasticsearch vs 一次性模式 完全一致/不一致: **47** / **5**（不一致中「设计差异」0 / 「产品缺陷」5）
- 会话 vs 一次性 完全一致/不一致: **52** / **0**（不一致中「设计差异」0 / 「产品缺陷」0）
- 守卫/观察用例: **8**（不一致时计入明细并以设计差异标记）

## 测试说明

- 三轮逻辑用例集相同；Dataflow 两轮 SQL 文本完全一致。
- **Elasticsearch 直连**：REST 语义等价操作（无原生 MySQL SQL）；`SkipDirect` 用例不参与直连对比。
- Dataflow **会话模式**：连接后 `USE elasticsearch`，再执行 SQL。
- Dataflow **一次性模式**：会话先 `USE` 到非 elasticsearch 库（默认 `mysql`），每条写成 `USE elasticsearch <stmt>`；执行后校验 `DATABASE()` 仍不是 elasticsearch。
- INSERT 后两侧均 `_refresh`，避免 refresh 间隔误判。
- 无 `ORDER BY` 按多重集合比较；带确定性 `ORDER BY` 按顺序比较。
- **错误码映射**：索引不存在 → 1146；未知列 → 1054；重复 `_id` → 1062；其余 ES/网关错误 → 1105；语法 → 1064。
- 错误信息（含两端同为 1064）一律比较并报告差异；**仅列名/类型形态不同、载荷等价**记 `shape_only`（仍计入不一致）。
- **守卫 / 观察**：无 LIMIT / 超限 / 无 WHERE 的 UPDATE·DELETE / JOIN 等为设计限制；**全部参与对比**，不一致计入 mismatch 并标记为「设计差异」。
- **SHOW**：网关忽略 `USE name` 前缀、按会话库转调；一次性模式（会话≠elasticsearch）的 SHOW 不纳入对比。
- 连接均关闭 TLS；密码仅通过 flag 传入，不写入本报告。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 | 跳过 |
|---|---:|---:|---:|---:|---:|
| Elasticsearch 直连 | 1935.847 | 37.228 | 35 | 5 | 12 |
| Dataflow 会话 | 1082.697 | 20.821 | 37 | 15 | 0 |
| Dataflow 一次性 | 905.061 | 17.405 | 37 | 15 | 0 |

## 不一致原因汇总（Elasticsearch vs Dataflow 会话模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| errmsg_mismatch | 5 |

## 不一致原因汇总（Elasticsearch vs Dataflow 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| errmsg_mismatch | 5 |

## 不一致原因汇总（Dataflow 会话 vs 一次性）

| 差异类型 | 涉及用例数 |
|---|---:|
| （无） | 0 |

### 差异细分（会话模式）

- 仅结果集列形态/列名不同、载荷等价: **0**
- 两端都成功但载荷不同: **0**

## 主要发现

1. **DDL / mapping**：CREATE/ALTER/SHOW 主路径见分类统计；直连与会话差异见明细。
2. **DML 可见性**：INSERT + refresh 后 SELECT；UPDATE/DELETE 后可见（upd-02/del-02）。
3. **`_id` 语义**：重复 _id（ins-04）→ 符合预期；观察项 obs-01/02 见守卫节。
4. **MATCH / LIKE**：sel-07 MATCH；err-04 text LIKE → 符合预期。
5. **聚合与 LIMIT**：agg-* 无 LIMIT 放行；grd-01 无 LIMIT → 符合预期。
6. **转发守卫**：grd-04/05 无 WHERE → 符合预期 / 符合预期。
7. **载荷一致性**：Elasticsearch vs 会话不一致 5 条（设计差异 0 / 产品缺陷 5）。
8. **双路径一致性**：会话 vs 一次性不一致 0 条（设计差异 0 / 产品缺陷 0）。

## 分类统计（Elasticsearch vs 会话模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 14 | 14 | 0 |
| INSERT | 4 | 3 | 1 |
| SELECT | 12 | 12 | 0 |
| AGG | 4 | 4 | 0 |
| UPDATE | 2 | 2 | 0 |
| DELETE | 2 | 2 | 0 |
| ERROR | 6 | 2 | 4 |
| OBSERVE | 2 | 2 | 0 |
| GUARD | 6 | 6 | 0 |

## 分类统计（会话 vs 一次性）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 14 | 14 | 0 |
| INSERT | 4 | 4 | 0 |
| SELECT | 12 | 12 | 0 |
| AGG | 4 | 4 | 0 |
| UPDATE | 2 | 2 | 0 |
| DELETE | 2 | 2 | 0 |
| ERROR | 6 | 6 | 0 |
| OBSERVE | 2 | 2 | 0 |
| GUARD | 6 | 6 | 0 |

## 不一致明细（Elasticsearch vs 会话）

### `ins-04` (INSERT) **[产品缺陷]**

- SQL: `INSERT INTO compat_elasticsearch_users (_id, name, age) VALUES ('carol', 'Dup', 1)`
- 差异: 错误信息不一致: elasticsearch="Duplicate entry for key '_id'" dataflow_session="Duplicate entry for key '_id' at row 1 (0 rows written)"
- tags: errmsg_mismatch
- 直连: ok=false err=1062 msg="Duplicate entry for key '_id'" rows=0
- 会话: ok=false err=1062 msg="Duplicate entry for key '_id' at row 1 (0 rows written)" rows=0

### `err-01` (ERROR) **[产品缺陷]**

- SQL: `SELECT name FROM compat_elasticsearch_no_such LIMIT 5`
- 差异: 错误信息不一致: elasticsearch="Table 'compat_elasticsearch_no_such' doesn't exist" dataflow_session="Table 'elasticsearch.compat_elasticsearch_no_such' doesn't exist"
- tags: errmsg_mismatch
- 直连: ok=false err=1146 msg="Table 'compat_elasticsearch_no_such' doesn't exist" rows=0
- 会话: ok=false err=1146 msg="Table 'elasticsearch.compat_elasticsearch_no_such' doesn't exist" rows=0

### `err-02` (ERROR) **[产品缺陷]**

- SQL: `SELECT no_col FROM compat_elasticsearch_users LIMIT 5`
- 差异: 错误信息不一致: elasticsearch="Unknown column" dataflow_session="Unknown column 'no_col' in 'field list'"
- tags: errmsg_mismatch
- 直连: ok=false err=1054 msg="Unknown column" rows=0
- 会话: ok=false err=1054 msg="Unknown column 'no_col' in 'field list'" rows=0

### `err-03` (ERROR) **[产品缺陷]**

- SQL: `SELECT name FROM compat_elasticsearch_users WHERE no_col = 1 LIMIT 5`
- 差异: 错误信息不一致: elasticsearch="Unknown column" dataflow_session="Unknown column 'no_col' in 'where clause'"
- tags: errmsg_mismatch
- 直连: ok=false err=1054 msg="Unknown column" rows=0
- 会话: ok=false err=1054 msg="Unknown column 'no_col' in 'where clause'" rows=0

### `err-04` (ERROR) **[产品缺陷]**

- SQL: `SELECT level FROM compat_elasticsearch_logs WHERE msg LIKE '%hello%' LIMIT 5`
- 差异: 错误信息不一致: elasticsearch="LIKE is not supported on text field" dataflow_session="LIKE is not supported on text field 'msg', use MATCH"
- tags: errmsg_mismatch
- 直连: ok=false err=1105 msg="LIKE is not supported on text field" rows=0
- 会话: ok=false err=1105 msg="LIKE is not supported on text field 'msg', use MATCH" rows=0

## 不一致明细（会话 vs 一次性）

（无）

## 守卫 / 观察用例汇总（设计差异，已计入不一致明细）

- `obs-01` (OBSERVE): _id 不能出现在 SELECT 列表
  - session: ok=false err=1054 Unknown column '_id' in 'field list'
- `obs-02` (OBSERVE): _id 不能出现在 WHERE
  - session: ok=false err=1054 Unknown column '_id' in 'where clause'
- `grd-01` (GUARD): 无 LIMIT → 1105
  - session: ok=false err=1105 SELECT must have a LIMIT clause, limit is at most 10000
- `grd-02` (GUARD): 超大 LIMIT → 1105
  - session: ok=false err=1105 LIMIT 10001 exceeds the maximum allowed 10000
- `grd-03` (GUARD): 超大 OFFSET → 1105
  - session: ok=false err=1105 search on database 'elasticsearch': elasticsearch responded 400 Bad Request: {"error":{"root_cause":[{"type":"illegal_argument_exception","reason":"Result window is too large, from + size must be less than or equal to: [10000] but was [100001]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting."}],"type":"search_phase_execution_exception","reason":"all shards failed","phase":"query","grouped":true,"failed_shards":[{"shard":0,"index":"compat_elasticsearch_users","node":"CZd2MVu1Txi1M4GkJO7fDQ","reason":{"type":"illegal_argument_exception","reason":"Result window is too large, from + size must be less than or equal to: [10000] but was [100001]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting."}}],"caused_by":{"type":"illegal_argument_exception","reason":"Result window is too large, from + size must be less than or equal to: [10000] but was [100001]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting.","caused_by":{"type":"illegal_argument_exception","reason":"Result window is too large, from + size must be less than or equal to: [10000] but was [100001]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting."}}},"status":400}
- `grd-04` (GUARD): 无 WHERE UPDATE → 1105
  - session: ok=false err=1105 UPDATE must have a WHERE clause
- `grd-05` (GUARD): 无 WHERE DELETE → 1105
  - session: ok=false err=1105 DELETE must have a WHERE clause
- `grd-06` (GUARD): JOIN 不支持
  - session: ok=false err=1054 Unknown column 'a.name' in 'field list'

