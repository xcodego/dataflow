# MongoDB vs Dataflow SQL 兼容性测试报告

- 生成时间: 2026-12-04T19:23:41+08:00
- 总测试用例数: **51**（主对比 45，守卫 6，观察 0；直连 SkipDirect 16）
- MongoDB Shared（mongos）直连成功/失败/跳过: **32** / **3** / **16**
- Dataflow 会话模式成功/失败: **40** / **11**
- Dataflow 一次性模式成功/失败: **40** / **11**
- MongoDB vs 会话模式 完全一致/不一致: **51** / **0**（不一致中「设计差异」0 / 「产品缺陷」0）
- MongoDB vs 一次性模式 完全一致/不一致: **51** / **0**（不一致中「设计差异」0 / 「产品缺陷」0）
- 会话 vs 一次性 完全一致/不一致: **51** / **0**（不一致中「设计差异」0 / 「产品缺陷」0）
- 守卫/观察用例: **6**（不一致时计入明细并以设计差异标记）

## 测试说明

- 三轮逻辑用例集相同；Dataflow 两轮语句文本完全一致。
- **MongoDB Shared（mongos）直连**：官方 Go driver 语义等价操作；`SkipDirect` 不参与直连对比。
- Dataflow **会话模式**：连接后 `USE mongo_shared`，再执行语句。
- Dataflow **一次性模式**：会话先 `USE` 到非 mongo 库（默认 `mysql`），每条写成 `USE mongo_shared <stmt>`；执行后校验 `DATABASE()` 仍不是 mongo。
- 无 `ORDER BY` 按多重集合比较；带确定性 `ORDER BY` 按顺序比较。
- **错误码映射**：集合不存在（SHOW/DROP）→ 1146；重复 `_id` → 1062；其余 → 1105；语法 → 1064。
- **守卫 / 观察**：无 LIMIT / 超限 / 无 WHERE 等为设计限制；**全部参与对比**，不一致计入 mismatch 并标记为「设计差异」。
- **SHOW**：忽略 `USE name` 前缀；一次性模式 SHOW 不纳入对比。
- 连接均关闭 TLS；密码 / URI 仅通过 flag 传入，不写入本报告。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 | 跳过 |
|---|---:|---:|---:|---:|---:|
| MongoDB Shared（mongos）直连 | 237.334 | 4.654 | 32 | 3 | 16 |
| Dataflow 会话 | 132.045 | 2.589 | 40 | 11 | 0 |
| Dataflow 一次性 | 190.201 | 3.729 | 40 | 11 | 0 |

## 不一致原因汇总（MongoDB vs Dataflow 会话模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| （无） | 0 |

## 不一致原因汇总（MongoDB vs Dataflow 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| （无） | 0 |

## 不一致原因汇总（Dataflow 会话 vs 一次性）

| 差异类型 | 涉及用例数 |
|---|---:|
| （无） | 0 |

### 差异细分（会话模式）

- 仅结果集列形态/列名不同、载荷等价: **0**
- 两端都成功但载荷不同: **0**

## 主要发现

1. **采样列 / SHOW**：见分类统计与 SkipDirect 的 SHOW COLUMNS/CREATE。
2. **DML**：INSERT 自动建集合；UPDATE/DELETE 后可读（upd-02/del-02）。
3. **`_id` 语义**：重复 _id（ins-04）→ 符合预期；sel-12 可用 `_id`。
4. **MATCH / LIKE**：sel-07 MATCH；sel-13 LIKE。
5. **聚合与 LIMIT**：agg-* 无 LIMIT 放行；grd-01 → 符合预期。
6. **转发守卫**：grd-04/05 → 符合预期 / 符合预期。
7. **shell**：sh-02 countDocuments；sh-04/05 updateOne 后 SQL 可见。
8. **载荷一致性**：MongoDB vs 会话不一致 0（设计差异 0 / 产品缺陷 0）；会话 vs 一次性不一致 0（设计差异 0 / 产品缺陷 0）。

## 分类统计（MongoDB vs 会话模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 9 | 9 | 0 |
| INSERT | 4 | 4 | 0 |
| SELECT | 13 | 13 | 0 |
| AGG | 4 | 4 | 0 |
| UPDATE | 2 | 2 | 0 |
| DELETE | 2 | 2 | 0 |
| SHELL | 5 | 5 | 0 |
| ERROR | 6 | 6 | 0 |
| GUARD | 6 | 6 | 0 |

## 分类统计（会话 vs 一次性）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| DDL | 9 | 9 | 0 |
| INSERT | 4 | 4 | 0 |
| SELECT | 13 | 13 | 0 |
| AGG | 4 | 4 | 0 |
| UPDATE | 2 | 2 | 0 |
| DELETE | 2 | 2 | 0 |
| SHELL | 5 | 5 | 0 |
| ERROR | 6 | 6 | 0 |
| GUARD | 6 | 6 | 0 |

## 不一致明细（MongoDB vs 会话）

（无）

## 不一致明细（会话 vs 一次性）

（无）

## 守卫 / 观察用例汇总（设计差异，已计入不一致明细）

- `grd-01` (GUARD): 无 LIMIT → 1105
  - session: ok=false err=1105 SELECT must have a LIMIT clause, limit is at most 10000
- `grd-02` (GUARD): 超大 LIMIT → 1105
  - session: ok=false err=1105 LIMIT 10001 exceeds the maximum allowed 10000
- `grd-03` (GUARD): 超大 OFFSET → 1105
  - session: ok=true err=0 
- `grd-04` (GUARD): 无 WHERE UPDATE → 1105
  - session: ok=false err=1105 UPDATE must have a WHERE clause
- `grd-05` (GUARD): 无 WHERE DELETE → 1105
  - session: ok=false err=1105 DELETE must have a WHERE clause
- `grd-06` (GUARD): JOIN 不支持
  - session: ok=false err=1064 You have an error in your SQL syntax near 'a'

