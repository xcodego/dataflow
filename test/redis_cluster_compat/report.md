# Redis Cluster vs Dataflow 命令兼容性测试报告

- 生成时间: 2026-12-04T19:21:13+08:00
- 总测试用例数: **107**
- Redis Cluster 直连成功/失败: **100** / **7**
- Dataflow 会话模式成功/失败: **95** / **12**
- Dataflow 一次性模式成功/失败: **95** / **12**
- Redis vs 会话模式 完全一致/不一致: **99** / **8**（不一致中「设计差异」5 / 「产品缺陷」3）
- Redis vs 一次性模式 完全一致/不一致: **98** / **9**（不一致中「设计差异」5 / 「产品缺陷」4）
- 会话 vs 一次性 完全一致/不一致: **106** / **1**（不一致中「设计差异」0 / 「产品缺陷」1）
- 守卫用例（设计差异，已计入不一致）: **7**

## 测试说明

- 三轮使用完全相同的 Redis 命令集；每轮前用各主节点 `SCAN MATCH compat:{c}:*` + `DEL` 清理（禁止 `FLUSHDB`）。
- Dataflow **会话模式**：连接后 `USE redis_cluster`，再执行命令。
- Dataflow **一次性模式**：会话先 `USE` 到非 redis 库（默认 `mysql`），每条写成 `USE redis_cluster <cmd>`；执行后校验 `DATABASE()` 仍不是 redis。
- 直连结果按与 Dataflow 相同的规则表格化（`result` / `key`+`value` / SCAN 列），再比较载荷。
- 无序集合（`SMEMBERS`/`SINTER`）按多重集合比较；`HGETALL`/`LRANGE`/`ZRANGE` 等按顺序比较。
- SCAN 族：比较本页元素多重集合与 `cursor=0` 结束条件，不要求游标数值逐步一致。
- **错误码映射**：直连 Redis 执行错误（如 WRONGTYPE）对照 Dataflow **1105**；未知命令 / arity 对照 **1064**；超 `max_redis_count` 为 **1105**。
- 错误信息（含两端同为 1064）一律比较并报告差异。
- **守卫**：超 `max_redis_count` 等为 Dataflow 正常设计；**全部参与对比**，不一致计入 mismatch 并标记为「设计差异」。本轮不测 `KEYS`/管理命令/阻塞命令/SQL。
- **HMGET/MGET NULL**：直连保留 `value=NULL` 行参与对比；若与 Dataflow 包装不同则报告为不一致。
- 连接均关闭 TLS；密码仅通过 flag 传入，不写入本报告。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |
|---|---:|---:|---:|---:|
| Redis Cluster 直连 | 21.246 | 0.199 | 100 | 7 |
| Dataflow 会话 | 30.969 | 0.289 | 95 | 12 |
| Dataflow 一次性 | 28.852 | 0.270 | 95 | 12 |

## 不一致原因汇总（Redis vs Dataflow 会话模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 成功/失败不一致 | 5 |
| 错误码不一致 | 5 |
| 结果集不一致 | 2 |
| 错误信息不一致 | 1 |

## 不一致原因汇总（Redis vs Dataflow 一次性模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| 成功/失败不一致 | 5 |
| 错误码不一致 | 5 |
| 结果集不一致 | 3 |
| 错误信息不一致 | 1 |

## 不一致原因汇总（Dataflow 会话 vs 一次性）

| 差异类型 | 涉及用例数 |
|---|---:|
| 结果集不一致 | 1 |

### 差异细分（会话模式）

- 仅结果集列形态/列名不同、载荷等价: **0**
- 两端都成功但载荷不同: **2**

## 主要发现

1. **结果集列形态**：普通命令单列 `result`；`HGETALL`/`MGET`/`HMGET`/`SMISMEMBER`/`WITHSCORES` 为 `key`/`value`；SCAN 族列名符合文档。
2. **NULL / 缺失语义**：`GET` 不存在为零行；`MGET`/`HMGET` 的 NULL 槽位按实际行集比较（差异计入不一致）；`SMISMEMBER` 对缺失成员返回 `0`。
3. **元素数守卫**：超 `max_redis_count` 返回 1105；上限内 `HGETALL`/`LRANGE`/`ZRANGE`/`SCAN COUNT` 放行。
4. **禁用命令**：本轮不测（`KEYS`/管理命令由网关屏蔽，不纳入回归用例）。
5. **SQL 误发**：本轮不测（redis 路径不做 SQL 翻译，不发 SQL 语句）。
6. **阻塞命令**：本轮不测（Dataflow 不支持阻塞类命令）。
7. **引号与参数**：含空格的 "v v"/'v v' 与含 # 参数与直连一致。
8. **载荷一致性**：允许范围内仍有 **2** 条载荷不一致（总 payload_diff 标记 2，含守卫设计差异）。

## 分类统计（Redis vs 会话模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| STRING | 23 | 22 | 1 |
| HASH | 13 | 12 | 1 |
| LIST | 10 | 10 | 0 |
| SET | 10 | 10 | 0 |
| ZSET | 12 | 12 | 0 |
| KEY | 11 | 11 | 0 |
| SCAN | 10 | 10 | 0 |
| LIMIT_OK | 4 | 4 | 0 |
| ERROR | 7 | 6 | 1 |
| GUARD | 7 | 2 | 5 |

## 分类统计（Redis vs 一次性模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| STRING | 23 | 22 | 1 |
| HASH | 13 | 12 | 1 |
| LIST | 10 | 10 | 0 |
| SET | 10 | 10 | 0 |
| ZSET | 12 | 12 | 0 |
| KEY | 11 | 11 | 0 |
| SCAN | 10 | 9 | 1 |
| LIMIT_OK | 4 | 4 | 0 |
| ERROR | 7 | 6 | 1 |
| GUARD | 7 | 2 | 5 |

## 分类统计（会话 vs 一次性）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| STRING | 23 | 23 | 0 |
| HASH | 13 | 13 | 0 |
| LIST | 10 | 10 | 0 |
| SET | 10 | 10 | 0 |
| ZSET | 12 | 12 | 0 |
| KEY | 11 | 11 | 0 |
| SCAN | 10 | 9 | 1 |
| LIMIT_OK | 4 | 4 | 0 |
| ERROR | 7 | 7 | 0 |
| GUARD | 7 | 7 | 0 |

## 用例覆盖说明

| ID | 分类 | 说明 |
|---|---|---|
| `str-01` | STRING | SET compat:{c}:str:a hello |
| `str-02` | STRING | GET compat:{c}:str:a |
| `str-03` | STRING | 双引号含空格 |
| `str-04` | STRING | GET compat:{c}:str:space |
| `str-05` | STRING | 单引号含空格 |
| `str-06` | STRING | GET compat:{c}:str:sq |
| `str-07` | STRING | 参数含 #，redis 路径不得当注释剥掉 |
| `str-08` | STRING | GET compat:{c}:str:hash#tag |
| `str-09` | STRING | MSET compat:{c}:str:m1 one compat:{c}:str:m2 two compat:{c}:str:m3 three |
| `str-10` | STRING | 部分缺失，value=NULL 行应省略 |
| `str-11` | STRING | APPEND compat:{c}:str:a _world |
| `str-12` | STRING | STRLEN compat:{c}:str:a |
| `str-13` | STRING | GET compat:{c}:str:a |
| `str-14` | STRING | SET compat:{c}:str:n 10 |
| `str-15` | STRING | INCR compat:{c}:str:n |
| `str-16` | STRING | DECR compat:{c}:str:n |
| `str-17` | STRING | SETNX compat:{c}:str:nx first |
| `str-18` | STRING | SETNX compat:{c}:str:nx second |
| `str-19` | STRING | GET compat:{c}:str:nx |
| `str-20` | STRING | SET compat:{c}:str:gd bye |
| `str-21` | STRING | GETDEL compat:{c}:str:gd |
| `str-22` | STRING | 已删除 → 零行 |
| `str-23` | STRING | 不存在 → 零行 |
| `hash-01` | HASH | HSET compat:{c}:hash:h f1 v1 f2 v2 f3 v3 |
| `hash-02` | HASH | HGET compat:{c}:hash:h f2 |
| `hash-03` | HASH | 缺失 field 省略 |
| `hash-04` | HASH | HGETALL compat:{c}:hash:h |
| `hash-05` | HASH | HEXISTS compat:{c}:hash:h f1 |
| `hash-06` | HASH | HEXISTS compat:{c}:hash:h no |
| `hash-07` | HASH | HLEN compat:{c}:hash:h |
| `hash-08` | HASH | HINCRBY compat:{c}:hash:h cnt 5 |
| `hash-09` | HASH | HINCRBY compat:{c}:hash:h cnt 3 |
| `hash-10` | HASH | HGET compat:{c}:hash:h cnt |
| `hash-11` | HASH | HDEL compat:{c}:hash:h f2 |
| `hash-12` | HASH | HGETALL compat:{c}:hash:h |
| `hash-13` | HASH | 已删 field → 零行 |
| `list-01` | LIST | LPUSH compat:{c}:list:l c b a |
| `list-02` | LIST | RPUSH compat:{c}:list:l d e |
| `list-03` | LIST | LRANGE compat:{c}:list:l 0 -1 |
| `list-04` | LIST | LLEN compat:{c}:list:l |
| `list-05` | LIST | LINDEX compat:{c}:list:l 0 |
| `list-06` | LIST | LINDEX compat:{c}:list:l 2 |
| `list-07` | LIST | LPOP compat:{c}:list:l |
| `list-08` | LIST | RPOP compat:{c}:list:l |
| `list-09` | LIST | LRANGE compat:{c}:list:l 0 -1 |
| `list-10` | LIST | 上限内小范围 |
| `set-01` | SET | SADD compat:{c}:set:s a b c d |
| `set-02` | SET | SADD compat:{c}:set:t c d e |
| `set-03` | SET | SMEMBERS compat:{c}:set:s |
| `set-04` | SET | SISMEMBER compat:{c}:set:s a |
| `set-05` | SET | SISMEMBER compat:{c}:set:s z |
| `set-06` | SET | 不存在成员仍返回 value=0 |
| `set-07` | SET | SCARD compat:{c}:set:s |
| `set-08` | SET | SINTER compat:{c}:set:s compat:{c}:set:t |
| `set-09` | SET | SREM compat:{c}:set:s b |
| `set-10` | SET | SMEMBERS compat:{c}:set:s |
| `zset-01` | ZSET | ZADD compat:{c}:zset:z 1 a 2 b 3 c 4 d 5 e |
| `zset-02` | ZSET | ZCARD compat:{c}:zset:z |
| `zset-03` | ZSET | ZSCORE compat:{c}:zset:z c |
| `zset-04` | ZSET | ZCOUNT compat:{c}:zset:z 2 4 |
| `zset-05` | ZSET | ZRANGE compat:{c}:zset:z 0 -1 |
| `zset-06` | ZSET | ZRANGE compat:{c}:zset:z 0 -1 WITHSCORES |
| `zset-07` | ZSET | ZREVRANGE compat:{c}:zset:z 0 2 |
| `zset-08` | ZSET | ZRANGEBYSCORE compat:{c}:zset:z 2 4 |
| `zset-09` | ZSET | ZRANGEBYSCORE compat:{c}:zset:z 1 5 LIMIT 1 2 |
| `zset-10` | ZSET | ZRANGEBYSCORE compat:{c}:zset:z 1 5 WITHSCORES LIMIT 0 3 |
| `zset-11` | ZSET | ZREM compat:{c}:zset:z b |
| `zset-12` | ZSET | ZRANGE compat:{c}:zset:z 0 -1 WITHSCORES |
| `key-01` | KEY | EXISTS compat:{c}:str:a compat:{c}:nope |
| `key-02` | KEY | TYPE compat:{c}:str:a |
| `key-03` | KEY | TYPE compat:{c}:hash:h |
| `key-04` | KEY | TYPE compat:{c}:list:l |
| `key-05` | KEY | TYPE compat:{c}:set:s |
| `key-06` | KEY | TYPE compat:{c}:zset:z |
| `key-07` | KEY | SET compat:{c}:ttl:k temp |
| `key-08` | KEY | EXPIRE compat:{c}:ttl:k 60 |
| `key-09` | KEY | TTL 为动态值，对比时放宽为同号段 |
| `key-10` | KEY | DEL compat:{c}:ttl:k |
| `key-11` | KEY | EXISTS compat:{c}:ttl:k |
| `scan-01` | SCAN | SET compat:{c}:scan:k1 v1 |
| `scan-02` | SCAN | SET compat:{c}:scan:k2 v2 |
| `scan-03` | SCAN | SET compat:{c}:scan:other x |
| `scan-04` | SCAN | SCAN 0 MATCH compat:{c}:scan:k* COUNT 100 |
| `scan-05` | SCAN | HSET compat:{c}:scan:h a 1 b 2 c 3 |
| `scan-06` | SCAN | HSCAN compat:{c}:scan:h 0 MATCH * COUNT 100 |
| `scan-07` | SCAN | SADD compat:{c}:scan:s m1 m2 m3 |
| `scan-08` | SCAN | SSCAN compat:{c}:scan:s 0 MATCH * COUNT 100 |
| `scan-09` | SCAN | ZADD compat:{c}:scan:z 1 x 2 y 3 z |
| `scan-10` | SCAN | ZSCAN compat:{c}:scan:z 0 MATCH * COUNT 100 |
| `limit-ok-01` | LIMIT_OK | 字段数远小于 max_redis_count |
| `limit-ok-02` | LIMIT_OK | LRANGE compat:{c}:list:l 0 10 |
| `limit-ok-03` | LIMIT_OK | ZRANGE compat:{c}:zset:z 0 10 |
| `limit-ok-04` | LIMIT_OK | SCAN 0 MATCH compat:{c}:scan:* COUNT 10 |
| `err-01` | ERROR | arity 不足 |
| `err-02` | ERROR | arity 不足 |
| `err-03` | ERROR | 未知命令 |
| `err-04` | ERROR | WRONGTYPE：对 string 做 hash 操作 |
| `err-05` | ERROR | WRONGTYPE |
| `err-06` | ERROR | WRONGTYPE |
| `err-07` | ERROR | WRONGTYPE |
| `guard-01` | GUARD | 写入 1001 字段供超限 HGETALL |
| `guard-02` | GUARD | 超 max_redis_count → 1105 且未读出 |
| `guard-03` | GUARD | 写入 1001 成员供超限 SMEMBERS |
| `guard-04` | GUARD | 超 max_redis_count |
| `guard-05` | GUARD | 请求范围 1001 > max_redis_count |
| `guard-06` | GUARD | MGET 1001 keys（同槽 hash tag） |
| `guard-07` | GUARD | COUNT 超限 |

## ⚠️ Redis vs Dataflow 会话模式 — 不一致明细

### ❌ [1] `str-10` (STRING) tags=[payload_diff]

**原始命令**

```
MGET compat:{c}:str:m1 compat:{c}:str:missing compat:{c}:str:m2
```

**具体差异**

- 结果集不一致: redis_cluster_rows=3 dataflow_session_rows=2
-   redis_cluster=[compat:{c}:str:m1, one], [compat:{c}:str:missing, NULL], [compat:{c}:str:m2, two]
-   dataflow_session=[compat:{c}:str:m1, one], [compat:{c}:str:m2, two]

**Redis**

```
ok=true duration_ms=0.134
columns=[key value]
rows(3)=[compat:{c}:str:m1, one], [compat:{c}:str:missing, NULL], [compat:{c}:str:m2, two]
```

**Dataflow 会话**

```
ok=true duration_ms=0.210
columns=[key value]
rows(2)=[compat:{c}:str:m1, one], [compat:{c}:str:m2, two]
```

---

### ❌ [2] `hash-03` (HASH) tags=[payload_diff]

**原始命令**

```
HMGET compat:{c}:hash:h f1 missing f3
```

**具体差异**

- 结果集不一致: redis_cluster_rows=3 dataflow_session_rows=2
-   redis_cluster=[f1, v1], [missing, NULL], [f3, v3]
-   dataflow_session=[f1, v1], [f3, v3]

**Redis**

```
ok=true duration_ms=0.159
columns=[key value]
rows(3)=[f1, v1], [missing, NULL], [f3, v3]
```

**Dataflow 会话**

```
ok=true duration_ms=0.236
columns=[key value]
rows(2)=[f1, v1], [f3, v3]
```

---

### ❌ [3] `err-03` (ERROR) tags=[errmsg_mismatch]

**原始命令**

```
NOTACOMMAND compat:{c}:x
```

**具体差异**

- 错误信息不一致: redis_cluster="ERR unknown command 'NOTACOMMAND', with args beginning with: 'compat:{c}:x' " dataflow_session="unknown redis command 'NOTACOMMAND'"

**Redis**

```
ok=false duration_ms=0.362
error_number=1064 sql_state=42000
error_message=ERR unknown command 'NOTACOMMAND', with args beginning with: 'compat:{c}:x' 
```

**Dataflow 会话**

```
ok=false duration_ms=0.051
error_number=1064 sql_state=42000
error_message=unknown redis command 'NOTACOMMAND'
```

---

### ❌ [4] 【设计】`guard-02` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
HGETALL compat:{c}:guard:big_h
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_session_ok=false
- 错误码不一致: redis_cluster=0 dataflow_session=1105

**Redis**

```
ok=true duration_ms=0.474
columns=[key value]
rows(1001)=[f0, v0], [f1, v1], [f10, v10], [f100, v100], [f1000, v1000], ...(996 more)
```

**Dataflow 会话**

```
ok=false duration_ms=0.342
error_number=1105 sql_state=HY000
error_message=HGETALL requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [5] 【设计】`guard-04` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
SMEMBERS compat:{c}:guard:big_s
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_session_ok=false
- 错误码不一致: redis_cluster=0 dataflow_session=1105

**Redis**

```
ok=true duration_ms=0.253
columns=[result]
rows(1001)=[m321], [m107], [m611], [m365], [m279], ...(996 more)
```

**Dataflow 会话**

```
ok=false duration_ms=0.258
error_number=1105 sql_state=HY000
error_message=SMEMBERS requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [6] 【设计】`guard-05` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
LRANGE compat:{c}:list:l 0 1000
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_session_ok=false
- 错误码不一致: redis_cluster=0 dataflow_session=1105

**Redis**

```
ok=true duration_ms=0.128
columns=[result]
rows(3)=[b], [c], [d]
```

**Dataflow 会话**

```
ok=false duration_ms=0.070
error_number=1105 sql_state=HY000
error_message=LRANGE requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [7] 【设计】`guard-06` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
MGET compat:{c}:guard:mk0 compat:{c}:guard:mk1 compat:{c}:guard:mk2 compat:{c}:guard:mk3 compat:{c}:guard:mk4 compat:{c}:guard:mk5 compat:{c}:guard:mk6 compat:{c}:guard:mk7 compat:{c}:guard:mk8 compat...(truncated)
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_session_ok=false
- 错误码不一致: redis_cluster=0 dataflow_session=1105

**Redis**

```
ok=true duration_ms=0.513
columns=[key value]
rows(1001)=[compat:{c}:guard:mk0, NULL], [compat:{c}:guard:mk1, NULL], [compat:{c}:guard:mk2, NULL], [compat:{c}:guard:mk3, NULL], [compat:{c}:guard:mk4, NULL], ...(996 more)
```

**Dataflow 会话**

```
ok=false duration_ms=1.026
error_number=1105 sql_state=HY000
error_message=MGET requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [8] 【设计】`guard-07` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
SCAN 0 MATCH compat:{c}:* COUNT 1001
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_session_ok=false
- 错误码不一致: redis_cluster=0 dataflow_session=1105

**Redis**

```
ok=true duration_ms=0.157
columns=[cursor value]
rows(1)=[0, NULL]
```

**Dataflow 会话**

```
ok=false duration_ms=0.084
error_number=1105 sql_state=HY000
error_message=SCAN requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

## ⚠️ Redis vs Dataflow 一次性模式 — 不一致明细

### ❌ [1] `str-10` (STRING) tags=[payload_diff]

**原始命令**

```
MGET compat:{c}:str:m1 compat:{c}:str:missing compat:{c}:str:m2
```

**具体差异**

- 结果集不一致: redis_cluster_rows=3 dataflow_once_rows=2
-   redis_cluster=[compat:{c}:str:m1, one], [compat:{c}:str:missing, NULL], [compat:{c}:str:m2, two]
-   dataflow_once=[compat:{c}:str:m1, one], [compat:{c}:str:m2, two]

**Redis**

```
ok=true duration_ms=0.134
columns=[key value]
rows(3)=[compat:{c}:str:m1, one], [compat:{c}:str:missing, NULL], [compat:{c}:str:m2, two]
```

**Dataflow 一次性**

```
ok=true duration_ms=0.244
columns=[key value]
rows(2)=[compat:{c}:str:m1, one], [compat:{c}:str:m2, two]
```

---

### ❌ [2] `hash-03` (HASH) tags=[payload_diff]

**原始命令**

```
HMGET compat:{c}:hash:h f1 missing f3
```

**具体差异**

- 结果集不一致: redis_cluster_rows=3 dataflow_once_rows=2
-   redis_cluster=[f1, v1], [missing, NULL], [f3, v3]
-   dataflow_once=[f1, v1], [f3, v3]

**Redis**

```
ok=true duration_ms=0.159
columns=[key value]
rows(3)=[f1, v1], [missing, NULL], [f3, v3]
```

**Dataflow 一次性**

```
ok=true duration_ms=0.196
columns=[key value]
rows(2)=[f1, v1], [f3, v3]
```

---

### ❌ [3] `scan-04` (SCAN) tags=[payload_diff]

**原始命令**

```
SCAN 0 MATCH compat:{c}:scan:k* COUNT 100
```

**具体差异**

- 结果集不一致: redis_cluster_rows=2 dataflow_once_rows=1
-   redis_cluster=[0, compat:{c}:scan:k1], [0, compat:{c}:scan:k2]
-   dataflow_once=[0, NULL]

**Redis**

```
ok=true duration_ms=0.180
columns=[cursor value]
rows(2)=[0, compat:{c}:scan:k1], [0, compat:{c}:scan:k2]
```

**Dataflow 一次性**

```
ok=true duration_ms=0.300
columns=[cursor value]
rows(1)=[0, NULL]
```

---

### ❌ [4] `err-03` (ERROR) tags=[errmsg_mismatch]

**原始命令**

```
NOTACOMMAND compat:{c}:x
```

**具体差异**

- 错误信息不一致: redis_cluster="ERR unknown command 'NOTACOMMAND', with args beginning with: 'compat:{c}:x' " dataflow_once="unknown redis command 'NOTACOMMAND'"

**Redis**

```
ok=false duration_ms=0.362
error_number=1064 sql_state=42000
error_message=ERR unknown command 'NOTACOMMAND', with args beginning with: 'compat:{c}:x' 
```

**Dataflow 一次性**

```
ok=false duration_ms=0.043
error_number=1064 sql_state=42000
error_message=unknown redis command 'NOTACOMMAND'
```

---

### ❌ [5] 【设计】`guard-02` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
HGETALL compat:{c}:guard:big_h
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_once_ok=false
- 错误码不一致: redis_cluster=0 dataflow_once=1105

**Redis**

```
ok=true duration_ms=0.474
columns=[key value]
rows(1001)=[f0, v0], [f1, v1], [f10, v10], [f100, v100], [f1000, v1000], ...(996 more)
```

**Dataflow 一次性**

```
ok=false duration_ms=0.265
error_number=1105 sql_state=HY000
error_message=HGETALL requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [6] 【设计】`guard-04` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
SMEMBERS compat:{c}:guard:big_s
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_once_ok=false
- 错误码不一致: redis_cluster=0 dataflow_once=1105

**Redis**

```
ok=true duration_ms=0.253
columns=[result]
rows(1001)=[m321], [m107], [m611], [m365], [m279], ...(996 more)
```

**Dataflow 一次性**

```
ok=false duration_ms=0.239
error_number=1105 sql_state=HY000
error_message=SMEMBERS requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [7] 【设计】`guard-05` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
LRANGE compat:{c}:list:l 0 1000
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_once_ok=false
- 错误码不一致: redis_cluster=0 dataflow_once=1105

**Redis**

```
ok=true duration_ms=0.128
columns=[result]
rows(3)=[b], [c], [d]
```

**Dataflow 一次性**

```
ok=false duration_ms=0.074
error_number=1105 sql_state=HY000
error_message=LRANGE requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [8] 【设计】`guard-06` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
MGET compat:{c}:guard:mk0 compat:{c}:guard:mk1 compat:{c}:guard:mk2 compat:{c}:guard:mk3 compat:{c}:guard:mk4 compat:{c}:guard:mk5 compat:{c}:guard:mk6 compat:{c}:guard:mk7 compat:{c}:guard:mk8 compat...(truncated)
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_once_ok=false
- 错误码不一致: redis_cluster=0 dataflow_once=1105

**Redis**

```
ok=true duration_ms=0.513
columns=[key value]
rows(1001)=[compat:{c}:guard:mk0, NULL], [compat:{c}:guard:mk1, NULL], [compat:{c}:guard:mk2, NULL], [compat:{c}:guard:mk3, NULL], [compat:{c}:guard:mk4, NULL], ...(996 more)
```

**Dataflow 一次性**

```
ok=false duration_ms=1.673
error_number=1105 sql_state=HY000
error_message=MGET requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

### ❌ [9] 【设计】`guard-07` (GUARD) tags=[errcode_mismatch guard_expected success_mismatch]

**原始命令**

```
SCAN 0 MATCH compat:{c}:* COUNT 1001
```

**具体差异**

- 成功/失败不一致: redis_cluster_ok=true dataflow_once_ok=false
- 错误码不一致: redis_cluster=0 dataflow_once=1105

**Redis**

```
ok=true duration_ms=0.157
columns=[cursor value]
rows(1)=[0, NULL]
```

**Dataflow 一次性**

```
ok=false duration_ms=0.067
error_number=1105 sql_state=HY000
error_message=SCAN requests 1001 elements, exceeds the maximum allowed 1000 (max_redis_count)
```

---

## ⚠️ Dataflow 会话 vs 一次性 — 模式间差异明细

### ❌ [1] `scan-04` (SCAN) tags=[payload_diff]

**原始命令**

```
SCAN 0 MATCH compat:{c}:scan:k* COUNT 100
```

**具体差异**

- 结果集不一致: dataflow_session_rows=2 dataflow_once_rows=1
-   dataflow_session=[0, compat:{c}:scan:k1], [0, compat:{c}:scan:k2]
-   dataflow_once=[0, NULL]

**会话模式**

```
ok=true duration_ms=0.263
columns=[cursor value]
rows(2)=[0, compat:{c}:scan:k1], [0, compat:{c}:scan:k2]
```

**一次性模式**

```
ok=true duration_ms=0.300
columns=[cursor value]
rows(1)=[0, NULL]
```

---

