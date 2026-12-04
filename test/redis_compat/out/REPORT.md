# Redis vs Dataflow 命令兼容性测试报告

- 生成时间: 2026-12-04T13:13:37+08:00
- 总测试用例数: **107**
- Redis 直连成功/失败: **100** / **7**
- Dataflow 会话模式成功/失败: **95** / **12**
- Dataflow 一次性模式成功/失败: **95** / **12**
- Redis vs 会话模式 完全一致/不一致: **107** / **0**
- Redis vs 一次性模式 完全一致/不一致: **107** / **0**
- 会话 vs 一次性 完全一致/不一致: **107** / **0**
- 守卫用例（设计验证，不计入差异）: **7**

## 测试说明

- 三轮使用完全相同的 Redis 命令集；每轮前用 `SCAN MATCH compat:*` + `DEL` 清理（禁止 `FLUSHDB`）。
- Dataflow **会话模式**：连接后 `USE redis`，再执行命令。
- Dataflow **一次性模式**：会话先 `USE` 到非 redis 库（默认 `mysql`），每条写成 `USE redis <cmd>`；执行后校验 `DATABASE()` 仍不是 redis。
- 直连结果按与 Dataflow 相同的规则表格化（`result` / `key`+`value` / SCAN 列），再比较载荷。
- 无序集合（`SMEMBERS`/`SINTER`）按多重集合比较；`HGETALL`/`LRANGE`/`ZRANGE` 等按顺序比较。
- SCAN 族：比较本页元素多重集合与 `cursor=0` 结束条件，不要求游标数值逐步一致。
- **错误码映射**：直连 Redis 执行错误（如 WRONGTYPE）对照 Dataflow **1105**；未知命令 / arity 对照 **1064**；超 `max_redis_count` 为 **1105**。
- 语法 / arity / 未知命令类错误不要求错误文案一致。
- **守卫**：超 `max_redis_count` 等为 Dataflow 正常设计，执行结果记入各 phase JSON，但**不作为兼容性差异**。本轮不测 `KEYS`/管理命令/阻塞命令/SQL。
- **HMGET/MGET NULL**：两端对比时均按 Dataflow 约定省略 `value=NULL` 行（忽略直连 RESP 中的 nil 槽位差异）。
- 连接均关闭 TLS；密码仅通过 flag 传入，不写入本报告。

## 执行耗时统计

| 端 | 总耗时(ms) | 平均(ms) | 成功 | 失败 |
|---|---:|---:|---:|---:|
| Redis 直连 | 31.262 | 0.292 | 100 | 7 |
| Dataflow 会话 | 56.705 | 0.530 | 95 | 12 |
| Dataflow 一次性 | 50.532 | 0.472 | 95 | 12 |

## 不一致原因汇总（Redis vs Dataflow 会话模式）

| 差异类型 | 涉及用例数 |
|---|---:|
| （无） | 0 |

## 不一致原因汇总（Redis vs Dataflow 一次性模式）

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

1. **结果集列形态**：普通命令单列 `result`；`HGETALL`/`MGET`/`HMGET`/`SMISMEMBER`/`WITHSCORES` 为 `key`/`value`；SCAN 族列名符合文档。
2. **NULL / 缺失语义**：`GET` 不存在为零行；`MGET`/`HMGET` 省略 `value=NULL` 行（对比时忽略该与直连 RESP nil 槽位的包装差异）；`SMISMEMBER` 对缺失成员返回 `0`。
3. **元素数守卫**：超 `max_redis_count` 返回 1105；上限内 `HGETALL`/`LRANGE`/`ZRANGE`/`SCAN COUNT` 放行。
4. **禁用命令**：本轮不测（`KEYS`/管理命令由网关屏蔽，不纳入回归用例）。
5. **SQL 误发**：本轮不测（redis 路径不做 SQL 翻译，不发 SQL 语句）。
6. **阻塞命令**：本轮不测（Dataflow 不支持阻塞类命令）。
7. **引号与参数**：含空格的 "v v"/'v v' 与含 # 参数与直连一致。
8. **载荷一致性**：忽略 RESP vs 表格化包装后，允许范围内字符串/哈希/列表/集合/zset 业务数据与直连一致。

## 分类统计（Redis vs 会话模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| STRING | 23 | 23 | 0 |
| HASH | 13 | 13 | 0 |
| LIST | 10 | 10 | 0 |
| SET | 10 | 10 | 0 |
| ZSET | 12 | 12 | 0 |
| KEY | 11 | 11 | 0 |
| SCAN | 10 | 10 | 0 |
| LIMIT_OK | 4 | 4 | 0 |
| ERROR | 7 | 7 | 0 |
| GUARD | 7 | 7 | 0 |

## 分类统计（Redis vs 一次性模式）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| STRING | 23 | 23 | 0 |
| HASH | 13 | 13 | 0 |
| LIST | 10 | 10 | 0 |
| SET | 10 | 10 | 0 |
| ZSET | 12 | 12 | 0 |
| KEY | 11 | 11 | 0 |
| SCAN | 10 | 10 | 0 |
| LIMIT_OK | 4 | 4 | 0 |
| ERROR | 7 | 7 | 0 |
| GUARD | 7 | 7 | 0 |

## 分类统计（会话 vs 一次性）

| 分类 | 用例数 | 一致 | 不一致 |
|---|---:|---:|---:|
| STRING | 23 | 23 | 0 |
| HASH | 13 | 13 | 0 |
| LIST | 10 | 10 | 0 |
| SET | 10 | 10 | 0 |
| ZSET | 12 | 12 | 0 |
| KEY | 11 | 11 | 0 |
| SCAN | 10 | 10 | 0 |
| LIMIT_OK | 4 | 4 | 0 |
| ERROR | 7 | 7 | 0 |
| GUARD | 7 | 7 | 0 |

## 用例覆盖说明

| ID | 分类 | 说明 |
|---|---|---|
| `str-01` | STRING | SET compat:str:a hello |
| `str-02` | STRING | GET compat:str:a |
| `str-03` | STRING | 双引号含空格 |
| `str-04` | STRING | GET compat:str:space |
| `str-05` | STRING | 单引号含空格 |
| `str-06` | STRING | GET compat:str:sq |
| `str-07` | STRING | 参数含 #，redis 路径不得当注释剥掉 |
| `str-08` | STRING | GET compat:str:hash#tag |
| `str-09` | STRING | MSET compat:str:m1 one compat:str:m2 two compat:str:m3 three |
| `str-10` | STRING | 部分缺失，value=NULL 行应省略 |
| `str-11` | STRING | APPEND compat:str:a _world |
| `str-12` | STRING | STRLEN compat:str:a |
| `str-13` | STRING | GET compat:str:a |
| `str-14` | STRING | SET compat:str:n 10 |
| `str-15` | STRING | INCR compat:str:n |
| `str-16` | STRING | DECR compat:str:n |
| `str-17` | STRING | SETNX compat:str:nx first |
| `str-18` | STRING | SETNX compat:str:nx second |
| `str-19` | STRING | GET compat:str:nx |
| `str-20` | STRING | SET compat:str:gd bye |
| `str-21` | STRING | GETDEL compat:str:gd |
| `str-22` | STRING | 已删除 → 零行 |
| `str-23` | STRING | 不存在 → 零行 |
| `hash-01` | HASH | HSET compat:hash:h f1 v1 f2 v2 f3 v3 |
| `hash-02` | HASH | HGET compat:hash:h f2 |
| `hash-03` | HASH | 缺失 field 省略 |
| `hash-04` | HASH | HGETALL compat:hash:h |
| `hash-05` | HASH | HEXISTS compat:hash:h f1 |
| `hash-06` | HASH | HEXISTS compat:hash:h no |
| `hash-07` | HASH | HLEN compat:hash:h |
| `hash-08` | HASH | HINCRBY compat:hash:h cnt 5 |
| `hash-09` | HASH | HINCRBY compat:hash:h cnt 3 |
| `hash-10` | HASH | HGET compat:hash:h cnt |
| `hash-11` | HASH | HDEL compat:hash:h f2 |
| `hash-12` | HASH | HGETALL compat:hash:h |
| `hash-13` | HASH | 已删 field → 零行 |
| `list-01` | LIST | LPUSH compat:list:l c b a |
| `list-02` | LIST | RPUSH compat:list:l d e |
| `list-03` | LIST | LRANGE compat:list:l 0 -1 |
| `list-04` | LIST | LLEN compat:list:l |
| `list-05` | LIST | LINDEX compat:list:l 0 |
| `list-06` | LIST | LINDEX compat:list:l 2 |
| `list-07` | LIST | LPOP compat:list:l |
| `list-08` | LIST | RPOP compat:list:l |
| `list-09` | LIST | LRANGE compat:list:l 0 -1 |
| `list-10` | LIST | 上限内小范围 |
| `set-01` | SET | SADD compat:set:s a b c d |
| `set-02` | SET | SADD compat:set:t c d e |
| `set-03` | SET | SMEMBERS compat:set:s |
| `set-04` | SET | SISMEMBER compat:set:s a |
| `set-05` | SET | SISMEMBER compat:set:s z |
| `set-06` | SET | 不存在成员仍返回 value=0 |
| `set-07` | SET | SCARD compat:set:s |
| `set-08` | SET | SINTER compat:set:s compat:set:t |
| `set-09` | SET | SREM compat:set:s b |
| `set-10` | SET | SMEMBERS compat:set:s |
| `zset-01` | ZSET | ZADD compat:zset:z 1 a 2 b 3 c 4 d 5 e |
| `zset-02` | ZSET | ZCARD compat:zset:z |
| `zset-03` | ZSET | ZSCORE compat:zset:z c |
| `zset-04` | ZSET | ZCOUNT compat:zset:z 2 4 |
| `zset-05` | ZSET | ZRANGE compat:zset:z 0 -1 |
| `zset-06` | ZSET | ZRANGE compat:zset:z 0 -1 WITHSCORES |
| `zset-07` | ZSET | ZREVRANGE compat:zset:z 0 2 |
| `zset-08` | ZSET | ZRANGEBYSCORE compat:zset:z 2 4 |
| `zset-09` | ZSET | ZRANGEBYSCORE compat:zset:z 1 5 LIMIT 1 2 |
| `zset-10` | ZSET | ZRANGEBYSCORE compat:zset:z 1 5 WITHSCORES LIMIT 0 3 |
| `zset-11` | ZSET | ZREM compat:zset:z b |
| `zset-12` | ZSET | ZRANGE compat:zset:z 0 -1 WITHSCORES |
| `key-01` | KEY | EXISTS compat:str:a compat:nope |
| `key-02` | KEY | TYPE compat:str:a |
| `key-03` | KEY | TYPE compat:hash:h |
| `key-04` | KEY | TYPE compat:list:l |
| `key-05` | KEY | TYPE compat:set:s |
| `key-06` | KEY | TYPE compat:zset:z |
| `key-07` | KEY | SET compat:ttl:k temp |
| `key-08` | KEY | EXPIRE compat:ttl:k 60 |
| `key-09` | KEY | TTL 为动态值，对比时放宽为同号段 |
| `key-10` | KEY | DEL compat:ttl:k |
| `key-11` | KEY | EXISTS compat:ttl:k |
| `scan-01` | SCAN | SET compat:scan:k1 v1 |
| `scan-02` | SCAN | SET compat:scan:k2 v2 |
| `scan-03` | SCAN | SET compat:scan:other x |
| `scan-04` | SCAN | SCAN 0 MATCH compat:scan:k* COUNT 100 |
| `scan-05` | SCAN | HSET compat:scan:h a 1 b 2 c 3 |
| `scan-06` | SCAN | HSCAN compat:scan:h 0 MATCH * COUNT 100 |
| `scan-07` | SCAN | SADD compat:scan:s m1 m2 m3 |
| `scan-08` | SCAN | SSCAN compat:scan:s 0 MATCH * COUNT 100 |
| `scan-09` | SCAN | ZADD compat:scan:z 1 x 2 y 3 z |
| `scan-10` | SCAN | ZSCAN compat:scan:z 0 MATCH * COUNT 100 |
| `limit-ok-01` | LIMIT_OK | 字段数远小于 max_redis_count |
| `limit-ok-02` | LIMIT_OK | LRANGE compat:list:l 0 10 |
| `limit-ok-03` | LIMIT_OK | ZRANGE compat:zset:z 0 10 |
| `limit-ok-04` | LIMIT_OK | SCAN 0 MATCH compat:scan:* COUNT 10 |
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
| `guard-06` | GUARD | MGET 1001 keys |
| `guard-07` | GUARD | COUNT 超限 |

## Redis vs Dataflow 会话模式 — 不一致明细

无不一致用例。

## Redis vs Dataflow 一次性模式 — 不一致明细

无不一致用例。

## Dataflow 会话 vs 一次性 — 模式间差异明细

无不一致用例。

