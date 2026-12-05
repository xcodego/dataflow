# server 热路径性能测试报告

- 生成时间: 2026-12-05 21:28:32
- 范围: **纯 Go 热路径**（词法 / 注释剥离 / SQL 校验 / DML·Kafka 解析 / 无 FROM SELECT 表达式 / JSON 辅助），不含真实后端 IO、不含拉起 Dataflow 进程
- 环境: `go test -bench` / `testing.Benchmark`

## 场景说明

| 场景 | 测什么 |
|---|---|
| Tokenize_Complex | 复杂 SQL 分词（注释、字符串转义、反引号、LIMIT/OFFSET） |
| StripComments_Complex | 去掉注释后拼回原文（转发 MySQL 前） |
| CheckSQL_Pipeline | tokenize + checkSQL + checkSQLRules（转发前校验） |
| ParseInsert_20Rows | 20 行 INSERT VALUES 解析 |
| ParseUpdate_MultiSet | 多列 UPDATE SET 解析 |
| ParseKafkaSelect | Kafka SELECT 列/WHERE/LIMIT 解析 |
| SelectExpr_Arith | 无 FROM SELECT 算术表达式（含鉴权 + 写结果集） |
| SelectExpr_Funcs | 字符串/数学/CASE/JSON/IFNULL 等函数（含鉴权 + 写结果集） |
| ParseJSON_Object | `parseJSON` 解析 CDC 风格对象 |
| ParseJSONPath_Deep | `parseJSONPath` 深路径 |

## 指标说明

| 指标 | 含义 |
|---|---|
| **ops/s** | 每秒完成多少次该热路径调用。越高越好。 |
| **ns/op** | 单次调用平均耗时（纳秒）。越低越好。 |
| **B/op** | 单次调用平均新分配字节。越高 GC 压力越大。 |
| **allocs/op** | 单次调用平均分配次数。 |
| **吞吐 MB/s** | 按输入 SQL/JSON 字节长度计的吞吐。 |

关系简记：`ops/s ≈ 1e9 / ns/op`。

## 结果（优化后）

| 场景 | ops/s | ns/op | B/op | allocs/op | 吞吐 MB/s |
|---|---:|---:|---:|---:|---:|
| Tokenize_Complex | 1560062 | 641 | 2208 | 9 | 244.00 |
| StripComments_Complex | 1228501 | 814 | 2368 | 10 | 192.14 |
| CheckSQL_Pipeline | 2012072 | 497 | 1344 | 12 | 180.37 |
| ParseInsert_20Rows | 158453 | 6311 | 28436 | 239 | 103.66 |
| ParseUpdate_MultiSet | 1503759 | 665 | 1688 | 29 | 114.73 |
| ParseKafkaSelect | 2169197 | 461 | 1396 | 10 | 167.57 |
| SelectExpr_Arith | 81129 | 12326 | 9689 | 237 | 6.73 |
| SelectExpr_Funcs | 47884 | 20884 | 22305 | 409 | 11.51 |
| ParseJSON_Object | 294377 | 3397 | 3813 | 74 | 54.74 |
| ParseJSONPath_Deep | 8620690 | 116 | 480 | 4 | 180.87 |

## 优化前后对比

优化内容：无转义字符串/反引号零拷贝；tokenize 预估容量；INSERT 行列预分配；负数 literal 避免临时拼接；stripComments 无注释快路径 + Grow。

| 场景 | 优化前 ops/s | 优化后 ops/s | 倍率 | 优化前 allocs/op | 优化后 allocs/op | allocs 倍率 |
|---|---:|---:|---:|---:|---:|---:|
| Tokenize_Complex | 1113586 | 1560062 | 1.40x | 20 | 9 | 0.45x |
| StripComments_Complex | 827130 | 1228501 | 1.49x | 26 | 10 | 0.38x |
| CheckSQL_Pipeline | 1243781 | 2012072 | 1.62x | 21 | 12 | 0.57x |
| ParseInsert_20Rows | 107735 | 158453 | 1.47x | 377 | 239 | 0.63x |
| ParseUpdate_MultiSet | 1016260 | 1503759 | 1.48x | 38 | 29 | 0.76x |
| ParseKafkaSelect | 1278772 | 2169197 | 1.70x | 18 | 10 | 0.56x |
| SelectExpr_Arith | 73035 | 81129 | 1.11x | 256 | 237 | 0.93x |
| SelectExpr_Funcs | 42715 | 47884 | 1.12x | 447 | 409 | 0.91x |
| ParseJSON_Object | 288434 | 294377 | 1.02x | 74 | 74 | 1.00x |
| ParseJSONPath_Deep | 8000000 | 8620690 | 1.08x | 4 | 4 | 1.00x |

## 解读

- Tokenize / StripComments / CheckSQL 是每条转发 SQL 的固定前置成本
- ParseInsert / ParseUpdate / ParseKafkaSelect 是网关自研解析路径，不进后端
- SelectExpr_* 走完整 `query`：含 `require` 查 sqlite 权限与结果集协议写出，延迟高于纯解析属预期
- ParseJSON_* 供表达式 JSON 函数使用，与 `jsonsql` 包的行级转换压测互补
- 本次优化主要压分配：INSERT 多行与无转义字面量收益最大；SelectExpr 仍受鉴权/协议路径主导
