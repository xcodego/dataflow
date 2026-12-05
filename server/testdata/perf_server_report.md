# server 热路径性能测试报告

- 生成时间: 2026-12-05 21:56:06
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
| Tokenize_Complex | 1996008 | 501 | 2208 | 9 | 312.18 |
| StripComments_Complex | 1328021 | 753 | 2368 | 10 | 207.71 |
| CheckSQL_Pipeline | 1610306 | 621 | 1440 | 13 | 144.36 |
| ParseInsert_20Rows | 164258 | 6088 | 28436 | 239 | 107.46 |
| ParseUpdate_MultiSet | 1524390 | 656 | 1688 | 29 | 116.30 |
| ParseKafkaSelect | 2202643 | 454 | 1396 | 10 | 170.15 |
| SelectExpr_Arith | 80795 | 12377 | 9690 | 237 | 6.70 |
| SelectExpr_Funcs | 47581 | 21017 | 22303 | 409 | 11.43 |
| ParseJSON_Object | 292483 | 3419 | 3813 | 74 | 54.39 |
| ParseJSONPath_Deep | 8474576 | 118 | 480 | 4 | 177.80 |

## 优化前后对比

优化内容：无转义字符串/反引号零拷贝；tokenize 预估容量；INSERT 行列预分配；负数 literal 避免临时拼接；stripComments 无注释快路径 + Grow；转发链复用 spans（少重复分词）。

| 场景 | 优化前 ops/s | 优化后 ops/s | 倍率 | 优化前 allocs/op | 优化后 allocs/op | allocs 倍率 |
|---|---:|---:|---:|---:|---:|---:|
| Tokenize_Complex | 1113586 | 1996008 | 1.79x | 20 | 9 | 0.45x |
| StripComments_Complex | 827130 | 1328021 | 1.61x | 26 | 10 | 0.38x |
| CheckSQL_Pipeline | 1243781 | 1610306 | 1.29x | 21 | 13 | 0.62x |
| ParseInsert_20Rows | 107735 | 164258 | 1.52x | 377 | 239 | 0.63x |
| ParseUpdate_MultiSet | 1016260 | 1524390 | 1.50x | 38 | 29 | 0.76x |
| ParseKafkaSelect | 1278772 | 2202643 | 1.72x | 18 | 10 | 0.56x |
| SelectExpr_Arith | 73035 | 80795 | 1.11x | 256 | 237 | 0.93x |
| SelectExpr_Funcs | 42715 | 47581 | 1.11x | 447 | 409 | 0.91x |
| ParseJSON_Object | 288434 | 292483 | 1.01x | 74 | 74 | 1.00x |
| ParseJSONPath_Deep | 8000000 | 8474576 | 1.06x | 4 | 4 | 1.00x |

## 解读

- Tokenize / StripComments / CheckSQL 是每条转发 SQL 的固定前置成本
- ParseInsert / ParseUpdate / ParseKafkaSelect 是网关自研解析路径，不进后端
- SelectExpr_* 走完整 `query`：含 `require` 查 sqlite 权限与结果集协议写出，延迟高于纯解析属预期
- ParseJSON_* 供表达式 JSON 函数使用，与 `jsonsql` 包的行级转换压测互补
- 本次优化主要压分配：INSERT 多行与无转义字面量收益最大；SelectExpr 仍受鉴权/协议路径主导
