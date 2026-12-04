package main

import (
	"fmt"
	"strings"
)

// Case 定义一条顺序依赖的 Redis 命令用例。同一阶段内按切片顺序执行。
// 键统一使用 hash tag compat:{c}:…，保证集群多键命令同槽。
type Case struct {
	ID       string
	Category string
	// Cmd 为发给 Dataflow / 直连 redis_cluster 的命令文本（不含 USE 前缀）。
	Cmd string
	// Ordered：结果行按顺序比较（HGETALL / LRANGE / ZRANGE 等）。
	Ordered bool
	// Unordered：按多重集合比较（SMEMBERS / SINTER 等）。
	Unordered bool
	// ScanFamily：SCAN/HSCAN/SSCAN/ZSCAN —— 比较本页元素多重集合与 cursor==0 结束条件，不比较游标数值。
	ScanFamily bool
	// Shape：期望的 Dataflow 列形态。
	//   result | key_value | cursor_value | cursor_key_value | empty
	Shape string
	// Guard：守卫边界用例；不一致计入 mismatch，标记为设计差异。
	Guard bool
	// SyntaxOrArity：语法 / arity / 未知命令类标记（错误文案仍参与对比）。
	SyntaxOrArity bool
	// IsolateDirect：直连阶段用独立连接执行。
	IsolateDirect bool
	// SkipDirect：直连阶段跳过；仅记录 Dataflow 现象。
	SkipDirect bool
	Note       string
}

func buildCases() []Case {
	bigHSET := buildBigHSET("compat:{c}:guard:big_h", 1001)
	bigSADD := buildBigSADD("compat:{c}:guard:big_s", 1001)
	overMGET := buildOverMGET(1001)

	cases := []Case{
		// ---------- STRING ----------
		{ID: "str-01", Category: "STRING", Cmd: `SET compat:{c}:str:a hello`, Shape: "result", Ordered: true},
		{ID: "str-02", Category: "STRING", Cmd: `GET compat:{c}:str:a`, Shape: "result", Ordered: true},
		{ID: "str-03", Category: "STRING", Cmd: `SET compat:{c}:str:space "v v"`, Shape: "result", Ordered: true, Note: "双引号含空格"},
		{ID: "str-04", Category: "STRING", Cmd: `GET compat:{c}:str:space`, Shape: "result", Ordered: true},
		{ID: "str-05", Category: "STRING", Cmd: `SET compat:{c}:str:sq 'v v'`, Shape: "result", Ordered: true, Note: "单引号含空格"},
		{ID: "str-06", Category: "STRING", Cmd: `GET compat:{c}:str:sq`, Shape: "result", Ordered: true},
		{ID: "str-07", Category: "STRING", Cmd: `SET compat:{c}:str:hash#tag value#1`, Shape: "result", Ordered: true, Note: "参数含 #，redis 路径不得当注释剥掉"},
		{ID: "str-08", Category: "STRING", Cmd: `GET compat:{c}:str:hash#tag`, Shape: "result", Ordered: true},
		{ID: "str-09", Category: "STRING", Cmd: `MSET compat:{c}:str:m1 one compat:{c}:str:m2 two compat:{c}:str:m3 three`, Shape: "result", Ordered: true},
		{ID: "str-10", Category: "STRING", Cmd: `MGET compat:{c}:str:m1 compat:{c}:str:missing compat:{c}:str:m2`, Shape: "key_value", Ordered: true, Note: "部分缺失，value=NULL 行应省略"},
		{ID: "str-11", Category: "STRING", Cmd: `APPEND compat:{c}:str:a _world`, Shape: "result", Ordered: true},
		{ID: "str-12", Category: "STRING", Cmd: `STRLEN compat:{c}:str:a`, Shape: "result", Ordered: true},
		{ID: "str-13", Category: "STRING", Cmd: `GET compat:{c}:str:a`, Shape: "result", Ordered: true},
		{ID: "str-14", Category: "STRING", Cmd: `SET compat:{c}:str:n 10`, Shape: "result", Ordered: true},
		{ID: "str-15", Category: "STRING", Cmd: `INCR compat:{c}:str:n`, Shape: "result", Ordered: true},
		{ID: "str-16", Category: "STRING", Cmd: `DECR compat:{c}:str:n`, Shape: "result", Ordered: true},
		{ID: "str-17", Category: "STRING", Cmd: `SETNX compat:{c}:str:nx first`, Shape: "result", Ordered: true},
		{ID: "str-18", Category: "STRING", Cmd: `SETNX compat:{c}:str:nx second`, Shape: "result", Ordered: true},
		{ID: "str-19", Category: "STRING", Cmd: `GET compat:{c}:str:nx`, Shape: "result", Ordered: true},
		{ID: "str-20", Category: "STRING", Cmd: `SET compat:{c}:str:gd bye`, Shape: "result", Ordered: true},
		{ID: "str-21", Category: "STRING", Cmd: `GETDEL compat:{c}:str:gd`, Shape: "result", Ordered: true},
		{ID: "str-22", Category: "STRING", Cmd: `GET compat:{c}:str:gd`, Shape: "result", Ordered: true, Note: "已删除 → 零行"},
		{ID: "str-23", Category: "STRING", Cmd: `GET compat:{c}:str:no_such`, Shape: "result", Ordered: true, Note: "不存在 → 零行"},

		// ---------- HASH ----------
		{ID: "hash-01", Category: "HASH", Cmd: `HSET compat:{c}:hash:h f1 v1 f2 v2 f3 v3`, Shape: "result", Ordered: true},
		{ID: "hash-02", Category: "HASH", Cmd: `HGET compat:{c}:hash:h f2`, Shape: "result", Ordered: true},
		{ID: "hash-03", Category: "HASH", Cmd: `HMGET compat:{c}:hash:h f1 missing f3`, Shape: "key_value", Ordered: true, Note: "缺失 field 省略"},
		{ID: "hash-04", Category: "HASH", Cmd: `HGETALL compat:{c}:hash:h`, Shape: "key_value", Ordered: true},
		{ID: "hash-05", Category: "HASH", Cmd: `HEXISTS compat:{c}:hash:h f1`, Shape: "result", Ordered: true},
		{ID: "hash-06", Category: "HASH", Cmd: `HEXISTS compat:{c}:hash:h no`, Shape: "result", Ordered: true},
		{ID: "hash-07", Category: "HASH", Cmd: `HLEN compat:{c}:hash:h`, Shape: "result", Ordered: true},
		{ID: "hash-08", Category: "HASH", Cmd: `HINCRBY compat:{c}:hash:h cnt 5`, Shape: "result", Ordered: true},
		{ID: "hash-09", Category: "HASH", Cmd: `HINCRBY compat:{c}:hash:h cnt 3`, Shape: "result", Ordered: true},
		{ID: "hash-10", Category: "HASH", Cmd: `HGET compat:{c}:hash:h cnt`, Shape: "result", Ordered: true},
		{ID: "hash-11", Category: "HASH", Cmd: `HDEL compat:{c}:hash:h f2`, Shape: "result", Ordered: true},
		{ID: "hash-12", Category: "HASH", Cmd: `HGETALL compat:{c}:hash:h`, Shape: "key_value", Ordered: true},
		{ID: "hash-13", Category: "HASH", Cmd: `HGET compat:{c}:hash:h f2`, Shape: "result", Ordered: true, Note: "已删 field → 零行"},

		// ---------- LIST ----------
		{ID: "list-01", Category: "LIST", Cmd: `LPUSH compat:{c}:list:l c b a`, Shape: "result", Ordered: true},
		{ID: "list-02", Category: "LIST", Cmd: `RPUSH compat:{c}:list:l d e`, Shape: "result", Ordered: true},
		{ID: "list-03", Category: "LIST", Cmd: `LRANGE compat:{c}:list:l 0 -1`, Shape: "result", Ordered: true},
		{ID: "list-04", Category: "LIST", Cmd: `LLEN compat:{c}:list:l`, Shape: "result", Ordered: true},
		{ID: "list-05", Category: "LIST", Cmd: `LINDEX compat:{c}:list:l 0`, Shape: "result", Ordered: true},
		{ID: "list-06", Category: "LIST", Cmd: `LINDEX compat:{c}:list:l 2`, Shape: "result", Ordered: true},
		{ID: "list-07", Category: "LIST", Cmd: `LPOP compat:{c}:list:l`, Shape: "result", Ordered: true},
		{ID: "list-08", Category: "LIST", Cmd: `RPOP compat:{c}:list:l`, Shape: "result", Ordered: true},
		{ID: "list-09", Category: "LIST", Cmd: `LRANGE compat:{c}:list:l 0 -1`, Shape: "result", Ordered: true},
		{ID: "list-10", Category: "LIST", Cmd: `LRANGE compat:{c}:list:l 0 1`, Shape: "result", Ordered: true, Note: "上限内小范围"},

		// ---------- SET ----------
		{ID: "set-01", Category: "SET", Cmd: `SADD compat:{c}:set:s a b c d`, Shape: "result", Ordered: true},
		{ID: "set-02", Category: "SET", Cmd: `SADD compat:{c}:set:t c d e`, Shape: "result", Ordered: true},
		{ID: "set-03", Category: "SET", Cmd: `SMEMBERS compat:{c}:set:s`, Shape: "result", Unordered: true},
		{ID: "set-04", Category: "SET", Cmd: `SISMEMBER compat:{c}:set:s a`, Shape: "result", Ordered: true},
		{ID: "set-05", Category: "SET", Cmd: `SISMEMBER compat:{c}:set:s z`, Shape: "result", Ordered: true},
		{ID: "set-06", Category: "SET", Cmd: `SMISMEMBER compat:{c}:set:s a z b`, Shape: "key_value", Ordered: true, Note: "不存在成员仍返回 value=0"},
		{ID: "set-07", Category: "SET", Cmd: `SCARD compat:{c}:set:s`, Shape: "result", Ordered: true},
		{ID: "set-08", Category: "SET", Cmd: `SINTER compat:{c}:set:s compat:{c}:set:t`, Shape: "result", Unordered: true},
		{ID: "set-09", Category: "SET", Cmd: `SREM compat:{c}:set:s b`, Shape: "result", Ordered: true},
		{ID: "set-10", Category: "SET", Cmd: `SMEMBERS compat:{c}:set:s`, Shape: "result", Unordered: true},

		// ---------- ZSET ----------
		{ID: "zset-01", Category: "ZSET", Cmd: `ZADD compat:{c}:zset:z 1 a 2 b 3 c 4 d 5 e`, Shape: "result", Ordered: true},
		{ID: "zset-02", Category: "ZSET", Cmd: `ZCARD compat:{c}:zset:z`, Shape: "result", Ordered: true},
		{ID: "zset-03", Category: "ZSET", Cmd: `ZSCORE compat:{c}:zset:z c`, Shape: "result", Ordered: true},
		{ID: "zset-04", Category: "ZSET", Cmd: `ZCOUNT compat:{c}:zset:z 2 4`, Shape: "result", Ordered: true},
		{ID: "zset-05", Category: "ZSET", Cmd: `ZRANGE compat:{c}:zset:z 0 -1`, Shape: "result", Ordered: true},
		{ID: "zset-06", Category: "ZSET", Cmd: `ZRANGE compat:{c}:zset:z 0 -1 WITHSCORES`, Shape: "key_value", Ordered: true},
		{ID: "zset-07", Category: "ZSET", Cmd: `ZREVRANGE compat:{c}:zset:z 0 2`, Shape: "result", Ordered: true},
		{ID: "zset-08", Category: "ZSET", Cmd: `ZRANGEBYSCORE compat:{c}:zset:z 2 4`, Shape: "result", Ordered: true},
		{ID: "zset-09", Category: "ZSET", Cmd: `ZRANGEBYSCORE compat:{c}:zset:z 1 5 LIMIT 1 2`, Shape: "result", Ordered: true},
		{ID: "zset-10", Category: "ZSET", Cmd: `ZRANGEBYSCORE compat:{c}:zset:z 1 5 WITHSCORES LIMIT 0 3`, Shape: "key_value", Ordered: true},
		{ID: "zset-11", Category: "ZSET", Cmd: `ZREM compat:{c}:zset:z b`, Shape: "result", Ordered: true},
		{ID: "zset-12", Category: "ZSET", Cmd: `ZRANGE compat:{c}:zset:z 0 -1 WITHSCORES`, Shape: "key_value", Ordered: true},

		// ---------- KEY / TTL ----------
		{ID: "key-01", Category: "KEY", Cmd: `EXISTS compat:{c}:str:a compat:{c}:nope`, Shape: "result", Ordered: true},
		{ID: "key-02", Category: "KEY", Cmd: `TYPE compat:{c}:str:a`, Shape: "result", Ordered: true},
		{ID: "key-03", Category: "KEY", Cmd: `TYPE compat:{c}:hash:h`, Shape: "result", Ordered: true},
		{ID: "key-04", Category: "KEY", Cmd: `TYPE compat:{c}:list:l`, Shape: "result", Ordered: true},
		{ID: "key-05", Category: "KEY", Cmd: `TYPE compat:{c}:set:s`, Shape: "result", Ordered: true},
		{ID: "key-06", Category: "KEY", Cmd: `TYPE compat:{c}:zset:z`, Shape: "result", Ordered: true},
		{ID: "key-07", Category: "KEY", Cmd: `SET compat:{c}:ttl:k temp`, Shape: "result", Ordered: true},
		{ID: "key-08", Category: "KEY", Cmd: `EXPIRE compat:{c}:ttl:k 60`, Shape: "result", Ordered: true},
		{ID: "key-09", Category: "KEY", Cmd: `TTL compat:{c}:ttl:k`, Shape: "result", Ordered: true, Note: "TTL 为动态值，对比时放宽为同号段"},
		{ID: "key-10", Category: "KEY", Cmd: `DEL compat:{c}:ttl:k`, Shape: "result", Ordered: true},
		{ID: "key-11", Category: "KEY", Cmd: `EXISTS compat:{c}:ttl:k`, Shape: "result", Ordered: true},

		// ---------- SCAN 族 ----------
		{ID: "scan-01", Category: "SCAN", Cmd: `SET compat:{c}:scan:k1 v1`, Shape: "result", Ordered: true},
		{ID: "scan-02", Category: "SCAN", Cmd: `SET compat:{c}:scan:k2 v2`, Shape: "result", Ordered: true},
		{ID: "scan-03", Category: "SCAN", Cmd: `SET compat:{c}:scan:other x`, Shape: "result", Ordered: true},
		{ID: "scan-04", Category: "SCAN", Cmd: `SCAN 0 MATCH compat:{c}:scan:k* COUNT 100`, Shape: "cursor_value", ScanFamily: true},
		{ID: "scan-05", Category: "SCAN", Cmd: `HSET compat:{c}:scan:h a 1 b 2 c 3`, Shape: "result", Ordered: true},
		{ID: "scan-06", Category: "SCAN", Cmd: `HSCAN compat:{c}:scan:h 0 MATCH * COUNT 100`, Shape: "cursor_key_value", ScanFamily: true},
		{ID: "scan-07", Category: "SCAN", Cmd: `SADD compat:{c}:scan:s m1 m2 m3`, Shape: "result", Ordered: true},
		{ID: "scan-08", Category: "SCAN", Cmd: `SSCAN compat:{c}:scan:s 0 MATCH * COUNT 100`, Shape: "cursor_value", ScanFamily: true},
		{ID: "scan-09", Category: "SCAN", Cmd: `ZADD compat:{c}:scan:z 1 x 2 y 3 z`, Shape: "result", Ordered: true},
		{ID: "scan-10", Category: "SCAN", Cmd: `ZSCAN compat:{c}:scan:z 0 MATCH * COUNT 100`, Shape: "cursor_key_value", ScanFamily: true},

		// ---------- 上限内放行 ----------
		{ID: "limit-ok-01", Category: "LIMIT_OK", Cmd: `HGETALL compat:{c}:hash:h`, Shape: "key_value", Ordered: true, Note: "字段数远小于 max_redis_count"},
		{ID: "limit-ok-02", Category: "LIMIT_OK", Cmd: `LRANGE compat:{c}:list:l 0 10`, Shape: "result", Ordered: true},
		{ID: "limit-ok-03", Category: "LIMIT_OK", Cmd: `ZRANGE compat:{c}:zset:z 0 10`, Shape: "result", Ordered: true},
		{ID: "limit-ok-04", Category: "LIMIT_OK", Cmd: `SCAN 0 MATCH compat:{c}:scan:* COUNT 10`, Shape: "cursor_value", ScanFamily: true},

		// ---------- 边界 / 异常 ----------
		{ID: "err-01", Category: "ERROR", Cmd: `GET`, Shape: "result", SyntaxOrArity: true, Note: "arity 不足"},
		{ID: "err-02", Category: "ERROR", Cmd: `SET compat:{c}:err:only_one`, Shape: "result", SyntaxOrArity: true, Note: "arity 不足"},
		{ID: "err-03", Category: "ERROR", Cmd: `NOTACOMMAND compat:{c}:x`, Shape: "result", SyntaxOrArity: true, Note: "未知命令"},
		{ID: "err-04", Category: "ERROR", Cmd: `HGET compat:{c}:str:a f`, Shape: "result", Note: "WRONGTYPE：对 string 做 hash 操作"},
		{ID: "err-05", Category: "ERROR", Cmd: `SMEMBERS compat:{c}:str:a`, Shape: "result", Note: "WRONGTYPE"},
		{ID: "err-06", Category: "ERROR", Cmd: `LPUSH compat:{c}:hash:h x`, Shape: "result", Note: "WRONGTYPE"},
		{ID: "err-07", Category: "ERROR", Cmd: `ZRANGE compat:{c}:set:s 0 -1`, Shape: "result", Note: "WRONGTYPE"},

		// ---------- 守卫边界 ----------
		{ID: "guard-01", Category: "GUARD", Cmd: bigHSET, Shape: "result", Guard: true, Ordered: true, Note: "写入 1001 字段供超限 HGETALL"},
		{ID: "guard-02", Category: "GUARD", Cmd: `HGETALL compat:{c}:guard:big_h`, Shape: "key_value", Guard: true, Note: "超 max_redis_count → 1105 且未读出"},
		{ID: "guard-03", Category: "GUARD", Cmd: bigSADD, Shape: "result", Guard: true, Ordered: true, Note: "写入 1001 成员供超限 SMEMBERS"},
		{ID: "guard-04", Category: "GUARD", Cmd: `SMEMBERS compat:{c}:guard:big_s`, Shape: "result", Guard: true, Note: "超 max_redis_count"},
		{ID: "guard-05", Category: "GUARD", Cmd: `LRANGE compat:{c}:list:l 0 1000`, Shape: "result", Guard: true, Note: "请求范围 1001 > max_redis_count"},
		{ID: "guard-06", Category: "GUARD", Cmd: overMGET, Shape: "key_value", Guard: true, Note: "MGET 1001 keys（同槽 hash tag）"},
		{ID: "guard-07", Category: "GUARD", Cmd: `SCAN 0 MATCH compat:{c}:* COUNT 1001`, Shape: "cursor_value", Guard: true, ScanFamily: true, Note: "COUNT 超限"},
	}

	return cases
}

func buildBigHSET(key string, n int) string {
	var b strings.Builder
	b.WriteString("HSET ")
	b.WriteString(key)
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, " f%d v%d", i, i)
	}
	return b.String()
}

func buildBigSADD(key string, n int) string {
	var b strings.Builder
	b.WriteString("SADD ")
	b.WriteString(key)
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, " m%d", i)
	}
	return b.String()
}

func buildOverMGET(n int) string {
	var b strings.Builder
	b.WriteString("MGET")
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, " compat:{c}:guard:mk%d", i)
	}
	return b.String()
}
