package main

import (
	"fmt"
	"strings"
)

// Case 定义一条顺序依赖的 Redis 命令用例。同一阶段内按切片顺序执行。
type Case struct {
	ID       string
	Category string
	// Cmd 为发给 Dataflow / 直连 redis 的命令文本（不含 USE 前缀）。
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
	// Guard：守卫边界用例。直连成功 vs Dataflow 1105 记为预期现象，不计入产品缺陷。
	Guard bool
	// SyntaxOrArity：语法 / arity / 未知命令类错误，不要求错误文案一致。
	SyntaxOrArity bool
	// IsolateDirect：直连阶段用独立连接执行（避免 SELECT/MULTI/AUTH 污染主连接）。
	IsolateDirect bool
	// SkipDirect：直连阶段跳过（阻塞命令等）；仅记录 Dataflow 现象。
	SkipDirect bool
	Note       string
}

func buildCases() []Case {
	bigHSET := buildBigHSET("compat:guard:big_h", 1001)
	bigSADD := buildBigSADD("compat:guard:big_s", 1001)
	overMGET := buildOverMGET(1001)

	cases := []Case{
		// ---------- STRING ----------
		{ID: "str-01", Category: "STRING", Cmd: `SET compat:str:a hello`, Shape: "result", Ordered: true},
		{ID: "str-02", Category: "STRING", Cmd: `GET compat:str:a`, Shape: "result", Ordered: true},
		{ID: "str-03", Category: "STRING", Cmd: `SET compat:str:space "v v"`, Shape: "result", Ordered: true, Note: "双引号含空格"},
		{ID: "str-04", Category: "STRING", Cmd: `GET compat:str:space`, Shape: "result", Ordered: true},
		{ID: "str-05", Category: "STRING", Cmd: `SET compat:str:sq 'v v'`, Shape: "result", Ordered: true, Note: "单引号含空格"},
		{ID: "str-06", Category: "STRING", Cmd: `GET compat:str:sq`, Shape: "result", Ordered: true},
		{ID: "str-07", Category: "STRING", Cmd: `SET compat:str:hash#tag value#1`, Shape: "result", Ordered: true, Note: "参数含 #，redis 路径不得当注释剥掉"},
		{ID: "str-08", Category: "STRING", Cmd: `GET compat:str:hash#tag`, Shape: "result", Ordered: true},
		{ID: "str-09", Category: "STRING", Cmd: `MSET compat:str:m1 one compat:str:m2 two compat:str:m3 three`, Shape: "result", Ordered: true},
		{ID: "str-10", Category: "STRING", Cmd: `MGET compat:str:m1 compat:str:missing compat:str:m2`, Shape: "key_value", Ordered: true, Note: "部分缺失，value=NULL 行应省略"},
		{ID: "str-11", Category: "STRING", Cmd: `APPEND compat:str:a _world`, Shape: "result", Ordered: true},
		{ID: "str-12", Category: "STRING", Cmd: `STRLEN compat:str:a`, Shape: "result", Ordered: true},
		{ID: "str-13", Category: "STRING", Cmd: `GET compat:str:a`, Shape: "result", Ordered: true},
		{ID: "str-14", Category: "STRING", Cmd: `SET compat:str:n 10`, Shape: "result", Ordered: true},
		{ID: "str-15", Category: "STRING", Cmd: `INCR compat:str:n`, Shape: "result", Ordered: true},
		{ID: "str-16", Category: "STRING", Cmd: `DECR compat:str:n`, Shape: "result", Ordered: true},
		{ID: "str-17", Category: "STRING", Cmd: `SETNX compat:str:nx first`, Shape: "result", Ordered: true},
		{ID: "str-18", Category: "STRING", Cmd: `SETNX compat:str:nx second`, Shape: "result", Ordered: true},
		{ID: "str-19", Category: "STRING", Cmd: `GET compat:str:nx`, Shape: "result", Ordered: true},
		{ID: "str-20", Category: "STRING", Cmd: `SET compat:str:gd bye`, Shape: "result", Ordered: true},
		{ID: "str-21", Category: "STRING", Cmd: `GETDEL compat:str:gd`, Shape: "result", Ordered: true},
		{ID: "str-22", Category: "STRING", Cmd: `GET compat:str:gd`, Shape: "result", Ordered: true, Note: "已删除 → 零行"},
		{ID: "str-23", Category: "STRING", Cmd: `GET compat:str:no_such`, Shape: "result", Ordered: true, Note: "不存在 → 零行"},

		// ---------- HASH ----------
		{ID: "hash-01", Category: "HASH", Cmd: `HSET compat:hash:h f1 v1 f2 v2 f3 v3`, Shape: "result", Ordered: true},
		{ID: "hash-02", Category: "HASH", Cmd: `HGET compat:hash:h f2`, Shape: "result", Ordered: true},
		{ID: "hash-03", Category: "HASH", Cmd: `HMGET compat:hash:h f1 missing f3`, Shape: "key_value", Ordered: true, Note: "缺失 field 省略"},
		{ID: "hash-04", Category: "HASH", Cmd: `HGETALL compat:hash:h`, Shape: "key_value", Ordered: true},
		{ID: "hash-05", Category: "HASH", Cmd: `HEXISTS compat:hash:h f1`, Shape: "result", Ordered: true},
		{ID: "hash-06", Category: "HASH", Cmd: `HEXISTS compat:hash:h no`, Shape: "result", Ordered: true},
		{ID: "hash-07", Category: "HASH", Cmd: `HLEN compat:hash:h`, Shape: "result", Ordered: true},
		{ID: "hash-08", Category: "HASH", Cmd: `HINCRBY compat:hash:h cnt 5`, Shape: "result", Ordered: true},
		{ID: "hash-09", Category: "HASH", Cmd: `HINCRBY compat:hash:h cnt 3`, Shape: "result", Ordered: true},
		{ID: "hash-10", Category: "HASH", Cmd: `HGET compat:hash:h cnt`, Shape: "result", Ordered: true},
		{ID: "hash-11", Category: "HASH", Cmd: `HDEL compat:hash:h f2`, Shape: "result", Ordered: true},
		{ID: "hash-12", Category: "HASH", Cmd: `HGETALL compat:hash:h`, Shape: "key_value", Ordered: true},
		{ID: "hash-13", Category: "HASH", Cmd: `HGET compat:hash:h f2`, Shape: "result", Ordered: true, Note: "已删 field → 零行"},

		// ---------- LIST ----------
		{ID: "list-01", Category: "LIST", Cmd: `LPUSH compat:list:l c b a`, Shape: "result", Ordered: true},
		{ID: "list-02", Category: "LIST", Cmd: `RPUSH compat:list:l d e`, Shape: "result", Ordered: true},
		{ID: "list-03", Category: "LIST", Cmd: `LRANGE compat:list:l 0 -1`, Shape: "result", Ordered: true},
		{ID: "list-04", Category: "LIST", Cmd: `LLEN compat:list:l`, Shape: "result", Ordered: true},
		{ID: "list-05", Category: "LIST", Cmd: `LINDEX compat:list:l 0`, Shape: "result", Ordered: true},
		{ID: "list-06", Category: "LIST", Cmd: `LINDEX compat:list:l 2`, Shape: "result", Ordered: true},
		{ID: "list-07", Category: "LIST", Cmd: `LPOP compat:list:l`, Shape: "result", Ordered: true},
		{ID: "list-08", Category: "LIST", Cmd: `RPOP compat:list:l`, Shape: "result", Ordered: true},
		{ID: "list-09", Category: "LIST", Cmd: `LRANGE compat:list:l 0 -1`, Shape: "result", Ordered: true},
		{ID: "list-10", Category: "LIST", Cmd: `LRANGE compat:list:l 0 1`, Shape: "result", Ordered: true, Note: "上限内小范围"},

		// ---------- SET ----------
		{ID: "set-01", Category: "SET", Cmd: `SADD compat:set:s a b c d`, Shape: "result", Ordered: true},
		{ID: "set-02", Category: "SET", Cmd: `SADD compat:set:t c d e`, Shape: "result", Ordered: true},
		{ID: "set-03", Category: "SET", Cmd: `SMEMBERS compat:set:s`, Shape: "result", Unordered: true},
		{ID: "set-04", Category: "SET", Cmd: `SISMEMBER compat:set:s a`, Shape: "result", Ordered: true},
		{ID: "set-05", Category: "SET", Cmd: `SISMEMBER compat:set:s z`, Shape: "result", Ordered: true},
		{ID: "set-06", Category: "SET", Cmd: `SMISMEMBER compat:set:s a z b`, Shape: "key_value", Ordered: true, Note: "不存在成员仍返回 value=0"},
		{ID: "set-07", Category: "SET", Cmd: `SCARD compat:set:s`, Shape: "result", Ordered: true},
		{ID: "set-08", Category: "SET", Cmd: `SINTER compat:set:s compat:set:t`, Shape: "result", Unordered: true},
		{ID: "set-09", Category: "SET", Cmd: `SREM compat:set:s b`, Shape: "result", Ordered: true},
		{ID: "set-10", Category: "SET", Cmd: `SMEMBERS compat:set:s`, Shape: "result", Unordered: true},

		// ---------- ZSET ----------
		{ID: "zset-01", Category: "ZSET", Cmd: `ZADD compat:zset:z 1 a 2 b 3 c 4 d 5 e`, Shape: "result", Ordered: true},
		{ID: "zset-02", Category: "ZSET", Cmd: `ZCARD compat:zset:z`, Shape: "result", Ordered: true},
		{ID: "zset-03", Category: "ZSET", Cmd: `ZSCORE compat:zset:z c`, Shape: "result", Ordered: true},
		{ID: "zset-04", Category: "ZSET", Cmd: `ZCOUNT compat:zset:z 2 4`, Shape: "result", Ordered: true},
		{ID: "zset-05", Category: "ZSET", Cmd: `ZRANGE compat:zset:z 0 -1`, Shape: "result", Ordered: true},
		{ID: "zset-06", Category: "ZSET", Cmd: `ZRANGE compat:zset:z 0 -1 WITHSCORES`, Shape: "key_value", Ordered: true},
		{ID: "zset-07", Category: "ZSET", Cmd: `ZREVRANGE compat:zset:z 0 2`, Shape: "result", Ordered: true},
		{ID: "zset-08", Category: "ZSET", Cmd: `ZRANGEBYSCORE compat:zset:z 2 4`, Shape: "result", Ordered: true},
		{ID: "zset-09", Category: "ZSET", Cmd: `ZRANGEBYSCORE compat:zset:z 1 5 LIMIT 1 2`, Shape: "result", Ordered: true},
		{ID: "zset-10", Category: "ZSET", Cmd: `ZRANGEBYSCORE compat:zset:z 1 5 WITHSCORES LIMIT 0 3`, Shape: "key_value", Ordered: true},
		{ID: "zset-11", Category: "ZSET", Cmd: `ZREM compat:zset:z b`, Shape: "result", Ordered: true},
		{ID: "zset-12", Category: "ZSET", Cmd: `ZRANGE compat:zset:z 0 -1 WITHSCORES`, Shape: "key_value", Ordered: true},

		// ---------- KEY / TTL ----------
		{ID: "key-01", Category: "KEY", Cmd: `EXISTS compat:str:a compat:nope`, Shape: "result", Ordered: true},
		{ID: "key-02", Category: "KEY", Cmd: `TYPE compat:str:a`, Shape: "result", Ordered: true},
		{ID: "key-03", Category: "KEY", Cmd: `TYPE compat:hash:h`, Shape: "result", Ordered: true},
		{ID: "key-04", Category: "KEY", Cmd: `TYPE compat:list:l`, Shape: "result", Ordered: true},
		{ID: "key-05", Category: "KEY", Cmd: `TYPE compat:set:s`, Shape: "result", Ordered: true},
		{ID: "key-06", Category: "KEY", Cmd: `TYPE compat:zset:z`, Shape: "result", Ordered: true},
		{ID: "key-07", Category: "KEY", Cmd: `SET compat:ttl:k temp`, Shape: "result", Ordered: true},
		{ID: "key-08", Category: "KEY", Cmd: `EXPIRE compat:ttl:k 60`, Shape: "result", Ordered: true},
		{ID: "key-09", Category: "KEY", Cmd: `TTL compat:ttl:k`, Shape: "result", Ordered: true, Note: "TTL 为动态值，对比时放宽为同号段"},
		{ID: "key-10", Category: "KEY", Cmd: `DEL compat:ttl:k`, Shape: "result", Ordered: true},
		{ID: "key-11", Category: "KEY", Cmd: `EXISTS compat:ttl:k`, Shape: "result", Ordered: true},

		// ---------- SCAN 族（小数据集，MATCH/COUNT；完整页内元素 + cursor=0） ----------
		{ID: "scan-01", Category: "SCAN", Cmd: `SET compat:scan:k1 v1`, Shape: "result", Ordered: true},
		{ID: "scan-02", Category: "SCAN", Cmd: `SET compat:scan:k2 v2`, Shape: "result", Ordered: true},
		{ID: "scan-03", Category: "SCAN", Cmd: `SET compat:scan:other x`, Shape: "result", Ordered: true},
		{ID: "scan-04", Category: "SCAN", Cmd: `SCAN 0 MATCH compat:scan:k* COUNT 100`, Shape: "cursor_value", ScanFamily: true},
		{ID: "scan-05", Category: "SCAN", Cmd: `HSET compat:scan:h a 1 b 2 c 3`, Shape: "result", Ordered: true},
		{ID: "scan-06", Category: "SCAN", Cmd: `HSCAN compat:scan:h 0 MATCH * COUNT 100`, Shape: "cursor_key_value", ScanFamily: true},
		{ID: "scan-07", Category: "SCAN", Cmd: `SADD compat:scan:s m1 m2 m3`, Shape: "result", Ordered: true},
		{ID: "scan-08", Category: "SCAN", Cmd: `SSCAN compat:scan:s 0 MATCH * COUNT 100`, Shape: "cursor_value", ScanFamily: true},
		{ID: "scan-09", Category: "SCAN", Cmd: `ZADD compat:scan:z 1 x 2 y 3 z`, Shape: "result", Ordered: true},
		{ID: "scan-10", Category: "SCAN", Cmd: `ZSCAN compat:scan:z 0 MATCH * COUNT 100`, Shape: "cursor_key_value", ScanFamily: true},

		// ---------- 上限内放行 ----------
		{ID: "limit-ok-01", Category: "LIMIT_OK", Cmd: `HGETALL compat:hash:h`, Shape: "key_value", Ordered: true, Note: "字段数远小于 max_redis_count"},
		{ID: "limit-ok-02", Category: "LIMIT_OK", Cmd: `LRANGE compat:list:l 0 10`, Shape: "result", Ordered: true},
		{ID: "limit-ok-03", Category: "LIMIT_OK", Cmd: `ZRANGE compat:zset:z 0 10`, Shape: "result", Ordered: true},
		{ID: "limit-ok-04", Category: "LIMIT_OK", Cmd: `SCAN 0 MATCH compat:scan:* COUNT 10`, Shape: "cursor_value", ScanFamily: true},

		// ---------- 边界 / 异常（非守卫） ----------
		{ID: "err-01", Category: "ERROR", Cmd: `GET`, Shape: "result", SyntaxOrArity: true, Note: "arity 不足"},
		{ID: "err-02", Category: "ERROR", Cmd: `SET compat:err:only_one`, Shape: "result", SyntaxOrArity: true, Note: "arity 不足"},
		{ID: "err-03", Category: "ERROR", Cmd: `NOTACOMMAND compat:x`, Shape: "result", SyntaxOrArity: true, Note: "未知命令"},
		{ID: "err-04", Category: "ERROR", Cmd: `HGET compat:str:a f`, Shape: "result", Note: "WRONGTYPE：对 string 做 hash 操作"},
		{ID: "err-05", Category: "ERROR", Cmd: `SMEMBERS compat:str:a`, Shape: "result", Note: "WRONGTYPE"},
		{ID: "err-06", Category: "ERROR", Cmd: `LPUSH compat:hash:h x`, Shape: "result", Note: "WRONGTYPE"},
		{ID: "err-07", Category: "ERROR", Cmd: `ZRANGE compat:set:s 0 -1`, Shape: "result", Note: "WRONGTYPE"},

		// ---------- 守卫边界：仅 max_redis_count 超限（KEYS/管理/阻塞/SQL 本轮不测） ----------
		{ID: "guard-01", Category: "GUARD", Cmd: bigHSET, Shape: "result", Guard: true, Ordered: true, Note: "写入 1001 字段供超限 HGETALL"},
		{ID: "guard-02", Category: "GUARD", Cmd: `HGETALL compat:guard:big_h`, Shape: "key_value", Guard: true, Note: "超 max_redis_count → 1105 且未读出"},
		{ID: "guard-03", Category: "GUARD", Cmd: bigSADD, Shape: "result", Guard: true, Ordered: true, Note: "写入 1001 成员供超限 SMEMBERS"},
		{ID: "guard-04", Category: "GUARD", Cmd: `SMEMBERS compat:guard:big_s`, Shape: "result", Guard: true, Note: "超 max_redis_count"},
		{ID: "guard-05", Category: "GUARD", Cmd: `LRANGE compat:list:l 0 1000`, Shape: "result", Guard: true, Note: "请求范围 1001 > max_redis_count"},
		{ID: "guard-06", Category: "GUARD", Cmd: overMGET, Shape: "key_value", Guard: true, Note: "MGET 1001 keys"},
		{ID: "guard-07", Category: "GUARD", Cmd: `SCAN 0 MATCH compat:* COUNT 1001`, Shape: "cursor_value", Guard: true, ScanFamily: true, Note: "COUNT 超限"},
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
		fmt.Fprintf(&b, " compat:guard:mk%d", i)
	}
	return b.String()
}
