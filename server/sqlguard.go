package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"dataflow/app"

	"go.uber.org/zap"
)

// sqlLimit 是 variables 表中一个数值变量的内存副本，转发 SQL 时读取，不访问 sqlite。
type sqlLimit struct {
	name  string
	min   int64 // 允许设置的最小值
	deflt int64 // variables 中缺失或无效时使用的值
	cur   atomic.Int64
}

var (
	// maxLimit 是 SELECT 的 LIMIT 上限，maxOffset 是 OFFSET 上限，maxRedisCount 是 redis 命令一次返回的元素数上限。
	maxLimit      = sqlLimit{name: "max_query_limit", min: 1, deflt: 10000}
	maxOffset     = sqlLimit{name: "max_query_offset", min: 0, deflt: 1000000}
	maxRedisCount = sqlLimit{name: "max_redis_count", min: 1, deflt: 1000}

	// limitVars 是只能通过 SET GLOBAL 修改的拦截变量，避免普通用户通过会话变量放开限制。
	limitVars = map[string]*sqlLimit{maxLimit.name: &maxLimit, maxOffset.name: &maxOffset, maxRedisCount.name: &maxRedisCount}

	// limitMu 保证修改拦截变量时 sqlite 与内存的最终值一致。
	limitMu sync.Mutex
)

func init() {
	maxLimit.cur.Store(maxLimit.deflt)
	maxOffset.cur.Store(maxOffset.deflt)
	maxRedisCount.cur.Store(maxRedisCount.deflt)
}

// parse 解析并校验变量值。
func (l *sqlLimit) parse(value string) (int64, bool) {
	n, err := strconv.ParseInt(value, 10, 64)
	return n, err == nil && n >= l.min
}

// loadSQLLimits 启动时把 variables 表中的拦截变量读入内存，缺失或无效时使用默认值（保持拦截生效）。
func loadSQLLimits(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	rows, err := app.Meta.QueryContext(ctx, `SELECT name, value FROM variables WHERE name IN (?, ?, ?)`, maxLimit.name, maxOffset.name, maxRedisCount.name)
	if err != nil {
		return fmt.Errorf("query sql limit variables: %w", err)
	}
	defer rows.Close()
	loaded := make(map[string]string, len(limitVars))
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return fmt.Errorf("scan sql limit variable: %w", err)
		}
		loaded[name] = value
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate sql limit variables: %w", err)
	}
	for name, l := range limitVars {
		n, ok := l.parse(loaded[name])
		if !ok {
			n = l.deflt
			app.Logger.Warn("sql limit variable missing or invalid, use default", zap.String("name", name), zap.Int64("value", n))
		}
		l.cur.Store(n)
	}
	return nil
}

// checkSQLRules 拦截转发给 MySQL 的危险语句：
//   - 带 FROM 的 SELECT 必须带 LIMIT，LIMIT 与 OFFSET 不能超过 max_query_limit、max_query_offset；
//     无 FROM 的 SELECT 不强制 LIMIT，若写了仍校验数值上限；
//   - UPDATE、DELETE 必须带 WHERE。
//
// 只检查最外层（括号深度为 0）的子句，子查询中的 LIMIT、WHERE、FROM 不算数。WITH 语句按其主语句类型检查。
// toks 非空，且已通过 checkSQL。
func checkSQLRules(text string, toks []token) error {
	kind := strings.ToUpper(toks[0].text)
	if kind == "WITH" {
		// CTE 的定义都在括号内，括号外第一个 DML 关键字才是主语句
		kind = ""
		depth := 0
	find:
		for _, t := range toks[1:] {
			switch {
			case t.kind == 'y' && t.text == "(":
				depth++
			case t.kind == 'y' && t.text == ")":
				depth--
			case t.kind == 'w' && depth == 0:
				switch k := strings.ToUpper(t.text); k {
				case "SELECT", "UPDATE", "DELETE", "INSERT", "REPLACE":
					kind = k
					break find
				}
			}
		}
	}
	switch kind {
	case "SELECT", "UPDATE", "DELETE":
	default:
		return nil
	}
	// MySQL 会执行 /*! ... */ 中的内容，而分词时注释被丢弃，会让下面的检查看不到真实的 LIMIT、WHERE
	if strings.Contains(text, "/*!") || strings.Contains(text, "/*M!") {
		return newErr(1105, "HY000", "executable comments are not allowed in %s", kind)
	}

	hasWhere, hasLimit, hasFrom := false, false, false
	depth := 0
	for i, t := range toks {
		if t.kind == 'y' {
			switch t.text {
			case "(":
				depth++
			case ")":
				depth--
			}
			continue
		}
		if t.kind != 'w' || depth != 0 {
			continue
		}
		switch strings.ToUpper(t.text) {
		case "FROM":
			if kind == "SELECT" {
				hasFrom = true
			}
		case "WHERE":
			hasWhere = true
		case "LIMIT":
			if kind != "SELECT" {
				continue
			}
			hasLimit = true
			if err := checkLimit(toks[i+1:]); err != nil {
				return err
			}
		}
	}
	switch {
	case kind == "SELECT" && hasFrom && !hasLimit:
		return newErr(1105, "HY000", "SELECT must have a LIMIT clause, limit is at most %d", maxLimit.cur.Load())
	case kind != "SELECT" && !hasWhere:
		return newErr(1105, "HY000", "%s must have a WHERE clause", kind)
	}
	return nil
}

// checkLimit 检查 LIMIT 之后的 token：LIMIT n、LIMIT offset, n、LIMIT n OFFSET offset，数字必须是字面量。
func checkLimit(toks []token) error {
	num := func(i int) (uint64, error) {
		if i >= len(toks) {
			return 0, syntaxErr("")
		}
		if toks[i].kind != 'n' {
			return 0, syntaxErr(toks[i].text)
		}
		n, err := strconv.ParseUint(toks[i].text, 10, 64)
		if errors.Is(err, strconv.ErrRange) {
			return math.MaxUint64, nil
		}
		if err != nil {
			return 0, syntaxErr(toks[i].text)
		}
		return n, nil
	}

	count, err := num(0)
	if err != nil {
		return err
	}
	var offset uint64
	if len(toks) > 1 {
		switch t := toks[1]; {
		case t.kind == 'y' && t.text == ",":
			offset = count
			if count, err = num(2); err != nil {
				return err
			}
		case t.kind == 'w' && strings.EqualFold(t.text, "OFFSET"):
			if offset, err = num(2); err != nil {
				return err
			}
		}
	}
	if limit := maxLimit.cur.Load(); count > uint64(limit) {
		return newErr(1105, "HY000", "LIMIT %d exceeds the maximum allowed %d", count, limit)
	}
	if limit := maxOffset.cur.Load(); offset > uint64(limit) {
		return newErr(1105, "HY000", "OFFSET %d exceeds the maximum allowed %d", offset, limit)
	}
	return nil
}
