package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"dataflow/app"
)

// painlessQuote 转义 painless 单引号字符串中的字符，列名只能放在这种字符串里，不拼接用户输入的其它内容。
var painlessQuote = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

// updateES 执行 UPDATE：用 _update_by_query 更新 WHERE 匹配的文档，painless 脚本把 SET 的值写入 _source。
// 列名与 INSERT 相同：必须在 mapping 中（否则 1054），索引必须已存在（否则 1146）；日期字段的字符串字面量按 UTC 转为 RFC 3339。
// WHERE 的写法与 SELECT 相同，但只能是 es 能执行的条件，网关条件返回 1105（见 updateMongo）。
// 可选 LIMIT n 映射为 max_docs；LIMIT 0 不访问后端。多文档不是原子的：遇到错误时之前的文档可能已更新，错误信息中给出已更新的文档数。
// 更新期间被其它写入修改的文档会被跳过（conflicts=proceed），并在错误中报告；refresh=true 使结果立即可见。
func (c *conn) updateES(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseUpdate(p)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	list, err := esColumns(ctx, db, st.table)
	if err != nil {
		return err
	}
	cols := make(map[string]esColumn, len(list))
	for _, col := range list {
		cols[col.name] = col
	}
	for _, col := range st.cols {
		if _, ok := cols[col]; !ok {
			return esUnknownColumn(col, "field list")
		}
	}

	w := &esWhere{c: c, ctx: ctx, p: p, list: list, cols: cols}
	cond, err := w.or()
	if err != nil {
		return err
	}
	limit, hasLimit, err := parseUpdateLimit(p)
	if err != nil {
		return err
	}
	if hasLimit && limit == 0 {
		return c.writeOK(0)
	}
	if len(cond.resid) > 0 {
		return newErr(1105, "HY000", "UPDATE condition cannot be evaluated by elasticsearch (expressions, functions, field comparisons, and OR/NOT containing them are not supported)")
	}
	// 没有下推条件时匹配全部文档；query 为 null 时 es 会当作没有查询，这里显式写 match_all
	query := cond.q
	if query == nil {
		query = map[string]any{"match_all": map[string]any{}}
	}

	// 脚本逐列赋值：嵌套字段（如 user.id）的父对象不存在时先创建，只改该字段，其余字段保持不变。
	// 值通过 params 传入，列名只出现在转义后的单引号字符串中。
	var script strings.Builder
	params := make(map[string]any, len(st.cols))
	for i, col := range st.cols {
		v := st.vals[i]
		if s, ok := v.(string); ok && (cols[col].esType == "date" || cols[col].esType == "date_nanos") {
			if tm, ok := mongoParseTime(s); ok {
				v = tm.UTC().Format(time.RFC3339Nano)
			}
		}
		key := "v" + strconv.Itoa(i)
		params[key] = v
		parts := strings.Split(col, ".")
		obj := "ctx._source"
		for _, part := range parts[:len(parts)-1] {
			obj += "['" + painlessQuote.Replace(part) + "']"
			fmt.Fprintf(&script, "if (%s == null) { %s = new HashMap(); } ", obj, obj)
		}
		fmt.Fprintf(&script, "%s['%s'] = params.%s; ", obj, painlessQuote.Replace(parts[len(parts)-1]), key)
	}

	body, err := json.Marshal(map[string]any{
		"query": query,
		"script": map[string]any{
			"lang":   "painless",
			"source": script.String(),
			"params": params,
		},
	})
	if err != nil {
		return newErr(1105, "HY000", "encode update: %s", err.Error())
	}

	q := url.Values{}
	q.Set("refresh", "true")
	q.Set("conflicts", "proceed")
	if hasLimit {
		q.Set("max_docs", strconv.FormatUint(limit, 10))
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.Do(qctx, http.MethodPost,
		"/"+url.PathEscape(st.table)+"/_update_by_query?"+q.Encode(), bytes.NewReader(body))
	if err != nil {
		return newErr(1105, "HY000", "update on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return newErr(1105, "HY000", "update on database '%s': %s", db.Name, err.Error())
	}
	if resp.StatusCode != http.StatusOK {
		return newErr(1105, "HY000", "update on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	}
	var res struct {
		Updated          int64 `json:"updated"`
		VersionConflicts int64 `json:"version_conflicts"`
		TimedOut         bool  `json:"timed_out"`
		Failures         []struct {
			ID    string `json:"id"`
			Cause struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"cause"`
		} `json:"failures"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return newErr(1105, "HY000", "update on database '%s': decode response: %s", db.Name, err.Error())
	}
	switch {
	case len(res.Failures) > 0:
		f := res.Failures[0]
		return newErr(1105, "HY000", "update on database '%s' at document '%s' (%d documents updated): %s: %s",
			db.Name, f.ID, res.Updated, f.Cause.Type, f.Cause.Reason)
	case res.TimedOut:
		return newErr(1105, "HY000", "update on database '%s' timed out (%d documents updated)", db.Name, res.Updated)
	case res.VersionConflicts > 0:
		return newErr(1105, "HY000", "update on database '%s': %d documents changed concurrently and were skipped (%d documents updated)",
			db.Name, res.VersionConflicts, res.Updated)
	}
	return c.writeOK(uint64(res.Updated))
}
