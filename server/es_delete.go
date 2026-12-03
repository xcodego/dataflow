package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"

	"dataflow/app"
)

// deleteES 执行 DELETE：用 _delete_by_query 删除 WHERE 匹配的文档。索引必须已存在（否则 1146）。
// WHERE 的写法与 SELECT 相同，但只能是 es 能执行的条件，网关条件返回 1105（见 updateMongo）。
// 多文档不是原子的：遇到错误时之前的文档可能已删除，错误信息中给出已删除的文档数。
// 删除期间被其它写入修改的文档会被跳过（conflicts=proceed），并在错误中报告；refresh=true 使结果立即可见。
func (c *conn) deleteES(ctx context.Context, db *app.Database, p *parser) error {
	table, err := parseDelete(p)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permWrite); err != nil {
		return err
	}
	list, err := esColumns(ctx, db, table)
	if err != nil {
		return err
	}
	cols := make(map[string]esColumn, len(list))
	for _, col := range list {
		cols[col.name] = col
	}

	w := &esWhere{c: c, ctx: ctx, p: p, list: list, cols: cols}
	cond, err := w.or()
	if err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if len(cond.resid) > 0 {
		return newErr(1105, "HY000", "DELETE condition cannot be evaluated by elasticsearch (expressions, functions, field comparisons, and OR/NOT containing them are not supported)")
	}
	query := cond.q
	if query == nil {
		query = map[string]any{"match_all": map[string]any{}}
	}

	body, err := json.Marshal(map[string]any{"query": query})
	if err != nil {
		return newErr(1105, "HY000", "encode delete: %s", err.Error())
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.Do(qctx, http.MethodPost,
		"/"+url.PathEscape(table)+"/_delete_by_query?refresh=true&conflicts=proceed", bytes.NewReader(body))
	if err != nil {
		return newErr(1105, "HY000", "delete on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return newErr(1105, "HY000", "delete on database '%s': %s", db.Name, err.Error())
	}
	if resp.StatusCode != http.StatusOK {
		return newErr(1105, "HY000", "delete on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	}
	var res struct {
		Deleted          int64 `json:"deleted"`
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
		return newErr(1105, "HY000", "delete on database '%s': decode response: %s", db.Name, err.Error())
	}
	switch {
	case len(res.Failures) > 0:
		f := res.Failures[0]
		return newErr(1105, "HY000", "delete on database '%s' at document '%s' (%d documents deleted): %s: %s",
			db.Name, f.ID, res.Deleted, f.Cause.Type, f.Cause.Reason)
	case res.TimedOut:
		return newErr(1105, "HY000", "delete on database '%s' timed out (%d documents deleted)", db.Name, res.Deleted)
	case res.VersionConflicts > 0:
		return newErr(1105, "HY000", "delete on database '%s': %d documents changed concurrently and were skipped (%d documents deleted)",
			db.Name, res.VersionConflicts, res.Deleted)
	}
	return c.writeOK(uint64(res.Deleted))
}
