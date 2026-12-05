package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"dataflow/app"
)

// insertES 执行 INSERT（INSERT 已被读取，见 forwardES）：每行写成一个文档，经 _bulk 的 create 动作写入。索引必须已存在（不存在返回 1146）。
// 列名必须在 mapping 中，与 SELECT 一致，否则返回 1054；例外是 _id 列，它不属于 mapping，作为文档 id。
// 日期字段的字符串字面量按 UTC 转为 RFC 3339。多行不是原子的：遇到错误时之前的行可能已写入，错误信息中给出已写入的行数。
func (c *conn) insertES(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseInsert(p)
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
	types := make(map[string]string, len(list))
	for _, col := range list {
		types[col.name] = col.esType
	}
	for _, col := range st.cols {
		if _, ok := types[col]; !ok && col != "_id" {
			return esUnknownColumn(col, "field list")
		}
	}

	body := getBytesBuffer()
	defer putBytesBuffer(body)
	for _, row := range st.rows {
		for i, col := range st.cols {
			if s, ok := row[i].(string); ok && (types[col] == "date" || types[col] == "date_nanos") {
				if tm, ok := mongoParseTime(s); ok {
					row[i] = tm.UTC().Format(time.RFC3339Nano)
				}
			}
		}
		doc, err := insertDoc(st.cols, row)
		if err != nil {
			return err
		}
		action := map[string]any{}
		if id, ok := doc["_id"]; ok {
			delete(doc, "_id")
			text, err := esIDText(id)
			if err != nil {
				return err
			}
			action["_id"] = text
		}
		meta, err := json.Marshal(map[string]any{"create": action})
		if err != nil {
			return newErr(1105, "HY000", "encode insert: %s", err.Error())
		}
		data, err := json.Marshal(doc)
		if err != nil {
			return newErr(1105, "HY000", "encode insert: %s", err.Error())
		}
		body.Write(meta)
		body.WriteByte('\n')
		body.Write(data)
		body.WriteByte('\n')
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.DoNDJSON(qctx, http.MethodPost, "/"+url.PathEscape(st.table)+"/_bulk", body)
	if err != nil {
		return newErr(1105, "HY000", "insert on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return newErr(1105, "HY000", "insert on database '%s': %s", db.Name, err.Error())
	}
	if resp.StatusCode != http.StatusOK {
		return newErr(1105, "HY000", "insert on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	}
	var res struct {
		Items []map[string]struct {
			Status int `json:"status"`
			Error  struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
		} `json:"items"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return newErr(1105, "HY000", "insert on database '%s': decode response: %s", db.Name, err.Error())
	}
	if len(res.Items) != len(st.rows) {
		return newErr(1105, "HY000", "insert on database '%s': elasticsearch returned %d results for %d rows",
			db.Name, len(res.Items), len(st.rows))
	}
	written := 0
	for i, item := range res.Items {
		for _, r := range item {
			if r.Status < 300 {
				written++
				continue
			}
			if r.Status == http.StatusConflict {
				return newErr(1062, "23000", "Duplicate entry for key '_id' at row %d (%d rows written)", i+1, written)
			}
			return newErr(1105, "HY000", "insert on database '%s' at row %d (%d rows written): %s: %s",
				db.Name, i+1, written, r.Error.Type, r.Error.Reason)
		}
	}
	return c.writeOK(uint64(written))
}

// esIDText 把 _id 列的值转为文档 id 的文本形式。
func esIDText(v any) (string, error) {
	switch x := v.(type) {
	case string:
		return x, nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	case bool:
		return strconv.FormatBool(x), nil
	}
	return "", newErr(1105, "HY000", "column '_id' must be a scalar value")
}
