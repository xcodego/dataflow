package server

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"

	"dataflow/app"
)

// dropES 执行 DROP TABLE：删除 index。index 不存在返回 1146；带 IF EXISTS 时视为成功。
// 需要 ADMIN 权限。通配符与逗号会匹配多个 index，拒绝（1146）。不支持 DROP DATABASE（由网关处理）及其它 DROP 形式。
func (c *conn) dropES(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseDropTable(p)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	notFound := newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, st.table)
	if strings.ContainsAny(st.table, "*,") {
		if st.ifExists {
			return c.writeOK(0)
		}
		return notFound
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.Do(qctx, http.MethodDelete, "/"+url.PathEscape(st.table), nil)
	if err != nil {
		return newErr(1105, "HY000", "drop table on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return newErr(1105, "HY000", "drop table on database '%s': %s", db.Name, err.Error())
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return c.writeOK(0)
	case http.StatusNotFound:
		if st.ifExists {
			return c.writeOK(0)
		}
		return notFound
	default:
		return newErr(1105, "HY000", "drop table on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	}
}
