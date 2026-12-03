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

// createTableES 执行 CREATE TABLE：按列定义创建 index 与 mapping。需要 ADMIN 权限。
//
//	CREATE TABLE [IF NOT EXISTS] [db.]index (col type [NULL|NOT NULL] [DEFAULT lit] [COMMENT '...'], ...)
//	[ENGINE[=]...] [DEFAULT CHARSET[=]...] [COLLATE[=]...]
//
// 列类型与 SHOW CREATE TABLE 对应（见 parseESColType）；COMMENT 'es type: T' 可指定 es 类型以便往返。
// 嵌套字段写作 user.id。不支持主键、索引、表级约束。index 已存在返回 1050；IF NOT EXISTS 时视为成功。
func (c *conn) createTableES(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("TABLE") {
		return newErr(1105, "HY000", "only CREATE TABLE is supported on elasticsearch")
	}
	ifNotExists := false
	if p.kw("IF") {
		if !p.kw("NOT") || !p.kw("EXISTS") {
			return syntaxErr(p.peek().text)
		}
		ifNotExists = true
	}
	table, err := esIndexName(p)
	if err != nil {
		return err
	}
	if strings.ContainsAny(table, "*,") {
		return newErr(1105, "HY000", "invalid table name '%s'", table)
	}
	cols, err := parseESColList(p)
	if err != nil {
		return err
	}
	if err := parseESTableOptions(p); err != nil {
		return err
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	props, err := esMappingProps(cols)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{
		"mappings": map[string]any{"properties": props},
	})
	if err != nil {
		return newErr(1105, "HY000", "encode create table: %s", err.Error())
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.Do(qctx, http.MethodPut, "/"+url.PathEscape(table), bytes.NewReader(body))
	if err != nil {
		return newErr(1105, "HY000", "create table on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return newErr(1105, "HY000", "create table on database '%s': %s", db.Name, err.Error())
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated:
		return c.writeOK(0)
	case http.StatusBadRequest:
		if ifNotExists && bytes.Contains(data, []byte("resource_already_exists_exception")) {
			return c.writeOK(0)
		}
		if bytes.Contains(data, []byte("resource_already_exists_exception")) {
			return newErr(1050, "42S01", "Table '%s.%s' already exists", db.Name, table)
		}
		return newErr(1105, "HY000", "create table on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	default:
		return newErr(1105, "HY000", "create table on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	}
}
