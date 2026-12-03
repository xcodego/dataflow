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

// alterTableES 执行 ALTER TABLE：只支持 ADD [COLUMN] 添加字段（PUT _mapping）。需要 ADMIN 权限。
//
//	ALTER TABLE [db.]index ADD [COLUMN] col type [属性...] [, ADD [COLUMN] col type ...]
//
// 列类型与 CREATE TABLE 相同。不能修改或删除已有字段（es 不支持），DROP / MODIFY / CHANGE / RENAME 返回 1105。
// 列名已存在返回 1060；index 不存在返回 1146。
func (c *conn) alterTableES(ctx context.Context, db *app.Database, p *parser) error {
	if !p.kw("TABLE") {
		return newErr(1105, "HY000", "only ALTER TABLE is supported on elasticsearch")
	}
	table, err := esIndexName(p)
	if err != nil {
		return err
	}
	if strings.ContainsAny(table, "*,") {
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, table)
	}

	var cols []esColDef
	seen := map[string]bool{}
	for {
		if !p.kw("ADD") {
			t := p.peek()
			if t.kind == 'w' {
				switch strings.ToUpper(t.text) {
				case "DROP", "MODIFY", "CHANGE", "RENAME", "ALTER", "CONVERT", "ORDER", "ALGORITHM", "LOCK":
					return newErr(1105, "HY000", "ALTER TABLE %s is not supported on elasticsearch", strings.ToUpper(t.text))
				}
			}
			return syntaxErr(t.text)
		}
		p.kw("COLUMN")
		col, err := parseESColDef(p)
		if err != nil {
			return err
		}
		if seen[col.name] {
			return newErr(1060, "42S21", "Duplicate column name '%s'", col.name)
		}
		seen[col.name] = true
		cols = append(cols, col)
		if !p.sym(",") {
			break
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	existing, err := esColumns(ctx, db, table)
	if err != nil {
		return err
	}
	have := make(map[string]bool, len(existing))
	for _, col := range existing {
		have[col.name] = true
	}
	for _, col := range cols {
		if have[col.name] {
			return newErr(1060, "42S21", "Duplicate column name '%s'", col.name)
		}
	}

	props, err := esMappingProps(cols)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{"properties": props})
	if err != nil {
		return newErr(1105, "HY000", "encode alter table: %s", err.Error())
	}

	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	resp, err := db.ES.Do(qctx, http.MethodPut, "/"+url.PathEscape(table)+"/_mapping", bytes.NewReader(body))
	if err != nil {
		return newErr(1105, "HY000", "alter table on database '%s': %s", db.Name, err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return newErr(1105, "HY000", "alter table on database '%s': %s", db.Name, err.Error())
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return c.writeOK(0)
	case http.StatusNotFound:
		return newErr(1146, "42S02", "Table '%s.%s' doesn't exist", db.Name, table)
	default:
		return newErr(1105, "HY000", "alter table on database '%s': elasticsearch responded %s: %s",
			db.Name, resp.Status, strings.TrimSpace(string(data)))
	}
}
