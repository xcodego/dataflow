package server

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	dbTimeout = 5 * time.Second

	comInitDB      = 0x02
	comQuery       = 0x03
	comFieldList   = 0x04
	comPing        = 0x0e
	comStmtPrepare = 0x16
	comResetConn   = 0x1f
)

// dispatch 处理客户端发来的一条命令（QUIT 由连接层处理），返回的错误由连接层转成 ERR 包。
func (c *conn) dispatch(ctx context.Context, cmd byte, body []byte) error {
	switch cmd {
	case comPing:
		return c.writeOK(0)
	case comInitDB:
		c.db = string(body)
		return c.writeOK(0)
	case comResetConn:
		clear(c.vars)
		return c.writeOK(0)
	case comQuery:
		return c.query(ctx, string(body))
	case comFieldList:
		return c.writeEOF()
	case comStmtPrepare:
		return newErr(1295, "HY000", "prepared statements are not supported")
	}
	return newErr(1047, "08S01", "Unknown command")
}

// query 区分网关语句与转发语句：网关语句由网关处理，其余语句转发给 USE 选中的外部库。
// tokenize 失败时无法判断语句归属，交给 forward 按目标库类型处理（redis 参数中的引号不是 SQL 语法）。
func (c *conn) query(ctx context.Context, text string) error {
	// USE name <语句>：只作用于这一条语句，原样转发，不参与下面的分类
	if m := useRawRe.FindStringSubmatch(text); m != nil && strings.Trim(m[2], " \t\r\n;") != "" {
		return c.forwardOnce(ctx, m[1], m[2])
	}
	toks, err := tokenize(text)
	if err == nil {
		for len(toks) > 0 && toks[len(toks)-1].kind == 'y' && toks[len(toks)-1].text == ";" {
			toks = toks[:len(toks)-1]
		}
		if len(toks) == 0 {
			return newErr(1065, "42000", "Query was empty")
		}
		if isGatewayStmt(toks) {
			return c.gatewayQuery(ctx, toks)
		}
	}
	return c.forward(ctx, text, toks, err)
}

// isGatewayStmt 判断语句是否属于网关自身的管理语句。同名关键字的其它形式（如 CREATE TABLE、SELECT ... FROM、
// SET k v）不属于网关，需要转发给当前库。
func isGatewayStmt(toks []token) bool {
	tok := func(i int) token {
		if i < len(toks) {
			return toks[i]
		}
		return token{}
	}
	word := func(i int) string {
		if t := tok(i); t.kind == 'w' {
			return strings.ToUpper(t.text)
		}
		return ""
	}
	switch word(0) {
	case "USE", "GRANT", "REVOKE":
		return true
	case "CREATE", "DROP":
		return word(1) == "DATABASE" || word(1) == "USER"
	case "ALTER":
		return word(1) == "USER"
	case "SHOW":
		i := 1
		if w := word(i); w == "GLOBAL" || w == "SESSION" || w == "LOCAL" {
			i++
		}
		switch word(i) {
		case "DATABASE", "DATABASES", "SCHEMA", "SCHEMAS", "GRANTS", "VARIABLES", "TABLES", "TABLE":
			return true
		case "FULL":
			return word(i+1) == "TABLES" || word(i+1) == "TABLE"
		case "CREATE":
			return word(i+1) == "DATABASE" || word(i+1) == "SCHEMA"
		}
		return false
	case "SET":
		switch word(1) {
		case "NAMES", "PASSWORD", "GLOBAL", "SESSION", "LOCAL":
			return true
		}
		// SET @@var = ... 与 SET name = ... 是会话变量，SET k v 等是 redis 命令
		return tok(1).kind == 'v' && strings.HasPrefix(tok(1).text, "@@") ||
			tok(2).kind == 'y' && (tok(2).text == "=" || tok(2).text == ":=")
	case "SELECT":
		// 带 FROM 的查询交给外部库
		return !slices.ContainsFunc(toks, func(t token) bool { return t.kind == 'w' && strings.EqualFold(t.text, "FROM") })
	}
	return false
}

// gatewayQuery 处理网关语句，调用前已由 isGatewayStmt 确认语句归网关。
func (c *conn) gatewayQuery(ctx context.Context, toks []token) error {
	p := &parser{toks: toks}
	switch {
	case p.kw("SELECT"):
		return c.selectStmt(ctx, p)
	case p.kw("SHOW"):
		return c.showStmt(ctx, p)
	case p.kw("SET"):
		return c.setStmt(ctx, p)
	case p.kw("ALTER"):
		return c.alterUser(ctx, p)
	case p.kw("CREATE"):
		if p.kw("DATABASE") {
			return c.createDatabase(ctx, p)
		}
		return c.createUser(ctx, p)
	case p.kw("DROP"):
		if p.kw("DATABASE") {
			return c.dropDatabase(ctx, p)
		}
		return c.dropUser(ctx, p)
	case p.kw("GRANT"):
		return c.grantStmt(ctx, p, false)
	case p.kw("REVOKE"):
		return c.grantStmt(ctx, p, true)
	case p.kw("USE"):
		t := p.next()
		if (t.kind != 'w' && t.kind != 'i') || !p.done() {
			return syntaxErr(t.text)
		}
		c.db = t.text
		return c.writeOK(0)
	}
	return newErr(1105, "HY000", "unsupported statement")
}

// selectStmt 支持无 FROM 的 SELECT：系统变量、字面量以及少量内置函数。
func (c *conn) selectStmt(ctx context.Context, p *parser) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	var cols []string
	var row []sql.NullString
	for {
		t := p.next()
		var name string
		var val sql.NullString
		switch t.kind {
		case 'v':
			scope, vname, ok := splitVar(t.text)
			if !ok || strings.HasPrefix(t.text, "@@@") || !strings.HasPrefix(t.text, "@@") {
				return newErr(1193, "HY000", "Unknown system variable '%s'", strings.TrimLeft(t.text, "@"))
			}
			v, err := c.getVar(ctx, scope, vname)
			if err != nil {
				return err
			}
			name, val = t.text, sql.NullString{String: v, Valid: true}
		case 's', 'n':
			name, val = t.text, sql.NullString{String: t.text, Valid: true}
		case 'w':
			name = t.text
			if strings.EqualFold(t.text, "NULL") {
				break
			}
			if !p.sym("(") || !p.sym(")") {
				return syntaxErr(p.peek().text)
			}
			name += "()"
			switch strings.ToUpper(t.text) {
			case "VERSION":
				v, err := c.getVar(ctx, "global", "version")
				if err != nil {
					return err
				}
				val = sql.NullString{String: v, Valid: true}
			case "DATABASE", "SCHEMA":
				val = sql.NullString{String: c.db, Valid: c.db != ""}
			case "USER", "SESSION_USER", "SYSTEM_USER":
				val = sql.NullString{String: c.user + "@" + c.host, Valid: true}
			case "CURRENT_USER":
				val = sql.NullString{String: c.user + "@" + c.userHost, Valid: true}
			case "CONNECTION_ID":
				val = sql.NullString{String: strconv.FormatUint(uint64(c.id), 10), Valid: true}
			default:
				return newErr(1305, "42000", "FUNCTION %s does not exist", t.text)
			}
		default:
			return syntaxErr(t.text)
		}
		if p.kw("AS") {
			a := p.next()
			if a.kind != 'w' && a.kind != 'i' && a.kind != 's' {
				return syntaxErr(a.text)
			}
			name = a.text
		} else if a := p.peek(); a.kind == 'i' || a.kind == 's' ||
			a.kind == 'w' && !strings.EqualFold(a.text, "LIMIT") && !strings.EqualFold(a.text, "FROM") {
			name = p.next().text
		}
		cols = append(cols, name)
		row = append(row, val)
		if !p.sym(",") {
			break
		}
	}
	if p.kw("FROM") {
		return newErr(1105, "HY000", "SELECT ... FROM is not supported")
	}
	empty := false
	if p.kw("LIMIT") {
		n := p.next()
		if n.kind != 'n' {
			return syntaxErr(n.text)
		}
		empty = n.text == "0"
		if p.kw("OFFSET") {
			o := p.next()
			if o.kind != 'n' {
				return syntaxErr(o.text)
			}
			empty = empty || o.text != "0"
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	rows := [][]sql.NullString{row}
	if empty {
		rows = nil
	}
	return c.writeResultSet(cols, rows)
}
