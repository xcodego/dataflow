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
	comProcessKill = 0x0c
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
		name := string(body)
		if err := c.ensureNoTxUSE(name); err != nil {
			return err
		}
		c.db = name
		return c.writeOK(0)
	case comResetConn:
		c.abortSQLConn()
		clear(c.vars)
		c.clearStmts()
		return c.writeOK(0)
	case comProcessKill:
		if len(body) < 4 {
			return newErr(1064, "42000", "malformed COM_PROCESS_KILL packet")
		}
		id := uint32(body[0]) | uint32(body[1])<<8 | uint32(body[2])<<16 | uint32(body[3])<<24
		return c.killByID(id, false)
	case comQuery:
		return c.query(ctx, string(body))
	case comFieldList:
		return c.writeEOF()
	case comStmtPrepare:
		return c.stmtPrepare(ctx, string(body))
	case comStmtExecute:
		return c.stmtExecute(ctx, body)
	case comStmtClose:
		return c.stmtClose(body)
	case comStmtReset:
		return c.stmtReset(body)
	case comStmtSendLongData:
		return c.stmtSendLongData(body)
	}
	return newErr(1047, "08S01", "Unknown command")
}

// alwaysGatewayForms 是无论是否已 USE、是否带 USE name 前缀都由网关处理的语句形式。
// 每项为从语句开头起连续匹配的关键字（不区分大小写）。后续同类语句往这里追加即可。
// SHOW 全部由网关入口处理（元数据本地执行；需后端的形式由网关按目标库转调）。
// KILL 取消/断开目标连接，始终网关，不转发。
// CREATE/DROP/PAUSE/RESUME CDC 管理跨库 CDC 任务，始终网关。
// SELECT DATABASE()/SCHEMA() 另见 isSelectDatabaseStmt，同样始终网关。
// SET 不进名单：无 USE name 前缀时按 isGatewaySetStmt 形态判断；USE name SET … 一律转发 name。
var alwaysGatewayForms = [][]string{
	{"CREATE", "DATABASE"},
	{"CREATE", "CDC"},
	{"DROP", "DATABASE"},
	{"DROP", "CDC"},
	{"PAUSE", "CDC"},
	{"RESUME", "CDC"},
	{"SHOW"},
	{"KILL"},
}

// isAlwaysGatewayStmt 判断语句是否属于 alwaysGatewayForms 或 SELECT DATABASE()/SCHEMA()（始终由网关处理，绝不转发）。
func isAlwaysGatewayStmt(toks []token) bool {
	for _, form := range alwaysGatewayForms {
		if matchKeywordPrefix(toks, form) {
			return true
		}
	}
	return isSelectDatabaseStmt(toks)
}

// isSelectDatabaseStmt 判断是否为 SELECT DATABASE()|SCHEMA() [AS alias] [LIMIT …]（始终网关，返回逻辑库名）。
func isSelectDatabaseStmt(toks []token) bool {
	if len(toks) < 4 {
		return false
	}
	if toks[0].kind != 'w' || !strings.EqualFold(toks[0].text, "SELECT") {
		return false
	}
	if toks[1].kind != 'w' || (!strings.EqualFold(toks[1].text, "DATABASE") && !strings.EqualFold(toks[1].text, "SCHEMA")) {
		return false
	}
	if toks[2].kind != 'y' || toks[2].text != "(" || toks[3].kind != 'y' || toks[3].text != ")" {
		return false
	}
	i := 4
	if i < len(toks) && toks[i].kind == 'w' && strings.EqualFold(toks[i].text, "AS") {
		i++
		if i >= len(toks) || (toks[i].kind != 'w' && toks[i].kind != 'i' && toks[i].kind != 's') {
			return false
		}
		i++
	} else if i < len(toks) {
		t := toks[i]
		if t.kind == 'i' || t.kind == 's' ||
			(t.kind == 'w' && !strings.EqualFold(t.text, "LIMIT") && !strings.EqualFold(t.text, "FROM") && !strings.EqualFold(t.text, "OFFSET")) {
			i++
		}
	}
	if i < len(toks) && toks[i].kind == 'w' && strings.EqualFold(toks[i].text, "LIMIT") {
		i++
		if i >= len(toks) || toks[i].kind != 'n' {
			return false
		}
		i++
		if i < len(toks) && toks[i].kind == 'w' && strings.EqualFold(toks[i].text, "OFFSET") {
			i++
			if i >= len(toks) || toks[i].kind != 'n' {
				return false
			}
			i++
		}
	}
	return i == len(toks)
}

// isGatewaySetStmt 判断是否是改 variables / 会话设置的 SET（无 USE name 前缀时由网关执行）。
// SET NAMES|PASSWORD|GLOBAL|SESSION|LOCAL …、SET @@var …、SET name =|:= … 为真；
// SET k v（redis）为假。带 USE name 前缀的 SET 不走此判断，直接转发 name。
func isGatewaySetStmt(toks []token) bool {
	if len(toks) == 0 || toks[0].kind != 'w' || !strings.EqualFold(toks[0].text, "SET") {
		return false
	}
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
	switch word(1) {
	case "NAMES", "PASSWORD", "GLOBAL", "SESSION", "LOCAL":
		return true
	}
	return tok(1).kind == 'v' && strings.HasPrefix(tok(1).text, "@@") ||
		tok(2).kind == 'y' && (tok(2).text == "=" || tok(2).text == ":=")
}

// matchKeywordPrefix 判断 toks 开头是否依次为 words 中的关键字（不区分大小写）。
func matchKeywordPrefix(toks []token, words []string) bool {
	if len(toks) < len(words) {
		return false
	}
	for i, w := range words {
		if toks[i].kind != 'w' || !strings.EqualFold(toks[i].text, w) {
			return false
		}
	}
	return true
}

// query 按是否有 USE 决定执行方：
//  1. alwaysGatewayForms（CREATE/DROP DATABASE、全部 SHOW、KILL）与 SELECT DATABASE()/SCHEMA()
//     任何情况下由网关处理；CREATE/DROP DATABASE、KILL、SELECT DATABASE()/SCHEMA() 忽略 USE name 前缀；
//     SHOW 仍由网关执行，但 USE name SHOW … 用 name 作为目标库（按后端类型转调 TABLES/INDEX 等）；
//  2. 语句自带 USE name <语句>：优先，一次性转发给 name（不改会话当前库）；
//     任意 USE name SET …（含变量形态与 redis SET k v）均走此路径；
//  3. 否则若会话已 USE：数据语句按后端类型通通 forward（含无 FROM 的其它 SELECT、redis SET k v）；
//     变量形态 SET 等网关元数据语句仍留在网关；
//  4. 否则（无 USE）：变量形态 SET / 其它网关语句由网关执行；redis SET k v 等鉴权后返回错误。
//
// USE / UNUSE 本身是会话选库，始终由网关处理。tokenize 失败且会话已 USE 时交给 forward
// （redis 参数中的引号不是 SQL 语法）；无 USE 时鉴权后返回词法错误。
func (c *conn) query(ctx context.Context, text string) error {
	toks, spans, err := tokenizeSpans(text)
	// USE name <语句>：只作用于这一条，优先级高于会话 USE。
	// name 之后只有注释或 ; 时不算语句，按 USE name 处理（设置会话的当前库）。
	if err == nil && len(toks) > 2 && isWord(toks[0], "USE") && (toks[1].kind == 'w' || toks[1].kind == 'i') {
		ident := text[spans[1].start:spans[1].end]
		restText, rest, restSpans := splitUseRest(text, toks, spans)
		for len(rest) > 0 && rest[len(rest)-1].kind == 'y' && rest[len(rest)-1].text == ";" {
			rest = rest[:len(rest)-1]
			restSpans = restSpans[:len(restSpans)-1]
		}
		if len(rest) > 0 {
			// 始终网关：SHOW 用 name 作目标库；CREATE/DROP DATABASE、SELECT DATABASE 忽略 name。
			// 其余（含任意 SET）转发 name。
			if isAlwaysGatewayStmt(rest) {
				if matchKeywordPrefix(rest, []string{"SHOW"}) {
					return c.gatewayShow(ctx, restText, rest, restSpans, useIdentName(ident))
				}
				return c.gatewayQuery(ctx, restText, rest, restSpans)
			}
			return c.forwardOnceParsed(ctx, ident, restText, rest, restSpans, nil)
		}
	}
	if err == nil {
		for len(toks) > 0 && toks[len(toks)-1].kind == 'y' && toks[len(toks)-1].text == ";" {
			toks = toks[:len(toks)-1]
			spans = spans[:len(spans)-1]
		}
		if len(toks) == 0 {
			return newErr(1065, "42000", "Query was empty")
		}
		if isAlwaysGatewayStmt(toks) {
			if matchKeywordPrefix(toks, []string{"SHOW"}) {
				return c.gatewayShow(ctx, text, toks, spans, c.db)
			}
			return c.gatewayQuery(ctx, text, toks, spans)
		}
		if c.db != "" {
			// 有会话 USE：无 FROM 的 SELECT 也转发（SELECT DATABASE()/SCHEMA() 已在 always 路径留下）；
			// 其余网关元数据语句仍本地执行
			if isGatewayStmt(toks) && !isSelectWithoutFrom(toks) {
				return c.gatewayQuery(ctx, text, toks, spans)
			}
			return c.forward(ctx, text, toks, spans, err)
		}
		if isGatewayStmt(toks) {
			return c.gatewayQuery(ctx, text, toks, spans)
		}
		if e := c.require(ctx, deniedPerm(toks)); e != nil {
			return e
		}
		return newErr(1105, "HY000", "unsupported statement")
	}
	// 全句词法失败：优先识别 USE name <非 SQL 后缀>（如 redis 参数含怪异引号），再退回会话库转发。
	if ident, restText, ok := peekUsePrefix(text); ok {
		return c.forwardOnce(ctx, ident, restText)
	}
	if c.db != "" {
		return c.forward(ctx, text, toks, spans, err)
	}
	if e := c.require(ctx, permRead); e != nil {
		return e
	}
	return err
}

// splitUseRest 从已分词的 USE name ... 取出后缀语句及其相对 spans，避免对 restText 二次分词。
func splitUseRest(text string, toks []token, spans []tokenSpan) (string, []token, []tokenSpan) {
	off := spans[1].end
	restText := text[off:]
	rest := toks[2:]
	if len(spans) <= 2 {
		return restText, rest, nil
	}
	restSpans := make([]tokenSpan, len(spans)-2)
	for i, sp := range spans[2:] {
		restSpans[i] = tokenSpan{sp.start - off, sp.end - off}
	}
	return restText, rest, restSpans
}

// peekUsePrefix 在全句词法失败时粗解析 USE name 前缀，供非 SQL 后缀走 forwardOnce。
func peekUsePrefix(text string) (ident, rest string, ok bool) {
	s := strings.TrimSpace(text)
	if len(s) < 4 || !strings.EqualFold(s[:3], "USE") || (s[3] != ' ' && s[3] != '\t' && s[3] != '\n' && s[3] != '\r') {
		return "", "", false
	}
	s = strings.TrimSpace(s[3:])
	if s == "" {
		return "", "", false
	}
	ident, rest = splitIdentPrefix(s)
	if ident == "" {
		return "", "", false
	}
	rest = strings.TrimSpace(rest)
	if rest == "" || rest == ";" {
		return "", "", false
	}
	return ident, rest, true
}

// splitIdentPrefix 从 s 开头切出裸标识符或反引号标识符，以及剩余文本。
func splitIdentPrefix(s string) (ident, rest string) {
	if s[0] == '`' {
		j := 1
		for j < len(s) {
			if s[j] == '`' {
				if j+1 < len(s) && s[j+1] == '`' {
					j += 2
					continue
				}
				j++
				return s[:j], s[j:]
			}
			j++
		}
		return "", s
	}
	j := 0
	for j < len(s) && isWordByte(s[j]) {
		j++
	}
	if j == 0 {
		return "", s
	}
	return s[:j], s[j:]
}

// isSelectWithoutFrom 判断是否是不带 FROM 的 SELECT（有 USE 时应转发给后端；
// SELECT DATABASE()/SCHEMA() 由 isAlwaysGatewayStmt 先行截获，不会走到这里）。
func isSelectWithoutFrom(toks []token) bool {
	if len(toks) == 0 || toks[0].kind != 'w' || !strings.EqualFold(toks[0].text, "SELECT") {
		return false
	}
	return !slices.ContainsFunc(toks, func(t token) bool {
		return t.kind == 'w' && strings.EqualFold(t.text, "FROM")
	})
}

// deniedPerm 无 USE 时网关拒绝语句前的鉴权权限：已知 SQL 类型按 sqlStmts，其余按 READ。
func deniedPerm(toks []token) perm {
	if len(toks) > 0 && toks[0].kind == 'w' {
		if s, ok := sqlStmts[strings.ToUpper(toks[0].text)]; ok {
			return s.need
		}
	}
	return permRead
}

// isGatewayStmt 判断语句是否属于网关自身的管理语句。
// 同名关键字的其它形式（如 CREATE TABLE、SELECT ... FROM、SET k v）不属于网关。
// 有会话 USE 时：无 FROM 的 SELECT 改为转发，其余仍由网关处理；语句 USE name <语句> 一律转发。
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
	if isAlwaysGatewayStmt(toks) {
		return true
	}
	switch word(0) {
	case "USE", "UNUSE", "GRANT", "REVOKE", "PAUSE", "RESUME":
		return true
	case "CREATE", "DROP":
		return word(1) == "USER" || word(1) == "CDC"
	case "ALTER":
		return word(1) == "USER"
	case "SHOW":
		return true // 全部 SHOW 亦在 alwaysGatewayForms；此处保持 isGatewayStmt 一致
	case "SET":
		return isGatewaySetStmt(toks)
	case "SELECT":
		// 带 FROM 的查询交给外部库
		return !slices.ContainsFunc(toks, func(t token) bool { return t.kind == 'w' && strings.EqualFold(t.text, "FROM") })
	}
	return false
}

// gatewayShow 处理始终由网关入口接管的 SHOW。
// defaultDB 是目标逻辑库：会话 SHOW 用 c.db；USE name SHOW … 用 name（不改会话库）。
// 元数据类 SHOW 不依赖 defaultDB；TABLES/INDEX/COLUMNS 等按该库后端类型由网关转调。
func (c *conn) gatewayShow(ctx context.Context, text string, toks []token, spans []tokenSpan, defaultDB string) error {
	p := &parser{toks: toks, src: text, spans: spans}
	if !p.kw("SHOW") {
		return newErr(1105, "HY000", "unsupported statement")
	}
	return c.showStmt(ctx, p, text, toks, defaultDB)
}

// gatewayQuery 处理网关语句，调用前已由 isGatewayStmt / alwaysGatewayForms 确认语句归网关。
func (c *conn) gatewayQuery(ctx context.Context, text string, toks []token, spans []tokenSpan) error {
	p := &parser{toks: toks, src: text, spans: spans}
	switch {
	case p.kw("SELECT"):
		return c.selectStmt(ctx, p)
	case p.kw("SHOW"):
		return c.showStmt(ctx, p, text, toks, c.db)
	case p.kw("SET"):
		return c.setStmt(ctx, p)
	case p.kw("ALTER"):
		return c.alterUser(ctx, p)
	case p.kw("CREATE"):
		if p.kw("DATABASE") {
			return c.createDatabase(ctx, p)
		}
		if p.kw("CDC") {
			return c.createCDC(ctx, p)
		}
		return c.createUser(ctx, p)
	case p.kw("DROP"):
		if p.kw("DATABASE") {
			return c.dropDatabase(ctx, p)
		}
		if p.kw("CDC") {
			return c.dropCDC(ctx, p)
		}
		return c.dropUser(ctx, p)
	case p.kw("PAUSE"):
		if !p.kw("CDC") {
			return newErr(1105, "HY000", "only PAUSE CDC is supported")
		}
		return c.pauseCDC(ctx, p)
	case p.kw("RESUME"):
		if !p.kw("CDC") {
			return newErr(1105, "HY000", "only RESUME CDC is supported")
		}
		return c.resumeCDC(ctx, p)
	case p.kw("GRANT"):
		return c.grantStmt(ctx, p, false)
	case p.kw("REVOKE"):
		return c.grantStmt(ctx, p, true)
	case p.kw("KILL"):
		return c.killStmt(ctx, p)
	case p.kw("USE"):
		t := p.next()
		if (t.kind != 'w' && t.kind != 'i') || !p.done() {
			return syntaxErr(t.text)
		}
		if err := c.ensureNoTxUSE(t.text); err != nil {
			return err
		}
		c.db = t.text
		return c.writeOK(0)
	case p.kw("UNUSE"):
		// 只清除会话当前库，不影响 CREATE/DROP DATABASE，也不影响 USE name <语句> 的一次性转发。
		if !p.done() {
			return syntaxErr(p.peek().text)
		}
		if err := c.ensureNoTxUSE(""); err != nil {
			return err
		}
		c.db = ""
		return c.writeOK(0)
	}
	return newErr(1105, "HY000", "unsupported statement")
}

// killStmt 处理 KILL [CONNECTION|QUERY] id：取消目标连接上的当前查询；CONNECTION（默认）还会断开连接。
func (c *conn) killStmt(ctx context.Context, p *parser) error {
	queryOnly := false
	if p.kw("QUERY") {
		queryOnly = true
	} else {
		p.kw("CONNECTION")
	}
	t := p.next()
	if t.kind != 'n' {
		return syntaxErr(t.text)
	}
	id64, err := strconv.ParseUint(t.text, 10, 32)
	if err != nil {
		return syntaxErr(t.text)
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	return c.killByID(uint32(id64), queryOnly)
}

// selectStmt 支持无 FROM 的 SELECT：每一列是一个表达式（见 expr.go），可带 AS 别名。
// 列名为别名；没有别名时取表达式的原文，字符串字面量取其内容（与 MySQL 一致）。
func (c *conn) selectStmt(ctx context.Context, p *parser) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	e := &exprParser{c: c, ctx: ctx, p: p}
	var cols []resultCol
	var row []sql.NullString
	for {
		start := p.pos
		v, err := e.expr()
		if err != nil {
			return err
		}
		name := p.text(start, p.pos)
		if p.pos-start == 1 && p.toks[start].kind == 's' {
			name = p.toks[start].text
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
		cols = append(cols, v.column(name))
		row = append(row, v.text())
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
	return c.writeResultCols(cols, rows)
}
