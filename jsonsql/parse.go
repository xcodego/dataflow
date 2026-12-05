package jsonsql

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

type parser struct {
	s   string
	i   int
	err error
}

func parseSQL(sql string) (*selectStmt, error) {
	p := &parser{s: strings.TrimSpace(sql)}
	st := p.parseSelect()
	if p.err != nil {
		return nil, p.err
	}
	p.skip()
	if p.i < len(p.s) {
		return nil, fmt.Errorf("unexpected trailing input at %d", p.i)
	}
	return st, nil
}

func (p *parser) fail(format string, args ...any) {
	if p.err == nil {
		p.err = fmt.Errorf(format, args...)
	}
}

func (p *parser) skip() {
	for p.i < len(p.s) {
		r, w := utf8.DecodeRuneInString(p.s[p.i:])
		if !unicode.IsSpace(r) {
			return
		}
		p.i += w
	}
}

func (p *parser) peekIdent() (string, bool) {
	p.skip()
	if p.i >= len(p.s) {
		return "", false
	}
	if p.s[p.i] == '`' {
		return p.peekQuotedIdent()
	}
	r, _ := utf8.DecodeRuneInString(p.s[p.i:])
	if !isIdentStart(r) {
		return "", false
	}
	j := p.i
	for j < len(p.s) {
		r, w := utf8.DecodeRuneInString(p.s[j:])
		if !isIdentPart(r) {
			break
		}
		j += w
	}
	return p.s[p.i:j], true
}

func (p *parser) peekQuotedIdent() (string, bool) {
	if p.i >= len(p.s) || p.s[p.i] != '`' {
		return "", false
	}
	j := p.i + 1
	for j < len(p.s) {
		if p.s[j] == '`' {
			return p.s[p.i+1 : j], true
		}
		j++
	}
	return "", false
}

func (p *parser) consumeIdent() string {
	p.skip()
	if p.i < len(p.s) && p.s[p.i] == '`' {
		p.i++
		start := p.i
		for p.i < len(p.s) && p.s[p.i] != '`' {
			p.i++
		}
		if p.i >= len(p.s) {
			p.fail("unterminated quoted identifier")
			return ""
		}
		s := p.s[start:p.i]
		p.i++
		return s
	}
	id, ok := p.peekIdent()
	if !ok {
		p.fail("expected identifier at %d", p.i)
		return ""
	}
	p.i += len(id)
	return id
}

func (p *parser) matchKW(kw string) bool {
	id, ok := p.peekIdent()
	if !ok || !strings.EqualFold(id, kw) {
		return false
	}
	// keyword must not be backtick-quoted for keyword matching from start
	p.skip()
	if p.i < len(p.s) && p.s[p.i] == '`' {
		return false
	}
	p.i += len(id)
	return true
}

func (p *parser) expectKW(kw string) {
	if !p.matchKW(kw) {
		p.fail("expected %s at %d", kw, p.i)
	}
}

func (p *parser) matchByte(c byte) bool {
	p.skip()
	if p.i < len(p.s) && p.s[p.i] == c {
		p.i++
		return true
	}
	return false
}

func (p *parser) expectByte(c byte) {
	if !p.matchByte(c) {
		p.fail("expected %q at %d", c, p.i)
	}
}

func (p *parser) parseSelect() *selectStmt {
	p.expectKW("SELECT")
	st := &selectStmt{}
	if p.matchByte('*') {
		st.star = true
		st.items = []selectItem{{star: true, alias: "*"}}
	} else {
		for {
			item := p.parseSelectItem()
			st.items = append(st.items, item)
			if !p.matchByte(',') {
				break
			}
		}
	}
	if p.matchKW("FROM") {
		p.fail("FROM is not supported")
		return st
	}
	if p.matchKW("WHERE") {
		st.hasWhere = true
		st.where = p.parseExpr()
	}
	if p.matchKW("LIMIT") || p.matchKW("OFFSET") {
		p.fail("LIMIT/OFFSET is not supported")
	}
	return st
}

func (p *parser) parseSelectItem() selectItem {
	if p.matchByte('*') {
		return selectItem{star: true, alias: "*"}
	}
	e := p.parseExpr()
	alias := ""
	if p.matchKW("AS") {
		alias = p.consumeIdent()
	} else if id, ok := p.peekIdent(); ok && !isReserved(id) {
		alias = p.consumeIdent()
	}
	return selectItem{expr: e, alias: alias}
}

func isReserved(id string) bool {
	switch strings.ToUpper(id) {
	case "WHERE", "FROM", "LIMIT", "OFFSET", "AND", "OR", "XOR", "NOT", "AS", "CASE", "WHEN", "THEN", "ELSE", "END",
		"IS", "NULL", "TRUE", "FALSE", "SELECT", "CAST", "CONVERT", "USING", "IN", "BETWEEN", "LIKE", "ESCAPE",
		"REGEXP", "RLIKE", "MEMBER", "OF", "DIV", "BINARY":
		return true
	default:
		return false
	}
}

func (p *parser) parseExpr() expr {
	return p.parseOr()
}

func (p *parser) parseOr() expr {
	left := p.parseXor()
	for p.matchKW("OR") {
		right := p.parseXor()
		left = binaryExpr{op: "OR", left: left, right: right}
	}
	return left
}

func (p *parser) parseXor() expr {
	left := p.parseAnd()
	for p.matchKW("XOR") {
		right := p.parseAnd()
		left = binaryExpr{op: "XOR", left: left, right: right}
	}
	return left
}

func (p *parser) parseAnd() expr {
	left := p.parseNot()
	for p.matchKW("AND") {
		right := p.parseNot()
		left = binaryExpr{op: "AND", left: left, right: right}
	}
	return left
}

func (p *parser) parseNot() expr {
	if p.matchKW("NOT") {
		return unaryExpr{op: "NOT", x: p.parseNot()}
	}
	return p.parseComparison()
}

func (p *parser) parseComparison() expr {
	left := p.parseBitOr()
	p.skip()
	if p.matchKW("IS") {
		not := p.matchKW("NOT")
		p.expectKW("NULL")
		return isNullExpr{x: left, not: not}
	}
	if p.matchKW("NOT") {
		if p.matchKW("IN") {
			return p.parseInRest(left, true)
		}
		if p.matchKW("BETWEEN") {
			return p.parseBetweenRest(left, true)
		}
		if p.matchKW("LIKE") {
			return p.parseLikeRest(left, true)
		}
		if p.matchKW("REGEXP") || p.matchKW("RLIKE") {
			right := p.parseBitOr()
			return binaryExpr{op: "REGEXP", left: left, right: right}
		}
		p.fail("unexpected NOT at %d", p.i)
		return left
	}
	if p.matchKW("IN") {
		return p.parseInRest(left, false)
	}
	if p.matchKW("BETWEEN") {
		return p.parseBetweenRest(left, false)
	}
	if p.matchKW("LIKE") {
		return p.parseLikeRest(left, false)
	}
	if p.matchKW("REGEXP") || p.matchKW("RLIKE") {
		right := p.parseBitOr()
		return binaryExpr{op: "REGEXP", left: left, right: right}
	}
	if p.matchKW("MEMBER") {
		p.expectKW("OF")
		right := p.parseBitOr()
		return memberOfExpr{x: left, array: right}
	}
	op := ""
	if p.matchOp("<=>") {
		op = "<=>"
	} else if p.matchOp(">=") {
		op = ">="
	} else if p.matchOp("<=") {
		op = "<="
	} else if p.matchOp("<>") || p.matchOp("!=") {
		op = "<>"
	} else if p.matchByte('=') {
		op = "="
	} else if p.matchByte('<') {
		op = "<"
	} else if p.matchByte('>') {
		op = ">"
	} else {
		return left
	}
	right := p.parseBitOr()
	return binaryExpr{op: op, left: left, right: right}
}

func (p *parser) parseInRest(left expr, not bool) expr {
	p.expectByte('(')
	var list []expr
	list = append(list, p.parseExpr())
	for p.matchByte(',') {
		list = append(list, p.parseExpr())
	}
	p.expectByte(')')
	return inExpr{x: left, list: list, not: not}
}

func (p *parser) parseBetweenRest(left expr, not bool) expr {
	low := p.parseBitOr()
	p.expectKW("AND")
	high := p.parseBitOr()
	return betweenExpr{x: left, low: low, high: high, not: not}
}

func (p *parser) parseLikeRest(left expr, not bool) expr {
	pat := p.parseBitOr()
	var esc expr
	if p.matchKW("ESCAPE") {
		esc = p.parseBitOr()
	}
	return likeExpr{x: left, pattern: pat, escape: esc, not: not}
}

func (p *parser) parseBitOr() expr {
	left := p.parseBitAnd()
	for {
		p.skip()
		if p.i < len(p.s) && p.s[p.i] == '|' && (p.i+1 >= len(p.s) || p.s[p.i+1] != '|') {
			p.i++
			left = binaryExpr{op: "|", left: left, right: p.parseBitAnd()}
			continue
		}
		return left
	}
}

func (p *parser) parseBitAnd() expr {
	left := p.parseBitShift()
	for {
		p.skip()
		if p.matchByte('&') {
			left = binaryExpr{op: "&", left: left, right: p.parseBitShift()}
			continue
		}
		return left
	}
}

func (p *parser) parseBitShift() expr {
	left := p.parseAdd()
	for {
		p.skip()
		if p.matchOp("<<") {
			left = binaryExpr{op: "<<", left: left, right: p.parseAdd()}
		} else if p.matchOp(">>") {
			left = binaryExpr{op: ">>", left: left, right: p.parseAdd()}
		} else {
			return left
		}
	}
}

func (p *parser) matchOp(op string) bool {
	p.skip()
	if strings.HasPrefix(p.s[p.i:], op) {
		p.i += len(op)
		return true
	}
	return false
}

func (p *parser) parseAdd() expr {
	left := p.parseMul()
	for {
		p.skip()
		if p.matchByte('+') {
			left = binaryExpr{op: "+", left: left, right: p.parseMul()}
		} else if p.matchByte('-') {
			left = binaryExpr{op: "-", left: left, right: p.parseMul()}
		} else {
			return left
		}
	}
}

func (p *parser) parseMul() expr {
	left := p.parseBitXor()
	for {
		p.skip()
		if p.matchKW("DIV") {
			left = binaryExpr{op: "DIV", left: left, right: p.parseBitXor()}
		} else if p.matchByte('*') {
			left = binaryExpr{op: "*", left: left, right: p.parseBitXor()}
		} else if p.matchByte('/') {
			left = binaryExpr{op: "/", left: left, right: p.parseBitXor()}
		} else if p.matchByte('%') {
			left = binaryExpr{op: "%", left: left, right: p.parseBitXor()}
		} else {
			return left
		}
	}
}

func (p *parser) parseBitXor() expr {
	left := p.parseUnary()
	for {
		p.skip()
		if p.matchByte('^') {
			left = binaryExpr{op: "^", left: left, right: p.parseUnary()}
			continue
		}
		return left
	}
}

func (p *parser) parseUnary() expr {
	p.skip()
	if p.matchByte('-') {
		return unaryExpr{op: "-", x: p.parseUnary()}
	}
	if p.matchByte('+') {
		return p.parseUnary()
	}
	if p.matchByte('~') {
		return unaryExpr{op: "~", x: p.parseUnary()}
	}
	if p.matchKW("BINARY") {
		return unaryExpr{op: "BINARY", x: p.parseUnary()}
	}
	return p.parsePostfix(p.parsePrimary())
}

func (p *parser) parsePostfix(e expr) expr {
	for {
		p.skip()
		if p.matchOp("->>") {
			path := p.parseJSONPathArg()
			e = funcExpr{name: "json_unquote", args: []expr{
				funcExpr{name: "json_extract", args: []expr{e, path}},
			}}
			continue
		}
		if p.matchOp("->") {
			path := p.parseJSONPathArg()
			e = funcExpr{name: "json_extract", args: []expr{e, path}}
			continue
		}
		return e
	}
}

func (p *parser) parseJSONPathArg() expr {
	p.skip()
	if p.i < len(p.s) && (p.s[p.i] == '\'' || p.s[p.i] == '"') {
		return litExpr{v: val{typ: TypeString, s: p.parseString()}}
	}
	// bare ident treated as $.ident
	id := p.consumeIdent()
	return litExpr{v: val{typ: TypeString, s: "$." + id}}
}

func (p *parser) parsePrimary() expr {
	p.skip()
	if p.i >= len(p.s) {
		p.fail("unexpected end of input")
		return litExpr{v: val{typ: TypeNull}}
	}
	if p.matchKW("NULL") {
		return litExpr{v: val{typ: TypeNull}}
	}
	if p.matchKW("TRUE") {
		return litExpr{v: val{typ: TypeBool, b: true}}
	}
	if p.matchKW("FALSE") {
		return litExpr{v: val{typ: TypeBool, b: false}}
	}
	if p.matchKW("CASE") {
		return p.parseCase()
	}
	if p.matchKW("CAST") {
		return p.parseCast()
	}
	if p.matchKW("CONVERT") {
		return p.parseConvert()
	}
	if p.s[p.i] == '\'' || p.s[p.i] == '"' {
		return litExpr{v: val{typ: TypeString, s: p.parseString()}}
	}
	if p.s[p.i] == '(' {
		p.i++
		e := p.parseExpr()
		p.expectByte(')')
		return e
	}
	if unicode.IsDigit(rune(p.s[p.i])) || (p.s[p.i] == '.' && p.i+1 < len(p.s) && unicode.IsDigit(rune(p.s[p.i+1]))) {
		return litExpr{v: p.parseNumber()}
	}
	// path or function
	id := p.consumeIdent()
	p.skip()
	if p.i < len(p.s) && p.s[p.i] == '(' {
		return p.parseFuncCall(id)
	}
	return pathExpr{segs: p.parsePathRest([]pathSeg{{kind: pathKey, key: id}})}
}

func (p *parser) parseCase() expr {
	var operand expr
	if !p.matchKW("WHEN") {
		operand = p.parseExpr()
		p.expectKW("WHEN")
	}
	var whens []caseWhen
	for {
		cond := p.parseExpr()
		p.expectKW("THEN")
		then := p.parseExpr()
		whens = append(whens, caseWhen{cond: cond, then: then})
		if !p.matchKW("WHEN") {
			break
		}
	}
	var elseExpr expr
	if p.matchKW("ELSE") {
		elseExpr = p.parseExpr()
	}
	p.expectKW("END")
	return caseExpr{operand: operand, whens: whens, else_: elseExpr}
}

func (p *parser) parseConvert() expr {
	p.expectByte('(')
	e := p.parseExpr()
	if p.matchKW("USING") {
		_ = p.consumeIdent() // charset ignored
		p.expectByte(')')
		return e
	}
	p.expectByte(',')
	typ := p.parseTypeName()
	p.expectByte(')')
	return funcExpr{name: "cast", args: []expr{e}, castType: typ}
}

func (p *parser) parseCast() expr {
	p.expectByte('(')
	e := p.parseExpr()
	if p.matchKW("AS") {
		typ := p.parseTypeName()
		p.expectByte(')')
		return funcExpr{name: "cast", args: []expr{e}, castType: typ}
	}
	// cast(expr, type) function form
	p.expectByte(',')
	p.skip()
	var typ string
	if p.i < len(p.s) && (p.s[p.i] == '\'' || p.s[p.i] == '"') {
		typ = strings.ToLower(p.parseString())
	} else {
		typ = strings.ToLower(p.consumeIdent())
	}
	p.expectByte(')')
	return funcExpr{name: "cast", args: []expr{e}, castType: typ}
}

func (p *parser) parseTypeName() string {
	p.skip()
	id := p.consumeIdent()
	// allow CHAR(n) style — ignore length
	if p.matchByte('(') {
		for p.i < len(p.s) && p.s[p.i] != ')' {
			p.i++
		}
		p.expectByte(')')
	}
	return strings.ToLower(id)
}

func (p *parser) parseFuncCall(name string) expr {
	p.expectByte('(')
	var args []expr
	castType := ""
	if !p.matchByte(')') {
		args = append(args, p.parseExpr())
		for p.matchByte(',') {
			// cast(x, 'signed') second arg may be string or ident type
			p.skip()
			if len(args) == 1 && strings.EqualFold(name, "cast") {
				if p.i < len(p.s) && (p.s[p.i] == '\'' || p.s[p.i] == '"') {
					castType = strings.ToLower(p.parseString())
					p.expectByte(')')
					return funcExpr{name: "cast", args: args, castType: castType}
				}
				if id, ok := p.peekIdent(); ok {
					castType = strings.ToLower(p.consumeIdent())
					_ = id
					p.expectByte(')')
					return funcExpr{name: "cast", args: args, castType: castType}
				}
			}
			args = append(args, p.parseExpr())
		}
		p.expectByte(')')
	}
	return funcExpr{name: strings.ToLower(name), args: args, castType: castType}
}

func (p *parser) parsePathRest(segs []pathSeg) []pathSeg {
	for {
		p.skip()
		if p.matchByte('.') {
			id := p.consumeIdent()
			segs = append(segs, pathSeg{kind: pathKey, key: id})
			continue
		}
		if p.matchByte('[') {
			p.skip()
			num := p.parseIntLit()
			p.expectByte(']')
			segs = append(segs, pathSeg{kind: pathIdx, idx: num})
			continue
		}
		return segs
	}
}

func (p *parser) parseIntLit() int {
	p.skip()
	start := p.i
	for p.i < len(p.s) && unicode.IsDigit(rune(p.s[p.i])) {
		p.i++
	}
	if start == p.i {
		p.fail("expected integer at %d", p.i)
		return 0
	}
	n, err := strconv.Atoi(p.s[start:p.i])
	if err != nil {
		p.fail("invalid integer: %v", err)
	}
	return n
}

func (p *parser) parseNumber() val {
	start := p.i
	if p.s[p.i] == '+' || p.s[p.i] == '-' {
		p.i++
	}
	for p.i < len(p.s) && unicode.IsDigit(rune(p.s[p.i])) {
		p.i++
	}
	isFloat := false
	if p.i < len(p.s) && p.s[p.i] == '.' {
		isFloat = true
		p.i++
		for p.i < len(p.s) && unicode.IsDigit(rune(p.s[p.i])) {
			p.i++
		}
	}
	if p.i < len(p.s) && (p.s[p.i] == 'e' || p.s[p.i] == 'E') {
		isFloat = true
		p.i++
		if p.i < len(p.s) && (p.s[p.i] == '+' || p.s[p.i] == '-') {
			p.i++
		}
		for p.i < len(p.s) && unicode.IsDigit(rune(p.s[p.i])) {
			p.i++
		}
	}
	lit := p.s[start:p.i]
	if isFloat {
		f, err := strconv.ParseFloat(lit, 64)
		if err != nil {
			p.fail("invalid number %q", lit)
			return val{typ: TypeNull}
		}
		return val{typ: TypeFloat, f: f}
	}
	i, err := strconv.ParseInt(lit, 10, 64)
	if err != nil {
		f, err2 := strconv.ParseFloat(lit, 64)
		if err2 != nil {
			p.fail("invalid number %q", lit)
			return val{typ: TypeNull}
		}
		return val{typ: TypeFloat, f: f}
	}
	return val{typ: TypeInt, i: i}
}

func (p *parser) parseString() string {
	p.skip()
	quote := p.s[p.i]
	p.i++
	var b strings.Builder
	for p.i < len(p.s) {
		c := p.s[p.i]
		if c == quote {
			p.i++
			// SQL '' escape
			if p.i < len(p.s) && p.s[p.i] == quote {
				b.WriteByte(quote)
				p.i++
				continue
			}
			return b.String()
		}
		if c == '\\' && p.i+1 < len(p.s) {
			p.i++
			b.WriteByte(p.s[p.i])
			p.i++
			continue
		}
		b.WriteByte(c)
		p.i++
	}
	p.fail("unterminated string")
	return b.String()
}

func isIdentStart(r rune) bool {
	return unicode.IsLetter(r) || r == '_' || r == '$'
}

func isIdentPart(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '$'
}
