package server

import (
	"context"
	"database/sql"
	"math"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// 无 FROM 的 SELECT 表达式。没有列引用，所以解析的同时直接求值，不构造语法树。
//
// 数值类型与 MySQL 对齐：整数是 BIGINT，溢出返回 1690；小数字面量与 / 的结果是 DECIMAL，精确计算，
// / 的小数位数为被除数的小数位数加 4（即 MySQL 默认的 div_precision_increment）；科学计数法字面量与
// 数学函数的结果是 DOUBLE。除数为 0 时 / DIV % MOD 返回 NULL。字符串参与运算时取前导数字，没有则为 0。
// AND、OR、CASE、IF 的分支都会求值（不做短路），所以分支中的溢出也会报错。

const (
	maxExprDecimals = 30      // DECIMAL 的最大小数位数
	divIncrement    = 4       // / 的结果比被除数多出的小数位数
	maxExprStrLen   = 1 << 20 // 字符串函数结果的最大字节数
	maxExprDepth    = 100     // 表达式的最大嵌套深度
)

type valKind uint8

const (
	kNull valKind = iota
	kInt
	kDec
	kFloat
	kStr
)

// sqlVal 是表达式的值。kDec 的 r 已按 scale 取整，显示时保留 scale 位小数。
type sqlVal struct {
	k     valKind
	i     int64
	r     *big.Rat
	scale int
	f     float64
	s     string
	j     bool       // kStr 的值是 JSON 文本（JSON 函数的结果），比较时按 JSON 标量处理
	col   *resultCol // CAST 等指定的结果列类型；column() 优先使用
}

func nullVal() sqlVal           { return sqlVal{} }
func intVal(i int64) sqlVal     { return sqlVal{k: kInt, i: i} }
func floatVal(f float64) sqlVal { return sqlVal{k: kFloat, f: f} }
func strVal(s string) sqlVal    { return sqlVal{k: kStr, s: s} }

func boolVal(b bool) sqlVal {
	if b {
		return intVal(1)
	}
	return intVal(0)
}

func decVal(r *big.Rat, scale int) sqlVal {
	scale = min(max(scale, 0), maxExprDecimals)
	return sqlVal{k: kDec, r: roundRat(r, scale), scale: scale}
}

// bigVal 把整数转为值：能放入 BIGINT 时为整数，否则为 DECIMAL。
func bigVal(n *big.Int) sqlVal {
	if n.IsInt64() {
		return intVal(n.Int64())
	}
	return decVal(new(big.Rat).SetInt(n), 0)
}

// text 返回值的显示文本，NULL 的 Valid 为 false。
func (v sqlVal) text() sql.NullString {
	switch v.k {
	case kInt:
		return sql.NullString{String: strconv.FormatInt(v.i, 10), Valid: true}
	case kDec:
		return sql.NullString{String: v.r.FloatString(v.scale), Valid: true}
	case kFloat:
		return sql.NullString{String: formatFloat(v.f), Valid: true}
	case kStr:
		return sql.NullString{String: v.s, Valid: true}
	}
	return sql.NullString{}
}

// withCol 给值挂上结果列类型元数据（用于 CAST），不改变值本身。
func withCol(v sqlVal, typ byte, charset uint16, length uint32, flags uint16, decimals byte) sqlVal {
	v.col = &resultCol{typ: typ, charset: charset, length: length, flags: flags, decimals: decimals}
	return v
}

// column 返回本地表达式结果列的协议类型：整数 BIGINT、小数 DECIMAL、浮点 DOUBLE、
// JSON 文本 JSON，其余字符串 VARCHAR；NULL 字面量为 NULL 类型。CAST 指定类型时优先用它。
func (v sqlVal) column(name string) resultCol {
	if v.col != nil {
		c := *v.col
		c.name = name
		return c
	}
	switch v.k {
	case kInt:
		return resultCol{name: name, typ: mysqlTypeLongLong, charset: charsetBinary, length: 20}
	case kDec:
		return resultCol{name: name, typ: mysqlTypeNewDecimal, charset: charsetBinary, length: 65, decimals: byte(v.scale)}
	case kFloat:
		return resultCol{name: name, typ: mysqlTypeDouble, charset: charsetBinary, length: 22, decimals: 0x1f}
	case kStr:
		if v.j {
			return resultCol{name: name, typ: mysqlTypeJSON, charset: charsetBinary, length: 4294967295, flags: flagBlob | flagBinary}
		}
		n := uint32(len(v.s))
		if n < 1020 {
			n = 1020
		}
		return resultCol{name: name, typ: mysqlTypeVarString, charset: charsetUTF8MB4, length: n}
	default:
		return resultCol{name: name, typ: mysqlTypeNull, charset: charsetBinary}
	}
}

// sv 返回非 NULL 值的字符串形式。
func sv(v sqlVal) string { return v.text().String }

// formatFloat 按 DOUBLE 的习惯输出：普通范围用定点格式，极大或极小的数用科学计数法（如 1e20、1.5e-7）。
func formatFloat(f float64) string {
	a := math.Abs(f)
	if a == 0 {
		return "0"
	}
	if a >= 1e-4 && a < 1e15 {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if i := strings.IndexByte(s, 'e'); i >= 0 {
		sign := ""
		if s[i+1] == '-' {
			sign = "-"
		}
		digits := strings.TrimLeft(s[i+2:], "0")
		if digits == "" {
			digits = "0"
		}
		s = s[:i] + "e" + sign + digits
	}
	return s
}

// roundRat 把 r 四舍五入到 d 位小数（d 为负时舍入到十位、百位等）。
func roundRat(r *big.Rat, d int) *big.Rat { return adjustRat(r, d, true) }

// adjustRat 把 r 按 d 位小数取整：round 为 true 时四舍五入（半数远离零），否则向零截断。
func adjustRat(r *big.Rat, d int, round bool) *big.Rat {
	p := new(big.Rat).SetInt(pow10(abs(d)))
	x := new(big.Rat)
	if d >= 0 {
		x.Mul(r, p)
	} else {
		x.Quo(r, p)
	}
	var n *big.Int
	if round {
		n = roundHalfAway(x)
	} else {
		n = new(big.Int).Quo(x.Num(), x.Denom())
	}
	res := new(big.Rat).SetInt(n)
	if d >= 0 {
		return res.Quo(res, p)
	}
	return res.Mul(res, p)
}

// roundHalfAway 把 x 四舍五入为整数，半数远离零。
func roundHalfAway(x *big.Rat) *big.Int {
	a := new(big.Rat).Abs(x)
	q, rem := new(big.Int).QuoRem(a.Num(), a.Denom(), new(big.Int))
	if new(big.Int).Lsh(rem, 1).Cmp(a.Denom()) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if x.Sign() < 0 {
		q.Neg(q)
	}
	return q
}

func pow10(n int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

var numPrefixRe = regexp.MustCompile(`^\s*[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?`)

// parseNum 解析数字字面量：含 e 为 DOUBLE，含小数点为 DECIMAL，其余为 BIGINT（溢出时为 DECIMAL）。
func parseNum(s string) (sqlVal, bool) {
	if strings.ContainsAny(s, "eE") {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsInf(f, 0) {
			return sqlVal{}, false
		}
		return floatVal(f), true
	}
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		r, ok := new(big.Rat).SetString(s)
		if !ok {
			return sqlVal{}, false
		}
		return decVal(r, len(s)-dot-1), true
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return intVal(i), true
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return sqlVal{}, false
	}
	return decVal(r, 0), true
}

// numeric 把字符串转为数字：取前导数字部分，没有则为 0。其它值原样返回。
func numeric(v sqlVal) sqlVal {
	if v.k != kStr {
		return v
	}
	if n, ok := parseNum(strings.TrimLeft(numPrefixRe.FindString(v.s), " \t\r\n")); ok {
		return n
	}
	return intVal(0)
}

// truth 返回值的布尔含义；isNull 为 true 表示 NULL。
func truth(v sqlVal) (val, isNull bool) {
	n := numeric(v)
	switch n.k {
	case kInt:
		return n.i != 0, false
	case kDec:
		return n.r.Sign() != 0, false
	case kFloat:
		return n.f != 0, false
	}
	return false, true
}

// toRat 把整数或小数转为 *big.Rat，不修改原值。
func toRat(v sqlVal) *big.Rat {
	if v.k == kInt {
		return new(big.Rat).SetInt64(v.i)
	}
	return v.r
}

// toFloat 把数字转为 float64；调用前须已用 numeric 转换。
func toFloat(v sqlVal) float64 {
	switch v.k {
	case kInt:
		return float64(v.i)
	case kDec:
		f, _ := v.r.Float64()
		return f
	}
	return v.f
}

func scaleOf(v sqlVal) int {
	if v.k == kDec {
		return v.scale
	}
	return 0
}

// cmpVals 比较两个非 NULL 的值：两个字符串按字符串比较，其它情况按数值比较。
func cmpVals(a, b sqlVal) int {
	if a.j || b.j {
		a, b = jsonScalar(a), jsonScalar(b)
	}
	if a.k == kStr && b.k == kStr {
		return strings.Compare(a.s, b.s)
	}
	a, b = numeric(a), numeric(b)
	switch {
	case a.k == kFloat || b.k == kFloat:
		x, y := toFloat(a), toFloat(b)
		switch {
		case x < y:
			return -1
		case x > y:
			return 1
		}
		return 0
	case a.k == kDec || b.k == kDec:
		return toRat(a).Cmp(toRat(b))
	}
	switch {
	case a.i < b.i:
		return -1
	case a.i > b.i:
		return 1
	}
	return 0
}

// compareOp 实现比较运算符，结果为 1、0 或 NULL。<=> 对 NULL 安全。
func compareOp(op string, a, b sqlVal) sqlVal {
	if op == "<=>" {
		switch {
		case a.k == kNull && b.k == kNull:
			return boolVal(true)
		case a.k == kNull || b.k == kNull:
			return boolVal(false)
		}
		return boolVal(cmpVals(a, b) == 0)
	}
	if a.k == kNull || b.k == kNull {
		return nullVal()
	}
	c := cmpVals(a, b)
	switch op {
	case "=":
		return boolVal(c == 0)
	case "<>", "!=":
		return boolVal(c != 0)
	case "<":
		return boolVal(c < 0)
	case "<=":
		return boolVal(c <= 0)
	case ">":
		return boolVal(c > 0)
	}
	return boolVal(c >= 0)
}

func logicNot(v sqlVal) sqlVal {
	t, isNull := truth(v)
	if isNull {
		return nullVal()
	}
	return boolVal(!t)
}

func logicAnd(a, b sqlVal) sqlVal {
	ta, na := truth(a)
	tb, nb := truth(b)
	switch {
	case (!na && !ta) || (!nb && !tb):
		return boolVal(false)
	case na || nb:
		return nullVal()
	}
	return boolVal(true)
}

func logicOr(a, b sqlVal) sqlVal {
	ta, na := truth(a)
	tb, nb := truth(b)
	switch {
	case (!na && ta) || (!nb && tb):
		return boolVal(true)
	case na || nb:
		return nullVal()
	}
	return boolVal(false)
}

func logicXor(a, b sqlVal) sqlVal {
	ta, na := truth(a)
	tb, nb := truth(b)
	if na || nb {
		return nullVal()
	}
	return boolVal(ta != tb)
}

// isBool 实现 IS [NOT] TRUE / FALSE：NULL 不等于任何布尔值。
func isBool(v sqlVal, want, neg bool) sqlVal {
	t, isNull := truth(v)
	return boolVal((!isNull && t == want) != neg)
}

func overflow(typ string) error {
	return newErr(1690, "22003", "%s value is out of range", typ)
}

// floatResult 把 DOUBLE 结果转为值：NaN（定义域外）为 NULL，无穷大为溢出错误。
func floatResult(f float64) (sqlVal, error) {
	switch {
	case math.IsNaN(f):
		return nullVal(), nil
	case math.IsInf(f, 0):
		return nullVal(), overflow("DOUBLE")
	}
	return floatVal(f), nil
}

// arith 实现 + - * / DIV %（MOD 同 %）。任一操作数为 NULL 时结果为 NULL。
// 运算类型按操作数决定：有 DOUBLE 时为 DOUBLE，有 DECIMAL 时为 DECIMAL，否则为 BIGINT。
func arith(op string, a, b sqlVal) (sqlVal, error) {
	if a.k == kNull || b.k == kNull {
		return nullVal(), nil
	}
	a, b = numeric(a), numeric(b)
	switch {
	case a.k == kFloat || b.k == kFloat:
		return floatArith(op, toFloat(a), toFloat(b))
	case a.k == kDec || b.k == kDec:
		return decArith(op, a, b)
	}
	return intArith(op, a.i, b.i)
}

func floatArith(op string, x, y float64) (sqlVal, error) {
	switch op {
	case "+":
		return floatResult(x + y)
	case "-":
		return floatResult(x - y)
	case "*":
		return floatResult(x * y)
	}
	if y == 0 {
		return nullVal(), nil
	}
	switch op {
	case "/":
		return floatResult(x / y)
	case "%":
		return floatResult(math.Mod(x, y))
	}
	// DIV：商向零取整
	q := math.Trunc(x / y)
	if math.Abs(q) >= 1<<63 {
		return nullVal(), overflow("BIGINT")
	}
	return intVal(int64(q)), nil
}

func decArith(op string, a, b sqlVal) (sqlVal, error) {
	x, y := toRat(a), toRat(b)
	sx, sy := scaleOf(a), scaleOf(b)
	r := new(big.Rat)
	scale := max(sx, sy)
	switch op {
	case "+":
		r.Add(x, y)
	case "-":
		r.Sub(x, y)
	case "*":
		r.Mul(x, y)
		scale = sx + sy
	case "/":
		if y.Sign() == 0 {
			return nullVal(), nil
		}
		r.Quo(x, y)
		scale = sx + divIncrement
	default: // % 与 DIV
		if y.Sign() == 0 {
			return nullVal(), nil
		}
		q := new(big.Rat).Quo(x, y)
		n := new(big.Int).Quo(q.Num(), q.Denom()) // 商向零取整
		if op == "DIV" {
			if !n.IsInt64() {
				return nullVal(), overflow("BIGINT")
			}
			return intVal(n.Int64()), nil
		}
		r.Sub(x, new(big.Rat).Mul(y, new(big.Rat).SetInt(n)))
	}
	return decVal(r, scale), nil
}

func intArith(op string, x, y int64) (sqlVal, error) {
	switch op {
	case "+":
		s := x + y
		if (y > 0 && s < x) || (y < 0 && s > x) {
			return nullVal(), overflow("BIGINT")
		}
		return intVal(s), nil
	case "-":
		s := x - y
		if (y > 0 && s > x) || (y < 0 && s < x) {
			return nullVal(), overflow("BIGINT")
		}
		return intVal(s), nil
	case "*":
		p := new(big.Int).Mul(big.NewInt(x), big.NewInt(y))
		if !p.IsInt64() {
			return nullVal(), overflow("BIGINT")
		}
		return intVal(p.Int64()), nil
	case "/":
		return decArith(op, intVal(x), intVal(y))
	}
	if y == 0 {
		return nullVal(), nil
	}
	if op == "%" {
		return intVal(x % y), nil
	}
	if x == math.MinInt64 && y == -1 {
		return nullVal(), overflow("BIGINT")
	}
	return intVal(x / y), nil
}

// negate 取负号，NULL 原样返回。
func negate(v sqlVal) (sqlVal, error) {
	v = numeric(v)
	switch v.k {
	case kInt:
		if v.i == math.MinInt64 {
			return nullVal(), overflow("BIGINT")
		}
		return intVal(-v.i), nil
	case kDec:
		return decVal(new(big.Rat).Neg(v.r), v.scale), nil
	case kFloat:
		return floatVal(-v.f), nil
	}
	return nullVal(), nil
}

// likeVal 实现 LIKE：% 匹配任意多个字符，_ 匹配单个字符，\ 转义下一个字符。区分大小写（连接排序规则为 latin1_bin）。
func likeVal(s, pattern sqlVal, neg bool) sqlVal {
	if s.k == kNull || pattern.k == kNull {
		return nullVal()
	}
	return boolVal(likeRegexp(sv(pattern)).MatchString(sv(s)) != neg)
}

func likeRegexp(p string) *regexp.Regexp {
	var b strings.Builder
	b.WriteString(`(?s)^`)
	rs := []rune(p)
	for i := 0; i < len(rs); i++ {
		switch c := rs[i]; c {
		case '%':
			b.WriteString(`.*`)
		case '_':
			b.WriteString(`.`)
		case '\\':
			if i+1 < len(rs) {
				i++
			}
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString(`$`)
	return regexp.MustCompile(b.String())
}

// inVals 实现 IN：列表中有 NULL 且没有命中时结果为 NULL。
func inVals(v sqlVal, list []sqlVal, neg bool) sqlVal {
	if v.k == kNull {
		return nullVal()
	}
	sawNull, found := false, false
	for _, x := range list {
		if x.k == kNull {
			sawNull = true
			continue
		}
		if cmpVals(v, x) == 0 {
			found = true
			break
		}
	}
	var res sqlVal
	switch {
	case found:
		res = boolVal(true)
	case sawNull:
		res = nullVal()
	default:
		res = boolVal(false)
	}
	if neg {
		return logicNot(res)
	}
	return res
}

// exprParser 解析并求值无 FROM 的 SELECT 表达式。优先级从低到高：OR、XOR、AND、NOT、
// 比较与 IS/BETWEEN/IN/LIKE、+ -、* / DIV %、一元 - + !、括号与原子。
type exprParser struct {
	c     *conn
	ctx   context.Context
	p     *parser
	depth int
	// col 读取列引用的值（如 es 的字段）；为 nil 时没有列，列引用报 1054。
	col func(name string) (sqlVal, error)
}

// nest 记录一层嵌套，超过 maxExprDepth 时返回错误。返回的函数在离开该层时调用。
func (e *exprParser) nest() (func(), error) {
	e.depth++
	leave := func() { e.depth-- }
	if e.depth > maxExprDepth {
		return leave, newErr(1064, "42000", "expression is nested too deeply")
	}
	return leave, nil
}

// peekWord 返回第 off 个 token 之后的关键字（大写），不是关键字时返回空串。
func (p *parser) peekWord(off int) string {
	if i := p.pos + off; i < len(p.toks) && p.toks[i].kind == 'w' {
		return strings.ToUpper(p.toks[i].text)
	}
	return ""
}

func (e *exprParser) expr() (sqlVal, error) {
	leave, err := e.nest()
	defer leave()
	if err != nil {
		return nullVal(), err
	}
	return e.orExpr()
}

func (e *exprParser) orExpr() (sqlVal, error) {
	l, err := e.xorExpr()
	for err == nil && e.p.kw("OR") {
		var r sqlVal
		r, err = e.xorExpr()
		l = logicOr(l, r)
	}
	return l, err
}

func (e *exprParser) xorExpr() (sqlVal, error) {
	l, err := e.andExpr()
	for err == nil && e.p.kw("XOR") {
		var r sqlVal
		r, err = e.andExpr()
		l = logicXor(l, r)
	}
	return l, err
}

func (e *exprParser) andExpr() (sqlVal, error) {
	l, err := e.notExpr()
	for err == nil && e.p.kw("AND") {
		var r sqlVal
		r, err = e.notExpr()
		l = logicAnd(l, r)
	}
	return l, err
}

func (e *exprParser) notExpr() (sqlVal, error) {
	if !e.p.kw("NOT") {
		return e.predicate()
	}
	leave, err := e.nest()
	defer leave()
	if err != nil {
		return nullVal(), err
	}
	v, err := e.notExpr()
	return logicNot(v), err
}

// cmpOp 若下一组 token 是比较运算符，返回运算符及占用的 token 数，否则返回 0。
func (e *exprParser) cmpOp() (string, int) {
	t := e.p.toks[e.p.pos:]
	at := func(i int, s string) bool { return i < len(t) && t[i].kind == 'y' && t[i].text == s }
	switch {
	case at(0, "<") && at(1, "=") && at(2, ">"):
		return "<=>", 3
	case at(0, "<") && at(1, "="):
		return "<=", 2
	case at(0, ">") && at(1, "="):
		return ">=", 2
	case at(0, "<") && at(1, ">"):
		return "<>", 2
	case at(0, "!") && at(1, "="):
		return "!=", 2
	case at(0, "<"):
		return "<", 1
	case at(0, ">"):
		return ">", 1
	case at(0, "="):
		return "=", 1
	}
	return "", 0
}

func (e *exprParser) predicate() (sqlVal, error) {
	l, err := e.addExpr()
	if err != nil {
		return l, err
	}
	for {
		if op, n := e.cmpOp(); n > 0 {
			e.p.pos += n
			r, err := e.addExpr()
			if err != nil {
				return r, err
			}
			l = compareOp(op, l, r)
			continue
		}
		if e.p.kw("IS") {
			neg := e.p.kw("NOT")
			switch {
			case e.p.kw("NULL"):
				l = boolVal((l.k == kNull) != neg)
			case e.p.kw("TRUE"):
				l = isBool(l, true, neg)
			case e.p.kw("FALSE"):
				l = isBool(l, false, neg)
			default:
				return l, syntaxErr(e.p.peek().text)
			}
			continue
		}
		neg := e.p.peekWord(0) == "NOT" && slices.Contains([]string{"BETWEEN", "IN", "LIKE"}, e.p.peekWord(1))
		if neg {
			e.p.pos++
		}
		switch {
		case e.p.kw("BETWEEN"):
			lo, err := e.addExpr()
			if err != nil {
				return lo, err
			}
			if !e.p.kw("AND") {
				return l, syntaxErr(e.p.peek().text)
			}
			hi, err := e.addExpr()
			if err != nil {
				return hi, err
			}
			v := logicAnd(compareOp(">=", l, lo), compareOp("<=", l, hi))
			if neg {
				v = logicNot(v)
			}
			l = v
		case e.p.kw("IN"):
			list, err := e.inList()
			if err != nil {
				return l, err
			}
			l = inVals(l, list, neg)
		case e.p.kw("LIKE"):
			pat, err := e.addExpr()
			if err != nil {
				return pat, err
			}
			l = likeVal(l, pat, neg)
		default:
			return l, nil
		}
	}
}

// inList 解析 IN 后的 (v1, v2, ...)，不支持子查询。
func (e *exprParser) inList() ([]sqlVal, error) {
	if !e.p.sym("(") {
		return nil, syntaxErr(e.p.peek().text)
	}
	list, err := e.args()
	if err == nil && len(list) == 0 {
		err = syntaxErr(")")
	}
	return list, err
}

func (e *exprParser) addExpr() (sqlVal, error) {
	l, err := e.mulExpr()
	for err == nil {
		var op string
		switch {
		case e.p.sym("+"):
			op = "+"
		case e.p.sym("-"):
			op = "-"
		default:
			return l, nil
		}
		var r sqlVal
		r, err = e.mulExpr()
		if err != nil {
			return r, err
		}
		l, err = arith(op, l, r)
	}
	return l, err
}

func (e *exprParser) mulExpr() (sqlVal, error) {
	l, err := e.unary()
	for err == nil {
		var op string
		switch {
		case e.p.sym("*"):
			op = "*"
		case e.p.sym("/"):
			op = "/"
		case e.p.sym("%"), e.p.kw("MOD"):
			op = "%"
		case e.p.kw("DIV"):
			op = "DIV"
		default:
			return l, nil
		}
		var r sqlVal
		r, err = e.unary()
		if err != nil {
			return r, err
		}
		l, err = arith(op, l, r)
	}
	return l, err
}

func (e *exprParser) unary() (sqlVal, error) {
	switch {
	case e.p.sym("-"):
		leave, err := e.nest()
		defer leave()
		if err != nil {
			return nullVal(), err
		}
		v, err := e.unary()
		if err != nil {
			return v, err
		}
		return negate(v)
	case e.p.sym("+"):
		return e.unary()
	case e.p.sym("!"):
		leave, err := e.nest()
		defer leave()
		if err != nil {
			return nullVal(), err
		}
		v, err := e.unary()
		return logicNot(v), err
	}
	return e.postfix()
}

// postfix 解析原子及其后的 JSON 运算符：x -> 'path' 即 JSON_EXTRACT(x, 'path')，
// x ->> 'path' 即 JSON_UNQUOTE(JSON_EXTRACT(x, 'path'))。
func (e *exprParser) postfix() (sqlVal, error) {
	v, err := e.primary()
	for err == nil {
		t := e.p.toks[e.p.pos:]
		sym := func(i int, s string) bool { return i < len(t) && t[i].kind == 'y' && t[i].text == s }
		if !sym(0, "-") || !sym(1, ">") {
			return v, nil
		}
		n := 2
		unquote := sym(2, ">")
		if unquote {
			n = 3
		}
		if n >= len(t) || t[n].kind != 's' {
			return v, syntaxErr("")
		}
		path := t[n].text
		e.p.pos += n + 1
		if v, err = e.c.callFunc(e.ctx, "JSON_EXTRACT", []sqlVal{v, strVal(path)}); err == nil && unquote {
			v, err = e.c.callFunc(e.ctx, "JSON_UNQUOTE", []sqlVal{v})
		}
	}
	return v, err
}

// primary 解析原子：数字、字符串、变量、列名（不支持，报 1054）、函数调用、括号表达式。
func (e *exprParser) primary() (sqlVal, error) {
	t := e.p.next()
	switch t.kind {
	case 'n':
		if v, ok := parseNum(t.text); ok {
			return v, nil
		}
	case 's':
		return strVal(t.text), nil
	case 'v':
		return e.variable(t.text)
	case 'i':
		return e.column(t.text)
	case 'w':
		return e.word(t.text)
	case 'y':
		if t.text == "(" {
			v, err := e.expr()
			if err != nil {
				return v, err
			}
			if !e.p.sym(")") {
				return v, syntaxErr(e.p.peek().text)
			}
			return v, nil
		}
	}
	return nullVal(), syntaxErr(t.text)
}

func unknownColumn(name string) error {
	return newErr(1054, "42S22", "Unknown column '%s' in 'field list'", name)
}

// variable 读取系统变量（@@name、@@scope.name）。
func (e *exprParser) variable(text string) (sqlVal, error) {
	scope, vname, ok := splitVar(text)
	if !ok || strings.HasPrefix(text, "@@@") || !strings.HasPrefix(text, "@@") {
		return nullVal(), newErr(1193, "HY000", "Unknown system variable '%s'", strings.TrimLeft(text, "@"))
	}
	v, err := e.c.getVar(e.ctx, scope, vname)
	if err != nil {
		return nullVal(), err
	}
	return strVal(v), nil
}

// word 处理关键字与函数调用：NULL、TRUE、FALSE、CASE、CAST，以及 name(...) 与 CURRENT_TIMESTAMP 这类无括号函数。
func (e *exprParser) word(name string) (sqlVal, error) {
	upper := strings.ToUpper(name)
	switch upper {
	case "NULL":
		return nullVal(), nil
	case "TRUE":
		return intVal(1), nil
	case "FALSE":
		return intVal(0), nil
	case "CASE":
		return e.caseExpr()
	case "CAST":
		if !e.p.sym("(") {
			return e.column(name)
		}
		return e.castExpr()
	}
	if e.p.sym("(") {
		args, err := e.args()
		if err != nil {
			return nullVal(), err
		}
		return e.c.callFunc(e.ctx, name, args)
	}
	if noParenFuncs[upper] {
		return e.c.callFunc(e.ctx, name, nil)
	}
	return e.column(name)
}

// castExpr 解析 CAST(expr AS type)，调用前已消费 (。
func (e *exprParser) castExpr() (sqlVal, error) {
	v, err := e.expr()
	if err != nil {
		return v, err
	}
	if !e.p.kw("AS") {
		return nullVal(), syntaxErr(e.p.peek().text)
	}
	typ, err := e.castType()
	if err != nil {
		return nullVal(), err
	}
	if !e.p.sym(")") {
		return nullVal(), syntaxErr(e.p.peek().text)
	}
	return applyCast(v, typ)
}

// castTarget 是 CAST 的目标类型。
type castTarget struct {
	kind  string // SIGNED / UNSIGNED / DECIMAL / CHAR / BINARY / DATE / DATETIME / TIME / DOUBLE / FLOAT / JSON
	prec  int    // DECIMAL M、CHAR/BINARY 长度、DATETIME/TIME 小数秒；-1 表示未指定
	scale int    // DECIMAL D；未指定时为 0
}

// castType 解析 CAST 的目标类型名及可选精度。
func (e *exprParser) castType() (castTarget, error) {
	t := e.p.next()
	if t.kind != 'w' {
		return castTarget{}, syntaxErr(t.text)
	}
	name := strings.ToUpper(t.text)
	switch name {
	case "SIGNED", "UNSIGNED":
		e.p.kw("INTEGER", "INT")
		return castTarget{kind: name, prec: -1}, nil
	case "DECIMAL", "DEC", "NUMERIC", "FIXED":
		ct := castTarget{kind: "DECIMAL", prec: -1}
		if e.p.sym("(") {
			m, err := e.castUint()
			if err != nil {
				return castTarget{}, err
			}
			ct.prec = m
			if e.p.sym(",") {
				d, err := e.castUint()
				if err != nil {
					return castTarget{}, err
				}
				ct.scale = d
			}
			if !e.p.sym(")") {
				return castTarget{}, syntaxErr(e.p.peek().text)
			}
		}
		return ct, nil
	case "CHAR", "NCHAR", "CHARACTER":
		if name == "CHARACTER" && e.p.kw("VARYING") {
			// CHARACTER VARYING 当作 CHAR
		}
		ct := castTarget{kind: "CHAR", prec: -1}
		if e.p.sym("(") {
			n, err := e.castUint()
			if err != nil {
				return castTarget{}, err
			}
			ct.prec = n
			if !e.p.sym(")") {
				return castTarget{}, syntaxErr(e.p.peek().text)
			}
		}
		// 忽略 CHARACTER SET / CHARSET 子句
		if e.p.kw("CHARACTER") {
			if !e.p.kw("SET") {
				return castTarget{}, syntaxErr(e.p.peek().text)
			}
			if t := e.p.next(); t.kind != 'w' && t.kind != 'i' && t.kind != 's' {
				return castTarget{}, syntaxErr(t.text)
			}
		} else if e.p.kw("CHARSET") {
			if t := e.p.next(); t.kind != 'w' && t.kind != 'i' && t.kind != 's' {
				return castTarget{}, syntaxErr(t.text)
			}
		}
		return ct, nil
	case "BINARY":
		ct := castTarget{kind: "BINARY", prec: -1}
		if e.p.sym("(") {
			n, err := e.castUint()
			if err != nil {
				return castTarget{}, err
			}
			ct.prec = n
			if !e.p.sym(")") {
				return castTarget{}, syntaxErr(e.p.peek().text)
			}
		}
		return ct, nil
	case "DATE":
		return castTarget{kind: "DATE", prec: -1}, nil
	case "DATETIME", "TIME":
		ct := castTarget{kind: name, prec: -1}
		if e.p.sym("(") {
			n, err := e.castUint()
			if err != nil {
				return castTarget{}, err
			}
			if n > 6 {
				return castTarget{}, newErr(1426, "42000", "Too-big precision %d specified for '%s'. Maximum is 6.", n, strings.ToLower(name))
			}
			ct.prec = n
			if !e.p.sym(")") {
				return castTarget{}, syntaxErr(e.p.peek().text)
			}
		}
		return ct, nil
	case "DOUBLE", "REAL":
		return castTarget{kind: "DOUBLE", prec: -1}, nil
	case "FLOAT":
		return castTarget{kind: "FLOAT", prec: -1}, nil
	case "JSON":
		return castTarget{kind: "JSON", prec: -1}, nil
	case "INTEGER", "INT", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT":
		return castTarget{kind: "SIGNED", prec: -1}, nil
	}
	return castTarget{}, newErr(1064, "42000", "You have an error in your SQL syntax near '%s'", t.text)
}

// castUint 读取类型参数中的非负整数字面量。
func (e *exprParser) castUint() (int, error) {
	t := e.p.next()
	if t.kind != 'n' {
		return 0, syntaxErr(t.text)
	}
	n, err := strconv.Atoi(t.text)
	if err != nil || n < 0 {
		return 0, syntaxErr(t.text)
	}
	return n, nil
}

// applyCast 按目标类型转换值；无法转换的日期时间返回 NULL（与非严格模式接近）。
func applyCast(v sqlVal, t castTarget) (sqlVal, error) {
	switch t.kind {
	case "SIGNED":
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeLongLong, charsetBinary, 20, 0, 0)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		return col(intVal(intArg(v))), nil
	case "UNSIGNED":
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeLongLong, charsetBinary, 20, flagUnsigned, 0)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		n := intArg(v)
		if n < 0 {
			// 与 MySQL 一致：按 2^64 回绕，结果用 DECIMAL 表示（超出 int64）
			u := new(big.Int).SetUint64(uint64(n))
			return col(decVal(new(big.Rat).SetInt(u), 0)), nil
		}
		return col(intVal(n)), nil
	case "DECIMAL":
		scale := t.scale
		if t.prec < 0 {
			scale = scaleOf(numeric(v))
		}
		col := func(x sqlVal) sqlVal {
			length := uint32(65)
			if t.prec >= 0 {
				length = uint32(t.prec)
			}
			return withCol(x, mysqlTypeNewDecimal, charsetBinary, length, 0, byte(scale))
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		n := numeric(v)
		var r *big.Rat
		switch n.k {
		case kInt:
			r = new(big.Rat).SetInt64(n.i)
		case kDec:
			r = new(big.Rat).Set(n.r)
		case kFloat:
			r = new(big.Rat).SetFloat64(n.f)
		default:
			r = new(big.Rat)
		}
		out := decVal(r, scale)
		if t.prec >= 0 {
			if maxInt := t.prec - scale; maxInt < 0 {
				return nullVal(), newErr(1264, "22003", "Out of range value for cast to DECIMAL(%d,%d)", t.prec, scale)
			}
			s := out.r.FloatString(scale)
			intPart := s
			if i := strings.IndexByte(s, '.'); i >= 0 {
				intPart = s[:i]
			}
			intDigits := len(strings.TrimLeft(intPart, "-"))
			if intDigits > t.prec-scale {
				return nullVal(), newErr(1264, "22003", "Out of range value for cast to DECIMAL(%d,%d)", t.prec, scale)
			}
		}
		return col(out), nil
	case "CHAR":
		length := uint32(1020)
		if t.prec >= 0 {
			length = uint32(t.prec)
		}
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeVarString, charsetUTF8MB4, length, 0, 0)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		s := sv(v)
		if t.prec >= 0 {
			rs := []rune(s)
			if len(rs) > t.prec {
				s = string(rs[:t.prec])
			}
		}
		return col(strVal(s)), nil
	case "BINARY":
		length := uint32(1020)
		if t.prec >= 0 {
			length = uint32(t.prec)
		}
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeVarString, charsetBinary, length, flagBinary, 0)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		s := sv(v)
		if t.prec >= 0 && len(s) > t.prec {
			s = s[:t.prec]
		}
		return col(strVal(s)), nil
	case "DATE":
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeDate, charsetBinary, 10, flagBinary, 0)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		tm, ok := parseCastTime(sv(v))
		if !ok {
			return col(nullVal()), nil
		}
		return col(strVal(tm.Format("2006-01-02"))), nil
	case "DATETIME":
		fsp := 0
		if t.prec >= 0 {
			fsp = t.prec
		}
		length := uint32(19)
		if fsp > 0 {
			length = uint32(20 + fsp)
		}
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeDateTime, charsetBinary, length, flagBinary, byte(fsp))
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		tm, ok := parseCastTime(sv(v))
		if !ok {
			return col(nullVal()), nil
		}
		return col(strVal(formatTime(tm, "2006-01-02 15:04:05", fsp))), nil
	case "TIME":
		fsp := 0
		if t.prec >= 0 {
			fsp = t.prec
		}
		length := uint32(10)
		if fsp > 0 {
			length = uint32(9 + fsp)
		}
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeTime, charsetBinary, length, flagBinary, byte(fsp))
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		tm, ok := parseCastTime(sv(v))
		if !ok {
			// 也接受纯时间 'HH:MM:SS'
			s := strings.TrimSpace(sv(v))
			for _, layout := range []string{"15:04:05.000000", "15:04:05", "15:04"} {
				if t, err := time.Parse(layout, s); err == nil {
					return col(strVal(formatTime(t, "15:04:05", fsp))), nil
				}
			}
			return col(nullVal()), nil
		}
		return col(strVal(formatTime(tm, "15:04:05", fsp))), nil
	case "DOUBLE":
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeDouble, charsetBinary, 22, 0, 0x1f)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		return col(floatVal(toFloat(numeric(v)))), nil
	case "FLOAT":
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeFloat, charsetBinary, 12, 0, 0x1f)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		return col(floatVal(toFloat(numeric(v)))), nil
	case "JSON":
		col := func(x sqlVal) sqlVal {
			return withCol(x, mysqlTypeJSON, charsetBinary, 4294967295, flagBlob|flagBinary, 0)
		}
		if v.k == kNull {
			return col(nullVal()), nil
		}
		s := sv(v)
		if _, ok := parseJSON(s); !ok {
			return nullVal(), newErr(3140, "22032", "Invalid JSON text in argument 1 to function cast_as_json")
		}
		out := strVal(s)
		out.j = true
		return col(out), nil
	}
	return nullVal(), newErr(1064, "42000", "You have an error in your SQL syntax near '%s'", t.kind)
}

// parseCastTime 解析日期时间字符串，支持常见字面量形式。
func parseCastTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.000000",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if tm, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return tm, true
		}
	}
	return time.Time{}, false
}

// column 处理列引用：没有 col 时报 1054；有 col 时读取 a.b 形式的嵌套字段（可用反引号分别括起各段）。
func (e *exprParser) column(name string) (sqlVal, error) {
	if e.col == nil {
		return nullVal(), unknownColumn(name)
	}
	for e.p.sym(".") {
		t := e.p.next()
		if !isIdentToken(t) || t.text == "" {
			return nullVal(), syntaxErr(t.text)
		}
		name += "." + t.text
	}
	return e.col(name)
}

// args 解析函数参数列表，调用前已消费 (，消费到 )。
func (e *exprParser) args() ([]sqlVal, error) {
	if e.p.sym(")") {
		return nil, nil
	}
	var out []sqlVal
	for {
		v, err := e.expr()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
		if e.p.sym(")") {
			return out, nil
		}
		if !e.p.sym(",") {
			return nil, syntaxErr(e.p.peek().text)
		}
	}
}

// caseExpr 解析 CASE：CASE x WHEN v THEN r ... 与 CASE WHEN cond THEN r ...，均可带 ELSE。
func (e *exprParser) caseExpr() (sqlVal, error) {
	var operand sqlVal
	hasOperand := e.p.peekWord(0) != "WHEN"
	if hasOperand {
		v, err := e.expr()
		if err != nil {
			return v, err
		}
		operand = v
	}
	type branch struct{ when, then sqlVal }
	var branches []branch
	for e.p.kw("WHEN") {
		w, err := e.expr()
		if err != nil {
			return w, err
		}
		if !e.p.kw("THEN") {
			return nullVal(), syntaxErr(e.p.peek().text)
		}
		t, err := e.expr()
		if err != nil {
			return t, err
		}
		branches = append(branches, branch{w, t})
	}
	if len(branches) == 0 {
		return nullVal(), syntaxErr(e.p.peek().text)
	}
	els := nullVal()
	if e.p.kw("ELSE") {
		v, err := e.expr()
		if err != nil {
			return v, err
		}
		els = v
	}
	if !e.p.kw("END") {
		return nullVal(), syntaxErr(e.p.peek().text)
	}
	for _, b := range branches {
		var hit bool
		if hasOperand {
			hit = operand.k != kNull && b.when.k != kNull && cmpVals(operand, b.when) == 0
		} else {
			t, isNull := truth(b.when)
			hit = !isNull && t
		}
		if hit {
			return b.then, nil
		}
	}
	return els, nil
}
