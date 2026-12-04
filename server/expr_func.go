package server

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// fnArity 是函数的参数个数范围，max 为 -1 表示不限。
type fnArity struct{ min, max int }

// exprFuncs 是支持的内置函数及参数个数，名称不区分大小写。
var exprFuncs = map[string]fnArity{
	// 数学
	"ABS": {1, 1}, "CEIL": {1, 1}, "CEILING": {1, 1}, "FLOOR": {1, 1},
	"ROUND": {1, 2}, "TRUNCATE": {2, 2}, "MOD": {2, 2}, "SIGN": {1, 1}, "PI": {0, 0}, "RAND": {0, 1},
	"POW": {2, 2}, "POWER": {2, 2}, "SQRT": {1, 1}, "EXP": {1, 1},
	"LN": {1, 1}, "LOG": {1, 2}, "LOG2": {1, 1}, "LOG10": {1, 1},
	"SIN": {1, 1}, "COS": {1, 1}, "TAN": {1, 1}, "ASIN": {1, 1}, "ACOS": {1, 1}, "ATAN": {1, 2},
	"DEGREES": {1, 1}, "RADIANS": {1, 1},
	"GREATEST": {2, -1}, "LEAST": {2, -1},
	// 字符串
	"CONCAT": {1, -1}, "CONCAT_WS": {2, -1}, "LENGTH": {1, 1}, "CHAR_LENGTH": {1, 1}, "CHARACTER_LENGTH": {1, 1},
	"UPPER": {1, 1}, "UCASE": {1, 1}, "LOWER": {1, 1}, "LCASE": {1, 1},
	"SUBSTRING": {2, 3}, "SUBSTR": {2, 3}, "MID": {2, 3}, "LEFT": {2, 2}, "RIGHT": {2, 2},
	"TRIM": {1, 1}, "LTRIM": {1, 1}, "RTRIM": {1, 1}, "REPLACE": {3, 3}, "REPEAT": {2, 2}, "REVERSE": {1, 1},
	"LPAD": {3, 3}, "RPAD": {3, 3}, "INSTR": {2, 2}, "LOCATE": {2, 3},
	// 控制流
	"IF": {3, 3}, "IFNULL": {2, 2}, "NULLIF": {2, 2}, "COALESCE": {1, -1}, "ISNULL": {1, 1},
	// 时间
	"NOW": {0, 1}, "CURRENT_TIMESTAMP": {0, 1}, "LOCALTIME": {0, 1}, "LOCALTIMESTAMP": {0, 1},
	"CURDATE": {0, 0}, "CURRENT_DATE": {0, 0}, "CURTIME": {0, 1}, "CURRENT_TIME": {0, 1},
	"UNIX_TIMESTAMP": {0, 1}, "DATE_FORMAT": {2, 2},
	// JSON，见 expr_json.go
	"JSON_EXTRACT": {2, -1}, "JSON_UNQUOTE": {1, 1}, "JSON_VALUE": {2, 2}, "JSON_VALID": {1, 1}, "JSON_TYPE": {1, 1},
	"JSON_LENGTH": {1, 2}, "JSON_KEYS": {1, 2}, "JSON_CONTAINS": {2, 3}, "JSON_CONTAINS_PATH": {3, -1},
	"JSON_ARRAY": {0, -1}, "JSON_OBJECT": {0, -1}, "JSON_QUOTE": {1, 1},
	// 会话信息
	"VERSION": {0, 0}, "DATABASE": {0, 0}, "SCHEMA": {0, 0}, "USER": {0, 0},
	"SESSION_USER": {0, 0}, "SYSTEM_USER": {0, 0}, "CURRENT_USER": {0, 0}, "CONNECTION_ID": {0, 0},
}

// noParenFuncs 可以不带括号调用，如 CURRENT_TIMESTAMP。
var noParenFuncs = map[string]bool{
	"CURRENT_DATE": true, "CURRENT_TIME": true, "CURRENT_TIMESTAMP": true,
	"CURRENT_USER": true, "LOCALTIME": true, "LOCALTIMESTAMP": true,
}

// nullTolerant 是对 NULL 参数有特殊处理的函数，其余函数任一参数为 NULL 时结果为 NULL。
var nullTolerant = map[string]bool{
	"IF": true, "IFNULL": true, "NULLIF": true, "COALESCE": true, "ISNULL": true, "CONCAT_WS": true,
	"JSON_ARRAY": true, "JSON_OBJECT": true,
}

// callFunc 检查函数名与参数个数后调用内置函数。
func (c *conn) callFunc(ctx context.Context, name string, args []sqlVal) (sqlVal, error) {
	upper := strings.ToUpper(name)
	ar, ok := exprFuncs[upper]
	if !ok {
		return nullVal(), newErr(1305, "42000", "FUNCTION %s does not exist", name)
	}
	if len(args) < ar.min || (ar.max >= 0 && len(args) > ar.max) {
		return nullVal(), newErr(1582, "42000", "Incorrect parameter count in the call to native function '%s'", upper)
	}
	if !nullTolerant[upper] && anyNull(args) {
		return nullVal(), nil
	}
	return c.evalFunc(ctx, upper, args)
}

func anyNull(args []sqlVal) bool {
	for _, a := range args {
		if a.k == kNull {
			return true
		}
	}
	return false
}

// evalFunc 计算函数，name 已大写，参数个数已检查，NULL 已按 nullTolerant 处理。
func (c *conn) evalFunc(ctx context.Context, name string, a []sqlVal) (sqlVal, error) {
	if strings.HasPrefix(name, "JSON_") {
		return jsonFunc(name, a)
	}
	switch name {
	// 会话信息
	case "VERSION":
		v, err := c.getVar(ctx, "global", "version")
		return strVal(v), err
	case "DATABASE", "SCHEMA":
		if c.db == "" {
			return nullVal(), nil
		}
		return strVal(c.db), nil
	case "USER", "SESSION_USER", "SYSTEM_USER":
		return strVal(c.user + "@" + c.host), nil
	case "CURRENT_USER":
		return strVal(c.user + "@" + c.userHost), nil
	case "CONNECTION_ID":
		return intVal(int64(c.id)), nil

	// 数学
	case "ABS":
		x := numeric(a[0])
		if cmpVals(x, intVal(0)) < 0 {
			return negate(x)
		}
		return x, nil
	case "CEIL", "CEILING":
		return ceilFloor(false, numeric(a[0])), nil
	case "FLOOR":
		return ceilFloor(true, numeric(a[0])), nil
	case "ROUND", "TRUNCATE":
		d := 0
		if len(a) == 2 {
			d = clampScale(intArg(a[1]))
		}
		return roundTo(name == "ROUND", numeric(a[0]), d)
	case "MOD":
		return arith("%", a[0], a[1])
	case "SIGN":
		return intVal(int64(cmpVals(numeric(a[0]), intVal(0)))), nil
	case "PI":
		r, _ := new(big.Rat).SetString("3.141593")
		return decVal(r, 6), nil
	case "RAND":
		if len(a) == 0 {
			return floatVal(rand.Float64()), nil
		}
		// 带种子时序列可复现，但与 MySQL 的序列不同
		return floatVal(rand.New(rand.NewPCG(uint64(intArg(a[0])), 0)).Float64()), nil
	case "POW", "POWER":
		return floatResult(math.Pow(toFloat(numeric(a[0])), toFloat(numeric(a[1]))))
	case "SQRT":
		x := toFloat(numeric(a[0]))
		if x < 0 {
			return nullVal(), nil
		}
		return floatResult(math.Sqrt(x))
	case "EXP":
		return floatResult(math.Exp(toFloat(numeric(a[0]))))
	case "LN":
		return logOf(math.Log, a[0])
	case "LOG2":
		return logOf(math.Log2, a[0])
	case "LOG10":
		return logOf(log10, a[0])
	case "LOG":
		if len(a) == 1 {
			return logOf(math.Log, a[0])
		}
		b, x := toFloat(numeric(a[0])), toFloat(numeric(a[1]))
		if b <= 0 || b == 1 || x <= 0 {
			return nullVal(), nil
		}
		return floatResult(math.Log(x) / math.Log(b))
	case "SIN", "COS", "TAN", "ASIN", "ACOS", "ATAN", "DEGREES", "RADIANS":
		return trig(name, a)
	case "GREATEST", "LEAST":
		best := a[0]
		for _, v := range a[1:] {
			if c := cmpVals(v, best); c != 0 && (c > 0) == (name == "GREATEST") {
				best = v
			}
		}
		return best, nil

	// 字符串
	case "CONCAT":
		var sb strings.Builder
		for _, v := range a {
			sb.WriteString(sv(v))
		}
		return fitStr(name, sb.String())
	case "CONCAT_WS":
		if a[0].k == kNull {
			return nullVal(), nil
		}
		parts := make([]string, 0, len(a)-1)
		for _, v := range a[1:] {
			if v.k != kNull {
				parts = append(parts, sv(v))
			}
		}
		return fitStr(name, strings.Join(parts, sv(a[0])))
	case "LENGTH":
		return intVal(int64(len(sv(a[0])))), nil
	case "CHAR_LENGTH", "CHARACTER_LENGTH":
		return intVal(int64(utf8.RuneCountInString(sv(a[0])))), nil
	case "UPPER", "UCASE":
		return strVal(strings.ToUpper(sv(a[0]))), nil
	case "LOWER", "LCASE":
		return strVal(strings.ToLower(sv(a[0]))), nil
	case "SUBSTRING", "SUBSTR", "MID":
		return substring(a), nil
	case "LEFT", "RIGHT":
		return leftRight(name == "LEFT", sv(a[0]), intArg(a[1])), nil
	case "TRIM":
		return strVal(strings.Trim(sv(a[0]), " ")), nil
	case "LTRIM":
		return strVal(strings.TrimLeft(sv(a[0]), " ")), nil
	case "RTRIM":
		return strVal(strings.TrimRight(sv(a[0]), " ")), nil
	case "REPLACE":
		from := sv(a[1])
		if from == "" {
			return strVal(sv(a[0])), nil
		}
		return fitStr(name, strings.ReplaceAll(sv(a[0]), from, sv(a[2])))
	case "REPEAT":
		s, n := sv(a[0]), intArg(a[1])
		if n <= 0 || s == "" {
			return strVal(""), nil
		}
		if n > maxExprStrLen || n*int64(len(s)) > maxExprStrLen {
			return nullVal(), strTooLong(name)
		}
		return strVal(strings.Repeat(s, int(n))), nil
	case "REVERSE":
		rs := []rune(sv(a[0]))
		for i, j := 0, len(rs)-1; i < j; i, j = i+1, j-1 {
			rs[i], rs[j] = rs[j], rs[i]
		}
		return strVal(string(rs)), nil
	case "LPAD", "RPAD":
		return pad(name, a)
	case "INSTR":
		s := sv(a[0])
		idx := strings.Index(s, sv(a[1]))
		if idx < 0 {
			return intVal(0), nil
		}
		return intVal(int64(utf8.RuneCountInString(s[:idx]) + 1)), nil
	case "LOCATE":
		pos := int64(1)
		if len(a) == 3 {
			pos = intArg(a[2])
		}
		rs := []rune(sv(a[1]))
		if pos < 1 || pos > int64(len(rs))+1 {
			return intVal(0), nil
		}
		rest := string(rs[pos-1:])
		idx := strings.Index(rest, sv(a[0]))
		if idx < 0 {
			return intVal(0), nil
		}
		return intVal(pos + int64(utf8.RuneCountInString(rest[:idx]))), nil

	// 控制流
	case "IF":
		if t, isNull := truth(a[0]); !isNull && t {
			return a[1], nil
		}
		return a[2], nil
	case "IFNULL":
		if a[0].k != kNull {
			return a[0], nil
		}
		return a[1], nil
	case "NULLIF":
		if a[0].k != kNull && a[1].k != kNull && cmpVals(a[0], a[1]) == 0 {
			return nullVal(), nil
		}
		return a[0], nil
	case "COALESCE":
		for _, v := range a {
			if v.k != kNull {
				return v, nil
			}
		}
		return nullVal(), nil
	case "ISNULL":
		return boolVal(a[0].k == kNull), nil

	// 时间（使用服务器本地时区）
	case "NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP":
		fsp, err := fspArg(name, a)
		if err != nil {
			return nullVal(), err
		}
		return strVal(formatTime(time.Now(), "2006-01-02 15:04:05", fsp)), nil
	case "CURDATE", "CURRENT_DATE":
		return strVal(time.Now().Format("2006-01-02")), nil
	case "CURTIME", "CURRENT_TIME":
		fsp, err := fspArg(name, a)
		if err != nil {
			return nullVal(), err
		}
		return strVal(formatTime(time.Now(), "15:04:05", fsp)), nil
	case "UNIX_TIMESTAMP":
		if len(a) == 0 {
			return intVal(time.Now().Unix()), nil
		}
		return intVal(parseUnix(sv(a[0]))), nil
	case "DATE_FORMAT":
		t, ok := parseCastTime(sv(a[0]))
		if !ok {
			return nullVal(), nil
		}
		return fitStr(name, dateFormat(t, sv(a[1])))
	}
	return nullVal(), newErr(1305, "42000", "FUNCTION %s does not exist", name)
}

// intArg 把数字参数转为整数（小数向零截断），超出 ±2^40 时饱和，足以覆盖位置、长度等参数的合法范围。
func intArg(v sqlVal) int64 {
	const lim = 1 << 40
	n := numeric(v)
	switch n.k {
	case kInt:
		return max(min(n.i, lim), -lim)
	case kDec:
		q := new(big.Int).Quo(n.r.Num(), n.r.Denom())
		if q.CmpAbs(big.NewInt(lim)) > 0 {
			if q.Sign() < 0 {
				return -lim
			}
			return lim
		}
		return q.Int64()
	case kFloat:
		if math.IsNaN(n.f) {
			return 0
		}
		return int64(max(min(n.f, lim), -lim))
	}
	return 0
}

// clampScale 把小数位数限制在 MySQL 允许的范围内。
func clampScale(d int64) int {
	return int(max(min(d, maxExprDecimals), -300))
}

// fitStr 返回字符串结果；超过 maxExprStrLen 时返回错误。
func fitStr(name, s string) (sqlVal, error) {
	if len(s) > maxExprStrLen {
		return nullVal(), strTooLong(name)
	}
	return strVal(s), nil
}

func strTooLong(name string) error {
	return newErr(1105, "HY000", "result of %s() is longer than %d bytes", strings.ToLower(name), maxExprStrLen)
}

// ceilFloor 实现 CEIL 与 FLOOR：DECIMAL 的结果为整数，DOUBLE 的结果仍为 DOUBLE。
func ceilFloor(floor bool, x sqlVal) sqlVal {
	switch x.k {
	case kInt:
		return x
	case kDec:
		if floor {
			return bigVal(floorRat(x.r))
		}
		return bigVal(new(big.Int).Neg(floorRat(new(big.Rat).Neg(x.r))))
	case kFloat:
		if floor {
			return floatVal(math.Floor(x.f))
		}
		return floatVal(math.Ceil(x.f))
	}
	return nullVal()
}

// floorRat 返回 r 的下取整。分母恒为正，Euclidean 除法即为下取整。
func floorRat(r *big.Rat) *big.Int {
	return new(big.Int).Div(r.Num(), r.Denom())
}

// roundTo 实现 ROUND（四舍五入）与 TRUNCATE（截断）。整数参数且 d 非负时原样返回。
func roundTo(round bool, x sqlVal, d int) (sqlVal, error) {
	switch x.k {
	case kInt:
		if d >= 0 {
			return x, nil
		}
		return bigVal(adjustRat(toRat(x), d, round).Num()), nil
	case kDec:
		return decVal(adjustRat(x.r, d, round), max(d, 0)), nil
	case kFloat:
		p := math.Pow10(d)
		f := x.f * p
		if round {
			f = math.Round(f)
		} else {
			f = math.Trunc(f)
		}
		if math.IsInf(f, 0) {
			return x, nil
		}
		return floatResult(f / p)
	}
	return nullVal(), nil
}

// trig 实现三角函数与角度转换，参数为数字。ATAN 带两个参数时为 atan2(y, x)。
func trig(name string, a []sqlVal) (sqlVal, error) {
	x := toFloat(numeric(a[0]))
	switch name {
	case "SIN":
		return floatResult(math.Sin(x))
	case "COS":
		return floatResult(math.Cos(x))
	case "TAN":
		return floatResult(math.Tan(x))
	case "ASIN", "ACOS":
		if x < -1 || x > 1 {
			return nullVal(), nil
		}
		if name == "ASIN" {
			return floatResult(math.Asin(x))
		}
		return floatResult(math.Acos(x))
	case "ATAN":
		if len(a) == 2 {
			return floatResult(math.Atan2(x, toFloat(numeric(a[1]))))
		}
		return floatResult(math.Atan(x))
	case "DEGREES":
		return floatResult(x * 180 / math.Pi)
	}
	return floatResult(x * math.Pi / 180) // RADIANS
}

// logOf 计算对数，参数须为正数，否则为 NULL（与 MySQL 一致）。
func logOf(f func(float64) float64, v sqlVal) (sqlVal, error) {
	x := toFloat(numeric(v))
	if x <= 0 {
		return nullVal(), nil
	}
	return floatResult(f(x))
}

// log10 在 x 恰为 10 的整数次幂时返回精确的整数，避免 math.Log10(1000) 得到 2.9999999999999996。
func log10(x float64) float64 {
	r := math.Log10(x)
	if p := math.Round(r); math.Pow10(int(p)) == x {
		return p
	}
	return r
}

// substring 实现 SUBSTRING(s, pos[, len])：按字符计位置，pos 从 1 开始，为负数时从末尾数起。
func substring(a []sqlVal) sqlVal {
	rs := []rune(sv(a[0]))
	n := int64(len(rs))
	pos := intArg(a[1])
	var st int64
	switch {
	case pos > 0:
		st = pos - 1
	case pos < 0:
		st = n + pos
	default:
		return strVal("")
	}
	if st < 0 || st >= n {
		return strVal("")
	}
	end := n
	if len(a) == 3 {
		l := intArg(a[2])
		if l <= 0 {
			return strVal("")
		}
		end = min(end, st+l)
	}
	return strVal(string(rs[st:end]))
}

// leftRight 实现 LEFT(s, n) 与 RIGHT(s, n)，按字符计。
func leftRight(left bool, s string, n int64) sqlVal {
	rs := []rune(s)
	l := int64(len(rs))
	switch {
	case n <= 0:
		return strVal("")
	case n >= l:
		return strVal(s)
	case left:
		return strVal(string(rs[:n]))
	}
	return strVal(string(rs[l-n:]))
}

// pad 实现 LPAD(s, len, pad) 与 RPAD：长度超过 len 时截断；pad 为空且需要填充时为 NULL。
func pad(name string, a []sqlVal) (sqlVal, error) {
	rs := []rune(sv(a[0]))
	l := intArg(a[1])
	pr := []rune(sv(a[2]))
	switch {
	case l < 0:
		return nullVal(), nil
	case l > maxExprStrLen:
		return nullVal(), strTooLong(name)
	case l <= int64(len(rs)):
		return strVal(string(rs[:l])), nil
	case len(pr) == 0:
		return nullVal(), nil
	}
	need := int(l) - len(rs)
	fill := make([]rune, 0, need)
	for i := 0; i < need; i++ {
		fill = append(fill, pr[i%len(pr)])
	}
	if name == "LPAD" {
		return fitStr(name, string(fill)+string(rs))
	}
	return fitStr(name, string(rs)+string(fill))
}

// formatTime 按布局输出时间，fsp 为小数秒位数（0–6）。
func formatTime(t time.Time, layout string, fsp int) string {
	s := t.Format(layout)
	if fsp > 0 {
		s += "." + fmt.Sprintf("%09d", t.Nanosecond())[:fsp]
	}
	return s
}

// fspArg 读取 NOW(fsp) 这类函数的小数秒位数参数，不带参数时为 0。
func fspArg(name string, a []sqlVal) (int, error) {
	if len(a) == 0 {
		return 0, nil
	}
	n := intArg(a[0])
	if n < 0 || n > 6 {
		return 0, newErr(1426, "42000", "Too-big precision %d specified for '%s'. Maximum is 6.", n, strings.ToLower(name))
	}
	return int(n), nil
}

// parseUnix 解析 'YYYY-MM-DD [hh:mm:ss]'（服务器本地时区），无法解析时返回 0，与 MySQL 一致。
func parseUnix(s string) int64 {
	if t, ok := parseCastTime(s); ok {
		return t.Unix()
	}
	return 0
}

// dateFormat 按 MySQL DATE_FORMAT 的格式串输出时间（常用说明符）。
func dateFormat(t time.Time, format string) string {
	var b strings.Builder
	b.Grow(len(format) + 8)
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 >= len(format) {
			b.WriteByte(format[i])
			continue
		}
		i++
		switch format[i] {
		case '%':
			b.WriteByte('%')
		case 'Y':
			b.WriteString(t.Format("2006"))
		case 'y':
			b.WriteString(t.Format("06"))
		case 'm':
			b.WriteString(t.Format("01"))
		case 'c':
			b.WriteString(strconv.Itoa(int(t.Month())))
		case 'd':
			b.WriteString(t.Format("02"))
		case 'e':
			b.WriteString(strconv.Itoa(t.Day()))
		case 'H':
			b.WriteString(t.Format("15"))
		case 'k':
			b.WriteString(strconv.Itoa(t.Hour()))
		case 'h', 'I':
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			b.WriteString(fmt.Sprintf("%02d", h))
		case 'l':
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			b.WriteString(strconv.Itoa(h))
		case 'i':
			b.WriteString(t.Format("04"))
		case 's', 'S':
			b.WriteString(t.Format("05"))
		case 'f':
			b.WriteString(fmt.Sprintf("%06d", t.Nanosecond()/1000))
		case 'p':
			if t.Hour() < 12 {
				b.WriteString("AM")
			} else {
				b.WriteString("PM")
			}
		case 'T':
			b.WriteString(t.Format("15:04:05"))
		case 'r':
			b.WriteString(dateFormat(t, "%h:%i:%s %p"))
		case 'W':
			b.WriteString(t.Weekday().String())
		case 'a':
			b.WriteString(t.Weekday().String()[:3])
		case 'M':
			b.WriteString(t.Month().String())
		case 'b':
			b.WriteString(t.Month().String()[:3])
		case 'w':
			b.WriteString(strconv.Itoa(int(t.Weekday()))) // Sunday=0
		case 'j':
			b.WriteString(fmt.Sprintf("%03d", t.YearDay()))
		default:
			// 未实现的说明符按字面输出（含 %）
			b.WriteByte('%')
			b.WriteByte(format[i])
		}
	}
	return b.String()
}
