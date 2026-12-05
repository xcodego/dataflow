package jsonsql

import (
	"hash/crc32"
	"math"
	"math/rand"
	"strconv"
	"strings"
)

func registerNumericBuiltins() {
	registerBuiltin("abs", 1, fnAbs)
	registerBuiltin("ceil", 1, fnCeil)
	registerBuiltin("ceiling", 1, fnCeil)
	registerBuiltin("floor", 1, fnFloor)
	registerBuiltin("round", -1, fnRound)
	registerBuiltin("truncate", 2, fnTruncate)
	registerBuiltin("mod", 2, fnMod)
	registerBuiltin("pow", 2, fnPow)
	registerBuiltin("power", 2, fnPow)
	registerBuiltin("sqrt", 1, fnSqrt)
	registerBuiltin("exp", 1, fnExp)
	registerBuiltin("ln", 1, fnLn)
	registerBuiltin("log", -1, fnLog)
	registerBuiltin("log10", 1, fnLog10)
	registerBuiltin("log2", 1, fnLog2)
	registerBuiltin("sign", 1, fnSign)
	registerBuiltin("sin", 1, fnSin)
	registerBuiltin("cos", 1, fnCos)
	registerBuiltin("tan", 1, fnTan)
	registerBuiltin("asin", 1, fnAsin)
	registerBuiltin("acos", 1, fnAcos)
	registerBuiltin("atan", -1, fnAtan)
	registerBuiltin("atan2", 2, fnAtan2)
	registerBuiltin("cot", 1, fnCot)
	registerBuiltin("radians", 1, fnRadians)
	registerBuiltin("degrees", 1, fnDegrees)
	registerBuiltin("pi", 0, fnPI)
	registerBuiltin("conv", 3, fnConv)
	registerBuiltin("crc32", 1, fnCRC32)
	registerBuiltin("rand", -1, fnRand)
	registerBuiltin("bit_count", 1, fnBitCount)
}

func fnAbs(_ CallCtx, args []Value) (Value, error) {
	v := asVal(args[0])
	if v.typ == TypeInt {
		if v.i < 0 {
			return Int(-v.i), nil
		}
		return Int(v.i), nil
	}
	f, ok := v.asNumber()
	if !ok {
		return Null(), nil
	}
	return Float(math.Abs(f)), nil
}

func fnCeil(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Int(int64(math.Ceil(f))), nil
}

func fnFloor(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Int(int64(math.Floor(f))), nil
}

func fnRound(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	d := int64(0)
	if len(args) >= 2 {
		d, ok = argInt(args[1])
		if !ok {
			return Null(), nil
		}
	}
	pow := math.Pow(10, float64(d))
	return Float(math.Round(f*pow) / pow), nil
}

func fnTruncate(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	d, ok2 := argInt(args[1])
	if !ok || !ok2 {
		return Null(), nil
	}
	pow := math.Pow(10, float64(d))
	if f >= 0 {
		return Float(math.Floor(f*pow) / pow), nil
	}
	return Float(math.Ceil(f*pow) / pow), nil
}

func fnMod(_ CallCtx, args []Value) (Value, error) {
	return arith(opMod, asVal(args[0]), asVal(args[1])), nil
}

func fnPow(_ CallCtx, args []Value) (Value, error) {
	a, ok1 := argFloat(args[0])
	b, ok2 := argFloat(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	return Float(math.Pow(a, b)), nil
}

func fnSqrt(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok || f < 0 {
		return Null(), nil
	}
	return Float(math.Sqrt(f)), nil
}

func fnExp(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(math.Exp(f)), nil
}

func fnLn(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok || f <= 0 {
		return Null(), nil
	}
	return Float(math.Log(f)), nil
}

func fnLog(_ CallCtx, args []Value) (Value, error) {
	if len(args) == 1 {
		return fnLn(nil, args)
	}
	base, ok1 := argFloat(args[0])
	x, ok2 := argFloat(args[1])
	if !ok1 || !ok2 || base <= 0 || base == 1 || x <= 0 {
		return Null(), nil
	}
	return Float(math.Log(x) / math.Log(base)), nil
}

func fnLog10(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok || f <= 0 {
		return Null(), nil
	}
	return Float(math.Log10(f)), nil
}

func fnLog2(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok || f <= 0 {
		return Null(), nil
	}
	return Float(math.Log2(f)), nil
}

func fnSign(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	switch {
	case f > 0:
		return Int(1), nil
	case f < 0:
		return Int(-1), nil
	default:
		return Int(0), nil
	}
}

func fnSin(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(math.Sin(f)), nil
}
func fnCos(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(math.Cos(f)), nil
}
func fnTan(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(math.Tan(f)), nil
}
func fnAsin(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(math.Asin(f)), nil
}
func fnAcos(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(math.Acos(f)), nil
}
func fnAtan(_ CallCtx, args []Value) (Value, error) {
	if len(args) == 1 {
		f, ok := argFloat(args[0])
		if !ok {
			return Null(), nil
		}
		return Float(math.Atan(f)), nil
	}
	return fnAtan2(nil, args)
}
func fnAtan2(_ CallCtx, args []Value) (Value, error) {
	y, ok1 := argFloat(args[0])
	x, ok2 := argFloat(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	return Float(math.Atan2(y, x)), nil
}
func fnCot(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	t := math.Tan(f)
	if t == 0 {
		return Null(), nil
	}
	return Float(1 / t), nil
}
func fnRadians(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(f * math.Pi / 180), nil
}
func fnDegrees(_ CallCtx, args []Value) (Value, error) {
	f, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	return Float(f * 180 / math.Pi), nil
}
func fnPI(_ CallCtx, args []Value) (Value, error) {
	return Float(math.Pi), nil
}

func fnConv(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	from, ok2 := argInt(args[1])
	to, ok3 := argInt(args[2])
	if !ok || !ok2 || !ok3 || from < 2 || from > 36 || to < 2 || to > 36 {
		return Null(), nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), int(from), 64)
	if err != nil {
		return Null(), nil
	}
	return String(strings.ToUpper(strconv.FormatInt(n, int(to)))), nil
}

func fnCRC32(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return Int(int64(crc32.ChecksumIEEE([]byte(s)))), nil
}

func fnRand(ctx CallCtx, args []Value) (Value, error) {
	if _, ok := nondetOrNull(ctx); !ok {
		return Null(), nil
	}
	if len(args) >= 1 {
		seed, ok := argInt(args[0])
		if ok {
			r := rand.New(rand.NewSource(seed))
			return Float(r.Float64()), nil
		}
	}
	return Float(rand.Float64()), nil
}

func fnBitCount(_ CallCtx, args []Value) (Value, error) {
	n, ok := argInt(args[0])
	if !ok {
		return Null(), nil
	}
	var c int64
	u := uint64(n)
	for u != 0 {
		c += int64(u & 1)
		u >>= 1
	}
	return Int(c), nil
}
