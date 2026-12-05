package jsonsql

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

func formatFloatDec(f float64, d int) string {
	return strconv.FormatFloat(f, 'f', d, 64)
}

func formatHexInt(n int64) string {
	return strconv.FormatInt(n, 16)
}

func formatHexBytes(b []byte) string {
	return hex.EncodeToString(b)
}

func parseHex(s string) ([]byte, error) {
	if len(s)%2 == 1 {
		s = "0" + s
	}
	return hex.DecodeString(s)
}

func formatBin(n int64) string {
	return strconv.FormatInt(n, 2)
}

func formatOct(n int64) string {
	return strconv.FormatInt(n, 8)
}

func formatDecInt(n int64) string {
	return strconv.FormatInt(n, 10)
}

func soundex(s string) string {
	s = strings.ToUpper(s)
	var b strings.Builder
	last := byte(0)
	for i, r := range s {
		if !unicode.IsLetter(r) {
			continue
		}
		c := byte(r)
		code := soundexCode(c)
		if i == 0 || b.Len() == 0 {
			b.WriteByte(c)
			last = code
			continue
		}
		if code != 0 && code != last {
			b.WriteByte('0' + code)
		}
		if code != 0 {
			last = code
		}
	}
	for b.Len() < 4 {
		b.WriteByte('0')
	}
	out := b.String()
	if len(out) > 4 {
		out = out[:4]
	}
	return out
}

func soundexCode(c byte) byte {
	switch c {
	case 'B', 'F', 'P', 'V':
		return 1
	case 'C', 'G', 'J', 'K', 'Q', 'S', 'X', 'Z':
		return 2
	case 'D', 'T':
		return 3
	case 'L':
		return 4
	case 'M', 'N':
		return 5
	case 'R':
		return 6
	default:
		return 0
	}
}

var _ = fmt.Sprintf
