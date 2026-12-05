package server

import "strings"

// token.kind: w 关键字/标识符，i 反引号标识符，s 字符串，n 数字，v 变量(@ / @@)，y 符号
type token struct {
	kind byte
	text string
}

func isWordByte(b byte) bool {
	return b == '_' || b == '$' || b >= 0x80 || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// isWord 判断 t 是否是给定的关键字（不区分大小写）。
func isWord(t token, word string) bool {
	return t.kind == 'w' && strings.EqualFold(t.text, word)
}

// tokenSpan 是 token 在原文中的字节范围 [start, end)。
type tokenSpan struct{ start, end int }

func tokenize(s string) ([]token, error) {
	toks, _, err := tokenizeSpans(s)
	return toks, err
}

// stripComments 去掉语句中的注释后返回，用于转发给 MySQL（MySQL 不认识 // 注释）。
// 两个 token 之间只有空白时原样保留；有注释时整段替换为一个空格，注释在 SQL 中等同于空白。
// 字符串、反引号标识符中的 // # -- /* 不是注释，保持原样。s 必须能通过词法分析。
func stripComments(s string) (string, error) {
	_, spans, err := tokenizeSpans(s)
	if err != nil {
		return "", err
	}
	return stripCommentSpans(s, spans), nil
}

// stripCommentSpans 按已有 token 位置去掉注释；无注释且无首尾多余空白时直接返回原串切片。
func stripCommentSpans(s string, spans []tokenSpan) string {
	if len(spans) == 0 {
		return ""
	}
	rebuild := spans[0].start > 0 || spans[len(spans)-1].end < len(s)
	if !rebuild {
		for i := 1; i < len(spans); i++ {
			gap := s[spans[i-1].end:spans[i].start]
			if strings.TrimSpace(gap) != "" {
				rebuild = true
				break
			}
		}
	}
	if !rebuild {
		return s[spans[0].start:spans[len(spans)-1].end]
	}
	var b strings.Builder
	b.Grow(spans[len(spans)-1].end - spans[0].start)
	for i, sp := range spans {
		if i > 0 {
			gap := s[spans[i-1].end:sp.start]
			if strings.TrimSpace(gap) == "" {
				b.WriteString(gap)
			} else {
				b.WriteByte(' ')
			}
		}
		b.WriteString(s[sp.start:sp.end])
	}
	return b.String()
}

// tokenizeSpans 同 tokenize，并返回每个 token 在 s 中的位置，与返回的 token 一一对应。
func tokenizeSpans(s string) ([]token, []tokenSpan, error) {
	// 粗估 token 数，减少 append 扩容；无转义字面量走原串切片，避免 Builder 分配
	capHint := len(s)/4 + 8
	toks := make([]token, 0, capHint)
	spans := make([]tokenSpan, 0, capHint)
	for i := 0; i < len(s); {
		start, n := i, len(toks)
		ch := s[i]
		switch {
		case ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r':
			i++
		case ch == '#' || strings.HasPrefix(s[i:], "//") || ch == '-' && strings.HasPrefix(s[i:], "--") && (i+2 >= len(s) || isSpace(s[i+2])):
			end := strings.IndexByte(s[i:], '\n')
			if end < 0 {
				i = len(s)
			} else {
				i += end + 1
			}
		case strings.HasPrefix(s[i:], "/*"):
			end := strings.Index(s[i+2:], "*/")
			if end < 0 {
				return nil, nil, syntaxErr("/*")
			}
			i += end + 4
		case ch >= '0' && ch <= '9' || ch == '.' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9':
			j := i
			for j < len(s) && (s[j] >= '0' && s[j] <= '9' || s[j] == '.') {
				j++
			}
			// 科学计数法：1e3、1.5E-2；e 后面没有数字时不是指数部分
			if j < len(s) && (s[j] == 'e' || s[j] == 'E') {
				k := j + 1
				if k < len(s) && (s[k] == '+' || s[k] == '-') {
					k++
				}
				if k < len(s) && s[k] >= '0' && s[k] <= '9' {
					for k < len(s) && s[k] >= '0' && s[k] <= '9' {
						k++
					}
					j = k
				}
			}
			toks = append(toks, token{'n', s[i:j]})
			i = j
		case isWordByte(ch):
			j := i
			for j < len(s) && isWordByte(s[j]) {
				j++
			}
			toks = append(toks, token{'w', s[i:j]})
			i = j
		case ch == '`':
			j := i + 1
			escaped := false
			closed := false
			for j < len(s) {
				if s[j] == '`' {
					if j+1 < len(s) && s[j+1] == '`' {
						escaped = true
						j += 2
						continue
					}
					closed = true
					j++
					break
				}
				j++
			}
			if !closed {
				return nil, nil, syntaxErr(s[i:])
			}
			text := s[i+1 : j-1]
			if escaped {
				text = unquoteIdent(text)
			}
			toks = append(toks, token{'i', text})
			i = j
		case ch == '\'' || ch == '"':
			j := i + 1
			escaped := false
			closed := false
			for j < len(s) {
				b := s[j]
				switch {
				case b == '\\' && j+1 < len(s):
					escaped = true
					j += 2
				case b == ch && j+1 < len(s) && s[j+1] == ch:
					escaped = true
					j += 2
				case b == ch:
					closed = true
					j++
				default:
					j++
				}
				if closed {
					break
				}
			}
			if !closed {
				return nil, nil, syntaxErr(s[i:])
			}
			text := s[i+1 : j-1]
			if escaped {
				text = unquoteString(text, ch)
			}
			toks = append(toks, token{'s', text})
			i = j
		case ch == '@':
			j := i
			for j < len(s) && s[j] == '@' {
				j++
			}
			for j < len(s) && (isWordByte(s[j]) || s[j] == '.') {
				j++
			}
			toks = append(toks, token{'v', s[i:j]})
			i = j
		case ch == ':' && i+1 < len(s) && s[i+1] == '=':
			toks = append(toks, token{'y', ":="})
			i += 2
		default:
			toks = append(toks, token{'y', string(ch)})
			i++
		}
		if len(toks) > n {
			spans = append(spans, tokenSpan{start, i})
		}
	}
	return toks, spans, nil
}

// unquoteIdent 解开反引号标识符中的 “ → `。
func unquoteIdent(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '`' && i+1 < len(s) && s[i+1] == '`' {
			b.WriteByte('`')
			i++
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// unquoteString 解开 SQL 字符串中的反斜杠转义与加倍引号（quote 为 ' 或 "）。
func unquoteString(s string, quote byte) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch == '\\' && i+1 < len(s):
			i++
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			case 'b':
				b.WriteByte('\b')
			case '0':
				b.WriteByte(0)
			case 'Z':
				b.WriteByte(26)
			default:
				b.WriteByte(s[i])
			}
		case ch == quote && i+1 < len(s) && s[i+1] == quote:
			b.WriteByte(quote)
			i++
		default:
			b.WriteByte(ch)
		}
	}
	return b.String()
}

// parser 是语句的递归下降解析器。src 与 spans 可选，有时用于取得表达式的原始文本（如列名）。
type parser struct {
	toks  []token
	pos   int
	src   string
	spans []tokenSpan
}

// text 返回 [from, to) 范围内 token 的原文；没有位置信息时用空格拼接 token。
func (p *parser) text(from, to int) string {
	if from >= to {
		return ""
	}
	if p.spans == nil || to > len(p.spans) {
		parts := make([]string, 0, to-from)
		for _, t := range p.toks[from:to] {
			parts = append(parts, t.text)
		}
		return strings.Join(parts, " ")
	}
	return p.src[p.spans[from].start:p.spans[to-1].end]
}

func (p *parser) peek() token {
	if p.pos < len(p.toks) {
		return p.toks[p.pos]
	}
	return token{}
}

func (p *parser) next() token {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *parser) done() bool { return p.pos >= len(p.toks) }

// kw 若下一个 token 是给定关键字之一则消费并返回 true。
func (p *parser) kw(words ...string) bool {
	t := p.peek()
	if t.kind != 'w' {
		return false
	}
	for _, w := range words {
		if strings.EqualFold(t.text, w) {
			p.pos++
			return true
		}
	}
	return false
}

func (p *parser) sym(s string) bool {
	t := p.peek()
	if t.kind == 'y' && t.text == s {
		p.pos++
		return true
	}
	return false
}

func syntaxErr(near string) error {
	return newErr(1064, "42000", "You have an error in your SQL syntax near '%s'", near)
}
