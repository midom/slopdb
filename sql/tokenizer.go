package sql

import (
	"strings"
	"unicode/utf8"
)

type TokenType int

const (
	TokEOF TokenType = iota
	TokIdent
	TokString
	TokInt
	TokFloat
	TokComma
	TokLParen
	TokRParen
	TokSemicolon
	TokEq
	TokLt
	TokGt
	TokLe
	TokGe
	TokNe
	TokPlus
	TokMinus
	TokStar
	TokSlash
	TokDot
	TokConcat
	TokBitOr
	TokAmp
	TokLShift
	TokRShift
	TokTilde
	TokBlob
	TokKeyword
	TokInvalid
	TokPercent
	TokParameter
	TokJSONArrow
	TokJSONArrowText
	TokJSONPath
	TokJSONPathText
	TokTypeCast
	TokRegex
	TokAssign
)

type Token struct {
	Type  TokenType
	Value string
	Start int
}

var keywords = map[string]bool{
	"WITH": true, "RECURSIVE": true, "MATERIALIZED": true,
	"CREATE": true, "TABLE": true, "INSERT": true, "INTO": true,
	"VALUES": true, "SELECT": true, "FROM": true, "WHERE": true,
	"DELETE": true, "UPDATE": true, "SET": true, "DROP": true,
	"AND": true, "OR": true, "NOT": true, "TRUE": true, "FALSE": true,
	"NULL":    true,
	"INTEGER": true, "INT": true, "TEXT": true, "REAL": true,
	"BLOB": true, "VARCHAR": true, "VARBINARY": true, "PRIMARY": true, "KEY": true, "ORDER": true,
	"BY": true, "ASC": true, "DESC": true, "LIMIT": true,
	"OFFSET": true, "AS": true, "ON": true, "JOIN": true,
	"LEFT": true, "RIGHT": true, "INNER": true, "OUTER": true,
	"GROUP": true, "HAVING": true, "DISTINCT": true, "SQL_CALC_FOUND_ROWS": true,
	"LIKE": true, "ILIKE": true, "IN": true, "BETWEEN": true, "IS": true,
	"GLOB": true, "REGEXP": true,
	"EXISTS": true, "CASE": true, "WHEN": true, "THEN": true,
	"COLLATE": true, "BINARY": true,
	"ELSE": true, "END": true, "CAST": true, "UNION": true,
	"INTERSECT": true, "EXCEPT": true,
	"ALL": true, "ALTER": true, "INDEX": true, "UNIQUE": true,
	"DEFAULT": true, "CHECK": true, "FOREIGN": true, "REFERENCES": true, "CONSTRAINT": true,
	"AUTOINCREMENT": true, "BEGIN": true, "COMMIT": true, "ROLLBACK": true,
	"TRANSACTION": true, "START": true, "IF": true, "EXPLAIN": true, "VACUUM": true,
	"CONFLICT": true, "DO": true, "NOTHING": true,
	"REPLACE": true, "RETURNING": true, "PRAGMA": true, "ANALYZE": true,
	"VIEW": true, "TRIGGER": true, "INSTEAD": true, "OF": true,
	"FOR": true, "EACH": true, "ROW": true,
	"LOCK": true, "SHARE": true, "MODE": true, "NOWAIT": true, "SKIP": true, "LOCKED": true,
	"BEFORE": true, "AFTER": true, "COLUMN": true,
	"SAVEPOINT": true, "RELEASE": true, "TO": true,
	"USING": true, "NATURAL": true, "CROSS": true,
	"SHOW": true, "DESCRIBE": true,
	"OVER": true, "PARTITION": true, "WINDOW": true, "ROWS": true, "RANGE": true, "GROUPS": true, "UNBOUNDED": true, "PRECEDING": true, "FOLLOWING": true, "CURRENT": true, "EXCLUDE": true,
	"NULLS": true, "FIRST": true, "LAST": true, "ESCAPE": true}

func isKeyword(s string) bool {
	return keywords[strings.ToUpper(s)]
}

type Tokenizer struct {
	input   string
	pos     int
	options ParseOptions
}

func NewTokenizer(input string) *Tokenizer {
	return NewTokenizerWithOptions(input, ParseOptions{})
}

func NewTokenizerWithOptions(input string, options ParseOptions) *Tokenizer {
	t := &Tokenizer{input: input, options: options}
	if strings.HasPrefix(input, "\ufeff") {
		t.pos = len("\ufeff")
	}
	return t
}

func (t *Tokenizer) Next() (tok Token) {
	t.skipWhitespace()
	start := t.pos
	defer func() { tok.Start = start }()
	if t.pos >= len(t.input) {
		return Token{Type: TokEOF}
	}

	ch := t.input[t.pos]
	if t.options.dialect != DialectMySQL && (ch == 'E' || ch == 'e') && t.pos+1 < len(t.input) && t.input[t.pos+1] == '\'' {
		return t.scanPostgresEscapeString()
	}
	if ch == '$' {
		if tok, ok := t.scanPostgresDollarString(); ok {
			return tok
		}
	}

	if (ch == 'X' || ch == 'x') && t.pos+1 < len(t.input) && t.input[t.pos+1] == '\'' {
		t.pos += 2
		return t.scanBlobLiteral()
	}
	if t.options.dialect == DialectMySQL && (ch == 'B' || ch == 'b') && t.pos+1 < len(t.input) && t.input[t.pos+1] == '\'' {
		return t.scanMySQLBitString()
	}

	if ch == '\'' || ch == '"' || ch == '`' || ch == '[' && t.options.dialect == DialectNative {
		return t.scanString(ch)
	}
	if (ch >= '0' && ch <= '9') || (ch == '.' && t.pos+1 < len(t.input) && t.input[t.pos+1] >= '0' && t.input[t.pos+1] <= '9') {
		if ch == '0' && t.pos+1 < len(t.input) {
			if tok, ok := t.scanPrefixedInteger(); ok {
				return tok
			}
		}
		return t.scanNumber()
	}
	if isIdentStart(ch) || ch >= utf8.RuneSelf && t.identifierWidth(t.pos, false) != 0 {
		return t.scanIdent()
	}

	switch ch {
	case ':':
		if t.pos+1 < len(t.input) && t.input[t.pos+1] == '=' {
			t.pos += 2
			return Token{Type: TokAssign, Value: ":="}
		}
		if t.pos+1 < len(t.input) && t.input[t.pos+1] == ':' {
			t.pos += 2
			return Token{Type: TokTypeCast, Value: "::"}
		}
	case '?':
		t.pos++
		return Token{Type: TokParameter, Value: "?"}
	case ',':
		t.pos++
		return Token{Type: TokComma, Value: ","}
	case '(':
		t.pos++
		return Token{Type: TokLParen, Value: "("}
	case ')':
		t.pos++
		return Token{Type: TokRParen, Value: ")"}
	case ';':
		t.pos++
		return Token{Type: TokSemicolon, Value: ";"}
	case '=':
		t.pos++
		if t.options.dialect == DialectNative && t.pos < len(t.input) && t.input[t.pos] == '=' {
			t.pos++
		}
		return Token{Type: TokEq, Value: "="}
	case '<':
		t.pos++
		if t.pos < len(t.input) {
			if t.input[t.pos] == '=' {
				t.pos++
				return Token{Type: TokLe, Value: "<="}
			}
			if t.input[t.pos] == '>' {
				t.pos++
				return Token{Type: TokNe, Value: "<>"}
			}
			if t.input[t.pos] == '<' {
				t.pos++
				return Token{Type: TokLShift, Value: "<<"}
			}
		}
		return Token{Type: TokLt, Value: "<"}
	case '>':
		t.pos++
		if t.pos < len(t.input) {
			if t.input[t.pos] == '=' {
				t.pos++
				return Token{Type: TokGe, Value: ">="}
			}
			if t.input[t.pos] == '>' {
				t.pos++
				return Token{Type: TokRShift, Value: ">>"}
			}
		}
		return Token{Type: TokGt, Value: ">"}
	case '|':
		t.pos++
		if t.pos < len(t.input) && t.input[t.pos] == '|' {
			t.pos++
			return Token{Type: TokConcat, Value: "||"}
		}
		return Token{Type: TokBitOr, Value: "|"}
	case '&':
		t.pos++
		return Token{Type: TokAmp, Value: "&"}
	case '~':
		t.pos++
		return Token{Type: TokTilde, Value: "~"}
	case '+':
		t.pos++
		return Token{Type: TokPlus, Value: "+"}
	case '-':
		t.pos++
		if t.pos < len(t.input) && t.input[t.pos] == '>' {
			t.pos++
			if t.pos < len(t.input) && t.input[t.pos] == '>' {
				t.pos++
				return Token{Type: TokJSONArrowText, Value: "->>"}
			}
			return Token{Type: TokJSONArrow, Value: "->"}
		}
		return Token{Type: TokMinus, Value: "-"}
	case '#':
		t.pos++
		if t.pos < len(t.input) && t.input[t.pos] == '>' {
			t.pos++
			if t.pos < len(t.input) && t.input[t.pos] == '>' {
				t.pos++
				return Token{Type: TokJSONPathText, Value: "#>>"}
			}
			return Token{Type: TokJSONPath, Value: "#>"}
		}
		return Token{Type: TokInvalid, Value: "#"}
	case '*':
		t.pos++
		return Token{Type: TokStar, Value: "*"}
	case '%':
		t.pos++
		return Token{Type: TokPercent, Value: "%"}
	case '!':
		t.pos++
		if t.pos < len(t.input) && t.input[t.pos] == '~' {
			t.pos++
			op := "!~"
			if t.pos < len(t.input) && t.input[t.pos] == '*' {
				t.pos++
				op += "*"
			}
			return Token{Type: TokRegex, Value: op}
		}
		if t.pos < len(t.input) && t.input[t.pos] == '=' {
			t.pos++
			return Token{Type: TokNe, Value: "<>"}
		}
		return Token{Type: TokInvalid, Value: "!"}
	case '/':
		t.pos++
		return Token{Type: TokSlash, Value: "/"}
	case '.':
		t.pos++
		return Token{Type: TokDot, Value: "."}
	}

	t.pos++
	return Token{Type: TokInvalid, Value: string(ch)}
}

func (t *Tokenizer) skipWhitespace() {
	for t.pos < len(t.input) {
		ch := t.input[t.pos]
		if ch == ' ' || ch >= '\t' && ch <= '\r' {
			t.pos++
			continue
		}
		mysql := t.options.dialect == DialectMySQL
		dashComment := ch == '-' && t.pos+1 < len(t.input) && t.input[t.pos+1] == '-' &&
			(!mysql || t.pos+2 == len(t.input) || t.input[t.pos+2] <= ' ' || t.input[t.pos+2] == 0x7f)
		// Keep the JSON path operators available in MySQL sessions alongside # comments.
		hashComment := mysql && ch == '#' && (t.pos+1 == len(t.input) || t.input[t.pos+1] != '>')
		if dashComment || hashComment {
			for t.pos < len(t.input) && t.input[t.pos] != '\n' {
				t.pos++
			}
			continue
		}
		if ch == '/' && t.pos+1 < len(t.input) && t.input[t.pos+1] == '*' {
			t.pos += 2
			for t.pos+1 < len(t.input) && !(t.input[t.pos] == '*' && t.input[t.pos+1] == '/') {
				t.pos++
			}
			if t.pos+1 < len(t.input) {
				t.pos += 2
			} else {
				t.pos = len(t.input)
			}
			continue
		}
		break
	}
}

func (t *Tokenizer) scanString(quote byte) Token {
	typ := TokString
	end := quote
	if quote != '\'' && !(quote == '"' && t.options.MySQLQuoting) {
		typ = TokIdent
	}
	if quote == '[' {
		end = ']'
	}
	t.pos++
	var value strings.Builder
	for t.pos < len(t.input) {
		ch := t.input[t.pos]
		t.pos++
		if ch == '\\' && typ == TokString && t.options.MySQLQuoting {
			if t.pos == len(t.input) {
				break
			}
			escaped := t.input[t.pos]
			t.pos++
			switch escaped {
			case '0':
				escaped = 0
			case 'b':
				escaped = '\b'
			case 'n':
				escaped = '\n'
			case 'r':
				escaped = '\r'
			case 't':
				escaped = '\t'
			case 'Z':
				escaped = 26
			case '%', '_':
				// Preserve the LIKE escape marker, including outside patterns.
				value.WriteByte('\\')
			}
			value.WriteByte(escaped)
			continue
		}
		if ch == end {
			if t.pos < len(t.input) && t.input[t.pos] == end && quote != '[' {
				value.WriteByte(end)
				t.pos++
				continue
			}
			return Token{Type: typ, Value: value.String()}
		}
		value.WriteByte(ch)
	}
	return Token{Type: TokInvalid, Value: "unterminated string or identifier"}
}
func (t *Tokenizer) scanNumber() Token {
	start := t.pos
	floating := false
	for t.pos < len(t.input) && t.input[t.pos] >= '0' && t.input[t.pos] <= '9' {
		t.pos++
	}
	if t.pos < len(t.input) && t.input[t.pos] == '.' {
		floating = true
		t.pos++
		for t.pos < len(t.input) && t.input[t.pos] >= '0' && t.input[t.pos] <= '9' {
			t.pos++
		}
	}
	if t.pos < len(t.input) && (t.input[t.pos] == 'e' || t.input[t.pos] == 'E') {
		floating = true
		t.pos++
		if t.pos < len(t.input) && (t.input[t.pos] == '+' || t.input[t.pos] == '-') {
			t.pos++
		}
		digits := t.pos
		for t.pos < len(t.input) && t.input[t.pos] >= '0' && t.input[t.pos] <= '9' {
			t.pos++
		}
		if t.pos == digits {
			return Token{Type: TokInvalid, Value: "invalid exponent"}
		}
	}
	typ := TokInt
	if floating {
		typ = TokFloat
	}
	return Token{Type: typ, Value: t.input[start:t.pos]}
}

func isIdentStart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
}

func (t *Tokenizer) identifierWidth(pos int, continuation bool) int {
	ch := t.input[pos]
	if isIdentStart(ch) || continuation && (ch == '$' || ch >= '0' && ch <= '9') {
		return 1
	}
	if ch < utf8.RuneSelf {
		return 0
	}
	r, width := utf8.DecodeRuneInString(t.input[pos:])
	if r == utf8.RuneError && width == 1 || t.options.dialect == DialectMySQL && r > 0xffff {
		return 0
	}
	return width
}

func (t *Tokenizer) scanIdent() Token {
	start := t.pos
	for t.pos < len(t.input) {
		width := t.identifierWidth(t.pos, true)
		if width == 0 {
			break
		}
		t.pos += width
	}
	val := t.input[start:t.pos]
	if isKeyword(val) {
		return Token{Type: TokKeyword, Value: strings.ToUpper(val)}
	}
	return Token{Type: TokIdent, Value: val}
}

func (t *Tokenizer) scanBlobLiteral() Token {
	start := t.pos
	for t.pos < len(t.input) && t.input[t.pos] != '\'' {
		t.pos++
	}
	hexStr := t.input[start:t.pos]
	if t.pos == len(t.input) {
		return Token{Type: TokInvalid, Value: "unterminated blob"}
	}
	if t.pos < len(t.input) {
		t.pos++
	}
	return Token{Type: TokBlob, Value: hexStr}
}

func (t *Tokenizer) Peek() Token {
	saved := t.pos
	tok := t.Next()
	t.pos = saved
	return tok
}

func (t *Tokenizer) Pos() int      { return t.pos }
func (t *Tokenizer) Input() string { return t.input }
