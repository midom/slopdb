package sql

import (
	"encoding/hex"
	"math/big"
	"strconv"
	"strings"
)

func (t *Tokenizer) scanPrefixedInteger() (Token, bool) {
	start := t.pos
	prefix := t.input[start+1]
	dialect := t.options.dialect
	var base int
	switch prefix {
	case 'x', 'X':
		base = 16
	case 'b', 'B':
		base = 2
	case 'o', 'O':
		base = 8
	default:
		return Token{}, false
	}
	t.pos += 2
	for t.pos < len(t.input) {
		width := t.identifierWidth(t.pos, true)
		if width == 0 {
			break
		}
		t.pos += width
	}
	if dialect == DialectMySQL && (prefix != 'x' && prefix != 'b') {
		return Token{Type: TokIdent, Value: t.input[start:t.pos]}, true
	}
	invalid := Token{Type: TokInvalid, Value: "invalid non-decimal integer literal"}
	if dialect == DialectNative && base != 16 {
		return invalid, true
	}
	digits := t.input[start+2 : t.pos]
	if !validRadixDigits(digits, base, dialect) {
		if dialect == DialectMySQL {
			return Token{Type: TokIdent, Value: t.input[start:t.pos]}, true
		}
		return invalid, true
	}
	if dialect == DialectMySQL {
		if base == 2 {
			return mysqlBitString(digits), true
		}
		if len(digits)%2 != 0 {
			digits = "0" + digits
		}
		return Token{Type: TokBlob, Value: digits}, true
	}
	digits = strings.ReplaceAll(digits, "_", "")
	if dialect == DialectNative {
		value, err := strconv.ParseUint(digits, 16, 64)
		if err != nil {
			return invalid, true
		}
		// SQLite's hexadecimal literals are signed 64-bit two's-complement.
		return Token{Type: TokInt, Value: strconv.FormatInt(int64(value), 10)}, true
	}
	value, ok := new(big.Int).SetString(digits, base)
	if !ok {
		return invalid, true
	}
	return Token{Type: TokInt, Value: value.String()}, true
}

func validRadixDigits(digits string, base int, dialect Dialect) bool {
	if len(digits) == 0 {
		return false
	}
	for i := range len(digits) {
		digit := digits[i]
		if digit == '_' && dialect != DialectMySQL && (i > 0 || dialect == DialectPostgreSQL) &&
			i+1 < len(digits) && digits[i+1] != '_' {
			continue
		}
		if digit >= '0' && digit <= '9' && int(digit-'0') < base ||
			base == 16 && (digit >= 'a' && digit <= 'f' || digit >= 'A' && digit <= 'F') {
			continue
		}
		return false
	}
	return true
}

func (t *Tokenizer) scanMySQLBitString() Token {
	t.pos += 2
	start := t.pos
	for t.pos < len(t.input) && t.input[t.pos] != '\'' {
		t.pos++
	}
	if t.pos == len(t.input) {
		return Token{Type: TokInvalid, Value: "unterminated bit literal"}
	}
	digits := t.input[start:t.pos]
	t.pos++
	if digits != "" && !validRadixDigits(digits, 2, DialectMySQL) {
		return Token{Type: TokInvalid, Value: "invalid bit literal"}
	}
	return mysqlBitString(digits)
}

func mysqlBitString(digits string) Token {
	data := make([]byte, (len(digits)+7)/8)
	for i := range len(digits) {
		bit := len(digits) - 1 - i
		data[len(data)-1-bit/8] |= (digits[i] - '0') << (bit % 8)
	}
	return Token{Type: TokBlob, Value: hex.EncodeToString(data)}
}
