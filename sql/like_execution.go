package sql

import (
	"strings"
	"unicode/utf8"
)

type likeToken struct {
	r    rune
	wild bool
}
type likePatternKey struct {
	pattern   string
	escape    byte
	sensitive bool
	bytes     bool
}
type likePattern struct {
	tokens    []likeToken
	valid     bool
	sensitive bool
	bytes     bool
}

func foldLikeRune(r rune) rune {
	if r >= 'A' && r <= 'Z' {
		return r + ('a' - 'A')
	}
	return r
}

func compileLike(pattern string, escape byte) likePattern {
	return compileLikeMode(pattern, escape, false)
}

func compileLikeMode(pattern string, escape byte, sensitive bool) likePattern {
	return compileLikeKind(pattern, escape, sensitive, false)
}

func compileLikeKind(pattern string, escape byte, sensitive, binary bool) likePattern {
	p := likePattern{valid: true, sensitive: sensitive, bytes: binary}
	for pos := 0; pos < len(pattern); {
		r, n := utf8.DecodeRuneInString(pattern[pos:])
		if binary {
			r, n = rune(pattern[pos]), 1
		}
		pos += n
		if escape != 0 && r == rune(escape) {
			if pos == len(pattern) {
				p.valid = false
				return p
			}
			r, n = utf8.DecodeRuneInString(pattern[pos:])
			if binary {
				r, n = rune(pattern[pos]), 1
			}
			pos += n
			p.tokens = append(p.tokens, likeToken{r: p.fold(r)})
		} else {
			p.tokens = append(p.tokens, likeToken{r: p.fold(r), wild: r == '%' || r == '_'})
		}
	}
	return p
}

// likePrimaryIntervals bounds a LIKE on a byte-ordered clustered TEXT key.
// Native LIKE folds only ASCII. Expand its case variants to a fixed limit
// and shorten the prefix when another letter would exceed that limit.
// LIKE itself remains a residual, including for exact-looking patterns.
func (s *Schema) likePrimaryIntervals(where Expression, info *TableInfo, alias string) []coveringInterval {
	if len(info.PKColumns) == 0 || s.expressionMySQL() || !hasLikePrefixTerm(where) {
		return nil
	}
	name := info.PKColumns[0]
	branches, ok := accessBranches(where)
	if !ok {
		return nil
	}
	intervals := make([]coveringInterval, 0, len(branches))
	base := []byte(info.storagePrefix(info.Name))
	for _, branch := range branches {
		var prefixes []string
		for _, term := range andTerms(branch) {
			column, next := s.likeTuplePrefix(term, info, alias)
			if column == name && len(next) > 0 && (len(prefixes) == 0 || len(next[0]) > len(prefixes[0])) {
				prefixes = next
			}
		}
		if len(prefixes) == 0 || len(intervals)+len(prefixes) > 256 {
			return nil
		}
		for _, prefix := range prefixes {
			low := appendClusteredValue(copyBytes(base), NewTextValue(prefix))
			low = low[:len(low)-2] // omit the component terminator
			intervals = append(intervals, coveringInterval{low, prefixSuccessor(low)})
		}
	}
	return normalizeAccessIntervals(intervals)
}

func (s *Schema) likeTuplePrefix(expr Expression, info *TableInfo, alias string) (string, []string) {
	b, ok := expr.(*BinaryExpr)
	if !ok || b.Op != "LIKE" && b.Op != "ILIKE" {
		return "", nil
	}
	ref, refOK := b.Left.(*ColumnRefExpr)
	pattern, patOK := b.Right.(*LiteralExpr)
	if !refOK || !patOK || pattern.Value.Type != ColText || !plainKeyEqualityValue(pattern.Value) {
		return "", nil
	}
	name := coveringColumn(ref.Name, info.Name, alias)
	for _, col := range info.Columns {
		if col.Name != name || col.ColType != ColText || len(col.EnumValues) != 0 {
			continue
		}
		mode := info.columnCollation(name)
		if mode != "" && mode != BinaryCollation && (!col.Binary || col.Collation != "") {
			break
		}
		compiled := compileLikeMode(pattern.Value.Text, b.Escape, s.PostgresMode() && b.Op == "LIKE")
		return name, compiled.literalPrefixes()
	}
	return "", nil
}

func hasLikePrefixTerm(expr Expression) bool {
	b, ok := expr.(*BinaryExpr)
	if !ok {
		return false
	}
	switch b.Op {
	case "LIKE", "ILIKE":
		return true
	case "AND", "OR":
		return hasLikePrefixTerm(b.Left) || hasLikePrefixTerm(b.Right)
	}
	return false
}

func (p likePattern) literalPrefixes() []string {
	if !p.valid {
		return nil
	}
	// Keep the literal prefix cheap even for unusually large patterns.
	const maxVariants = 64
	prefixes := []string{""}
	for _, token := range p.tokens {
		if token.wild || token.r == utf8.RuneError || len(prefixes[0]) >= 256 {
			break // RuneError can also match an invalid UTF-8 byte.
		}
		text := string(token.r)
		if !p.sensitive && token.r >= 'a' && token.r <= 'z' {
			if len(prefixes) >= maxVariants {
				break
			}
			for i, prefix := range prefixes {
				prefixes[i] = prefix + text
				prefixes = append(prefixes, prefix+string(token.r-('a'-'A')))
			}
		} else {
			for i := range prefixes {
				prefixes[i] += text
			}
		}
	}
	if prefixes[0] == "" {
		return nil
	}
	return prefixes
}

// Greedy wildcard matching uses byte positions at rune boundaries. It retains
// ASCII-only case folding, Unicode '_', escapes, and matching across newlines,
// without allocating a dynamic-programming matrix for every input string.
func (p likePattern) fold(r rune) rune {
	if p.sensitive {
		return r
	}
	return foldLikeRune(r)
}

func (p likePattern) match(input string) bool {
	return p.matchWithCollation(input, "")
}

func likeCollationKey(collation Collation, s string) string {
	if unicodeMySQLCollation(collation) {
		return unicodeMySQLKey(collation, s, false)
	}
	if _, ok := mysqlCollation(string(collation)); ok {
		if strings.HasSuffix(string(collation), "_BIN") {
			return s
		}
		return mysqlGeneralCIKey(s)
	}
	return collation.Key(s)
}

func (p likePattern) matchWithCollation(input string, collation Collation) bool {
	if !p.valid {
		return false
	}
	si, ti := 0, 0
	star, mark := -1, 0
	for si < len(input) {
		if ti < len(p.tokens) && p.tokens[ti].wild && p.tokens[ti].r == '%' {
			star = ti
			ti++
			mark = si
			continue
		}
		r, n := utf8.DecodeRuneInString(input[si:])
		if p.bytes {
			r, n = rune(input[si]), 1
		}
		equal := ti < len(p.tokens) && p.tokens[ti].r == p.fold(r)
		if collation != "" && ti < len(p.tokens) && !p.tokens[ti].wild {
			equal = likeCollationKey(collation, string(r)) == likeCollationKey(collation, string(p.tokens[ti].r))
		}
		if ti < len(p.tokens) && (p.tokens[ti].wild && p.tokens[ti].r == '_' || !p.tokens[ti].wild && equal) {
			si += n
			ti++
			continue
		}
		if star < 0 || mark == len(input) {
			return false
		}
		_, n = utf8.DecodeRuneInString(input[mark:])
		if p.bytes {
			n = 1
		}
		mark += n
		si = mark
		ti = star + 1
	}
	for ti < len(p.tokens) && p.tokens[ti].wild && p.tokens[ti].r == '%' {
		ti++
	}
	return ti == len(p.tokens)
}

func (s *Schema) matchLike(input, pattern string, escape byte) bool {
	return s.matchLikeMode(input, pattern, escape, false)
}

func (s *Schema) matchLikeMode(input, pattern string, escape byte, sensitive bool) bool {
	return s.matchLikeKind(input, pattern, escape, sensitive, false)
}

func (s *Schema) matchLikeKind(input, pattern string, escape byte, sensitive, binary bool) bool {
	if s.selectDepth == 0 {
		return compileLikeKind(pattern, escape, sensitive, binary).match(input)
	}
	key := likePatternKey{pattern, escape, sensitive, binary}
	p, ok := s.likePatterns[key]
	if !ok {
		p = compileLikeKind(pattern, escape, sensitive, binary)
		if len(s.likePatterns) < 4096 {
			if s.likePatterns == nil {
				s.likePatterns = make(map[likePatternKey]likePattern)
			}
			s.likePatterns[key] = p
		}
	}
	return p.match(input)
}

func (s *Schema) matchLikeValues(input, pattern Value, escape byte) bool {
	return s.matchLikeValuesForceInsensitive(input, pattern, escape, false)
}

func (p likePattern) normalizeLiterals(transform func(string) string) likePattern {
	if !p.valid {
		return p
	}
	out := likePattern{valid: true, sensitive: true, bytes: p.bytes}
	var run strings.Builder
	flush := func() {
		if run.Len() == 0 {
			return
		}
		for _, r := range transform(run.String()) {
			out.tokens = append(out.tokens, likeToken{r: r, wild: false})
		}
		run.Reset()
	}
	for _, tok := range p.tokens {
		if tok.wild {
			flush()
			out.tokens = append(out.tokens, tok)
		} else {
			run.WriteRune(tok.r)
		}
	}
	flush()
	return out
}

func (s *Schema) matchLikeValuesForceInsensitive(input, pattern Value, escape byte, forceInsensitive bool) bool {
	left, right := input.String(), pattern.String()
	if s.expressionMySQL() {
		left, right = mysqlStringValue(input), mysqlStringValue(pattern)
	}
	collation := explicitValueCollation(input, pattern)
	if collation == "" && !input.Binary && !pattern.Binary {
		collation = s.collation
	}
	sensitive := s.PostgresMode() && !forceInsensitive
	binary := s.expressionMySQL() && (input.Type == ColBlob || pattern.Type == ColBlob)
	if binary && collation == "" {
		return s.matchLikeKind(left, right, escape, !forceInsensitive, true)
	}
	if forceInsensitive {
		if unicodeMySQLCollation(collation) {
			return compileLikeMode(right, escape, true).matchWithCollation(left, collation)
		}
		return compileLikeMode(right, escape, false).matchWithCollation(left, "")
	}
	if unicodeMySQLCollation(collation) {
		// Wildcards count original code points. Collation expansions must not
		// turn one character into multiple positions in a LIKE pattern.
		return compileLikeMode(right, escape, true).matchWithCollation(left, collation)
	}
	if _, ok := mysqlCollation(string(collation)); ok {
		sensitive = strings.HasSuffix(string(collation), "_BIN")
		if !sensitive {
			p := compileLikeMode(right, escape, true).normalizeLiterals(mysqlGeneralCIKey)
			return p.match(mysqlGeneralCIKey(left))
		}
	} else if collation != "" && collation != BinaryCollation {
		p := compileLikeMode(right, escape, true).normalizeLiterals(collation.Key)
		return p.match(collation.Key(left))
	} else if _, ok := MySQLSession(s.ctx); ok && (input.Binary || pattern.Binary) {
		sensitive = true
	}
	return s.matchLikeMode(left, right, escape, sensitive)
}
