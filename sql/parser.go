package sql

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const maxParseDepth = 256

type Parser struct {
	tok              *Tokenizer
	cur              Token
	parameters       bool
	parameterCount   int
	showStatusFilter bool
	tableRefError    error
	depth            int
}

func (p *Parser) enterDepth() error {
	p.depth++
	if p.depth > maxParseDepth {
		return fmt.Errorf("expression nesting depth exceeds limit (%d)", maxParseDepth)
	}
	return nil
}

func (p *Parser) leaveDepth() {
	p.depth--
}

func Parse(sql string) ([]Statement, error) {
	return ParseWithOptions(sql, ParseOptions{})
}

// ParseOptions controls input syntax without changing stored catalog SQL.
type ParseOptions struct {
	MySQLQuoting bool
}

func ParseWithOptions(sql string, options ParseOptions) ([]Statement, error) {
	p := &Parser{tok: NewTokenizerWithOptions(sql, options)}
	return p.parse()
}

// ParseError locates a syntax error in the original SQL text. ByteOffset is
// zero based; Line and Column are one based. Column counts Unicode code points.
// Unwrap preserves the parser's specific error for callers inspecting it.
type ParseError struct {
	ByteOffset int
	Line       int
	Column     int
	Err        error
}

func (e *ParseError) Error() string {
	return fmt.Sprintf("line %d, column %d: %v", e.Line, e.Column, e.Err)
}

func (e *ParseError) Unwrap() error { return e.Err }

func (p *Parser) parseError(err error) error {
	if err == nil {
		return nil
	}
	input := p.tok.Input()
	offset := p.cur.Start
	if offset > len(input) {
		offset = len(input)
	}
	line, column := 1, 1
	for _, r := range input[:offset] {
		if r == '\n' {
			line++
			column = 1
		} else {
			column++
		}
	}
	return &ParseError{ByteOffset: offset, Line: line, Column: column, Err: err}
}

func (p *Parser) parse() ([]Statement, error) {
	p.advance()

	var stmts []Statement
	for p.cur.Type != TokEOF {
		if p.cur.Type == TokSemicolon {
			p.advance()
			continue
		}
		stmt, err := p.parseStatement()
		if p.tableRefError != nil {
			err = p.tableRefError
		}
		if err != nil {
			return nil, p.parseError(err)
		}
		switch stmt.(type) {
		case *CreateTableStmt, *AlterTableStmt, *CreateViewStmt:
			if statementUsesSessionVariables(stmt) {
				return nil, p.parseError(fmt.Errorf("session variables cannot appear in persistent schema definitions"))
			}
		}
		stmts = append(stmts, stmt)
		if p.cur.Type == TokSemicolon {
			p.advance()
		} else if p.cur.Type != TokEOF {
			return nil, p.parseError(fmt.Errorf("expected semicolon, got %q", p.cur.Value))
		}
	}
	return stmts, nil
}

func (p *Parser) advance() {
	p.cur = p.tok.Next()
}

func (p *Parser) expect(typ TokenType) error {
	if p.cur.Type != typ {
		return fmt.Errorf("expected %s, got %s", tokenDescription(Token{Type: typ}), tokenDescription(p.cur))
	}
	p.advance()
	return nil
}

func tokenDescription(token Token) string {
	if token.Type == TokEOF {
		return "end of SQL"
	}
	if token.Value != "" {
		return strconv.Quote(token.Value)
	}
	switch token.Type {
	case TokIdent:
		return "an identifier"
	case TokString:
		return "a string literal"
	case TokInt:
		return "an integer"
	case TokFloat:
		return "a number"
	case TokLParen:
		return strconv.Quote("(")
	case TokRParen:
		return strconv.Quote(")")
	case TokComma:
		return strconv.Quote(",")
	case TokSemicolon:
		return strconv.Quote(";")
	case TokEq:
		return strconv.Quote("=")
	default:
		return fmt.Sprintf("token %d", token.Type)
	}
}

func (p *Parser) expectKeyword(kw string) error {
	if p.cur.Type != TokKeyword || !strings.EqualFold(p.cur.Value, kw) {
		return fmt.Errorf("expected keyword %q, got %s", kw, tokenDescription(p.cur))
	}
	p.advance()
	return nil
}

func (p *Parser) parseLimit(limit, offset *int64, limitParam, offsetParam *int) error {
	if p.cur.Value != "LIMIT" {
		return nil
	}
	p.advance()
	number := func(param *int) (int64, error) {
		if p.cur.Type == TokParameter {
			if !p.parameters {
				return 0, fmt.Errorf("parameters require Prepare")
			}
			p.parameterCount++
			*param = p.parameterCount
			p.advance()
			return 0, nil
		}
		sign := ""
		if p.cur.Type == TokMinus || p.cur.Type == TokPlus {
			sign = p.cur.Value
			p.advance()
		}
		if p.cur.Type != TokInt {
			return 0, fmt.Errorf("expected integer LIMIT/OFFSET")
		}
		n, err := strconv.ParseInt(sign+p.cur.Value, 10, 64)
		if err != nil {
			return 0, err
		}
		p.advance()
		return n, nil
	}
	n, err := number(limitParam)
	if err != nil {
		return err
	}
	*limit = n
	if p.cur.Type == TokComma {
		p.advance()
		*offset = *limit
		*offsetParam, *limitParam = *limitParam, 0
		*limit, err = number(limitParam)
	} else if p.cur.Value == "OFFSET" {
		p.advance()
		*offset, err = number(offsetParam)
	}
	if *offset < 0 {
		*offset = 0
	}
	return err
}

func (p *Parser) parseStatement() (Statement, error) {
	if p.showWord("USE") {
		return p.parseNamespaceSetting()
	}
	if p.showWord("SET") && p.namespaceSettingAhead() {
		return p.parseNamespaceSetting()
	}
	if p.showWord("SET") {

		if next := p.tok.Peek(); next.Type == TokInvalid && next.Value == "@" {
			return p.parseSessionVariableSetting()
		}
		look := *p.tok
		next := look.Next().Value
		if strings.EqualFold(next, "CONSTRAINTS") {
			return p.parseSetConstraints()
		}
		if strings.EqualFold(next, "READ") {
			return p.parseReadBarrierSetting()
		}
		return p.parseSetIsolation()
	}
	if p.showWord("WAIT") {
		return p.parseWaitPosition()
	}
	if p.showWord("RENAME") {
		return p.parseRenameTables()
	}
	if p.cur.Type == TokKeyword {
		switch strings.ToUpper(p.cur.Value) {
		case "SHOW":
			return p.parseShow()
		case "DESCRIBE", "DESC":
			return p.parseDescribe()
		case "EXPLAIN":
			return p.parseExplain()
		case "PRAGMA":
			return p.parsePragma()
		case "ANALYZE":
			return p.parseAnalyze()
		case "CREATE":
			return p.parseCreate()
		case "INSERT", "REPLACE":
			return p.parseInsert()
		case "SELECT":
			return p.parseSelect()
		case "WITH":
			return p.parseWith()
		case "DELETE":
			return p.parseDelete()
		case "UPDATE":
			return p.parseUpdate()
		case "DROP":
			return p.parseDrop()
		case "BEGIN", "START":
			return p.parseBegin()
		case "COMMIT":
			return p.parseCommit()
		case "ROLLBACK":
			return p.parseRollback()
		case "SAVEPOINT":
			return p.parseSavepoint()
		case "RELEASE":
			return p.parseRelease()
		case "RENAME":
			return p.parseRenameTables()
		case "ALTER":
			return p.parseAlterTable()
		case "VACUUM":
			p.advance()
			return &VacuumStmt{}, nil
		}
	}
	return nil, fmt.Errorf("unexpected token: %q", p.cur.Value)
}

func (p *Parser) parseCreate() (Statement, error) {
	p.advance()
	kw := strings.ToUpper(p.cur.Value)
	switch kw {
	case "SCHEMA", "DATABASE":
		return p.parseNamespaceCreate()
	case "TEMPORARY", "TEMP":
		p.advance()
		if !strings.EqualFold(p.cur.Value, "TABLE") {
			return nil, fmt.Errorf("expected TABLE after CREATE TEMPORARY")
		}
		stmt, err := p.parseCreateTable()
		if err == nil {
			stmt.(*CreateTableStmt).Temporary = true
		}
		return stmt, err
	case "TABLE":
		return p.parseCreateTable()
	case "INDEX", "UNIQUE", "FULLTEXT":
		return p.parseCreateIndex()
	case "VIEW":
		return p.parseCreateView()
	case "TRIGGER":
		return p.parseCreateTrigger()
	}
	return nil, fmt.Errorf("expected TABLE, INDEX, VIEW, or TRIGGER after CREATE, got %q", p.cur.Value)
}

func (p *Parser) parseCreateTable() (Statement, error) {
	p.advance()

	ifNotExists := false
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "IF" {
		p.advance()
		if err := p.expectKeyword("NOT"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		ifNotExists = true
	}

	tableName, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}
	stmt := &CreateTableStmt{Table: strings.ToLower(tableName), IfNotExists: ifNotExists}
	wrappedLike := p.cur.Type == TokLParen && strings.EqualFold(p.tok.Peek().Value, "LIKE")
	if wrappedLike {
		p.advance()
	}
	if strings.EqualFold(p.cur.Value, "LIKE") {
		p.advance()
		if p.cur.Type != TokIdent {
			return nil, fmt.Errorf("expected source table after LIKE")
		}
		var err error
		stmt.Like, err = p.qualifiedName()
		if err != nil {
			return nil, err
		}
		if wrappedLike {
			if err := p.expect(TokRParen); err != nil {
				return nil, err
			}
		}
		if err := p.parseTableOptions(stmt); err != nil {
			return nil, err
		}
		return stmt, nil
	}
	if err := p.expect(TokLParen); err != nil {
		return nil, err
	}

	expectComma := false
	for {
		if p.cur.Type == TokRParen {
			p.advance()
			break
		}

		if expectComma {
			if p.cur.Type != TokComma {
				return nil, fmt.Errorf("expected comma in CREATE TABLE")
			}
			p.advance()
		}
		expectComma = true

		if p.cur.Type == TokRParen {
			p.advance()
			break
		}

		kw := strings.ToUpper(p.cur.Value)
		if strings.EqualFold(kw, "FULLTEXT") {
			p.advance()
			if p.showWord("INDEX") || p.showWord("KEY") {
				p.advance()
			}
			def, err := p.parseInlineIndex(false, "")
			if err != nil {
				return nil, err
			}
			def.Fulltext = true
			stmt.Indexes = append(stmt.Indexes, def)
			continue
		}
		if p.cur.Type == TokKeyword && (kw == "INDEX" || kw == "KEY") {
			p.advance()
			def, err := p.parseInlineIndex(false, "")
			if err != nil {
				return nil, err
			}
			stmt.Indexes = append(stmt.Indexes, def)
			continue
		}
		if p.cur.Type == TokKeyword && kw == "CONSTRAINT" {
			c, err := p.parseAlterConstraint()
			if err != nil {
				return nil, err
			}
			stmt.Constraints = append(stmt.Constraints, *c)
			switch c.Kind {
			case "PRIMARY":
				if len(stmt.PKColumns) > 0 {
					return nil, fmt.Errorf("multiple PRIMARY KEY declarations")
				}
				stmt.PKColumns = c.Columns
			case "UNIQUE":
				if !(&IndexInfo{PrefixLengths: c.PrefixLengths}).hasPrefixes() {
					stmt.TableUnique = append(stmt.TableUnique, c.Columns)
				}
			case "CHECK":
				stmt.TableCheck = append(stmt.TableCheck, c.Check)
			case "FOREIGN":
				stmt.ForeignKeys = append(stmt.ForeignKeys, ForeignKeyDef{Name: c.Name, Columns: c.Columns, RefTable: c.RefTable, RefColumns: c.RefColumns, OnDelete: c.OnDelete, OnUpdate: c.OnUpdate, Deferrable: c.Deferrable, InitiallyDeferred: c.InitiallyDeferred})
			}
			continue
		}
		if p.cur.Type == TokKeyword && kw == "PRIMARY" {
			if err := p.parseTableConstraint(stmt); err != nil {
				return nil, err
			}
			continue
		}
		if p.cur.Type == TokKeyword && kw == "UNIQUE" {
			if err := p.parseTableConstraint(stmt); err != nil {
				return nil, err
			}
			continue
		}
		if p.cur.Type == TokKeyword && kw == "CHECK" {
			if err := p.parseTableConstraint(stmt); err != nil {
				return nil, err
			}
			continue
		}
		if p.cur.Type == TokKeyword && kw == "FOREIGN" {
			if err := p.parseTableConstraint(stmt); err != nil {
				return nil, err
			}
			continue
		}

		col := ColumnDef{OriginalName: p.declaredColumnName()}
		col.Name = strings.ToLower(p.cur.Value)
		if err := p.expect(TokIdent); err != nil {
			return nil, err
		}
		if err := p.parseColumnDef(&col); err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, col)
	}

	if err := p.parseTableOptions(stmt); err != nil {
		return nil, err
	}

	inline := 0
	for _, col := range stmt.Columns {
		if col.PrimaryKey {
			inline++
		}
	}
	if inline > 1 || (inline > 0 && len(stmt.PKColumns) > 0) {
		return nil, fmt.Errorf("multiple PRIMARY KEY declarations")
	}
	return stmt, nil
}

func (p *Parser) parseColumnDef(col *ColumnDef, alteration ...bool) error {
	if err := p.parseColumnType(col); err != nil {
		return err
	}

	pending := ""
	nameConstraint := func(kind string) {
		if pending != "" {
			if col.ConstraintNames == nil {
				col.ConstraintNames = make(map[string]string)
			}
			col.ConstraintNames[kind] = pending
			pending = ""
		}
	}
	for p.cur.Type != TokComma && p.cur.Type != TokRParen && p.cur.Type != TokSemicolon && p.cur.Type != TokEOF {
		kw := strings.ToUpper(p.cur.Value)
		if kw == "CONSTRAINT" {
			if pending != "" {
				return fmt.Errorf("constraint name without a definition")
			}
			p.advance()
			var err error
			pending, err = p.alterName()
			if err != nil {
				return err
			}
			continue
		}
		if len(alteration) > 0 && alteration[0] && (kw == "FIRST" || kw == "AFTER") {
			return nil
		}

		if p.cur.Type == TokKeyword && kw == "PRIMARY" {
			p.advance()
			if err := p.expectKeyword("KEY"); err != nil {
				return err
			}
			if col.PrimaryKey {
				return fmt.Errorf("multiple PRIMARY KEY declarations")
			}
			col.PrimaryKey = true
			nameConstraint("PRIMARY")
			if p.cur.Type == TokKeyword {
				if strings.ToUpper(p.cur.Value) == "ASC" || strings.ToUpper(p.cur.Value) == "DESC" {
					p.advance()
				}
			}
			if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "AUTOINCREMENT" {
				col.AutoIncrement = true
				p.advance()
			}
			continue
		}

		if p.cur.Type == TokKeyword && kw == "NOT" {
			p.advance()
			if err := p.expectKeyword("NULL"); err != nil {
				return err
			}
			col.NotNull = true
			nameConstraint("NOT_NULL")
			if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ON" {
				if err := p.parseConflictClause(); err != nil {
					return err
				}
			}
			continue
		}

		if p.cur.Type == TokKeyword && kw == "DEFAULT" {
			p.advance()
			if p.cur.Type == TokLParen {
				p.advance()
				var err error
				col.Default, err = p.parseExpression()
				if err != nil {
					return err
				}
				if err := p.expect(TokRParen); err != nil {
					return err
				}
			} else {
				var err error
				col.Default, err = p.parseExpression()
				if err != nil {
					return err
				}
			}
			continue
		}

		if p.cur.Type == TokKeyword && kw == "CHECK" {
			p.advance()
			if err := p.expect(TokLParen); err != nil {
				return err
			}
			var err error
			col.Check, err = p.parseExpression()
			nameConstraint("CHECK")
			if err != nil {
				return err
			}
			if err := p.expect(TokRParen); err != nil {
				return err
			}
			continue
		}

		if p.cur.Type == TokKeyword && kw == "UNIQUE" {
			p.advance()
			col.Unique = true
			nameConstraint("UNIQUE")
			if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ON" {
				if err := p.parseConflictClause(); err != nil {
					return err
				}
			}
			continue
		}

		if p.cur.Type == TokKeyword && kw == "REFERENCES" {
			p.advance()
			nameConstraint("FOREIGN")
			refName, err := p.qualifiedName()
			if err != nil {
				return err
			}
			col.RefTable = refName
			if p.cur.Type == TokLParen {
				p.advance()
				for {
					col.RefColumns = append(col.RefColumns, strings.ToLower(p.cur.Value))
					if err := p.expect(TokIdent); err != nil {
						return err
					}
					if p.cur.Type != TokComma {
						break
					}
					p.advance()
				}
				if err := p.expect(TokRParen); err != nil {
					return err
				}
			}
			fk := ForeignKeyDef{}
			if err := p.parseReferenceActions(&fk); err != nil {
				return err
			}
			col.RefOnDelete, col.RefOnUpdate = fk.OnDelete, fk.OnUpdate
			col.RefDeferrable, col.RefInitiallyDeferred = fk.Deferrable, fk.InitiallyDeferred
			continue
		}

		if p.cur.Type == TokKeyword && kw == "COLLATE" {
			p.advance()
			name, err := p.parseExpressionCollation()
			if err != nil {
				return err
			}
			if col.ColType != ColText {
				return fmt.Errorf("text collation requires a TEXT column")
			}
			col.Binary = name == "BINARY"
			if name != "BINARY" && name != "DEFAULT" {
				col.Collation = Collation(name)
			}
			continue
		}

		if p.cur.Type == TokKeyword && kw == "BINARY" {
			if col.ColType != ColText {
				return fmt.Errorf("BINARY modifier requires a TEXT column")
			}
			col.Binary = true
			p.advance()
			continue
		}

		if kw == "AUTOINCREMENT" || kw == "AUTO_INCREMENT" {
			col.MySQLAutoIncrement = kw == "AUTO_INCREMENT"
			p.advance()
			col.AutoIncrement = true
			continue
		}

		if kw == "NULL" {
			col.NotNull = false
			p.advance()
			continue
		}

		if p.cur.Type == TokLParen {
			p.advance()
			p.parseExpression()
			p.expect(TokRParen)
			continue
		}

		return fmt.Errorf("unsupported column constraint: %s", p.cur.Value)
	}

	if pending != "" {
		return fmt.Errorf("constraint name without a supported definition")
	}
	return nil
}

func (p *Parser) parseStringLength() (int64, error) {
	if err := p.expect(TokLParen); err != nil {
		return 0, err
	}
	if p.cur.Type != TokInt {
		return 0, fmt.Errorf("expected positive VARCHAR/VARBINARY length")
	}
	length, err := strconv.ParseInt(p.cur.Value, 10, 64)
	if err != nil || length <= 0 {
		return 0, fmt.Errorf("invalid VARCHAR/VARBINARY length %q", p.cur.Value)
	}
	p.advance()
	if err := p.expect(TokRParen); err != nil {
		return 0, err
	}
	return length, nil
}

func (p *Parser) parseTableConstraint(stmt *CreateTableStmt) error {
	kw := strings.ToUpper(p.cur.Value)

	if kw == "PRIMARY" {
		p.advance()
		if err := p.expectKeyword("KEY"); err != nil {
			return err
		}
		if err := p.expect(TokLParen); err != nil {
			return err
		}
		var cols []string
		for {
			cols = append(cols, strings.ToLower(p.cur.Value))
			p.expect(TokIdent)
			if p.cur.Type == TokComma {
				p.advance()
			} else {
				break
			}
		}
		if err := p.expect(TokRParen); err != nil {
			return err
		}
		if len(stmt.PKColumns) > 0 {
			return fmt.Errorf("multiple PRIMARY KEY declarations")
		}
		stmt.PKColumns = cols
		return nil
	}

	if kw == "UNIQUE" {
		p.advance()
		if p.cur.Type != TokLParen {
			def, err := p.parseInlineIndex(true, "")
			if err != nil {
				return err
			}
			stmt.Indexes = append(stmt.Indexes, def)
			return nil
		}
		cols, prefixes, err := p.parseIndexColumnsDetailed()
		if err != nil {
			return err
		}
		if (&IndexInfo{PrefixLengths: prefixes}).hasPrefixes() {
			stmt.Indexes = append(stmt.Indexes, IndexDef{Columns: cols, PrefixLengths: prefixes, Unique: true})
		} else {
			stmt.TableUnique = append(stmt.TableUnique, cols)
		}
		return nil
	}

	if kw == "CHECK" {
		p.advance()
		if err := p.expect(TokLParen); err != nil {
			return err
		}
		expr, err := p.parseExpression()
		if err != nil {
			return err
		}
		if err := p.expect(TokRParen); err != nil {
			return err
		}
		stmt.TableCheck = append(stmt.TableCheck, expr)
		return nil
	}

	if kw == "FOREIGN" {
		p.advance()
		if err := p.expectKeyword("KEY"); err != nil {
			return err
		}
		if err := p.expect(TokLParen); err != nil {
			return err
		}
		var cols []string
		for {
			cols = append(cols, strings.ToLower(p.cur.Value))
			if p.cur.Type == TokIdent || p.cur.Type == TokKeyword {
				p.advance()
			}
			if p.cur.Type == TokComma {
				p.advance()
			} else {
				break
			}
		}
		if err := p.expect(TokRParen); err != nil {
			return err
		}
		if err := p.expectKeyword("REFERENCES"); err != nil {
			return err
		}
		refTable, err := p.qualifiedName()
		if err != nil {
			return err
		}
		var refCols []string
		if p.cur.Type == TokLParen {
			p.advance()
			for {
				refCols = append(refCols, strings.ToLower(p.cur.Value))
				if err := p.expect(TokIdent); err != nil {
					return err
				}
				if p.cur.Type != TokComma {
					break
				}
				p.advance()
			}
			if err := p.expect(TokRParen); err != nil {
				return err
			}
		}
		fk := ForeignKeyDef{Columns: cols, RefTable: refTable, RefColumns: refCols}
		if err := p.parseReferenceActions(&fk); err != nil {
			return err
		}
		stmt.ForeignKeys = append(stmt.ForeignKeys, fk)
		return nil
	}

	return fmt.Errorf("unknown table constraint: %s", kw)
}

func (p *Parser) parseConflictClause() error {
	p.advance()
	if err := p.expectKeyword("CONFLICT"); err != nil {
		return err
	}
	if !strings.EqualFold(p.cur.Value, "ABORT") {
		return fmt.Errorf("unsupported constraint conflict policy: %s", p.cur.Value)
	}
	p.advance()
	return nil
}

func (p *Parser) parseCreateIndex() (Statement, error) {
	fulltext := p.optionalAlterWord("FULLTEXT")
	unique := false
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "UNIQUE" {
		unique = true
		p.advance()
	}

	if err := p.expectKeyword("INDEX"); err != nil {
		return nil, err
	}

	ifNotExists := false
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "IF" {
		p.advance()
		if err := p.expectKeyword("NOT"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		ifNotExists = true
	}

	indexName, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}

	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}

	tableName, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}

	columns, prefixes, err := p.parseIndexColumnsDetailed()
	if err != nil {
		return nil, err
	}

	config, err := p.parseFullTextConfig()
	if err != nil {
		return nil, err
	}
	if config != nil && !fulltext {
		return nil, fmt.Errorf("full-text configuration requires a FULLTEXT index")
	}

	abortAfter, err := p.parsePublicationPolicy()
	if err != nil {
		return nil, err
	}
	return &CreateIndexStmt{Index: strings.ToLower(indexName), Table: strings.ToLower(tableName), Column: columns[0], Columns: columns, PrefixLengths: prefixes, Unique: unique, Fulltext: fulltext, FullTextConfig: config, IfNotExists: ifNotExists, PublicationAbortAfter: abortAfter}, nil
}

// parsePublicationPolicy accepts only quoted Go duration syntax, including an
// explicit zero for immediate cancellation. Absence preserves ordinary waits.
func (p *Parser) parsePublicationPolicy() (*time.Duration, error) {
	if !p.optionalAlterWord("KILL") {
		return nil, nil
	}
	if err := p.alterWords("TRANSACTIONS", "AFTER"); err != nil {
		return nil, err
	}
	if p.cur.Type != TokString {
		return nil, fmt.Errorf("KILL TRANSACTIONS AFTER requires a quoted duration")
	}
	duration, err := time.ParseDuration(p.cur.Value)
	if err != nil || duration < 0 {
		return nil, fmt.Errorf("KILL TRANSACTIONS AFTER requires a nonnegative duration, got %q", p.cur.Value)
	}
	p.advance()
	return &duration, nil
}

func (p *Parser) parseCreateView() (Statement, error) {
	p.advance()

	viewName, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}

	stmt := &CreateViewStmt{View: viewName}

	if p.cur.Type == TokLParen {
		p.advance()
		for {
			colName := strings.ToLower(p.cur.Value)
			if p.cur.Type == TokIdent || p.cur.Type == TokKeyword {
				p.advance()
			}
			stmt.Columns = append(stmt.Columns, colName)
			if p.cur.Type == TokComma {
				p.advance()
			} else {
				break
			}
		}
		if err := p.expect(TokRParen); err != nil {
			return nil, err
		}
	}

	if err := p.expectKeyword("AS"); err != nil {
		return nil, err
	}

	sel, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	selected := selectQuery(sel)
	stmt.Select = selected
	stmt.SQL = formatSelectSQL(stmt.Select)

	return stmt, nil
}

func (p *Parser) parseCreateTrigger() (Statement, error) {
	p.advance()
	if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
		return nil, fmt.Errorf("expected trigger name")
	}
	name, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}
	stmt := &CreateTriggerStmt{Name: name, Timing: "BEFORE"}
	if p.cur.Value == "INSTEAD" {
		p.advance()
		if err := p.expectKeyword("OF"); err != nil {
			return nil, err
		}
		stmt.InsteadOf = true
		stmt.Timing = "INSTEAD OF"
	} else if p.cur.Value == "BEFORE" || p.cur.Value == "AFTER" {
		stmt.Timing = p.cur.Value
		p.advance()
	}
	if p.cur.Value != "INSERT" && p.cur.Value != "UPDATE" && p.cur.Value != "DELETE" {
		return nil, fmt.Errorf("expected trigger event")
	}
	stmt.Event = p.cur.Value
	p.advance()
	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}
	if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
		return nil, fmt.Errorf("expected trigger target")
	}
	stmt.View, err = p.qualifiedName()
	if err != nil {
		return nil, err
	}
	if p.cur.Value == "FOR" {
		p.advance()
		if err := p.expectKeyword("EACH"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("ROW"); err != nil {
			return nil, err
		}
		stmt.ForEachRow = true
	}
	if p.cur.Value == "WHEN" {
		p.advance()
		var err error
		stmt.When, err = p.parseExpression()
		if err != nil {
			return nil, err
		}
	}
	if err := p.expectKeyword("BEGIN"); err != nil {
		return nil, err
	}
	for p.cur.Value != "END" {
		if p.cur.Type == TokEOF {
			return nil, fmt.Errorf("unterminated trigger body")
		}
		start := p.cur.Start
		body, err := p.parseStatement()
		if err != nil {
			return nil, err
		}
		if body != nil {
			stmt.Body = append(stmt.Body, body)
			text := strings.TrimSpace(p.tok.Input()[start:p.cur.Start])
			if p.tok.options.MySQLQuoting {
				// Persist canonical literals/identifiers; reopening and schema
				// rewrites use the default parser regardless of input mode.
				text, err = formatDMLStatement(body)
				if err != nil {
					return nil, err
				}
			}
			stmt.BodySQL = append(stmt.BodySQL, text)
		}
		if err := p.expect(TokSemicolon); err != nil {
			return nil, err
		}
	}
	p.advance()
	return stmt, nil
}

func (p *Parser) parseInsert() (Statement, error) {
	replace := p.cur.Value == "REPLACE"
	p.advance()
	ignore := !replace && strings.EqualFold(p.cur.Value, "IGNORE")
	if ignore {
		p.advance()
	}
	if err := p.expectKeyword("INTO"); err != nil {
		return nil, err
	}
	name, err := p.qualifiedName()
	if err != nil {
		return nil, err
	}
	stmt := &InsertStmt{Table: strings.ToLower(name), Replace: replace, Ignore: ignore}
	if p.cur.Type == TokLParen {
		p.advance()
		for {
			if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
				return nil, fmt.Errorf("expected INSERT column")
			}
			stmt.ColumnNames = append(stmt.ColumnNames, strings.ToLower(p.cur.Value))
			p.advance()
			if p.cur.Type != TokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(TokRParen); err != nil {
			return nil, err
		}
	}
	if p.cur.Value == "VALUES" {
		p.advance()
		first := true
		for {
			if err := p.expect(TokLParen); err != nil {
				return nil, err
			}
			var group []Expression
			for {
				expr, err := p.parseExpression()
				if err != nil {
					return nil, err
				}
				group = append(group, expr)
				if p.cur.Type != TokComma {
					break
				}
				p.advance()
			}
			if err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			if first {
				stmt.Values = group
				first = false
			} else {
				stmt.ValueGroups = append(stmt.ValueGroups, group)
			}
			if p.cur.Type != TokComma {
				break
			}
			p.advance()
		}
	} else if p.cur.Value == "SELECT" || p.cur.Value == "WITH" {
		selected, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		sel := selectQuery(selected)
		stmt.Select = sel
	} else if p.cur.Value == "DEFAULT" {
		p.advance()
		if err := p.expectKeyword("VALUES"); err != nil {
			return nil, err
		}
		stmt.DefaultValues = true
	} else {
		return nil, fmt.Errorf("expected VALUES, DEFAULT VALUES or SELECT")
	}
	if p.cur.Value == "ON" {
		if stmt.Replace {
			return nil, fmt.Errorf("REPLACE cannot have ON CONFLICT")
		}
		var conflict *OnConflictClause
		var err error
		p.advance() // ON
		if p.cur.Value == "DUPLICATE" {
			conflict, err = p.parseOnDuplicateKeyUpdate()
		} else {
			conflict, err = p.parseOnConflictAfterOn()
		}
		if err != nil {
			return nil, err
		}
		stmt.OnConflict = conflict
	}
	if p.cur.Value == "RETURNING" {
		p.advance()
		for {
			col, err := p.parseSelectColumn()
			if err != nil {
				return nil, err
			}
			stmt.Returning = append(stmt.Returning, col)
			if p.cur.Type != TokComma {
				break
			}
			p.advance()
		}
	}
	return stmt, nil
}

// parseOnDuplicateKeyUpdate accepts MySQL's all-unique-keys UPSERT form.
// VALUES(column) references the value from the attempted insert row.
func (p *Parser) parseOnDuplicateKeyUpdate() (*OnConflictClause, error) {
	if !strings.EqualFold(p.cur.Value, "DUPLICATE") {
		return nil, fmt.Errorf("expected DUPLICATE, got %q", p.cur.Value)
	}
	p.advance()
	if err := p.expectKeyword("KEY"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("UPDATE"); err != nil {
		return nil, err
	}
	c := &OnConflictClause{}
	for {
		if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
			return nil, fmt.Errorf("expected duplicate-key update column")
		}
		name := strings.ToLower(p.cur.Value)
		p.advance()
		if err := p.expect(TokEq); err != nil {
			return nil, err
		}
		e, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		e, err = rewriteInsertValues(e)
		if err != nil {
			return nil, err
		}
		c.Set = append(c.Set, UpdateSet{Column: name, Value: e})
		if p.cur.Type != TokComma {
			break
		}
		p.advance()
	}
	return c, nil
}

func (p *Parser) parseSelect() (Statement, error) {
	if p.cur.Value == "WITH" {
		query, err := p.parseWith()
		if err != nil {
			return nil, err
		}
		switch query.(type) {
		case *SelectStmt, *UnionStmt:
			return query, nil
		}
		return nil, fmt.Errorf("expected SELECT after WITH in query context")
	}
	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, err
	}

	stmt := &SelectStmt{Limit: -1, Offset: 0}

	quantifier := ""
	for p.cur.Type == TokKeyword && (p.cur.Value == "DISTINCT" || p.cur.Value == "ALL" || p.cur.Value == "SQL_CALC_FOUND_ROWS") {
		switch p.cur.Value {
		case "SQL_CALC_FOUND_ROWS":
			if stmt.CalcFoundRows {
				return nil, fmt.Errorf("duplicate SQL_CALC_FOUND_ROWS")
			}
			stmt.CalcFoundRows = true
		case "DISTINCT", "ALL":
			if quantifier != "" {
				return nil, fmt.Errorf("duplicate or conflicting SELECT quantifier")
			}
			quantifier = p.cur.Value
			stmt.Distinct = quantifier == "DISTINCT"
		}
		p.advance()
	}

	for {
		col, err := p.parseSelectColumn()
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, col)
		if p.cur.Type != TokComma {
			break
		}
		p.advance()
	}
	stmt.SelectAll = len(stmt.Columns) == 1 && stmt.Columns[0].Star && stmt.Columns[0].StarQualifier == ""

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "FROM" {
		p.advance()
		stmt.From, stmt.FromAlias, stmt.FromExpr = p.parseTableRef()
		if stmt.FromAlias == "" {
			stmt.FromAlias = stmt.From
		}
		for p.cur.Type == TokComma {
			p.advance()
			t, a, e := p.parseTableRef()
			if a == "" {
				a = t
			}
			jc := JoinClause{Type: "CROSS", Table: t, Alias: a}
			if sub, ok := e.(*SubqueryExpr); ok && sub != nil {
				jc.Subquery = sub.Stmt
			}
			stmt.Joins = append(stmt.Joins, jc)
		}
		for p.cur.Type == TokKeyword || strings.EqualFold(p.cur.Value, "STRAIGHT_JOIN") {
			kw := strings.ToUpper(p.cur.Value)
			if kw == "STRAIGHT_JOIN" {
				jc, err := p.parseJoinClause(kw)
				if err != nil {
					return nil, err
				}
				stmt.Joins = append(stmt.Joins, jc)
			} else if kw == "INNER" || kw == "LEFT" || kw == "RIGHT" || kw == "CROSS" || kw == "NATURAL" {
				jc, err := p.parseJoinClause(kw)
				if err != nil {
					return nil, err
				}
				stmt.Joins = append(stmt.Joins, jc)
			} else if kw == "JOIN" {
				jc, err := p.parseJoinClause("INNER")
				if err != nil {
					return nil, err
				}
				stmt.Joins = append(stmt.Joins, jc)
			} else {
				break
			}
		}
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "WHERE" {
		p.advance()
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Where = expr
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "GROUP" {
		p.advance()
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		for {
			expr, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			stmt.GroupBy = append(stmt.GroupBy, expr)
			if p.cur.Type == TokComma {
				p.advance()
			} else {
				break
			}
		}
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "HAVING" {
		p.advance()
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Having = expr
	}

	if err := p.parseWindowDefinitions(stmt); err != nil {
		return nil, err
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ORDER" {
		p.advance()
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		for {
			expr, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			desc := false
			if p.cur.Type == TokKeyword {
				if strings.ToUpper(p.cur.Value) == "DESC" {
					desc = true
					p.advance()
				} else if strings.ToUpper(p.cur.Value) == "ASC" {
					p.advance()
				}
			}
			nullsFirst := false
			nullsLast := false
			if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "NULLS" {
				p.advance()
				if p.cur.Type == TokKeyword {
					if strings.ToUpper(p.cur.Value) == "FIRST" {
						nullsFirst = true
						p.advance()
					} else if strings.ToUpper(p.cur.Value) == "LAST" {
						nullsLast = true
						p.advance()
					}
				}
			}
			stmt.OrderBy = append(stmt.OrderBy, OrderByClause{Expr: expr, Desc: desc, NullsFirst: nullsFirst, NullsLast: nullsLast})
			if p.cur.Type == TokComma {
				p.advance()
			} else {
				break
			}
		}
	}

	if err := p.parseLimit(&stmt.Limit, &stmt.Offset, &stmt.LimitParam, &stmt.OffsetParam); err != nil {
		return nil, err
	}
	if p.cur.Type == TokKeyword && (p.cur.Value == "FOR" || p.cur.Value == "LOCK") {
		lock := &SelectLock{}
		if p.cur.Value == "FOR" {
			p.advance()
			switch p.cur.Value {
			case "UPDATE":
				lock.Exclusive = true
			case "SHARE":
			default:
				return nil, fmt.Errorf("expected UPDATE or SHARE after FOR")
			}
			p.advance()
		} else {
			p.advance()
			for _, keyword := range []string{"IN", "SHARE", "MODE"} {
				if err := p.expectKeyword(keyword); err != nil {
					return nil, err
				}
			}
			lock.ShareMode = true
		}
		if p.cur.Type == TokKeyword && p.cur.Value == "NOWAIT" {
			lock.Wait = LockNoWait
			p.advance()
		} else if p.cur.Type == TokKeyword && p.cur.Value == "SKIP" {
			p.advance()
			if err := p.expectKeyword("LOCKED"); err != nil {
				return nil, err
			}
			lock.Wait = LockSkipLocked
		}
		stmt.Lock = lock
	}

	if p.cur.Type == TokKeyword {
		kw := strings.ToUpper(p.cur.Value)
		if kw == "UNION" || kw == "INTERSECT" || kw == "EXCEPT" {
			if stmt.Lock != nil {
				return nil, fmt.Errorf("locking clauses are not supported on compound SELECTs")
			}
			all := false
			p.advance()
			if kw == "UNION" && p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ALL" {
				all = true
				p.advance()
			}
			right, err := p.parseSelect()
			if err != nil {
				return nil, err
			}
			union := &UnionStmt{Left: stmt, Right: right, All: all, Op: kw, Limit: -1, CalcFoundRows: stmt.CalcFoundRows}
			stmt.CalcFoundRows = false
			switch tail := right.(type) {
			case *SelectStmt:
				if tail.Lock != nil {
					return nil, fmt.Errorf("locking clauses are not supported on compound SELECTs")
				}
				copy := *tail
				union.OrderBy = copy.OrderBy
				union.Limit = copy.Limit
				union.Offset = copy.Offset
				union.LimitParam, union.OffsetParam = copy.LimitParam, copy.OffsetParam
				copy.OrderBy = nil
				copy.Limit = -1
				copy.Offset = 0
				copy.LimitParam, copy.OffsetParam = 0, 0
				union.Right = &copy
			case *UnionStmt:
				copy := *tail
				union.OrderBy = copy.OrderBy
				union.Limit = copy.Limit
				union.Offset = copy.Offset
				union.LimitParam, union.OffsetParam = copy.LimitParam, copy.OffsetParam
				copy.OrderBy = nil
				copy.Limit = -1
				copy.Offset = 0
				copy.LimitParam, copy.OffsetParam = 0, 0
				union.Right = &copy
			}
			return union, nil
		}
	}

	return stmt, nil
}

func (p *Parser) parseSelectColumn() (SelectColumn, error) {
	if column, ok, err := p.parseQualifiedStar(); ok || err != nil {
		return column, err
	}
	if p.cur.Type == TokStar {
		p.advance()
		return SelectColumn{Star: true}, nil
	}

	expr, err := p.parseExpression()
	if err != nil {
		return SelectColumn{}, err
	}

	sc := SelectColumn{Expr: expr}
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "AS" {
		p.advance()
		sc.Alias = p.cur.Value
		p.advance()
	} else if p.cur.Type == TokIdent || p.tok.options.MySQLQuoting && p.cur.Type == TokString {
		sc.Alias = p.cur.Value
		p.advance()
	}
	return sc, nil
}

func (p *Parser) parseDelete() (Statement, error) {
	p.advance()
	stmt := &DeleteStmt{Limit: -1}
	if err := p.parseMySQLDeleteTables(stmt); err != nil {
		return nil, err
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "WHERE" {
		p.advance()
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Where = expr
	}

	if err := p.parseLimit(&stmt.Limit, &stmt.Offset, &stmt.LimitParam, &stmt.OffsetParam); err != nil {
		return nil, err
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "RETURNING" {
		p.advance()
		for {
			col, err := p.parseSelectColumn()
			if err != nil {
				return nil, err
			}
			stmt.Returning = append(stmt.Returning, col)
			if p.cur.Type == TokComma {
				p.advance()
			} else {
				break
			}
		}
	}

	return stmt, nil
}

func (p *Parser) parseUpdate() (Statement, error) {
	p.advance()

	stmt := &UpdateStmt{Limit: -1}
	from, err := p.parseMySQLMutationTables()
	if err != nil {
		return nil, err
	}
	stmt.Table, stmt.Alias, stmt.Joins = from.From, from.FromAlias, from.Joins

	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}

	for {
		set := UpdateSet{}
		set.Column = strings.ToLower(p.cur.Value)
		if err := p.expect(TokIdent); err != nil {
			return nil, err
		}
		if p.cur.Type == TokDot {
			p.advance()
			if p.cur.Type != TokIdent {
				return nil, fmt.Errorf("expected column name after qualifier")
			}
			set.Column += "." + strings.ToLower(p.cur.Value)
			p.advance()
		}
		if err := p.expect(TokEq); err != nil {
			return nil, err
		}
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		set.Value = expr
		stmt.Set = append(stmt.Set, set)

		if p.cur.Type == TokComma {
			p.advance()
		} else {
			break
		}
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "WHERE" {
		p.advance()
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Where = expr
	}

	if err := p.parseLimit(&stmt.Limit, &stmt.Offset, &stmt.LimitParam, &stmt.OffsetParam); err != nil {
		return nil, err
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "RETURNING" {
		p.advance()
		for {
			col, err := p.parseSelectColumn()
			if err != nil {
				return nil, err
			}
			stmt.Returning = append(stmt.Returning, col)
			if p.cur.Type == TokComma {
				p.advance()
			} else {
				break
			}
		}
	}

	return stmt, nil
}

func (p *Parser) parseDrop() (Statement, error) {
	p.advance()
	if p.showWord("SCHEMA") || p.showWord("DATABASE") {
		return p.parseNamespaceDrop()
	}
	if p.cur.Value == "TRIGGER" {
		p.advance()
		if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
			return nil, fmt.Errorf("expected trigger name")
		}
		name, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		return &DropTriggerStmt{Name: name}, nil
	}

	kw := strings.ToUpper(p.cur.Value)
	temporary := false
	if kw == "TEMPORARY" {
		temporary = true
		p.advance()
		kw = strings.ToUpper(p.cur.Value)
		if kw != "TABLE" {
			return nil, fmt.Errorf("expected TABLE after DROP TEMPORARY")
		}
	}
	if kw == "TABLE" {
		p.advance()
		ifExists := false
		if strings.EqualFold(p.cur.Value, "IF") {
			p.advance()
			if err := p.expectKeyword("EXISTS"); err != nil {
				return nil, err
			}
			ifExists = true
		}
		tableName := p.cur.Value
		if err := p.expect(TokIdent); err != nil {
			return nil, err
		}
		return &DropTableStmt{Table: strings.ToLower(tableName), Temporary: temporary, IfExists: ifExists}, nil
	}
	if kw == "VIEW" {
		p.advance()
		viewName, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		return &DropViewStmt{View: strings.ToLower(viewName)}, nil
	}
	if kw == "INDEX" {
		p.advance()
		idxName, err := p.qualifiedName()
		if err != nil {
			return nil, err
		}
		table := ""
		if strings.EqualFold(p.cur.Value, "ON") {
			p.advance()
			if p.cur.Type != TokIdent {
				return nil, fmt.Errorf("expected table after DROP INDEX ON")
			}
			table, err = p.qualifiedName()
			if err != nil {
				return nil, err
			}
		}
		abortAfter, err := p.parsePublicationPolicy()
		if err != nil {
			return nil, err
		}
		return &DropIndexStmt{Index: strings.ToLower(idxName), Table: table, PublicationAbortAfter: abortAfter}, nil
	}
	return nil, fmt.Errorf("expected TABLE, VIEW, or INDEX after DROP, got %q", p.cur.Value)
}

func (p *Parser) parseExpression() (Expression, error) {
	if err := p.enterDepth(); err != nil {
		return nil, err
	}
	defer p.leaveDepth()
	left, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.cur.Type == TokAssign {
		name, ok := sessionVariableName(left)
		if !ok {
			return nil, fmt.Errorf(":= requires a user variable")
		}
		p.advance()
		value, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		return variableExpression(name, value), nil
	}
	return left, nil
}

func (p *Parser) parseOr() (Expression, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "OR" {
		p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: "OR", Right: right}
	}

	return left, nil
}

func (p *Parser) parseAnd() (Expression, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "AND" {
		p.advance()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: "AND", Right: right}
	}

	return left, nil
}

func (p *Parser) parseNot() (Expression, error) {
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "NOT" {
		if err := p.enterDepth(); err != nil {
			return nil, err
		}
		defer p.leaveDepth()
		peek := p.tok.Peek()
		if peek.Type == TokKeyword && strings.ToUpper(peek.Value) == "EXISTS" {
			p.advance()
			p.advance()
			sub, err := p.parseSubqueryParens()
			if err != nil {
				return nil, err
			}
			return &ExistsExpr{Stmt: sub, Not: true}, nil
		}
		p.advance()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "NOT", Right: right}, nil
	}
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "EXISTS" {
		p.advance()
		sub, err := p.parseSubqueryParens()
		if err != nil {
			return nil, err
		}
		return &ExistsExpr{Stmt: sub, Not: false}, nil
	}
	return p.parseComparison()
}

func (p *Parser) parseComparison() (Expression, error) {
	left, err := p.parseBitwise()
	if err != nil {
		return nil, err
	}

	if p.showWord("OPERATOR") {
		op, e := p.parsePostgresQualifiedOperator()
		if e != nil {
			return nil, e
		}
		right, e := p.parseBitwise()
		if e != nil {
			return nil, e
		}
		if strings.Contains(op, "~") {
			return postgresRegexExpression(left, right, op), nil
		}
		if op == "!=" {
			op = "<>"
		}
		return &BinaryExpr{Left: left, Op: op, Right: right}, nil
	}
	if p.cur.Type == TokTilde || p.cur.Type == TokRegex {
		op := p.cur.Value
		p.advance()
		if op == "~" && p.cur.Type == TokStar {
			op += "*"
			p.advance()
		}
		right, e := p.parseBitwise()
		if e != nil {
			return nil, e
		}
		return postgresRegexExpression(left, right, op), nil
	}
	ops := map[TokenType]string{TokEq: "=", TokLt: "<", TokGt: ">", TokLe: "<=", TokGe: ">=", TokNe: "<>"}
	if op, ok := ops[p.cur.Type]; ok {
		p.advance()
		if p.cur.Type == TokLParen && p.tok.Peek().Type == TokKeyword &&
			(strings.ToUpper(p.tok.Peek().Value) == "SELECT" || strings.ToUpper(p.tok.Peek().Value) == "WITH") {
			sub, err := p.parseSubqueryParens()
			if err != nil {
				return nil, err
			}
			return &BinaryExpr{Left: left, Op: op, Right: &SubqueryExpr{Stmt: sub}}, nil
		}
		right, err := p.parseBitwise()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Left: left, Op: op, Right: right}, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "IS" {
		p.advance()
		not := false
		if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "NOT" {
			not = true
			p.advance()
		}
		if p.showWord("DISTINCT") {
			p.advance()
			if err := p.expectKeyword("FROM"); err != nil {
				return nil, err
			}
			not = !not
		}
		right, err := p.parseBitwise()
		if err != nil {
			return nil, err
		}
		op := "IS"
		if not {
			op = "IS NOT"
		}
		return &BinaryExpr{Left: left, Op: op, Right: right}, nil

	}

	if p.cur.Type == TokKeyword && (strings.ToUpper(p.cur.Value) == "LIKE" || strings.ToUpper(p.cur.Value) == "ILIKE") {
		ilike := p.showWord("ILIKE")
		p.advance()
		right, err := p.parseBitwise()
		if err != nil {
			return nil, err
		}
		op := "LIKE"
		if ilike {
			op = "ILIKE"
		}
		be := &BinaryExpr{Left: left, Op: op, Right: right}
		if p.tok.options.MySQLQuoting {
			be.Escape = '\\'
		}
		if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ESCAPE" {
			p.advance()
			if p.cur.Type != TokString || len(p.cur.Value) != 1 {
				return nil, fmt.Errorf("ESCAPE requires a one-byte string")
			}
			be.Escape = p.cur.Value[0]
			p.advance()
		}
		return be, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "GLOB" {
		p.advance()
		right, err := p.parseBitwise()
		if err != nil {
			return nil, err
		}
		be := &BinaryExpr{Left: left, Op: "GLOB", Right: right}
		if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ESCAPE" {
			p.advance()
			if p.cur.Type != TokString || len(p.cur.Value) != 1 {
				return nil, fmt.Errorf("ESCAPE requires a one-byte string")
			}
			be.Escape = p.cur.Value[0]
			p.advance()
		}
		return be, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "REGEXP" {
		p.advance()
		right, err := p.parseBitwise()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Left: left, Op: "REGEXP", Right: right}, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "NOT" {
		peek := p.tok.Peek()
		if peek.Type == TokKeyword && (strings.ToUpper(peek.Value) == "LIKE" || strings.ToUpper(peek.Value) == "ILIKE") {
			p.advance()
			p.advance()
			right, err := p.parseBitwise()
			if err != nil {
				return nil, err
			}
			op := "NOT LIKE"
			if strings.EqualFold(peek.Value, "ILIKE") {
				op = "NOT ILIKE"
			}
			be := &BinaryExpr{Left: left, Op: op, Right: right}
			if p.tok.options.MySQLQuoting {
				be.Escape = '\\'
			}
			if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ESCAPE" {
				p.advance()
				if p.cur.Type != TokString || len(p.cur.Value) != 1 {
					return nil, fmt.Errorf("ESCAPE requires a one-byte string")
				}
				be.Escape = p.cur.Value[0]
				p.advance()
			}
			return be, nil
		}
		if peek.Type == TokKeyword && strings.ToUpper(peek.Value) == "GLOB" {
			p.advance()
			p.advance()
			right, err := p.parseBitwise()
			if err != nil {
				return nil, err
			}
			be := &BinaryExpr{Left: left, Op: "NOT GLOB", Right: right}
			if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ESCAPE" {
				p.advance()
				if p.cur.Type != TokString || len(p.cur.Value) != 1 {
					return nil, fmt.Errorf("ESCAPE requires a one-byte string")
				}
				be.Escape = p.cur.Value[0]
				p.advance()
			}
			return be, nil
		}
		if peek.Type == TokKeyword && strings.ToUpper(peek.Value) == "REGEXP" {
			p.advance()
			p.advance()
			right, err := p.parseBitwise()
			if err != nil {
				return nil, err
			}
			return &BinaryExpr{Left: left, Op: "NOT REGEXP", Right: right}, nil
		}
		if peek.Type == TokKeyword && strings.ToUpper(peek.Value) == "IN" {
			p.advance()
			p.advance()
			if err := p.expect(TokLParen); err != nil {
				return nil, err
			}
			if p.cur.Type == TokKeyword && (strings.ToUpper(p.cur.Value) == "SELECT" || strings.ToUpper(p.cur.Value) == "WITH") {
				sub, err := p.parseSelect()
				if err != nil {
					return nil, err
				}
				if err := p.expect(TokRParen); err != nil {
					return nil, err
				}
				selected := selectQuery(sub)
				return &BinaryExpr{Left: left, Op: "NOT IN", Right: &SubqueryExpr{Stmt: selected}}, nil
			}
			var list []Expression
			for p.cur.Type != TokRParen && p.cur.Type != TokEOF {
				expr, err := p.parseExpression()
				if err != nil {
					return nil, err
				}
				list = append(list, expr)
				if p.cur.Type == TokComma {
					p.advance()
				}
			}
			if err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			return &InListExpr{Expr: left, List: list, Not: true}, nil
		}
		if peek.Type == TokKeyword && strings.ToUpper(peek.Value) == "BETWEEN" {
			p.advance()
			p.advance()
			low, err := p.parseBitwise()
			if err != nil {
				return nil, err
			}
			if err := p.expectKeyword("AND"); err != nil {
				return nil, err
			}
			high, err := p.parseBitwise()
			if err != nil {
				return nil, err
			}
			return &BetweenExpr{Expr: left, Low: low, High: high, Not: true}, nil
		}
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "IN" {
		p.advance()
		if err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		if p.cur.Type == TokKeyword && (strings.ToUpper(p.cur.Value) == "SELECT" || strings.ToUpper(p.cur.Value) == "WITH") {
			sub, err := p.parseSelect()
			if err != nil {
				return nil, err
			}
			if err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			selected := selectQuery(sub)
			return &BinaryExpr{Left: left, Op: "IN", Right: &SubqueryExpr{Stmt: selected}}, nil
		}
		var list []Expression
		for p.cur.Type != TokRParen && p.cur.Type != TokEOF {
			expr, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			list = append(list, expr)
			if p.cur.Type == TokComma {
				p.advance()
			}
		}
		if err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return &InListExpr{Expr: left, List: list, Not: false}, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "BETWEEN" {
		p.advance()
		low, err := p.parseBitwise()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("AND"); err != nil {
			return nil, err
		}
		high, err := p.parseBitwise()
		if err != nil {
			return nil, err
		}
		return &BetweenExpr{Expr: left, Low: low, High: high, Not: false}, nil
	}

	return left, nil
}

func (p *Parser) parseBitwise() (Expression, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokBitOr || p.cur.Type == TokAmp || p.cur.Type == TokLShift || p.cur.Type == TokRShift {
		op := p.cur.Value
		p.advance()
		right, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: op, Right: right}
	}

	return left, nil
}

func (p *Parser) parseAdditive() (Expression, error) {
	left, err := p.parseConcat()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokPlus || p.cur.Type == TokMinus {
		op := p.cur.Value
		p.advance()
		right, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: op, Right: right}
	}

	return left, nil
}

func (p *Parser) parseConcat() (Expression, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokConcat {
		p.advance()
		right, err := p.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: "||", Right: right}
	}

	return left, nil
}

func (p *Parser) parseMultiplicative() (Expression, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokStar || p.cur.Type == TokSlash || p.cur.Type == TokPercent {
		op := p.cur.Value
		p.advance()
		if op == "-" && p.cur.Type == TokInt && p.cur.Value == "9223372036854775808" {
			p.advance()
			return &LiteralExpr{Value: NewIntValue(-9223372036854775808)}, nil
		}
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Op: op, Right: right}
	}

	return left, nil
}

func (p *Parser) parseUnary() (Expression, error) {
	if p.cur.Type == TokKeyword && strings.EqualFold(p.cur.Value, "BINARY") {
		if err := p.enterDepth(); err != nil {
			return nil, err
		}
		defer p.leaveDepth()
		p.advance()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "BINARY", Right: right}, nil
	}
	if p.cur.Type == TokMinus || p.cur.Type == TokPlus || p.cur.Type == TokTilde {
		if err := p.enterDepth(); err != nil {
			return nil, err
		}
		defer p.leaveDepth()
		op := p.cur.Value
		p.advance()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: op, Right: right}, nil
	}

	expr, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for p.cur.Type == TokTypeCast {
		p.advance()
		name, err := p.parsePostgresCastType()
		if err != nil {
			return nil, err
		}
		expr = &FuncCallExpr{Name: "CAST", Args: []Expression{expr, &LiteralExpr{Value: NewTextValue(name)}}}
	}
	for p.cur.Type == TokJSONArrow || p.cur.Type == TokJSONArrowText || p.cur.Type == TokJSONPath || p.cur.Type == TokJSONPathText {
		operator := p.cur.Type
		p.advance()
		var signs []string
		for p.cur.Type == TokMinus || p.cur.Type == TokPlus || p.cur.Type == TokTilde {
			signs = append(signs, p.cur.Value)
			p.advance()
		}
		right, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		for i := len(signs) - 1; i >= 0; i-- {
			right = &UnaryExpr{Op: signs[i], Right: right}
		}
		name := "__JSON_GET"
		switch operator {
		case TokJSONArrowText:
			name = "__JSON_GET_TEXT"
		case TokJSONPath:
			name = "__JSON_PATH"
		case TokJSONPathText:
			name = "__JSON_PATH_TEXT"
		}
		expr = &FuncCallExpr{Name: name, Args: []Expression{expr, right}}
	}
	for p.cur.Type == TokKeyword && strings.EqualFold(p.cur.Value, "COLLATE") {
		p.advance()
		name, err := p.parseExpressionCollation()
		if err != nil {
			return nil, err
		}
		if name == "BINARY" {
			expr = &UnaryExpr{Op: "BINARY", Right: expr}
		} else {
			expr = &UnaryExpr{Op: "COLLATE:" + name, Right: expr}
		}
	}
	return expr, nil
}

func (p *Parser) parsePrimary() (Expression, error) {
	if p.cur.Type == TokInvalid && p.cur.Value == "@" {
		return p.parseSessionVariable()
	}

	if e, handled, err := p.parsePostgresPrimary(); handled {
		return e, err
	}
	if p.showWord("MATCH") && p.tok.Peek().Type == TokLParen {
		return p.parseFulltextMatch()
	}
	if expr, handled, err := p.parseMySQLPrimary(); handled {
		return expr, err
	}
	// ROWS is also a window-frame keyword; in table-status predicates it
	// names the output column without requiring identifier quoting.
	if p.showStatusFilter && p.showWord("ROWS") {
		p.advance()
		return &ColumnRefExpr{Name: "rows"}, nil
	}
	if p.cur.Type == TokParameter {
		if !p.parameters {
			return nil, fmt.Errorf("parameters require Prepare")
		}
		e := &ParameterExpr{Index: p.parameterCount}
		p.parameterCount++
		p.advance()
		return e, nil
	}
	if p.cur.Type == TokLParen {
		if p.tok.Peek().Type == TokKeyword && (strings.ToUpper(p.tok.Peek().Value) == "SELECT" || strings.ToUpper(p.tok.Peek().Value) == "WITH") {
			sub, err := p.parseSubqueryParens()
			if err != nil {
				return nil, err
			}
			return &SubqueryExpr{Stmt: sub}, nil
		}
		p.advance()
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return expr, nil
	}

	if p.cur.Type == TokString {
		val := p.cur.Value
		p.advance()
		if p.tok.options.MySQLQuoting && p.cur.Type == TokString {
			var text strings.Builder
			text.WriteString(val)
			for p.cur.Type == TokString {
				text.WriteString(p.cur.Value)
				p.advance()
			}
			val = text.String()
		}
		return &LiteralExpr{Value: NewTextValue(val)}, nil
	}

	if p.cur.Type == TokBlob {
		hexStr := p.cur.Value
		blob, err := hex.DecodeString(hexStr)
		if err != nil {
			return nil, fmt.Errorf("invalid blob literal: %w", err)
		}
		p.advance()
		value := NewBlobValue(blob)
		value.HexLiteral = true
		return &LiteralExpr{Value: value}, nil
	}

	if p.cur.Type == TokInt {
		text := p.cur.Value
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			if n, parseErr := strconv.ParseUint(text, 10, 64); parseErr == nil {
				p.advance()
				return &LiteralExpr{Value: NewUnsignedValue(n)}, nil
			}
			value, parseErr := NewDecimalValue(text)
			if parseErr == nil {
				p.advance()
				return &LiteralExpr{Value: value}, nil
			}
			f, err := strconv.ParseFloat(text, 64)
			if err != nil {
				return nil, err
			}
			p.advance()
			return &LiteralExpr{Value: NewRealValue(f)}, nil
		}
		p.advance()
		return &LiteralExpr{Value: NewIntValue(n)}, nil
	}

	if p.cur.Type == TokFloat {
		raw := p.cur.Value
		f, err := strconv.ParseFloat(p.cur.Value, 64)
		if err != nil {
			return nil, err
		}
		p.advance()
		value := NewRealValue(f)
		if !strings.ContainsAny(raw, "eE") {
			value.NumericText = raw
		}
		return &LiteralExpr{Value: value}, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "CASE" {
		return p.parseCase()
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "CAST" {
		p.advance()
		if err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("AS"); err != nil {
			return nil, err
		}
		typeName, err := p.parsePostgresCastType()
		if err != nil {
			return nil, err
		}
		if err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return &FuncCallExpr{Name: "CAST", Args: []Expression{expr, &LiteralExpr{Value: NewTextValue(typeName)}}}, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "NULL" {
		p.advance()
		return &LiteralExpr{Value: NewNullValue()}, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "TRUE" {
		p.advance()
		return &LiteralExpr{Value: Value{Type: ColInteger, Int: 1, SemanticType: TypeBoolean}}, nil
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "FALSE" {
		p.advance()
		return &LiteralExpr{Value: Value{Type: ColInteger, Int: 0, SemanticType: TypeBoolean}}, nil
	}

	if p.cur.Type == TokIdent {
		name := strings.ToLower(p.cur.Value)
		p.advance()

		if p.cur.Type == TokLParen {
			return p.parseFunctionCall(name)
		}

		parts := 1
		for p.cur.Type == TokDot {
			p.advance()
			if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
				return nil, fmt.Errorf("expected column name after qualifier")
			}
			name += "." + strings.ToLower(p.cur.Value)
			p.advance()
			parts++
			if parts > 3 {
				return nil, fmt.Errorf("too many column qualifiers")
			}
		}
		if parts == 2 && strings.HasPrefix(name, "pg_catalog.") && p.cur.Type == TokLParen {
			return p.parseFunctionCall(strings.TrimPrefix(name, "pg_catalog."))
		}
		if parts > 1 {
			return &ColumnRefExpr{Name: name}, nil
		}

		return &ColumnRefExpr{Name: name}, nil
	}

	if p.cur.Type == TokKeyword {
		name := p.cur.Value
		if p.tok.Peek().Type == TokLParen {
			p.advance()
			return p.parseFunctionCall(name)
		}
	}

	if p.cur.Type == TokStar {
		p.advance()
		return &ColumnRefExpr{Name: "*"}, nil
	}

	return nil, fmt.Errorf("unexpected token in expression: %q", p.cur.Value)
}

func (p *Parser) parseCase() (Expression, error) {
	p.advance()

	caseExpr := &CaseExpr{}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "WHEN" {
	} else {
		var err error
		caseExpr.Expr, err = p.parseExpression()
		if err != nil {
			return nil, err
		}
	}

	for p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "WHEN" {
		p.advance()
		when := CaseWhen{}
		var err error
		if caseExpr.Expr != nil {
			when.Cond, err = p.parseExpression()
		} else {
			when.Cond, err = p.parseExpression()
		}
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("THEN"); err != nil {
			return nil, err
		}
		when.Then, err = p.parseExpression()
		if err != nil {
			return nil, err
		}
		caseExpr.Whens = append(caseExpr.Whens, when)
	}

	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ELSE" {
		p.advance()
		var err error
		caseExpr.ElseExpr, err = p.parseExpression()
		if err != nil {
			return nil, err
		}
	}

	if err := p.expectKeyword("END"); err != nil {
		return nil, err
	}

	return caseExpr, nil
}

func (p *Parser) parseTableRef() (string, string, Expression) {
	t, a, e, err := p.parseMySQLTableRef()
	if err != nil && p.tableRefError == nil {
		p.tableRefError = err
	}
	return t, a, e
}

var reservedWords = map[string]bool{
	"ON": true, "WHERE": true, "JOIN": true, "GROUP": true, "HAVING": true, "WINDOW": true,
	"ORDER": true, "LIMIT": true, "OFFSET": true, "INNER": true, "LEFT": true,
	"RIGHT": true, "CROSS": true, "NATURAL": true, "FULL": true, "OUTER": true,
	"UNION": true, "EXCEPT": true, "INTERSECT": true, "SET": true, "VALUES": true,
	"INTO": true, "FROM": true, "END": true, "ELSE": true, "THEN": true, "WHEN": true,
	"RETURNING": true, "USING": true, "AS": true,
	"STRAIGHT_JOIN": true, "FORCE": true, "IGNORE": true, "USE": true,
	"FOR": true, "LOCK": true, "NOWAIT": true, "SKIP": true, "LOCKED": true,
}

func isReservedWord(s string) bool {
	return reservedWords[strings.ToUpper(s)]
}

func (p *Parser) parseJoinClause(kw string) (JoinClause, error) {
	jc := JoinClause{Type: kw}
	natural := false
	if p.cur.Value == "NATURAL" {
		natural = true
		p.advance()
		kw = "INNER"
		if p.cur.Value == "LEFT" || p.cur.Value == "RIGHT" || p.cur.Value == "INNER" || p.cur.Value == "CROSS" {
			kw = p.cur.Value
			p.advance()
		}
	}
	if strings.EqualFold(p.cur.Value, "STRAIGHT_JOIN") {
		p.advance()
		kw = "INNER"
	} else {
		if p.cur.Value != "JOIN" {
			p.advance()
			if p.cur.Value == "OUTER" {
				p.advance()
			}
		}
		if err := p.expectKeyword("JOIN"); err != nil {
			return jc, err
		}
	}
	jc.Type = kw
	if natural {
		jc.Type = "NATURAL"
	}
	var expr Expression
	jc.Table, jc.Alias, expr = p.parseTableRef()
	if jc.Table == "" && expr == nil {
		return jc, fmt.Errorf("expected join table")
	}
	if sub, ok := expr.(*SubqueryExpr); ok {
		jc.Subquery = sub.Stmt
	}
	if p.cur.Value == "ON" {
		p.advance()
		var err error
		jc.On, err = p.parseExpression()
		if err != nil {
			return jc, err
		}
	} else if p.cur.Value == "USING" {
		p.advance()
		if err := p.expect(TokLParen); err != nil {
			return jc, err
		}
		for {
			if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
				return jc, fmt.Errorf("expected USING column")
			}
			jc.Using = append(jc.Using, strings.ToLower(p.cur.Value))
			p.advance()
			if p.cur.Type != TokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(TokRParen); err != nil {
			return jc, err
		}
	}
	return jc, nil
}

func (p *Parser) parseSubquery() (*SelectStmt, error) {
	if err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	stmt, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	return selectQuery(stmt), nil
}

func (p *Parser) parseSubqueryParens() (*SelectStmt, error) {
	sub, err := p.parseSubquery()
	if err != nil {
		return nil, err
	}
	if err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return sub, nil
}

func (p *Parser) parseAlterTable() (Statement, error) { return p.parseAlter() }

func (p *Parser) parseExplain() (Statement, error) {
	p.advance()
	analyze := false
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "ANALYZE" {
		analyze = true
		p.advance()
	}
	inner, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	return &ExplainStmt{Stmt: inner, Analyze: analyze}, nil
}

func (p *Parser) parsePragma() (Statement, error) {
	p.advance()
	var name string
	if p.cur.Type == TokIdent {
		name = strings.ToLower(p.cur.Value)
		p.advance()
	} else if p.cur.Type == TokKeyword {
		name = strings.ToLower(p.cur.Value)
		p.advance()
	} else {
		return nil, fmt.Errorf("expected pragma name, got %q", p.cur.Value)
	}

	stmt := &PragmaStmt{Name: name}

	if p.cur.Type == TokLParen {
		p.advance()
		for p.cur.Type != TokRParen && p.cur.Type != TokEOF {
			arg, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			stmt.Args = append(stmt.Args, arg)
			if p.cur.Type == TokComma {
				p.advance()
			}
		}
		if err := p.expect(TokRParen); err != nil {
			return nil, err
		}
	} else if p.cur.Type == TokEq {
		p.advance()
		val, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Value = val
	}

	return stmt, nil
}

func (p *Parser) parseAnalyze() (Statement, error) {
	p.advance()
	stmt := &AnalyzeStmt{}
	if p.cur.Type == TokIdent || p.cur.Type == TokKeyword {
		stmt.Table = strings.ToLower(p.cur.Value)
		p.advance()
	}

	return stmt, nil
}
func (p *Parser) parseBegin() (Statement, error) {
	start := strings.EqualFold(p.cur.Value, "START")
	p.advance()
	if p.showWord("TRANSACTION") || p.showWord("WORK") && !start {
		p.advance()
	} else if start {
		return nil, fmt.Errorf("START requires TRANSACTION")
	}
	stmt := &BeginStmt{}
	for p.cur.Type != TokEOF && p.cur.Type != TokSemicolon {
		switch {
		case p.optionalAlterWord("ISOLATION"):
			if stmt.Isolation != "" || !p.optionalAlterWord("LEVEL") {
				return nil, fmt.Errorf("expected one ISOLATION LEVEL")
			}
			level, err := p.parseIsolationLevel()
			if err != nil {
				return nil, err
			}
			stmt.Isolation = level
		case p.optionalAlterWord("WITH"):
			if stmt.ConsistentSnapshot || !p.optionalAlterWord("CONSISTENT") || !p.optionalAlterWord("SNAPSHOT") {
				return nil, fmt.Errorf("expected WITH CONSISTENT SNAPSHOT")
			}
			stmt.ConsistentSnapshot = true
		case p.optionalAlterWord("READ"):
			if !p.optionalAlterWord("WRITE") {
				return nil, fmt.Errorf("expected READ WRITE")
			}
		default:
			return nil, fmt.Errorf("unsupported transaction characteristic %q", p.cur.Value)
		}
		if p.cur.Type == TokComma {
			p.advance()
		}
	}
	return stmt, nil
}

func (p *Parser) parseCommit() (Statement, error) {
	p.advance()
	if p.cur.Type == TokKeyword && strings.EqualFold(p.cur.Value, "TRANSACTION") {
		p.advance()
	}
	statement := &CommitStmt{}
	if (p.cur.Type == TokKeyword || (p.cur.Type == TokIdent && p.cur.Start < len(p.tok.input) && p.tok.input[p.cur.Start] != '"' && p.tok.input[p.cur.Start] != '`' && p.tok.input[p.cur.Start] != '[')) && (strings.EqualFold(p.cur.Value, "ASYNC") || strings.EqualFold(p.cur.Value, "DURABLE")) {
		statement.Durability = strings.ToLower(p.cur.Value)
		p.advance()
	}
	return statement, nil
}

func (p *Parser) parseRollback() (Statement, error) {
	p.advance()
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "TRANSACTION" {
		p.advance()
		return &RollbackStmt{}, nil
	}
	if p.cur.Type == TokKeyword && strings.ToUpper(p.cur.Value) == "TO" {
		p.advance()
		if p.cur.Type == TokKeyword && p.cur.Value == "SAVEPOINT" {
			p.advance()
		}
		name := strings.ToLower(p.cur.Value)
		if p.cur.Type == TokIdent || p.cur.Type == TokKeyword {
			p.advance()
		}
		return &ReleaseStmt{Name: name, ToSave: true}, nil
	}
	return &RollbackStmt{}, nil
}

func (p *Parser) parseSavepoint() (Statement, error) {
	p.advance()
	name := strings.ToLower(p.cur.Value)
	if p.cur.Type == TokIdent || p.cur.Type == TokKeyword {
		p.advance()
	}
	return &SavepointStmt{Name: name}, nil
}

func (p *Parser) parseRelease() (Statement, error) {
	p.advance()
	if p.cur.Type == TokKeyword && p.cur.Value == "SAVEPOINT" {
		p.advance()
	}
	if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
		return nil, fmt.Errorf("expected savepoint name")
	}
	name := strings.ToLower(p.cur.Value)
	p.advance()
	return &ReleaseStmt{Name: name}, nil
}

func quoteIdent(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }
func formatRef(name string) string {
	parts := strings.Split(name, ".")
	for i, part := range parts {
		if part != "*" {
			parts[i] = quoteIdent(part)
		}
	}
	return strings.Join(parts, ".")
}
func formatSelectSQL(s *SelectStmt) string {
	if s.JoinGroup {
		copy := *s
		copy.JoinGroup = false
		return strings.TrimPrefix(formatSelectSQL(&copy), "SELECT * FROM ")
	}
	if s.With != nil {
		cp := *s
		cp.With = nil
		return formatWithSQL(s.With) + formatSelectSQL(&cp)
	}
	if s.Compound != nil {
		return formatCTEQuery(s.Compound)
	}
	var b strings.Builder
	b.WriteString("SELECT ")
	if s.CalcFoundRows {
		b.WriteString("SQL_CALC_FOUND_ROWS ")
	}
	if s.Distinct {
		b.WriteString("DISTINCT ")
	}
	if s.SelectAll {
		b.WriteString("*")
	} else {
		for i, col := range s.Columns {
			if i > 0 {
				b.WriteString(", ")
			}
			if col.Star {
				if col.StarQualifier != "" {
					b.WriteString(formatRef(col.StarQualifier) + ".")
				}
				b.WriteString("*")
			} else {
				b.WriteString(formatExpr(col.Expr))
				if col.Alias != "" {
					b.WriteString(" AS " + quoteIdent(col.Alias))
				}
			}
		}
	}
	if s.From != "" {
		b.WriteString(" FROM " + quoteIdent(s.From))
	} else if s.FromExpr != nil {
		b.WriteString(" FROM " + formatExpr(s.FromExpr))
	}
	if s.FromAlias != "" {
		b.WriteString(" AS " + quoteIdent(s.FromAlias))
	}
	for _, jc := range s.Joins {
		b.WriteString(" " + jc.Type + " JOIN ")
		if jc.Subquery != nil {
			b.WriteString("(" + formatSelectSQL(jc.Subquery) + ")")
		} else {
			b.WriteString(quoteIdent(jc.Table))
		}
		if jc.Alias != "" {
			b.WriteString(" AS " + quoteIdent(jc.Alias))
		}
		if jc.On != nil {
			b.WriteString(" ON " + formatExpr(jc.On))
		}
		if len(jc.Using) > 0 {
			b.WriteString(" USING (")
			for i, name := range jc.Using {
				if i > 0 {
					b.WriteString(",")
				}
				b.WriteString(quoteIdent(name))
			}
			b.WriteString(")")
		}
	}
	if s.Where != nil {
		b.WriteString(" WHERE " + formatExpr(s.Where))
	}
	if len(s.GroupBy) > 0 {
		b.WriteString(" GROUP BY ")
		for i, e := range s.GroupBy {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(formatExpr(e))
		}
	}
	if s.Having != nil {
		b.WriteString(" HAVING " + formatExpr(s.Having))
	}
	if len(s.Windows) > 0 {
		b.WriteString(formatWindowDefinitions(s.Windows))
	}

	if len(s.OrderBy) > 0 {
		b.WriteString(" ORDER BY ")
		for i, o := range s.OrderBy {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(formatExpr(o.Expr))
			if o.Desc {
				b.WriteString(" DESC")
			}
			if o.NullsFirst {
				b.WriteString(" NULLS FIRST")
			}
			if o.NullsLast {
				b.WriteString(" NULLS LAST")
			}
		}
	}
	if s.Limit >= 0 {
		fmt.Fprintf(&b, " LIMIT %d", s.Limit)
	}
	if s.Offset > 0 {
		fmt.Fprintf(&b, " OFFSET %d", s.Offset)
	}
	if s.Lock != nil {
		switch {
		case s.Lock.Exclusive:
			b.WriteString(" FOR UPDATE")
		case s.Lock.ShareMode:
			b.WriteString(" LOCK IN SHARE MODE")
		default:
			b.WriteString(" FOR SHARE")
		}
		switch s.Lock.Wait {
		case LockNoWait:
			b.WriteString(" NOWAIT")
		case LockSkipLocked:
			b.WriteString(" SKIP LOCKED")
		}
	}
	return b.String()
}

func formatExpr(e Expression) string {
	if e == nil {
		return "NULL"
	}
	switch x := e.(type) {
	case *LiteralExpr:
		if x.Value.SemanticType == TypeBoolean && !x.Value.Null {
			if x.Value.Int != 0 {
				return "TRUE"
			}
			return "FALSE"
		}
		v := x.Value
		if v.Null {
			return "NULL"
		}
		switch v.Type {
		case ColText:
			return "'" + strings.ReplaceAll(v.Text, "'", "''") + "'"
		case ColBlob:
			return "X'" + hex.EncodeToString(v.Blob) + "'"
		case ColJSON:
			return "CAST('" + strings.ReplaceAll(v.Text, "'", "''") + "' AS JSON)"
		default:
			if v.NumericText != "" {
				return v.NumericText
			}
			return v.String()
		}
	case *ColumnRefExpr:
		return formatRef(x.Name)
	case *BinaryExpr:
		escape := ""
		if x.Escape != 0 {
			escape = " ESCAPE " + formatExpr(&LiteralExpr{Value: NewTextValue(string([]byte{x.Escape}))})
		}
		return "(" + formatExpr(x.Left) + " " + x.Op + " " + formatExpr(x.Right) + escape + ")"
	case *UnaryExpr:
		if strings.HasPrefix(x.Op, "COLLATE:") {
			return "(" + formatExpr(x.Right) + " COLLATE " + strings.TrimPrefix(x.Op, "COLLATE:") + ")"
		}
		return "(" + x.Op + " " + formatExpr(x.Right) + ")"
	case *FuncCallExpr:
		if x.Name == sessionVariableRead && len(x.Args) == 1 {
			if name, ok := x.Args[0].(*LiteralExpr); ok {
				return "@`" + strings.ReplaceAll(name.Value.Text, "`", "``") + "`"
			}
		}
		if x.Name == sessionVariableAssign && len(x.Args) == 2 {
			if name, ok := x.Args[0].(*LiteralExpr); ok {
				return "(@`" + strings.ReplaceAll(name.Value.Text, "`", "``") + "` := " + formatExpr(x.Args[1]) + ")"
			}
		}
		if x.Name == fulltextFunction {
			return formatFulltextMatch(x)
		}
		if x.MySQLGroupConcat {
			return mysqlGroupConcatSQL(x)
		}
		if x.Name == "__MYSQL_CONVERT" && len(x.Args) == 2 {
			if name, ok := x.Args[1].(*LiteralExpr); ok {
				return "CONVERT(" + formatExpr(x.Args[0]) + " USING " + name.Value.Text + ")"
			}
		}
		if strings.EqualFold(x.Name, "CAST") && len(x.Args) == 2 {
			if typ, ok := x.Args[1].(*LiteralExpr); ok {
				return "CAST(" + formatExpr(x.Args[0]) + " AS " + typ.Value.Text + ")"
			}
		}
		parts := make([]string, len(x.Args))
		for i, a := range x.Args {
			parts[i] = formatExpr(a)
		}
		modifier := ""
		if x.Distinct {
			modifier = "DISTINCT "
		}
		return x.Name + "(" + modifier + strings.Join(parts, ", ") + ")" + formatWindowCall(x.Window)
	case *SubqueryExpr:
		return "(" + formatSelectSQL(x.Stmt) + ")"
	case *ExistsExpr:
		prefix := "EXISTS "
		if x.Not {
			prefix = "NOT EXISTS "
		}
		return prefix + "(" + formatSelectSQL(x.Stmt) + ")"
	case *InListExpr:
		parts := make([]string, len(x.List))
		for i, v := range x.List {
			parts[i] = formatExpr(v)
		}
		not := ""
		if x.Not {
			not = "NOT "
		}
		return formatExpr(x.Expr) + " " + not + "IN (" + strings.Join(parts, ", ") + ")"
	case *BetweenExpr:
		not := ""
		if x.Not {
			not = "NOT "
		}
		return formatExpr(x.Expr) + " " + not + "BETWEEN " + formatExpr(x.Low) + " AND " + formatExpr(x.High)
	case *CaseExpr:
		b := strings.Builder{}
		b.WriteString("CASE ")
		if x.Expr != nil {
			b.WriteString(formatExpr(x.Expr) + " ")
		}
		for _, w := range x.Whens {
			b.WriteString("WHEN " + formatExpr(w.Cond) + " THEN " + formatExpr(w.Then) + " ")
		}
		if x.ElseExpr != nil {
			b.WriteString("ELSE " + formatExpr(x.ElseExpr) + " ")
		}
		b.WriteString("END")
		return b.String()
	}
	return fmt.Sprintf("%T", e)
}

func (p *Parser) parseReferenceActions(fk *ForeignKeyDef) error {
	seen := map[string]bool{}
	for p.showWord("ON") {
		p.advance()
		event := strings.ToUpper(p.cur.Value)
		if event != "DELETE" && event != "UPDATE" {
			return fmt.Errorf("expected DELETE or UPDATE in foreign key action")
		}
		if seen[event] {
			return fmt.Errorf("duplicate foreign key ON %s", event)
		}
		seen[event] = true
		p.advance()
		action := strings.ToUpper(p.cur.Value)
		p.advance()
		switch action {
		case "CASCADE", "RESTRICT":
		case "NO":
			if !p.optionalAlterWord("ACTION") {
				return fmt.Errorf("expected NO ACTION")
			}
			action = "NO ACTION"
		case "SET":
			if p.optionalAlterWord("NULL") {
				action = "SET NULL"
			} else if p.optionalAlterWord("DEFAULT") {
				action = "SET DEFAULT"
			} else {
				return fmt.Errorf("expected SET NULL or SET DEFAULT")
			}
		default:
			return fmt.Errorf("unsupported foreign key action: %s", action)
		}
		if event == "DELETE" {
			fk.OnDelete = action
		} else {
			fk.OnUpdate = action
		}
	}
	look := *p.tok
	notDeferrable := p.showWord("NOT") && strings.EqualFold(look.Next().Value, "DEFERRABLE")
	if notDeferrable {
		p.advance()
		if !p.optionalAlterWord("DEFERRABLE") {
			return fmt.Errorf("expected DEFERRABLE")
		}
	} else if p.optionalAlterWord("DEFERRABLE") {
		fk.Deferrable = true
	}
	if p.optionalAlterWord("INITIALLY") {
		if !fk.Deferrable && !notDeferrable {
			return fmt.Errorf("INITIALLY requires DEFERRABLE")
		}
		if p.optionalAlterWord("DEFERRED") {
			if !fk.Deferrable {
				return fmt.Errorf("INITIALLY DEFERRED requires DEFERRABLE")
			}
			fk.InitiallyDeferred = true
		} else if !p.optionalAlterWord("IMMEDIATE") {
			return fmt.Errorf("expected DEFERRED or IMMEDIATE")
		}
	}
	return nil
}

func (p *Parser) parseSetConstraints() (Statement, error) {
	p.advance()
	if !p.optionalAlterWord("CONSTRAINTS") {
		return nil, fmt.Errorf("expected CONSTRAINTS")
	}
	statement := &SetConstraintsStmt{}
	if p.optionalAlterWord("ALL") {
		statement.All = true
	} else {
		for {
			name, err := p.qualifiedName()
			if err != nil {
				return nil, err
			}
			statement.Names = append(statement.Names, name)
			if p.cur.Type != TokComma {
				break
			}
			p.advance()
		}
	}
	if p.optionalAlterWord("DEFERRED") {
		statement.Deferred = true
	} else if !p.optionalAlterWord("IMMEDIATE") {
		return nil, fmt.Errorf("expected DEFERRED or IMMEDIATE")
	}
	return statement, nil
}

// Keep client-facing column spelling separately from normalized lookup names.
func (p *Parser) declaredColumnName() string {
	if p.tok.options.MySQLQuoting {
		return p.cur.Value
	}
	return ""
}

// Inspect a tokenizer copy so ordinary qualified expressions keep their parser
// path. A star is valid only as an entire projection slot.
func (p *Parser) parseQualifiedStar() (SelectColumn, bool, error) {
	if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
		return SelectColumn{}, false, nil
	}
	look := *p.tok
	parts := []string{strings.ToLower(p.cur.Value)}
	for look.Next().Type == TokDot {
		token := look.Next()
		if token.Type == TokStar {
			if len(parts) > 2 {
				return SelectColumn{}, false, fmt.Errorf("too many star qualifiers")
			}
			*p.tok = look
			p.advance()
			return SelectColumn{Star: true, StarQualifier: strings.Join(parts, ".")}, true, nil
		}
		if token.Type != TokIdent && token.Type != TokKeyword {
			break
		}
		parts = append(parts, strings.ToLower(token.Value))
	}
	return SelectColumn{}, false, nil
}
