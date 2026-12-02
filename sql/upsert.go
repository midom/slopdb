package sql

import (
	"bytes"
	"fmt"
	"slopdb/storage"
	"strings"
)

func rewriteInsertValues(e Expression) (Expression, error) {
	switch x := e.(type) {
	case *FuncCallExpr:
		if strings.EqualFold(x.Name, "VALUES") {
			if len(x.Args) != 1 {
				return nil, fmt.Errorf("VALUES() in ON DUPLICATE KEY UPDATE requires one column")
			}
			col, ok := x.Args[0].(*ColumnRefExpr)
			if !ok || strings.Contains(col.Name, ".") {
				return nil, fmt.Errorf("VALUES() requires a column name")
			}
			return &ColumnRefExpr{Name: "excluded." + strings.ToLower(col.Name)}, nil
		}
		for i := range x.Args {
			v, err := rewriteInsertValues(x.Args[i])
			if err != nil {
				return nil, err
			}
			x.Args[i] = v
		}
	case *BinaryExpr:
		var err error
		x.Left, err = rewriteInsertValues(x.Left)
		if err != nil {
			return nil, err
		}
		x.Right, err = rewriteInsertValues(x.Right)
		if err != nil {
			return nil, err
		}
	case *UnaryExpr:
		v, err := rewriteInsertValues(x.Right)
		if err != nil {
			return nil, err
		}
		x.Right = v
	case *BetweenExpr:
		parts := []*Expression{&x.Expr, &x.Low, &x.High}
		for _, p := range parts {
			v, err := rewriteInsertValues(*p)
			if err != nil {
				return nil, err
			}
			*p = v
		}
	case *InListExpr:
		v, err := rewriteInsertValues(x.Expr)
		if err != nil {
			return nil, err
		}
		x.Expr = v
		for i := range x.List {
			x.List[i], err = rewriteInsertValues(x.List[i])
			if err != nil {
				return nil, err
			}
		}
	case *CaseExpr:
		var err error
		if x.Expr != nil {
			x.Expr, err = rewriteInsertValues(x.Expr)
			if err != nil {
				return nil, err
			}
		}
		for i := range x.Whens {
			x.Whens[i].Cond, err = rewriteInsertValues(x.Whens[i].Cond)
			if err != nil {
				return nil, err
			}
			x.Whens[i].Then, err = rewriteInsertValues(x.Whens[i].Then)
			if err != nil {
				return nil, err
			}
		}
		if x.ElseExpr != nil {
			x.ElseExpr, err = rewriteInsertValues(x.ElseExpr)
			if err != nil {
				return nil, err
			}
		}
	case *SubqueryExpr:
		if err := rewriteInsertValuesSelect(x.Stmt); err != nil {
			return nil, err
		}
	case *ExistsExpr:
		if err := rewriteInsertValuesSelect(x.Stmt); err != nil {
			return nil, err
		}
	}
	return e, nil
}

func rewriteInsertValuesSelect(q *SelectStmt) error {
	if q == nil {
		return nil
	}
	var err error
	for i := range q.Columns {
		if q.Columns[i].Expr != nil {
			q.Columns[i].Expr, err = rewriteInsertValues(q.Columns[i].Expr)
			if err != nil {
				return err
			}
		}
	}
	if q.Where != nil {
		q.Where, err = rewriteInsertValues(q.Where)
		if err != nil {
			return err
		}
	}
	if q.Having != nil {
		q.Having, err = rewriteInsertValues(q.Having)
		if err != nil {
			return err
		}
	}
	for i := range q.GroupBy {
		q.GroupBy[i], err = rewriteInsertValues(q.GroupBy[i])
		if err != nil {
			return err
		}
	}
	for i := range q.OrderBy {
		q.OrderBy[i].Expr, err = rewriteInsertValues(q.OrderBy[i].Expr)
		if err != nil {
			return err
		}
	}
	for i := range q.Joins {
		if q.Joins[i].On != nil {
			q.Joins[i].On, err = rewriteInsertValues(q.Joins[i].On)
			if err != nil {
				return err
			}
		}
		if err := rewriteInsertValuesSelect(q.Joins[i].Subquery); err != nil {
			return err
		}
	}
	if q.FromExpr != nil {
		q.FromExpr, err = rewriteInsertValues(q.FromExpr)
		if err != nil {
			return err
		}
	}
	return nil
}

// OnConflictClause applies only to a PRIMARY KEY or UNIQUE violation. Target
// omission matches any unique constraint. Partial and expression targets are
// deliberately unsupported rather than approximated by their column names.
type OnConflictClause struct {
	Target    []string
	DoNothing bool
	Set       []UpdateSet
	Where     Expression
}

func (p *Parser) parseOnConflict() (*OnConflictClause, error) {
	p.advance()
	return p.parseOnConflictAfterOn()
}

func (p *Parser) parseOnConflictAfterOn() (*OnConflictClause, error) {
	if err := p.expectKeyword("CONFLICT"); err != nil {
		return nil, err
	}
	clause := &OnConflictClause{}
	if p.cur.Type == TokLParen {
		p.advance()
		for {
			if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
				return nil, fmt.Errorf("ON CONFLICT target requires column names")
			}
			clause.Target = append(clause.Target, strings.ToLower(p.cur.Value))
			p.advance()
			if p.cur.Type != TokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(TokRParen); err != nil {
			return nil, fmt.Errorf("ON CONFLICT supports only column targets: %w", err)
		}
	}
	if err := p.expectKeyword("DO"); err != nil {
		return nil, err
	}
	if p.cur.Value == "NOTHING" {
		clause.DoNothing = true
		p.advance()
		return clause, nil
	}
	if err := p.expectKeyword("UPDATE"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}
	for {
		if p.cur.Type != TokIdent && p.cur.Type != TokKeyword {
			return nil, fmt.Errorf("expected ON CONFLICT update column")
		}
		name := strings.ToLower(p.cur.Value)
		p.advance()
		if err := p.expect(TokEq); err != nil {
			return nil, err
		}
		value, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		clause.Set = append(clause.Set, UpdateSet{Column: name, Value: value})
		if p.cur.Type != TokComma {
			break
		}
		p.advance()
	}
	if p.cur.Value == "WHERE" {
		p.advance()
		var err error
		clause.Where, err = p.parseExpression()
		if err != nil {
			return nil, err
		}
	}
	return clause, nil
}

func (s *Schema) validateOnConflict(clause *OnConflictClause, info *TableInfo) error {
	if len(clause.Target) > 0 {
		found := false
		for _, spec := range s.uniqueSpecs(info.Name, info) {
			found = found || candidateColumns(clause.Target, spec.columns)
		}
		if !found {
			return fmt.Errorf("ON CONFLICT target does not match a PRIMARY KEY or UNIQUE constraint")
		}
	}
	if clause.DoNothing {
		return nil
	}
	columns := make(map[string]bool)
	for _, col := range info.Columns {
		columns[col.Name] = true
	}
	seen := make(map[string]bool)
	for _, set := range clause.Set {
		if !columns[set.Column] {
			return fmt.Errorf("no such column: %s", set.Column)
		}
		if seen[set.Column] {
			return fmt.Errorf("duplicate ON CONFLICT assignment: %s", set.Column)
		}
		seen[set.Column] = true
	}
	// The pseudo-table is a read-only correlated scope, so ordinary DML
	// validation also checks subqueries and qualified references without mutating
	// the table's catalog or the prepared template.
	previous := s.outerRow
	scope := make(map[string]Value, len(previous)+len(info.Columns))
	for name, v := range previous {
		scope[name] = v
	}
	for _, col := range info.Columns {
		scope["excluded."+col.Name] = NewNullValue()
	}
	s.outerRow = scope
	defer func() { s.outerRow = previous }()
	return s.validateDMLExpressions(info, clause.Where, clause.Set, nil)
}

// handleInsertConflict runs after BEFORE INSERT and the insert locks. Unique
// lookups must see committed changes made while waiting for those locks, while
// row locking still validates the statement snapshot and asks the driver to
// retry if necessary. DO UPDATE never recursively handles its own violations.
func (s *Schema) handleInsertConflict(table string, info *TableInfo, attempted map[string]Value, clause *OnConflictClause) (bool, map[string]Value, error) {
	if err := s.checkNonUniqueConstraints(table, info, attempted); err != nil {
		return false, nil, err
	}
	specs := s.uniqueSpecs(table, info)
	for _, spec := range specs {
		group := spec.columns
		if len(clause.Target) > 0 && !candidateColumns(clause.Target, group) {
			continue
		}
		var predicate Expression
		nullable := false
		for _, name := range group {
			v := attempted[name]
			if v.Null {
				nullable = true
				break
			}
			equal := &BinaryExpr{Op: "=", Left: &ColumnRefExpr{Name: name}, Right: &LiteralExpr{Value: v}}
			if predicate == nil {
				predicate = equal
			} else {
				predicate = &BinaryExpr{Op: "AND", Left: predicate, Right: equal}
			}
		}
		if nullable {
			continue
		}
		active := s.statementActive
		if s.lockHandler != nil {
			s.statementActive = false
		}
		var entries []storage.KeyValue
		var err error
		if spec.index != nil {
			var key []byte
			key, err = s.prefixUniqueConflict(spec.index, attempted, nil)
			if err == nil && key != nil {
				var value []byte
				var found bool
				value, found, err = s.schemaGet(key)
				if found {
					entries = []storage.KeyValue{{Key: storage.InternalKey{UserKey: key}, Value: value}}
				}
			}
		} else {
			entries, err = s.matchingDMLRows(table, info, predicate, 1, 0)
		}
		s.statementActive = active
		if err != nil {
			return false, nil, err
		}
		if len(entries) == 0 {
			continue
		}
		entry := entries[0]
		original := decodeRow(entry.Value, info)
		if err := s.lockRow(table, info, original, entry.Key.UserKey); err != nil {
			return false, nil, err
		}
		if clause.DoNothing {
			if s.MySQLMode() && s.ctx != nil && s.ctx.Value(mysqlIgnoreKey{}) == true {
				s.mysqlWarning(1062, "Duplicate entry for key on table "+table)
			}
			return true, nil, nil
		}
		evaluation := make(map[string]Value, 3*len(original))
		for name, v := range original {
			evaluation[name] = v
			evaluation[table+"."+name] = v
		}
		for name, v := range attempted {
			evaluation["excluded."+name] = v
		}

		previous := s.outerRow
		// Correlated SELECTs in the SET/WHERE expressions can reference excluded.
		scope := make(map[string]Value, len(previous)+len(evaluation))
		for name, v := range previous {
			scope[name] = v
		}
		for name, v := range evaluation {
			scope[name] = v
		}
		s.outerRow = scope

		defer func() { s.outerRow = previous }()
		if clause.Where != nil {
			match, err := s.evalCondition(clause.Where, evaluation)
			if err != nil {
				return false, nil, err
			}
			if !match {
				return true, nil, nil
			}
		}
		updated, err := s.applyRowUpdate(table, info, entry.Key.UserKey, original, clause.Set, evaluation)
		s.mysqlConflictChanged = err == nil && !bytes.Equal(encodeRow(original, info), encodeRow(updated, info))
		s.outerRow = previous
		return true, updated, err
	}
	return false, nil, nil
}
