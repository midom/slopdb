package sql

const dmlMembershipLimit = 16384

func maxTupleList(in *InListExpr) int {
	if in.materialized {
		return dmlMembershipLimit
	}
	return 1024
}

func dmlHasMembershipSubquery(expr Expression) bool {
	b, ok := expr.(*BinaryExpr)
	if !ok {
		return false
	}
	if b.Op == "AND" {
		return dmlHasMembershipSubquery(b.Left) || dmlHasMembershipSubquery(b.Right)
	}
	_, col := b.Left.(*ColumnRefExpr)
	_, sub := b.Right.(*SubqueryExpr)
	return b.Op == "IN" && col && sub
}

// Materialize independent, deterministic IN predicates for tuple planning.
// The original predicate remains the residual and consults the same statement
// memo, preserving NULL, collation and coercion semantics.
func (s *Schema) materializeDMLMembership(expr Expression) Expression {
	b, ok := expr.(*BinaryExpr)
	if !ok {
		return expr
	}
	if b.Op == "AND" {
		left, right := s.materializeDMLMembership(b.Left), s.materializeDMLMembership(b.Right)
		if left != b.Left || right != b.Right {
			return booleanAnd(left, right)
		}
		return expr
	}
	col, colOK := b.Left.(*ColumnRefExpr)
	sub, subOK := b.Right.(*SubqueryExpr)
	if b.Op != "IN" || !colOK || !subOK {
		return expr
	}
	deps, safe := s.subqueryDependencies(sub.Stmt)
	if !safe || len(deps) != 0 {
		return expr
	}
	rs, err := s.executeSubquery(sub.Stmt, nil)
	if err != nil || len(rs.Columns) != 1 || len(rs.Rows) > dmlMembershipLimit {
		return expr
	}
	list := make([]Expression, 0, len(rs.Rows))
	for _, row := range rs.Rows {
		value := row[rs.Columns[0].Name]
		if !value.Null && !plainKeyEqualityValue(value) {
			return expr
		}
		list = append(list, &LiteralExpr{Value: value})
	}
	return &InListExpr{Expr: col, List: list, materialized: true}
}
