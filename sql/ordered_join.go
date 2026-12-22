package sql

import (
	"strings"

	"slopdb/storage"
)

type orderedLeftJoin struct {
	limit   int64
	offset  int64
	reverse bool
	inputs  []orderedJoinInput
}

type orderedJoinInput struct {
	reader *joinReader
	hash   bool
}

// A clustered scan supplies the requested order when it is a prefix of the
// preserved input's primary key. Complete unique probes bound each LEFT JOIN
// to one result per incoming row, including the NULL-extended result.
func (s *Schema) planOrderedLeftJoin(stmt *SelectStmt, p *joinPlan) *orderedLeftJoin {
	if !p.fixed || len(stmt.OrderBy) == 0 || stmt.CalcFoundRows ||
		stmt.Distinct || len(stmt.GroupBy) != 0 || stmt.Having != nil || hasAggregates(stmt) || hasWindows(stmt) ||
		!safeOuterJoinCondition(stmt.Where, p.owners) {
		return nil
	}
	root := p.relations[0]
	ordered, reverse := tupleOrdered(stmt, root.info.PKColumns, nil, root.info)
	if !ordered {
		return nil
	}
	for _, order := range stmt.OrderBy {
		ref := order.Expr.(*ColumnRefExpr)
		if owner, ok := p.owners[ref.Name]; !ok || owner != 0 ||
			!integerJoinColumn(root.info, coveringColumn(ref.Name, root.table, root.alias)) {
			return nil
		}
	}
	for _, selected := range stmt.Columns {
		if !orderedJoinProjection(selected.Expr, p.owners) {
			return nil
		}
	}
	// Keep existing selective access when it cannot supply clustered order.
	if len(root.paths) > 1 || len(root.paths) == 1 &&
		(root.paths[0].index != nil || len(root.paths[0].points) > 1 || len(root.paths[0].intervals) > 1) {
		return nil
	}

	plan := &orderedLeftJoin{limit: stmt.Limit, offset: stmt.Offset, reverse: reverse}
	unlimited := stmt.Limit < 0 && stmt.LimitParam == 0
	var mask uint64 = 1
	for i, join := range stmt.Joins {
		if join.Type != "LEFT" || !safeOuterJoinCondition(join.On, p.owners) {
			return nil
		}
		relation := p.relations[i+1]
		pairs := p.pairs(i+1, mask)
		// Integer equality has the same meaning in the index and in SQL,
		// including MySQL mode and databases with a text collation.
		integerPairs := pairs[:0]
		for _, pair := range pairs {
			source := p.relations[p.owners[pair.left]]
			column := coveringColumn(pair.left, source.table, source.alias)
			if integerJoinColumn(source.info, column) && integerJoinColumn(relation.info, pair.right) {
				integerPairs = append(integerPairs, pair)
			}
		}
		reader := s.indexedJoinReader(relation, integerPairs, true)
		if !reader.unique {
			return nil
		}
		// The clustered input determines output order. An unlimited join
		// can build a hash table on the right without disturbing that order.
		hash := unlimited && p.preferHashJoin(i+1, mask, root.count, reader)
		plan.inputs = append(plan.inputs, orderedJoinInput{reader: reader, hash: hash})
		mask |= 1 << (i + 1)
	}
	return plan
}

func integerJoinColumn(info *TableInfo, name string) bool {
	for _, column := range info.Columns {
		if column.Name == name {
			return column.ColType == ColInteger && len(column.EnumValues) == 0
		}
	}
	return false
}

// Projection used to run before sorting every joined row. Limit early only
// for expressions whose evaluation cannot fail on a row outside the window.
func orderedJoinProjection(expr Expression, owners map[string]int) bool {
	if call, ok := expr.(*FuncCallExpr); ok && (strings.EqualFold(call.Name, "COALESCE") || strings.EqualFold(call.Name, "IFNULL")) {
		for _, arg := range call.Args {
			if !orderedJoinProjection(arg, owners) {
				return false
			}
		}
		return true
	}
	return safeOuterJoinCondition(expr, owners)
}

func (s *Schema) walkOrderedJoinInput(root *joinRelation, plan *orderedLeftJoin, visit func(map[string]Value) error) error {
	prefix := []byte(root.info.storagePrefix(root.table))
	bounds := coveringInterval{prefix, prefixSuccessor(prefix)}
	if len(root.paths) != 0 {
		path := root.paths[0]
		if path.points != nil || len(path.intervals) == 0 {
			return s.walkAccess(root.info, root.needed, root.paths, visit)
		}
		bounds = path.intervals[0]
	}
	columns := make([]scanColumn, len(root.info.Columns))
	for i, column := range root.info.Columns {
		columns[i] = scanColumn{name: column.Name, needed: root.needed[column.Name], definition: column}
	}
	row := make(map[string]Value, len(root.needed))
	it := s.newBorrowedRangeIterator(bounds.lower, bounds.upper, plan.reverse)
	defer it.Close()
	for it.Valid() {
		decodeScanRow(it.Value(), columns, row)
		if err := visit(row); err != nil {
			return err
		}
		if plan.reverse {
			it.Prev()
		} else {
			it.Next()
		}
	}
	return storage.IteratorError(it)
}
