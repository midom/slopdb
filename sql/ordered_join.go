package sql

import (
	"math"
	"strings"
)

type orderedJoinPlan struct {
	limit  int64
	offset int64
	root   *tupleReadPlan
	inputs []orderedJoinInput
}

type orderedJoinInput struct {
	reader *joinReader
	hash   bool
}

// Ordered access to the first relation allows unique probes to produce the
// requested window without sorting or reading the remaining driving rows.
func (s *Schema) orderedJoin(stmt *SelectStmt, p *joinPlan) *orderedJoinPlan {
	if len(stmt.OrderBy) == 0 || stmt.CalcFoundRows ||
		stmt.Distinct || len(stmt.GroupBy) != 0 || stmt.Having != nil || hasAggregates(stmt) || hasWindows(stmt) ||
		!safeOuterJoinCondition(stmt.Where, p.owners) {
		return nil
	}
	unlimited := stmt.Limit < 0 && stmt.LimitParam == 0
	if unlimited && !p.fixed {
		return nil // Keep cost-based join reordering for unlimited inner joins.
	}
	for _, order := range stmt.OrderBy {
		ref, ok := order.Expr.(*ColumnRefExpr)
		if !ok {
			return nil
		}
		if owner, ok := p.owners[ref.Name]; !ok || owner != 0 {
			return nil
		}
	}
	for _, selected := range stmt.Columns {
		if !orderedJoinProjection(selected.Expr, p.owners) {
			return nil
		}
	}

	root := p.relations[0]
	plan := &orderedJoinPlan{limit: stmt.Limit, offset: stmt.Offset}
	var mask uint64 = 1
	for i, join := range stmt.Joins {
		if join.Type != "LEFT" && join.Type != "INNER" && join.Type != "" || !safeOuterJoinCondition(join.On, p.owners) {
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
		// The driving input determines output order. An unlimited join
		// can build a hash table on the right without disturbing that order.
		hash := unlimited && p.preferHashJoin(i+1, mask, root.count, reader)
		plan.inputs = append(plan.inputs, orderedJoinInput{reader: reader, hash: hash})
		mask |= 1 << (i + 1)
	}
	// Choose access for the driving table alone. SQL aliases in the original
	// projection still participate in resolving ORDER BY.
	drive := *stmt
	drive.Joins = nil
	drive.prepared = nil
	filter := root.filter
	if p.fixed {
		filter = s.relationPredicate(stmt.Where, 0, p.owners)
	}
	drive.Where = bareRelationPredicate(filter, 0, p.owners)
	if drive.Limit < 0 {
		drive.Limit = math.MaxInt64
	}
	if key, point := s.primaryKeyLookup(drive.Where, root.table, root.info); point {
		plan.root = &tupleReadPlan{info: root.info, points: [][]byte{key}, residual: drive.Where, ordered: true}
	} else {
		plan.root = s.tuplePlan(&drive, root.info)
		if plan.root == nil || !plan.root.ordered {
			return nil
		}
		// The join also needs columns used only by ON and by subsequent probes.
		plan.root.covered = false
		plan.root.residual = drive.Where
	}
	// Only change the chosen join order after proving that every probe works
	// in declaration order. The fallback can still reorder inner joins.
	for i := range p.order {
		p.order[i] = i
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

func (s *Schema) walkOrderedJoinInput(root *joinRelation, plan *tupleReadPlan, visit func(map[string]Value) error) error {
	columns := make([]scanColumn, len(root.info.Columns))
	for i, column := range root.info.Columns {
		columns[i] = scanColumn{name: column.Name, needed: root.needed[column.Name], definition: column}
	}
	row := make(map[string]Value, len(root.needed))
	return s.walkTupleData(plan, func(data, _ []byte, _ *TableInfo) error {
		if err := s.checkInterrupt(); err != nil {
			return err
		}
		decodeScanRow(data, columns, row)
		if plan.residual != nil {
			ok, err := s.evalCondition(plan.residual, row)
			if err != nil || !ok {
				return err
			}
		}
		return visit(row)
	})
}
