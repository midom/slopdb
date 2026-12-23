package sql

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"slopdb/storage"
)

// RowCursor incrementally evaluates a simple SELECT at the caller's statement
// snapshot. The caller must keep the statement alive until Close. It is not
// safe for concurrent calls.
type RowCursor struct {
	columnsComplete  bool
	fulltext         bool
	fulltextOpened   bool
	schema           *Schema
	stmt             *SelectStmt
	info             *TableInfo
	columns          []ColumnDef
	expressions      []selectExprCol
	physical         *preparedExecutionPlan
	sourceColumns    []cursorSourceColumn
	coveringColumns  []cursorSourceColumn
	sourceFields     int
	source           map[string]Value
	condition        map[string]Value
	iterator         storage.Iterator
	intervals        []coveringInterval
	indexPath        *accessPath
	points           [][]byte
	pointBatch       []storage.PointValue
	singleUntil      int
	position         int
	advance          bool
	reverse          bool
	skipped, emitted int64
	closed           bool
	profile          *QueryProfile
	profileID        int
}

type cursorSourceColumn struct {
	pointDecodeMetadata
	aliasName, tableName string
	blobBuffer           []byte
}

// OpenRowCursor returns handled=false for operators which need the ordinary
// executor (joins, grouping, sorting, DISTINCT, views or subqueries). No rows
// are fetched while opening an eligible cursor.
func (s *Schema) OpenRowCursor(stmt *SelectStmt) (cursor *RowCursor, handled bool, resultErr error) {
	reason := "blocking query shape"
	if p := s.profile; p != nil {
		start := time.Now()
		defer func() {
			method, relation := "CursorFallback", stmt.From
			if cursor != nil {
				method = "CursorClustered"
				switch {
				case cursor.fulltext:
					method = "CursorFulltext"
				case cursor.points != nil:
					method = "CursorPoint"
				case cursor.indexPath != nil:
					method, relation = "CursorIndex", stmt.From+"."+cursor.indexPath.index.Name
					if cursor.coveringColumns != nil {
						method = "CursorCovering"
					}
				}
			}
			op := &p.Operators[p.operator(method, relation)]
			elapsed := float64(time.Since(start)) / float64(time.Millisecond)
			op.CursorOpenMS += elapsed
			op.ElapsedMS += elapsed
			if cursor != nil {
				cursor.profile, cursor.profileID = p, op.ID
			} else if resultErr != nil {
				op.Error = resultErr.Error()
			} else {
				op.Detail = reason
			}
		}()
	}
	if stmt.CalcFoundRows || s.cteScope != nil || stmt.With != nil || stmt.Compound != nil || stmt.materialized != nil {
		return nil, false, nil
	}
	if hasWindows(stmt) {
		return nil, false, nil
	}

	info := s.tables[strings.ToLower(stmt.From)]
	if info == nil || stmt.FromExpr != nil || stmt.Virtual != nil || len(stmt.Joins) != 0 || stmt.Lock != nil || stmt.Distinct || len(stmt.GroupBy) != 0 || stmt.Having != nil || hasAggregates(stmt) {
		return nil, false, nil
	}
	expandedStatement, err := s.expandQualifiedStars(stmt, nil, 0)
	if err != nil {
		return nil, true, err
	}
	stmt = expandedStatement
	if !cursorExpressionSafe(s, stmt.Where) {
		reason = "predicate requires ordinary evaluation"
		return nil, false, nil
	}
	for _, col := range stmt.Columns {
		if !cursorExpressionSafe(s, col.Expr) {
			reason = "projection requires ordinary evaluation"
			return nil, false, nil
		}
	}
	if stmt.prepared != nil {
		defer s.restorePreparedPlan(s.usePreparedPlan(stmt.prepared, info))
	}
	if err := s.validateQuery(stmt, info); err != nil {
		return nil, true, err
	}
	fulltext := hasFulltextCondition(stmt.Where)
	point, exact := s.primaryKeyLookup(stmt.Where, info.Name, info)
	var plan *tupleReadPlan
	if !fulltext && !exact && stmt.Where != nil {
		plan = s.tuplePlan(stmt, info)
	}
	secondary := plan != nil && plan.index != nil && (len(stmt.OrderBy) == 0 || plan.ordered)
	reverse := false
	if secondary {
		reverse = plan.reverse
	} else if len(stmt.OrderBy) > 0 {
		reason = "requested order requires sorting"
		if len(stmt.OrderBy) > len(info.PKColumns) {
			return nil, false, nil
		}
		reverse = stmt.OrderBy[0].Desc
		for i, order := range stmt.OrderBy {
			if order.NullsFirst || order.NullsLast {
				return nil, false, nil
			}
			ref, ok := order.Expr.(*ColumnRefExpr)
			if !ok || cursorOrderColumn(stmt, ref.Name) != info.PKColumns[i] || order.Desc != reverse {
				return nil, false, nil
			}
			for _, col := range info.Columns {
				if col.Name == info.PKColumns[i] && len(col.EnumValues) > 0 {
					return nil, false, nil
				}
			}
		}
	}
	if !secondary && plan != nil && plan.index != nil && plan.uniquePoints {
		reason = "bounded unique index requires sorting"
		// Sorting a bounded set from a unique key is cheaper than scanning the
		// clustered table to supply a conflicting order.
		return nil, false, nil
	}
	if !fulltext && !exact && plan == nil && boundedSecondaryDisjunction(s, stmt, info) {
		reason = "bounded disjunction uses more than one access path"
		return nil, false, nil
	}
	c := &RowCursor{schema: s, stmt: stmt, info: info, reverse: reverse}
	c.columns, c.expressions, _ = s.selectProjection(stmt, info)
	c.columnsComplete = cursorCatalogProjection(stmt, info, c.columns)
	// Compile decoding metadata once. Simple physical projections can decode
	// straight into the caller's output buffers, keeping WHERE-only fields in
	// a private map. Expressions use a separate, reusable source row instead.
	physical := &preparedExecutionPlan{}
	if secondary && plan.covered {
		c.sourceColumns = c.compileSourceColumns(info)
		c.coveringColumns = c.compileSourceColumns(s.lookups().covering[plan.index])
	} else if ok, err := s.preparePhysicalReadProjection(stmt, info, physical); err != nil {
		return nil, true, err
	} else if ok {
		c.physical = physical
		if physical.pointDecodeCount != len(physical.pointProjection) {
			c.condition = make(map[string]Value, physical.pointDecodeCount)
		}
	} else {
		c.sourceColumns = c.compileSourceColumns(info)
	}
	if fulltext {
		c.fulltext = true
		return c, true, nil
	}
	if exact {
		c.points = [][]byte{point}
		return c, true, nil
	}
	if secondary || plan != nil && plan.index == nil {
		if secondary {
			c.indexPath = &accessPath{info: info, index: plan.index}
		}
		c.points, c.intervals = plan.points, plan.intervals
		return c, true, nil
	}
	prefix := []byte(info.storagePrefix(info.Name))
	// Merge clustered intervals so OR/IN reads remain bounded, ordered and
	// duplicate-free. Any branch that cannot constrain the key keeps the scan.
	branches, expanded := accessBranches(stmt.Where)
	if !expanded {
		branches = []Expression{stmt.Where}
	}
	for _, branch := range branches {
		if key, found := s.primaryKeyLookup(branch, info.Name, info); found {
			c.intervals = append(c.intervals, coveringInterval{key, append(copyBytes(key), 0)})
			continue
		}
		copy := *stmt
		copy.Where = branch
		plan := buildTuplePlan(&copy, info, nil, tupleConstraints(branch, info.Name, stmt.FromAlias, info))
		if plan == nil {
			c.intervals = []coveringInterval{{prefix, prefixSuccessor(prefix)}}
			break
		}
		c.intervals = append(c.intervals, plan.intervals...)
	}
	sort.Slice(c.intervals, func(i, j int) bool { return bytes.Compare(c.intervals[i].lower, c.intervals[j].lower) < 0 })
	merged := c.intervals[:0]
	for _, interval := range c.intervals {
		if len(merged) > 0 && bytes.Compare(interval.lower, merged[len(merged)-1].upper) <= 0 {
			if bytes.Compare(interval.upper, merged[len(merged)-1].upper) > 0 {
				merged[len(merged)-1].upper = interval.upper
			}
		} else {
			merged = append(merged, interval)
		}
	}
	c.intervals = merged
	return c, true, nil
}

func boundedSecondaryDisjunction(s *Schema, stmt *SelectStmt, info *TableInfo) bool {
	if b, ok := stmt.Where.(*BinaryExpr); !ok || b.Op != "OR" && b.Op != "AND" {
		return false
	}
	paths := s.accessPaths(localAccessPredicate(stmt.Where, stmt.From, stmt.FromAlias), info)
	if len(paths) < 2 {
		return false
	}
	secondary := false
	for _, path := range paths {
		if !path.complete || !path.uniqueEquality || !accessKeyUnique(path.index) ||
			len(path.points)+len(path.intervals) != 1 ||
			variableIndexColumns(info, path.index) && len(path.index.columnNames()) == 1 {
			return false
		}
		secondary = secondary || path.index != nil
	}
	return secondary
}

// Expression and aliased projections need a private source row, but only the
// columns referenced by their expressions or WHERE need decoding. Keep its
// qualification keys and declaration metadata stable for the cursor lifetime.
func (c *RowCursor) compileSourceColumns(info *TableInfo) []cursorSourceColumn {
	needed := make([]bool, len(info.Columns))
	mark := func(expression Expression) {
		_ = walkExpression(expression, func(expression Expression) (bool, error) {
			if ref, ok := expression.(*ColumnRefExpr); ok {
				name := strings.ToLower(ref.Name)
				for i, column := range info.Columns {
					if name == column.Name || strings.HasSuffix(name, "."+column.Name) {
						needed[i] = true
					}
				}
			}
			return false, nil
		})
	}
	if c.stmt.SelectAll {
		for i := range needed {
			needed[i] = true
		}
	} else {
		for _, expression := range c.expressions {
			mark(expression.expr)
		}
	}
	mark(c.stmt.Where)
	qualified := needsQualifiedRows(c.stmt)
	alias := c.stmt.FromAlias
	if alias == "" {
		alias = c.stmt.From
	}
	columns := make([]cursorSourceColumn, len(info.Columns))
	for i, column := range info.Columns {
		m := &columns[i]
		m.name, m.decode = column.Name, needed[i]
		if !m.decode {
			continue
		}
		m.kind, m.binary, m.collation, m.enums = column.LogicalType().Kind, column.Binary, column.Collation, column.EnumValues
		m.missing = column.MissingValue
		c.sourceFields++
		if qualified && !strings.Contains(column.Name, ".") {
			m.aliasName = alias + "." + column.Name
			c.sourceFields++
			if c.stmt.From != alias {
				m.tableName = c.stmt.From + "." + column.Name
				c.sourceFields++
			}
		}
	}
	return columns
}

// The map is entirely cursor-private, so no field cleanup or qualification-key
// construction is needed per row. BLOB decoding reuses each source field's own
// buffer; projection copies it before anything reaches a caller-owned result.
func (c *RowCursor) decodeSourceRow(data []byte, columns []cursorSourceColumn) map[string]Value {
	if c.source == nil {
		c.source = make(map[string]Value, c.sourceFields)
	}
	offset := 0
	for i := range columns {
		column := &columns[i]
		if !column.decode {
			if offset < len(data) {
				offset += skipPointValue(data[offset:])
			}
			continue
		}
		var value Value
		if offset < len(data) {
			var n int
			previous := c.source[column.name]
			if previous.Blob == nil {
				previous.Blob = column.blobBuffer
			}
			value, n = decodePointValueInto(data[offset:], previous)
			value = decorateTypedValue(value, column.kind, column.binary, column.collation, column.enums)
			offset += n
		} else {
			value = column.missingValue()
		}
		// NULL clears the visible value, while a bounded, exclusively private
		// buffer can survive for the next non-NULL row in this cursor.
		if !value.Null && value.Type == ColBlob {
			column.blobBuffer = nil
			if cap(value.Blob) <= 64<<10 {
				column.blobBuffer = value.Blob
			}
		}
		c.source[column.name] = value
		if column.aliasName != "" {
			c.source[column.aliasName] = value
		}
		if column.tableName != "" {
			c.source[column.tableName] = value
		}
	}
	return c.source
}

func cursorOrderColumn(stmt *SelectStmt, name string) string {
	for _, selected := range stmt.Columns {
		if selected.Alias != "" && strings.EqualFold(selected.Alias, name) {
			ref, ok := selected.Expr.(*ColumnRefExpr)
			if !ok {
				return ""
			}
			return coveringColumn(ref.Name, stmt.From, stmt.FromAlias)
		}
	}
	return coveringColumn(name, stmt.From, stmt.FromAlias)
}

func (c *RowCursor) nextPoint() ([]byte, bool, error) {
	for c.position < len(c.points) {
		if err := c.schema.checkInterrupt(); err != nil {
			return nil, false, err
		}
		if len(c.pointBatch) > 0 {
			point := c.pointBatch[0]
			c.pointBatch[0] = storage.PointValue{}
			c.pointBatch = c.pointBatch[1:]
			c.position++
			if point.Found {
				return point.Value, true, nil
			}
			continue
		}
		index := c.position
		if c.reverse {
			index = len(c.points) - c.position - 1
		}
		if c.position >= c.singleUntil && c.stmt.Limit != 1 && len(c.points)-c.position > 1 {
			size := min(32, len(c.points)-c.position)
			var keys [][]byte
			if c.reverse {
				keys = append([][]byte(nil), c.points[index-size+1:index+1]...)
				slices.Reverse(keys)
			} else {
				keys = c.points[index : index+size]
			}
			batch, fits, err := c.schema.schemaMultiGetBounded(keys, int(min(c.schema.memoryBudget()/4, 1<<20)))
			if err != nil {
				return nil, false, err
			}
			if fits {
				c.pointBatch = batch
				continue
			}
			c.singleUntil = c.position + size
		}
		c.position++
		value, found, err := c.schema.schemaGet(c.points[index])
		if found || err != nil {
			return value, found, err
		}
	}
	return nil, false, nil
}

func (c *RowCursor) decodeCursorRow(data []byte, columns []cursorSourceColumn, dst map[string]Value) (row, out map[string]Value) {
	if c.profile != nil {
		c.profile.Operators[c.profileID].BytesDecoded += int64(len(data))
	}
	if c.physical == nil {
		return c.decodeSourceRow(data, columns), dst
	}
	if c.condition == nil {
		out = decodePointRowInto(data, c.info, c.physical, dst)
		return out, out
	}
	out = decodePointProjectionInto(data, c.info, c.physical, dst, c.condition)
	return c.condition, out
}

func (c *RowCursor) nextSourceRow(dst map[string]Value) (row, out map[string]Value, found bool, err error) {
	if c.points != nil {
		data, found, err := c.nextPoint()
		if err != nil || !found {
			return nil, dst, false, err
		}
		row, out = c.decodeCursorRow(data, c.sourceColumns, dst)
		return row, out, true, nil
	}
	if c.fulltext && !c.fulltextOpened {
		c.fulltextOpened = true
		keys, used, err := c.schema.fulltextCandidates(c.stmt.Where, c.info)
		if err != nil {
			return nil, dst, false, err
		}
		if used {
			for key := range keys {
				c.points = append(c.points, []byte(key))
			}
			slices.SortFunc(c.points, bytes.Compare)
			return c.nextSourceRow(dst)
		} else {
			prefix := []byte(c.info.storagePrefix(c.info.Name))
			c.intervals = []coveringInterval{{prefix, prefixSuccessor(prefix)}}
		}
	}
	for {
		if err := c.schema.checkInterrupt(); err != nil {
			return nil, dst, false, err
		}
		if c.iterator == nil {
			if c.position >= len(c.intervals) {
				return nil, dst, false, nil
			}
			position := c.position
			if c.reverse {
				position = len(c.intervals) - 1 - position
			}
			interval := c.intervals[position]
			c.position++
			c.iterator = c.schema.newCursorRangeIterator(interval.lower, interval.upper, c.reverse)
			if c.profile != nil {
				c.profile.Operators[c.profileID].IteratorSeeks++
			}
		}
		if c.advance {
			if c.reverse {
				c.iterator.Prev()
			} else {
				c.iterator.Next()
			}
			c.advance = false
			if c.profile != nil {
				c.profile.Operators[c.profileID].IteratorAdvances++
			}
		}
		if c.iterator.Valid() {
			data := c.iterator.Value()
			c.advance = true
			columns := c.sourceColumns
			if c.indexPath != nil {
				if c.coveringColumns != nil && len(data) > 0 {
					if data[0] != 1 {
						return nil, dst, false, fmt.Errorf("invalid covering entry for %s", c.indexPath.index.Name)
					}
					data, columns = data[1:], c.coveringColumns
				} else {
					key, err := c.schema.accessIndexRowKey(c.indexPath, c.intervals[c.intervalPosition()], c.iterator.Key().UserKey, data)
					if err != nil {
						return nil, dst, false, err
					}
					data, found, err = c.schema.schemaGet(key)
					if err != nil {
						return nil, dst, false, err
					}
					if !found {
						return nil, dst, false, fmt.Errorf("missing row for index %s", c.indexPath.index.Name)
					}
				}
			}
			// Decode the borrowed payload before the next call advances.
			row, out = c.decodeCursorRow(data, columns, dst)
			return row, out, true, nil
		}
		err := storage.IteratorError(c.iterator)
		c.iterator.Close()
		c.iterator = nil
		if err != nil {
			return nil, dst, false, err
		}
	}
}

func (c *RowCursor) intervalPosition() int {
	if c.reverse {
		return len(c.intervals) - c.position
	}
	return c.position - 1
}
func (c *RowCursor) Columns() []ColumnDef {
	columns := append([]ColumnDef(nil), c.columns...)
	for i := range columns {
		columns[i].Default = nil
		columns[i].Check = nil
		columns[i].RefColumns = append([]string(nil), columns[i].RefColumns...)
		columns[i].EnumValues = slices.Clone(columns[i].EnumValues)
		columns[i].ConstraintNames = maps.Clone(columns[i].ConstraintNames)
	}
	return columns
}

// ColumnsComplete reports that Columns already contains complete catalog
// declaration metadata, with no remaining expression metadata validation. A
// caller can avoid a second Describe traversal in the same execution view.
// More complex expressions retain Describe's full validation and inference.
func (c *RowCursor) ColumnsComplete() bool { return c.columnsComplete }

func cursorCatalogProjection(stmt *SelectStmt, info *TableInfo, columns []ColumnDef) bool {
	for _, column := range stmt.Columns {
		if !column.Star {
			if _, ok := column.Expr.(*ColumnRefExpr); !ok {
				return false
			}
		}
	}
	for _, column := range columns {
		if column.SemanticType == TypeUnknown {
			return false
		}
	}
	return cursorCatalogPredicate(stmt.Where, info, 0)
}

// Only expression shapes whose metadata cannot add errors or parameter
// inference after validateQuery are eligible. Functions, casts, qualified/outer
// references and decimal literal inference keep the full Describe path.
func cursorCatalogPredicate(expression Expression, info *TableInfo, depth int) bool {
	if depth > 64 {
		return false
	}
	switch e := expression.(type) {
	case nil:
		return true
	case *ColumnRefExpr:
		for _, column := range info.Columns {
			if e.Name == column.Name {
				return true
			}
		}
	case *LiteralExpr:
		return e.Value.Type != ColDecimal && e.Value.NumericText == ""
	case *BinaryExpr:
		switch strings.ToUpper(e.Op) {
		case "AND", "OR", "=", "==", "!=", "<>", "<", "<=", ">", ">=", "IS", "IS NOT":
			return cursorCatalogPredicate(e.Left, info, depth+1) && cursorCatalogPredicate(e.Right, info, depth+1)
		}
	case *UnaryExpr:
		return strings.EqualFold(e.Op, "NOT") && cursorCatalogPredicate(e.Right, info, depth+1)
	case *InListExpr:
		if !cursorCatalogPredicate(e.Expr, info, depth+1) {
			return false
		}
		for _, item := range e.List {
			if !cursorCatalogPredicate(item, info, depth+1) {
				return false
			}
		}
		return true
	case *BetweenExpr:
		return cursorCatalogPredicate(e.Expr, info, depth+1) && cursorCatalogPredicate(e.Low, info, depth+1) && cursorCatalogPredicate(e.High, info, depth+1)
	}
	return false
}

// Next returns an independently owned row whose map and BLOBs remain valid
// after cursor movement and Close.
func (c *RowCursor) Next() (map[string]Value, bool, error) {
	return c.NextInto(nil)
}

// NextInto reads a row using dst and its BLOB buffers as exclusive scratch.
// The caller relinquishes all previous contents and aliases of dst. Pass nil,
// or use Next, to retain independently owned rows across calls. Returned values
// never alias storage pages or the cursor's private source and condition rows.
// Each BLOB buffer in dst must be independently owned, without aliases to
// another destination field.
func (c *RowCursor) NextInto(dst map[string]Value) (result map[string]Value, foundResult bool, resultErr error) {
	if c.closed {
		return nil, false, nil
	}
	if p := c.profile; p != nil {
		p.Operators[c.profileID].NextCalls++
		start := time.Now()
		defer func() {
			op := &p.Operators[c.profileID]
			elapsed := float64(time.Since(start)) / float64(time.Millisecond)
			op.ElapsedMS += elapsed
			if op.NextCalls == 1 {
				op.FirstNextMS = elapsed
			}
			if foundResult {
				op.RowsReturned++
			}
			if resultErr != nil {
				op.Error = resultErr.Error()
			} else if !foundResult {
				op.ExhaustionMS += elapsed
			}
		}()
	}
	if err := c.schema.checkInterrupt(); err != nil {
		c.Close()
		return nil, false, err
	}
	if c.stmt.Limit >= 0 && c.emitted >= c.stmt.Limit {
		c.Close()
		return nil, false, nil
	}
	out := dst
	for {
		if err := c.schema.checkInterrupt(); err != nil {
			c.Close()
			return nil, false, err
		}
		var row map[string]Value
		var found bool
		var err error
		row, out, found, err = c.nextSourceRow(out)
		if err != nil || !found {
			c.Close()
			return nil, false, err
		}
		if c.stmt.Where != nil {
			matches, err := c.schema.evalCondition(c.stmt.Where, row)
			if err != nil {
				c.Close()
				return nil, false, err
			}
			if !matches {
				continue
			}
		}
		if c.skipped < c.stmt.Offset {
			c.skipped++
			continue
		}
		if c.physical == nil {
			if out == nil {
				out = make(map[string]Value, len(c.columns))
			}
			for name := range out {
				if !slices.ContainsFunc(c.columns, func(col ColumnDef) bool { return col.Name == name }) {
					delete(out, name)
				}
			}
			for i, col := range c.columns {
				value := row[col.Name]
				if i < len(c.expressions) {
					value, err = c.schema.evalExpr(c.expressions[i].expr, row)
					if err != nil {
						c.Close()
						return nil, false, err
					}
				}
				if !value.Null && value.Type == ColBlob {
					buffer := out[col.Name].Blob
					value.Blob = append(buffer[:0], value.Blob...)
					if value.Blob == nil {
						value.Blob = []byte{}
					}
				}
				out[col.Name] = value
			}
		}
		// Selected fields belong to the caller, including when the caller
		// switches destinations on its next call. Retain only private fields.
		if c.condition != nil {
			for _, col := range c.physical.pointDecodeMetadata {
				if col.project {
					delete(c.condition, col.name)
				}
			}
		}
		c.emitted++
		return out, true, nil
	}
}
func (c *RowCursor) Close() {
	if !c.closed {
		c.closed = true
		if c.iterator != nil {
			c.iterator.Close()
			c.iterator = nil
		}
		c.source, c.condition = nil, nil
		c.sourceColumns, c.coveringColumns = nil, nil
		c.pointBatch = nil
		c.schema.clearSelectCaches()
	}
}

func cursorExpressionSafe(s *Schema, expression Expression) bool {
	_, safe := s.expressionDependencies(expression)
	if !safe {
		return false
	}
	_ = walkExpression(expression, func(e Expression) (bool, error) {
		switch e.(type) {
		case *SubqueryExpr, *ExistsExpr:
			safe = false
			return true, nil
		}
		return false, nil
	})
	return safe
}
