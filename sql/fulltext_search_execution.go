package sql

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"slopdb/storage"
)

const fulltextScoreColumn = "\x00fulltext_score"

type postingCursor struct {
	iterator storage.Iterator
	prefix   []byte
	position int
}

func (c postingCursor) document() []byte {
	return c.iterator.Key().UserKey[len(c.prefix):]
}

type postingHeap []postingCursor

func (h postingHeap) Len() int { return len(h) }
func (h postingHeap) Less(i, j int) bool {
	return bytes.Compare(h[i].document(), h[j].document()) < 0
}
func (h postingHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *postingHeap) Push(v any)   { *h = append(*h, v.(postingCursor)) }
func (h *postingHeap) Pop() any {
	n := len(*h) - 1
	c := (*h)[n]
	(*h)[n] = postingCursor{}
	*h = (*h)[:n]
	return c
}

// Merge visible term ranges in row-key order. Hits are indexed by distinct
// term; scoring visits the original terms to preserve duplicates and rounding.
func (s *Schema) walkNaturalPostings(binding fulltextBinding, q *fulltextQuery, words []string, visit func(string, []uint64) error) error {
	var h postingHeap
	var opened []storage.Iterator
	defer func() {
		for _, it := range opened {
			it.Close()
		}
	}()
	for i, word := range words {
		prefix := fulltextPostingPrefix(binding.index, word)
		it := s.newBorrowedRangeReader(prefix, prefixSuccessor(prefix), false, "FulltextPostings")
		opened = append(opened, it)
		if err := storage.IteratorError(it); err != nil {
			return err
		}
		if it.Valid() {
			heap.Push(&h, postingCursor{it, prefix, i})
		}
	}
	hits := make([]uint64, len(words))
	for h.Len() > 0 {
		if err := s.checkInterrupt(); err != nil {
			return err
		}
		key := string(h[0].document())
		if !strings.HasPrefix(key, binding.table.storagePrefix(binding.table.Name)) {
			return fmt.Errorf("malformed FULLTEXT document key")
		}
		clear(hits)
		for h.Len() > 0 && key == string(h[0].document()) {
			c := heap.Pop(&h).(postingCursor)
			value := c.iterator.Value()
			if err := validateFulltextPositions(value); err != nil {
				return err
			}
			hits[c.position], _ = binary.Uvarint(value)
			c.iterator.Next()
			if err := storage.IteratorError(c.iterator); err != nil {
				return err
			}
			if c.iterator.Valid() {
				heap.Push(&h, c)
			}
		}
		if _, changed := s.txLatest[key]; changed {
			// A write at the current mutation view can leave an older
			// snapshot's posting visible. Revalidate these keys only.
			data, found, err := s.schemaGet([]byte(key))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			finish := s.ProfileOperator("FulltextDocumentAnalyzer", binding.table.Name)
			err = s.countChangedFulltextHits(binding, q, decodeRow(data, binding.table), words, hits)
			if finish != nil {
				finish(1, 1, err)
			}
			if err != nil {
				return err
			}
			matched := false
			for _, count := range hits {
				matched = matched || count != 0
			}
			if !matched {
				continue
			}
		}
		if err := visit(key, hits); err != nil {
			return err
		}
	}
	return nil
}

func (s *Schema) countChangedFulltextHits(binding fulltextBinding, q *fulltextQuery, row map[string]Value, terms []string, hits []uint64) error {
	clear(hits)
	positions := make(map[string]int, len(terms))
	for i, word := range terms {
		positions[word] = i
	}
	for _, name := range binding.index.columnNames() {
		if v := row[name]; !v.Null {
			words, err := q.analysis.words(v.String(), s.memoryBudget())
			if err != nil {
				return err
			}
			for _, word := range words {
				if i, ok := positions[word]; ok {
					hits[i]++
				}
			}
		}
	}
	return nil
}

// TF-IDF needs complete document frequencies before any candidate is scored.
// Spool the counts in row order during that scan and reuse them for scoring.
// The usual term-frequency and filter-only paths can visit candidates directly.
func (s *Schema) walkNaturalCounts(binding fulltextBinding, q *fulltextQuery, words []string, scored bool, visit func(string, []uint64) error) error {
	if !scored || q.corpusReady || q.analysis.config.Ranking == "term_frequency" {
		return s.walkNaturalPostings(binding, q, words, visit)
	}
	if err := s.countFulltextDocuments(q, binding); err != nil {
		return err
	}
	counts := newSpillSorter(s, func(a, b spillRecord) bool { return a.Seq < b.Seq })
	defer counts.close()
	var seq int64
	err := s.walkNaturalPostings(binding, q, words, func(key string, hits []uint64) error {
		values := make([]Value, len(words))
		for i, count := range hits {
			if count != 0 {
				q.frequency[words[i]]++
			}
			values[i] = NewUnsignedValue(count)
		}
		err := counts.addRecord(spillRecord{Key: key, Seq: seq, Order: values})
		seq++
		return err
	})
	if err != nil {
		return err
	}
	q.corpusReady = true
	hits := make([]uint64, len(words))
	return counts.walk(func(rec spillRecord) error {
		for i, v := range rec.Order {
			hits[i] = uint64(v.Int)
			if v.Type == ColUnsigned {
				hits[i] = v.Uint
			}
		}
		return visit(rec.Key, hits)
	})
}

type fulltextInput struct {
	info   *TableInfo
	alias  string
	pk     ColumnDef
	prefix string
}

func makeFulltextInput(info *TableInfo, alias string) fulltextInput {
	if alias == "" {
		alias = info.Name
	}
	input := fulltextInput{info: info, alias: alias, prefix: info.storagePrefix(info.Name)}
	if len(info.PKColumns) == 1 {
		for _, column := range info.Columns {
			if column.Name == info.PKColumns[0] && column.ColType == ColInteger && !column.Unsigned {
				input.pk = column
				break
			}
		}
	}
	return input
}

func (input fulltextInput) id(key string) (Value, error) {
	v, ok := decodeClusteredInteger(key, input.prefix)
	if !ok {
		return Value{}, fmt.Errorf("malformed integer clustered key for %s", input.info.Name)
	}
	return decorateColumnValue(v, input.pk), nil
}

func (input fulltextInput) needsRow(needed map[string]bool) bool {
	for _, column := range input.info.Columns {
		if column.Name != input.pk.Name && (needed[column.Name] || needed[input.alias+"."+column.Name]) {
			return true
		}
	}
	return false
}

func (input fulltextInput) addValues(row map[string]Value, needed map[string]bool, physical map[string]Value, id Value) {
	for _, column := range input.info.Columns {
		name := column.Name
		qualified := input.alias + "." + name
		if needed[name] || needed[qualified] {
			v := id
			if physical != nil {
				v = physical[name]
			}
			row[qualified] = v
			if _, exists := row[name]; !exists {
				row[name] = v
			}
		}
	}
}

func (s *Schema) fillFulltextRow(doc, page fulltextInput, key string, row map[string]Value, needed map[string]bool, verifyPage bool) (bool, error) {
	id := NewNullValue()
	if doc.pk.Name != "" {
		var err error
		id, err = doc.id(key)
		if err != nil {
			return false, err
		}
	}
	var document, pageRow map[string]Value
	if page.info != nil && (verifyPage || page.needsRow(needed)) {
		pageKey := appendClusteredValue([]byte(page.prefix), id)
		operator := "FulltextJoinProbe"
		if !verifyPage {
			operator = "FulltextPageRead"
		}
		finish := s.ProfileOperator(operator, page.info.Name)
		data, found, err := s.schemaGet(pageKey)
		if finish != nil {
			var matches int64
			if found {
				matches = 1
			}
			finish(1, matches, err)
		}
		if err != nil || !found {
			return false, err
		}
		if page.needsRow(needed) {
			pageRow = decodeRow(data, page.info)
		}
	}
	if doc.needsRow(needed) {
		finish := s.ProfileOperator("FulltextBodyRead", doc.info.Name)
		data, found, err := s.schemaGet([]byte(key))
		if finish != nil {
			op := &s.profile.Operators[s.profile.parent()]
			op.BytesRead += int64(len(data))
			var rows int64
			if found {
				rows = 1
			}
			finish(1, rows, err)
		}
		if err != nil || !found {
			return false, err
		}
		document = decodeRow(data, doc.info)
	}
	doc.addValues(row, needed, document, id)
	if page.info != nil {
		page.addValues(row, needed, pageRow, decorateColumnValue(id, page.pk))
	}
	return true, nil
}

func directFulltextTerm(expr Expression) *FuncCallExpr {
	if cmp, ok := expr.(*BinaryExpr); ok && cmp.Op == ">" {
		if z, ok := cmp.Right.(*LiteralExpr); ok && !z.Value.Null && isNumeric(z.Value) && ValueCompare(z.Value, NewIntValue(0)) == 0 {
			expr = cmp.Left
		}
	}
	f, _ := expr.(*FuncCallExpr)
	if f != nil && f.Name == fulltextFunction {
		return f
	}
	return nil
}

func naturalSearchValue(f *FuncCallExpr) (Value, bool) {
	if len(f.Args) < 3 {
		return Value{}, false
	}
	mode, ok := f.Args[len(f.Args)-1].(*LiteralExpr)
	term, bound := f.Args[len(f.Args)-2].(*LiteralExpr)
	if !ok || !bound || mode.Value.Text != "NATURAL" {
		return Value{}, false
	}
	return term.Value, true
}

func matchFulltextInput(f *FuncCallExpr, owners map[string]int, owner int) bool {
	seen := make(map[string]bool, len(f.Args)-2)
	for _, e := range f.Args[:len(f.Args)-2] {
		column, ok := e.(*ColumnRefExpr)
		if !ok {
			return false
		}
		name, found := owners[column.Name]
		if !found || name != owner {
			return false
		}
		base := column.Name[strings.LastIndexByte(column.Name, '.')+1:]
		if seen[base] {
			return false
		}
		seen[base] = true
	}
	return true
}

type naturalFulltextPlan struct {
	predicate *FuncCallExpr
	binding   fulltextBinding
	doc, page fulltextInput
	output    []selectExprCol
	order     []OrderByClause
	residual  Expression
	needScore bool
	countOnly bool
}

// This access path covers simple base-table reads and one-to-one integer PK
// inner joins. Unsupported projections, predicates and join shapes use the
// general executor. Private writes revalidate affected posting keys.
func (s *Schema) planNaturalFulltext(stmt *SelectStmt, info *TableInfo, projection []selectExprCol, columns []ColumnDef, duplicate, windowed bool) (*naturalFulltextPlan, error) {
	countOnly := false
	if len(projection) == 1 && len(stmt.OrderBy) == 0 {
		if f, ok := projection[0].expr.(*FuncCallExpr); ok && f.Name == "COUNT" && !f.Distinct && len(f.Args) == 1 {
			if arg, ok := f.Args[0].(*ColumnRefExpr); ok && arg.Name == "*" {
				countOnly = true
			}
		}
	}
	if info == nil || stmt.FromExpr != nil || stmt.Virtual != nil || stmt.Lock != nil || stmt.trackRows ||
		stmt.Distinct || stmt.CalcFoundRows || stmt.SelectAll || duplicate || windowed || s.outerRow != nil ||
		stmt.Having != nil || len(stmt.GroupBy) > 0 || !countOnly && hasAggregates(stmt) ||
		len(stmt.Joins) > 1 || len(projection) != len(columns) || !hasFulltextCondition(stmt.Where) {
		return nil, nil
	}
	inputs := []fulltextInput{makeFulltextInput(info, stmt.FromAlias)}
	if len(stmt.Joins) == 1 {
		join := stmt.Joins[0]
		right := s.tables[join.Table]
		if right == nil || right == info || join.Type != "INNER" || join.Subquery != nil || len(join.Using) != 0 {
			return nil, nil
		}
		inputs = append(inputs, makeFulltextInput(right, join.Alias))
		if inputs[0].pk.Name == "" || inputs[1].pk.Name == "" || inputs[0].alias == inputs[1].alias {
			return nil, nil
		}
		eq, ok := join.On.(*BinaryExpr)
		if !ok || eq.Op != "=" {
			return nil, nil
		}
		a, aok := eq.Left.(*ColumnRefExpr)
		b, bok := eq.Right.(*ColumnRefExpr)
		first := inputs[0].alias + "." + inputs[0].pk.Name
		second := inputs[1].alias + "." + inputs[1].pk.Name
		if !aok || !bok || !((a.Name == first && b.Name == second) || (a.Name == second && b.Name == first)) {
			return nil, nil
		}
	}
	owners := map[string]int{fulltextScoreColumn: 0}
	for i, input := range inputs {
		for _, column := range input.info.Columns {
			if _, ok := owners[column.Name]; ok {
				owners[column.Name] = -1
			} else {
				owners[column.Name] = i
			}
			owners[input.alias+"."+column.Name] = i
		}
	}
	bindingFor := func(f *FuncCallExpr) fulltextBinding {
		if binding, ok := s.fulltextBindings[f]; ok {
			return binding
		}
		table, index, _ := s.resolveFulltextIndex(f, stmt)
		return fulltextBinding{table, index}
	}
	var predicate *FuncCallExpr
	var residual Expression
	owner := -1
	for _, term := range andTerms(stmt.Where) {
		f := directFulltextTerm(term)
		if f != nil && predicate == nil {
			if _, ok := naturalSearchValue(f); ok {
				binding := bindingFor(f)
				for i, input := range inputs {
					if binding.table == input.info && matchFulltextInput(f, owners, i) {
						owner, predicate = i, f
						break
					}
				}
				if predicate != nil {
					continue
				}
			}
		}
		residual = booleanAnd(residual, term)
	}
	if predicate == nil {
		return nil, nil
	}
	binding := bindingFor(predicate)
	term, _ := naturalSearchValue(predicate)
	doc := inputs[owner]
	var page fulltextInput
	if len(inputs) == 2 {
		page = inputs[1-owner]
	}
	needScore := false
	rewrite := func(e Expression, aliases map[string]Expression) Expression {
		out, _ := mapExpression(e, func(x Expression) (Expression, bool, error) {
			if c, ok := x.(*ColumnRefExpr); ok && aliases[c.Name] != nil {
				return aliases[c.Name], true, nil
			}
			f, ok := x.(*FuncCallExpr)
			if !ok || f.Name != fulltextFunction {
				return x, false, nil
			}
			v, ok := naturalSearchValue(f)
			if ok && v.Null == term.Null && fullTextInput(v) == fullTextInput(term) &&
				bindingFor(f) == binding && matchFulltextInput(f, owners, owner) {
				needScore = true
				return &ColumnRefExpr{Name: fulltextScoreColumn}, true, nil
			}
			return x, true, nil
		})
		return out
	}
	residual = rewrite(residual, nil)
	if !safeOuterJoinCondition(residual, owners) {
		return nil, nil
	}
	output := append([]selectExprCol(nil), projection...)
	aliases := make(map[string]Expression, len(output))
	for i := range output {
		if countOnly {
			break
		}
		output[i].expr = rewrite(output[i].expr, nil)
		if !safeOuterJoinCondition(output[i].expr, owners) {
			return nil, nil
		}
		aliases[output[i].name] = output[i].expr
	}
	order := append([]OrderByClause(nil), stmt.OrderBy...)
	for i, entry := range order {
		if lit, ok := entry.Expr.(*LiteralExpr); ok && !lit.BoundParameter && !lit.Value.Null && lit.Value.Type == ColInteger {
			if lit.Value.Int < 1 || lit.Value.Int > int64(len(columns)) {
				return nil, fmt.Errorf("ORDER BY position out of range")
			}
			entry.Expr = &ColumnRefExpr{Name: columns[lit.Value.Int-1].Name}
		}
		order[i].Expr = rewrite(entry.Expr, aliases)
		if !safeOuterJoinCondition(order[i].Expr, owners) {
			return nil, nil
		}
	}
	return &naturalFulltextPlan{predicate: predicate, binding: binding, doc: doc, page: page,
		output: output, order: order, residual: residual, needScore: needScore, countOnly: countOnly}, nil
}

func (s *Schema) selectNaturalFulltext(stmt *SelectStmt, info *TableInfo, projection []selectExprCol, columns []ColumnDef, duplicate, windowed bool) (result []map[string]Value, used bool, err error) {
	plan, err := s.planNaturalFulltext(stmt, info, projection, columns, duplicate, windowed)
	if err != nil || plan == nil {
		return nil, err != nil, err
	}
	predicate, binding := plan.predicate, plan.binding
	doc, page := plan.doc, plan.page
	output, order, residual, needScore := plan.output, plan.order, plan.residual, plan.needScore
	if stmt.Limit == 0 || plan.countOnly && stmt.Offset > 0 {
		return nil, true, nil
	}
	countResult := func(count int64) []map[string]Value {
		return []map[string]Value{{output[0].name: NewIntValue(count)}}
	}
	q, err := s.compiledFulltextQuery(predicate, binding, nil)
	if err != nil {
		return nil, true, err
	}
	if q == nil || len(q.terms) == 0 {
		if plan.countOnly {
			return countResult(0), true, nil
		}
		return nil, true, nil
	}
	words, positions := fulltextTermPositions(q)
	if len(words) > 64 {
		return nil, false, nil
	}
	collect := func(needed map[string]bool, expr Expression) {
		names, _ := s.expressionDependencies(expr)
		for _, name := range names {
			needed[name] = true
		}
	}
	stage, selected := make(map[string]bool), make(map[string]bool)
	collect(stage, residual)
	for _, entry := range order {
		collect(stage, entry.Expr)
	}
	for _, column := range output {
		collect(selected, column.expr)
		if len(order) == 0 {
			collect(stage, column.expr)
		}
	}
	project := func(row map[string]Value) error {
		projected := make(map[string]Value, len(output))
		for _, column := range output {
			v, err := s.evalExpr(column.expr, row)
			if err != nil {
				return err
			}
			projected[column.name] = v
		}
		result = append(result, projected)
		return nil
	}

	var ordered *orderedRows
	var accepted, candidates int64
	if len(order) > 0 {
		ordered = newOrderedRows(s, order, limitWindow(stmt.Limit, stmt.Offset))
		defer ordered.sorter.close()
	}
	candidate := make(map[string]Value, len(stage)+1)
	finish := s.ProfileOperator("FulltextIndex", doc.info.Name)
	err = s.walkNaturalCounts(binding, q, words, needScore, func(key string, hits []uint64) error {
		candidates++
		clear(candidate)
		if needScore {
			scoreProfile := s.ProfileOperator("FulltextScore", doc.info.Name)
			score := 0.0
			var err error
			if binding.index.FulltextVersion == fieldFulltextIndexVersion {
				score, err = s.scoreFulltextPostingFields(q, binding, doc, predicate, key, words, hits)
			} else {
				for _, t := range q.terms {
					word := t.words[0]
					score += q.termScore(word, hits[positions[word]])
				}
			}
			if scoreProfile != nil {
				scoreProfile(1, 1, err)
			}
			if err != nil {
				return err
			}
			candidate[fulltextScoreColumn] = NewRealValue(score)
		}
		ok, err := s.fillFulltextRow(doc, page, key, candidate, stage, true)
		if err != nil || !ok {
			return err
		}
		if residual != nil {
			ok, err = s.evalCondition(residual, candidate)
			if err != nil || !ok {
				return err
			}
		}
		seq := accepted
		accepted++
		if plan.countOnly {
			return nil
		}
		if ordered != nil {
			operator := "TopK"
			if ordered.spilling {
				operator = "ExternalSort"
			}
			finish := s.ProfileOperator(operator, doc.info.Name)
			keys, err := s.evaluateOrderKeys(order, candidate)
			if err == nil {
				// Qualification is complete. Retain the row identity, score
				// and keys; decode projected payloads for the winners.
				row := map[string]Value{fulltextScoreColumn: candidate[fulltextScoreColumn]}
				err = ordered.add(spillRecord{Row: row, Key: key, Seq: seq, Order: keys})
			}
			if finish != nil {
				finish(1, 0, err)
			}
			return err
		}
		if seq >= stmt.Offset {
			if err := project(candidate); err != nil {
				return err
			}
			if stmt.Limit >= 0 && int64(len(result)) >= stmt.Limit {
				return errAccessStop
			}
		}
		return nil
	})
	if errors.Is(err, errAccessStop) {
		err = nil
	}
	if finish != nil {
		finish(candidates, accepted, err)
	}
	if err == nil && plan.countOnly {
		return countResult(accepted), true, nil
	}
	if err != nil || ordered == nil {
		return result, true, err
	}
	operator := "TopK"
	if stmt.Limit < 0 || ordered.spilling {
		operator = "ExternalSort"
	}
	if finish := s.ProfileOperator(operator, doc.info.Name); finish != nil {
		s.profile.Operators[s.profile.parent()].PeakBufferedRows = ordered.peak
		defer func() { finish(0, int64(len(result)), err) }()
	}
	var position int64
	err = ordered.walk(func(rec spillRecord) error {
		position++
		if position <= stmt.Offset {
			return nil
		}
		ok, err := s.fillFulltextRow(doc, page, rec.Key, rec.Row, selected, false)
		if err != nil || !ok {
			return err
		}
		if err := project(rec.Row); err != nil {
			return err
		}
		if stmt.Limit >= 0 && int64(len(result)) >= stmt.Limit {
			return errAccessStop
		}
		return nil
	})
	if errors.Is(err, errAccessStop) {
		err = nil
	}
	return result, true, err
}
