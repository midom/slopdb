package sql

import (
	"fmt"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
)

// PreparedQuery keeps an immutable parsed template. Each execution borrows its
// own AST and literal cells; binding neither reparses SQL nor shares mutable
// argument values between concurrent executions. Each private tree also retains
// compiled execution structure, invalidated against the current catalog and
// statistics; runtime bounds and costs use current arguments and snapshots.
type PreparedQuery struct {
	dialect    Dialect
	template   Statement
	reparse    func() Statement
	selectOnly bool
	namespaces namespaceRequirements
	count      int
	pooled     bool
	pool       sync.Pool
	// Assign a counter shard only when building a private AST, never on a hit.
	nextCounter atomic.Uint64
	counters    [preparedCounterShards]preparedCounter
}

// LocalInspection reports whether execution can inspect only session/runtime
// state. The immutable template can be classified without binding or copying.
func (q *PreparedQuery) LocalInspection(dialects ...Dialect) bool {
	return IsLocalInspectionStatement(q.templateStatement(), dialects...)
}

const preparedCounterShards = 128

type preparedCounter struct {
	builds  atomic.Uint64
	hits    atomic.Uint64
	padding [48]byte
}

// Prepare accepts one statement and anonymous positional '?' parameters in
// value expressions and LIMIT/OFFSET. Schema definitions cannot contain bound
// parameters because their expression SQL must survive database reopening.
func Prepare(query string) (*PreparedQuery, error) {
	return PrepareWithOptions(query, ParseOptions{})
}

// PrepareRetainedWithOptions gives a serialized owner a binding on the freshly
// parsed tree. The immutable metadata tree is only reparsed if a caller asks
// for metadata or creates an additional binding.
func PrepareRetainedWithOptions(query string, options ParseOptions) (*PreparedQuery, *PreparedBinding, error) {
	q, err := PrepareWithOptions(query, options)
	if err != nil {
		return nil, nil, err
	}
	binding := q.NewBinding()
	if q.pooled {
		b := q.makeBound(q.template, true)
		b.retained = binding
		binding.bound = b
		q.template = nil
		q.reparse = sync.OnceValue(func() Statement {
			// The input has already passed the identical parser and options.
			p := &Parser{tok: NewTokenizerWithOptions(query, options), parameters: true}
			statements, _ := p.parse()
			return statements[0]
		})
	}
	return q, binding, nil
}

func (q *PreparedQuery) templateStatement() Statement {
	if q.reparse != nil {
		return q.reparse()
	}
	return q.template
}

func PrepareWithOptions(query string, options ParseOptions) (*PreparedQuery, error) {
	p := &Parser{tok: NewTokenizerWithOptions(query, options), parameters: true}
	statements, err := p.parse()
	if err != nil {
		return nil, err
	}
	if len(statements) != 1 {
		return nil, fmt.Errorf("Prepare requires exactly one statement")
	}
	// Identifiers and aliases are not parameter positions. Some dialect parsing
	// paths consume a name without parsePrimary, so check for swallowed markers.
	t := NewTokenizerWithOptions(query, options)
	markers := 0
	for tok := t.Next(); tok.Type != TokEOF; tok = t.Next() {
		if tok.Type == TokParameter {
			markers++
		}
	}
	if markers != p.parameterCount {
		return nil, fmt.Errorf("parameters are allowed only in value expressions and LIMIT/OFFSET")
	}
	q := &PreparedQuery{template: statements[0], count: p.parameterCount, pooled: reusableStatement(statements[0]), dialect: options.dialect}
	if q.count > 0 && !q.pooled {
		return nil, fmt.Errorf("parameters are not supported in schema definitions")
	}
	q.namespaces = compileNamespaceRequirements(q.template)
	switch stmt := q.template.(type) {
	case *SelectStmt:
		q.selectOnly = true
		q.namespaces.rootRead = preparedSelectEligible(stmt)
	case *UnionStmt:
		q.selectOnly = true
	}

	q.pool.New = func() any { return q.newBound() }
	return q, nil
}

func reusableStatement(stmt Statement) bool {
	switch s := stmt.(type) {
	case *SessionVariableStmt, *SelectStmt, *InsertStmt, *UpdateStmt, *DeleteStmt, *UnionStmt, *ReplicationPositionStmt, *ReadBarrierStmt, *SetIsolationStmt, *SetConstraintsStmt,
		*ShowStmt, *PragmaStmt, *BeginStmt, *CommitStmt, *RollbackStmt,
		*SavepointStmt, *ReleaseStmt:
		return true
	case *ExplainStmt:
		return reusableStatement(s.Stmt)
	}
	return false
}

func (q *PreparedQuery) NumInput() int { return q.count }

// IsSelect reports whether the prepared statement returns a SELECT result.
func (q *PreparedQuery) IsSelect() bool { return q.selectOnly }

type limitBinding struct {
	value  *int64
	index  int
	offset bool
}

// BoundQuery belongs to one execution until Release. Its AST must not be
// retained or modified by the caller after release.
type BoundQuery struct {
	metadata   bool
	retained   *PreparedBinding
	query      *PreparedQuery
	statements []Statement
	literals   []*LiteralExpr
	limits     []limitBinding
}

// PreparedBinding retains one private execution tree across garbage collections.
// It is intended for serialized owners such as a SQL session or protocol
// connection. It must not be used concurrently. Release each returned BoundQuery
// before binding again; Release clears argument values but retains plan storage.
// Database-wide concurrent callers should continue to use PreparedQuery.Bind.
type PreparedBinding struct {
	query  *PreparedQuery
	bound  *BoundQuery
	active bool
}

func (q *PreparedQuery) NewBinding() *PreparedBinding { return &PreparedBinding{query: q} }

func (p *PreparedBinding) Bind(args []Value) (*BoundQuery, error) {
	if p.active {
		return nil, fmt.Errorf("prepared binding is still in use")
	}
	if len(args) != p.query.count {
		return nil, fmt.Errorf("expected %d arguments, got %d", p.query.count, len(args))
	}
	// Schema statements are intentionally cloned per execution; their ASTs can
	// be rewritten during DDL and must never retain that mutable state.
	if !p.query.pooled {
		return p.query.Bind(args)
	}
	if p.bound == nil {
		p.bound = p.query.newBound()
		p.bound.retained = p
	}
	p.active = true
	return p.bound.bind(args)
}

func (q *PreparedQuery) Bind(args []Value) (*BoundQuery, error) {
	if len(args) != q.count {
		return nil, fmt.Errorf("expected %d arguments, got %d", q.count, len(args))
	}
	var b *BoundQuery
	if q.pooled {
		b = q.pool.Get().(*BoundQuery)
	} else {
		b = q.newBound()
	}
	return b.bind(args)
}

func (b *BoundQuery) bind(args []Value) (*BoundQuery, error) {
	for _, limit := range b.limits {
		v := args[limit.index]
		if v.Null && b.query.dialect == DialectPostgreSQL {
			*limit.value = -1
			if limit.offset {
				*limit.value = 0
			}
			continue
		}
		if !v.Null && v.Type == ColUnsigned && b.query.dialect == DialectMySQL {
			*limit.value = int64(min(v.Uint, uint64(math.MaxInt64)))
			continue
		}
		if v.Null || v.Type != ColInteger {
			b.Release()
			return nil, fmt.Errorf("LIMIT/OFFSET argument %d must be an integer", limit.index+1)
		}
		if v.Int < 0 && b.query.dialect != DialectNative {
			b.Release()
			return nil, negativePaginationError(limit.offset)
		}
		*limit.value = v.Int
		if limit.offset && *limit.value < 0 {
			*limit.value = 0
		}
	}
	for i, literal := range b.literals {
		if literal != nil {
			literal.Value = args[i]
			literal.Value.HexLiteral = false
		}
	}
	return b, nil
}

func (b *BoundQuery) Statements() []Statement { return b.statements }

func (b *BoundQuery) Release() {
	for _, statement := range b.statements {
		switch st := statement.(type) {
		case *SelectStmt:
			if st.prepared != nil {
				st.prepared.releaseValues()
			}
		case *UpdateStmt:
			if st.prepared != nil {
				st.prepared.releaseValues()
			}
		case *InsertStmt:
			if st.prepared != nil {
				st.prepared.releaseValues()
			}
		}
	}
	for _, literal := range b.literals {
		if literal != nil {
			literal.Value = Value{}
		}
	}
	if b.retained != nil {
		b.retained.active = false
	} else if b.query.pooled {
		b.query.pool.Put(b)
	}
}

func (q *PreparedQuery) newBound() *BoundQuery {
	return q.makeBound(q.templateStatement(), false)
}

func (q *PreparedQuery) makeBound(stmt Statement, owned bool) *BoundQuery {
	b := &BoundQuery{query: q, literals: make([]*LiteralExpr, q.count)}
	counter := &q.counters[(q.nextCounter.Add(1)-1)%preparedCounterShards]
	if owned {
		b.bindOwnedTree(reflect.ValueOf(stmt))
	} else {
		stmt = b.clone(reflect.ValueOf(stmt)).Interface().(Statement)
	}
	switch st := stmt.(type) {
	case *SelectStmt:
		if preparedSelectEligible(st) {
			st.prepared = &preparedExecutionPlan{owner: q, counter: counter, where: st.Where, fromAlias: st.FromAlias}
		}
	case *UpdateStmt:
		if st.With == nil {
			st.prepared = &preparedExecutionPlan{owner: q, counter: counter, where: st.Where}
		}
	case *InsertStmt:
		if st.With == nil {
			st.prepared = &preparedExecutionPlan{owner: q, counter: counter}
		}
	}
	b.statements = []Statement{stmt}
	return b
}

// The parser just created this tree and no other owner can observe it.
func (b *BoundQuery) bindOwnedTree(value reflect.Value) {
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return
		}
		if parameter, ok := value.Interface().(*ParameterExpr); ok {
			value.Set(reflect.ValueOf(b.parameterCell(parameter.Index)))
		} else {
			b.bindOwnedTree(value.Elem())
		}
	case reflect.Pointer:
		if !value.IsNil() {
			b.bindOwnedTree(value.Elem())
			b.captureLimits(value.Elem())
		}
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			if field := value.Field(i); field.CanSet() {
				b.bindOwnedTree(field)
			}
		}
	case reflect.Slice:
		for i := 0; i < value.Len(); i++ {
			b.bindOwnedTree(value.Index(i))
		}
	}
}

func (b *BoundQuery) parameterCell(index int) *LiteralExpr {
	if b.literals[index] == nil {
		b.literals[index] = &LiteralExpr{BoundParameter: true}
	}
	return b.literals[index]
}

func (b *BoundQuery) captureLimits(value reflect.Value) {
	if value.Kind() != reflect.Struct {
		return
	}
	for _, name := range []string{"Limit", "Offset"} {
		param := value.FieldByName(name + "Param")
		if param.IsValid() && param.Int() > 0 {
			b.limits = append(b.limits, limitBinding{value: value.FieldByName(name).Addr().Interface().(*int64), index: int(param.Int()) - 1, offset: name == "Offset"})
		}
	}
}

// Reflection is confined to building a private tree on a pool miss (and cold
// DDL executions). The hot binding path only fills precomputed literal/limit
// addresses, so its cost is proportional to the number of arguments.
func (b *BoundQuery) clone(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(b.clone(v.Elem()))
		return out
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		if parameter, ok := v.Interface().(*ParameterExpr); ok {
			if b.metadata || b.query == nil {
				copy := *parameter
				return reflect.ValueOf(&copy)
			}
			return reflect.ValueOf(b.parameterCell(parameter.Index))
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(b.clone(v.Elem()))
		b.captureLimits(out.Elem())
		return out
	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := 0; i < v.NumField(); i++ {
			if out.Field(i).CanSet() {
				out.Field(i).Set(b.clone(v.Field(i)))
			}
		}
		return out
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := 0; i < v.Len(); i++ {
			out.Index(i).Set(b.clone(v.Index(i)))
		}
		return out
	}
	return v
}

// MetadataStatement returns an owned AST with unknown parameter nodes intact.
// It never borrows a mutable execution tree or populates the hot execution pool.
func (q *PreparedQuery) MetadataStatement() Statement {
	b := &BoundQuery{query: q, metadata: true}
	return b.clone(reflect.ValueOf(q.templateStatement())).Interface().(Statement)
}
