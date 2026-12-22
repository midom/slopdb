package sql

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
)

const namespacesPrefix = "\x00__namespaces_v1__"

// SplitSchemaName separates canonical catalog names. Legacy unqualified objects
// belong to main; virtual namespaces share that database's object allocator/LSM.
func SplitSchemaName(name string) (schema, object string) {
	if a, b, ok := strings.Cut(name, "."); ok {
		return a, b
	}
	return "main", name
}
func namespaceObject(schema, name string) string {
	if schema == "main" {
		return name
	}
	return schema + "." + name
}
func (s *Schema) namespaceAlias(name string) string {
	name = strings.ToLower(name)
	if canonical := s.schemaAliases[name]; canonical != "" {
		return canonical
	}
	if options, ok := MySQLSession(s.ctx); ok {
		root := options.RootDatabase
		if root == "" && !s.namespaces[options.Database] {
			root = options.Database
		}
		if strings.EqualFold(root, name) {
			return "main"
		}
	}
	if _, mysqlSpecific := MySQLSession(s.ctx); !mysqlSpecific && s.expressionMySQL() {
		if options, ok := SessionContextFrom(s.ctx); ok && options.Database != "" && !s.namespaces[options.Database] && strings.EqualFold(options.Database, name) {
			return "main"
		}
	}
	return s.ExpressionDialect().NamespacePolicy().Resolve(name)
}
func (s *Schema) CurrentSchema() string {
	if s.defaultSchema == "" {
		return "main"
	}
	return s.defaultSchema
}
func (s *Schema) SearchPath() []string {
	if s.ctx != nil {
		if path, ok := s.ctx.Value(namespaceSearchPathKey{}).([]string); ok && len(path) > 0 {
			return slices.Clone(path)
		}
	}
	if len(s.searchPath) > 0 {
		return slices.Clone(s.searchPath)
	}
	return []string{s.CurrentSchema()}
}
func (s *Schema) RegisterRootSchemaAlias(name string) {
	if s.schemaAliases == nil {
		s.schemaAliases = make(map[string]string)
	}
	s.schemaAliases[strings.ToLower(name)] = "main"
}
func (s *Schema) SchemaNames() []string {
	out := make([]string, 0, len(s.namespaces))
	for name := range s.namespaces {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
func (s *Schema) CommittedSchemaNames() []string {
	root := s
	if s.parent != nil {
		root = s.parent
	}
	root.commitMu.RLock()
	defer root.commitMu.RUnlock()
	return root.SchemaNames()
}
func (s *Schema) DefaultSchemaNeedsResolution() bool {
	// Read the session-owned or immutable context path without cloning it.
	// SearchPath returns caller-owned slices; this predicate does not expose one.
	if s.ctx != nil {
		if path, ok := s.ctx.Value(namespaceSearchPathKey{}).([]string); ok && len(path) > 0 {
			return path[0] != "main" || len(path) > 1
		}
	}
	if len(s.searchPath) > 0 {
		return s.searchPath[0] != "main" || len(s.searchPath) > 1
	}
	return s.CurrentSchema() != "main"
}
func (s *Schema) loadNamespaces() error {
	s.namespaces = map[string]bool{"main": true}
	data, ok, err := s.schemaGet([]byte(namespacesPrefix))
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	if err = json.Unmarshal(data, &s.namespaces); err != nil {
		return fmt.Errorf("invalid namespace catalog: %w", err)
	}
	if !s.namespaces["main"] {
		return fmt.Errorf("namespace catalog missing main")
	}
	return nil
}
func (s *Schema) saveNamespaces() error {
	if s.inTx {
		return nil
	}
	data, err := json.Marshal(s.namespaces)
	if err != nil {
		return err
	}
	return s.write([]byte(namespacesPrefix), data)
}
func (s *Schema) orderSchemaDropTables(tables []string) []string {
	inSet := make(map[string]bool, len(tables))
	for _, t := range tables {
		inSet[t] = true
	}
	// Kahn's topological sort: drop child tables before parents they reference.
	inDegree := make(map[string]int, len(tables))
	parentsOf := make(map[string][]string, len(tables))
	for _, child := range tables {
		info := s.tables[child]
		if info == nil {
			continue
		}
		seenParent := make(map[string]bool)
		for _, fk := range tableForeignKeys(info) {
			parent := fk.RefTable
			if parent == child || !inSet[parent] || seenParent[parent] {
				continue
			}
			seenParent[parent] = true
			parentsOf[child] = append(parentsOf[child], parent)
			inDegree[parent]++
		}
	}
	var ready []string
	for _, t := range tables {
		if inDegree[t] == 0 {
			ready = append(ready, t)
		}
	}
	sort.Strings(ready)
	ordered := make([]string, 0, len(tables))
	for len(ready) > 0 {
		curr := ready[0]
		ready = ready[1:]
		ordered = append(ordered, curr)
		for _, parent := range parentsOf[curr] {
			inDegree[parent]--
			if inDegree[parent] == 0 {
				ready = append(ready, parent)
				sort.Strings(ready)
			}
		}
	}
	if len(ordered) < len(tables) {
		emitted := make(map[string]bool, len(ordered))
		for _, t := range ordered {
			emitted[t] = true
		}
		for _, t := range tables {
			if !emitted[t] {
				ordered = append(ordered, t)
			}
		}
	}
	return ordered
}

func (s *Schema) ExecuteNamespace(stmt *NamespaceStmt) (*ResultSet, error) {
	if len(stmt.Names) == 0 {
		return nil, fmt.Errorf("schema name required")
	}
	name := s.namespaceAlias(stmt.Names[0])
	switch stmt.Operation {
	case "create":
		if name == "" || strings.ContainsAny(name, ".\x00") || name == "information_schema" || name == "mysql" {
			return nil, fmt.Errorf("invalid or reserved schema name")
		}
		if s.namespaces[name] {
			if stmt.IfNotExists {
				return nil, nil
			}
			return nil, fmt.Errorf("schema %q already exists", name)
		}
		s.namespaces = maps.Clone(s.namespaces)
		s.namespaces[name] = true
		return nil, s.saveNamespaces()
	case "drop":
		if s.temporary != nil {
			for table := range s.temporary.tables {
				schema, _ := SplitSchemaName(table)
				if schema == name {
					return nil, fmt.Errorf("drop temporary tables before dropping schema %q", name)
				}
			}
		}
		if name == "main" {
			return nil, fmt.Errorf("cannot drop default schema")
		}
		if !s.namespaces[name] {
			if stmt.IfExists {
				return nil, nil
			}
			return nil, fmt.Errorf("schema %q does not exist", name)
		}
		var tables, views []string
		for n := range s.tables {
			schema, _ := SplitSchemaName(n)
			if schema == name {
				tables = append(tables, n)
			}
		}
		for n := range s.views {
			schema, _ := SplitSchemaName(n)
			if schema == name {
				views = append(views, n)
			}
		}
		if !stmt.Cascade && (len(tables) > 0 || len(views) > 0) {
			return nil, fmt.Errorf("schema %q is not empty", name)
		}
		dropBody := func() error {
			sort.Strings(tables)
			sort.Strings(views)
			for _, n := range views {
				if err := s.DropView(&DropViewStmt{View: n}); err != nil {
					return err
				}
			}
			ordered := s.orderSchemaDropTables(tables)
			for _, n := range ordered {
				if err := s.DropTable(&DropTableStmt{Table: n}); err != nil {
					return err
				}
			}
			s.namespaces = maps.Clone(s.namespaces)
			delete(s.namespaces, name)
			return s.saveNamespaces()
		}
		if !s.inTx {
			return nil, s.ExecuteStatement(dropBody)
		}
		return nil, dropBody()
	case "use":
		if !s.namespaces[name] {
			return nil, fmt.Errorf("unknown schema %q", stmt.Names[0])
		}
		s.defaultSchema = name
		s.searchPath = []string{name}
		return nil, nil
	case "search_path":
		var path []string
		for _, n := range stmt.Names {
			n = s.namespaceAlias(n)
			if n == "$user" {
				continue
			}
			if s.namespaces[n] {
				path = append(path, n)
			}
		}
		if len(path) == 0 {
			return nil, fmt.Errorf("search_path contains no existing schema")
		}
		s.defaultSchema = path[0]
		s.searchPath = path
		return nil, nil
	}
	return nil, fmt.Errorf("unsupported namespace operation")
}
func (s *Schema) namespaceName(name string, create bool, scope map[string]bool) (string, error) {
	if name == "" {
		return "", nil
	}
	name = strings.ToLower(name)
	if s.PostgresMode() && !scope[name] {
		if _, known := postgresCatalogName(name); known {
			if create {
				return "", fmt.Errorf("system catalog %q is read only", name)
			}
			return name, nil
		}
	}
	if scope[name] || name == "sqlite_master" || name == "sqlite_stat1" || strings.HasPrefix(name, "information_schema.") || name == "mysql.user" {
		return name, nil
	}
	if schema, object, qualified := strings.Cut(name, "."); qualified {
		schema = s.namespaceAlias(schema)
		if !s.namespaces[schema] {
			if s.tables[name] != nil || s.views[name] != nil {
				return name, nil
			}
			return "", fmt.Errorf("unknown schema %q", schema)
		}
		return namespaceObject(schema, object), nil
	}
	path := s.SearchPath()
	if !create {
		for _, schema := range path {
			key := namespaceObject(schema, name)
			if s.tables[key] != nil || s.views[key] != nil || s.indexes[key] != nil || s.triggers[key] != nil {
				return key, nil
			}
		}
	}
	return namespaceObject(path[0], name), nil
}

// ResolveNamespaces copies only when name resolution can change an AST. A
// prepared statement's immutable names are resolved afresh for each execution,
// so switching defaults cannot leave a cached binding pointed at another table.
func (s *Schema) ResolveNamespaces(stmt Statement) (Statement, error) {
	rootPath := !s.DefaultSchemaNeedsResolution()
	// A literal equality and bare physical column projection cannot contain
	// namespace-sensitive expressions. Avoid a reflective AST walk for this
	// common unprepared shape; non-root paths still resolve against the catalog.
	if st, ok := stmt.(*SelectStmt); ok && rootPath && !strings.Contains(st.From, ".") && (LiteralPointSelectEligible(st) || literalBoundedSelectEligible(st)) && !catalogRelationName(st.From) {
		return stmt, nil
	}
	requirements, compiled := preparedNamespaceRequirements(stmt)
	// Extra schemas cannot change an unqualified simple read whose effective
	// path is exactly main. Retain the private tree and its compiled read plan;
	// table/rename/temp/dialect invalidation remains the executor's responsibility.
	if compiled && requirements.rootRead && rootPath && !requirements.qualified && !requirements.multiPartReference && (!requirements.nativeBare || s.PostgresMode()) {
		return stmt, nil
	}
	needed := !rootPath || len(s.namespaces) > 1
	if !needed {
		if !compiled {
			requirements = compileNamespaceRequirements(stmt)
		}
		needed = requirements.qualified || requirements.nativeBare && !s.PostgresMode()
	}
	if !needed {
		return stmt, nil
	}
	copy := (&BoundQuery{}).clone(reflect.ValueOf(stmt)).Interface().(Statement)
	if !s.PostgresMode() {
		resolveNativeBareExpressions(reflect.ValueOf(copy))
	}
	namespaceVisit(reflect.ValueOf(copy), func(value any) {
		switch st := value.(type) {
		case *SelectStmt:
			st.prepared = nil
		case *UpdateStmt:
			st.prepared = nil
		case *InsertStmt:
			st.prepared = nil
		}
	})
	if err := s.resolveNamespaceStatement(copy, nil); err != nil {
		return nil, err
	}
	return copy, nil
}

// Parsing is shared across dialects. PostgreSQL's bare session keywords remain
// ordinary column identifiers for native and MySQL sessions. Resolve a private
// AST before expression validation or read-plan column selection.
func resolveNativeBareExpressions(v reflect.Value) {
	if !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return
		}
		if f, ok := v.Interface().(*FuncCallExpr); ok && f.PostgresBare && v.CanSet() {
			v.Set(reflect.ValueOf(&ColumnRefExpr{Name: strings.ToLower(f.Name)}))
			return
		}
		resolveNativeBareExpressions(v.Elem())
	case reflect.Pointer:
		if !v.IsNil() {
			resolveNativeBareExpressions(v.Elem())
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).CanSet() {
				resolveNativeBareExpressions(v.Field(i))
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			resolveNativeBareExpressions(v.Index(i))
		}
	}
}

// namespaceVisit visits AST pointers and the value-form relation/projection
// nodes used by namespace classifiers. Literal Values cannot contain AST nodes;
// neither they nor unrelated structs need to be boxed for each callback.
func namespaceVisit(v reflect.Value, visit func(any)) {
	if !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			namespaceVisit(v.Elem(), visit)
		}
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		if v.CanInterface() {
			visit(v.Interface())
		}
		namespaceVisit(v.Elem(), visit)
	case reflect.Struct:
		switch v.Type() {
		case reflect.TypeOf(Value{}):
			return
		case reflect.TypeOf(SelectColumn{}), reflect.TypeOf(JoinClause{}):
			if v.CanInterface() {
				visit(v.Interface())
			}
		}
		for i := 0; i < v.NumField(); i++ {
			field := v.Field(i)
			if field.CanInterface() {
				namespaceVisit(field, visit)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			namespaceVisit(v.Index(i), visit)
		}
	}
}

func (s *Schema) resolveNamespaceStatement(stmt Statement, outer map[string]bool) error {
	scope := maps.Clone(outer)
	if scope == nil {
		scope = make(map[string]bool)
	}
	var with *WithClause
	switch st := stmt.(type) {
	case *SelectStmt:
		with = st.With
	case *UnionStmt:
		with = st.With
	case *InsertStmt:
		with = st.With
	case *UpdateStmt:
		with = st.With
	case *DeleteStmt:
		with = st.With
	}
	if with != nil {
		for i := range with.Entries {
			cte := &with.Entries[i]
			scope[cte.Name] = true
			if err := s.resolveNamespaceStatement(cte.Query, scope); err != nil {
				return err
			}
		}
	}
	resolve := func(name *string, create bool) error {
		value, err := s.namespaceName(*name, create, scope)
		if err == nil {
			*name = value
		}
		return err
	}
	references := func(table string, columns []ColumnDef, foreign []ForeignKeyDef, constraints []ConstraintDef) error {
		schema, _ := SplitSchemaName(table)
		ref := func(name string) (string, error) {
			if name != "" && !strings.Contains(name, ".") {
				name = namespaceObject(schema, name)
			}
			return s.namespaceName(name, false, nil)
		}
		for i := range columns {
			if columns[i].RefTable != "" {
				n, err := ref(columns[i].RefTable)
				if err != nil {
					return err
				}
				columns[i].RefTable = n
			}
		}
		for i := range foreign {
			n, err := ref(foreign[i].RefTable)
			if err != nil {
				return err
			}
			foreign[i].RefTable = n
		}
		for i := range constraints {
			if constraints[i].RefTable != "" {
				n, err := ref(constraints[i].RefTable)
				if err != nil {
					return err
				}
				constraints[i].RefTable = n
			}
		}
		return nil
	}
	var joins []JoinClause
	var aliases map[string]string
	relation := func(name *string, alias *string) error {
		original := *name
		if err := resolve(name, false); err != nil {
			return err
		}
		if *alias == "" {
			_, bare := SplitSchemaName(original)
			*alias = bare
		}
		if aliases != nil {
			aliases[original] = *alias
			aliases[*name] = *alias
		}
		return nil
	}
	switch st := stmt.(type) {
	case *NamespaceStmt:
		return nil
	case *SelectStmt:
		aliases = make(map[string]string)
		if st.From != "" {
			if err := relation(&st.From, &st.FromAlias); err != nil {
				return err
			}
		}

		joins = st.Joins
	case *UnionStmt:
		if err := s.resolveNamespaceStatement(st.Left, scope); err != nil {
			return err
		}
		return s.resolveNamespaceStatement(st.Right, scope)
	case *CreateTableStmt:
		if err := resolve(&st.Table, true); err != nil {
			return err
		}
		if st.Like != "" {
			if err := resolve(&st.Like, false); err != nil {
				return err
			}
		}
		if err := references(st.Table, st.Columns, st.ForeignKeys, st.Constraints); err != nil {
			return err
		}
		schema, _ := SplitSchemaName(st.Table)
		for i := range st.Indexes {
			idx := &st.Indexes[i]
			if idx.Name != "" && schema != "main" && !strings.Contains(idx.Name, ".") {
				if idx.DisplayName == "" {
					idx.DisplayName = idx.Name
				}
				idx.Name = namespaceObject(schema, idx.Name)
			}
		}
	case *InsertStmt:
		if err := resolve(&st.Table, false); err != nil {
			return err
		}
		if st.Select != nil {
			if err := s.resolveNamespaceStatement(st.Select, scope); err != nil {
				return err
			}
		}
	case *UpdateStmt:
		aliases = make(map[string]string)
		if err := relation(&st.Table, &st.Alias); err != nil {
			return err
		}
		joins = st.Joins
	case *DeleteStmt:
		aliases = make(map[string]string)
		if err := relation(&st.From, &st.Alias); err != nil {
			return err
		}
		joins = st.Joins
	case *DropTableStmt:
		return resolve(&st.Table, false)
	case *CreateIndexStmt:
		if err := resolve(&st.Table, false); err != nil {
			return err
		}
		schema, _ := SplitSchemaName(st.Table)
		if a, b, qualified := strings.Cut(st.Index, "."); qualified {
			if s.namespaceAlias(a) != schema {
				return fmt.Errorf("index must belong to table schema")
			}
			st.Index = namespaceObject(schema, b)
		} else {
			st.Index = namespaceObject(schema, st.Index)
		}
		return nil
	case *DropIndexStmt:
		if st.Table != "" {
			if err := resolve(&st.Table, false); err != nil {
				return err
			}
			return nil
		}
		return resolve(&st.Index, false)
	case *CreateViewStmt:
		if err := resolve(&st.View, true); err != nil {
			return err
		}
		if err := s.resolveNamespaceStatement(st.Select, scope); err != nil {
			return err
		}
		st.SQL = formatSelectSQL(st.Select)
		return nil
	case *DropViewStmt:
		return resolve(&st.View, false)
	case *CreateTriggerStmt:
		if err := resolve(&st.Name, true); err != nil {
			return err
		}
		if err := resolve(&st.View, false); err != nil {
			return err
		}
		for i, body := range st.Body {
			if err := s.resolveNamespaceStatement(body, scope); err != nil {
				return err
			}
			text, err := formatDMLStatement(body)
			if err != nil {
				return err
			}
			st.BodySQL[i] = text
		}
		return nil
	case *DropTriggerStmt:
		return resolve(&st.Name, false)
	case *AnalyzeStmt:
		if st.Table != "" {
			return resolve(&st.Table, false)
		}
		return nil
	case *AlterTableStmt:
		if err := resolve(&st.Table, false); err != nil {
			return err
		}
		if st.Operation == "RENAME_TO" && !strings.Contains(st.NewName, ".") {
			schema, _ := SplitSchemaName(st.Table)
			st.NewName = namespaceObject(schema, st.NewName)
		}
		for _, action := range st.Actions {
			if action.Table == "" {
				action.Table = st.Table
			}
			if err := s.resolveNamespaceStatement(action, scope); err != nil {
				return err
			}
		}
		if st.Constraint != nil {
			if st.Operation == "ADD_INDEX" && st.Constraint.Name != "" && !strings.Contains(st.Constraint.Name, ".") {
				schema, _ := SplitSchemaName(st.Table)
				st.Constraint.Name = namespaceObject(schema, st.Constraint.Name)
			}
			refs := []ConstraintDef{*st.Constraint}
			if err := references(st.Table, nil, nil, refs); err != nil {
				return err
			}
			*st.Constraint = refs[0]
		}
		return nil
	case *ShowStmt:
		if st.Database != "" {
			st.Database = s.namespaceAlias(st.Database)
			if !s.namespaces[st.Database] && !s.catalogSystemNamespace(st.Database) {
				return fmt.Errorf("unknown schema %q", st.Database)
			}
			if st.Object != "" && !strings.Contains(st.Object, ".") {
				st.Object = namespaceObject(st.Database, st.Object)
			}
		}
		if st.Object != "" {
			return resolve(&st.Object, false)
		}
		return nil
	case *ExplainStmt:
		return s.resolveNamespaceStatement(st.Stmt, scope)
	case *PragmaStmt:
		if st.Name == "table_info" || st.Name == "index_list" || st.Name == "foreign_key_list" {
			for _, arg := range st.Args {
				if literal, ok := arg.(*LiteralExpr); ok && literal.Value.Type == ColText {
					value, err := s.namespaceName(literal.Value.Text, false, scope)
					if err != nil {
						return err
					}
					literal.Value.Text = value
				}
			}
		}
		return nil
	}
	for i := range joins {
		j := &joins[i]
		if j.Table != "" {
			if err := relation(&j.Table, &j.Alias); err != nil {
				return err
			}
		}
		if j.Subquery != nil {
			if err := s.resolveNamespaceStatement(j.Subquery, scope); err != nil {
				return err
			}
		}
	}
	if selectStmt, ok := stmt.(*SelectStmt); ok {
		for i := range selectStmt.Columns {
			col := &selectStmt.Columns[i]
			if alias := aliases[col.StarQualifier]; col.StarQualifier != "" && alias != "" {
				col.StarQualifier = alias
			}
		}
	}
	if update, ok := stmt.(*UpdateStmt); ok {
		for i := range update.Set {
			for table, alias := range aliases {
				if strings.Count(update.Set[i].Column, ".") >= 2 && strings.HasPrefix(update.Set[i].Column, table+".") {
					update.Set[i].Column = alias + strings.TrimPrefix(update.Set[i].Column, table)
					break
				}
			}
		}
	}
	var failure error
	namespaceExpressionVisit(reflect.ValueOf(stmt), true, func(value any) {
		if failure != nil {
			return
		}
		switch node := value.(type) {
		case *SubqueryExpr:
			failure = s.resolveNamespaceStatement(node.Stmt, scope)
		case *ExistsExpr:
			failure = s.resolveNamespaceStatement(node.Stmt, scope)
		case *ColumnRefExpr:
			for table, alias := range aliases {
				if strings.Count(node.Name, ".") >= 2 && strings.HasPrefix(node.Name, table+".") {
					node.Name = alias + strings.TrimPrefix(node.Name, table)
					break
				}
			}
		}
	})
	return failure
}

func namespaceExpressionVisit(v reflect.Value, root bool, visit func(any)) {
	if !v.IsValid() {
		return
	}
	if !root && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.CanInterface() {
		if _, statement := v.Interface().(Statement); statement {
			return
		}
	}
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			namespaceExpressionVisit(v.Elem(), root, visit)
		}
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		if v.CanInterface() {
			visit(v.Interface())
		}
		namespaceExpressionVisit(v.Elem(), root, visit)
	case reflect.Struct:
		if v.Type() == reflect.TypeOf(Value{}) {
			return
		}
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).CanInterface() {
				namespaceExpressionVisit(v.Field(i), false, visit)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			namespaceExpressionVisit(v.Index(i), false, visit)
		}
	}
}

type namespaceSearchPathKey struct{}

// WithNamespaceSearchPath binds a prepared statement to its preparation-time
// default namespaces, without changing the connection's current USE setting.
func WithNamespaceSearchPath(ctx context.Context, path []string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, namespaceSearchPathKey{}, slices.Clone(path))
}
func (s *Schema) SessionSearchPath() []string {
	if len(s.searchPath) > 0 {
		return slices.Clone(s.searchPath)
	}
	return []string{s.CurrentSchema()}
}
