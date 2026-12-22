package mysqlserver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"slopdb/db"
	"slopdb/sql"
)

type client struct {
	startedAt                        time.Time
	activityQuery                    string
	observation                      *stateObservation
	infileDecision                   chan infileRequest
	infilePackets                    chan infilePacket
	infileAwaiting, infileNegotiated bool
	capabilities                     uint32
	moreResults                      bool
	preparedPath                     []string
	binlogSkip                       []gtidInterval
	replicaID                        uint32
	replicaUUID                      string
	replicationHeartbeat             time.Duration
	replicationChecksumNone          bool
	streaming                        atomic.Bool
	transport                        *sessionIOConn
	server                           *Server
	conn                             net.Conn
	writer                           packetWriter
	ctx                              context.Context
	cancel                           context.CancelFunc
	session                          *db.Session
	id                               uint32
	selected                         string
	username                         string
	account                          string
	database                         *db.Database
	variables                        sessionVariables
	warningMu                        sync.Mutex
	warnings                         []mysqlWarning
	warningTotal                     uint64
	autocommit                       bool
	statements                       map[uint32]*prepared
	nextStmt                         uint32
	resultPacket                     []byte
	resultColumns                    []sql.ColumnDef
	metadataPacket                   []byte
	streamValues                     []sql.Value
	textResult                       db.ExecResult
}

func (c *client) run() {
	c.variables = defaultSessionVariables()
	defer func() {
		if c.session != nil {
			_ = c.session.Close()
		}
	}()
	if err := c.handshake(); err != nil {
		return
	}
	defer c.server.namedLocks.releaseOwner(c.id)
	c.installNetworkTimeouts()
	c.infileDecision = make(chan infileRequest, 1)
	c.infilePackets = make(chan infilePacket)
	defer c.closeStatements()
	// A separate reader detects EOF even while SQL waits on another session's
	// locks. A bounded command queue lets pipelined packets buffer without
	// stalling EOF/COM_QUIT detection while a command is blocked.
	type command struct {
		data               []byte
		sequence           byte
		compressedSequence byte
	}
	const maxQueuedCommands = 64
	maxQueueBytes := c.server.config.MaxPacketBytes
	if maxQueueBytes < 64<<10 {
		maxQueueBytes = 64 << 10
	}
	var queueMu sync.Mutex
	var queued []command
	queuedBytes := 0
	queueClosed := false
	queueChanged := make(chan struct{})
	signalQueue := func() {
		close(queueChanged)
		queueChanged = make(chan struct{})
	}
	pushCommand := func(cmd command) bool {
		for {
			queueMu.Lock()
			if queueClosed {
				queueMu.Unlock()
				return false
			}
			if len(queued) < maxQueuedCommands && (len(queued) == 0 || queuedBytes+len(cmd.data) <= maxQueueBytes) {
				queued = append(queued, cmd)
				queuedBytes += len(cmd.data)
				signalQueue()
				queueMu.Unlock()
				return true
			}
			wait := queueChanged
			queueMu.Unlock()
			select {
			case <-wait:
			case <-c.ctx.Done():
				return false
			}
		}
	}
	popCommand := func() (command, bool) {
		for {
			queueMu.Lock()
			if len(queued) > 0 {
				cmd := queued[0]
				queued[0] = command{}
				queued = queued[1:]
				if len(queued) == 0 {
					queued = queued[:0]
				}
				queuedBytes -= len(cmd.data)
				signalQueue()
				queueMu.Unlock()
				return cmd, true
			}
			if queueClosed {
				queueMu.Unlock()
				return command{}, false
			}
			wait := queueChanged
			queueMu.Unlock()
			select {
			case <-wait:
			case <-c.ctx.Done():
				return command{}, false
			}
		}
	}
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer func() {
			queueMu.Lock()
			queueClosed = true
			signalQueue()
			queueMu.Unlock()
		}()
		defer close(c.infilePackets)
		defer c.cancel()
		defer c.conn.Close()
		var pending []byte
		var pendingNext, pendingCompressed byte
		for {
			c.transport.beginCommand()
			compressedSequence := byte(0)
			if compressed, ok := c.conn.(*compressedConn); ok {
				compressed.readSequence.Store(0)
			}
			var data []byte
			var next byte
			var err error
			if pending != nil {
				data, next = pending, pendingNext
				compressedSequence = pendingCompressed
				pending = nil
			} else {
				data, next, err = readPacket(c.conn, 0, c.server.config.MaxPacketBytes)
			}
			if compressed, ok := c.conn.(*compressedConn); ok {
				if pendingCompressed == 0 {
					compressedSequence = byte(compressed.readSequence.Load())
				}
				pendingCompressed = 0
			}
			if err != nil {
				return
			}
			if len(data) > 0 && data[0] == 1 && c.streaming.Load() {
				c.cancel()
				return
			}
			localCommand := c.isLocalCommand(data)
			if localCommand {
				if compressed, ok := c.conn.(*compressedConn); ok {
					compressed.readSequence.Store(0)
				}
			}
			if !pushCommand(command{data, next, compressedSequence}) {
				return
			}
			if localCommand {
				pending, pendingNext, pendingCompressed, err = c.receiveLocalUpload()
				if err != nil {
					return
				}
			}
		}
	}()
	defer func() { c.cancel(); _ = c.conn.Close(); <-readerDone }()
	for {
		cmd, ok := popCommand()
		if !ok {
			return
		}
		if c.ctx.Err() != nil {
			return
		}
		c.writer.sequence = cmd.sequence
		if compressed, ok := c.conn.(*compressedConn); ok {
			compressed.writeSequence = cmd.compressedSequence
		}
		// Replication commands are long-lived streams whose events and heartbeats
		// must reach the replica immediately, even without another command.
		if len(cmd.data) == 0 || (cmd.data[0] != 18 && cmd.data[0] != 30) {
			c.writer.beginBatch()
		}
		if len(cmd.data) == 0 {
			if c.writeError(errMalformed) != nil || c.writer.endBatch() != nil {
				return
			}
			continue
		}
		if cmd.data[0] == 1 {
			return
		} // COM_QUIT has no response.

		c.infileAwaiting = c.isLocalCommand(cmd.data)
		c.infileNegotiated = false
		err := c.dispatch(cmd.data)
		// A fatal SQL/session error can deliberately return after encoding its
		// final error packet. Flush that packet before closing; a sticky transport
		// failure makes endBatch harmless and never retries partial output.
		if flushErr := c.writer.endBatch(); err == nil {
			err = flushErr
		}
		if c.infileAwaiting && !c.infileNegotiated {
			select {
			case c.infileDecision <- infileRequest{}:
			case <-c.ctx.Done():
			}
		}
		c.infileAwaiting = false
		if err != nil {
			return
		}
	}
}
func (c *client) closeStatements() {
	for _, s := range c.statements {
		_ = s.stmt.Close()
	}
	clear(c.statements)
}
func (c *client) dispatch(p []byte) error {
	switch p[0] {
	case 18: // COM_BINLOG_DUMP streams the persisted logical commit journal.
		return c.dumpBinlog(p[1:])
	case 21: // COM_REGISTER_SLAVE / COM_REGISTER_REPLICA
		return c.registerReplica(p[1:])
	case 30: // COM_BINLOG_DUMP_GTID
		return c.dumpBinlogGTID(p[1:])
	case 2: // COM_INIT_DB
		return c.use(string(p[1:]))
	case 3: // COM_QUERY
		return c.queryResults(string(p[1:]))
	case 27: // COM_SET_OPTION: enable/disable multi-statements on this connection.
		if len(p) != 3 {
			return c.writeError(errMalformed)
		}
		switch binary.LittleEndian.Uint16(p[1:]) {
		case 0:
			c.capabilities |= clientMultiStatements
		case 1:
			c.capabilities &^= clientMultiStatements
		default:
			return c.writeError(errMalformed)
		}
		return c.resultTerminator(nil)

	case 14: // COM_PING
		defer c.session.TrackActivity(c.ctx, "COM_PING")()
		if len(p) != 1 {
			return c.writeError(errMalformed)
		}
		return c.ok(nil)
	case 22:
		return c.prepare(string(p[1:]))
	case 23:
		return c.executePrepared(p[1:])
	case 24:
		return c.longData(p[1:])
	case 25: // COM_STMT_CLOSE has no response, even for unknown IDs.
		if len(p) == 5 {
			id := binary.LittleEndian.Uint32(p[1:])
			if s := c.statements[id]; s != nil {
				_ = s.stmt.Close()
				delete(c.statements, id)
			}
		}
		return nil
	case 26: // COM_STMT_RESET
		if len(p) != 5 {
			return c.writeError(errMalformed)
		}
		s := c.statements[binary.LittleEndian.Uint32(p[1:])]
		if s == nil {
			return c.writeError(unknownStatement())
		}
		s.long = nil
		s.longErr = nil
		return c.ok(nil)
	case 31: // COM_RESET_CONNECTION rolls back pooled connection state.
		if len(p) != 1 {
			return c.writeError(errMalformed)
		}
		c.server.namedLocks.releaseOwner(c.id)
		c.variables = defaultSessionVariables()
		if c.transport != nil {
			c.transport.configure(c.variables)
		}
		c.warningMu.Lock()
		c.warnings = nil
		c.warningTotal = 0
		c.warningMu.Unlock()
		c.binlogSkip = nil
		c.replicaID = 0
		c.replicaUUID = ""
		c.replicationHeartbeat = 0
		c.replicationChecksumNone = false
		c.closeStatements()
		if err := c.session.Close(); err != nil {
			_ = c.writeError(err)
			return err
		}
		c.session = nil
		session, err := c.server.database.NewInspectionSession(c.ctx)
		if err != nil {
			_ = c.writeError(err)
			return err
		}
		c.session = session
		c.database = c.server.database
		if err := enableMySQLSession(session); err != nil {
			_ = c.writeError(err)
			return err
		}
		if err := session.RegisterRootSchemaAlias(c.ctx, c.server.config.Database); err != nil {
			_ = c.writeError(err)
			return err
		}
		c.autocommit = true
		c.selected = ""
		c.syncActivityIdentity()
		return c.ok(nil)
	default:
		return c.writeError(&protocolError{1047, "08S01", fmt.Sprintf("unsupported MySQL command %d", p[0])})
	}
}
func (c *client) use(name string) error {
	if err := c.switchDatabase(name); err != nil {
		return c.writeError(err)
	}
	return c.ok(nil)
}

func scalar(name string, value sql.Value) *db.ExecResult {
	return &db.ExecResult{Columns: []sql.ColumnDef{{Name: name, ColType: value.Type}}, Rows: []map[string]sql.Value{{name: value}}}
}

func (c *client) query(query string, stmt *db.Stmt, args []any) (*db.ExecResult, error) {
	return c.queryInto(query, stmt, args, nil)
}

func needsAccountRefresh(query string) bool {
	lower := strings.ToLower(query)
	return strings.Contains(lower, "mysql.") || strings.Contains(lower, "user_privileges") || strings.Contains(lower, "schema_privileges")
}

func (c *client) queryInto(query string, stmt *db.Stmt, args []any, dst *db.ExecResult) (*db.ExecResult, error) {
	previousQuery := c.activityQuery
	c.activityQuery = query
	defer func() { c.activityQuery = previousQuery }()
	oldObservation := c.observation
	c.observation = &stateObservation{}
	defer func() { c.observation = oldObservation }()
	c.beginDiagnostics(query)
	local := stmt != nil && stmt.LocalInspection()
	if stmt == nil {
		if result, handled, err := c.control(query); handled {
			return result, err
		}
		statements, err := sql.ParseWithOptions(query, c.parseOptions())
		if err != nil {
			c.session.TrackActivity(c.ctx, query)()
			return nil, err
		}
		if len(statements) != 1 {
			return nil, &protocolError{1064, "42000", "exactly one SQL statement is required"}
		}
		local = sql.IsLocalInspectionStatement(statements[0], sql.DialectMySQL)
	}
	if needsAccountRefresh(query) {
		if err := c.server.refreshAccounts(c.ctx); err != nil {
			return nil, err
		}
	}
	first := strings.ToUpper(sql.NewTokenizerWithOptions(query, c.parseOptions()).Next().Value)
	if !c.autocommit && !c.session.InTransaction() && !local && first != "BEGIN" && first != "START" && first != "COMMIT" && first != "ROLLBACK" && first != "WAIT" {
		if _, err := c.session.ExecContext(c.mysqlContext(), "BEGIN"); err != nil {
			return nil, err
		}
	}
	if stmt != nil {
		if dst != nil {
			return c.session.ExecPreparedContextInto(sql.WithActivityQuery(c.mysqlContext(), query), dst, stmt, args...)
		}
		return stmt.ExecContext(sql.WithActivityQuery(c.mysqlContext(), query), args...)
	}
	return c.session.ExecContext(sql.WithActivityQuery(c.mysqlContext(), query), query)
}

// control implements only settings whose effects the server can honor. Unknown
// SETs go to the SQL engine and fail; they must never be silently acknowledged.
func (c *client) control(query string) (*db.ExecResult, bool, error) {
	result, handled, err := c.controlRaw(query)
	if handled && err == nil {
		if result == nil {
			c.session.RecordMySQLProtocolResult(false, 0, 0)
		} else {
			c.session.RecordMySQLProtocolResult(len(result.Columns) > 0, result.Changes, uint64(len(result.Rows)))
		}
	}
	return result, handled, err
}

func (c *client) controlRaw(query string) (*db.ExecResult, bool, error) {
	if result, handled, err := c.binlogControl(query); handled {
		return result, true, err
	}
	if result, handled, err := c.administration(query); handled {
		return result, true, err
	}
	if result, handled, err := c.compatibilityControl(query); handled {
		return result, true, err
	}
	tokenizer := sql.NewTokenizerWithOptions(query, c.parseOptions())
	var tokens []sql.Token
	for tok := tokenizer.Next(); tok.Type != sql.TokEOF; tok = tokenizer.Next() {
		tokens = append(tokens, tok)
		if len(tokens) > 16 {
			return nil, false, nil
		}
	}
	if len(tokens) > 0 && tokens[len(tokens)-1].Type == sql.TokSemicolon {
		tokens = tokens[:len(tokens)-1]
	}
	// Let the SQL parser distinguish multiple statements from semicolons
	// inside a single CREATE TRIGGER body before any SQL is executed.
	for _, t := range tokens {
		if t.Type == sql.TokSemicolon {
			return nil, false, nil
		}
	}
	if len(tokens) == 0 {
		return nil, true, nil
	}
	word := func(i int, w string) bool {
		return i < len(tokens) && strings.EqualFold(tokens[i].Value, w) && (tokens[i].Type == sql.TokIdent || tokens[i].Type == sql.TokKeyword)
	}
	if word(0, "USE") && len(tokens) == 2 && (tokens[1].Type == sql.TokIdent || tokens[1].Type == sql.TokKeyword) {
		name := tokens[1].Value
		return nil, true, c.switchDatabase(name)
	}
	if len(tokens) == 2 && word(0, "SHOW") && word(1, "DATABASES") {
		names := c.availableSchemas()
		if len(names) == 0 {
			return scalar("Database", sql.NewTextValue(c.server.config.Database)), true, nil
		}
		res := &db.ExecResult{Columns: []sql.ColumnDef{{Name: "Database", ColType: sql.ColText}}}
		for _, name := range names {
			res.Rows = append(res.Rows, map[string]sql.Value{"Database": sql.NewTextValue(name)})
		}
		return res, true, nil
	}
	if word(0, "SET") {
		t := tokens[1:]
		sessionDefault := false
		if len(t) > 0 && strings.EqualFold(t[0].Value, "SESSION") {
			sessionDefault = true
			t = t[1:]
		}
		if len(t) == 5 && strings.EqualFold(t[0].Value, "TRANSACTION") && strings.EqualFold(t[1].Value, "ISOLATION") && strings.EqualFold(t[2].Value, "LEVEL") {
			level, err := sql.ParseIsolationLevel(t[3].Value + " " + t[4].Value)
			if err != nil {
				return nil, true, err
			}
			defer c.session.TrackActivity(c.ctx, query)()
			if sessionDefault {
				return nil, true, c.session.SetIsolationLevel(level)
			}
			return nil, true, c.session.SetNextTransactionIsolation(level)
		}
		if len(t) == 3 && strings.EqualFold(t[0].Value, "autocommit") && t[1].Type == sql.TokEq {
			var enabled bool
			switch strings.ToUpper(t[2].Value) {
			case "0", "OFF":
				enabled = false
			case "1", "ON":
				enabled = true
			default:
				return nil, true, errors.New("autocommit must be 0, 1, ON or OFF")
			}
			if enabled && !c.autocommit && c.session.InTransaction() {
				result, err := c.session.ExecContext(c.mysqlContext(), "COMMIT")
				if err != nil {
					return nil, true, err
				}
				c.autocommit = enabled
				return result, true, nil
			}
			defer c.session.TrackActivity(c.ctx, query)()
			c.autocommit = enabled
			return nil, true, nil
		}
		if len(t) == 2 && strings.EqualFold(t[0].Value, "NAMES") && (t[1].Type == sql.TokIdent || t[1].Type == sql.TokString) {
			switch strings.ToLower(t[1].Value) {
			case "utf8", "utf8mb3", "utf8mb4":
				return nil, true, nil
			}
			return nil, true, &protocolError{1115, "42000", "only UTF-8 client character sets are supported"}
		}
	}
	if word(0, "SELECT") && len(tokens) == 4 && tokens[2].Type == sql.TokLParen && tokens[3].Type == sql.TokRParen {
		name := strings.ToUpper(tokens[1].Value)
		switch name {
		case "DATABASE":
			v := sql.NewNullValue()
			if c.selected != "" {
				v = sql.NewTextValue(c.selected)
			}
			return scalar("DATABASE()", v), true, nil
		case "VERSION":
			return scalar("VERSION()", sql.NewTextValue(serverVersion)), true, nil
		case "CONNECTION_ID":
			return scalar("CONNECTION_ID()", sql.NewIntValue(int64(c.id))), true, nil
		}
	}
	// @@ variables are not part of SlopDB's expression grammar.
	normalized := strings.ToUpper(strings.Join(strings.Fields(strings.TrimSuffix(strings.TrimSpace(query), ";")), " "))
	if normalized == "SELECT @@AUTOCOMMIT" || normalized == "SELECT @@SESSION.AUTOCOMMIT" {
		value := int64(0)
		if c.autocommit {
			value = 1
		}
		return scalar("@@autocommit", sql.NewIntValue(value)), true, nil
	}
	return nil, false, nil
}

func enableMySQLSession(session *db.Session) error {
	return session.SetMySQLMode(true)
}

func (c *client) parseOptions() sql.ParseOptions {
	return sql.DialectMySQL.ParseOptions(c.currentDatabase().ParseOptions())
}
