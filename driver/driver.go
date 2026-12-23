// Package driver provides the embedded database/sql driver named "slopdb".
// Each SQL connection owns an independent native session. Path-based pools
// share one physical engine until their last connection closes.
package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"slopdb/db"
)

func init() { stdsql.Register("slopdb", registeredDriver) }

var registeredDriver = &Driver{}

// Driver opens native SlopDB database directories; DSNs are plain paths.
type Driver struct {
	ConnectorOptions
}

func (d *Driver) Open(name string) (sqldriver.Conn, error) {
	connector, e := d.OpenConnector(name)
	if e != nil {
		return nil, e
	}
	return connector.Connect(context.Background())
}
func (d *Driver) OpenConnector(name string) (sqldriver.Connector, error) {
	path, e := canonicalPath(name)
	if e != nil {
		return nil, e
	}
	return &Connector{path: path, options: d.ConnectorOptions}, nil
}

// ConnectorOptions controls optional behavior for each connection in a pool.
type ConnectorOptions struct {
	// CacheDirectStatements retains a bounded per-connection cache for
	// parameterized ExecContext and QueryContext calls.
	CacheDirectStatements bool
}

// Connector embeds an existing Database or opens a shared directory. A
// connector created by NewConnector never closes the caller's Database.
type Connector struct {
	database *db.Database
	path     string
	options  ConnectorOptions
}

func NewConnector(database *db.Database) (*Connector, error) {
	return NewConnectorWithOptions(database, ConnectorOptions{})
}

func NewConnectorWithOptions(database *db.Database, options ConnectorOptions) (*Connector, error) {
	if database == nil {
		return nil, errors.New("slopdb: nil database")
	}
	return &Connector{database: database, options: options}, nil
}

// OpenDB creates a standard pool over a caller-owned native Database.
func OpenDB(database *db.Database) (*stdsql.DB, error) {
	return OpenDBWithOptions(database, ConnectorOptions{})
}

// OpenDBWithOptions creates a standard pool with the supplied options.
func OpenDBWithOptions(database *db.Database, options ConnectorOptions) (*stdsql.DB, error) {
	connector, e := NewConnectorWithOptions(database, options)
	if e != nil {
		return nil, e
	}
	return stdsql.OpenDB(connector), nil
}
func (c *Connector) Driver() sqldriver.Driver { return &Driver{ConnectorOptions: c.options} }
func (c *Connector) Connect(ctx context.Context) (sqldriver.Conn, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	database := c.database
	var release func() error
	if database == nil {
		var e error
		database, release, e = acquirePath(c.path)
		if e != nil {
			return nil, e
		}
	}
	session, e := database.NewSessionContext(ctx)
	if e != nil {
		if release != nil {
			_ = release()
		}
		return nil, e
	}
	if e = ctx.Err(); e != nil {
		_ = session.Close()
		if release != nil {
			_ = release()
		}
		return nil, e
	}
	return &conn{database: database, session: session, release: release, statements: make(map[*statement]struct{}), cacheDirect: c.options.CacheDirectStatements}, nil
}

type pathDatabase struct {
	database   *db.Database
	references int
	opening    bool
	closing    bool
	ready      chan struct{}
}

var paths = struct {
	sync.Mutex
	engines map[string]*pathDatabase
}{engines: make(map[string]*pathDatabase)}

func acquirePath(path string) (*db.Database, func() error, error) {
	var entry *pathDatabase
	for {
		paths.Lock()
		existing := paths.engines[path]
		if existing != nil {
			if existing.opening || existing.closing {
				wait := existing.ready
				paths.Unlock()
				<-wait
				continue
			}
			existing.references++
			entry = existing
			paths.Unlock()
			break
		}
		entry = &pathDatabase{opening: true, ready: make(chan struct{})}
		paths.engines[path] = entry
		paths.Unlock()

		database, e := db.Open(path, nil)
		paths.Lock()
		entry.opening = false
		if e != nil {
			delete(paths.engines, path)
			close(entry.ready)
			paths.Unlock()
			return nil, nil, e
		}
		entry.database = database
		entry.references = 1
		close(entry.ready)
		paths.Unlock()
		break
	}
	var once sync.Once
	var closeErr error
	release := func() error {
		once.Do(func() {
			paths.Lock()
			entry.references--
			if entry.references > 0 {
				paths.Unlock()
				return
			}
			entry.closing = true
			entry.ready = make(chan struct{})
			database := entry.database
			paths.Unlock()

			closeErr = database.Close()

			paths.Lock()
			delete(paths.engines, path)
			close(entry.ready)
			paths.Unlock()
		})
		return closeErr
	}
	return entry.database, release, nil
}
func canonicalPath(name string) (string, error) {
	if name == "" {
		return "", errors.New("slopdb: database directory is empty")
	}
	path, e := filepath.Abs(name)
	if e != nil {
		return "", e
	}
	path = filepath.Clean(path)
	current := path
	var suffix []string
	for {
		resolved, e := filepath.EvalSymlinks(current)
		if e == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return resolved, nil
		}
		if !os.IsNotExist(e) {
			return "", fmt.Errorf("slopdb database path: %w", e)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", e
		}
		suffix = append(suffix, filepath.Base(current))
		current = parent
	}
}

var _ sqldriver.DriverContext = (*Driver)(nil)
var _ sqldriver.Connector = (*Connector)(nil)
