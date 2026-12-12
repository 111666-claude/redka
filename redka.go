// Package Redka implements Redis-like database backed by a relational database
// (SQLite or PostgreSQL). It provides an API to interact with data structures
// like keys, strings and hashes.
//
// Typically, you open a database with [Open] and use the returned
// [DB] instance methods like [DB.Key] or [DB.Str] to access the
// data structures. You should only use one instance of DB throughout
// your program and close it with [DB.Close] when the program exits.
//
// See usage examples in the documentation below and at these links:
//   - [mattn] - CGO SQLite driver.
//   - [ncruces] - Pure Go SQLite driver (WASM).
//   - [modernc] - Pure Go SQLite driver (libc port).
//   - [postgres] - Postgres driver.
//   - [tx] - Using transactions.
//
// [mattn]: https://github.com/nalgeon/redka/blob/main/example/mattn/main.go
// [ncruces]: https://github.com/nalgeon/redka/blob/main/example/ncruces/main.go
// [modernc]: https://github.com/nalgeon/redka/blob/main/example/modernc/main.go
// [postgres]: https://github.com/nalgeon/redka/blob/main/example/postgres/main.go
// [tx]: https://github.com/nalgeon/redka/blob/main/example/tx/main.go
package redka

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/nalgeon/redka/internal/core"
	"github.com/nalgeon/redka/internal/lifecycle"
	"github.com/nalgeon/redka/internal/rhash"
	"github.com/nalgeon/redka/internal/rkey"
	"github.com/nalgeon/redka/internal/rlist"
	"github.com/nalgeon/redka/internal/rset"
	"github.com/nalgeon/redka/internal/rstring"
	"github.com/nalgeon/redka/internal/rzset"
	"github.com/nalgeon/redka/internal/sqlx"
)

// A TypeID identifies the type of the key and thus
// the data structure of the value with that key.
type TypeID = core.TypeID

// Key types.
const (
	TypeAny    = core.TypeAny
	TypeString = core.TypeString
	TypeList   = core.TypeList
	TypeSet    = core.TypeSet
	TypeHash   = core.TypeHash
	TypeZSet   = core.TypeZSet
)

// Common errors returned by data structure methods.
var (
	ErrKeyType   = core.ErrKeyType   // key type mismatch
	ErrNotFound  = core.ErrNotFound  // key or element not found
	ErrValueType = core.ErrValueType // invalid value type
)

// Lifecycle errors, re-exported for callers of the package.
var (
	// ErrClosed is returned when an operation is attempted
	// after the database started closing or is already closed.
	ErrClosed = lifecycle.ErrClosed
	// ErrInFlight is returned when a close grace period expires
	// while read views are still in progress.
	ErrInFlight = lifecycle.ErrInFlight
)

// Lifecycle journal states. A caller can distinguish a fully
// committed generation, a failed one and one still processing.
const (
	StateProcessing = lifecycle.StateProcessing
	StateCommitted  = lifecycle.StateCommitted
	StateFailed     = lifecycle.StateFailed
	StateClosed     = lifecycle.StateClosed
	StateRecovered  = lifecycle.StateRecovered
)

// Lifecycle journal kinds.
const (
	KindWrite = lifecycle.KindWrite // writable transaction generation
	KindClose = lifecycle.KindClose // database close event
)

// LifecycleRecord is a durable entry of the lifecycle journal.
type LifecycleRecord = lifecycle.Record

// CloseResult reports how a close completed.
type CloseResult = lifecycle.CloseResult

// LifecycleState is the state of a journal record.
type LifecycleState = lifecycle.State

// Key represents a key data structure.
// Each key uniquely identifies a data structure stored in the
// database (e.g. a string, a list, or a hash). There can be only one
// data structure with a given key, regardless of type. For example,
// you can't have a string and a hash map with the same key.
type Key = core.Key

// Value represents a value stored in a database (a byte slice).
// It can be converted to other scalar types.
type Value = core.Value

// Options is the configuration for the database.
type Options struct {
	// SQL driver name.
	// If empty, uses "sqlite3".
	DriverName string
	// Options to set on the database connection.
	// If nil, uses the engine-specific defaults.
	Pragma map[string]string
	// Timeout for database operations.
	// If zero, uses the default timeout of 5 seconds.
	Timeout time.Duration
	// Logger for the database. If nil, uses a silent logger.
	Logger *slog.Logger

	// If true, opens the database in read-only mode.
	readOnly bool
}

// Application options defaults.
var defaultOptions = Options{
	DriverName: "sqlite3",
	Timeout:    5 * time.Second,
	Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
}

// DB is a Redis-like repository backed by a relational database.
// Provides access to data structures like keys, strings, and hashes.
//
// DB is safe for concurrent use by multiple goroutines as long as you use
// a single instance of DB throughout your program.
type DB struct {
	sdb       *sqlx.DB
	lc        *lifecycle.Manager
	hashDB    *rhash.DB
	keyDB     *rkey.DB
	listDB    *rlist.DB
	setDB     *rset.DB
	stringDB  *rstring.DB
	zsetDB    *rzset.DB
	bgStop    chan struct{}
	bgDone    chan struct{}
	bgOnce    sync.Once
	closeOnce sync.Once
	closeErr  error
	timeout   time.Duration
	log       *slog.Logger
}

// Open opens a new or existing database at the given path.
// Creates the database schema if necessary.
//
// The returned [DB] is safe for concurrent use by multiple goroutines
// as long as you use a single instance throughout your program.
// Typically, you only close the DB when the program exits.
//
// The opts parameter is optional. If nil, uses default options.
func Open(path string, opts *Options) (*DB, error) {
	// Apply the default options if necessary.
	opts = applyOptions(defaultOptions, opts)
	sopts := newSQLOptions(opts)

	// Open the read-write database handle.
	dataSource := sqlx.DataSource(path, false, sopts)
	rw, err := sql.Open(opts.DriverName, dataSource)
	if err != nil {
		return nil, err
	}

	// Open the read-only database handle.
	dataSource = sqlx.DataSource(path, true, sopts)
	ro, err := sql.Open(opts.DriverName, dataSource)
	if err != nil {
		return nil, err
	}

	// Create the database-backed repository.
	sdb, err := sqlx.Open(rw, ro, sopts)
	if err != nil {
		return nil, err
	}

	return new(sdb, opts)
}

// OpenRead opens an existing database at the given path in read-only mode.
func OpenRead(path string, opts *Options) (*DB, error) {
	// Apply the default options if necessary.
	opts = applyOptions(defaultOptions, opts)
	opts.readOnly = true
	sopts := newSQLOptions(opts)

	// Open the read-only database handle.
	dataSource := sqlx.DataSource(path, true, sopts)
	db, err := sql.Open(opts.DriverName, dataSource)
	if err != nil {
		return nil, err
	}

	// Create the database-backed repository.
	sdb, err := sqlx.New(db, db, sopts)
	if err != nil {
		return nil, err
	}
	return new(sdb, opts)
}

// OpenDB connects to an existing SQL database.
// Creates the database schema if necessary.
// The opts parameter is optional. If nil, uses default options.
func OpenDB(rw *sql.DB, ro *sql.DB, opts *Options) (*DB, error) {
	opts = applyOptions(defaultOptions, opts)
	sopts := newSQLOptions(opts)
	sdb, err := sqlx.Open(rw, ro, sopts)
	if err != nil {
		return nil, err
	}
	return new(sdb, opts)
}

// OpenReadDB connects to an existing SQL database in read-only mode.
func OpenReadDB(db *sql.DB, opts *Options) (*DB, error) {
	opts = applyOptions(defaultOptions, opts)
	opts.readOnly = true
	sopts := newSQLOptions(opts)
	sdb, err := sqlx.New(db, db, sopts)
	if err != nil {
		return nil, err
	}
	return new(sdb, opts)
}

// new creates a new database.
func new(sdb *sqlx.DB, opts *Options) (*DB, error) {
	lc, err := lifecycle.New(sdb.Dialect, sdb.RW, sdb.RO, opts.Timeout, opts.readOnly)
	if err != nil {
		return nil, err
	}
	rdb := &DB{
		sdb:      sdb,
		lc:       lc,
		hashDB:   rhash.New(sdb),
		keyDB:    rkey.New(sdb),
		listDB:   rlist.New(sdb),
		setDB:    rset.New(sdb),
		stringDB: rstring.New(sdb),
		zsetDB:   rzset.New(sdb),
		timeout:  opts.Timeout,
		log:      opts.Logger,
	}
	if !opts.readOnly {
		rdb.startBgManager()
	}
	return rdb, nil
}

// Hash returns the hash repository.
// A hash (hashmap) is a field-value map associated with a key.
// Use the hash repository to work with individual hashmaps
// and their fields.
func (db *DB) Hash() *rhash.DB {
	return db.hashDB
}

// Key returns the key repository.
// A key is a unique identifier for a data structure
// (string, list, hash, etc.). Use the key repository
// to manage all keys regardless of their type.
func (db *DB) Key() *rkey.DB {
	return db.keyDB
}

// List returns the list repository.
// A list is a sequence of strings ordered by insertion order.
// Use the list repository to work with lists and their elements.
func (db *DB) List() *rlist.DB {
	return db.listDB
}

// Set returns the set repository.
// A set is an unordered collection of unique strings.
// Use the set repository to work with individual sets
// and their elements, and to perform set operations.
func (db *DB) Set() *rset.DB {
	return db.setDB
}

// Str returns the string repository.
// A string is a slice of bytes associated with a key.
// Use the string repository to work with individual strings.
func (db *DB) Str() *rstring.DB {
	return db.stringDB
}

// ZSet returns the sorted set repository.
// A sorted set (zset) is a like a set, but each element has a score,
// and elements are ordered by score from low to high.
// Use the sorted set repository to work with individual sets
// and their elements, and to perform set operations.
func (db *DB) ZSet() *rzset.DB {
	return db.zsetDB
}

// Log returns the logger for the database.
func (db *DB) Log() *slog.Logger {
	return db.log
}

// Update executes a function within a writable transaction.
// The transaction runs in a durable generation: its journal markers
// are committed in the same database transaction as the changes, so
// a committed generation is only ever visible together with its data.
func (db *DB) Update(f func(tx *Tx) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), db.timeout)
	defer cancel()
	return db.UpdateContext(ctx, f)
}

// UpdateContext executes a function within a writable transaction.
func (db *DB) UpdateContext(ctx context.Context, f func(tx *Tx) error) error {
	return db.lc.ExecWrite(ctx, func(sqlTx sqlx.Tx) error {
		return f(newTx(db.sdb.Dialect, sqlTx))
	})
}

// View executes a function within a read-only transaction.
// In-flight views are tracked by the lifecycle manager and get a
// definite end when the database closes.
func (db *DB) View(f func(tx *Tx) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), db.timeout)
	defer cancel()
	return db.ViewContext(ctx, f)
}

// ViewContext executes a function within a read-only transaction.
func (db *DB) ViewContext(ctx context.Context, f func(tx *Tx) error) error {
	return db.lc.ExecView(ctx, func(sqlTx sqlx.Tx) error {
		return f(newTx(db.sdb.Dialect, sqlTx))
	})
}

// Lifecycle returns the lifecycle manager. Its query methods read
// the durable journal, so close history and generation states can
// be verified after a reopen without any in-memory state.
func (db *DB) Lifecycle() *lifecycle.Manager {
	return db.lc
}

// SQL returns the underlying SQL handle. It is intended for tests
// and administrative tooling that need to inspect the database
// directly; ordinary callers should use the data structure APIs.
func (db *DB) SQL() *sqlx.DB {
	return db.sdb
}

// Close closes the database.
// It's safe for concurrent use by multiple goroutines and safe to
// call more than once: repeated calls return the result of the first
// attempt without republishing it.
//
// The returned error is nil only when the close completed safely —
// every in-flight read view finished and the close event was durably
// persisted. Use [DB.Shutdown] to get the full [CloseResult], including
// the close generation, its final state and the number of pending views.
func (db *DB) Close() error {
	return db.Shutdown(db.timeout).Err
}

// Shutdown performs a unified close and reports its full result.
//
// It stops accepting new operations, waits for in-flight read views
// and the background cleanup to finish within the grace period (the
// database timeout when grace is zero), persists a close event in the
// lifecycle journal and then closes both SQL handles. A failed close
// is itself durable and still releases the file locks; the next open
// recovers the stale event instead of republishing old results.
func (db *DB) Shutdown(grace time.Duration) CloseResult {
	// Stop the background manager and wait for a cleanup in progress
	// to finish before journaling the close.
	if db.bgStop != nil {
		db.bgOnce.Do(func() { close(db.bgStop) })
		<-db.bgDone
	}

	res := db.lc.Shutdown(grace)

	// Close the SQL handles exactly once; a repeated Shutdown must
	// keep returning the original result instead of a stale error.
	db.closeOnce.Do(func() {
		var closeErr error
		if err := db.sdb.RW.Close(); err != nil {
			closeErr = err
		}
		if err := db.sdb.RO.Close(); closeErr == nil {
			closeErr = err
		}
		db.closeErr = closeErr
	})
	if res.Err == nil {
		res.Err = db.closeErr
	}
	if db.closeErr != nil {
		res.Safe = false
	}
	return res
}

// startBgManager starts the goroutine than runs
// in the background and deletes expired keys.
// Triggers every 60 seconds, deletes up all expired keys.
// Closing bgStop ends the loop and bgDone is closed afterwards,
// so a shutdown can wait for a cleanup in progress to finish.
func (db *DB) startBgManager() {
	// TODO: needs further investigation. Deleting all keys may be expensive
	// and lead to timeouts for concurrent write operations.
	// Adaptive limits based on the number of changed keys may be a solution.
	// (see https://redis.io/docs/management/config-file/ > SNAPSHOTTING)
	// And it doesn't help that SQLite's drivers do not support DELETE LIMIT,
	// so we have to use DELETE IN (SELECT ...), which is more expensive.
	const interval = 60 * time.Second
	const nKeys = 0

	ticker := time.NewTicker(interval)
	stop := make(chan struct{})
	done := make(chan struct{})
	db.bgStop = stop
	db.bgDone = done
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				ticker.Stop()
				return
			case <-ticker.C:
				count, err := db.keyDB.DeleteExpired(nKeys)
				if err != nil {
					db.log.Error("bg: delete expired keys", "error", err)
				} else {
					db.log.Info("bg: delete expired keys", "count", count)
				}
			}
		}
	}()
}

// Tx is a Redis-like database transaction.
// Same as [DB], Tx provides access to data structures like keys,
// strings, and hashes. The difference is that you call Tx methods
// within a transaction managed by [DB.Update] or [DB.View].
type Tx struct {
	tx     sqlx.Tx
	hashTx *rhash.Tx
	keyTx  *rkey.Tx
	listTx *rlist.Tx
	setTx  *rset.Tx
	strTx  *rstring.Tx
	zsetTx *rzset.Tx
}

// newTx creates a new database transaction.
func newTx(dialect sqlx.Dialect, tx sqlx.Tx) *Tx {
	return &Tx{tx: tx,
		hashTx: rhash.NewTx(dialect, tx),
		keyTx:  rkey.NewTx(dialect, tx),
		listTx: rlist.NewTx(dialect, tx),
		setTx:  rset.NewTx(dialect, tx),
		strTx:  rstring.NewTx(dialect, tx),
		zsetTx: rzset.NewTx(dialect, tx),
	}
}

// Hash returns the hash transaction.
func (tx *Tx) Hash() *rhash.Tx {
	return tx.hashTx
}

// Keys returns the key transaction.
func (tx *Tx) Key() *rkey.Tx {
	return tx.keyTx
}

// List returns the list transaction.
func (tx *Tx) List() *rlist.Tx {
	return tx.listTx
}

// Set returns the set transaction.
func (tx *Tx) Set() *rset.Tx {
	return tx.setTx
}

// Str returns the string transaction.
func (tx *Tx) Str() *rstring.Tx {
	return tx.strTx
}

// ZSet returns the sorted set transaction.
func (tx *Tx) ZSet() *rzset.Tx {
	return tx.zsetTx
}

// applyOptions applies custom options to the
// default options and returns the result.
func applyOptions(opts Options, custom *Options) *Options {
	if custom == nil {
		return &opts
	}
	if custom.DriverName != "" {
		opts.DriverName = custom.DriverName
	}
	if custom.Pragma != nil {
		opts.Pragma = custom.Pragma
	}
	if custom.Timeout != 0 {
		opts.Timeout = custom.Timeout
	}
	if custom.Logger != nil {
		opts.Logger = custom.Logger
	}
	return &opts
}

// newSQLOptions creates SQL options from options.
// Infers the SQL dialect from the driver name.
func newSQLOptions(opts *Options) *sqlx.Options {
	return &sqlx.Options{
		Dialect:  sqlx.InferDialect(opts.DriverName),
		Pragma:   opts.Pragma,
		Timeout:  opts.Timeout,
		ReadOnly: opts.readOnly,
	}
}
