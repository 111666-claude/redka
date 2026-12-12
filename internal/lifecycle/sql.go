package lifecycle

import (
	"database/sql"
	"time"

	"github.com/nalgeon/redka/internal/sqlx"
)

// queries holds dialect-specific SQL statements.
type queries struct {
	insert       string
	recoverStale string
	staleGens    string
	maxGen       string
	lastByKind   string
	selectAll    string
	selectFrom   string
	selectRange  string
	selectKind   string
}

var sqliteQ = queries{
	insert: `
	insert into lifecycle (gen, kind, state, readonly, detail, mtime)
	values (?, ?, ?, ?, ?, ?)`,

	recoverStale: `
	update lifecycle
	set state = ?, mtime = ?
	where kind = 2 and state = 1`,

	staleGens: `
	select distinct gen from lifecycle
	where kind = 2 and state = 1
	order by gen asc`,

	maxGen: `
	select max(gen) from lifecycle`,

	lastByKind: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where kind = ?
	order by id desc
	limit 1`,

	selectAll: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	order by id asc`,

	selectFrom: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where gen >= ?
	order by id asc`,

	selectRange: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where gen between ? and ?
	order by id asc`,

	selectKind: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where kind = ?
	order by id asc`,
}

var postgresQ = queries{
	insert: `
	insert into lifecycle (gen, kind, state, readonly, detail, mtime)
	values ($1, $2, $3, $4, $5, $6)`,

	recoverStale: `
	update lifecycle
	set state = $1, mtime = $2
	where kind = 2 and state = 1`,

	staleGens: `
	select distinct gen from lifecycle
	where kind = 2 and state = 1
	order by gen asc`,

	maxGen: `
	select max(gen) from lifecycle`,

	lastByKind: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where kind = $1
	order by id desc
	limit 1`,

	selectAll: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	order by id asc`,

	selectFrom: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where gen >= $1
	order by id asc`,

	selectRange: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where gen between $1 and $2
	order by id asc`,

	selectKind: `
	select id, gen, kind, state, readonly, detail, mtime
	from lifecycle
	where kind = $1
	order by id asc`,
}

// sql returns the queries for the manager dialect.
func (m *Manager) sql() *queries {
	if m.dialect == sqlx.DialectPostgres {
		return &postgresQ
	}
	return &sqliteQ
}

// scanRecord scans one journal row.
func scanRecord(rows *sql.Rows) (Record, error) {
	var (
		r        Record
		kind     int
		state    int
		readOnly int
		mtime    int64
	)
	err := rows.Scan(&r.ID, &r.Gen, &kind, &state, &readOnly, &r.Detail, &mtime)
	if err != nil {
		return Record{}, err
	}
	r.Kind = Kind(kind)
	r.State = State(state)
	r.ReadOnly = readOnly != 0
	r.MTime = time.UnixMilli(mtime)
	return r, nil
}
