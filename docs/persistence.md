# Persistence

Redka stores data in a SQL database using the following tables:

```
rkey
---
id       integer primary key
key      text not null
type     integer not null    -- 1 string, 2 list, 3 set, 4 hash, 5 sorted set
version  integer not null    -- incremented when the key value is updated
etime    integer             -- expiration timestamp in unix milliseconds
mtime    integer not null    -- modification timestamp in unix milliseconds
len      integer             -- number of child elements

rstring
---
kid      integer not null    -- FK -> rkey.id
value    blob not null

rlist
---
kid      integer not null    -- FK -> rkey.id
pos      real not null       -- is used for ordering, but is not an index
elem     blob not null

rset
---
kid      integer not null    -- FK -> rkey.id
elem     blob not null

rhash
---
kid      integer not null    -- FK -> rkey.id
field    text not null
value    blob not null

rzset
---
kid      integer not null    -- FK -> rkey.id
elem     blob not null
score    real not null
```

To access the data with SQL, use views instead of tables:

```sql
select * from vstring;
```

```
┌─────┬──────┬───────┬───────┬─────────────────────┐
│ kid │ key  │ value │ etime │        mtime        │
├─────┼──────┼───────┼───────┼─────────────────────┤
│ 1   │ name │ alice │       │ 2024-04-03 16:58:14 │
│ 2   │ age  │ 50    │       │ 2024-04-03 16:34:52 │
└─────┴──────┴───────┴───────┴─────────────────────┘
```

`etime` and `mtime` are in UTC.

There is a separate view for every data type:

```
vkey  vstring  vlist  vset  vhash  vzset
```

## Lifecycle journal

The `lifecycle` table records durable transaction generations and
database close events. It makes the outcome of a close/reopen cycle
verifiable through ordinary SQL queries, without relying on any
in-memory process state.

```
lifecycle
---
id        integer primary key
gen       integer not null    -- transaction generation
kind      integer not null    -- 1 write transaction, 2 close event
state     integer not null    -- 1 processing, 2 committed,
                               -- 3 failed, 4 closed, 5 recovered
readonly  integer not null    -- whether the handle was read-only
detail    text not null       -- error detail for failed events
mtime     integer not null    -- event timestamp in unix milliseconds
```

A writable transaction writes a `processing` marker in the same
database transaction as its changes, followed by a `committed`
marker before the commit. If the transaction rolls back, neither
the changes nor the marker survive, and a `failed` row is persisted
in a separate transaction. Therefore a reopen only ever shows the
results of complete transactions; unfinished changes never appear
with guessed values.

A safe close writes a `closed` event. A close that fails to persist
writes a `failed` event instead, still releases the file locks so a
reopen remains possible, and the stale `processing` events are marked
`recovered` on the next open. The next close always starts a fresh
generation and never republishes an old result.

From Go code, inspect the journal through the `DB.Lifecycle()` query
methods (`LastResult`, `LastClose`, `History`, `CloseHistory`); their
answers come solely from this table.

