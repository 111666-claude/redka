# Sets

Sets are unordered collections of unique strings. Redka supports the following set-related commands:

```
Command      Go API                 Description
-------      ------                 -----------
SADD         DB.Set().Add           Adds one or more members to a set.
SCARD        DB.Set().Len           Returns the number of members in a set.
SDIFF        DB.Set().Diff          Returns the difference of multiple sets.
SDIFFSTORE   DB.Set().DiffStore     Stores the difference of multiple sets.
SINTER       DB.Set().Inter         Returns the intersection of multiple sets.
SINTERSTORE  DB.Set().InterStore    Stores the intersection of multiple sets.
SISMEMBER    DB.Set().Exists        Determines whether a member belongs to a set.
SMEMBERS     DB.Set().Items         Returns all members of a set.
SMOVE        DB.Set().Move          Moves a member from one set to another.
SPOP         DB.Set().Pop           Returns a random member after removing it.
SRANDMEMBER  DB.Set().Random        Returns a random member from a set.
SREM         DB.Set().Delete        Removes one or more members from a set.
SSCAN        DB.Set().Scanner       Iterates over members of a set.
SUNION       DB.Set().Union         Returns the union of multiple sets.
SUNIONSTORE  DB.Set().UnionStore    Stores the union of multiple sets.
```

The following set-related commands are not planned for 1.0:

```
SINTERCARD  SMISMEMBER
```

## Paginated scans

`DB.Set().Scan` (and `DB.Set().Scanner`) pages through the members of a set
using an opaque cursor. A scan starts with cursor `0` and is complete when
the returned cursor is `0` again.

The cursor is backed by a snapshot of the members taken when the scan starts.
While a scan is in progress, members added to or removed from the set do not
make the scan repeat members it has already returned or skip members it has
not reached yet:

-   The merged pages equal one stable read of the set.
-   Every member returned once is never returned again by the same scan.
-   Members deleted after the scan started are still returned.
-   Members added after the scan started are not returned, but are visible
    to any new scan, `Len`, `Items` or other plain read.

The cursor is persisted in the database, so it can be passed to another
connection, another process, or resumed after the database is reopened. A
failed page read does not advance the scan: retrying the same cursor returns
the same page. If a snapshot is removed by maintenance (snapshots older than
24 hours are cleaned up), the scan transparently continues with a fresh
snapshot, resuming after the members already returned.

Read-only databases cannot create snapshots. A fresh scan reads the current
set directly, while a cursor created by a writable connection can still be
resumed against the same database file.

The snapshot state is stored in the `rset_snap` and `rset_snap_item` tables
and exposed through the `vset_snap` and `vset_snap_item` views, so the
progress and failure history of a scan can be inspected with plain SQL:

```sql
select key, pattern, pos, pages, failures, done
from vset_snap;
```

In Go, `DB.Set().ScanState(key)` returns the same information
(`ScanState`): the last returned position, the number of pages read,
the number of failed reads, and whether the scan has finished.
