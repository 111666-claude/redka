package rset

// Postgres queries for the set repository.
var postgres = queries{
	// Same as the SQLite query, but with a like-style pattern.
	snapCopy: `
	insert into rset_snap_item (sid, pos, elem)
	select
		$1,
		cast(row_number() over (order by s.rowid) as integer),
		s.elem
	from rset s join rkey on s.kid = rkey.id and rkey.type = 3
	where
		rkey.key = $2 and (rkey.etime is null or rkey.etime > $3)
		and s.elem like $4`,

	scan: `
	select rset.rowid, elem
	from rset join rkey on kid = rkey.id and type = 3
	where
		key = $1 and (etime is null or etime > $2)
		and rset.rowid > $3 and elem like $4
	order by rset.rowid asc
	limit $5`,
}

func init() {
	postgres.add1 = sqlite.add1
	postgres.add2 = sqlite.add2
	postgres.clone = sqlite.clone
	postgres.delete1 = sqlite.delete1
	postgres.delete2 = sqlite.delete2
	postgres.deleteKey1 = sqlite.deleteKey1
	postgres.deleteKey2 = sqlite.deleteKey2
	postgres.diff = sqlite.diff
	postgres.diffStore = sqlite.diffStore
	postgres.exists = sqlite.exists
	postgres.inter = sqlite.inter
	postgres.interStore = sqlite.interStore
	postgres.items = sqlite.items
	postgres.len = sqlite.len
	postgres.pop1 = sqlite.pop1
	postgres.pop2 = sqlite.pop2
	postgres.random = sqlite.random
	// postgres.scan = sqlite.scan
	postgres.snapAdvance = sqlite.snapAdvance
	postgres.snapCreate = sqlite.snapCreate
	postgres.snapDone = sqlite.snapDone
	postgres.snapFail = sqlite.snapFail
	postgres.snapGC = sqlite.snapGC
	postgres.snapGCItems = sqlite.snapGCItems
	postgres.snapGet = sqlite.snapGet
	postgres.snapPage = sqlite.snapPage
	postgres.snapStatus = sqlite.snapStatus
	postgres.union = sqlite.union
	postgres.unionStore = sqlite.unionStore
}
