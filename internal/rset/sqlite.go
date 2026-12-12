package rset

// SQLite queries for the set repository.
var sqlite = queries{
	add1: `
	insert into
	rkey   (key, type, version, mtime, len)
	values ( $1,    3,       1,    $2,   0)
	on conflict (key) do update set
		type = case when rkey.type = excluded.type then rkey.type else null end,
		version = rkey.version + 1,
		mtime = excluded.mtime
	returning id`,

	add2: `
	insert into
	rset   (kid, elem)
	values ( $1,   $2)
	on conflict (kid, elem) do nothing
	returning 1`,

	clone: `
	insert into rset (kid, elem)
	select $1, elem
	from rset join rkey on kid = rkey.id and type = 3
	where key = $2 and (etime is null or etime > $3)`,

	delete1: `
	delete from rset
	where kid = (
			select id from rkey
			where key = ? and type = 3 and (etime is null or etime > ?)
		) and elem in (:elems)`,

	delete2: `
	update rkey set
		version = version + 1,
		mtime = $1,
		len = len - $2
	where key = $3 and type = 3 and (etime is null or etime > $4)`,

	deleteKey1: `
	delete from rset
	where kid = (
		select id from rkey
		where key = $1 and type = 3 and (etime is null or etime > $2)
	)`,

	deleteKey2: `
	update rkey set
		version = 0,
		mtime = 0,
		len = 0
	where key = $1 and type = 3 and (etime is null or etime > $2)`,

	diff: `
	with others as (
		select elem
		from rset
		where kid in (
			select id from rkey
			where key in (:keys) and type = 3 and (etime is null or etime > ?)
		)
	)
	select elem
	from rset
	where kid = (
		select id from rkey
		where key = ? and type = 3 and (etime is null or etime > ?)
	)
	and elem not in (select elem from others)`,

	diffStore: `
	with others as (
		select elem
		from rset
		where kid in (
			select id from rkey
			where key in (:keys) and type = 3 and (etime is null or etime > ?)
		)
	)
	insert into rset (kid, elem)
	select ?, elem
	from rset
	where kid = (
		select id from rkey
		where key = ? and type = 3 and (etime is null or etime > ?)
	)
	and elem not in (select elem from others)`,

	exists: `
	select count(*)
	from rset join rkey on kid = rkey.id and type = 3
	where key = $1 and (etime is null or etime > $2) and elem = $3`,

	inter: `
	select elem
	from rset join rkey on kid = rkey.id and type = 3
	where key in (:keys) and (etime is null or etime > ?)
	group by elem
	having count(distinct kid) = ?`,

	interStore: `
	insert into rset (kid, elem)
	select ?, elem
	from rset join rkey on kid = rkey.id and type = 3
	where key in (:keys) and (etime is null or etime > ?)
	group by elem
	having count(distinct kid) = ?`,

	items: `
	select elem
	from rset join rkey on kid = rkey.id and type = 3
	where key = $1 and (etime is null or etime > $2)`,

	len: `
	select len from rkey
	where key = $1 and type = 3 and (etime is null or etime > $2)`,

	pop1: `
	with chosen as (
		select rset.rowid
		from rset join rkey on kid = rkey.id and type = 3
		where key = $1 and (etime is null or etime > $2)
		order by random() limit 1
	)
	delete from rset
	where rowid in (select rowid from chosen)
	returning elem`,

	// Same as delete2.
	pop2: `
	update rkey set
		version = version + 1,
		mtime = $1,
		len = len - $2
	where key = $3 and type = 3 and (etime is null or etime > $4)`,

	random: `
	select elem
	from rset join rkey on kid = rkey.id and type = 3
	where key = $1 and (etime is null or etime > $2)
	order by random() limit 1`,

	scan: `
	select rset.rowid, elem
	from rset join rkey on kid = rkey.id and type = 3
	where
		key = $1 and (etime is null or etime > $2)
		and rset.rowid > $3 and elem glob $4
	limit $5`,

	// Snapshot queries. A snapshot freezes the matching members at the
	// moment the scan starts, so later pages are unaffected by concurrent
	// additions and deletions. The order is the insertion (rowid) order,
	// which matches a single stable read of the set.
	snapCreate: `
	insert into rset_snap (key, pattern, created) values ($1, $2, $3)
	returning id`,

	snapCopy: `
	insert into rset_snap_item (sid, pos, elem)
	select
		$1,
		cast(row_number() over (order by s.rowid) as integer),
		s.elem
	from rset s join rkey on s.kid = rkey.id and rkey.type = 3
	where
		rkey.key = $2 and (rkey.etime is null or rkey.etime > $3)
		and s.elem glob $4`,

	snapGet: `
	select key from rset_snap where id = $1`,

	// pos only moves forward, and only to a position that was actually
	// served, so a retried or failed page cannot regress the progress.
	snapAdvance: `
	update rset_snap
	set pos = $1, pages = pages + 1
	where id = $2 and pos < $1`,

	snapDone: `
	update rset_snap set done = 1 where id = $1`,

	snapFail: `
	update rset_snap set failures = failures + 1 where id = $1`,

	snapStatus: `
	select key, pattern, pos, pages, failures, done
	from rset_snap
	where key = $1
	order by id desc
	limit 1`,

	snapPage: `
	select pos, elem
	from rset_snap_item
	where sid = $1 and pos > $2
	order by pos
	limit $3`,

	snapGCItems: `
	delete from rset_snap_item
	where sid in (select id from rset_snap where created < $1)`,

	snapGC: `
	delete from rset_snap where created < $1`,

	union: `
	select elem
	from rset join rkey on kid = rkey.id and type = 3
	where key in (:keys) and (etime is null or etime > ?)
	group by elem`,

	unionStore: `
	insert into rset (kid, elem)
	select ?, elem
	from rset join rkey on kid = rkey.id and type = 3
	where key in (:keys) and (etime is null or etime > ?)
	group by elem`,
}
