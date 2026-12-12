-- Lifecycle journal.
-- Persists transaction generations and database close events,
-- so the state of a close/reopen cycle can be verified after
-- the process restarts without any in-memory state.
--
-- kind:
--   1 - write transaction generation
--   2 - database close event
--
-- state:
--   1 - processing (a close was started but never finalized)
--   2 - committed (a write transaction committed successfully)
--   3 - failed (a close failed to persist or finalize)
--   4 - closed (a close completed safely)
--   5 - recovered (a stale processing close was finalized on reopen)
create table if not exists
lifecycle (
    id      integer primary key,
    gen     integer not null,
    kind    integer not null,
    state   integer not null,
    readonly integer not null,
    detail  text not null,
    mtime   integer not null
) strict;

create index if not exists
lifecycle_gen_idx on lifecycle (gen);

create index if not exists
lifecycle_kind_idx on lifecycle (kind, id);
