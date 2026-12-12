-- Lifecycle journal (see sqlite.sql for the field semantics).
create table if not exists
lifecycle (
    id       serial primary key,
    gen      integer not null,
    kind     integer not null,
    state    integer not null,
    readonly integer not null,
    detail   text not null,
    mtime    bigint not null
);

create index if not exists
lifecycle_gen_idx on lifecycle (gen);

create index if not exists
lifecycle_kind_idx on lifecycle (kind, id);
