# Build celld

`cargo build --release --locked` in the root of the repository builds the
server. The Dockerfile runs the same command.

## The guards in SQLite

celld compiles the SQLite of `libsqlite3-sys` with one header of its own,
`crates/ltx/sqlite/celld_sqlite_guard.h`. `sqlite3.c` itself is unchanged.
Without the header, SQL of an application can end the whole node in two ways:

- A write to an FTS5 table when one of its shadow tables has a trigger, an
  index, or a foreign key.
- A virtual table that leads back to itself, for example by a trigger on a
  shadow table of `vec0`. Such a statement now fails with "the SQL statement ran
  too many statements inside each other and was undone".

The header says how the guards work.

`.cargo/config.toml` sets two variables for the compiler:

| Variable | Value |
| --- | --- |
| `CPATH` | the directory `crates/ltx/sqlite` |
| `LIBSQLITE3_FLAGS` | `-DSQLITE_CUSTOM_INCLUDE=celld_sqlite_guard.h` |

A variable that your environment sets replaces the one of the file. Then add the
value above to yours: directories in `CPATH` have a colon between them, flags in
`LIBSQLITE3_FLAGS` a space. Cargo reads the file only when it runs inside the
repository, and a Dockerfile must copy `.cargo` too.

A build without the guards never succeeds:

- Without the flag, the link fails with the undefined symbol
  `celld_sqlite_guard_v2_see_docs_building_md`.
- With the flag and without the directory, the compiler does not find
  `celld_sqlite_guard.h`.
- With another version of SQLite, a static assertion fails. The guards use
  private names of SQLite, so each update of `rusqlite` is a deliberate step:
  change the version in the header, run `cargo test -p celld fts5` and
  `cargo test -p celld nested`, and read the release notes of SQLite on FTS5
  savepoints. A guard can go when its tests pass without it.
