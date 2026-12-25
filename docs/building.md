# Build celld

`cargo build --release --locked` in the root of the repository builds the
server. The Dockerfile runs the same command.

## The guard in SQLite

celld compiles the SQLite of `libsqlite3-sys` with one header of its own,
`crates/ltx/sqlite/celld_fts5_guard.h`. Without the header, a write to an FTS5
table ends the whole node when one of its shadow tables has a trigger, an index,
or a foreign key. The header says how the guard works. `sqlite3.c` itself is
unchanged.

`.cargo/config.toml` sets two variables for the compiler:

| Variable | Value |
| --- | --- |
| `CPATH` | the directory `crates/ltx/sqlite` |
| `LIBSQLITE3_FLAGS` | `-DSQLITE_CUSTOM_INCLUDE=celld_fts5_guard.h` |

A variable that your environment sets replaces the one of the file. Then add the
value above to yours: directories in `CPATH` have a colon between them, flags in
`LIBSQLITE3_FLAGS` a space. Cargo reads the file only when it runs inside the
repository, and a Dockerfile must copy `.cargo` too.

A build without the guard never succeeds:

- Without the flag, the link fails with the undefined symbol
  `celld_fts5_guard_v1_see_docs_building_md`.
- With the flag and without the directory, the compiler does not find
  `celld_fts5_guard.h`.
- With another version of SQLite, a static assertion fails. The guard uses
  private names of SQLite, so each update of `rusqlite` is a deliberate step:
  change the version in the header, run `cargo test -p celld fts5`, and read
  the release notes of SQLite on FTS5 savepoints. The guard can go when the
  tests pass without it.
