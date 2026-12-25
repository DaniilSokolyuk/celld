# Data of cells for a control plane

A control plane can read the data of a cell from outside of the application. The
requests go to the [internal listener](security.md#use-the-internal-operator-api) of any
node, under `/data/<cell>`. A cell is named as in `/evict/<cell>`:
`__D1Database:<hex>` for a D1 database, and `<class>:<hex>` for a Durable Object.

No JavaScript of the application runs for a request. The node that owns the cell reads
the database over a connection of its own, on a snapshot, and the application goes on
meanwhile. If no node has the cell open, one opens it first, as it does for a request
of the application. This loads the Worker, but it does not construct the object.

## Open the paths

Write a token into a file, and set `CELLD_DATA_TOKEN_FILE` to its path on every node:

```sh
openssl rand -hex 32 > /run/secrets/celld-data-token
CELLD_DATA_TOKEN_FILE=/run/secrets/celld-data-token celld ...
```

- Without the setting the paths do not exist, and the answer is 404.
- The file holds one token of visible ASCII characters. Space around it does not count.
  A node with an empty or unreadable file does not start.
- `POST /reload` reads the file again. If that fails, the answer is 422, the old token
  stays, and the deployment is not reloaded.
- The token opens the data of every cell of the fleet. It travels without encryption, as
  everything on the internal listener.

Send the token with each request:

```sh
curl -H "Authorization: Bearer $TOKEN" http://10.0.0.12:8081/data/__D1Database:9f...
```

A request without the right token gets 401.

## Errors

A request that did not succeed has a JSON body with `error`, a text for people, and
`state`, which says what became of it:

| `state` | Meaning |
|---|---|
| `not_run` | Nothing has run. Send the request again if the error can pass |
| `failed` | It ran, and nothing of it is left |
| `unknown` | It may have run, for example because the owner went away before its answer |

A cell that does not exist gets 404 and `no such cell`. The question creates nothing in
the bucket.

## Look at a cell

`GET /data/<cell>` answers with the node that owns the cell, and with the size of its
database in bytes, without the WAL:

```json
{"cell":"__D1Database:9f...","node":"node-1","bytes":49152}
```

## Export a database as SQL

`GET /data/<cell>/export` answers with SQL text that builds an equal database in an empty
one:

```sh
curl -H "Authorization: Bearer $TOKEN" -o db.sql \
  http://10.0.0.12:8081/data/__D1Database:9f.../export
```

| Parameter | Meaning |
|---|---|
| `table=<name>` | Only this table, with its indexes and triggers. Give it once for each table. Without it all tables and views are exported. A table that is not there gets 400, with the names of those that are |
| `schema=0` | No `CREATE` statements |
| `data=0` | No rows |

**The last line says whether the file is complete:**

```sql
-- complete: 12 tables, 48210 rows
```

A file that ends in `-- not complete: <reason>`, or without such a line, is cut off. Its
status is 200 all the same, because the status goes out before the rows.

What the file has:

- All of it belongs to one state of the database. The application reads and writes
  meanwhile, and nothing of that is in the file.
- Tables come first, then rows, then indexes, triggers and views. Each value reads back as
  it was: large integers, every bit of a floating-point number, infinities, text with a
  zero byte, and text that is not UTF-8.
- The rowid of a table is kept where no column has it.
- Generated columns are left out of the rows. So are the tables of celld (`_cf_*`), of
  SQLite, and those in which a virtual table keeps its data. The rows of `fts5` and `vec0`
  tables are there. An `fts5` table with `content=''` does not store its rows, and a
  comment says so.
- No statement is longer than the limit of a cell, 100,000 bytes. A row that needs more
  comes in parts: the file creates the table `celld_export_parts`, puts the row together
  from it, and drops it at the end.

Run the file in one transaction, or [import](#import-an-sql-file-into-d1) it. Rows can refer
to rows that come later.

### Limits of an export

The text goes out as it is read. The node holds a few pieces of 64 KiB and one row of it,
never a whole table, and needs no disk for a copy. A slow reader makes the export wait.
The owner of the cells runs four exports at once. One more gets 503 with `not_run`.

While it lasts, SQLite cannot start the WAL of the database over, so what the application
writes takes more disk. The export ends when the WAL has grown by
`CELLD_DATA_READ_WAL_MB` (512), or after `CELLD_DATA_READ_TIMEOUT_S` (3600). After an
export beside many writes celld can shorten the WAL, which uploads an image of the
database ([guarantees](guarantees.md)).

The cell stays open meanwhile, so it is not evicted for being idle. A new deployment takes
it after `CELLD_DEPLOY_MAX_AGE_S`, as it does with a cell that has a long request. A node
that stops ends the export with its other requests.

## Import an SQL file into D1

`POST /data/<cell>/import?id=<id>` runs the SQL text of its body in a D1 database. All of
the file is in the database afterwards, or nothing of it:

```sh
curl -H "Authorization: Bearer $TOKEN" -T db.sql -X POST \
  "http://10.0.0.12:8081/data/__D1Database:9f.../import?id=load-7"
```

| Parameter | Meaning |
|---|---|
| `id` | A name for this import, 1 to 100 visible ASCII characters. Use a new one for each file |
| `create=1` | Create the cell if it does not exist. Without it the answer is 404 |

The answer has one line of JSON for each second, and the last line says how it ended:

```json
{"bytes":73400320,"id":"load-7","state":"running","statements":81233}
{"changes":190412,"done":true,"duration_ms":9120,"id":"load-7","rows_read":8,"size":209715200,"statements":190420}
```

| Last line | Meaning |
|---|---|
| `"done": true` | All of it is in the database and durable. `changes` counts the rows that were written, `rows_read` those that were read, both as D1 of celld counts them for a query. `size` is the size of the database in bytes. `duration_ms` is without the wait for the proof |
| `"state": "failed"` | The database is as it was before. `error` says why, and `statement` is the number of the statement, from 1 |
| `"state": "unknown"` | The rows were written, and nobody has proven that they stay. The node waits for the bucket for as long as an import may take, so this is an outage and no slow upload |
| No such line | The connection broke. Ask, as below |

An import that did not begin has a status other than 200 and `not_run`.

**Ask for the end** with `GET /data/<cell>/import?id=<id>`. The answer is a line as above,
also from the next owner after a crash: the outcome is written in the transaction of the
file. A file that is sent again with the `id` of an import that is done does not run, and
gets the outcome of the first. A database remembers its last 16 imports.

| Answer | Meaning |
|---|---|
| `"state": "running"` | The file is on its way |
| `"state": "unknown"` with `bytes` | The rows are written and not yet durable. Ask again |
| `"state": "unknown"` with `"in_database": false` | Nothing of it is in the database: it did not arrive, or its node went away. Send the file again with the same `id` |
| `"state": "unknown"` with `error` alone | It is none of the last 16 imports. It can be done. Look whether its rows are there before you send the file again |
| `"state": "failed"` | It failed, and `error` says why. The database is as it was before |

An answer can be there before the end of the file, for example if its first statement is
wrong. The node then reads the rest of the body and throws it away, so that the answer
arrives.

### What the application sees

The database is closed from the beginning until the rows are durable. Each query of the
application, to read or to write, fails at once with `Currently processing a long-running
import.` An export gets the same error, with 409 and `not_run`. Other
databases and objects go on.

An export that runs already goes on, and has nothing of the import. The import does not
wait for it. Its rows stay in the WAL for as long as the export reads, and if they are more
than `CELLD_DATA_READ_WAL_MB`, the export ends as not complete.

### What a file can have

- The statements have the limits of an application: 100,000 bytes for one, no `ATTACH` and
  no tables of celld (`_cf_*`).
- `BEGIN`, `COMMIT`, `ROLLBACK` and `SAVEPOINT` are errors, because the import is one
  transaction.
- Foreign keys are enforced, with `ON DELETE CASCADE` and the like. If a row comes before
  the one that it refers to, begin the file with `PRAGMA defer_foreign_keys=TRUE`, as an
  export does. The check then comes at the end.
- A dump of the `sqlite3` tool begins with `PRAGMA foreign_keys=OFF`. As the **first**
  statement, and only there, it has an effect: nothing cascades, a table can come before
  the one that it refers to, and the whole database is checked at the end. That check takes
  time in a large database. Rows that referred to nothing before the file are no error. In a
  table without rowids only their number is compared. SQLite cannot check a key whose parent
  has no unique index for it. Such a table comes in, and the last line names it in
  `unchecked`. A later statement that uses the key fails.

### Limits of an import

A node runs one import at a time. One more gets 409 with `not_run`. An import ends, and the
database is as before, when:

- it takes longer than `CELLD_DATA_IMPORT_TIMEOUT_S` (3600);
- nothing of the file comes for `CELLD_DATA_IMPORT_IDLE_S` (60);
- the disk of the node gets short. The new rows need up to three times their size there:
  in the WAL, in the database, and in the file for the bucket. 512 MiB stay free for the
  other cells;
- the node stops, or takes a new deployment for this database.

SQLite cannot be interrupted while it sorts for a `CREATE INDEX`, so such a statement ends
before a limit is seen.

## Find a point of a cell

`GET /data/<cell>/history` gives the last point that the cell can go back to, and with
`?timestamp=2026-01-31T12:00:00Z`, or a Unix time, the last one that is not later than that
time. The answer is that of [`celld cell history --json`](README.md#list-durable-objects).

Any node answers. If the cell is open, its node waits until the bucket has all that is
committed, which its next upload brings (`CELLD_LOG_FLUSH_MS`). So without `timestamp` the answer
is the state of now. The request writes nothing and does not open a cell. It costs a
`LIST` for each 1000 objects of the history, and about ten small `GET`.

## Put a cell back to a point

`POST /data/<cell>/restore?id=<id>&bookmark=<bookmark>&seen=<bookmark>` puts a D1
database or a Durable Object back to a point of its history. [Its
history](#find-a-point-of-a-cell) has the bookmarks. The caller chooses the id, 1 to 100
visible ASCII characters, and a new one for each restore. `seen` is the last bookmark of the
history that it knows. If the cell was restored or went to another node since, the answer is
409 and nothing runs. So a request that comes late does not throw away what was written after
it. A cell that nobody wrote to can give a 409 as well: read its history again.

```sh
curl -H "Authorization: Bearer $TOKEN" -X POST \
  "http://10.0.0.12:8081/data/__D1Database:9f.../restore?id=r-17&bookmark=0000000000000002-0000000000000007&seen=0000000000000002-00000000000000c1"
```

The answer has one line of JSON for each second, and the last line says how it ended:

```json
{"id":"r-17","phase":"building","state":"running"}
{"bookmark":"0000000000000002-0000000000000007","bytes":7340032,"done":true,"epoch":3,"id":"r-17","node":"node-1","now":"0000000000000003-00000000002000c1","previous_bookmark":"0000000000000002-00000000000000c1","state":"done"}
```

- `building`: the old state is put together from the bucket, and the application goes on.
- `closing`: the requests that the cell has end, and new ones wait. If this takes longer
  than `CELLD_OPERATION_DEADLINE_MS`, the restore fails and nothing is changed. That happens
  to a request that calls another object which calls this one again: the two wait for each
  other. Try again when there are fewer of them.
- `writing`: the snapshot goes to the bucket. New requests still wait. One that waits longer
  than `CELLD_OPERATION_DEADLINE_MS` fails, which happens with a database of some GB.

The object starts anew. Its WebSockets are closed, also those that hibernate.

What was written between the point and the restore is no longer in the cell. It stays in the
history: a restore to `previous_bookmark` brings it back, for at least `CELLD_LTX_RETENTION_SECS`.

| `state` | Meaning |
|---|---|
| `done` | The cell stands on the restored state |
| `failed` | The cell is as it was |
| `unknown` | Nobody can prove which of the two it is. If `error` says so, ask again: its node does not answer, and can still go on. Else look at the data |
| `running` | It has no end yet |
| `none` | None of the last 16 restores of the cell has this id |

**Ask for the end** with `GET /data/<cell>/restore?id=<id>`. Any node answers, at once and in
each phase, and the cell stays as it is. A `POST` with the id of one of the last 16
restores gives its end again and restores nothing, and with another `bookmark` it is a 409. While one runs, or has no known end, another gets 409.

If its node dies, a node takes the cell with the next scan for alarms. The first `GET` then
finds out how the restore ended.

A cell with facets is refused, because they have databases of their own
([restore](README.md#list-durable-objects)). A node runs one restore at a time and needs
room for the compressed database twice in its temporary directory, beside an eighth of that
disk that stays free. It looks at that before it begins. The memory does not depend on the
size of the database, if that directory is not in memory.

In the bucket the last restore of a cell is `cells/<cell>/restore.json`. A restore reads the
objects of the history up to the point once. It writes the snapshot, three times the
ownership record, three times `restore.json`, and one entry for the scan. A `GET` reads
`restore.json`, and lists the history only after a crash.

## Requests to the bucket

A request costs one `GET` to see that the cell exists, and nothing if the node that is
asked has it open. A cell that no node has open costs its activation as well. The
answer waits until every write that it shows is durable, as an answer of the application
does.

An export of a database that is on the disk of the node costs nothing more. If celld has
opened a large database without loading it whole, the export loads the pages that the
node does not have yet.
