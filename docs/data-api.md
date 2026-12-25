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

## When the application does not load

A node whose deployment does not load exits when it starts. With `CELLD_DATA_TOKEN_FILE`
it stays instead, if no healthy node of the fleet lives, and serves `/data/` only:

- Cells open with an empty module in place of the code. No event of the application runs:
  requests, alarms, crons, queues and Workflows are refused or stay asleep, and nothing of
  them is lost.
- `/.well-known/celld/health` answers 503 with `{"ok":false,"reason":"data_only"}`, and
  every visitor gets 503. The error of the application is in the log of the node.
- The peers read its lease as that of a node that stops, so they give it no cells and no
  log to follow.
- It tries the same deployment again after 10 seconds, and then after pauses that double
  up to 5 minutes, because the reason can pass. It also looks for another deployment and
  for a healthy node, every `CELLD_DEPLOY_POLL_S` and at least every 10 seconds. When the
  application loads, or one of these is there, it hands its cells over and exits with 0.
  The orchestrator starts it again, and that start is an ordinary one. `POST /reload` reads
  the token file, but does not try the deployment.

A deployment that cannot be read from the bucket is not such a case, and the node exits.
On a node that already runs, a bad deployment changes nothing: the one before it goes on.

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

Run the file in one transaction. Rows can refer to rows that come later.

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

## Requests to the bucket

A request costs one `GET` to see that the cell exists, and nothing if the node that is
asked has it open. A cell that no node has open costs its activation as well. A node for
data only makes one `GET` and one `LIST`, and a `GET` for each live node, every time it
looks for its end. The
answer waits until every write that it shows is durable, as an answer of the application
does.

An export of a database that is on the disk of the node costs nothing more. If celld has
opened a large database without loading it whole, the export loads the pages that the
node does not have yet.
