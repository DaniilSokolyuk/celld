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
- [KV, Queues and R2](data-services.md) stay open too, because they need no code of the
  application. A message that is sent there waits for the consumer.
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

Run the file in one transaction, or [import](#import-an-sql-file-into-d1) it. Rows can refer
to rows that come later.

### Limits of an export

The text goes out as it is read. The node holds a few pieces of 64 KiB and one row of it,
never a whole table, and needs no disk for a copy. A slow reader makes the export wait.
The owner of the cells runs four exports at once. One more gets 503 with `not_run`.

While it lasts, SQLite cannot start the WAL of the database over, so what the application
writes takes more disk. The export ends when the WAL has grown by
`CELLD_DATA_READ_WAL_MB` (512), or after `CELLD_DATA_READ_TIMEOUT_S` (3600). After it
the next writes start the WAL over and cut its file to 4 MiB.

No write waits for the export. After it the object writes over the WAL from its start. The file
keeps its length, so up to `CELLD_DATA_READ_WAL_MB` more of the disk, until the object
sleeps or celld shortens it.

The cell stays open meanwhile, so it is not evicted for being idle. A new deployment takes
it after `CELLD_DEPLOY_MAX_AGE_S`, as it does with a cell that has a long request. A node
that stops ends the export with its other requests.

## Run SQL in a cell

`POST /data/<cell>/sql` runs SQL in a D1 database or in the database of a Durable Object.
The code of the application takes no part, so this works also when that code is broken.
Each line of the body is one statement as JSON, and all of them are one transaction. Both
are true for the [KV of an object](#kv-of-an-object) as well:

```sh
curl -H "Authorization: Bearer $TOKEN" --data-binary @- \
  "http://10.0.0.12:8081/data/Room:9f.../sql" <<'END'
{"sql": "SELECT id, v FROM t WHERE id > ?", "args": [1]}
END
```

| Parameter | Meaning |
|---|---|
| `write=1` | The statements can write. Without it SQLite refuses each one that would change the database or the connection |
| `summary=1` | Only the numbers of each statement, without its columns and rows |
| `timeout_ms=<n>` | How long it may take. A write takes 30 seconds at most if this is not given, with its wait for the object. The request of a write has that time to arrive too, or `CELLD_DATA_READ_TIMEOUT_S` if this is not given |

The answer has JSON on each line. For each statement come its columns, its rows, and its
numbers:

```json
{"columns":["id","v"]}
[2,"a"]
[3,{"base64":"AP8="}]
{"changes":0,"rowsRead":2,"rowsWritten":0}
{"done":true,"rows":2,"statements":1}
```

**Only `done` says that the answer is complete**, and for a write that it is there and
proven. Otherwise the last line has `error` and [`state`](#errors), and `errorIndex` with
the number of the statement, from 0. An answer without such a line was cut off, and a write
is then `unknown`.

The numbers of a statement that changed something also have `lastRowId`, the row id of the
last `INSERT` of this request, or 0.

Values, in `args` and in rows:

| JSON | SQLite |
|---|---|
| `9007199254740993` | An integer, with all its digits |
| `1.0`, `1e300` | A real number. It always has a point or an exponent |
| `{"real": "Infinity"}`, `{"real": "-Infinity"}` | An infinite real number |
| `"text"` | Text. A zero byte is `\u0000` |
| `{"text_base64": "/w=="}` | Text that is not UTF-8 |
| `{"base64": "AP8="}` | A BLOB |
| `null` | NULL |

- A read has a snapshot and does not hold the object. Its limits are those of an
  [export](#limits-of-an-export), and it counts as one of the four that a node runs.
- A write runs between two events of the object. It waits for `blockConcurrencyWhile` and
  for a transaction of the application, and the events of the object wait until the write is
  proven. The request and the answer are kept on the disk meanwhile, so a slow caller
  holds nothing up.
- The next read of the application sees the write, also `ctx.storage.get()`: celld keeps no
  copy of a value beside the database. But an object that is in memory still has what it
  read into its own variables. An eviction starts it anew (`POST /evict/<cell>` at its node).
- The limits of a statement are those that the application has. `ATTACH`, `VACUUM`,
  `BEGIN` and extensions are refused, and so are the tables of celld (`_cf_*`). Their
  names can be seen in `sqlite_schema`.
- A line has at most 8 MiB.
- An object of a reserved class of celld can only be read.

### KV of an object

A line can also read or change the KV storage of a Durable Object (`ctx.storage.kv`, and
`get`, `put` and `list` of `ctx.storage`). It is part of the same transaction as the SQL:

| Line | Meaning |
|---|---|
| `{"kv": "list", "prefix": "a", "after": "a7", "limit": 100}` | The keys in the order of `storage.list()`, each on a line of its own with `key` and `value`. All three are optional. `cursor` in the numbers is the `after` of the next page, or `null` after the last one |
| `{"kv": "put", "key": "a", "value": 1}` | Write a key. This takes `write=1`, as the next two do |
| `{"kv": "delete", "key": "a"}` | Delete a key |
| `{"kv": "clear"}` | Delete every key. Tables stay |

`value` is JSON. What JSON has no form for is an object with the key `$`, which names its
kind:

| JSON | Value |
|---|---|
| `{"$": "undefined"}` | `undefined` |
| `{"$": "number", "v": "NaN"}` | `NaN`, `Infinity`, `-Infinity`, `-0` |
| `{"$": "bigint", "v": "12"}` | A bigint |
| `{"$": "date", "v": 1767258000000}` | A `Date`, in milliseconds |
| `{"$": "map", "v": [["a", 1]]}`, `{"$": "set", "v": [1]}` | A `Map`, a `Set` |
| `{"$": "regexp", "source": "a", "flags": "g"}` | A regular expression |
| `{"$": "error", "name": "TypeError", "message": "no"}` | An error, without its stack |
| `{"$": "Uint8Array", "v": "AP8="}` | A typed array, a `DataView`, or an `arraybuffer`, in BASE64 |
| `{"$": "utf16", "v": "ANg="}` | Text with half of a surrogate pair, in BASE64 |
| `{"$": "object", "id": 0, "v": {}}`, `{"$": "array", …}`, `{"$": "ref", "id": 0}` | An object that is met twice, and the second time |

The keys of an object come sorted, so a `put` of this form can change their order. An object that has a key `$` itself comes as `{"$": "object", "v": {…}}`. A hole in an array
comes as `null`. A value that has no JSON, for example one with a stub, comes with `error`
and `base64`.

**To keep a copy**, list with `"raw": true`. Then each key has `base64`, the bytes as they
are stored, and a `put` takes the same `base64`. To put a copy back, send `clear`, the
statements for the tables, and a `put` for each key in one request.

The alarm of the object is not part of its KV, and nothing here changes it.

For a large file into D1 take an [import](#import-an-sql-file-into-d1).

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

For each GB of new rows the node holds about 10 MB of memory more until they are in the
bucket.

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
history that it knows. If the cell was restored since, or was opened again and the bucket has a
write from after that, the answer is 409 and nothing runs. So a request that comes late does
not throw away what was written after it. An opening alone gives no 409, but for one: a node
that started again uploads a small database that it finds on its disk. A write that came to the
bucket just after you looked can give one too. Then read the history again.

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

## Workflows

`/data/workflows/<script>/<workflow>/instances` has the instances of a Workflow. `<script>`
is the name of the Worker, and `<workflow>` the `name` in its `workflows`. The paths under it,
the fields and the limits are those of the
[REST API of Cloudflare](https://developers.cloudflare.com/api/resources/workflows/subresources/instances/),
without its envelope. These requests go through JavaScript of celld in the objects of the
instances, not through code of the application.

| Request | Answer |
|---|---|
| `GET …/instances` | a page of the list, newest first |
| `POST …/instances` with `{"instance_id":"a","params":{}}` | creates one. Each field can be absent, also `instance_retention` and `location_hint` |
| `POST …/instances/batch` with an array of 1 to 100 of them | what was created, and an error for each that was not |
| `GET …/instances/<id>` | the status, the times, `params`, and `output` or `error` |
| `GET …/instances/<id>/steps` | the steps in the order in which they began |
| `PATCH …/instances/<id>/status` with `{"status":"pause"}` | `pause`, `resume`, `terminate` or `restart`, the last one also with `"from":{"name":"load","count":1,"type":"do"}` |
| `POST …/instances/<id>/events/<type>` with the payload | sends an event |
| `DELETE …/instances/<id>` | removes it, also from the list |
| `POST …/instances/batch/delete` with `{"instances":["a"]}` | the same for 1 to 100 |

```json
{"instances":[{"id":"a","status":"complete","created_on":"2026-12-25T12:00:00.000Z","modified_on":"2026-12-25T12:00:09.000Z","started_on":"2026-12-25T12:00:00.020Z","ended_on":"2026-12-25T12:00:09.000Z"}],"cursor":"1798200000000.a","complete_since":"2026-12-24T08:00:00.000Z"}
{"id":"a","status":"queued"}
{"created":[{"id":"b","status":"queued"}],"errors":[{"index":1,"id":"a","code":"instance.already_exists","message":"…","state":"not_run"}]}
{"id":"a","status":"complete","queued":"…","start":"…","end":"…","success":true,"error":null,"rollback":null,"trigger":{"source":"api"},"step_count":3,"params":{},"output":{"n":1}}
{"steps":[{"name":"load-1","type":"step","start":"…","end":"…","success":true,"config":{"retries":{"limit":5,"delay":10000,"backoff":"exponential"},"timeout":"10 minutes"},"attempts":[{"start":"…","end":"…","success":false,"error":{"name":"Error","message":"no answer"}},{"start":"…","end":"…","success":true,"error":null}],"output":{"n":1}},{"name":"nap-1","type":"sleep","start":"…","end":"…","finished":true,"error":null},{"name":"paid-1","type":"waitForEvent","start":"…","end":null,"finished":false,"error":null,"event_type":"paid","output":null}],"cursor":null,"complete":true}
{"status":"paused","timestamp":"2026-12-25T12:00:03.000Z"}
{"instanceId":"a","timestamp":"2026-12-25T12:00:03.000Z"}
{"deleted":[{"id":"a"}],"errors":[{"id":"b","code":"instance.not_found","message":"instance does not exist","state":"not_run"}]}
```

A page of the list takes `per_page` (50, at most 100), `cursor` from the page before,
`direction` (`desc` or `asc`), `status`, and `date_start` and `date_end`, which are times of
creation. A page of steps takes `per_page` (100, at most 1000), `cursor`, and `order` (`asc` or
`desc`). It ends before 4 MiB of JSON, but has one step at least. `complete` is false for an
instance that an older celld began, whose first steps have no order and are left out. A step
that an older celld ran has no `attempts`. The `end` of a sleep is when it will end, as long as
it sleeps.

A result comes as JSON. A `Date` is text, a `Map` is `{}`, a `BigInt` is text, and bytes are
`{"type":"Uint8Array","base64":"AQL/"}`. Half of a surrogate pair becomes U+FFFD. A result that
contains itself, or whose JSON is over 8 MiB, is `null`, and `output_omitted` says why;
`params_omitted` is the same for the parameters. The message of an error has at most 65,536
characters here, and 1,024 in the attempts before the last one. A step keeps its last 100
attempts.

An error has a `code` besides `error` and `state`. These are the names that Cloudflare has in
its messages, as `workflows.api.error.instance.not_found`:

| `code` | HTTP status | Meaning |
|---|---|---|
| `workflow.not_found`, `instance.not_found` | 404 | Cloudflare's numbers are 10200 and 10400 |
| `instance.already_exists` | 409 | the id is taken (10405) |
| `instance.duplicate_in_batch` | 200, in the batch | an earlier entry has the id (10415) |
| `instance.cannot_resume`, `instance.cannot_terminate`, `instance.cannot_send_event` | 409 | the instance has a status that does not permit this. It is in `status` |
| `instance.cannot_restart` | 409 | it has no step as in `from` |
| `instance.invalid_id`, `body` | 400, 413 | what was sent is wrong. Of a batch nothing is created or deleted |
| `no_application` | 503, or 200 in a batch | [the application does not load](#when-the-application-does-not-load), and nothing has run. The instances are kept |
| `stopping` | 503 | the node stops. `state` says whether the request can have run |
| `no_answer` | 502, or 200 in a batch | `state` says whether it can have run |

A pause of an instance that has ended changes nothing and is no error, as on Cloudflare. Its
status is in the answer.

The list:

- Every run is in it, whoever created it, for as long as its
  [retention](services/workflows.md) lasts. A run comes into the list when it has run for
  half a second, or when it sleeps or ends, if that is before. `GET …/instances/<id>` knows it at
  once.
- `complete_since` is when the list began. A run of an older celld comes into the list when
  it wakes, or if it is paused or has ended, when somebody reads it with `GET …/instances/<id>`.
- A page has the statuses of its moment. With `status`, a run that changes between two pages
  can come twice or be missing.
- `pause`, `resume`, `terminate`, `restart` and a delete are in the list only after they are
  proven durable. An answer with the state `unknown` can still take effect, and then the list
  follows within two minutes.
- A run does not wait for the list for longer than a second, and does not fail because of
  it. If the list does not answer, the run goes on, and its row comes five to ten seconds
  later, without another run of its code. If the list stays silent, the run asks it less and
  less often, up to every two minutes. Each time is one more write of the run.
- Rows of runs whose retention has ended are hidden, and leave with later writes.
- After a sleep a run is `waiting` in the list until it has run for half a second, so that a
  short wake costs no write. `GET …/instances/<id>` has the exact status.

Each row is one write in the object of the list, one for a run that ends within half a
second, and usually three for one that sleeps. What a person does to a run costs one row and
one more write of the run. With a follower none of this costs a `PUT` of its own. A node alone
pays a `PUT` for a write, though writes that come together share one, and the run waits for
its rows, for at most a second each.

A Workflow that the deployment does not have any more is `workflow.not_found`. Its runs still
leave when their retention ends. To see or delete them before, deploy it again.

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
