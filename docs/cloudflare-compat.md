# Cloudflare compatibility

This page lists only the differences from the linked Cloudflare APIs. An entry
without a note matches Cloudflare.

- **Yes**: implemented, except for the listed differences.
- **Partial**: a substantial part is unavailable.
- **Experimental**: can change without notice.
- **No**: not implemented.

celld rejects an unsupported configuration or API at deployment or first use.
An unsupported feature that does not cause an error is a defect.

## Services

| service | status |
| --- | --- |
| [Workers](services/workers.md) | **Yes** |
| [Durable Objects](services/durable-objects.md) | **Yes** |
| [Durable Object Facets](services/durable-object-facets.md) | **Yes** |
| [Containers](services/containers.md) | **Experimental** |
| [Static assets](services/static-assets.md) | **Yes** |
| [Cron Triggers](services/cron-triggers.md) | **Yes** |
| [Dynamic Workers](services/dynamic-workers.md) | **Yes** |
| [KV](services/kv.md) | **Yes** |
| [Queues](services/queues.md) | **Yes** |
| [D1](services/d1.md) | **Yes** — other [limits](services/d1.md#differences-from-cloudflare) of a result, of a `batch()`, and of the time of a statement |
| [Workflows](services/workflows.md) | **Yes** |
| [R2](services/r2.md) | **Yes** — `complete()` of a multipart upload takes no list with gaps; on Azure an upload stays on its node; your bucket needs [a rule that ends abandoned uploads](services/r2.md#uploads-that-nobody-completes) |
| Workers AI | **No** |
| Vectorize | **No** |
| Hyperdrive | **No** |
| Browser Rendering | **No** |
| Email Workers | **No** |
| [Python Workers](services/workers.md#python-workers) | **Partial** — `fetch` handlers on the Pyodide 0.28 runtime line |

## Runtime APIs

| API | status |
| --- | --- |
| [Fetch, Request, Response, and Headers](#fetch-request-response-and-headers) | **Yes** |
| [Bindings](#bindings) | **Yes** |
| [Context](#context) | **Yes** |
| [Handlers](#handlers) | **Yes** |
| [RPC](#rpc) | **Yes** |
| [Streams](#streams) | **Yes** |
| Encoding | **Yes** |
| [WebSockets](#websockets) | **Yes** |
| [Web Crypto](#web-crypto) | **Yes** |
| [Web standards](#web-standards) | **Yes** |
| WebAssembly | **Yes** |
| [Performance and timers](#performance-and-timers) | **Yes** |
| Console | **Yes** |
| [Node.js compatibility](#nodejs-compatibility) | **Partial** |
| [Cache](#cache) | **Partial** |
| HTMLRewriter | **Yes** |
| [TCP sockets](#tcp-sockets) | **Yes** |
| EventSource | **Yes** |
| MessageChannel | **Yes** |
| BroadcastChannel | **No** |

### [Fetch, Request, Response, and Headers](https://developers.cloudflare.com/workers/runtime-apis/fetch/)

- The `cache` request option is unavailable.
- An inbound `Request` has a `cf` object without Cloudflare edge fields. celld
  cannot prove the geolocation, colo, or TLS metadata.
- An outbound `fetch()` sends the host of its URL in `Host`. celld ignores a
  `Host` header that the application sets, or copies from an incoming request. A
  service binding or a `globalOutbound` Fetcher still receives that header.
- An outbound `fetch()` drops the application's `Proxy-*` headers, because the
  egress proxy would read them as its own. Each redirect is a new request to the
  proxy, or a direct one if `NO_PROXY` matches the new host. A redirect to a
  plain `http:` URL on another host reaches the proxy without credentials, so a
  proxy that requires them refuses it.
- The `statusText` of a `Response` does not reach an HTTP client. Workers sends it.
- `request.signal` does not fire when the client leaves during a streamed answer.
  The stream gets its `cancel()`; Workers does both.
- `fetch()` with `redirect: "follow"` repeats a small body that came in with a
  request at a 307 or 308. Workers throws for every body of a stream.
- After a redirect that `fetch()` follows, `response.url` is the first URL and
  `response.redirected` is `false`. To know where it went, use `redirect: "manual"` and
  follow the `Location` header yourself.
- The answer of a `fetch()` has an empty `statusText`. Use `status`.
- `fetch()` does not ask for a compressed answer, and does not unpack one: `text()` and
  `json()` then see the packed bytes. Cloudflare asks for one and unpacks it. It happens
  when the Worker sends `Accept-Encoding`, also with the headers of its client, or when
  the server packs without being asked. Delete that header before the `fetch()`, or read
  `response.body.pipeThrough(new DecompressionStream("gzip"))`. A Worker that only passes
  the answer on needs nothing, because the client gets the bytes and their
  `Content-Encoding`.
- celld sends the body of a `Response` as it is, as Cloudflare does with
  `encodeBody: "manual"`. By default Cloudflare packs a body whose `Content-Encoding`
  says so. Pack it with a `CompressionStream`, or do not set the header, also when you
  copy the headers of an answer that you have unpacked.
- celld removes `Content-Length` from a Worker response, except for a `HEAD`
  response.
- A remote Durable Object call cannot retry after request-body transmission
  starts because celld keeps no replay copy.
  celld waits up to 10 ms for the first 64 KiB of a stream. A body that is
  complete by then goes as bytes, which celld can send again.
- A remote Durable Object call waits for a rejected owner generation to change
  for at most `CELLD_OPERATION_DEADLINE_MS`. It waits as long when the owner
  takes no connection, because it has left or died. A node keeps at most 512
  such calls with 16 MiB of bodies, and further ones fail at once.
- A `DurableObjectRoutingError` has `retryable` set to `true`, also when the
  connection to the owner broke before the answer. That call may have run, and
  the message says so. Retry only what can run twice.
- The stop of a node cuts the calls that have not ended by then. The error of such a
  call to a Durable Object has `retryable` and `durableObjectReset` set to `true`, as
  for an object that Cloudflare resets. The call has run in part.
- A call whose write is not proven durable in time fails with
  `route failed: durability unproven`, and the message says that the call ran and that
  nobody knows whether its writes are kept.
  In D1 the same words follow `D1_ERROR`. The object begins again from what is proven,
  and the error has `durableObjectReset` set to `true` and no `retryable`: look before
  you write again. Cloudflare also tells you not to assume that a D1 write that timed out
  was rolled back. An error that ends in `the call did not run` leaves no doubt.
- An SQL statement that such a stop interrupts fails with the same two properties, also
  in D1. Its writes are undone. On Cloudflare the process ends with the statement.
  JavaScript that runs without a pause ends a second later
  (`CELLD_SQL_LAST_STATEMENT_MS`) with these properties too, and what it wrote can be
  kept.
- An answer that the application did not write has the header `x-celld-error`. Its
  value is `worker` when the application failed, `stopped` when the stop of a node
  cut the request, and `memory` when the heap of its isolate was full. A proxy can send
  a request that only reads again after `stopped`.
  celld removes this header from an answer of the application.
- A Worker can answer without reading the body of its request. celld then reads on
  for a second (`CELLD_UPLOAD_GRACE_MS`) before it closes the connection, so that
  the client gets the answer. workerd has the same time, and stops at 64 KiB as
  well. celld has no such limit, because a larger upload would lose its answer.
  celld says `connection: close` in such an answer. workerd does not, and a client can
  then lose the next request that it sends on the connection. When no more than 64 KiB
  of the body are left and have arrived, the connection stays open, as in workerd. While the
  Worker still holds the body after its answer, for example in `waitUntil()`, the answer
  does not say `close`. When the Worker lets go of it, the node reads the rest and throws it
  away, for `CELLD_UPLOAD_GRACE_MS` at most. A longer rest ends the connection without a
  word, as in workerd.

### [Bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/)

Only the binding types in the [services table](#services) are available.

### [Context](https://developers.cloudflare.com/workers/runtime-apis/context/)

- `passThroughOnException()` has no effect because celld has no CDN fallback.
- `ctx.facets` is available only inside a Durable Object.
- `ctx.waitUntil()` in the `close` listener of a socket that a Worker holds comes
  too late when its request has ended, and the work is lost. Workers finishes it.

### [Handlers](https://developers.cloudflare.com/workers/runtime-apis/handlers/)

The `tail` and `email` handlers are unavailable.

### [RPC](https://developers.cloudflare.com/workers/runtime-apis/rpc/)

- A Durable Object stub outlives a reset of its object: its next call, over
  `fetch()` or RPC, reaches a new instance. On Cloudflare that stub can go on
  to throw the old error, and a new stub reaches the new instance.
- An RPC stub cannot cross an isolate boundary.
- An `AbortSignal` in a Durable Object RPC call does not cross a node boundary.
- A remote RPC retries only when the failed peer attempt did not start the
  method. Use a stable operation ID for an application retry.

### [Console](https://developers.cloudflare.com/workers/observability/logs/)

- There is no `wrangler tail` and no Tail Worker for a deployed Worker. The console lines of
  a node have [the event and the id of the request](telemetry.md), and an error that a
  handler does not catch is a line too.
- A promise that fails and that nobody has awaited when its event ends is a line as well.
  Cloudflare shows it in the devtools only, which celld does not have.

### [Streams](https://developers.cloudflare.com/workers/runtime-apis/streams/)

- A `fetch()` waits 120 seconds (`CELLD_FETCH_TIMEOUT_S`) for the response, and as
  long for each next part of its body. A body that goes on has no limit.
  A request body that still goes out, or whose stream gives nothing for a while,
  does not count as silence.
- The `signal` of a call to a facet, of a call to static assets, and of a `fetch()` that
  opens a WebSocket has no effect after the call has begun. This is not built yet. Such a call
  ends when it has its answer, or with the event that made it: at `CELLD_HANDLER_BUDGET_S`, or
  when the node stops. To stop waiting earlier, race the call against a timer. An open WebSocket
  ends with its `close()`.
- celld closes an HTTP/2 connection whose host floods it with small frames, and every
  `fetch()` on it fails. That takes about 10,000 unread DATA frames of 12 bytes on one
  connection. Small frames that still arrive for an aborted `fetch()` count until larger
  frames make up for them.
- celld does not limit the connections of one invocation. On Cloudflare
  [six can wait for the headers of their answer](https://developers.cloudflare.com/workers/platform/limits/#simultaneous-open-connections),
  and the next one is queued: a `fetch()`, a call of KV, R2, Queues or the Cache, `connect()`,
  or a WebSocket. Here 400 calls of `fetch()` at once open up to 400 connections to the
  server, so a Worker that must spare a server has to limit them itself. Cloudflare
  [took the number from Chrome](https://developers.cloudflare.com/workers/platform/changelog/historical-changelog/),
  to spare the servers and its own machines. A node of celld belongs to one operator, and
  a queue for each invocation is not built. What bounds the work of a node is
  `CELLD_MAX_REQUESTS`, the events of a Worker at a time, and `CELLD_FETCH_TIMEOUT_S`, after
  which a `fetch()` ends.
- On Linux a `fetch()` fails with `Connection timed out` when the server takes no data
  of the request for 30 seconds (`CELLD_FETCH_WRITE_TIMEOUT_S`). Cloudflare documents
  the same time for the traffic that it proxies to an origin, and does not say whether
  it holds for a Worker's `fetch()`.
- On Linux a Durable Object on another node may not pause for 30 seconds in the middle
  of a large request body. The caller then gets `The connection to the Durable Object
  owner broke before the answer; whether the call ran is not known`. An object that has
  not begun to read may wait longer. Read the body without a long pause, or send it in
  several requests.
- A `fetch()` sends a stream as it is read, and so does a call to a Durable Object,
  a service binding, a facet, or a loaded Worker, also when the object is on another
  node.
- `fetch()` follows a 301 or a 302 of a `POST` with a stream as the body, and drops the body.
  Cloudflare rejects as for a 307, because it cannot send the stream again.
- A Worker whose request can never answer gets 500 at once, with the text of workerd, "The
  Workers runtime canceled this request because it detected that your Worker's code had
  hung". An example is `await writer.write()` into a `TransformStream` that nobody reads
  yet. While another event in the same isolate still has work, celld cannot tell and waits,
  at most until `CELLD_HANDLER_BUDGET_S`. That can be the caller, when a Worker calls an
  entrypoint of its own script. As in workerd, the request of a Durable Object is not ended
  so, because another one can wake it. A cron runs in an object of celld, so it waits too.
- An answer whose stream never gives anything stays open until the client leaves or the node
  stops. Workers breaks the connection. The handler has ended by then, so
  `CELLD_HANDLER_BUDGET_S` does not count, and celld cannot tell such a stream from one that
  waits for an event, as an event stream does for hours. A client that leaves calls the
  `cancel()` of the stream. An application that wants an end sets a timer that closes it.
- A write into a `TransformStream` waits until somebody reads, as in workerd.
  `CompressionStream` and `DecompressionStream` do not wait there either, so
  their output is in memory until it is read. `TextEncoderStream` and
  `TextDecoderStream` take one chunk ahead of the reader. On Cloudflare they take
  none from the compatibility date 2026-03-24 on.
- A chunk of a JavaScript stream that is a string goes out as its UTF-8 in the body of an
  answer, a `fetch()`, or a call, and into KV and `HTMLRewriter`, as in workerd. R2, and
  whoever reads a body whole, for example `text()`, take only an `ArrayBuffer` or a view of
  one. A number or an object fails everywhere with `This ReadableStream did not return
  bytes.` In a body that goes out, workerd can drop such a chunk without an error.
- After `clone()` or `tee()` of a body from the network, what one half has not read waits
  in memory for it, up to `CELLD_TEE_BUFFER_MB`. In workerd both halves fail above its
  limit, and up to 16 KiB before it, because it does not look whether the body goes on.
  Here a body of exactly the limit passes, and one chunk more is held to know that. The
  faster half waits for the slower one, and only a half that nobody has begun to read, or
  that takes nothing for 60 seconds, fails with the error of workerd.
  Both halves end with the event that divided the body. The chunks of a stream that
  JavaScript made wait in the isolate, without this limit, as in workerd.
- celld expires an unclaimed and inactive HTTP stream after 60 seconds. A
  successful stream operation starts a new 60-second period.
- An expired or unknown stream reports an error instead of EOF.

### [Lifecycle of a Durable Object](https://developers.cloudflare.com/durable-objects/concepts/durable-object-lifecycle/)

- The objects of one application share isolates, up to 32 in each, also when their classes
  differ, and Workflow instances, KV namespaces and queues are with them. Synchronous work of one, for example a long
  SQL statement, holds the others until it ends. On Cloudflare
  [objects of one class can share an isolate](https://developers.cloudflare.com/durable-objects/best-practices/architecture-guidance/#shared-isolates),
  with the same effect. D1 databases never share one with objects, and with each other only
  on a node [that has many of them](README.md#environment-variables).
- An idle object leaves memory only with `CELLD_IDLE_EVICT_S`, under memory pressure, or
  at the residency cap. A request, an alarm, and the close of an ordinary WebSocket
  begin the idle time again.
- An alarm within the next hour keeps the object in memory, because its next start costs
  requests to the bucket. `CELLD_ALARM_RESIDENT_MS=0` lets it sleep, as on Cloudflare.

- No turn, which is the JavaScript between two waits, runs longer than
  `CELLD_HANDLER_BUDGET_S` (300 seconds), also after the answer and without a request.
  The time in an SQL statement counts. The caller gets `handler exceeded 300s budget`.
  No `catch` or `finally` of the turn runs, its open transaction is undone, and a Durable
  Object starts again from its storage with an end of its other calls. The other objects
  of the isolate go on. An application whose top level runs that long does not load.
  Cloudflare limits the CPU time of an invocation instead, to 30 seconds by default.
- An event that comes again by itself and whose turn is ended comes again as after an
  exception: an alarm counts it against its six retries, a queue batch against
  `max_retries`, a Workflow step against `retries.limit`, and a cron runs three times for
  one `scheduledTime` at most. A Workflow whose turn is ended outside of a step ends with
  an error. An alarm that ends with the turn of another event does not count.
- A handler that waits for longer than `CELLD_HANDLER_BUDGET_S` fails too, but its alarm
  does not count and comes again until it ends in time. Cloudflare gives an alarm 15
  minutes and counts it. The messages of a queue batch come again when their lease ends.
- On Cloudflare the writes of a Durable Object between two waits are kept or lost
  together. In celld `sql.exec()` and `storage.kv` commit at once, and
  `storage.put()` at the end of the turn. When a turn ends in the middle, because the
  process is killed or the power fails, or through the limit of a statement, of the CPU
  time, of the heap or of the turn, a part of its writes can be kept, so put writes that
  belong together into one `transactionSync()`. The caller gets an error or no answer.

### [Dynamic Workers](https://developers.cloudflare.com/dynamic-workers/)

- A node holds [a limited number of loaded Workers](services/dynamic-workers.md#the-places-of-a-node),
  because all of them share its memory. An idle one gives way to a new one, so only that many
  with work at a time fail. Cloudflare limits those with a request in progress for each
  request and object instead.
- A call through an old stub fails when the node has also forgotten the code of the Worker,
  and says so. `get()` with the same id calls its callback again. Cloudflare can call the
  callback of the old stub; here it belongs to a request that has ended.

### [Workflows](https://developers.cloudflare.com/api/resources/workflows/subresources/instances/)

The [requests for instances](data-api.md#workflows) have the fields and limits of Cloudflare's
REST API. The differences:

- The steps are a request of their own, in pages with their whole output, and not a part of
  the instance with cut outputs. All results of an instance can be larger than the memory
  of a node.
- There is no `total_count`, because the list would have to count all its rows for each page.
  `complete_since` says since when the list has every instance.
- `code` is Cloudflare's name of an error and not its number, because it has published no
  numbers for a wrong state.
- An instance that has ended stays 30 days if it does not say otherwise. celld has no plans;
  on Cloudflare it is
  [3 days on the free plan and 7 on the paid one](https://developers.cloudflare.com/workflows/reference/limits/),
  and it was 30 for a Workflow from before September 2026.
- `version_id` is absent. An instance goes on with the code that is deployed.
- `rollbackOptions` and `terminate` with `rollback` are not there, so no instance is
  `rollingBack`. They are not built yet. A Workflow can undo its steps itself: catch the error
  in `run()`, and undo each one in a `step.do()` of its own.
- A step shows its last 100 attempts, because they are in one record that each attempt writes.

### [Memory](https://developers.cloudflare.com/workers/platform/limits/#memory)

JavaScript that takes the V8 heap of its isolate over twice `CELLD_V8_HEAP_LIMIT_MB` ends,
and a `catch` does not see it. Everything else that runs in the isolate ends with it, and
the next request gets a new isolate:

- A Worker answers with status 503 and `Worker exceeded resource limits`, as Cloudflare's
  error 1102 says. The caller of a service binding or a loaded Worker gets
  `Worker has exceeded memory limit.` with `overloaded` set to `true`.
- A loaded Worker starts again with its next call, and its facets with it. The object that
  loaded it goes on. One that fills the heap at its start does not load again. A node also
  [unloads one without work](services/dynamic-workers.md#the-places-of-a-node) when another
  one needs its place.
- All objects of the isolate are reset, which can be up to 32. Their running calls fail
  with `Durable Object's isolate exceeded its memory limit and was reset.`, and
  `overloaded`, `durableObjectReset` and `remote` are `true`. `retryable` is not set. For
  D1 the text begins with `D1 DB's isolate`. A call has run in part: what it committed
  stays, and an open transaction is undone. An alarm runs again. Hibernatable WebSockets
  stay open, and other ones end with code 1006.
- An event that comes again by itself does so as after an exception. An alarm that fills
  the heap counts against its six retries, a queue batch against `max_retries`, and a
  Workflow step against `retries.limit`. A Workflow that fills it outside of a step ends
  with an error. A cron runs three times for one `scheduledTime` at most.
- A Worker that needs that much at its start does not load:
  `Script startup exceeded memory limits.`

Differences from Cloudflare:

- Cloudflare's limit is
  [128 MB for each isolate](https://developers.cloudflare.com/workers/platform/limits/#memory),
  "including the JavaScript heap and WebAssembly allocations" (read on 26 December 2026). The
  page does not name buffers. The open source workerd
  [adds the ArrayBuffers to the heap](https://github.com/cloudflare/workerd/blob/main/src/workerd/server/factory/single-tenant-policy.h),
  and says that Cloudflare's own service has rules of its own. celld limits the heap alone, and
  counts neither buffers nor WebAssembly, so an isolate can hold more here.
- Above the limit Cloudflare lets the requests that run complete, and a new isolate takes the
  next ones. In celld a turn can end well between one and two times the limit. An isolate that
  went over the limit and still has three quarters of it after a collection is replaced. Above
  twice the limit all that runs in it ends.
- An alarm that ends because another object filled the heap comes again and does not count
  against its retries. workerd counts it.
- V8 cannot end a single call, such as one `JSON.parse()` or a very large array. Such a
  call can take up to 1 GiB more before its isolate ends. The kernel kills a node in a
  container that does not have this memory. In a container of 256 MiB a loop comes there
  too: see [what to do about it](limitations.md#large-values-share-the-memory).

### [Storage limits of a Durable Object](https://developers.cloudflare.com/durable-objects/platform/limits/)

- On Cloudflare a write fails with `SQLITE_FULL` when the object has 10 GB. celld has no
  such limit. On celld a write fails when the disk of the node is full, and so do the
  writes of its other objects.
- Reads go on in both. A database that is larger than the disk, or came to a node without
  room for it, is read from the bucket, each time again.
- `meta.changes` of a D1 statement on its own that writes to an FTS5 table is higher: 7 for
  one inserted row, and 3 in workerd. FTS5 writes a part of its index at the commit. workerd
  reads the counter before the commit. In celld such a statement commits before it ends, and
  a transaction around each write only for this number would cost every write. In a `batch()`
  the number is the one of workerd.
- SQL that leads back to itself through a virtual table, for example a trigger on a shadow
  table of `vec0` that writes into the same `vec0` table, fails with `the SQL statement ran
  too many statements inside each other and was undone`. The error is celld's own. In a
  transaction of a Durable Object the object then starts again. The same holds in D1.

### [D1 import and export](https://developers.cloudflare.com/d1/best-practices/import-export-data/)

An operator [loads and saves a database](data-api.md) as SQL text, as `wrangler d1 execute
--file` and `wrangler d1 export` do. The requests are celld's own: wrangler's go through a
bucket of Cloudflare's. As there, a query fails while an import runs, a statement has at most
100,000 bytes, `BEGIN` and `COMMIT` are errors, and `PRAGMA defer_foreign_keys` puts the
check of the keys off. Differences from Cloudflare:

- An export holds nothing up. Cloudflare blocks the database while it runs.
- An export has the virtual tables too. Cloudflare refuses a database with an `fts5` table.
- An export has rows of any size. One that needs a longer statement comes in parts.
- An SQL file can begin with `PRAGMA foreign_keys=OFF`, as the dumps of `sqlite3` do. celld
  then enforces no key while the file runs, and checks the database at its end. Cloudflare
  enforces them all the same, because each query runs in a transaction, where SQLite does
  not take this pragma. So such a dump fails there until somebody sorts its tables.
- A file is limited by its time and by the disk of the node, and not to 5 GiB.

### [Data Studio](https://developers.cloudflare.com/durable-objects/observability/data-studio/)

An operator reads and changes the data of a Durable Object or of D1 with
[requests to a node](data-api.md#run-sql-in-a-cell). Cloudflare has the Data Studio for that,
and `/query` and `/raw` for D1. The statements and pragmas that are allowed, and their limits,
are those of the application. Differences from Cloudflare:

- The code of the application does not run, so the data of an object with broken code can be
  read. Cloudflare sends a request to the deployed object.
- All statements of a request are one transaction. The Data Studio sends each on its own.
- A request that did not ask to write cannot.
- The KV of an object can be read and written too. The Data Studio has only its SQL.
- An integer comes with all its digits. In JavaScript one above 2^53 loses some.

### [D1 Time Travel](https://developers.cloudflare.com/d1/reference/time-travel/)

`celld cell history` and `celld cell restore` stand for `wrangler d1 time-travel info` and
`restore`, and [a request to a node](data-api.md#put-a-cell-back-to-a-point) for that of
Cloudflare's API. It answers with `bookmark` and `previous_bookmark` as well. A time and a bookmark are given as there, and the bookmarks of a database sort
by their age as text. Differences from Cloudflare:

- Both work for a Durable Object too. There Cloudflare has methods of `ctx.storage`
  (`getCurrentBookmark`, `getBookmarkForTime`, `onNextSessionRestoreBookmark`), which celld
  does not have. They are not built yet, so an application cannot put its own object back. Its
  operator can, with the command or the request.
- Cloudflare goes back to any minute. celld goes back to the end of an object in the bucket,
  because it keeps no other copy. `at` in the answer says how far that is from the time.
- Cloudflare ends the queries that run. celld gives them `CELLD_OPERATION_DEADLINE_MS` to
  end, and new ones wait for the restored database. A restore whose queries do not end
  fails, and changes nothing. So a restore costs an application less.
- A restore takes an `id` and `seen`, the last bookmark that its caller knows. A request that
  comes twice or late does not undo what was written since.
- An object with facets is refused, because each facet has a history of its own.
- Cloudflare allows ten restores in ten minutes. celld runs one at a time on each node, because
  each one needs room on the disk of the node for the compressed database twice.
- Cloudflare keeps 30 days, or 7 on the free plan. celld keeps everything, or as long as
  `CELLD_LTX_RETENTION_SECS` says. A time before the first point is no error: `point` is
  `null`, and `earliest` names the first one.

### [Export of a Durable Object](https://developers.cloudflare.com/durable-objects/observability/export-database/)

`celld cell file` stands for `cf durable-objects export`. Both read the bucket and not the
object, write a whole SQLite file with the internal tables, and take `--bookmark`,
`--timestamp` and `--output`. Differences from Cloudflare:

- It writes a D1 database as well.
- The object is named as `celld cell list` prints it, and not by its Worker and its name.
- `--output` has to be given, and the command does not overwrite a file.
- A file is complete, or the command fails. Cloudflare can write one with `incomplete`.

### [WebSockets](https://developers.cloudflare.com/workers/runtime-apis/websockets/)

- An open WebSocket of `accept()`, or one that a Durable Object opened, keeps the
  object in memory without a limit, because its end would close the socket. Cloudflare
  evicts the object after 70 to 140 idle seconds, and after 15 minutes.
- An outbound Worker socket closes when its event and `waitUntil` work end. A
  socket returned in the response stays open, and until it closes the other
  sockets of its event stay open too, as in workerd.
- A Worker or a Durable Object can return the response of a `fetch()` upgrade,
  and the client then talks to that server. celld carries the frames through the
  isolate, so an object that does so stays in memory while the socket is open. A side
  that does not read holds back the other one: about 1 MiB waits for it, and the
  message on its way. When the object is on another node than the client and its server
  is lost, the client hears 1012 instead of 1006: its node cannot tell that from the loss
  of the node of the object, which is 1012 too.
- Each isolate-polled input queue has a 1 MiB budget for non-terminal frames. A
  message larger than 1 MiB uses the complete budget.
- If the isolate stops polling, celld discards unread frames during cleanup. A
  later pull reports an abnormal close. The end of the connection alone
  discards nothing: the Worker reads the frames before the close, then the close.
  This includes a socket that the Worker got from a Durable Object.
- A Durable Object receives nothing from a `fetch()` upgrade before `accept()`,
  as in workerd. Earlier frames wait. If they fill 1 MiB, celld closes the
  socket with 1009.
- An exception in a listener of an isolate-polled socket ends the socket, as in
  workerd. The peer gets 1011, and the socket fires `error` and `close`.
- A message from a peer has at most 32 MiB, in one frame or in many, as on
  Cloudflare. A larger one closes the socket with 1009.
- `send()` does not wait for the peer. The messages that wait for one peer have
  at most 32 MiB; beyond it celld drops them and closes the socket with 1011. A
  single message is taken whatever its size when no other waits. workerd has no
  such limit.
- All WebSockets of a node together hold at most a quarter of the memory at which
  the node sheds cells (`CELLD_MAX_RSS_MB`): 51 MiB in a container of 256 MiB.
  Beyond it celld closes the socket that waits for its peer for ten seconds, or
  else the one that holds the most, with 1013. A larger single message than this
  does not pass either.
- After one of these limits the peer has five seconds to take the frame on its way
  and the close, if that frame has at most 1 MiB. The frame counts for the node
  meanwhile. If the sockets need its room, it goes first, and the peer sees the
  connection end without a close.
- An object that closes a socket of `acceptWebSocket()` gets `webSocketClose()`
  with the code of the peer's answer, as in workerd. It waits at most 10 seconds
  for the answer, and not at all on a node that stops; workerd waits without an
  end. A connection that is lost is `webSocketClose()` with 1006 and not clean.
  `webSocketError()` gets only faults, such as a message over the limit. The
  sockets of `accept()` fire no `close` event for their own close.
- The object or the Worker gets these codes in an unclean close. The log has one
  line, `closed a WebSocket at a memory limit`, with the code and the cell.
- `close()` accepts the codes 1000 to 4999 without 1004, 1005, 1006, and 1015,
  as workerd does. Without a code the close frame is empty, and the peer hears 1005.
- `send()` throws a `TypeError` after the own close and before `accept()`, as in
  workerd. After the connection is lost it discards the message.
- `accept({ allowHalfOpen: true })` leaves the answer to a close of the peer to the
  application, and so does every socket on a compatibility date before 2026-04-07.
  Until the application calls `close()` it can still send. When it never does, the
  connection stays until the peer hangs up or the event ends.
- After `webSocketClose()` celld answers the close of the peer when the handler has not, on
  every compatibility date. Cloudflare
  [does it from 2026-04-07 on](https://developers.cloudflare.com/durable-objects/api/base/#websocketclose),
  before the handler runs. With an earlier date the handler has to call `close()` there, or the
  client sees 1006. celld has always answered these sockets itself, and an object that forgets
  the call would leave its clients without an end. A handler that calls `close()` works on both.
- A WebSocket transport cannot move to a new cell owner. A client must reconnect
  with the same application operation ID.
- A tunneled connection forwards the owner's Close without an additional Close.
  If the owner connection fails between frames before a Close, the ingress sends
  code 1012. If a frame is incomplete, the ingress closes the transport instead.
  If the ingress itself stops, it ends the frame on its way and sends code 1012,
  `service restart`. The object gets that close when the client answers it.
- An outbound WebSocket uses the proxy from the environment, as `fetch()` does.
  `wss:` follows `HTTPS_PROXY` and `ws:` follows `HTTP_PROXY`. Both go through a
  `CONNECT` tunnel, so the proxy must permit `CONNECT` to the destination port.
  See [TCP sockets](#tcp-sockets) for the limits.
- `serializeAttachment()` has no limit of size. Cloudflare throws above 16,384
  bytes, and a Worker that is to run there too must stay below it.
- `acceptWebSocket()` throws above 90 percent of the V8 heap limit.
- A response with a WebSocket to a request without `Upgrade: websocket` fails,
  as in workerd. A Durable Object's `stub.fetch()` call then rejects, and an
  HTTP client receives status 500. The server end of the socket receives a close
  event with code 1006.
- A Durable Object's `stub.fetch()` call rejects when the handler fails, on the
  owner node and on any other node.

### [Web Crypto](https://developers.cloudflare.com/workers/runtime-apis/web-crypto/)

- HMAC accepts MD5, SHA-1, SHA-224, SHA-256, SHA-384, and SHA-512.
- ECDSA supports only the P-256 curve with SHA-256.
- AES-GCM accepts authentication tags from 96 through 128 bits in 8-bit steps.
- RSA-OAEP accepts SHA-1, SHA-256, SHA-384, and SHA-512. A nonempty label must
  contain valid UTF-8.
- A secret key cannot use `jwk` with `exportKey()` or `wrapKey()`.
- Ed25519 signs and verifies, and `NODE-ED25519` names the same algorithm. A
  signature from one spelling verifies under the other.
- X25519 derives bits and keys. A peer key of a low order gives a shared secret
  of all zero bytes, so `deriveBits()` rejects that key instead.
- An Ed25519 or X25519 public key uses its 32-byte point for the `raw` format,
  so `importKey()` and `exportKey()` both carry the point alone.

### [Web standards](https://developers.cloudflare.com/workers/runtime-apis/web-standards/)

### [Performance and timers](https://developers.cloudflare.com/workers/runtime-apis/performance/)

`performance.timeOrigin` is `0`, and `performance.now()` matches `Date.now()`.
Both clocks advance at an I/O boundary and stay fixed during JavaScript
execution.

### [Node.js compatibility](https://developers.cloudflare.com/workers/runtime-apis/nodejs/)

- celld implements `node:assert`, `node:async_hooks`, `node:buffer`,
  `node:diagnostics_channel`, `node:events`, `node:fs`, `node:os`, `node:path`,
  `node:stream`, `node:timers/promises`, and `node:util`.
- `node:diagnostics_channel` does not export messages to a tail Worker.
- `node:crypto` does not implement Diffie-Hellman, streaming signatures,
  ciphers, RSA-PSS, or DSA signatures and key generation.
- `KeyObject.toCryptoKey()` applies the requested algorithm, extractability,
  and usages to an asymmetric key.
- `node:zlib` implements only the synchronous gzip and deflate functions.
- `node:fs` provides `access`, `mkdir`, `realpath`, `stat`, `lstat`, and
  `readFile`. It exposes an empty, request-local `/tmp` and a read-only
  `/bundle` that contains the Worker modules.
- The global `process` matches workerd for each field that it defines, such
  as `process.execPath`, `process.argv`, and `process.title`. Other fields,
  such as `process.kill` and `process.features`, are undefined.
- The celld bundler supports a synchronous CommonJS `require()` of a Node.js
  built-in module. A raw ESM Worker has no global `require()`.
- A Node.js built-in module object is writable, so a dependency such as
  `graceful-fs` can patch it at load. The patch stays in its isolate.
- An import of another Node.js module succeeds, but its first call throws an
  error.

### [Cache](https://developers.cloudflare.com/workers/runtime-apis/cache/)

celld provides an always-miss cache because it has no shared edge cache.
`put()` validates and consumes a response but stores nothing, `match()` returns
`undefined`, and `delete()` returns `false`.

### [TCP sockets](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/)

- A socket cannot outlive its event. A Durable Object must reconnect during a
  later event.
- celld verifies a TLS server against its bundled Mozilla root store. To
  trust additional CAs, set `CELLD_EXTRA_CA_CERTS` to the path of a PEM
  certificate bundle on each node. The node reads it at startup and fails
  to start if it cannot read the file, finds no certificates, or cannot
  load a certificate. Restart the node after changing the bundle.
  This extends trust for all Workers on the node using `cloudflare:sockets`
  with `secureTransport: "on"` or `startTls()`. It does not change the trust
  store for `fetch()`, WebSockets, or fleet storage.
- `connect()` opens a `CONNECT` tunnel through `HTTPS_PROXY`, with or without
  TLS, unless `NO_PROXY` matches the host. The proxy resolves the host name.
  `remoteAddress` is then `null`. The proxy URL must use `http://`: a socket
  fails if the proxy is an `https://` or SOCKS proxy. The proxy has 10 seconds
  to answer.
- The proxy must forward a half-close. If it closes both directions when the
  application closes `writable`, the rest of the reply is lost.
- The `CONNECT` request has an `X-Celld-Socket` header, so that the proxy can
  apply a different policy to each kind of socket. The value is `connect` for
  `connect()`, with or without TLS, and `websocket` for `new WebSocket()` and for
  `fetch()` with `Upgrade: websocket`. celld's own control plane connection is
  also a `websocket`. Application code cannot change or remove the header.
- A `CONNECT` request without the header is of an unknown kind. `fetch()`, an
  older celld, and other programs do not send it.
- The header helps the proxy to tell sockets apart. It is not a security
  boundary: a WebSocket can carry any data, and code that reaches the proxy can
  send its own `CONNECT` request with any header. The proxy must require
  credentials and must refuse a tunnel to its own address. celld does not check
  for that address.
- A socket to a container port follows the same rules. Add the container
  addresses to `NO_PROXY`.
- celld does not block the destination ports that Cloudflare blocks. The fleet
  network controls the egress policy.

### BroadcastChannel

The class exists so that a bundle can load, but its constructor throws.

## Data services for a control plane

[KV, Queues and R2 from outside](data-services.md) have the paths, the fields and the limits of
Cloudflare's REST API. These are the differences:

- A body is what Cloudflare has in `result`. The errors have `code` and `state`, which says
  whether a write has happened, and no number.
- KV: the metadata of a value goes in a header. A form (`multipart/form-data`) gets 415,
  because the metadata can come after the value there, and the node would have to hold the
  value for it.
- KV: `bulk/get` has the type `base64`, and `text` or nothing, but not `json`: the answer is a
  stream, and a value that is no JSON could not become an error of the request any more. A page
  of `keys` has the shape of `list()` of the binding.
- KV: a `bulk` that fails says how many entries from the beginning are written, and not which
  keys are missing, because celld writes them in this order.
- Queues: `messages` takes the content type `bytes` too. `messages/purge`, which deletes single
  messages by their `ref`, is not built yet, so `peek` gives no `ref`. To delete single messages
  of a queue without a consumer, `pull` them and `ack` those. A queue has only
  `queue_name` and `settings.delivery_paused`: the rest is in the configuration of the
  application. `purge` has ended when its answer comes. `redrive` exists only here.
- Queues: `pull` works for each queue without a Worker consumer. No configuration turns it on,
  and nothing limits the attempts. An answer ends after about 1 MiB of messages.
- R2: a page of a list has up to 1000 objects by default. It has the metadata of the objects only with
  `include=1`, because the object store charges a request for each. `size` is a number
  everywhere, also in the answer to a write.
- R2: conditions for a write, an own `custom_metadata`, checksums, deleting many objects, and
  uploads in parts are not in the REST API of Cloudflare. They have the names of the R2 binding
  or of the REST API where these have one.

## Compatibility flags

celld honors these compatibility flags:

- `delete_all_deletes_alarm`
- `js_rpc`
- `fetcher_no_get_put_delete`
- `sqlite_vec`
- `websocket_standard_binary_type`
- `web_socket_auto_reply_to_close` and `web_socket_manual_reply_to_close`
- The static-assets navigation flags

celld accepts every other flag without effect.
`Cloudflare.compatibilityFlags` reports only the honored flags.

## Wrangler configuration

`celld deploy` accepts `wrangler.jsonc` or `wrangler.json`, not
`wrangler.toml`.

The `name` value must contain 1 to 63 lowercase ASCII letters, digits, or
internal hyphens. It cannot start or end with a hyphen.

The accepted top-level keys:

- `$schema`, `name`, `main`, and `no_bundle`
- `compatibility_date` and `compatibility_flags`
- `durable_objects` and `migrations`
- `assets`, `services`, `triggers`, and `vars`
- `d1_databases`, `kv_namespaces`, `queues`, `workflows`, and
  `r2_buckets`
- `worker_loaders` and `containers`
- `define` and `rules`

Any other top-level key, including `routes`, stops the deployment.

`define` and `rules` go to the esbuild run. Each `define` value is a
JavaScript expression, as in Wrangler. A rule `type` must be `Text`, `Data`,
or `CompiledWasm`, and each glob must have the form `**/*.ext` or `*.ext`,
because esbuild selects a loader by extension. Two rules that give one
extension different types stop the deployment. celld already applies
`CompiledWasm` to `**/*.wasm`, so only that type is valid for `.wasm`.
`no_bundle` skips esbuild, so `no_bundle` with `define` or `rules` stops the
deployment.

An asset-only project can omit `main`. `celld deploy` refuses an unsafe asset
path, and `.assetsignore` requires Wrangler.

See [Limitations](limitations.md) for the operational limits.
