# What celld guarantees

celld makes two promises. Exactly one node serves a cell at a time, so two
machines never write the same database. celld does not acknowledge a write
until the write survives a failure, so an acknowledged write is never lost. Both
promises require a bucket with working conditional writes and ranged reads, and
a supervisor that restarts the process.

## What the bucket must provide

- A conditional create: the write must fail when the object exists.
- A conditional overwrite: the write must fail when the object changed after the
  read.
- Read-after-write consistency: a read after a successful write must return that
  write.
- Ranged reads: a read must return the requested byte range and the bytes from
  that range.
- For epoch GC (`CELLD_LTX_RETENTION_SECS`) only, list-after-write consistency:
  a listing after a successful write must include the written object. Amazon
  S3, Cloudflare R2, Google Cloud Storage, and Azure Blob Storage provide it. A
  Tigris Global or Dual-region bucket provides it only in the region of the
  write, so do not enable epoch GC on one when fleet nodes are in more than one
  region.

The qualified stores are Amazon S3, Cloudflare R2, Tigris, Google Cloud Storage,
and Azure Blob Storage. The release tests run against R2; the S3 path uses the
same client and headers. Azure was qualified on 2026-08-18, single-node, under
an account key, a VM managed identity, and an AKS workload identity. A managed
identity on Azure App Service or Azure Container Apps does not work; see
[limitations](limitations.md).

Backblaze B2, Hetzner Object Storage, and DigitalOcean Spaces do not implement
the required conditional writes, so two nodes can own one cell on them. A store
that accepts the conditional headers but ignores the condition fails late and
silently, so run the storage test.

MinIO (the community edition) passes the storage test but is not qualified for
production. RELEASE.2025-09-06T17-38-46Z answers the conditional create of an
absent object with `NoSuchKey`, so the first deploy fails (denoland/celld#162).
Use RELEASE.2025-09-07T16-13-09Z or later.

A `gs://` bucket uses the Cloud Storage XML API with
`x-goog-if-generation-match` and OAuth credentials, because Cloud Storage does
not apply `If-Match` to a PUT. For an `az://` bucket, the NAME is the container.

## The storage test

`celld diagnose` sends four conditional writes to the bucket:

```
ok bucket conditional write (create, reject-create, update, reject-stale)
```

Two of the four must fail; if the store accepts either, the command exits with
an error that names the store. Use `celld diagnose --read-only` with a
credential that cannot write.

Each node runs the same writes before it serves, then reads a range of a second
object and verifies the range and bytes. A node cannot disable this test. It
makes at most three attempts, with new objects, when an operation fails without
a clear cause; then the node starts with a warning, because a temporary outage
can end. The node stops immediately when a required conditional write or ranged
read is unsupported, when the store ignores a condition or the `Range` header,
or when it returns a wrong range or wrong bytes.

A process that stops mid-test can leave a small object under `probe/`; celld
never reads it.

celld reserves `probe/`, `cells/`, `nodes/`, `node-cells/`, `fleet/`, `deploy/`,
`deploy-blobs/`, `log/`, `wake/`, `kv/`, `r2/`, and `telemetry/`, and deletes
objects under some of them. An application must not write under any of them.

An operator must not delete, expire, or overwrite an object under these
prefixes, except under `probe/` and `telemetry/`. Large values of KV are under
`kv/` and the objects of R2 bindings under `r2/`; nothing else has a copy of
them. celld reads the others to fence and restore cells, and celld deletes the
objects that it no longer needs. A bucket lifecycle rule therefore must not
select an object under another reserved prefix. A rule that only aborts incomplete
multipart uploads selects no object, and a bucket with R2 bindings
[needs one](services/r2.md#uploads-that-nobody-completes). With a key prefix, each reserved
prefix follows the key prefix, for example `PREFIX/telemetry/`.

## The supervisor

Run celld under a supervisor that restarts the process, such as systemd, Docker
with a restart policy, or Kubernetes. A node that loses its lease fences itself
and exits, and without a restart the fleet loses that capacity. The supervisor
must restart without an attempt limit and wait at least one lease lifetime
between attempts.

## The mechanism

### The ownership record

Each cell has one ownership record in the bucket. It names the owner node's
session and carries a fencing epoch. A node acquires a cell with a conditional
create when no record exists, or a compare-and-swap on an existing record, so
two nodes cannot acquire the same cell. Every activation, a takeover or a local
wake, advances the epoch, so an epoch never has two writers.

The record is `cells/<cell>/own.json`. celld never deletes it, and it must stay
in the bucket for the life of the cell. A missing record next to LTX under
`cells/<cell>/ltx/` means that the record was lost, for example to a lifecycle
rule. celld then refuses to acquire the cell, because a new record at epoch 1
would start it with an empty database. Each request that must read the record,
to acquire the cell or to find its owner, fails, and the node writes
`celld ownership record lost` to stderr. The node then refuses the cell for 10
seconds without a bucket request, so it writes the line at most once in that
interval. A node that still serves the cell keeps serving it and keeps writing
LTX until it stops. That node cannot acknowledge a write that a bucket proof
covers, because the record no longer names it, so the write fails and the node
writes `celld output gate` to stderr. With `CELLD_DURABILITY=bucket`, every
write takes a bucket proof. celld detects the loss only from LTX under
`cells/<cell>/ltx/`. A new cell can keep its first writes in a node bundle under
`log/` until the tiering path drains them, so a loss before that drain starts
the cell empty.

To restore the cell, first stop each node that served the cell with SIGTERM, not
with `POST /shutdown?handoff=preserve`. A preserved restart resumes its cells
without a read of the record, so the node keeps serving the cell. No peer can
acquire the cell, so its handoff cannot complete: the stop can take the whole
`CELLD_SHUTDOWN_TOTAL_MS` and log `shutdown_handoff_stalled`.

A stopped process can still hold acknowledged writes in its node log, outside
the per-cell prefixes, so wait until that log is recovered. A new process with
the same `CELLD_NODE` recovers it during startup, so the log is recovered when
that process reports healthy. Without the same `CELLD_NODE`, a running node
with `CELLD_DURABILITY=fleet`, the default, recovers it after the lease of the
stopped process expires. In that case, wait until `nodes/<node>.json` of the
stopped process is absent, has no `log` object, or shows `"state": "sealed"` in
it. A stop that logs `node-log close: sealed epoch` has already sealed its log.

Then write a released record, which names no node, at the newest epoch: the
numerically highest `e<epoch>` prefix under `cells/<cell>/ltx/`. For a newest
epoch of 7, the record is `{"node": "", "epoch": 7}`. After the refusal interval
ends, the next request acquires the cell at the next epoch and restores it from
the bucket. A released record skips the recovery of the node log of the
previous owner. A record that is written before these logs are recovered can
therefore lose acknowledged writes, and a node that still serves the cell
becomes a second writer.

### The epoch prefix

The replicator copies each cell's SQLite data to `cells/<cell>/ltx/e<epoch>/`
with unconditional PUTs. The epoch in the key is the fence: a node that lost
ownership can keep writing, but only into a superseded prefix, and a restore
selects the current lineage. The tiering path can first combine segments from
many cells into a node bundle and drain each segment into its per-cell prefix
later. A bundle is deleted only when the per-cell prefixes cover every segment
in it. A failed compaction retries after 30 seconds, backing off to at most 300
seconds.

### The acknowledgement rule (RPO=0)

A gate holds each response until a durability proof covers every write it can
reveal: a write response; a read-only response when the object has an uncovered
committed write; an error response, because a thrown message can carry a value
the handler read; an R2 mutation, so it cannot change the application bucket
before the source write is durable; a raw TCP connect, write, TLS upgrade, or
shutdown; and each chunk of a streamed body. A client therefore cannot act on a
value that a crash can still lose.

After a bucket proof, celld reads the ownership record once and acknowledges
only if it still names this node at this epoch. A partitioned node can commit
locally and replicate into its superseded prefix, but it does not acknowledge.
The check reads the record instead of a clock, so a paused process or a skewed
clock cannot pass it.

A fleet proof needs no such read. The owner sends each write to one or two other
nodes, its followers (together, the ensemble), and every follower must fsync it.
A takeover seals the prior node-log session before it restores, so a stale owner
cannot complete another fleet proof.

A transaction of 4 MiB and more (`CELLD_LOG_DIRECT_MB`) takes a bucket proof also with a
follower: it goes to the bucket from the disk, part by part, and is proven when the
bucket has the whole of it. The followers get no later write of that object before
that, so they never hold one whose predecessor is missing. The price is that such a
transaction fails while the bucket takes nothing. When the node knows that from an
upload that failed, a transaction that fits into a sixteenth of its memory goes to the
followers nevertheless. A node that wrote nothing since the outage began does not know
it yet, so its first large transaction fails after ten seconds.

A write fails when its proof does not come within ten seconds of its capture
(`CELLD_LTX_DURABILITY_TIMEOUT_SECS`), and in any case after fifteen
(`CELLD_OPERATION_DEADLINE_MS`), also when its turn has not come by then. Only a
transaction of 4 MiB and more has longer, while it moves: while more of it is packed, or
more of it is in the bucket than ever before. It fails when it stands still for the ten
seconds. A part that the bucket has to take again is no progress, and neither is a later
write.

An unfinished SQL write cursor can return rows before SQLite commits. Outside an
explicit transaction, the application must consume those rows before output or
`storage.sync()`; celld rejects output while a write cursor is unfinished.

A write that no answer waits for, from `waitUntil()`, a timer or an alarm that
still runs, becomes durable by itself: `CELLD_LTX_BACKGROUND_SYNC_MS`, one second by
default, after the first such write, the object proves all that it wrote
meanwhile. A node that dies before that loses them, and no client has seen them.
Without a follower this costs one PUT, so an object that writes once a minute in
the background costs 1440 a day, and one that never stops writing at most one a
second. With a follower the rows go to the other node, and to the bucket in the
bundle of the node, one PUT and one GET for each flush of all its objects
together. If the bucket refuses the upload, the node tries again after one second,
then after twice as long each time, up to a minute. It does not keep the object in
memory; an eviction and a stop prove its writes in any case.

A full disk, an I/O error or a lack of memory can make SQLite discard a
transaction. The call fails, and so does every later one on this instance of the
object, whose memory can disagree with its database. celld never acknowledges what
was discarded. It gives the running work of the object one second to answer, and
starts the object again on the same database at the same epoch, without a restore.
What was acknowledged is unchanged. An object starts again at most once in five
seconds; while the fault lasts, it can answer calls that only read.

### The ensemble needs two nodes

A node never counts itself as a follower, and one follower is enough, therefore
a fleet needs two running celld nodes before any node can complete a fleet
proof. `CELLD_DURABILITY=fleet` is the default, so a one-node fleet requests the
fleet posture and does not get it.

A node recruits up to two followers, so a fleet of three or more nodes holds
three copies of an acknowledged write. The ensemble keeps acknowledging while
one follower remains. A node with one follower recruits a second one when
another node becomes available. Until then, a write that is not yet in the
bucket is only on the owner and on that one follower.

A node without an ensemble stays correct. It acknowledges each write on a bucket
proof instead, at the cost of latency: an object store round trip is much slower
than a follower fsync.

A follower that answers no probe and has no lease at its address any more is gone,
also while the leader writes nothing. The leader then opens a new ensemble with
another node, or with the same one at its new address, within about 40 seconds: the
lease of the follower has to end, and the leader looks every 30 seconds. The change costs
two writes of the leader's own lease. If there is no other node, it costs one: the leader
notes in its log record that no follower holds a row that the bucket lacks, and then looks
for another node every second. So the recovery of a leader that goes later waits for no
lost follower and records no loss.
This needs every row in the bucket. If the leader goes before, the recovery still
waits for the follower, as described below.

A write that a follower does not confirm in time goes to the bucket at once, and is
answered when the bucket has it, while the follower keeps its place
(`CELLD_LOG_EARLY_FLUSH_MS`).

A slow or failed append takes the ensemble out of service, and a new one opens
once the bucket holds every row of the old one. If the bucket does not take rows
for three seconds, for example in an outage, the node goes on with the same
followers instead, and first sends again what they did not confirm. All of them
must be live at their old addresses and confirm those rows, of which the node
keeps at most 64 MiB in memory. Otherwise no write is acknowledged until the
bucket takes rows again.

### The takeover recovery gate

In fleet mode, celld can acknowledge a write before its bucket upload completes.
Each process session therefore creates a conditional node-log record before its
first fleet-durable acknowledgement.

A cold activation checks the prior owner's log records before it reads the
bucket. An absent log record proves that the session never acknowledged past the
bucket; a sealed record proves that recovery completed. An open or recovering
record forces recovery before the restore: compare-and-swap the record to fence
it, seal the reachable followers, upload their retained segments and bundles
into the per-cell prefixes, and mark the record sealed.

A cell can stop while its node session stays open; its next activation gathers
any acknowledged tail outside its per-cell prefix. Once the log epoch is
active (before its first fleet proof), at least one current follower must
return its complete retained range, or the activation fails and is tried again.
celld gives up on a follower that it cannot reach after the time that the list
below names. If the follower has no lease record, that time counts from the
first activation that found none. When no follower is left that can answer, the
node ends the log epoch, records the bounded loss
(`log/<session>.e<epoch>.loss.json`), and activates the cell from what the bucket
and the followers still hold.

Recovery has these limits:

- A follower's HTTP error does not prove its data is absent, even when its
  lease has expired, so persistent errors can block recovery and startup.
  Another node, a node of another fleet, or a service that is not celld can
  answer at the address of a replaced follower. celld does not take that for an
  answer of the follower, which then counts as one that it cannot reach.
- A node that starts again on its own disk needs no follower for the log of its
  last session when only the process ended. Each write was in a file on that
  disk before a follower got it, and the file stays until the layout of the
  cell in the bucket has its rows. `session.json` in the data directory names
  the session and the boot of the machine; when both are the same, recovery
  takes the missing rows from the disk and records no loss. This holds for a
  disk that stayed attached. A volume that was detached by force, or went back
  to a snapshot, during the same boot can lack the last files, and recovery
  does not see it when no follower answers. After a restart of
  the machine, with a damaged or missing file, or on a disk that an older
  release left, nothing proves that the rows are complete: recovery waits for
  the followers as described below, then takes the rows that the disk has, up
  to the first gap, and records the loss with their number (`own_disk_rows`).
  Rows of a cell that another node, or a later epoch, has since are not
  uploaded, and when the bucket lacks them the disk proves nothing.
  When another node was first, and sealed the log with a loss because it does
  not have this disk, the node opens that log again before it opens its cells,
  adds the rows in the same way, and notes them in the loss record
  (`own_disk_rows`, `own_disk_complete`). A cell that somebody has taken over by
  then stays as it is.
- Recovery gives up on a follower that it cannot reach three lease lifetimes (at
  least 20 seconds, and longer with `CELLD_FOLLOWER_GRACE_S`) after the
  follower's lease expired. If the follower has no lease record, the same time
  counts from the expiry of the dead node's own lease. The node that recovers
  must also have asked the follower for as long, every two seconds, and found
  it silent, because an outage of the store stops
  every node of the fleet. Time in which the store failed, in which another
  node recovered the log, or in which this node was down does not count, and a
  longer interval between two asks counts as five seconds. A node keeps this
  time for the log of its own predecessor in `follower-asks.json` on its disk,
  so a restart goes on with it. While the store works, the wait therefore ends
  about one such time after the first ask, or later if each ask takes more than
  five seconds to fail. If no follower is left that can answer, recovery
  records a bounded loss (`log/<session>.e<epoch>.loss.json`), and recovers what
  the bucket holds. A follower whose lease record cannot be read is never given
  up.
  Each cell of the dead node then gets a [case](losses.md) before it can open.
- Unless the disk of the dead node itself gives the rows, as described above, a
  recorded loss is final: the cells go on from what recovery found, and new
  writes can get the same transaction numbers, row ids, or counters of the
  application as the lost ones. A client that kept such a value can later find
  other data under it.

  A follower that comes back after the loss was recorded does not restore its
  rows, but keeps them. Within ten minutes, and at once after a start, or when
  the same leader session recruits it again, it moves their files to
  `peerlog/<node>/<generation>/lost-e<epoch>/` in its data directory and logs
  one error with the path. It then copies the rows to
  `log/<session>.e<epoch>.late-<follower>-<first>-<last>.ltxb`, where the
  numbers are positions in the lost log epoch, and deletes each file once the
  bucket has its rows. `late_rows` in the loss record is the prefix of these
  names. celld never deletes the objects. Some of their rows can also be in the
  cells. They have the format of [the kept rows](#rows-past-a-missing-one), and
  the same warning holds: do not upload the files to the prefix of a cell.

  The copy costs one PUT for each 16 MiB of rows, or for each row that is
  larger, with a pause of one second between two objects. After a failure it
  goes on a minute later. It delays no append, no recovery, and no stop: a pod
  that is stopped before the copy ends takes the remaining rows with its disk.
  Each closed log epoch of which a follower still has rows costs one GET, and so
  does each session with rows whose node runs again under its name, once per
  start of the follower. A damaged file is not copied and stays on the disk as
  `.damaged`.
- A restarted follower cannot certify a range with a damaged batch or a gap
  until valid data covers it.
- A restore applies a cell's rows as one unbroken chain. If no bundle and no
  follower holds a row, recovery cannot restore the rows after it.
  [Rows past a missing one](#rows-past-a-missing-one) describes what happens to
  them.
- Do not delete `nodes/<node>.json` of a dead node: no recovery then reads the
  node's bundles or followers. If the record is gone and `log/<node>/` still
  holds bundles or recovery checkpoints of a session, celld writes
  `log/<node>/<generation>.loss.json`, keeps those objects, and restores the
  cells without them.
- A deleted final batch is undetectable if no later batch or persisted end
  records its range.
- A torn batch with an unacknowledged write looks like damage after an
  acknowledgement, so the loss record can report an uncertified range when no
  acknowledged write is missing.

A restarting node serves authenticated follower seal and tail requests before
its own predecessor recovery completes, so nodes that restart together can
recover acknowledged writes from surviving follower disks. It accepts
application requests and new follower appends only after startup completes.

A node that restarts on its own disk under the same `CELLD_NODE` can have a new
internal address. Before it recovers its predecessor, it writes that address
into its own expired lease record, `nodes/<node>.json`, and changes nothing else
there. The record is still no lease. The other nodes, also those of an older
release, ask a follower at the address in this record. The wait for a silent
follower starts again when its address changes. A node of an older release does
not publish its address during startup: if both nodes of a pair get new
addresses at once, at least one of them needs this release.

A follower returns what it holds of the dead node in parts of about 4 MiB:
normally a few seconds of writes, and after an outage of the store everything
that was written in it. A transaction that is larger is a part of its own.
Recovery waits at most 60 seconds for the first byte of a part and 10 seconds for
the next ones. It asks for a part that is lost again for 30 seconds, and keeps
the parts before it.

Recovery of a large dead node can take minutes. It first copies the tail of a
follower to its own disk, unless that is the disk it lies on, because the
follower can be replaced meanwhile; without room it reads the tail from the
follower to the end, and if the follower then leaves with its disk before that,
the rows that were not read yet are lost. That is so with
`CELLD_RECOVERY_SCRATCH_MB=0`, on a full disk, and for the part of a tail above
about 1.75 GiB with the default. If the follower stops in the middle, its rows
until then are kept and the attempt fails. When the attempt fails later, the next
one of this node uses the copy that it has. It reads retained bundles and the
tail in windows, and uploads and releases each window before the next, so memory
does not grow with the session. A window is a sixteenth of the memory at which
the node begins to shed cells (`CELLD_MAX_RSS_MB`), at least 8 MiB and at most
512 MiB: 13 MiB in a container of 256 MiB. A window with rows of many small
cells goes to a scratch file first, at most 256 MiB, and then each cell uploads
its share of that, so a cell receives one object per 256 MiB and not one per
window. All recoveries of a node share `CELLD_RECOVERY_SCRATCH_MB` of disk
(default 2048) and leave 512 MiB of the file system free. Without room each
window goes to the bucket. A failed or timed-out attempt does not fail waiting
requests: the cell retries with a backoff (`CELLD_RECOVERY_RETRY_MS`, default
1000), and the requests fail with a resolve error only after
`CELLD_RECOVERY_RETRIES` (default 240) attempts.

### Rows past a missing one

When a recovery has read every bundle, and every follower has answered or is
given up, a missing row will not come back. The recovery restores the cell up to
that row and keeps the rows after it. It writes them to
`log/<session>.hole-<id>.ltxb`, records the loss in
`log/<session>.hole-<id>.loss.json`, logs one error, and goes on with the other
cells of the node. A cell that is no facet also gets a [case](losses.md). celld never
deletes these two objects. Until then, for example while the lease record of a
follower cannot be read, the recovery fails and is tried again.

Read the loss record first. `cell` and `cell_epoch` name the stream,
`chain_ends_at_txid` is the last transaction that a restore applies, and
`first_kept_txid` and `last_kept_txid` bound the kept ones.

- If `facet` is `true`, find out if the application called
  `ctx.facets.delete()` for this facet. The call deletes the facet's own objects
  but not its rows in the node's bundles, so the remaining rows look like rows past
  a missing one. In that case nothing is lost, and you can delete both objects.
  If the application did not delete the facet, acknowledged writes are missing.
- If `facet` is `false`, acknowledged writes are missing. The cell serves its
  state at `chain_ends_at_txid`.

The kept object is a bundle: the LTX files of the transactions one after the
other, then an index. The last 4 bytes are `CLB1`, and the 4 bytes before them
are the length of the index. Each index entry is a 2-byte length and the stream
name, then the cell epoch, the transaction, the offset of its file, and the
length of its file, each of 8 bytes. All numbers are little-endian. This script
writes each file under the name that Litestream tools use, in a directory for its
cell and epoch:

```python
import os, struct, sys, urllib.parse
data = open(sys.argv[1], "rb").read()
assert data[-4:] == b"CLB1"
index = data[-8 - struct.unpack("<I", data[-8:-4])[0] : -8]
while index:
    size = struct.unpack("<H", index[:2])[0]
    cell = urllib.parse.quote(index[2 : 2 + size].decode(), safe="")
    epoch, txid, offset, length = struct.unpack("<4Q", index[2 + size : 34 + size])
    os.makedirs(f"{cell}/e{epoch}", exist_ok=True)
    name = f"{cell}/e{epoch}/{txid:016x}-{txid:016x}.ltx"
    open(name, "wb").write(data[offset : offset + length])
    index = index[34 + size :]
```

Each file holds the database pages that its transaction changed. The pages from
the missing transactions are not in them, so do not upload the files to the
cell's prefix: every restore of the cell would then fail. Use them to read the
values of single rows.

When a running node restores a cell from its own log, a missing row can also be
one that this attempt did not find. The cell then stays closed and is tried again,
unless the session has already recorded a loss.

### Epoch-chain restore

A restore chains the epoch prefixes that contain LTX data, from the newest down
to an epoch that opened with a whole-database snapshot. Such a snapshot opens an
epoch when the database is new or has at most 4 MiB. Every other epoch continues
its predecessor from the cut where it was paged in, downloaded, or left on the
disk, and a predecessor that does not end exactly at that cut is not part of the
chain. A legacy `e<epoch>.seal.json` object does not limit the chain.

A cell that is evicted leaves its database on the disk, and its next epoch on
the same node opens that file. For a database of more than 4 MiB celld does so
only if the process that closed the file proved that it is the end of the chain:
the last capture saw every commit, the cell's prefix holds every transaction,
SQLite moved the whole WAL into the file, and the file has not changed since.
celld deletes a larger file without that proof, for example one from before a
restart or one of a facet, and reads the bucket.

Each epoch that continues makes the chain longer. When a cell stops and its chain
has 8 epochs, more than 128 objects, or more than twice the bytes of the
database, the node joins the last epochs into one object under the newest of
them, which names the epoch that it continues. How far back it goes depends on
what was written and not on how often the cell slept: the whole-database snapshot
is made again only when half of its size was written since, or when it is small.
The node reads the objects from the bucket and works on the disk, for one cell at a
time, within `CELLD_RECOVERY_SCRATCH_MB`, of which a quarter stays free for recoveries.
Without room for the snapshot it joins only the epochs above it, and without any
room it joins up to 4 MiB of them in memory. If that fails, the chain stays as it
is and the next stop tries again. A facet joins its epochs while it opens, and never
makes the snapshot again: a facet that is not open can be deleted, and an upload that
arrived later would bring it back. One such upload remains: the last rows of a facet
that its owner sent before it stopped, and that the store carries out only after
another node has deleted the facet. A facet made again under that name can then find
them. The objects that were joined stay until
[epoch GC](#epoch-gc) deletes them, so each of their transactions is still a point for
`celld cell restore`.

A paged cell reads no chain up front. It opens over a sparse local file, reads
each page from the objects on first use, and fills the rest in the background; a
filled cell reads only its local file, and keeps it when it sleeps. A cell that sleeps
before that keeps the part that it has, and its next epoch on the same node goes on from
there, so no page is read twice. The places of the other pages stay in memory meanwhile:
16 bytes for each page, and a sixteenth of the memory of the node for all of these cells.
Above that the one that has slept the longest begins anew at its next wake. A facet above
4 MiB keeps its file too, when no other connection to it is left at the stop of its object.
Its next epoch uses that only in the same process and right after the last one: a facet
that a wake does not open is read from the bucket at the next. While the file system has
little room, the pages that a request reads stay in memory for a short time and do not come
to the file (`CELLD_LTX_PAGED_MEMORY_MB`), so they are read again. A chain is
downloaded whole when it and its database are smaller than
`CELLD_LTX_PAGED_MIN_MB`.

### Epoch GC

When `CELLD_LTX_RETENTION_SECS` is positive, the owner of a cell deletes the
epoch prefixes that no restore reads, in both `CELLD_DURABILITY` modes:

1. It builds the chain over every epoch prefix and continues only when the
   newest epoch is its own. Its first object is then in the listing, so a later
   owner restores from a base at the same epoch or higher.
2. A paged cell waits until its local file is complete.
3. It continues only when the ownership record names this node at this epoch.
4. It writes `retired.json` and deletes the prefixes that are not in the chain:
   those below the base, and those whose transactions a later epoch holds in one
   object. It keeps its own epoch, the one before, and each epoch that was written
   or superseded within the configured time.

A pass runs every five seconds and looks at up to six cells that are awake, those that
have waited the longest first. A cell keeps its place while it sleeps. After a pass it
waits five minutes, also over its sleeps, or an hour when nothing is left to delete and it
stays awake. An epoch in which nobody wrote has no object, and its owner deletes nothing.
To open a database and read it makes no point in its history. There is one exception:
a node that started again uses a database of up to 4 MiB that it finds on its disk,
does not know that the bucket has it, and uploads it once. On Cloudflare a
[bookmark can advance](https://developers.cloudflare.com/d1/reference/time-travel/#bookmarks)
without a write, when an instance restarts for example.
In fleet mode the rows of a cell can be in bundles only; the pass then writes
the first object of the epoch, one PUT, and uses it at once.

The facets of an object have chains of their own, and their old epochs go in the same way
while they are open. The record of the object stands for them.

The order matters: otherwise a fenced owner could delete its successor's base.
A late delete is safe because an epoch that the chain passes over never rejoins it.
This relies on list-after-write consistency.

A fenced node can append an unacknowledged tail to an older prefix. After a
snapshot successor, a later restore can expose that tail; this does not violate
the contract, because a missing acknowledgement does not prove a write absent.
A successor that took the object from an owner which had not released it therefore begins
its epoch at once, also when nobody writes: with one object, which cuts the older epoch
off. Until it is proven, such a tail can still come back. A write whose caller got
no answer, or an error, can then show up after a reader has not seen it. An
acknowledged write cannot come late: the recovery gate gathers all of them before the
successor opens the database.
After a paged successor, the chain clips the older prefix at the cut, and the
takeover recovery gate seals the prior node-log session before the successor
restores, so no write past the cut can be acknowledged.

### Self-fencing

Each node holds a lease in the bucket with an expiry, renewed after one third of
the lifetime (`CELLD_TTL_MS`, default 10000 ms). A failed renewal is retried
while the published expiry has not passed. A node therefore outlives an outage
of the store of a little less than two thirds of the lifetime, some six seconds
by default. A longer one can fence all nodes at once. A longer lifetime outlives
more, but the cells of a dead node wait longer for their next owner.

When the expiry passes, the node fences itself: it stops each active cell and
fails every incomplete request. It also fences at once when its lease record is
gone or no longer matches what it published. The fence writes nothing; peers
already read the lease as dead or replaced and acquire the cells through the
ownership records. celld checks the expiry on every routed request, by its
monotonic clock, so a request is safe even before the fence runs. The exception
is a machine that was suspended ([How fresh a read is](#how-fresh-a-read-is)).

An ingress checks a cached remote route against the observed lease deadline on
each new request and rereads ownership at the deadline, even if the old owner
holds connections open. Recovery still needs the bucket and the required durable
data. A draining ingress can forward to a live remote owner but refuses new
ownership of an unowned cell or one with an expired owner. The ingress does not
replay a request already sent to the old owner, because the handler can have
committed a write; the caller can cancel it.

A fenced node logs a line starting with `SELF-FENCE:` and exits with code 3.
Other internal failures share the prefix and code; the line names the cause:
`node_lease_watchdog_fence` (expired), `node_lease_record_missing_fence`, or
`node_lease_record_mismatch_fence` (which names no author, because the node
cannot prove who wrote the record). The fenced state is terminal: only a restart
returns the node, through the normal cold-activation path. The
[testing page](testing.md) shows the kill tests for this path.

`RUST_LOG=celld=info,store=debug` logs a `node_lease_read` or `node_lease_write`
event for each store request against the node's own lease record, with an
`outcome` of `found`, `missing`, `applied`, `rejected`, or `error`. An `error`
carries the store failure in an `error` field; a `found` carries the record's
`generation`. The target costs nothing at other filters.

### How fresh a read is

The owner answers a read that reveals no unproven write without a request to the
bucket. The answer is as fresh as the belief of the node in its lease. In two
cases another node already owns the cell, and the old owner still answers
without the newest writes:

- **The clocks differ.** The owner writes the expiry by its own clock, and a
  peer compares it with its own. A peer whose clock is ahead by more than the
  rest of the lease takes the cells of a healthy node. The rest is the whole
  lifetime after a renewal and two thirds of it before the next one: 10 to 6.7
  seconds by default, and less when a renewal is late.
- **The machine was suspended.** The monotonic clock of the node did not count
  that time. The next renewal, at most a third of the lifetime later, finds the
  expiry passed, and the node fences itself.

When the clocks differ, the end depends on the durability. With `fleet`, the
takeover seals the log in the lease record of the old owner, so its next renewal
fails and the node fences itself. With `bucket`, or when the node never had a
follower, the lease holds no log, and nothing tells the owner. It renews the
lease and answers reads of the cell until a write there needs a proof or the cell
leaves memory. In the simulator this took up to 14 seconds with a lease of 5; a
cell that is only read has no limit.

Neither case loses an acknowledged write, because the old owner cannot complete
a proof. An in-place restart with `fleet` durability can lose some
([Shut down a node](README.md#shut-down-and-roll-out-a-node)).

Synchronize the clocks of all nodes, and keep the difference far below two
thirds of `CELLD_TTL_MS`. Where a stale answer does harm, let the handler prove
the ownership before it answers:

- With `bucket`, `await ctx.storage.sync()` reads the ownership record, also when
  there is nothing new to upload. It costs one GET, and it rejects on an old owner.
- With `fleet`, `sync()` without a new write proves nothing. Commit a write: the
  followers of an old owner refuse it, and the request fails.

## Alarm discovery and the wake format

SQLite stores the alarm deadline, consumption, retry state, and installation
identity. An alarm hint only makes celld read SQLite; it never authorizes a
handler to run.

Each committed installation has an object under `wake/entries/`, identified by
the ownership epoch and a persistent SQLite sequence. An alarm response waits
for its publication PUT and the output proof; an update within the same minute
also needs a new PUT.

Cleanup publishes a retirement record under `wake/retired/` with conditional
writes. The record needs a durability proof, a current owner, and, if an alarm
remains armed, a confirmed replacement publication. Cleanup deletes only older
identities or a proven consumed one, so an old DELETE cannot remove a later
installation and the bucket needs no conditional DELETE. Deletes of obsolete
publications do not block an alarm response.

Each cleanup pass lists at most 128 objects and processes at most eight cells
concurrently, continuing the listing on the next pass and restarting after the
last page. A failed DELETE or a late PUT can need another full scan. The
interval defaults to 60 seconds; `CELLD_WAKER_TICK_MS` sets it and the due-scan
interval. A large inventory can take many intervals, and each extra node can
repeat the same reads and deletes.

`wake/format.json` selects format 2; `wake/waker.json` holds the advisory lease
for the waker role. A new node initializes an empty fleet or upgrades a stopped
v0.4.1 fleet automatically. An unsupported format, or the old
`wake-format.json`, `wake-v2/`, or `wake-retired-v2/` names, prevents startup.
Application objects outside the reserved namespaces do not.

### Start a fleet with this format

An empty fleet initializes this format automatically. An upgrade from v0.4.1
keeps the bucket and node data directories but needs a stopped fleet, because
v0.4.1 cannot read the new discovery entries.

1. Stop application traffic and deployment writers. Stop every old node and its
   supervisor, then wait for every node lease to expire.
2. Back up the bucket and node data. Keep the node names, peer addresses, and
   data directories. A follower disk can hold acknowledged writes that the
   bucket does not yet hold.
3. Prevent the old binaries from restarting or writing to the bucket: revoke
   their credentials or access. The format marker cannot stop them.
4. Start the new binary on every node with the same configuration, data, and
   addresses. Wait for the fleet to become healthy, then resume traffic.

The nodes can start together. A live node lease blocks the migration, and the
operator must keep old writers from returning.

The migration preserves databases, node logs, ownership records, deployments,
and application objects. It creates a discovery seed for each stored cell, in
pages of at most 128 entries. A seed makes recovery derive the installation
identity from SQLite without changing the deadline or retry state, and it is
removed only after durable recovery, so an interrupted migration cannot discard
an alarm. Recovery can load cells with future alarms while it processes seeds.

If a node stops mid-migration, another starting node resumes it. No node serves
until the full inventory succeeds, so alarms can run late. Later starts do not
migrate again.

To roll back, restore the full stopped-fleet backup; never start an old binary
against the upgraded fleet. The restore loses writes made after the backup, so
preserve those separately.

Restarts and ownership transfers preserve alarm history. Each restored writer
takes a new epoch and keeps the stored sequence and consumed state, so an old
mutation cannot target a later installation.
