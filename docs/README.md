# celld

celld is a stateful distributed system. It runs server-side JavaScript on
your machines, and it stores the long-term state in a bucket that you own:
S3-compatible, Google Cloud Storage, or Azure Blob Storage. The JavaScript
API and the configuration follow Cloudflare Workers: Workers, Durable
Objects, KV, Queues, D1, R2, Workflows, Cron Triggers, and static assets.

## Cells and nodes

In Cloudflare terms, a cell is a Durable Object: a small server with a
name and a private SQLite database. You make one cell for each user,
document, chat room, or AI agent. A cell serves HTTP, holds WebSocket
connections, sets alarms, and makes outbound connections. Cells share no
database. Each cell runs on one thread: a second request interleaves only
while the first awaits, and storage operations are synchronous.

You run celld as one process on each machine. That process is a **node**,
and the nodes that share one bucket are a **fleet**. Any node can serve
any cell, so you add capacity by starting another node against the same
bucket.

## Cell lifecycle

A cell has the same states as a Durable Object. A **resident** cell is in
memory: it is **active** while it does work, and **idle** when it waits.
celld removes an idle cell from memory after `CELLD_IDLE_EVICT_S` seconds
without a request, once the work that goes on after an answer has ended, and earlier
under memory pressure or at the residency cap. Without `CELLD_IDLE_EVICT_S`, only pressure or the cap removes an idle
cell. A cell that keeps its hibernatable WebSocket clients on its node is
**hibernated**. A cell that no node holds is **inactive**: it is only an
object in the bucket and costs almost zero. Every cell starts inactive.

The constructor runs again on each activation, because a cell keeps no
memory across these transitions. A hibernated cell wakes like a cold start,
but its WebSocket clients stay connected and it stays on its node.

Each activation can add a new epoch prefix to the bucket. celld deletes
the older prefixes only when `CELLD_LTX_RETENTION_SECS` enables epoch GC,
so without it the bytes of a cell increase with each activation. See
[epoch GC](guarantees.md#epoch-gc).

One 8 GB node holds 1,000 resident cells, so one resident cell costs
approximately $0.05 each month.

## Ownership and durability

Exactly one node serves a cell at a time. A node claims a cell with a
conditional write of a small record to the bucket, so the bucket decides
who wins. There is no leader election and no membership list. The claim
expires unless the node renews it, so a failed machine releases its cells.

celld does not answer a write until the data survives a failure (RPO=0).
`CELLD_DURABILITY` selects how celld proves that a write is durable:

- `bucket`: the node answers after the write reaches the bucket. Each write
  costs one object store round trip.
- `fleet` (the default): the node sends each write to one or two other
  nodes, and it answers when they hold it on disk or when the bucket upload
  finishes, whichever comes first.

A single node has no peer, so a one-node fleet in `fleet` mode waits for the
bucket on every write, as `bucket` mode does. Two or more
nodes are faster, because a follower fsync is much faster than an object
store write. Run two or more nodes if write latency
matters. A fleet that loses all but one node falls back to the bucket in the
same way, and it stays correct. Set `bucket` to wait for the bucket on every
write, even when peers are available.

When a node stops, another node takes its cells over, and first collects
the data that the stopped node had not uploaded. See
[what celld guarantees](guarantees.md) for the mechanism and the bucket
requirements.

## Alarms

When an event sets an alarm before its response boundary, celld does not
send a successful response until a durable wake entry covers the alarm. A
later `waitUntil` alarm does not delay the response of another event.

A hibernated cell fires its alarm on the node that owns it. One node holds
the waker role, and it wakes only the cells whose owner node has stopped.

## What do you build with cells

- **Real-time applications.** A multiplayer game, a chat room, or a
  collaborative document is one cell. The room needs no lock and no
  external message bus.
- **Agents.** Each AI agent is one cell with its memory, schedule, and
  inbox in its own SQLite database. An inactive agent costs almost nothing.
- **Sharded web applications.** One cell for each user, tenant, or device
  shards the application from the start, so no shared database exists.

## Contents

- [Cells and nodes](#cells-and-nodes)
- [Cell lifecycle](#cell-lifecycle)
- [Ownership and durability](#ownership-and-durability)
- [Alarms](#alarms)
- [What do you build with cells](#what-do-you-build-with-cells)
- [Install](#install)
- [Configure object storage](#configure-object-storage)
- [Deploy an application](#deploy-an-application)
- [Develop an application locally](#develop-an-application-locally)
- [Operate D1, KV, and R2](#operate-d1-kv-and-r2)
- [Start a node](#start-a-node)
- [Add nodes](#add-nodes)
- [Feed an autoscaler](#feed-an-autoscaler)
- [Shut down and roll out a node](#shut-down-and-roll-out-a-node)
- [Upgrade notes](#upgrade-notes)
- [Diagnose a fleet](#diagnose-a-fleet)
- [List Durable Objects](#list-durable-objects)
- [Hot-cell overload](#hot-cell-overload)
- [Environment variables](#environment-variables)
- [Services](#services)
- [Cloudflare compatibility](cloudflare-compat.md)
- [What celld guarantees](guarantees.md)
- [Limitations](limitations.md)
- [Security](security.md)
- [Data of cells for a control plane](data-api.md)
- [KV, Queues and R2 for a control plane](data-services.md)
- [Ask a node whether it works](idle.md)
- [Ask a node to leave, and let it stay after all](leave.md)
- [Lost data, and databases that do not open](losses.md)
- [Telemetry](telemetry.md)
- [Testing](testing.md)
- [Build celld](building.md)
- [WebAssembly](wasm.md)
- [Python Workers](services/workers.md#python-workers)

## Services

Each service page contains a runnable example and the known differences from
the Cloudflare service.

- [Workers](services/workers.md)
- [Durable Objects / Cells](services/durable-objects.md)
- [Durable Object Facets](services/durable-object-facets.md)
- [KV](services/kv.md)
- [Queues](services/queues.md)
- [D1](services/d1.md)
- [R2](services/r2.md)
- [Workflows](services/workflows.md)
- [Cron Triggers](services/cron-triggers.md)
- [Static assets](services/static-assets.md)
- [Dynamic Workers](services/dynamic-workers.md)
- [Containers](services/containers.md)

## Install

```sh
curl -fsSL https://celld.dev/install.sh | sh
```

The installer downloads the `celld` binary. Replication runs inside the
process, so a node needs no external replicator. If the installer tells
you, add `~/.local/bin` to `PATH`. To install one exact release, set
`CELLD_VERSION` to its tag, for example `v0.0.1`; to go back, run the
installer again with the previous tag. Each
[release](https://github.com/denoland/celld/releases) has a build
attestation: verify a file with
`gh attestation verify <asset> --repo denoland/celld`.

## Configure object storage

The `s3://`, `gs://`, and `az://` scheme names are case-insensitive, and
celld ignores leading and trailing whitespace in `CELLD_BUCKET`.

For an S3-compatible bucket, celld uses the standard AWS credential chain,
including an EC2 instance role and Amazon EKS Pod Identity. For Cloudflare
R2, create a bucket and an S3 API token with access to it, and set:

```sh
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_REGION=auto
export S3_ENDPOINT=https://ACCOUNT_ID.r2.cloudflarestorage.com
export CELLD_BUCKET=s3://YOUR-BUCKET
```

For Google Cloud Storage, celld uses Application Default Credentials. Run
`gcloud auth application-default login`, or point
`GOOGLE_APPLICATION_CREDENTIALS` at a service-account key. Then set
`CELLD_BUCKET=gs://YOUR-BUCKET`. On Compute Engine, the default instance
scope permits only storage reads, so create the instance with the
`cloud-platform` scope.

For Azure Blob Storage, the bucket name is the container:

```sh
export AZURE_STORAGE_ACCOUNT_NAME=YOUR-ACCOUNT
export AZURE_STORAGE_ACCOUNT_KEY=...
export CELLD_BUCKET=az://YOUR-CONTAINER
```

You must configure exactly one Azure credential family: an account key, a
managed identity, or a workload identity. A system-assigned managed
identity needs only the account name. A user-assigned managed identity
needs exactly one of `AZURE_CLIENT_ID`, `AZURE_OBJECT_ID`, and
`AZURE_MSI_RESOURCE_ID`. An identity needs the
[`Storage Blob Data Contributor`](https://learn.microsoft.com/azure/role-based-access-control/built-in-roles#storage-blob-data-contributor)
role or equal permissions. A managed identity works on an Azure VM and an
AKS node, but not on App Service or Container Apps; use a workload
identity or an account key there. The AKS workload identity environment
(`AZURE_AUTHORITY_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
`AZURE_FEDERATED_TOKEN_FILE`) must use the public authority host,
`https://login.microsoftonline.com`. celld rejects every other recognized
Azure configuration variable, such as another credential source or an
endpoint override. For local development against Azurite, set
`AZURE_STORAGE_USE_EMULATOR=true`. celld does not qualify Azurite for a
fleet.

A `gs://` or `az://` bucket takes no `S3_ENDPOINT` and no `AWS_*`
credentials, and celld ignores the storage region.

The bucket credentials give full control of the fleet, so keep them safe.

When a Worker uses multipart uploads of R2, give the bucket a lifecycle rule that
aborts the uploads that nobody completes. celld does not end them, and their parts
cost storage. [R2](services/r2.md#uploads-that-nobody-completes) has the rule, ready
to copy. It must not expire or delete objects.

A bucket value can add a key prefix, `s3://YOUR-BUCKET/PREFIX`, so two
fleets can share one bucket. Without a prefix, the objects stay at the
bucket root.

The store must provide conditional writes, exact ranged reads, and
read-after-write consistency. Amazon S3, Cloudflare R2, Google Cloud
Storage, Tigris, and Azure Blob Storage qualify; Backblaze B2, Hetzner,
and DigitalOcean Spaces do not. MinIO (community edition) passes the
storage test but is not qualified for production; do not use
RELEASE.2025-09-06T17-38-46Z, which rejects the first deploy
(denoland/celld#162). See [what celld guarantees](guarantees.md).

## Deploy an application

Install `esbuild` on `PATH` if the project contains Worker code. Then run
`celld deploy` in a Wrangler project:

```sh
git clone https://github.com/denoland/celld
cd celld/examples/counter
celld deploy . \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

`celld deploy` accepts module Workers, Durable Object bindings, service
bindings, variables, cron triggers, D1 databases, KV namespaces, Queues,
R2 buckets, Workflows, WebAssembly modules, and static assets. An unknown
Wrangler configuration key stops the deploy. See
[Cloudflare compatibility](cloudflare-compat.md) for the complete boundary.
A node verifies the SHA-256 digest of each module before it builds a
deployment.

### Bind mounted secrets

`vars` are stored as plaintext in the fleet deployment. For a secret, put a
reference in the Worker config instead. This `secrets` key is specific to
celld, not a Wrangler secret declaration:

```json
{
  "secrets": [{ "name": "GITHUB_CLIENT_SECRET", "version": "7" }]
}
```

The deployment stores only the binding name and version. On **each node**,
set `CELLD_SECRET_BINDINGS_FILE` to an operator-controlled JSON file:

```json
{
  "tenant-cloud": {
    "GITHUB_CLIENT_SECRET": {
      "version": "7",
      "path": "/run/tenant-secrets/github-client-secret"
    }
  }
}
```

The outer key is the Worker's `name`. The path must be absolute and point to
a UTF-8 file mounted in the celld container; for example, GKE can mount a
pinned Secret Manager version through its CSI add-on. Keep the mapping in
trusted node configuration, **not** in the fleet bucket. Celld reads the
file when it loads the deployment and gives the Worker a string-valued
`env.GITHUB_CLIENT_SECRET`. It rejects a binding absent from that Worker's
allowlist, a version mismatch, or an unreadable file rather than starting
that deployment. An existing generation keeps serving on a running node if
reload fails, but a restarted node cannot load the bad deployment.

The version in this mapping is an operator assertion: mount that exact
immutable version, and check every node before advancing the fleet pointer.
Celld does not independently query Secret Manager or coordinate an atomic
rollout across nodes. Changing a mounted file requires `/reload` or a new
deployment to reach already-running Workers. Do not put the same secret in
`vars`: those values still go into the bucket.

A running node does not restart for a new deployment. Each node reads
`deploy/current.json` every `CELLD_DEPLOY_POLL_S` seconds (default 30) and
adopts a new deployment in place. `POST /reload` on the internal listener
adopts it now, and also rebuilds an unchanged deployment. A request that
started on the previous deployment finishes on it. A deployment that does
not load or build leaves the current one serving, and the node reports the
error in its log and in the `/reload` response. The node tries it again at the
next poll, then after 2, 4, 8 polls and so on.

An inactive Durable Object runs the new deployment at its next activation.
A resident one moves when no request, alarm handler, or regular WebSocket
is active, and it keeps its storage and its hibernatable WebSockets. A
request that arrives during the move waits for the new code. While the alarm
handler of an object runs, the object still answers on the old code, and moves
when the handler ends. An outbound
call from a request that already runs in the object does not wait, so that
request can finish on the old code. After
`CELLD_DEPLOY_MAX_AGE_S` seconds (default 60; 0 forces at once), celld
forces the move: it cancels the running work and closes regular WebSockets
with code 1012, as Cloudflare does. During the move, a request on one
deployment can call a Durable Object on the other, so two adjacent
versions must accept each other's calls. `/state` reports the deployment
of each resident object.

## Develop an application locally

```sh
celld dev [PROJECT_DIR_OR_CONFIG]
```

The command starts a local object store, deploys the application, and runs
one node. It does not need Docker or a cloud bucket. The Worker listener
is `http://127.0.0.1:9876` by default.

| flag | effect |
| --- | --- |
| `--port PORT` | The Worker listener port |
| `--host ADDR` | The Worker listener interface. The operator listener stays on loopback |
| `--logs` | Show the node warning and information logs |
| `--clean` | Delete `.celld/dev` before the start |
| `--watch-ignore GLOB` | Ignore one more project-relative glob. Repeatable. Not valid with `--no-watch` |
| `--no-watch` | Disable automatic builds and restarts |

Set `NO_COLOR` to disable color, or `FORCE_COLOR` to enable it when the
output is not a terminal. `NO_COLOR` takes priority.

The command reads `.dev.vars` beside the Wrangler configuration, as
`wrangler dev` does. Without `.dev.vars`, it reads `.env` and then
`.env.local`, which overrides `.env`. Each `NAME=value` entry becomes a
Worker variable and overrides `vars`. A line can start with `export`, and
a quoted value can span lines, for example a PEM key. Comments after a
value and variable references are not supported. In `.env` files, the
command skips, with a warning, an entry that is not a valid binding name
or that collides with another binding; in `.dev.vars` such an entry stops
the build. `celld deploy` does not read these files. Add `.dev.vars`,
`.env`, `.env.local`, and `.celld/` to `.gitignore`.

The command keeps the local state in `.celld/dev`, across restarts and
configuration changes. celld does not migrate stored state, so a stored
value from an earlier configuration can make the application fail with an
error that looks unrelated. Use `--clean` to start from an empty state.
`--clean` deletes nothing else under `.celld`.

The command watches the project directory and rebuilds on a source,
configuration, or dotenv change. The current application serves during the
build, and a failed build does not replace it. The watcher ignores
`.celld`, `.git`, `.wrangler`, `node_modules`, and `target` at each depth,
and it does not watch files outside the project.

The local object store is not available to a fleet node or an operator
subcommand; they need a supported cloud bucket.

## Operate D1, KV, and R2

These commands use the fleet bucket. `celld d1` and `celld kv` reach the
database cell through a node.

```sh
celld d1 migrations apply ledger --bucket "$CELLD_BUCKET"
celld kv bulk put sessions wrangler-export.json --bucket "$CELLD_BUCKET"
```

The `migrations_dir` value must be a relative path inside the project,
without a `..` component. The KV bulk commands use the Wrangler file
format. `celld kv bulk get` streams; a named output file changes only
after the export completes, and a failed stdout export leaves an
incomplete JSON array.

`celld r2` reads and writes the objects of an `r2_buckets` binding under
the reserved `r2/<bucket_name>/` prefix. It needs no running node, so a
release pipeline can publish an artifact before it deploys.

```sh
celld r2 put assets app.zip --path dist/app.zip \
  --content-type application/zip \
  --metadata '{"release":"1.2.3"}' \
  --bucket "$CELLD_BUCKET"
```

The first argument is the `bucket_name`, not the binding name. `--metadata`
becomes `customMetadata`, and the content flags become `httpMetadata`. An
object that another tool writes into the prefix is also readable, without
`cacheExpiry` or checksums. `celld r2 get` streams the body to stdout, and
`celld r2 head` prints the stored record; with `--json`, the
`http` and `custom` fields hold `httpMetadata` and `customMetadata`.

`celld kv list` and `celld r2 list` print at most 1000 keys and print the
`--after KEY` that continues the listing on stderr. Pass `--all` for every
key and `--json` for one JSON object per key.

Every celld command writes data to stdout and messages to stderr. A closed
stdout pipe is a successful stop.

## Start a node

For local development, the default listener is sufficient:

```sh
celld \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

For a fleet node, bind the public and internal listeners separately:

```sh
celld \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION" \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise node-a.internal:8081
```

`--advertise` requires an explicit `--internal-listen`, and so does a
non-loopback `--listen`. You must route the advertised address to the
internal listener, not to the public listener; celld cannot verify this.

## Add nodes

Start each node with the same bucket settings and its own reachable
`--advertise` address. The nodes find each other through leases in the
bucket; there is no join command.

Peer traffic has no TLS and cell fetch and RPC traffic is not signed, and
the internal listener has an unauthenticated operator API. Put the
advertised addresses on a trusted private network or an encrypted overlay
such as WireGuard or Tailscale, and never expose the internal listener to
the internet. See [security](security.md).

The node that receives a request activates a new cell, so a load balancer
must include a new node in its rotation. A node at its residency cap or
under memory pressure hands the activation to the least-loaded peer. A
pressure eviction releases the ownership record
(`CELLD_PRESSURE_OWNERSHIP=release`, the default), so the cell can move.
An idle eviction keeps the record, so the cell wakes on its own node. An
idle eviction must stop the runtime within `CELLD_OPERATION_DEADLINE_MS`,
or the cell stays resident until the next idle period.

A new node also receives idle cells. Every node reads a shared fleet
sample, `fleet/capacity-v1.json`, every `CELLD_REBALANCE_INTERVAL_MS`
(default 5000; `0` disables balancing). Each node gets a share of the
owned cells in proportion to `CELLD_PLACEMENT_WEIGHT` (default: the CPU
count). The most loaded node hands at most 32 idle cells at a time to the
node furthest below its target, and a receiver fills to 2% below its
target. Only a hibernated cell moves; its hibernatable WebSockets close
with code 1012 so that the clients reconnect. A fleet without
`CELLD_IDLE_EVICT_S` therefore balances only the cells that hibernate on
their own. A draining node and a node with a cold-activation backlog
(`restoring`) receive no cells. Nothing moves while a node reports a lease
without a weight, so a rolling upgrade to this version completes first.
`POST /rebalance/pause` on any node pauses balancing for the fleet, and
`POST /rebalance/resume` on the same node resumes it.

## Feed an autoscaler

celld does not scale itself. An external system starts and stops the
nodes, and celld hands the cells off.

Each node writes its lease to `nodes/<node>.json` in the bucket. The lease
lives `CELLD_TTL_MS` (default 10000) and renews at one third of that. Its
load block, dated by `sampled_ms`, contains `owned_cells`,
`placement_weight`, `resident_cells`, `host_websockets`, `rss_bytes`,
`in_use_bytes`, `cpu_percent_x100`, `open_fds`, `pressured`,
`memory_headroom`, `shed_cells`, and `restoring`. `owned_cells` includes
dormant cells; a restarted node omits it until it has read its ownership
records. `resident_cells` counts only cells in memory. The memory and CPU
values are sampled every second.

`memory_headroom` says whether the memory that the kernel cannot take back is
below 80% of the threshold and of the absolute cap. It does not count the file
cache, active or not, so a node can have headroom while `pressured` is true.

`GET /state` on the internal listener reports the live counters. Its
`node_load` object is the lease load block.

| field | meaning |
| --- | --- |
| `capacity_waiting` | Activations queued behind the residency cap. Positive means add a node |
| `activation_waiting`, `restoring` | Cold activations that wait for or hold a permit |
| `owned_cells`, `occupied`, `shedding` | Ownership, residency, and pressure shedding |
| `handed_off`, `rebalanced`, `rebalance_failed` | Cells given to peers, the part balancing moved, and the balancing moves no peer took |
| `remote_route_refreshes` | Cached routes that expired and started a new lookup. Normal lease renewal increases it |
| `loaded_workers` | `loaded`: the [Dynamic Workers](services/dynamic-workers.md#the-places-of-a-node) that have an isolate or start one. `limit`: how many can |
| `losses` | [Cases of lost data](losses.md) that this node has written since its start |
| `allocator` | Bytes of the allocator, which SQLite and the buffers of V8 use too on Linux: `allocated_bytes`, `resident_bytes`, `mapped_bytes`, `retained_bytes`. V8 heaps are not included |
| `deployment.isolates`, `deployment.draining` | Per Worker script (`cells`, `stateless`, `services`): `live`, `live_empty`, `retiring`, `freed`, `heap_bytes`, `external_bytes`, `buffer_collections`, `over_memory` |

A `live_empty` count that persists for more than 30 seconds means that
isolate maintenance does not run. A persistent `retiring` count means that
a turn or a request still holds the heap.

`over_memory` counts isolates whose JavaScript heap and ArrayBuffers together
are over `CELLD_V8_HEAP_LIMIT_MB` (default: 128). celld limits the heap alone, so
it goes on. workerd, with a memory limit set, counts both and replaces such an
isolate. The log names the script
once a minute (`isolate_over_memory`). WebAssembly memory is not counted.

A positive `capacity_waiting` or a `pressured` lease is the signal to add
a node. Scale down only when every remaining node reports
`memory_headroom` and a small `restoring` backlog. A drain into a full
fleet leaves the cells dormant on the survivors, and each later activation
must shed a resident cell.

`/.well-known/celld/health` on the public listener is a boolean. It
reports 503 during a drain and before a joining node settles.

## Shut down and roll out a node

celld shuts down gracefully on SIGTERM or SIGINT. The health path reports
503, and new public requests receive 503 with the connection closed. The alarm
and `scheduled` handlers that run already finish, and no new one starts: an
alarm that comes due now runs on the successor. The node then hands its cells
off in batches. A cell with a request that runs, also one from another node,
goes last and serves until that request ends. Handlers get five eighths of
`CELLD_SHUTDOWN_TOTAL_MS` (25 of 40 seconds) from the signal. A longer one, a
WebSocket or a streamed answer of minutes for example, is cut then: a call that
has not answered yet gets an error that says that it ran and did not finish.
An SQL statement that still runs then is interrupted, and its writes are undone. In
a transaction of a Durable Object that undoes the whole transaction. JavaScript that
runs without a pause is ended `CELLD_SQL_LAST_STATEMENT_MS` later. A single large sort or
`CREATE INDEX` goes on to its end: it holds back every object of its isolate, and the
next owner of these objects waits until the lease of the node ends.
For each cell the node cancels the alarms that still run (the successor retries
them), proves the data durable, publishes a final snapshot, and releases each ownership record to
a peer. The peer keeps the cell dormant until a request arrives. A
database larger than the durability deadline can upload (80 MiB at the
default 10 seconds), or than 1/16 of the memory of the container, hands off
without the snapshot. Busy cells move first.
`POST /shutdown` on the internal listener starts the same handoff.

| variable | default | effect |
| --- | --- | --- |
| `CELLD_SHUTDOWN_TOTAL_MS` | 40000 | The complete stop bound. The drain-token wait is 3/4 of it (30000) and the handoff no-progress interval is 5/8 (25000) |
| `CELLD_LEAVE_HOLD_S` | 60 | How long a node that [has left](leave.md) stays closed when nobody stops it. Then it opens again |
| `CELLD_RELEASES` | 128 | Concurrent complete handoffs |
| `CELLD_ACTIVATIONS` | see [table](#environment-variables) | Demand-driven restores and startup work |
| `CELLD_READY_FLEET_GATE_MS` | 120000 | The first-readiness gate deadline; `0` disables the gate |
| `CELLD_BUCKET_WAIT_S` | 0 | How long a node that starts waits for a bucket that gives no answer (no connection, a timeout, a 5xx, a 429) before it exits. Neither listener answers during the wait, so a startup probe must allow for it. Set it where the supervisor waits longer after each exit, as Kubernetes does: after an outage of the store the nodes of a fleet must come back within 30 seconds of each other, because a node may hold the last writes of another |

You must set the orchestrator stop grace (systemd `TimeoutStopSec`,
Kubernetes `terminationGracePeriodSeconds`) above
`CELLD_SHUTDOWN_TOTAL_MS`, or SIGKILL can interrupt the handoff. celld
rejects the removed `CELLD_SHUTDOWN_DRAIN_MS` and
`CELLD_DRAIN_TOKEN_WAIT_MS` at startup.

Requests and alarms have 5/8 of `CELLD_SHUTDOWN_TOTAL_MS` to finish, 25
seconds by default. What is left is for the handoff, so a node with many or
large databases needs that part too. A cut alarm runs again from its start. To
give a handler more time, raise the total to at least 8/5 of the time that the
handler needs, and the stop grace above the total. A cron of two minutes needs
`CELLD_SHUTDOWN_TOTAL_MS=200000` and `terminationGracePeriodSeconds: 210`. A
stop takes that long only while a handler runs. A handler ends at
`CELLD_HANDLER_BUDGET_S` in any case, but for the steps of a Workflow, which
end at their own `timeout`. The node does not wait for the alarm of a class
with a container, because `@cloudflare/containers` sleeps in it for as long as
the container runs.

Concurrent stops do not flood the survivors: a draining node claims a
fleet drain token, so nodes hand off one at a time. A node that cannot
claim the token within its wait proceeds without it. The donor releases the
token when its last cell is gone, before it waits for the logs of dead nodes.
The token of a donor that is killed holds nobody back once its node lease is
over (`CELLD_TTL_MS`), or once a new process has the name of that node.

A peer answers the offer of a cell when it has claimed the ownership record. A
node that stops waits 5 seconds for that answer and asks twice. Then it leaves
the cell: the record is released already, so the peer, or the next node that
gets a request for the cell, claims it. An alarm in it still rings, at the
latest when a scan for due alarms finds it. A scan runs each minute, but after
a stop of the node that scanned for the fleet, another one takes that over
within three minutes.

A new process does not report healthy until the fleet settles: no node
drains, every node has memory headroom, the restore backlogs are small, and
ownership is balanced, up to the `CELLD_ACTIVATIONS` cells that a node can
restore at once. In a fleet of two live nodes the new process looks at
its own memory only: the other node is the next one to stop, and it can stay
full until then. In a larger fleet it does not wait for a node that only file
cache fills, if it can take that node's cells itself. An update that starts the
new process before it stops an old one has three live nodes in a fleet of two,
and waits for both old ones. A process that is not ready after one lease
lifetime logs `ready_gate_closed` with the reason, and again when the reason
is another one. It asks the bucket once a second, and gives up on a request that
has no answer in 5 seconds: the next one gets twice that time, up to 30
seconds. At `CELLD_READY_FLEET_GATE_MS`,
celld logs `ready_gate_expired` once, but readiness stays closed, so set
an orchestrator rollout deadline. After the first healthy response, fleet
state does not remove readiness.

A node that dies without a drain leaves its last acknowledged writes on the
disks of its followers. Where a disk goes away with its pod, two rules keep
the last copy. A new process also stays unready while the log of a dead node
is open and another live node follows it, usually for one lease lifetime. It
recovers that log itself, and stays unready until this first recovery ends,
however long it takes (`RecoversTheLogOf` in `ready_gate_closed`). If the log
is still open then, this reason ends at `CELLD_READY_FLEET_GATE_MS` with the
error `ready_with_an_open_log`. And a node that stops first waits until no log needs
its disk. It tells each live leader that it follows that it leaves. The leader
uploads what only its followers have, and goes on with another follower or with
none. It does not choose the leaving node again. If the bucket takes nothing,
the leader goes on with the leaving node after three seconds, so that writes
are still answered, and the leaving node waits on. It recovers the logs of
dead nodes that it follows, also when a request that hangs keeps it from
handing off its cells, or when the stop comes while the node still starts on
a disk that it used before. A node that starts with no such log on its disk
exits at once. If `CELLD_SHUTDOWN_TOTAL_MS` ends the recovery, the node logs
the error `shutdown_leaves_the_last_copy` with the sessions and the number of
their rows: keep the disk of that node until another node has recovered them.
It logs the same error with `own=true` if its own log stays open and the bucket
lacks rows of it. Then its followers have them, and must stay until a node has
recovered that log.

In a fleet of two nodes the leader has nobody else to follow it. From the
moment its partner says that it leaves until the partner is back, each write
waits for the bucket. With 20 writes a second and a bucket that adds 50 ms to
each request, a write took 122 ms instead of 12 ms at the median, and the node
sent about 21 PUTs and 27 reads a second instead of 1.5 and 2. A fleet of three
or more nodes takes another follower instead.

A cut handoff can leave the log of the stopped process for its
replacement to recover. Another process can replace a recovery that does
not respond for 30 seconds.

A remote call to a cell that is changing owner waits for the new owner,
for at most `CELLD_OPERATION_DEADLINE_MS` (default 15000). celld retries
only an attempt that provably did not start. An application must keep one
stable operation ID when it retries an ambiguous fetch, RPC, D1, or
service operation. A WebSocket client must reconnect.

To roll out a new version, use the rolling update of your orchestrator:
stop each node with SIGTERM, wait for its replacement to report healthy,
and then move to the next node. celld paces the handoffs and readiness
itself.

`POST /shutdown?handoff=preserve` prepares a same-node restart that keeps
the ownership records. It cancels cold activations and uploads each
stopped database first. If an upload fails, the next process uses normal
recovery. The next process opens only the databases that the stop has
certified in place, and removes any other that it finds open on the disk.

With `fleet` durability this restart can lose acknowledged writes. The
replacement opens its cells without a read of the ownership records. If a
peer took a cell on the lease of the old process, the replacement does not
know it, and its followers confirm writes that the new owner never sees.
This goes on until it must prove a write through the bucket, not until a
lease ends. A peer can take the cell when the replacement renews the lease
late, and earlier when the clocks differ: in the simulator, with clocks 1 to
1.6 seconds apart, the lease had up to 1.6 seconds left. Clocks that agree
make this rarer; they do not rule it out. Stop the node with SIGTERM
instead, or use `bucket` durability, where each acknowledgement reads the
ownership record.

The internal operator API is alpha and can change in any release, so keep
operator tooling and celld releases together.

## Upgrade notes

- **v0.1.0 to v0.2.0: stop all.** Stop every v0.1.0 node, then start
  v0.2.0. The two versions use different peer addresses and data formats,
  so a fleet must not mix them.
- **v0.2.1 to v0.3.0: rolling.** The default durability changes from
  `bucket` to `fleet`. Do not start a v0.2.x binary after a node runs
  v0.3.0 unless its shutdown log contains
  `node-log close: sealed epoch`. Otherwise, the downgrade can lose
  acknowledged writes.
- **v0.3.0 to v0.4.0: stop all.** The peer protocol changes, and a v0.3.0
  node cannot read new large KV values, so a mixed fleet can make
  committed KV values unavailable.
- **v0.4.0 to v0.4.1: rolling.** Paged restore starts one lease lifetime
  after the last v0.4.0 node stops. Do not start a v0.4.0 binary after
  that: it cannot restore a paged cell.
- **v0.5.1 to v0.6.0: stop all with `fleet` durability.** A v0.6.0 node
  refuses to start against a v0.5.1 follower. A `bucket` durability fleet
  can roll.
- **v0.6.0 to v0.6.1: rolling.** Until every node runs v0.6.1, do not set
  `CELLD_LTX_RETENTION_SECS`, do not deploy a Python Worker, and do not
  raise `CELLD_MAX_ASSET_FILE_BYTES` above 25 MiB. A rollback to v0.6.0
  can roll after you unset `CELLD_LTX_RETENTION_SECS` on every node.
- **v0.6.1 to v0.6.2: rolling.** Until every node runs v0.6.2, a handler
  failure on the owner of a forwarded Durable Object fetch can reach the
  caller as a 500 response. A v0.6.2 pair rejects the caller's `stub.fetch()`
  instead, as a local owner does. A rollback to v0.6.1 can also roll.
- **v0.6.2 to v0.6.3: rolling.** A v0.6.3 node no longer trusts the
  emSign ECC Root CA - G3 certificate or the eight compromised eMudhra
  intermediate CA certificates for outbound TLS, so upgrade each node
  promptly. Until every node runs v0.6.3, a v0.6.2 node can still acquire a
  cell whose ownership record was lost and start the cell with an empty
  database. A rollback to v0.6.2 can also roll.

## Diagnose a fleet

`celld diagnose` reads the node leases and probes each live peer. It does
not take a lease or change ownership. Use `--peer NODE_ID`, repeatable, to
probe only some nodes.

```sh
celld diagnose \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

The report shows expired leases, bad advertised addresses, unreachable
peers, authentication failures, and protocol mismatches. Each node line
shows `restoring`, the cold activations in progress. During a rolling
update, wait for `restoring=0` on every node before you restart the next.

## List Durable Objects

```sh
celld cell list \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

Each line is a `Class:ID` scope. Give a class name to list only that
class, and pass `--json` for one JSON object per line. An instance appears
after its first event; an ID that is only derived does not appear. D1
databases, KV namespaces, and Workflows are cells in reserved classes whose
names start with `__`. The `--json` output marks them `"reserved": true`:

```sh
celld cell list --all --json --bucket "$CELLD_BUCKET" |
  jq -r 'select(.reserved | not) | .scope'
```

With `--sizes` each line also has the size of the database (`bytes`) and of its history
(`history_bytes`), without those of facets. They are `null` for a cell that has no history
in the bucket yet. No node has to run. This costs at least one `LIST` and one `GET` for each
cell, so give a class, or do not ask often. A database that a pair has open can have grown
since its last merge.

The command stops at 1000 instances and prints the continuation on stderr:

```
1000 cells shown; more exist. Continue with --after Room:d99d9174b25e46310694dd931b47fbde70a7460bb7b210b546060651ea2ff6e0
```

Pass that `--after SCOPE` for the next page, `--limit N` for a different
page size, or `--all` for everything (one request per 1000, with progress
on stderr). The listing is not a snapshot, but a sequence of `--after`
commands lists each existing instance once.

`celld cell gc --dry-run` takes the same options and prints, for each cell,
the epoch prefixes that epoch GC can delete, their bytes, and the restore
base. It writes nothing, and it exits with an error at the end if it could
not read a cell.

```sh
celld cell gc --dry-run --bucket "$CELLD_BUCKET" --grace-secs 3600
```

The real deletion can come later or not at all. Only a node with a
positive `CELLD_LTX_RETENTION_SECS` deletes, with that grace instead of
`--grace-secs`. A cell deletes only while it is active, after its
activation has a write and, if paged, after its local file is complete.
With `CELLD_LTX_COMPACTION=0`, a cell on a fleet node waits for a handoff
snapshot. One pass deletes at most 64 epochs of a cell.

`celld cell history` prints a point that a cell can go back to: the last one,
or with `--timestamp` the last one that is not later than a time. It reads the bucket
alone, so no node has to run, and it writes nothing.

```sh
celld cell history "$SCOPE" --timestamp 2026-01-31T12:00:00Z --json --bucket "$CELLD_BUCKET"
```

```json
{"earliest":{"at":"2026-01-01T09:00:00.000Z","at_ms":1767258000000,"bookmark":"0000000000000001-0000000000000002","bytes":8192,"epoch":1,"txid":2},"has_facets":false,"history_bytes":73400320,"point":{"at":"2026-01-31T11:59:58.120Z","at_ms":1769860798120,"bookmark":"0000000000000002-0000000000000007","bytes":20480,"epoch":2,"txid":7},"scope":"Room:d99d…"}
```

- `bookmark` names the point. Of two bookmarks of a cell, the smaller text is the
  earlier point.
- `at` is when its last transaction was made, by the clock of the node that made
  it. If a clock was set back, `--timestamp` can find a point that is wrong by about that
  much, and `at` shows it.
- `point` is `null` if the history begins after the time. `earliest` is the first
  point that is left.
- `bytes` is the size of the database at the point, and `history_bytes` that of all
  objects of the history.

A point is the end of an object under `cells/SCOPE/ltx/`. A node that proves its
writes in the bucket has about one for each write. Nodes that prove them to each
other upload the writes of all their cells in bundles, every
`CELLD_LOG_FLUSH_MS`, and each transaction there is a point too, until some of them
become one object: [settings say when](#what-points-cost). The `at` of the point says
how far it is from the time that you asked for.

A cell that leaves its node writes a snapshot, which is a point as well, also when nobody
wrote to the cell. Its data is that of the point before it.

A point that only a bundle has is gone once the cell has left its node, unless
`CELLD_LTX_POINT_SECS` is set, so `celld cell restore` cannot go back to it. A
[restore through the node](data-api.md#put-a-cell-back-to-a-point) can. Writes that
are not in the bucket yet are no points for the command. If a node dies while it stops, its last
points can be missing until another node has recovered its log.

The command costs a few `LIST` requests, one or more for each 1000 objects, and
about ten small `GET` requests. If a node has the cell, there is one `GET` more for
each bundle that this node keeps, because the name of a bundle does not say whose
transactions it has. The command says on stderr how many they are, and reads 16 at
once.

`celld cell file` writes the database of a cell to an SQLite file, to read it or to keep
it: as it was at a `--bookmark` or at a `--timestamp`, or without either the last state that
the bucket has. It also reads the bucket alone, and the cell stays as it is:

```sh
celld cell file "$SCOPE" --bookmark 0000000000000002-0000000000000007 \
  --output point.sqlite3 --bucket "$CELLD_BUCKET"
sqlite3 point.sqlite3 'SELECT count(*) FROM messages'
```

It reads the objects of the history up to the point once. Its memory does not depend on
the size of the database. The file has the tables of celld too: the KV of an object is in
`_cf_KV`, with the values as V8 stores them. The databases of facets are not in it.

`celld cell restore` puts the database of one cell back to such a point. In place
of `--bookmark` it takes `--epoch` and `--txid`, as they stand in the names of the
objects: `e2/0000/…-0000000000000007.ltx` ends with transaction 7 of epoch 2.

```sh
curl -X POST "http://$NODE_INTERNAL/evict/$SCOPE?release"
celld cell restore "$SCOPE" --bookmark "$BOOKMARK" --bucket "$CELLD_BUCKET"
```

A node can do both while the application goes on: see
[put a cell back to a point](data-api.md#put-a-cell-back-to-a-point).

The eviction must release the ownership record, so ask the node that has the
cell; an ordinary eviction keeps it. The command merges the history up to the
point into one snapshot and writes it as an epoch of its own, above every other,
with which the next owner starts. It deletes nothing: the command prints the
point before the restore, and a restore to that point undoes it, for as long as
epoch GC keeps those objects: at least `CELLD_LTX_RETENTION_SECS` from the
restore. If the node of the cell is gone or has restarted, send the cell a
request first, and then evict it from the node that opened it.

Only the database of the object itself goes back. Its facets have databases of
their own, whose transactions the bucket cannot match to one of the object, so
the command refuses a cell with facets. `--root-only` restores such an object
and leaves its facets as they are. A facet that was deleted after the point does
not come back. A KV value above 1 MiB is an object beside the database of its
namespace, and one that was replaced or deleted after the point can be gone.

With `--json` the answer has `before` and `now`, the points of the cell before the
restore and after it, and `snapshot`, the key of the object that it wrote. An exit
with 0 says that the cell is at `now`. To see that for yourself, look for this
object. Do not reckon with its transaction: it is far above the one before.

If the cell is opened while the command works, the command fails and says
whether anything changed. If the command stops half way, the cell opens as it
was. The memory of the command does not depend on the size of the database; it
needs room for the compressed database twice in the temporary directory. The
alarm of a Durable Object is part of its database, but the bucket's index of
alarms is not restored with it: a request must open the cell before a restored
alarm can run.

#### What points cost

Three settings decide which points a cell on a pair has, and for how long:

| Setting | What it does |
|---|---|
| `CELLD_LTX_COMPACTION_MIN_TXIDS` | So many transactions become one object. The end of the object is a point, and the ones inside it are not any more |
| `CELLD_LTX_POINT_SECS` | An object ends earlier, when its transactions are so many seconds apart. What waits becomes an object also before a cell leaves its node |
| `CELLD_LTX_RETENTION_SECS` | How long the objects of older epochs stay, and their points with them |

The first two work side by side, and the one that is reached first ends the object.
Transactions that are not in such an object yet are each a point, in their bundle. Those
are lost when the cell leaves its node without `CELLD_LTX_POINT_SECS`: then only the end is
left.

These are the uploads of one cell, counted and not measured. The bundles of the node come on
top, and they are the same in each case:

| Writes | `MIN_TXIDS=256`, `POINT_SECS=60` | `MIN_TXIDS=16`, `POINT_SECS=0` |
|---|---|---|
| One each second | 60 in an hour, a point each minute | 225 in an hour, a point each 16 seconds |
| In a month | 43,800, 0.22 USD | 164,250, 0.82 USD |
| Objects after a day | 1,440 | 5,400 |
| Two in a day | 2 in a day at most: each write is an object of its own, and stays a point | 1 in eight days while the cell stays open. A cell that leaves keeps only its last state as a point |
| In a month | 61, less than 0.001 USD | 4, less than 0.001 USD |

A cell that leaves its node uploads a snapshot in both cases. The price is 0.005 USD for
1000 uploads; see [the prices of S3](https://aws.amazon.com/s3/pricing/) for your region.

The objects also count when another node opens the cell, because it reads all of them since
the last snapshot. After a day without a snapshot, a cell with one write each second has the
1,440 or 5,400 objects of the table, against 338 with the defaults.

## Hot-cell overload

celld admits at most 64 concurrent fetch events for one Durable Object
(`CELLD_MAX_CELL_REQUESTS`). A Queue broker admits 256 concurrent producer
calls, commits at most 64 in one transaction, and overlaps up to four
transactions.

Over the limit, celld returns `503` with `Retry-After: 1` and
`X-Celld-Overload: cell`, and does not start the event. The Queue response
body is `{"error":"cell admission refused"}`, and a caught Queue producer
error contains `cell overload: admission refused`. A load generator must
count these responses as rejected work. celld logs `cell_overload_refused`
with the cell scope, node, region, in-flight count, and limit.

An answer that celld gives because the Worker threw or could not start has
status `500` and `X-Celld-Error: worker`. The handler may have run, so a proxy
must not repeat a write for it. celld removes this header from an answer that
the Worker itself wrote.

## Environment variables

For the full list, including advanced tuning switches, run `celld -h`. An
unset variable selects its default. A Boolean variable accepts only `0` or
`1`. celld exits at startup on an invalid value.

| variable | purpose |
| --- | --- |
| `CELLD_BUCKET` | The fleet bucket, and an optional key prefix. The same as `--bucket` |
| `S3_ENDPOINT` | The S3-compatible endpoint. The same as `--endpoint` |
| `AWS_REGION`, `AWS_DEFAULT_REGION` | The storage region |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | Explicit AWS credentials. The standard AWS credential chain is also available |
| `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT_KEY` | Google credentials for a `gs://` bucket. Application Default Credentials are also available |
| `AZURE_STORAGE_ACCOUNT_NAME` | The storage account for an `az://` bucket |
| `AZURE_STORAGE_ACCOUNT_KEY` | The storage account key. Do not combine it with an identity selector |
| `AZURE_AUTHORITY_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE` | The AKS workload identity environment. The authority must be the public Azure host |
| `AZURE_STORAGE_USE_EMULATOR` | Set to `true` to develop against Azurite |
| `CELLD_ADDR` | The public Worker listener. The same as `--listen` |
| `CELLD_INTERNAL_ADDR` | The peer and operator listener. The same as `--internal-listen` |
| `CELLD_ADVERTISE` | The internal address that peers can reach. The same as `--advertise` |
| `CELLD_DATA_TOKEN_FILE` | A file with the token that opens [the data of cells](data-api.md) on the internal listener, under `/data/`, and [`/idle`](idle.md). The node reads it again on `POST /reload`. Without this setting the paths do not exist |
| `CELLD_DATA_IMPORT_IDLE_S` | How long an import into D1 waits for the next piece of its file, in seconds (default: 60). After that it is undone |
| `CELLD_DATA_IMPORT_TIMEOUT_S` | How long an import into D1 may take, in seconds (default: 3600). After that it is undone. If only the bucket is missing, its end is then `unknown` |
| `CELLD_DATA_READ_TIMEOUT_S` | How long one read under `/data/` may take, in seconds (default: 3600). After that it ends as not complete |
| `CELLD_DATA_READ_WAL_MB` | How many MiB the WAL of a database may grow on the disk while one read under `/data/` holds its snapshot (default: 512). Above that the read ends as not complete, because the disk belongs to all cells of the node |
| `CELLD_DATA_SERVICES_MEMORY_MB` | The memory that the large requests to [KV and R2 from outside](data-services.md#memory) may take together (default: 64). A part of an upload cannot be larger |
| `CELLD_DATA_SERVICES_WAIT_MS` | How long such a request waits for its memory before it gets 503, and how long its body may pause (default: 30000) |
| `CELLD_CONSOLE_JSON` | Set to `1` for one line of JSON for each `console` call and each uncaught error of a Worker, with the event that wrote it. `0`, the default, writes text. See [Telemetry](telemetry.md) |
| `CELLD_REQUEST_ID_HEADER` | The name of the request header with the id that your proxy gives a request (default: none). With `CELLD_CONSOLE_JSON=1` each line of that request has it as `request_id`, also on other nodes. The proxy has to overwrite the header, or a visitor chooses the id. See [Telemetry](telemetry.md) |
| `CELLD_UNSAFE_PUBLIC_ADVERTISE` | Set to `1` to permit a literal public IP in `CELLD_ADVERTISE`. It does not resolve a DNS name or restrict the internal listener |
| `CELLD_TRUST_FORWARDED_HEADERS` | Set to `1` only behind a proxy that replaces `X-Forwarded-Host` and `X-Forwarded-Proto` ([Security](security.md)). The same as `--trust-forwarded-headers` |
| `CELLD_NODE` | An explicit node-session ID: 1 to 128 ASCII letters, numbers, dots, dashes, or underscores, but not `.` or `..` |
| `CELLD_WATCH` | The local work directory for SQLite and replication |
| `CELLD_ESBUILD` | The path of the esbuild executable |
| `CELLD_ASSET_CACHE_DIR` | The directory of the static assets that the node has downloaded (default: `celld/asset-cache` in the temporary directory) |
| `CELLD_ASSET_CACHE_BYTES` | The disk that these [static assets](services/static-assets.md) may use (default: 512 MiB). The one that was not used for the longest time goes first |
| `CELLD_ACTIVATIONS` | Concurrent cold-cell activations (default: 8 per CPU, at least 16, at most 128) |
| `CELLD_DEPLOY_POLL_S` | The deployment pointer poll interval in seconds (default: 30) |
| `CELLD_DEPLOY_MAX_AGE_S` | Seconds before celld forces a resident Durable Object onto a new deployment (default: 60; 0 forces at once) |
| `CELLD_OPERATION_DEADLINE_MS` | The deadline for an operation other than a restore or a running alarm (default: 15000) |
| `CELLD_MAX_CELL_REQUESTS` | Concurrent fetch events for one Durable Object (default: 64) |
| `CELLD_MAX_REQUESTS` | The events (fetch, RPC calls and Queue batches) that one Worker script may have in progress on the node outside Durable Objects (default: no limit). An event counts until its `waitUntil()` work ends too. The next one waits for `CELLD_ADMISSION_WAIT_MS` and is then refused, a public request with `503`. For a Durable Object see `CELLD_MAX_CELL_REQUESTS` |
| `CELLD_ADMISSION_WAIT_MS` | How long an event for a Worker outside a Durable Object waits for a place when its script has `CELLD_MAX_REQUESTS` of them in progress on the node, in milliseconds (default: 1000; 0 refuses at once). Without a place in that time a public request gets `503`, and a Queue batch comes again without a spent attempt. A node that sheds load refuses at once. The setting does nothing without `CELLD_MAX_REQUESTS`, which has no default |
| `CELLD_BUFFER_GARBAGE_MB` | The ArrayBuffers in MB of all isolates together of which nobody knows whether they are still in use (default: a quarter of the memory that the node may still use before it sheds, from 8 to 256). Above it the isolate with the most of them collects at the end of its turn |
| `CELLD_V8_HEAP_LIMIT_MB` | The V8 heap of one isolate in MB, without its ArrayBuffers (default: 128). A turn that ends below twice this value goes on. One that needs more ends, with all that runs in the isolate, and its Durable Objects are reset. See [Memory](cloudflare-compat.md#memory), and for 64 in a container of 256 MiB [large values](limitations.md#large-values-share-the-memory) |
| `CELLD_MAX_STATELESS_ISOLATES` | The isolates that one Worker script may have for its events outside Durable Objects (default: the CPU count). The node starts with one and adds more under load. At the limit the events share the isolates; none is refused for it. Each isolate has its own heap of up to `CELLD_V8_HEAP_LIMIT_MB`, so a smaller value saves memory and a larger one lets more events run JavaScript at once. Durable Objects have their own isolates, which this does not limit |
| `CELLD_D1_ISOLATES` | The isolates that a node has for D1 databases (default: as many as take an eighth of its memory, 10 for 256 MiB, at most 64; 0 packs the databases, 32 in each). A database has an isolate of its own until then, so a long statement holds no other one. More databases share these isolates evenly, and a long statement then holds those in its isolate until it ends: of 40 databases in 10 isolates, three others. The node adds isolates only when each has 32. A node over its memory limit packs new databases at once. An isolate takes about 3.2 MiB, and a database 0.2 MiB |
| `CELLD_MAX_OUTBOUND_WEBSOCKETS` | Open outbound WebSockets for one Durable Object, with those of its facets (default: 32). celld refuses the next one. Each such socket keeps its object in memory, so with `CELLD_MAX_RESIDENT_CELLS` the objects that have one can also be at most half of that number; this setting does not change the share. The sockets of a Worker outside a Durable Object are not counted |
| `CELLD_REQUEST_BODY_BUDGET_MB` | What the small bodies of public requests, below 1 MiB, may hold together while the node works on them (default: about 1/64 of its memory, 4 MB in a container of 256 MiB; 0 for no limit on any body). Such a body gives its room back with its answer, and after 5 seconds at the latest. See [large values](limitations.md#large-values-share-the-memory) for the other ones, and for who waits |
| `CELLD_MEMORY_WAIT_MS` | How long a body or a large value waits for memory that others have (default: 30000). A public request gets a 503 then, with the header `celld-not-run`, and a call of the application an error |
| `CELLD_TEE_BUFFER_MB` | After `clone()` of a Request or Response, or `tee()` of its body, each half can be read by itself, and what the slower one has not read yet waits in memory. This is what may wait for one such body (default: 1/16 of the memory, at most 128; 16 MB in a container of 256 MiB). Above it the faster half waits for the slower one. A half that nobody has begun to read, or that takes nothing for 60 seconds more, fails with an error, and the other one goes on. The limit is not one of the node: many large copies at once can each use it |
| `CELLD_UPLOAD_GRACE_MS` | How long the node goes on reading, and throws away, what a client still sends after the last answer on its connection, or after the Worker has let go of an upload in `waitUntil()` (default: 1000, as workerd; 0 closes at once). A client whose upload nobody reads gets its answer that way, and not a connection reset |
| `CELLD_MAX_REQUEST_BODY_BYTES` | The body limit for a public Worker request or a direct Durable Object request (default: 1 GiB) |
| `CELLD_MAX_DYNAMIC_WORKER_CODE_BYTES` | The most bytes that all modules of one [Dynamic Worker](services/dynamic-workers.md) may have together (default: 67108864, 64 MiB) |
| `CELLD_MAX_LOADED_WORKERS` | How many [Dynamic Workers](services/dynamic-workers.md#the-places-of-a-node) can be loaded on the node at once (default: 256). One version of a script can have all of them but one. A load above that unloads the Worker without work that was not called for the longest time. Each one is a V8 isolate, so a small node needs a smaller value |
| `CELLD_MAX_RESIDENT_CELLS` | The hard limit for resident cells, enforced at admission |
| `CELLD_FETCH_WRITE_TIMEOUT_S` | On Linux, how long the server of a `fetch()` may take no data of the request before the kernel ends the connection, in seconds (default: 30; 0 for no limit). The `fetch()` then fails with `Connection timed out`. This also ends the upload to a server that is alive and only reads nothing for so long. A larger value lets such an upload go on, and a server that vanished is then noticed later by as much, also while the Worker only waits for the answer. With 0, keepalive notices that one after about 60 seconds, and an upload that does not move ends with `CELLD_FETCH_TIMEOUT_S` (120). Cloudflare documents [30 seconds for a write to an origin](https://developers.cloudflare.com/fundamentals/reference/connection-limits/) for the traffic that it proxies, and does not say whether it holds for the `fetch()` of a Worker |
| `CELLD_DNS_CACHE_S` | How long celld uses the addresses of a host name without a new question to the DNS, in seconds (default: 5). With 0 only those who ask at the same time share one question. After a connection that failed celld asks anew. The names still go through `getaddrinfo`, so `/etc/hosts`, the search domains and `ndots` count. The Workers of a node can ask for 64 names at the same time, and further ones wait: a DNS that does not answer for many names of one Worker holds up new names of the others. The names of the bucket, of the other nodes and of the telemetry collector do not wait behind them. When the DNS gives no answer for one of these within 250 ms, or an error, the node goes on with the last addresses that it reached, and logs `name_not_resolved` once |
| `CELLD_IDLE_EVICT_S` | Seconds after which an idle cell leaves memory and hibernates (unset: only pressure or the residency cap removes an idle cell) |
| `CELLD_PENDING_IO_HOLD_S` | How long an operation that goes on after the answer (a timer, a `fetch()`, an RPC, `ctx.waitUntil()`) keeps its object from the idle eviction, in seconds from its start (default 900; 0: not at all) |
| `CELLD_ALARM_RESIDENT_MS` | An object whose alarm rings within this time stays in memory and does not go to sleep with `CELLD_IDLE_EVICT_S` (default: 3600000, one hour). Each wake costs requests to the bucket. `0` lets it sleep, as on Cloudflare |
| `CELLD_PLACEMENT_WEIGHT` | The ownership share of this node, relative to the other nodes (default: the CPU count) |
| `CELLD_REBALANCE_INTERVAL_MS` | The fleet sample interval and maximum age (default: 5000; 0 disables balancing) |
| `CELLD_MAX_RSS_MB` | The memory threshold for pressure shedding, on the greater of the allocator-adjusted RSS and the cgroup charge without file cache (default: 80% of the available memory; 0 disables the threshold and the absolute cap). File cache does not close a node: beside a database larger than its memory a pod of 256 MiB opens other objects, and large transactions at once can end it. A quarter of it is for the [messages of WebSockets](cloudflare-compat.md#websockets); 0 does not change this share |
| `CELLD_FOLLOWER_GRACE_S` | How long the recovery of a dead node waits for a follower that does not answer before it gives up the writes that only that follower has and records the loss. The default is three times `CELLD_TTL_MS`, at least 20 seconds; a smaller value has no effect. Raise it when a follower can be away for longer and come back with its disk, for example while the kubelet holds back a container that crashed several times. The price: until this time is over, the cells of the dead node do not open, also when the follower is gone for good |
| `CELLD_LOSS_NAMES_MS` | How long the cells of a dead node stay closed after a [loss](losses.md) until each one that can have lost writes has its case. Then the cells open, and the names go on. The default is 5000 |
| `CELLD_LOSS_UNAVAILABLE_MS` | How long a cell has to fail to open before that is a [case](losses.md). The default is 120000 |
| `CELLD_LOSS_KEEP_RESOLVED_DAYS` | How many days a resolved [case](losses.md) stays in the bucket. The default is 7 |
| `CELLD_RECOVERY_RETRY_MS` | The wait before a cell tries again to [recover the log of its dead owner](guarantees.md#the-takeover-recovery-gate) (default: 1000) |
| `CELLD_RECOVERY_RETRIES` | The attempts after which the requests that wait for this recovery fail (default: 240) |
| `CELLD_WAKER_TICK_MS` | How often one node of the fleet looks for due alarms whose owner is gone, and cleans up old wake entries (default: 60000). A smaller value finds such an alarm earlier and costs more lists of the bucket |
| `CELLD_LOCAL_CACHE_MAX_BYTES` | The disk that the databases of evicted cells may use, so that a cell that wakes on the same node reads nothing from the bucket (default: 2 GiB; 0 for no limit). The oldest go earlier when less than an eighth of the file system is free, or when a cell that opens or a recovery needs their room. If the data directory is a volume with a size limit, for example an `emptyDir` with a `sizeLimit`, set this so that the open databases and the logs fit beside it: a node cannot see that limit |
| `CELLD_RECOVERY_SCRATCH_MB` | The disk that all recoveries of dead nodes may use together (default: 2048; 0 uses none). They leave 512 MiB of the file system free. Without this room a follower that leaves with its disk during a recovery takes the rows with it that were not read yet; the default covers a log of about 1.75 GiB. If the data directory is a volume with a size limit, set this so that the logs, the databases and this fit: a node cannot see that limit |
| `CELLD_DURABILITY` | `fleet` (default): the node sends each write to one or two other nodes and answers when they hold it on disk or the bucket upload finishes. A single node has no peer, so every write waits for the bucket. `bucket`: always wait for the bucket |
| `CELLD_LOG_PIPELINE` | Fleet log rounds in flight (default: 4) |
| `CELLD_LOG_HEDGE_MS` | The wait before a second copy of a slow log append. The default is adaptive: 4 times the slowest recent append, at least 250 ms. `0` disables the copy |
| `CELLD_LOG_EARLY_FLUSH_MS` | How long a follower may leave a log append without an answer before the node also sends the writes to the bucket, in milliseconds. A write is answered as soon as the followers or the bucket have it. The default is adaptive: 4 times the slowest recent append, at least 250 ms and at most two thirds of the time after which the node gives the follower up. `0` disables it, and the writes wait for the next upload, up to 2 seconds. Cost: at most one PUT and one GET for each such time for the whole node, only while a follower is silent, by default at most 1.5 seconds; a follower that answers in time costs nothing, and after five late answers in a row the node takes it for slow and stops until one is in time |
| `CELLD_LOG_EARLY_FLUSH_MAX_KB` | The size of a log append, in KiB, above which `CELLD_LOG_EARLY_FLUSH_MS` does nothing (default: 1024), because a follower needs long for a large transaction and is not silent. A larger value costs one more upload of such a transaction at most |
| `CELLD_LOG_DIRECT_MB` | The size in MiB, compressed, from which a transaction goes to the bucket from the disk and not to a follower (default: 4; 0 sends every one to the followers, which takes about five times its size in memory). The price: only the bucket proves such a write, so it fails while the bucket takes nothing. Once an upload has failed, one of up to a sixteenth of the memory goes to the followers all the same |
| `CELLD_LOG_FLUSH_MS` | With `CELLD_DURABILITY=fleet` and another node, how often a node sends the new rows of all its objects to the bucket, in one upload (default: 2000). A larger value saves uploads, and more rows are then only on the nodes. `0` uploads for each object by itself, without a pause |
| `CELLD_LOG_BUNDLE_CELL_MS` | How long the upload of `CELLD_LOG_FLUSH_MS` waits for one object whose rows take long to read, for example because of a large transaction (default: 250). Then it goes without that object, whose rows come with a later one, so the confirmed rows of the others are not on the nodes alone meanwhile. Four objects at a time can be left out in this way. `0` waits for as long as it takes |
| `CELLD_LOG_BUNDLE_MAX_MS` | How long that upload waits for all its objects together (default: 1000). Then it goes with those that it has, and the next one begins with the others. `0` waits for as long as it takes |
| `CELLD_LTX_TRUNCATE_PAGES` | The WAL size, in pages, at which celld copies the WAL into the database and starts it over (default: 128, 512 KiB). While a read is open, also a `sql.exec()` cursor that was not read to its end, the WAL grows; after it the next writes start it over and cut its file to 4 MiB. `0` uses 1000 pages |
| `CELLD_LTX_RETENTION_SECS` | Unset or `0` (default): celld deletes no epoch prefix. A positive value enables [epoch GC](guarantees.md#epoch-gc): the owner deletes the prefixes below the restore base, but keeps its own epoch, the one before it, and each epoch that was written or superseded within this many seconds. A pass runs at most every 5 minutes. With `CELLD_LTX_HYDRATE_MBPS=0`, a paged cell never qualifies. Epoch GC skips facet streams and needs [list-after-write consistency](guarantees.md#what-the-bucket-must-provide) |
| `CELLD_LTX_BACKGROUND_SYNC_MS` | How long a write that no answer waits for, for example from `waitUntil()` or a timer, may be on the disk of its node alone (default: 1000). It then goes to the other nodes or to the bucket by itself, together with all that the object wrote meanwhile. An object without other nodes that writes all the time costs one upload for each such time |
| `CELLD_LTX_COMPACTION` | `1` (default) creates additive L1 objects, so a takeover reads tens of objects instead of thousands. Set `0` on every node of a mixed fleet until all nodes read v0.5.2 block objects |
| `CELLD_LTX_COMPACTION_MIN_TXIDS` | The TXID distance that queues an L1 compaction (default: 256) |
| `CELLD_LTX_POINT_SECS` | `0` (default): off. The most seconds of transactions that one L1 object joins, at least 10. A cell can go back to the end of an object and not into it, so with `60` the [points of its history](#list-durable-objects) are about a minute apart while it is written to. A write that finds an older one waiting starts the merge, so a cell without writes costs nothing. See [how the settings work together](#what-points-cost) |
| `CELLD_LTX_COMPACTION_MIN_MB` | The L0 MiB that queue an L1 compaction (default: 32, at most 64) |
| `CELLD_LTX_COMPACTIONS` | Concurrent L1 compactions per node (default: 2) |
| `CELLD_LTX_PAGED` | `1` (default): a takeover of a chain of at least `CELLD_LTX_PAGED_MIN_MB` reads pages from the bucket on first use instead of a full download. Until the background fill completes, a page fault blocks the cell's isolate, so a large query can take minutes. Set `0` to download every chain. |
| `CELLD_LTX_PAGED_MIN_MB` | The size, in MiB, of the chain or of the database in it from which a restore pages (default: 512; `0` pages every chain). A smaller one is downloaded whole before the first request runs, which takes about 1 second for each 100 MB with a quarter of a CPU. A restore also pages when the disk has no room for the whole database |
| `CELLD_LTX_PAGED_MEMORY_MB` | It matters only while less than 66 MiB of the file system are free: the memory, in MiB, for pages that requests read from the bucket then, of all paged databases of the node together (default: 16). These pages do not go to the disk, so a request can read a database that is larger than the disk, and the writes keep their room. A scan needs 2 MiB. With more scans at once than fit a page can come several times, and each scan reads what is not on the disk again. The node gives the memory back when the database closes, when there is room, and a second or two after the last such read. `0` turns it off: the pages go to the disk until it is full, and a read then costs a request for almost every page |
| `CELLD_LTX_HYDRATE_MBPS` | The background fill rate of a paged cell, in MiB per second, one cell at a time per node (default: 16; `0` keeps the cell sparse). The fill leaves 64 MiB of the file system free and waits while there is less. Until it has ended, epoch GC (`CELLD_LTX_RETENTION_SECS`) skips the cell |
| `CELLD_BUCKET_COMPLETE_TIMEOUT_SECS` | How long the bucket may take to make one object of an upload in parts (default: 300). A large object can take minutes. All other requests have 15 seconds. When the time is over, `complete()` of R2 fails and says that the object can still come |
| `CELLD_LTX_DURABILITY_TIMEOUT_SECS` | How long a durability proof may stand still, and the budget for the final snapshot of a handoff (default: 10). A large transaction may take longer while it is packed or uploaded, and fails this long after its last new part. A stop and an eviction count from the beginning. A queued write waits at most six budgets. A slow store can need more |
| `CELLD_SQLITE_CACHE_MAX_MB` | A maximum for SQLite's page caches together (default: none; 0 turns the limit off). Each open database has a cache of up to 2 MB. Together they may hold what the rest of the process leaves free below the memory at which the node sheds cells (`CELLD_MAX_RSS_MB`), less a sixteenth of the memory, and 4 MB at least. Above that the databases that were idle the longest give their pages back, before the node sheds a cell. A database that was used in the last second keeps its cache, so the sum can be above the limit |
| `CELLD_HANDLER_BUDGET_S` | How long a handler can take to answer, in seconds (default: 300). JavaScript that runs that long without a pause is ended, also after the answer and without a request, and its Durable Object starts again. See [the lifecycle of a Durable Object](cloudflare-compat.md#lifecycle-of-a-durable-object) |
| `CELLD_SQL_STATEMENT_TIMEOUT_MS` | How long one SQL statement of an application can run, or one step of a Durable Object's cursor. The default is `CELLD_HANDLER_BUDGET_S`, which is also the maximum. The statement fails and its writes are undone. In a transaction of a Durable Object, the object then starts again. A single large sort or `CREATE INDEX` can run past the limit. While a statement runs, the other objects in its isolate wait |
| `CELLD_SQL_LAST_STATEMENT_MS` | When the handlers of a stopping node have had their time: how long one SQL statement of an application can run that begins shortly before that moment or after it, and how long JavaScript that runs without a pause can go on (default: 1000). A statement that has run longer by then ends at once. See [Shut down and roll out a node](#shut-down-and-roll-out-a-node) |
| `CELLD_TOKIO_THREADS` | Host Tokio worker threads that run JavaScript and SQL (default: the CPU count). The node has one more, which runs neither and sleeps until the others have not answered for about 150 ms, so a long statement does not hold up the health check, new connections or the calls of the other nodes. A turn that runs for more than 50 ms also gives its thread back and goes on beside it. The `host_runtime` log event at startup reports `worker_count` |
| `HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY` | The proxy for `fetch()`, outbound WebSockets, and `cloudflare:sockets`, read once per process. The URL can contain `user:password@`. A value that is not a valid proxy URL stops startup; an empty value means no proxy. Requests between nodes also use the proxy, so `NO_PROXY` must cover the hosts in `CELLD_ADVERTISE`. Bucket requests do too, unless `NO_PROXY` covers the storage host. A `NO_PROXY` entry is a name, an IP address, or a CIDR range, without a port. A socket identifies its kind to the proxy in the `X-Celld-Socket` header. See [TCP sockets](cloudflare-compat.md#tcp-sockets) |
| `RUST_LOG` | The runtime log filter |

An L1 compaction merges at most 256 source objects within a 64 MiB buffer.
A larger source object spills to temporary files in the cell's local LTX
directory, so the node needs free disk for the source and the output.

These settings are removed. Remove them from the environment, including an
empty value or the former default, unless the table says otherwise:

| removed setting | current behavior |
| --- | --- |
| `CELLD_OUTPUT_GATE` | celld always waits for the durability proof before it acknowledges a write |
| `CELLD_SHUTDOWN_DRAIN_MS`, `CELLD_DRAIN_TOKEN_WAIT_MS` | Rejected at startup. Use `CELLD_SHUTDOWN_TOTAL_MS` |
| `CELLD_OTEL_SINK` | Set `CELLD_OTEL=1` for the fleet bucket or set `CELLD_OTEL` to the collector base URL for OTLP |
| `CELLD_AI_BINDING`, `CELLD_AI_URL` | The AI adapter is removed. Call the provider from application code and remove the AI binding |
| `CELLD_CLOUD_RESTART_ON_DEPLOY` | A managed deployment adopts the new code in place. Credential rotation can still restart the process |
| `CELLD_STORAGE_PROBE` | A node always checks the storage contract. A violation prevents startup; an ambiguous transport error produces a warning |
| `CELLD_EVICTIONS` | A node runs at most four concurrent evictions |
| `CELLD_LOG_CAPTURE_WORKERS` | A node uses at most eight log capture workers |
| `CELLD_REBALANCE_BATCH_CELLS` | A balancing batch moves at most 32 idle cells |
| `CELLD_PRESENCE_SHADOW` | A managed node sends its serving status and owned-cell count. Use `celld diagnose --read-only` to check leases |
| `CELLD_LOG_BUNDLE` | Fleet durability always bundles uploads |
| `CELLD_QUEUE_PRODUCER_GROUP_MS` | A Queue owner groups producer calls with a 4 ms timer |
| `CELLD_LOG_GROUP_COMMIT_MS` | A node waits 1 ms before a fleet log capture when Queue writes are pending |
| `CELLD_PACED_HANDOFF` | A node always attempts the handoff within `CELLD_SHUTDOWN_TOTAL_MS` |
| `CELLD_WORKER_LOADER` | Declare [`worker_loaders`](services/dynamic-workers.md) in the Wrangler configuration. An empty value is permitted |
| `CELLD_VARS_FILE`, `CELLD_VAR_<NAME>` | Set `vars` in the Wrangler configuration, or use `.dev.vars` for `celld dev` |
