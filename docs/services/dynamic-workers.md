# Dynamic Workers

A Dynamic Worker is Worker code that a running Worker supplies at runtime and
loads through a Worker Loader binding, such as code that a customer uploads or
that a model writes. celld compiles the code into a separate V8 isolate on the
node of the loader. Cloudflare runs this feature in an
[open beta](https://developers.cloudflare.com/changelog/post/2026-03-24-dynamic-workers-open-beta/),
so the API can change. Read the
[Cloudflare Dynamic Workers documentation](https://developers.cloudflare.com/dynamic-workers/)
and the
[API reference](https://developers.cloudflare.com/dynamic-workers/api-reference/)
for the standard API.

## Example

The [Dynamic Workers example](../../examples/dynamic-worker-tails) loads a
Worker and sends its invocation records to a Tail Worker.

<!-- celld-example: dynamic-worker-tails -->

## API

- `env.LOADER.get(id, getCode)` loads a Worker under a string id, and
  `env.LOADER.load(code)` loads an anonymous Worker.
- `getCode` returns a `WorkerCode` object: `mainModule`, `modules`,
  `compatibilityDate`, `compatibilityFlags`, `env`, `globalOutbound`, `limits`,
  and `tails`.
- `stub.getEntrypoint(name, options)` returns a Fetcher for the default export
  or for a named `WorkerEntrypoint`.
- `stub.getDurableObjectClass(name, options)` returns a Durable Object class,
  for example for a [facet](durable-object-facets.md).
- `stub.dispose()` releases the loaded Worker.

## Loading a Worker

A `worker_loaders` entry accepts only the `binding` name, as in Wrangler.
celld stops the deployment when the entry sets `tails` or `limits`; set them in
the `WorkerCode` object, or set `limits` in a `getEntrypoint()` call.

celld calls the `getCode` callback of `env.LOADER.get(id, getCode)` only when
it must compile, so a throw in `getCode` surfaces at the first use of the
Worker, not at `get()`.

- A `modules` value can be a module object such as `{ wasm: bytes }`; the
  [WebAssembly page](../wasm.md#dynamic-workers) shows that form. celld refuses
  bare bytes, as workerd does.
- A relative import resolves from the name of the importing module, so
  `dir/a.js` can import `./b.js` when the map contains `dir/b.js`.
- `compatibilityDate` is required, as in workerd.
- The module sources can total 64 MiB by default, as in workerd. An operator
  can set `CELLD_MAX_DYNAMIC_WORKER_CODE_BYTES` on each node to a larger byte
  count. Loaded code cannot raise it, and the heap, execution, and admission
  limits still apply.
- When both `WorkerCode.limits` and `getEntrypoint()` set a limit, celld uses
  the lower value.

## The isolation boundary

The loaded isolate has its own context and heap, but it runs in the process of
the loader. It is not a second process or a virtual machine, so the boundary
scopes what the code can address and makes no claim about V8 escape safety.
For a kernel boundary, run the code in a container under a named runtime; read
[the isolation boundary](containers.md#the-isolation-boundary) on the
Containers page.

The loaded Worker gets no binding and no `vars` entry of the deployment, and no
Worker Loader binding, so it cannot load another Worker. It reaches only the
`env` of its `WorkerCode`. A capability call is an RPC into the isolate of the
loader. celld passes host operations to its internal scripts as function
parameters, never as globals, so `globalThis` exposes none.

When `WorkerCode` omits `globalOutbound`, the loaded Worker inherits the egress
policy of the loader. A `null` value makes `fetch()` and `connect()` throw. A
Fetcher brokers each `fetch()` through the loader. A `connect()` or a WebSocket
through a Fetcher throws, because the celld service protocol carries no
bidirectional tunnel.

## Lifetime and caching

`get(id, getCode)` memoizes the compiled Worker by id inside one loader binding
of one host isolate, so module scope survives between calls there. Each
isolate, each node, and each `worker_loaders` entry has its own map, and pays
the compile again. Cloudflare describes this reuse as possible, not
guaranteed. `load(code)` compiles on each call.

A stub, an entrypoint, a Durable Object class, or a running facet keeps its
loaded Worker alive. The id map holds a weak reference, so after the last
reference disappears the garbage collector can release the Worker, at no
guaranteed time, and a later `get()` runs `getCode` again.

The `dispose()` method of a stub releases its loaded Worker and removes the id
from the map. The other stubs for that load cannot start new calls, and an
in-flight call finishes.

celld drops every loaded Worker when its host isolate retires, after in-flight
calls finish. A loaded Worker never outlives its loader, and a redeploy
compiles the code again.

## The places of a node

A node holds at most `CELLD_MAX_LOADED_WORKERS` loaded Workers (default: 256). All
loaders and scripts share them, and one version of a script can have all but one.
`loaded_workers` in `GET /state` says how many there are.

A load without a free place unloads the Worker that was not called for the longest
time and has no work. The next call to that Worker loads it again, also through a stub
that the application kept, from `get()` or from `load()`. Its module scope starts anew.
workerd [permits the same](https://github.com/cloudflare/workerd/blob/main/src/workerd/api/worker-loader.c%2B%2B):
an isolate can go while a stub exists, if no request runs on it.

- Work is a call that runs, `waitUntil()`, an answer that is still read, and an open
  WebSocket. In a facet it is also a timer or a `fetch()` that goes on after the answer. When every Worker has work, a load throws
  `worker loader: too many loaded workers`, and the others go on.
- A facet without work closes with its Worker. Its next call opens it again, with its
  database and without what it had in memory.
- The node keeps the code of unloaded Workers in up to 1/16 of its memory, at most
  128 MiB. Above that it forgets the one that was not called for the longest time. `get()`
  then calls `getCode` again, and a call through an older stub throws an error that says so.
  An application that calls `get()` before each use does not see it. A facet starts again
  from its callback then. The Worker that was called last keeps its code in any case.
- A node that is [over its memory limit](../README.md) unloads the Workers without work
  first, a few each second, before it evicts objects. A load meanwhile takes the place of an
  idle one, also below the limit.

## Differences from Cloudflare

- The number of loaded Workers has [a limit for each node](#the-places-of-a-node), and a
  stub can lose the code of its Worker, as that section says. Cloudflare limits
  [the Dynamic Workers with a request in progress](https://developers.cloudflare.com/dynamic-workers/platform/limits/)
  for each request and each Durable Object instead. celld does not have those limits.
- `getEntrypoint()` supports `props` and `limits` options, while
  `getDurableObjectClass()` supports only `props`. A structured-clone encoded
  `props` value can be at most 1 MiB.
- A `globalOutbound` Fetcher cannot use `connect()` or a WebSocket.
- A `WorkerCode.tails` array accepts Service Binding Fetchers. Each Fetcher
  receives one event after a Dynamic Worker fetch invocation finishes.
- The event contains the request metadata, the response status, the console
  logs, the uncaught exception, and the invocation outcome.
- celld records at most 256 KiB of serialized console log records for each
  invocation. It stops recording when the next complete record exceeds this
  limit.
- Tail delivery starts after the response is available. A Tail Worker failure
  does not change the response, and celld writes the failure to the console.
- celld enforces `cpuMs` and `subRequests` in `WorkerCode.limits` and in a
  `getEntrypoint()` call. It rejects `allowExperimental`.
- `WorkerCode.env` accepts structured-clone values and Service Binding
  capabilities. The encoded values and the capability props can total 1 MiB.
- A loaded Worker entrypoint cannot transfer to another Worker. Awaitable and
  pipelined properties are also unavailable.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page
lists the runtime APIs and the unsupported services.
