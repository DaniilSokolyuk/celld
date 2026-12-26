# Limitations

celld v0.6.3 is a beta release with these operational limits. See
[Cloudflare compatibility](cloudflare-compat.md) for the supported services,
APIs, and Wrangler configuration.

## Fleets

- A fleet runs one application. celld has no account service, multi-tenant
  scheduler, or managed ingress.
- A fleet stores its durable state in an S3-compatible bucket, a Google Cloud
  Storage bucket, or an Azure Blob Storage container. Only `celld dev` can use
  the local SQLite object store.
- Ownership balancing counts cells by node weight, not by CPU or memory use.
  It moves only hibernated cells, so a fleet without idle eviction balances
  only the cells that hibernate on their own.

## Networking and security

- celld does not terminate TLS. Terminate public TLS at an ingress proxy, and
  put the internal listener on a private network or an encrypted overlay.
- Peer traffic is plaintext HTTP. The fleet HMAC authenticates tunnel
  establishment and control requests but does not encrypt data, so the network
  must provide confidentiality.
- The fleet bucket controls the fleet. Give its credentials access to one fleet
  only. See [Security](security.md).

## Object storage credentials

- The credential methods differ by provider. See
  [Configure object storage](README.md#configure-object-storage).
- On Azure an R2 multipart upload stays on the node that opened it, and ends with that
  node. On S3 and Google Cloud Storage any node can go on with it. See
  [R2](services/r2.md#multipart-uploads).
- Azure identity works only in the public Azure cloud. A managed identity from
  Azure App Service or Azure Container Apps does not work. Use a workload
  identity or a storage account key there.

## WebSockets

- An outbound Durable Object WebSocket keeps its cell resident. It closes when
  the cell moves to another node, so the application must store the
  connection intent and reconnect.
- A node limits the resident cells and outbound WebSockets.

## Large values share the memory

A large value is several times in the memory of a node while it goes through: in the host, in
the isolate of the Worker, in the one of the object. A node of 256 MiB passes every size
that Cloudflare documents, many times in a row. When more come at once than fit, the others
wait, first come first served, and for at most `CELLD_MEMORY_WAIT_MS`. A large one is not
passed by small ones.

| What | Who waits, and for what | In 256 MiB |
| --- | --- | --- |
| A public request with a body below 1 MiB | The request, before the node reads the body. It keeps its place until its client has sent all | 25 MB |
| The same body when it has come | The request, before the Worker runs | 4 MB |
| A larger body, or one without a length | The Worker, when it collects the body: `arrayBuffer()`, `text()` and the others. It has to wait when an eighth of the body is there, or 4 MB of one without a length. As a stream it waits for nothing | 102 MB. A body counts twice until it is there, and then once until the answer |
| A value from 1 MiB on for KV, D1 or a queue | The call | 51 MB, and a value counts twice |
| `/data/` for [KV and R2](data-services.md#memory) | The request | `CELLD_DATA_SERVICES_MEMORY_MB` |
| WebSocket messages | Nobody. The node [closes a socket](cloudflare-compat.md#websockets) that holds too much | 51 MB |

A body of at most 4 KiB never waits. Calls between objects and Workers never wait either,
because the caller can have room already: two that wait for each other would never end. A
Worker that holds a large body and sends another one to its own public address can wait for
itself: that request gets the 503.

**One application can still end a node of 256 MiB.** Cloudflare ends an isolate that has more
than 128 MB of heap and buffers together. celld ends it when the heap alone has twice
`CELLD_V8_HEAP_LIMIT_MB`, and buffers have no limit. In a small container the kernel ends the
node before that, and all objects on it start again. Each of these is enough: a loop that
keeps objects, 12 requests at once that each hold a buffer of 25 MiB, or a Worker that keeps
many large results. An application that stays within 128 MB for all that it holds at once
does not come there. Give the node more memory if it does not.

Buffers that nobody uses any more wait for a collection of V8. See `CELLD_BUFFER_GARBAGE_MB`.

## Platforms

- The installer supplies binaries for Linux x86-64, Linux ARM64, and Apple
  Silicon. Windows is not supported.
