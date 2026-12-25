# KV, Queues and R2 for a control plane

A control plane can work with the KV namespaces, the queues, and the R2 buckets of an
application without a Worker and without a `celld` process for each call. The requests go
to the [internal listener](security.md#use-the-internal-operator-api) of any node, and they
carry the token of [the data API](data-api.md#open-the-paths). Without
`CELLD_DATA_TOKEN_FILE` the paths do not exist.

| Path | What it names |
|---|---|
| `/data/kv/<id>` | A KV namespace, by its `id` in `kv_namespaces` |
| `/data/queue/<name>` | A queue of a producer or a consumer, or a dead-letter queue |
| `/data/r2/<bucket>` | An R2 bucket, by its `bucket_name` |

A name that no script of the deployment has in its configuration gets 404, and nothing is
created for it.

The commands `celld kv`, `celld queue` and `celld r2` stay for a person at a terminal. The
paths need a running node. For a sleeping application, wake a node, or use `celld r2`, which
goes to the bucket itself. [R2](services/r2.md#keys-and-storage) describes the keys that the
objects have there.

In a path, write a key percent-encoded, also each `/` of a KV key: `a/b` is
`values/a%2Fb`. A `/` of an R2 key can stay.

## Errors

An answer that is no success has a JSON body with `error`, a text for people, `code`, and
[`state`](data-api.md#errors):

```json
{"error":"no key \"a\"","code":"no_such_key","state":"not_run"}
```

| Status | `code` | Meaning |
|---|---|---|
| 400 | `invalid_path`, `invalid_key`, `invalid_number`, `invalid_header`, `invalid_json`, `invalid_cursor` | The request is wrong. `error` says where |
| 400 | `invalid_entry`, `invalid_metadata`, `invalid_expiration` | A KV value cannot be written like this |
| 400 | `invalid_batch`, `invalid_message`, `invalid_delay`, `invalid_lease` | A request to a queue is wrong |
| 400 | `invalid_options`, `invalid_parts`, `no_upload_id`, `no_such_part`, `part_too_small`, `checksum_mismatch`, `condition_not_possible` | A request to R2 is wrong |
| 400 | `broken_body` | The body ended too early |
| 404 | `no_such_namespace`, `no_such_queue`, `no_such_bucket` | The deployment has no such name |
| 408 | `body_stalled` | No byte of the body came for `CELLD_DATA_SERVICES_WAIT_MS` |
| 404 | `no_such_key`, `no_such_object`, `no_such_upload`, `no_such_action` | |
| 409 | `has_consumer` | A Worker consumes the queue, so nobody can pull from it |
| 411 | `length_required` | A part needs a `Content-Length` |
| 412 | `precondition_failed` | `If-Match` or another condition is not met |
| 413 | `value_too_large`, `metadata_too_large`, `too_many_keys`, `message_too_large`, `batch_too_large`, `part_too_large`, `too_large` | |
| 416 | `invalid_range` | The range begins behind the end of the object |
| 500 | `internal` | The call failed or got lost. `state` is `unknown` |
| 501 | `not_supported` | An upload in parts on Azure Blob Storage |
| 502 | `store_failed` | The object store refused or did not answer |
| 503 | `busy` | Other large requests take the memory. Send it again |
| 503 | `stopping`, `no_route`, `owner_unreachable`, `overloaded`, `no_runtime` | The node cannot do it now. Send it again, also to another node |

When a node that stops has no more time for a request, the answer is `stopping` with the
state `unknown`. A read has always the state `not_run`, because it leaves nothing.

A write is durable when its answer arrives, as a write of the application is. A write of KV
or R2 can be sent again after `unknown`: it writes the same once more. A `send`, `pull` or
`redrive` of a queue cannot: look first.

## KV

The limits are the ones of the [binding](services/kv.md#configuration-and-limits). A value
that was written here is in the application at once, because both ask the same cell.

| Request | What it does |
|---|---|
| `GET /data/kv/<id>` | `{"keys":2,"bytes":70,"stored":2}`. `stored` also counts expired keys that are not yet swept |
| `GET …/values/<key>` | The bytes of the value |
| `PUT …/values/<key>` | Writes the body. `?expiration_ttl=` in seconds, or `?expiration=` as a Unix time in seconds |
| `DELETE …/values/<key>` | Deletes the key. It is no error if there is none |
| `GET …/keys` | A page of keys in byte order. `?prefix=`, `?cursor=`, `?limit=` up to 1000 |
| `POST …/get` | Reads up to 100 keys. The body is a JSON array of their names |
| `POST …/put` | Writes up to 10,000 entries |
| `POST …/delete` | Deletes up to 10,000 keys. The body is a JSON array of their names |

Metadata is JSON in the header `celld-metadata`, in ASCII: write another character as
`\u044f`. In an answer the header `celld-expiration` has the Unix time of the end.

```sh
curl -X PUT -H "Authorization: Bearer $TOKEN" -H 'celld-metadata: {"role":"admin"}' \
  --data-binary @value "http://10.0.0.12:8081/data/kv/sessions/values/user%2F1?expiration_ttl=3600"
```

`GET …/keys` answers this. `cursor` is `null` at the end:

```json
{"keys":[{"name":"user/1","expiration":1798194000,"metadata":{"role":"admin"}}],"list_complete":false,"cursor":"757365722f31"}
```

`POST …/get` answers one line for each key, in the order of the request. A line with `error`
is the last one:

```json
{"key":"user/1","value":"aGk=","metadata":{"role":"admin"},"expiration":1798194000}
{"key":"none","value":null}
```

`POST …/put` takes the file of `wrangler kv bulk put`, up to 100 MB: an array of
`{key, value, base64?, metadata?, expiration?, expiration_ttl?}`. One entry per line without
an array works too. The node reads the body as a stream and writes up to 1000 entries or
1 MiB in one transaction. The answer is `{"written":10000}`. The whole list is not one
transaction: an error has `written` beside its `code`, the number of entries from the
beginning that are written for certain, and `state` is `unknown` when that is not 0. An error
of `delete` has `deleted`.

## Queues

| Request | What it does |
|---|---|
| `GET /data/queue/<name>` | `{"backlogCount":3,"backlogBytes":90,"oldestMessageTimestamp":1798194000000,"stored":3,"paused":false}` |
| `GET …/peek?limit=` | Up to 100 messages (default: 10) without taking them |
| `POST …/send` | Sends 1 to 100 messages |
| `POST …/pull` | Takes messages for a time |
| `POST …/ack` | Settles messages that were taken |
| `POST …/purge` | Deletes all messages |
| `POST …/pause`, `…/resume` | Stops and starts the delivery |
| `POST …/redrive?limit=` | Sends dead letters back to the queues they came from (default: 100) |

`peek`, `purge`, `pause`, `resume` and `redrive` answer with the JSON of `celld queue --json`.

```json
{"messages":[{"body":{"id":1}},{"body":"hi","contentType":"text"}],"delaySeconds":5}
```

This is a body of `send`. `contentType` is `json` (the default), `text`, or `bytes` with the
body as base64. A message can have a `delaySeconds` of its own. The default is no delay: the
`delivery_delay` of a producer belongs to its binding. The answer has `sent` and the backlog.

`pull` and `ack` do what a
[pull consumer](https://developers.cloudflare.com/queues/configuration/pull-consumers/) does.
They work for a queue without a Worker consumer, such as a dead-letter queue. The body of
`pull` is `{"batchSize":5,"visibilityTimeoutMs":30000}`, with these defaults, and a batch has
up to 100 messages. A paused queue gives none.

```json
{"messages":[{"id":"019a…","leaseId":"019a….1","bodyBase64":"eyJpZCI6MX0=","contentType":"json","enqueuedAt":1798194000000,"attempts":1}],"backlogCount":1,"backlogBytes":8,"oldestMessageTimestamp":1798194000000}
```

`ack` takes `{"acks":["<leaseId>"],"retries":[{"leaseId":"<leaseId>","delaySeconds":60}]}` and
answers with how many it settled, in `acked` and `retried`. A message that nobody settles
comes again after its time, with one more attempt. An answer of `pull` or `peek` ends after
about 1 MiB of messages, also below its limit, so ask again until it is empty. An `ack` counts also after that time, as
long as no other caller has the message. celld does not limit the attempts of a queue without
a consumer.

## R2

The node that is asked reads and writes the fleet bucket itself. An object is the same as one
of the [binding](services/r2.md).

| Request | What it does |
|---|---|
| `GET …/objects/<key>` | The body. `Range: bytes=` takes one range, and `If-Range` with an etag keeps to one version |
| `HEAD …/objects/<key>` | The headers without the body |
| `PUT …/objects/<key>` | Writes the body, of any size, and answers with the record |
| `DELETE …/objects/<key>` | Deletes the object. It is no error if there is none |
| `GET …/objects` | A page of objects. `?prefix=`, `?delimiter=`, `?cursor=`, `?start_after=`, `?limit=` up to 1000. With `include=1` each record is complete, for one `HEAD` each |
| `POST …/delete` | Deletes up to 1000 objects. The body is a JSON array of their keys |

`Content-Type`, `Content-Language`, `Content-Disposition`, `Content-Encoding`,
`Cache-Control` and `Expires` are the `httpMetadata` of the object, in both directions. The
rest of a write is JSON in the header `celld-r2-options`, in ASCII:

```json
{"custom":{"owner":"a"},"storageClass":"Standard","verify":{"sha256":"9f86…"}}
```

`GET` and `HEAD` have the whole record in the header `celld-r2-object`. `PUT` and the list have
the same record in the body:

```json
{"key":"a.txt","size":12,"etag":"\"6f5…\"","version":"\"6f5…\"","uploaded":1798194000000,"http":{"contentType":"text/plain"},"custom":{"owner":"a"},"checksums":{"md5":"6f5…"},"storageClass":"Standard"}
```

`If-Match`, `If-None-Match`, `If-Modified-Since` and `If-Unmodified-Since` work for `GET` and
`PUT`. A `PUT` above 8 MiB takes no condition, because the object store takes none for an
upload in parts, and neither does `uploads`. That one takes no `verify` either.

An upload in parts lives in the object store, so each request can go to another node:

| Request | Answer |
|---|---|
| `POST …/uploads/<key>`, with the headers of a `PUT` | `{"key":"a","uploadId":"…"}` |
| `PUT …/uploads/<key>?upload_id=&part=1` | `{"partNumber":1,"etag":"…"}` |
| `POST …/uploads/<key>?upload_id=`, with the list of these answers | The record of the object. It can be repeated |
| `DELETE …/uploads/<key>?upload_id=` | `{"aborted":true}` |

## Memory

A body passes through as a stream. This is what one request holds at most on the node that is
asked:

| Request | Memory |
|---|---|
| `GET` of an R2 object | The buffers of two connections, below 1 MiB. A slow client slows the store down |
| `PUT` of an R2 object | 16 MiB |
| A part of an upload | The size of the part |
| A KV value above 1 MiB | Three times its size, together with the cell that has it |
| `POST …/put` of KV | About 2 MiB. While an entry is above 2 MiB: as for one value |
| Anything else | Its body or its answer: up to 8 MiB |

A write to R2, a part, and a large value share `CELLD_DATA_SERVICES_MEMORY_MB` (default: 64), and a request below 1 MiB
does not count. A request that finds no room waits for `CELLD_DATA_SERVICES_WAIT_MS` (default:
30000), and then gets 503 `busy`. A body that pauses for as long ends, so that a caller that
hangs does not keep its room. A part cannot be larger than the whole room.

## Requests to the bucket

| Request | Cost |
|---|---|
| KV, Queues | What the same call of the application costs. Reading a KV value up to 1 MiB costs nothing while the cell is open |
| `POST …/put` of KV | One transaction for 1000 entries or 1 MiB, and one `PUT` for each value above 1 MiB |
| `GET` of an R2 object | One `GET`, and one more for each 15 seconds that the client reads |
| `PUT` of an R2 object | One `PUT` up to 8 MiB, and above that one for each 8 MiB and two more. A condition adds a `HEAD` |
| `DELETE`, `HEAD`, a page of a list | One |
| Completing an upload | One, and a `HEAD` |
