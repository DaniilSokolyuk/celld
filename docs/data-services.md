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

The paths also work on [a node whose application does not load](data-api.md#when-the-application-does-not-load).
A message in a queue waits there until the consumer runs again, and nobody can pull it in
its place.

Paths and fields have the names of
[Cloudflare's REST API](https://developers.cloudflare.com/api/). A body is what stands there
in `result`: `success`, `errors` and `messages` around it are the matter of the control plane.
[Where it differs](cloudflare-compat.md#data-services-for-a-control-plane) is written down.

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
| 400 | `invalid_entry`, `invalid_metadata`, `invalid_expiration`, `invalid_type` | A request to KV is wrong |
| 400 | `invalid_batch`, `invalid_message`, `invalid_delay`, `invalid_lease`, `not_confirmed` | A request to a queue is wrong |
| 400 | `invalid_options`, `invalid_parts`, `no_upload_id`, `no_such_part`, `part_too_small`, `checksum_mismatch`, `condition_not_possible`, `metadata_too_large` | A request to R2 is wrong |
| 400 | `broken_body` | The body ended too early |
| 404 | `no_such_namespace`, `no_such_queue`, `no_such_bucket` | The deployment has no such name |
| 408 | `body_stalled` | No byte of the body came for `CELLD_DATA_SERVICES_WAIT_MS` |
| 404 | `no_such_key`, `no_such_object`, `no_such_upload`, `no_such_action` | |
| 409 | `has_consumer` | A Worker consumes the queue, so nobody can pull from it |
| 411 | `length_required` | A part needs a `Content-Length` |
| 412 | `precondition_failed` | `If-Match` or another condition is not met |
| 413 | `value_too_large`, `metadata_too_large`, `too_many_keys`, `message_too_large`, `batch_too_large`, `part_too_large`, `too_large` | |
| 415 | `form_not_supported` | A KV value came as `multipart/form-data` |
| 416 | `invalid_range` | The range begins behind the end of the object |
| 500 | `internal` | The call failed or got lost. `state` is `unknown` |
| 501 | `not_supported` | An upload in parts on Azure Blob Storage |
| 502 | `store_failed` | The object store refused or did not answer |
| 503 | `busy` | Other large requests take the memory. Send it again |
| 503 | `stopping`, `no_route`, `owner_unreachable`, `overloaded`, `no_runtime` | The node cannot do it now. Send it again, also to another node |

When a node that stops has no more time for a request, the answer is `stopping` with the
state `unknown`. A read has always the state `not_run`, because it leaves nothing.

A write is durable when its answer arrives, as a write of the application is. A write of KV
or R2 can be sent again after `unknown`: it writes the same once more. To send messages, to
pull them, or to redrive a queue again can double them or hide them for a while: look first.

## KV

The limits are the ones of the [binding](services/kv.md#configuration-and-limits). A value
that was written here is in the application at once, because both ask the same cell.

| Request | What it does |
|---|---|
| `GET /data/kv/<id>` | `{"keys":2,"bytes":70,"stored":2}`. `stored` also counts expired keys that are not yet swept |
| `GET …/values/<key>` | The bytes of the value |
| `GET …/metadata/<key>` | Its metadata as JSON, or `null` |
| `PUT …/values/<key>` | Writes the body. `?expiration_ttl=` in seconds, or `?expiration=` as a Unix time in seconds |
| `DELETE …/values/<key>` | Deletes the key. It is no error if there is none |
| `GET …/keys` | A page of keys in byte order. `?prefix=`, `?cursor=`, `?limit=` up to 1000 |
| `POST …/bulk/get` | Reads up to 100 keys |
| `PUT …/bulk` | Writes up to 10,000 entries |
| `POST …/bulk/delete` | Deletes up to 10,000 keys. The body is a JSON array of their names |

Metadata is JSON in the header `celld-metadata`, in ASCII: write another character as
`\u044f`. `GET` answers with the same header, and with `expiration`, the Unix time of the end.

```sh
curl -X PUT -H "Authorization: Bearer $TOKEN" -H 'celld-metadata: {"role":"admin"}' \
  --data-binary @value "http://10.0.0.12:8081/data/kv/sessions/values/user%2F1?expiration_ttl=3600"
```

`GET …/keys` answers this. There is no `cursor` at the end:

```json
{"keys":[{"name":"user/1","expiration":1798194000,"metadata":{"role":"admin"}}],"list_complete":false,"cursor":"757365722f31"}
```

`POST …/bulk/get` takes `{"keys":["user/1","none"],"type":"text","withMetadata":true}`. A key
that does not exist is `null`, and without `withMetadata` a value stands there alone. With
`"type":"base64"` a value comes as base64, for bytes that are no text:

```json
{"values":{"user/1":{"value":"hi","metadata":{"role":"admin"},"expiration":1798194000},"none":null}}
```

The answer is a stream. When a later key fails, it breaks off, and what came is no whole JSON.

`PUT …/bulk` takes the file of `wrangler kv bulk put`, up to 100 MB: an array of
`{key, value, base64?, metadata?, expiration?, expiration_ttl?}`. One entry per line without
an array works too. The node reads the body as a stream and writes up to 1000 entries or
1 MiB in one transaction. `bulk` and `bulk/delete` answer
`{"successful_key_count":10000,"unsuccessful_keys":[]}`. The whole list is not one
transaction: an error has `successful_key_count` beside its `code`, the number of entries from
the beginning that are done for certain, and `state` is `unknown` when that is not 0. Send the
same list again then.

## Queues

| Request | What it does |
|---|---|
| `GET /data/queue/<name>` | `{"queue_name":"jobs","settings":{"delivery_paused":false}}` |
| `PATCH /data/queue/<name>` | Takes `{"settings":{"delivery_paused":true}}`, and stops or starts the delivery |
| `GET …/metrics` | `{"backlog_count":3,"backlog_bytes":90,"oldest_message_timestamp_ms":1798194000000}`. The time of an empty queue is 0 |
| `POST …/messages` | Sends one message: `{"body":{"id":1}}` |
| `POST …/messages/batch` | Sends 1 to 100 messages |
| `POST …/messages/peek` | `{"batch_size":10}` messages, up to 100, without taking them |
| `POST …/messages/pull` | Takes messages for a time |
| `POST …/messages/ack` | Settles messages that were taken |
| `POST …/purge` | Deletes all messages. Takes `{"delete_messages_permanently":true}` |
| `POST …/redrive?limit=` | Sends dead letters back to the queues they came from (default: 100) |

```json
{"messages":[{"body":{"id":1}},{"body":"hi","content_type":"text"}],"delay_seconds":5}
```

This is a body of `messages/batch`. `content_type` is `json` (the default), `text`, or `bytes`
with the body as base64. A message can have a `delay_seconds` of its own. The default is no
delay: the `delivery_delay` of a producer belongs to its binding. The answer has the backlog in
`metadata.metrics`.

`pull` and `ack` do what a
[pull consumer](https://developers.cloudflare.com/queues/configuration/pull-consumers/) does.
They work for a queue without a Worker consumer, such as a dead-letter queue. The body of
`pull` is `{"batch_size":5,"visibility_timeout_ms":30000}`, with these defaults, and a batch has
up to 100 messages. A paused queue gives none. The body of a `text` message is that text, and
any other one is base64:

```json
{"message_backlog_count":1,"messages":[{"id":"019a…","lease_id":"019a….1","body":"eyJpZCI6MX0=","attempts":1,"timestamp_ms":1798194000000,"metadata":{"CF-Content-Type":"json"}}],"metadata":{"metrics":{"backlog_count":1,"backlog_bytes":8,"oldest_message_timestamp_ms":1798194000000}}}
```

`ack` takes
`{"acks":[{"lease_id":"…"}],"retries":[{"lease_id":"…","delay_seconds":60}]}` and answers
`{"ackCount":1,"retryCount":1,"warnings":{}}`. A message that nobody settles comes again after
its time, with one more attempt. An `ack` counts also after that time, as long as no other
caller has the message. Else its lease is in `warnings`. celld does not limit the attempts of a
queue without a consumer.

An answer of `pull` or `peek` ends after about 1 MiB of messages, also below its limit, so ask
again until it is empty. `peek` says in `state` why a message waits: `visible`, `delayed`,
`leased`, `moving` or `purging`, and it has `visible_at_ms` and `dead_letter_source`.

## R2

The node that is asked reads and writes the fleet bucket itself. An object is the same as one
of the [binding](services/r2.md).

| Request | What it does |
|---|---|
| `GET …/objects/<key>` | The body. `Range: bytes=` takes one range, and `If-Range` with an etag keeps to one version |
| `HEAD …/objects/<key>` | The headers without the body |
| `PUT …/objects/<key>` | Writes the body, of any size, and answers with the record |
| `DELETE …/objects/<key>` | Deletes the object, and answers `{"key":"a"}`. It is no error if there is none |
| `GET …/objects` | A page of objects. `?prefix=`, `?delimiter=`, `?cursor=`, `?start_after=`, `?per_page=` up to 1000. With `include=1` each record is complete, for one `HEAD` each |
| `POST …/delete` | Deletes up to 1000 objects. The body is a JSON array of their keys, and the answer `{"deleted":3}` |

`Content-Type`, `Content-Language`, `Content-Disposition`, `Content-Encoding`,
`Cache-Control` and `Expires` are the `httpMetadata` of the object, in both directions. `cf-r2-storage-class`
is `Standard` or `InfrequentAccess`. The rest of a write is JSON in the header
`celld-r2-options`, in ASCII:

```json
{"custom_metadata":{"owner":"a"},"checksums":{"sha256":"9f86…"}}
```

The names and values of `custom_metadata` have at most 8,192 bytes together, as on R2, and an
object store can take less: Amazon S3 has a limit of 2 KB. More is `metadata_too_large`.

`GET` and `HEAD` have the whole record in the header `celld-r2-object`. `PUT` and the list have
the same record in the body:

```json
{"key":"a.txt","size":12,"etag":"6f5…","version":"6f5…","last_modified":"2026-12-25T10:20:00.000Z","http_metadata":{"contentType":"text/plain"},"custom_metadata":{"owner":"a"},"checksums":{"md5":"6f5…"},"storage_class":"Standard"}
```

In a header the etag has quotes. The answer to a write has the time in `uploaded` too. A list is
`{"objects":[…],"delimited":["a/"],"is_truncated":true,"cursor":"…"}`, without a `cursor` at the
end.

`If-Match`, `If-None-Match`, `If-Modified-Since` and `If-Unmodified-Since` work for `GET` and
`PUT`. A `PUT` above 8 MiB takes no condition, because the object store takes none for an
upload in parts, and neither does `uploads`. That one takes no `checksums` either.

An upload in parts lives in the object store, so each request can go to another node:

| Request | Answer |
|---|---|
| `POST …/uploads/<key>`, with the headers of a `PUT` | `{"key":"a","uploadId":"…"}` |
| `PUT …/uploads/<key>?uploadId=&partNumber=1` | `{"partNumber":1,"etag":"…"}` |
| `POST …/uploads/<key>?uploadId=`, with the list of these answers | The record of the object. It can be repeated |
| `DELETE …/uploads/<key>?uploadId=` | `{"aborted":true}` |

## Memory

A body passes through as a stream. This is what one request holds at most on the node that is
asked:

| Request | Memory |
|---|---|
| `GET` of an R2 object | The buffers of two connections, below 1 MiB. A slow client slows the store down |
| `PUT` of an R2 object | 16 MiB |
| A part of an upload | The size of the part |
| A KV value above 1 MiB | Three times its size, together with the cell that has it. In `bulk/get` one value at a time |
| `PUT …/bulk` of KV | About 2 MiB. While an entry is above 2 MiB: as for one value |
| Anything else | Its body or its answer: up to 8 MiB |

A write to R2, a part, and a large value share `CELLD_DATA_SERVICES_MEMORY_MB` (default: 64), and a request below 1 MiB
does not count. A request that finds no room waits for `CELLD_DATA_SERVICES_WAIT_MS` (default:
30000), and then gets 503 `busy`. A body that pauses for as long ends, so that a caller that
hangs does not keep its room. A part cannot be larger than the whole room.

## Requests to the bucket

| Request | Cost |
|---|---|
| KV, Queues | What the same call of the application costs. Reading a KV value up to 1 MiB costs nothing while the cell is open |
| `PUT …/bulk` of KV | One transaction for 1000 entries or 1 MiB, and one `PUT` for each value above 1 MiB |
| `GET` of an R2 object | One `GET`, and one more for each 15 seconds that the client reads |
| `PUT` of an R2 object | One `PUT` up to 8 MiB, and above that one for each 8 MiB and two more. A condition adds a `HEAD` |
| `DELETE`, `HEAD`, a page of a list | One |
| Completing an upload | One, and a `HEAD` |
