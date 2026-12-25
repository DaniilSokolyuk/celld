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

## Workflows

`/data/workflows/<script>/<workflow>/runs` has the runs of a Workflow. `<script>` is the
name of the Worker, and `<workflow>` the `name` in its `workflows`. These requests go
through JavaScript of celld in the objects of the runs, not through code of the application.

| Request | Answer |
|---|---|
| `GET …/runs` | a page of the list, newest first |
| `GET …/runs/<id>` | the status, the times, and `output` or `error` |
| `GET …/runs/<id>/steps` | the steps in the order in which they began |
| `POST …/runs` with `[{"id":"a","params":{}}]` | creates 1 to 100 runs. `id` and `params` can be absent |
| `POST …/runs/<id>/pause`, `resume`, `terminate` | |
| `POST …/runs/<id>/restart`, with `{"from":{"name":"load","count":1,"type":"do"}}` or no body | starts again, or from this step on |
| `POST …/runs/<id>/event` with `{"type":"paid","payload":{}}` | sends an event |
| `DELETE …/runs/<id>`, `POST …/runs/delete` with `{"ids":["a"]}` | removes 1 to 100 runs, also from the list |

```json
{"runs":[{"id":"a","status":"waiting","created_ms":1798200000000,"modified_ms":1798200000420}],"cursor":"1798200000000.a","complete_since_ms":1798100000000}
{"id":"a","status":"complete","created_ms":1798200000000,"ended_ms":1798200009000,"output":{"n":1}}
{"steps":[{"ordinal":1,"name":"load","count":1,"type":"do","status":"completed","attempts":2,"started_ms":1798200000100,"ended_ms":1798200000900,"output":{"n":1}}],"cursor":null,"complete":true}
{"runs":[{"id":"a","created":true},{"id":"b","created":false,"code":"exists"}]}
{"id":"a","status":"paused","created_ms":1798200000000}
{"deleted":["a"],"errors":[{"id":"b","code":"no_such_run","error":"there is no such run","state":"not_run"}]}
```

A page of the list takes `limit` (100, at most 1000), `cursor` from the page before,
`status`, and `from` and `to`, the time of creation in milliseconds. A page of steps takes
`limit` and `cursor`, and ends before 4 MiB of JSON, but has one step at least. `complete` is false for a run
that an older celld began, whose first steps have no order and are left out. `status` of a step is
`running`, `retrying`, `completed`, `failed`, `sleeping` or `waiting`; `next_ms` is when a
retry, a sleep or a wait ends. The error of the last attempt stays on a step that tries again.

A result comes as JSON. A `Date` is text, a `Map` is `{}`, a `BigInt` is text, and bytes are
`{"type":"Uint8Array","base64":"AQL/"}`. Half of a surrogate pair becomes U+FFFD. A result that
contains itself, or whose JSON is over 8 MiB, is `null`, and `output_omitted` says why. The
message of an error has at most 65,536 characters here.

An error has a `code` besides `error` and `state`:

| `code` | HTTP status | Meaning |
|---|---|---|
| `no_such_workflow`, `no_such_run` | 404 | |
| `wrong_state` | 409 | the run has a status that does not permit this. It is in `status` |
| `exists` | 200, in the run | the id is taken |
| `invalid` | 400, 413 | |
| `stopping` | 503 | the node stops. `state` says whether the request can have run |
| `no_answer` | 502 | `state` says whether it can have run |

The list:

- Every run is in it, whoever created it, for as long as its
  [retention](services/workflows.md) lasts. A run comes into the list when it has run for
  half a second, or when it sleeps or ends, if that is before. `GET …/runs/<id>` knows it at
  once.
- `complete_since_ms` is when the list began. A run of an older celld comes into the list when
  it wakes, or if it is paused or has ended, when somebody reads it with `GET …/runs/<id>`.
- A page has the statuses of its moment. With `status`, a run that changes between two pages
  can come twice or be missing.
- `pause`, `resume`, `terminate`, `restart` and a delete are in the list only after they are
  proven durable. An answer with the state `unknown` can still take effect, and then the list
  follows within two minutes.
- A run does not wait for the list for longer than a second, and does not fail because of
  it. If the list does not answer, the run goes on, and its row comes one to two minutes
  later, without another run of its code.
- Rows of runs whose retention has ended are hidden, and leave with later writes.
- After a sleep a run is `waiting` in the list until it has run for half a second, so that a
  short wake costs no write. `GET …/runs/<id>` has the exact status.

Each row is one write in the object of the list, one for a run that ends within half a
second, and usually three for one that sleeps. What a person does to a run costs one row and
one more write of the run. With a follower none of this costs a `PUT` of its own. A node alone
pays a `PUT` for a write, though writes that come together share one, and the run waits for
its rows, for at most a second each.

A Workflow that the deployment does not have any more is `no_such_workflow`. Its runs still
leave when their retention ends. To see or delete them before, deploy it again.

## Requests to the bucket

A request costs one `GET` to see that the cell exists, and nothing if the node that is
asked has it open. A cell that no node has open costs its activation as well. The
answer waits until every write that it shows is durable, as an answer of the application
does.
