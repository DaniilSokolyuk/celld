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
asked has it open. A cell that no node has open costs its activation as well. The
answer waits until every write that it shows is durable, as an answer of the application
does.
