# Ask a node to leave, and let it stay after all

A control plane that puts an application to sleep, or moves it, has to know when the
disk of a node is not needed any more. A stop says that only by its end. `/leave` says
it while the process still runs, and the control plane can take it back:

```sh
curl -X POST -H "Authorization: Bearer $TOKEN" \
  'http://10.0.0.12:8081/leave?nodes=all&within_ms=60000'
```

```json
{"state":"left","until_ms":1798200060000,"hold_ms":60000}
```

The path is on the internal listener, and it exists only with the token file of
[the data paths](data-api.md#open-the-paths).

## What the node does

`POST /leave` answers when the node has done all of this, in the order of a stop:

1. It refuses new requests, and tells the other nodes that it leaves.
2. It waits for the requests and alarms that run. They have 5/8 of the time.
3. It gives its cells away, one node at a time.
4. It waits until the bucket has every row, and says in its record that no other node
   has to be asked for one.
5. It waits until no other node needs the rows on its disk, and takes no more of them.

After `left`, nothing is lost if the machine goes away with its disk. This is true
until `until_ms`, a time of the clock of the node. `hold_ms` is what is left of it, for a
control plane whose clock differs. Begin to remove the node early enough.

| Option | Meaning |
|---|---|
| `nodes=one` | The other nodes stay and take the cells. This is the default |
| `nodes=all` | Every node leaves. Ask each of them at the same time: they do not wait for each other |
| `within_ms` | How long it can take, up to one hour. The default is `CELLD_SHUTDOWN_TOTAL_MS` |

If the time is over first, the node opens its door again and says why. Nothing is lost,
and you can ask again:

```json
{"state":"open","error":"the time is over: 3 cells and 0 requests are still here"}
```

The call goes on when the caller goes away. A second call joins it, and one with
`nodes=all` also counts for the first. After `left`, another `POST` begins the time of
the answer anew.

## Go, or stay

- **Stop the process** with `SIGTERM`, as always. It takes over from where the node
  stands, at any step, and after `left` it takes a moment.
- **Remove the machine** at once. The other nodes notice it when the lease ends.
- **Stay**: `DELETE /leave` opens the door, at any step, and answers `{"state":"open"}`.
  Cells that went to another node stay there, and the others start with their next
  request or alarm.
- **Do nothing**: when the time is over, the node opens again by itself. The setting
  `CELLD_LEAVE_HOLD_S` says how long that is, 60 seconds by default. So a control plane
  that crashes leaves no node closed.

`GET /leave` changes nothing and says where the node stands:

| Answer | Meaning |
|---|---|
| `{"state":"open"}` | It serves. `error` says why the last call did not end with `left` |
| `{"state":"leaving","waits_for":"…"}` | It is on its way |
| `{"state":"left","until_ms":…,"hold_ms":…}` | It can go |
| `409 {"state":"stopping","error":"…"}` | The process was told to stop. `DELETE` is too late, and the door stays closed |

## A node that is silent

A node that does not answer cannot be asked to leave. Ask any other node about its disk,
by the name of the silent one (`CELLD_NODE`):

```sh
curl -H "Authorization: Bearer $TOKEN" 'http://10.0.0.13:8081/leave?node=node-a'
```

If no node lives, ask the bucket. The answer is the same:

```sh
celld node disk node-a --bucket "$CELLD_BUCKET"
```

```json
{"node":"node-a","needed":true,"needed_by":["node-b/5f1c…"],"unreadable":[],"known":true,"lease_ms":0}
```

| Field | Meaning |
|---|---|
| `needed` | `true`: the disk can have acknowledged writes that the bucket lacks. Keep it |
| `needed_by` | The sessions of these writes. One can be of the silent node itself |
| `unreadable` | Nodes whose record cannot be read. Any disk can be needed for them |
| `known` | `false`: no record has this name. The node never had a lease, or the name is wrong |
| `lease_ms` | How long the lease of the node lasts. Until its end a log can begin to need the disk, so ask again after it |

**The disk can go only when `needed` is `false`, `known` is `true` and `lease_ms` is `0`,
all three together.** `needed` alone is not enough: a wrong name gives `false` too.

A living node brings such a log to the bucket by itself, some seconds after the lease of
its owner ends when a request needs it, and otherwise within about 30 seconds more. So ask
again before you give a disk up. If every node that has a copy is gone for good, waiting
brings nothing back.

## What a visitor sees

A request that comes while the door is closed gets `503` with `Retry-After: 1` and
`celld-not-run: 1`. The header says that nothing of the request has run, so a proxy can
send it again, also a `POST`. Only celld sets it: it is removed from the answers of the
application. An answer without the header does not say whether the request ran.

An alarm that comes due while every node has left waits for the next node. Read
[`next_wake_ms`](idle.md#next_wake_ms-when-to-start-again) before you ask, because a
node that has left does not look for alarms.

## Kubernetes

`/.well-known/celld/health` answers `503` while the node leaves and after it has left. A
**readiness** probe should use it: no visitor comes to a closed door. A **liveness** probe
must not: it would restart the pod in the middle.

## Requests to the bucket

`GET /leave` costs nothing. A question about another node costs one `LIST` and one `GET`
for each record. A node does not read again the records of nodes that are over for good,
and the command reads them all. A leave costs what a stop costs: the last rows and one
release for each cell, the drain token with `nodes=one`, and some writes of the node's
lease. While it waits for another node, it reads the lease of that node up to once a
second. After `left` nothing is asked for the sake of the leave: what goes on is what
every node asks by itself, such as the renewal of its lease.
