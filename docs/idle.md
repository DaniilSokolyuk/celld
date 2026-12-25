# Ask a node whether it works

A control plane that puts an application to sleep, and wakes it, asks each node:

```sh
curl -H "Authorization: Bearer $TOKEN" http://10.0.0.12:8081/idle
```

The path is on the internal listener, and it exists only with the token file of
[the data paths](data-api.md#open-the-paths).

```json
{"work":{"requests":0,"sockets":0,"timers":0,"since_ms":null},"next_wake_ms":1798200000000}
```

The question changes nothing for the application: every cell stays in memory. It can
come every few seconds. The answer is a hint about this moment, and a request can come
right after it. It does not say that the disk of the node can go.

## `work`: is the application busy

| Field | What it counts |
|---|---|
| `requests` | Events that run now: requests, alarms, crons, batches of a queue, steps of a Workflow, and what `waitUntil` or an object still does after its answer. Also the calls of a control plane to [KV, Queues and R2](data-services.md), and [exports, imports, SQL and restores](data-api.md) |
| `sockets` | WebSockets of Durable Objects that cannot hibernate, also those that the object opened itself. A hibernated one is no work |
| `timers` | Timers that wait, such as `setInterval` in an object |
| `since_ms` | Since when there has been work without a pause, or `null`. The node looks once a second, so it does not see a shorter pause |

One thing can count twice: a request that waits for a timer is a request and a timer.
An export, an import, SQL and a restore count on the node that was asked until the answer
has gone out, and on the node that does the work until it has ended. An import goes on when
its caller has gone away after the end of the file, and so do a restore and SQL that writes.
The question how a restore goes counts too, because it can write how one ended. A look at a
cell or at the state of an import is no work.
How long to wait for work is a decision of the control plane.

## `next_wake_ms`: when to start again

The time of the next alarm or cron of the whole application, in milliseconds since 1970,
or `null` if there is none. It is rounded down to the minute.

- The field is there only when this node has no work, because a node that works is not
  stopped.
- An alarm that this node has set counts at once, and one of another node after up to 30
  seconds. So ask every node, and take the earliest time.
- It can be too early, for example after an alarm was deleted, because its entry goes a
  little later. It is never too late.
- If the bucket does not answer, there is `next_wake_error` with the reason instead.
  This is not `null`: do not stop the application for good.

Without a running node, read the same from the bucket. The entries have the names

```text
wake/entries/<YYYY-MM-DDTHH:MM>/<cell>/<epoch>-<sequence>
```

under the prefix of the application, in UTC, and they sort by time. List `wake/entries/`
with the delimiter `/`. The first minute is the answer. This form of the names stays as
it is, and a control plane can rely on it.

## Requests to the bucket

`work` costs nothing. `next_wake_ms` costs one `LIST` at most every 30 seconds for each
node, and one more after this node has set an alarm. A node with work makes none.
