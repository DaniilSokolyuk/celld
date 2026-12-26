# Lost data, and databases that do not open

celld writes a case for each cell that has lost confirmed writes or can have lost
some, and for each cell that does not open. The cases are in the bucket, so they outlive
the node that saw them, and you can read them while no node runs. An alert needs only
the open cases.

A normal stop, a rollout, a node that sleeps, and a cell that moves make no case.

## Read the cases

`GET /losses` on the [internal listener](security.md#use-the-internal-operator-api) of
any node answers for the whole fleet:

```json
{"losses":[{"cell":"__D1Database:9f...","certainty":"possible","from":"0000000000000002-0000000000000007","from_ms":1798193998000,"id":"5f0c61d2a7b3e894-0000-9c1f...","kept":null,"kind":"loss","node":"node-b","reason":"log_epoch_lost","resolved":false,"resolved_ms":null,"source":"node-a/6d2e....e4","time_ms":1798194000000,"to":null}],"next":null}
```

| Parameter | Meaning |
|---|---|
| `all=1` | Also the cases that are resolved |
| `limit` | How many cases to look at, 1 to 1000. The default is 100 |
| `after` | Go on after this ID. Take it from `next` of the last answer, until `next` is `null` |

The order is the one of the IDs, not of the time. A page can have fewer cases than
`limit`, also none, and still have a `next`. An answer 503 means that the bucket did
not answer, and says nothing about cases.

Without a node, the command prints one case per line:

```sh
celld losses --json --bucket "$CELLD_BUCKET"
```

`GET /state` counts the cases that this node has written since its start:
`"losses":{"possible":1,"proven":0,"unavailable":0}`. A case that was possible and
became proven counts in both. Use the counters for a quick look, and the cases for
the truth: the counters end with the node. celld has no metrics, so they are nowhere
else.

## The fields

| Field | Meaning |
|---|---|
| `id` | The same event on the same cell always has the same ID |
| `time_ms` | When the case was written |
| `node` | The node that wrote it, not the one that lost something |
| `kind` | `loss`, or `unavailable`: the cell does not open |
| `certainty` | Of a loss. `proven`: the rows existed, and the database does not have them. `possible`: nobody can tell |
| `cell` | The cell, as in `/evict/<cell>`. `null`: see [below](#a-case-without-a-cell) |
| `from` | The last point that the database has. `null`: it has none, or celld does not know |
| `from_ms` | When the bucket got that point. A cell with a last write long before the event has probably lost nothing |
| `to` | The last point that is lost. `null`: not known |
| `reason` | One of the list below |
| `source` | What it happened to: a log epoch, a session, a bundle, or the cell itself. One loss can concern thousands of cells, and all of them have the same `source`: raise one alert for it |
| `kept` | The key, or the start of the keys, of the lost rows, if somebody still had them |
| `resolved`, `resolved_ms` | The case is over: nothing was lost after all, or the cell opens again |

A point is text, an epoch and a transaction with 16 hexadecimal digits each. The
smaller text is the earlier point.

`proven` can include the last write before the end of a node. A follower had it, but
perhaps the node ended before it answered its client.

## The reasons

| `reason` | `kind` | What happened | How it ends |
|---|---|---|---|
| `log_epoch_lost` | `loss` | A node is gone with its disk, and so is each follower that had its last writes. Every cell of the node gets a case, `possible` | When a follower or the disk comes back, its rows are compared with the bucket. Each case becomes `proven`, or is resolved. After a restart of the machine a disk cannot prove that it is complete: its rows come back, and the cases stay `possible` |
| `lease_record_missing` | `loss` | Somebody deleted `nodes/<node>.json`, and nobody can tell if the log of that node was recovered. Every cell of the node gets a case, `possible` | By hand |
| `bundle_unreadable` | `loss` | A node cannot read back a part of its log in the bucket. `possible` | By hand |
| `rows_behind_a_gap` | `loss` | A recovery found rows after a missing one. The database ends before the gap. `proven` | By hand. `kept` has [the rows](guarantees.md#rows-past-a-missing-one) |
| `history_gap` | `loss` and `unavailable`, one case each | An object in the history of the cell is missing, so the cell does not open. The loss is `proven`. While the log of a dead owner is not recovered there is no such case, because its bundles can have the rows | Put the object back, and both are resolved. Or restore the cell to `from` with `celld cell restore`: then it opens, and the loss stays |
| `owner_record_missing` | `unavailable` | `cells/<cell>/own.json` is gone, and the history is there | [Repair the record](guarantees.md#the-ownership-record) |
| `cannot_open` | `unavailable` | The cell does not open for another reason: its files cannot be read, or the log of its last node cannot be recovered. It has failed again and again for `CELLD_LOSS_UNAVAILABLE_MS`, with less than ten minutes between two tries, while the bucket answers. The log says why | When the cell opens |

An `unavailable` case ends by itself. The node that wrote it resolves it when the cell
opens there. It also looks at the cell again, first after a minute and later every ten
minutes. When that node is gone or another one has opened the cell, it can take an hour:
each node reads the open cases that often.

## A case without a cell

A recovery first writes that the loss can concern any cell of the dead node. Then it
looks through the records of all cells for those of that node, and gives each of them a
case. Until that is done, and at most for `CELLD_LOSS_NAMES_MS`, the cells of the dead
node stay closed. In a bucket with very many cells the names go on after that time,
and the cells open. The cells also open after that time when the store refuses the cases
or does not answer: the log has an error with `loss_case_late`, and the node writes the
cases as soon as it can. If it ends before that, only the record beside the log is left.

A case with `cell` null means that other cells can be affected too. It is gone as soon
as all of them have a case. It stays when the naming node ended before that, when a cell
opened before it had its case, and when the record of an owner is damaged. For `bundle_unreadable` it means that the bundle does not say what it held.

## When there is no case

- **A node alone that is killed with its disk.** Such a node confirms a write only when
  the bucket has it. The disk held nothing else that anybody was told of, so nothing is
  lost. Only a node with a follower confirms a write before the bucket has it, and then
  the follower has it.
- **A stop that did not finish** (`shutdown_handoff_stalled`,
  `shutdown_handoff_not_started` in the log), and **a local database that cannot be
  read** (`cleanup_database_unreadable`). Every confirmed write is in the bucket or on a
  follower. If that follower is gone too, the recovery writes `log_epoch_lost`.
- **The bucket is away.** A node cannot declare a loss without the bucket. The recovery
  fails and is tried again, and the cells stay closed until then.
- **Rows of a facet behind a gap.** The usual cause is that the application deleted the
  facet. The record beside the log and the error in the log are there as before.
- **The last object of a history is gone.** Nothing in the bucket shows that it was
  ever there.

The records beside the log (`log/….loss.json`) and the lines in the log stay as they
were.

## Old cases

A resolved case goes `CELLD_LOSS_KEEP_RESOLVED_DAYS` after its end, by default 7. An
open case never goes by itself. The cases of one loss are in one object, and with more
than 2000 cells in the next ones. To close a loss that you have dealt with, delete
`losses/<id>.json`, where `<id>` is without its last part: `losses/5f0c61d2a7b3e894-0000.json`.
An object that is damaged is skipped, with a line in the log.

The store has no delete with a condition here. If a case begins again in the moment
between the read of its old object and the delete that follows, it goes with it. A cell
that does not open gets its case again with the next failure.

## Requests to the bucket

Without a loss, each node lists the cases at its start and once per hour, with one
`GET` for each object that is there. A lost log epoch costs one `LIST` for each 1000
cells of the bucket and one `GET` for each cell, then one `LIST` for each cell of the
dead node. The cases cost one `GET` and one `PUT` for each 1000 cells of the bucket
among which there is one, and about one more of both for each 2000 cases. When a
follower comes back, each object with its rows costs one `GET` for each object with
cases of this loss. A cell that does not open costs about ten requests per look. `GET /losses`
costs one `LIST`, and one `GET` for each object: one for each loss, whatever number of
cells it has, and one for each cell that does not open.
