# Cron Triggers

A Cron Trigger runs a Worker on a schedule. celld keeps the schedule of a script
in one reserved cell, so a fleet runs each occurrence once. Read the
[Cloudflare Cron Triggers documentation](https://developers.cloudflare.com/workers/configuration/cron-triggers/)
for the API.

## Example

The [Cron Trigger example](../../examples/cron) logs the scheduled time once a
minute.

<!-- celld-example: cron -->

## API

A Worker exports a `scheduled(controller, env, ctx)` handler.

- `controller.cron` holds the expression text.
- `controller.scheduledTime` holds the occurrence in milliseconds.
- `controller.noRetry()` stops the retries of a failed occurrence.
- `ctx.waitUntil()` extends the invocation. celld drains this work before the
  next invocation.

## Schedules

A project declares its schedules in a `triggers.crons` array. `celld deploy`
fails on a malformed expression, and on `triggers.crons` without `main`. celld
sets no limit on the number of expressions.

celld reads the Cloudflare cron dialect. An expression has five fields: minute,
hour, day of month, month, and day of week. The resolution is one minute, and
the zone is UTC. Weekdays are
[numbered 1 to 7 from Sunday](https://developers.cloudflare.com/workers/configuration/cron-triggers/),
so `1-5` means Sunday to Thursday.

Each field takes `*`, a value, an `a-b` range, an `a,b` list, and a `/n` step.
The month and day-of-week fields also take three-letter names in any case, such
as `JAN` and `MON`. The day-of-month field takes `L`, `L-<n>`, `LW`, `L-<n>W`,
and `<d>W`, and the day-of-week field takes `<dow>L` and `<dow>#<n>`. When both
day fields are restricted, they form a union, so `0 0 1 * MON` fires on the
first day of each month and on every Monday. Only a literal `*` leaves a day
field unrestricted.

celld refuses a descending range such as `SAT-SUN` and a list that contains
`*`, such as `1,*`. Cloudflare accepts both with surprising results. A step
cannot exceed the width of its field, so `*/60` fails in the minute field.

## Execution

`controller.scheduledTime` holds the scheduled occurrence and not the start of
the attempt, so a late run and a retry name the same minute. celld runs the
handlers of one script one at a time and drains the `waitUntil()` work of each
before the next. An occurrence that comes during a run starts late, after it. It
waits for 15 minutes at the most, the time that Cloudflare gives a run, but the
last one of each expression runs whatever its age. Move long work into a
[queue](queues.md) or a [Workflow](workflows.md).

A handler that throws retries after 4 seconds, and the delay doubles after each
further failure. celld gives up after six failures, or at the next occurrence,
which does not wait for a retry unless it is late already, so a schedule faster
than the backoff never retries. `controller.noRetry()` stops the retries.

A run can also be cut: by the handler budget (`CELLD_HANDLER_BUDGET_S`, default
300 seconds), or by the end of its node. A node that stops gives a run 25
seconds to finish, and [that time can be
changed](../README.md#shut-down-and-roll-out-a-node). A new deployment gives it
`CELLD_DEPLOY_MAX_AGE_S`, default 60 seconds, and the new schedule applies when
the run has ended. celld runs a cut run again for the same
`controller.scheduledTime`, so make the handler idempotent. It gives the
occurrence up after three cuts. A deployment that drops an expression also ends
its retries.

After downtime, celld runs the first missed occurrence, and of the others those
of the last 15 minutes and the last one of each expression. Read the interval from
`controller.scheduledTime` to catch up in application code.

The node that owns the reserved cell runs the occurrence, and that node can
change. A `triggers.crons` entry in a service-binding target never runs, and
celld logs a warning when it loads such a target.

## Differences from Cloudflare

- celld rejects a descending range such as `SAT-SUN` and a list that contains
  `*`.
- celld runs one handler for each occurrence across the fleet. After downtime,
  it runs the missed occurrences of the last 15 minutes and the last one of each
  expression.
- celld serializes the handlers for one script, so an occurrence that comes during
  a run is late. Cloudflare runs both at once. celld retries a failure until the
  next occurrence unless the handler calls `noRetry()`.
- A service-binding target cannot run its own Cron Triggers.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page
lists the runtime APIs and the unsupported services.
