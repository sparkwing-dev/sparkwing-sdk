# Local admission policy

Sparkwing's admission daemon decides when work may consume CPU and memory on one
machine. It does not assess job risk. Risk declarations and approvals remain
deterministic pipeline contracts and are unaffected by admission mode.

The store owns logical concurrency capacity in every execution mode. It commits
plan admission with permission to release work. An executing host requests its
complete job group set under its actual award, then acquires machine CPU and
memory. A queued set holds no partial grant. Every job needs a committed start
permit, including jobs without concurrency groups. The store decides and commits
admission skips, failures and queue timeouts; owners cannot assert those outcomes.

Claim selection leaves jobs unclaimed while their queue-policy groups are full.
Each search checks shared group accounting once, so a large blocked fan-out does
not delay an unrelated runnable job with repeated group probes.
A positive group `QueueTimeout` starts at the first eligible full-group check,
not at the eventual award. The store persists that start separately from queue
arrival order. Claim polling and reconciliation fail an expired wait with the
same `queue_timeout` reason and terminal event as awarded admission. An admitted
job retains its grant when replayed after that deadline.

An executable job evaluates `SkipIf` and memo first on its executing host, under
that permit. The coordinator acquires no job groups for evaluation. A job that
skips still waits for its slot and briefly occupies a machine, then settles skip
and releases its groups. Approvals cannot declare concurrency groups. Acceptance
refuses them with an error pointing at the job after the approval. An approval's
`SkipIf` runs in a separate evaluation job before requesting approval, holding no
capacity. A true predicate settles as skipped through the same verdict owner.
The store never runs SDK code.

Recovery reconciles released work immediately. If plan capacity has lapsed,
running jobs finish and their results settle while the run waits to reacquire.
Only new ready, approval and expansion releases wait for that capacity. A live
waiter keeps its arrival order through owner handoff.

For a run that waited, was refused, or lost its daemon, see [Diagnosing admission](diagnosing-admission.md).

Commands that run or change work start the local controller on demand; read-only
commands do not. Private homes retire after 20 idle minutes
without live work or clients. The OS account's default home and installed login
services remain running while idle.
`sparkwing daemon stop` stops it. An installed systemd service or launchd agent
restarts it after failure. See [Local execution](local-execution.md).

Lease holders and queued runs retry with capped backoff for up to twelve minutes
after a connection breaks. A missing daemon host fails immediately, and a daemon
host that exits before serving gets at most three attempts. Each handshake can
wait a minute for an overloaded daemon. The replacement daemon keeps restored
leases for two minutes after it starts, so clients can reattach after a
restart. These waits require no admission setting.

The default `classic` mode preserves Sparkwing's admission behavior from before
selectable modes. To change the machine-wide
policy, set it in the `admission` section of `~/.config/sparkwing/config.yaml`
(see [Permissions and writes](machine-config.md#permissions-and-writes)
for creating an owner-only file and preserving existing settings) and restart the daemon.
`sparkwing queue` reports the active mode.

```yaml
admission:
  mode: classic # classic, off, auto, or custom
```

The modes are:

- `classic` keeps strict priority and FIFO ordering. A later waiter starts
  before a blocked head only when doing so cannot delay that head (see
  [Queue order](#queue-order)). It is the default.
- `off` does not gate CPU or memory. The daemon still owns run lifecycle,
  measurement and machine queue visibility. Store-owned concurrency groups still apply.
- `auto` uses measured duration and resource profiles, weighted workload
  classes, bounded short-job backfill, and aging.
- `custom` runs the deterministic scheduler with operator-selected weights,
  aging, and backfill-delay budgets.

## One home per machine

Admission is enforced per Sparkwing home, not per machine. Each home
(`SPARKWING_HOME`, or `~/.sparkwing` when unset) runs its own controller with
its own CPU and memory ledger, headroom and concurrency groups. Two homes on one
machine do not coordinate:

- Each controller counts the other's running jobs as external load and never
  sees its queued work.
- A job admitted while its own home holds nothing else is admitted even when
  the other home already uses the machine, so the machine can be oversubscribed.
- Concurrency groups of every scope, including `ScopeBox` groups and global
  groups such as a land queue, bound only the jobs of their own home.

Keep work that shares a machine in one home. A command run under another `HOME`
or `SPARKWING_HOME`, such as a temporary directory, starts a second controller
when it runs or changes work. Read-only commands never start one; with no
controller running they name the home they resolved.

## Workload classes

Classes express latency sensitivity without becoming absolute priority:
`critical`, `interactive`, `normal`, and `batch`. Managed pre-commit and
pre-push hooks are interactive; post-commit and scheduled work are batch; other
work is normal. Sparkwing never infers critical work. A pipeline can override
the inference when it has a stable operational reason:

```go
plan.AdmissionClass(sparkwing.AdmissionInteractive)
```

Higher-weight classes are considered more frequently, while aging raises older
work until it overtakes newer arrivals. `Plan.Priority` and `--priority`
remain explicit strict ordering overrides and are separate from workload class.

Admission class is resolved into the sealed execution options. Local run and
job admission consume that winner. Explicit request settings outrank pipeline
declarations, which outrank the inferred class.

Auto backfill uses measured p99 duration. A local job needs at least three
qualifying attempts to supply a duration, and custom policy can require more.
A short measured job may use capacity a blocked head has reserved while its
p99 fits within the head's remaining delay budget. Unknown-duration jobs never
pass a head that way.

## CPU burst lane

In auto mode, one local job at a time can start when CPU reservations are
full. The job must request at most one core before any machine-size clamp and
have at least three qualifying attempts with a p99 of at most 30 seconds. Any
workload class can qualify. Custom mode can set its own thresholds. Memory and
semaphore limits still apply.

The local controller looks at up to 20 previous finished execution runs of the
same repository and pipeline in the machine's Sparkwing home. For the same job
ID, it counts successful attempts and admitted attempts that ended because
`SkipIf` returned true. Each sample must be the job's only attempt, run locally,
and have a positive duration. Memo hits and other kinds of skips are excluded.

Duration runs from the recorded attempt start to exit and includes in-attempt
setup. Within this window, the p99 is the longest qualifying attempt rounded up
to a whole millisecond. A long qualifying attempt can keep the job in the normal
queue until it ages out. Missing history or an unavailable lookup also leaves
the job in the normal queue.

A job that usually skips can enter the burst lane on short history and then
do long work. The lane is limited to one job at a time and defaults to at
most one extra core. The same short history can let such a job pass a
blocked queue head within that head's delay budget, whatever its core
request, until a long successful run enters the window.

On a full machine, eligible jobs can also [check a memo before acquiring a
lease](caching.md#what-a-cache-hit-skips). An execution process can run up
to four early checks, with only one in preparation at a time.

## Queue order

Within one priority and class, waiters start in arrival order: an older waiter
that fits is never passed by a newer one. When the oldest waiter does not fit,
a later, smaller waiter may start first only if the older one would still fit
beside it, and beside every job admitted after the older one, as soon as the
jobs admitted before the older one end. The check uses the CPU and memory the
machine offers now, after its reserve and external load, so steady load from
other programs cannot let a stream of small jobs keep a large one waiting.
A waiter larger than that waits until the queue ahead of it drains; when no
Sparkwing work holds the machine, the oldest waiter starts even if it asks
for more than the machine offers.

## Core requests

Each job is charged one core unless it declares otherwise. A job declares the
CPU it uses with `Cores`, down to a quarter core:

```go
sparkwing.Job(plan, "preconditions", &Check{}).Cores(0.25) // mostly git and network waits
sparkwing.Job(plan, "test", &Test{}).Cores(6)              // runs go test -p 6
```

```ts
plan.job("preconditions", async (ctx) => { await ctx.exec(["git", "fetch"]).run(); }).cores(0.25); // mostly git and network waits
plan.job("test", async (ctx) => { await ctx.exec(["npm", "test"]).run(); }).cores(6);
```

`Cores()` reserves admission capacity and is not an OS limit on the job.
When the machine budget ends in
[`enforce`](local-execution.md#capping-sparkwings-share-of-the-machine), which
caps the local runner on a systemd Linux host, jobs share that runner-wide cap,
so one job can use more than its declared cores while capacity is idle.

A small request lets a job that mostly waits start beside running work. A
larger request reserves more capacity in queue order, at the cost of fewer
jobs running at once; a job left at the default may run
more processes than it is charged, and the machine is then overcommitted, as
with fixed runner slots. A request larger than the machine
is charged the whole machine. Hosts without local admission ignore the request.
A host older than this setting does not name it in its handshake, so the SDK
leaves it out of the plan and the job keeps the one-core charge there.

## Reported capacity

The queue and dashboard show ordinary grantable capacity from the reservation
ledger. The ledger caps applied host headroom at the configured budget, then
subtracts held reservations and floors the result at zero. External pressure
is a host observation shown alongside the ledger values.

Each committed grant or promotion records its own before and after availability
in the daemon journal. Grant records include the ledger sequence and admission
revision, so promotions saved together can be read in order.

## External load

Admission subtracts CPU used by other programs from grantable capacity. It
measures host busy CPU from cumulative kernel counters. Work by programs
that exit between readings still counts. The daemon also tracks the CPU of
commands registered to a job, from registration through exit. CPU used
by a job's own processes is never external: on Linux, Windows and macOS the
daemon follows the process tree of the host process that started the job and
counts all of that tree's CPU as Sparkwing load. Admission charges the job its
declared request, so a job charged one core that runs eight processes
overcommits the machine, as a fixed runner slot would; it does not shrink what
other jobs are granted. Where the daemon cannot read process CPU, all host
load counts as external.

## Custom policy

Custom fields tune the deterministic scheduler:

```yaml
mode: custom
custom:
  class_weight:
    critical: 12
    interactive: 8
    normal: 4
    batch: 0
  aging_every: 4
  backfill_delay:
    critical: 0s
    interactive: 2s
    normal: 10s
    batch: 30s
  interactive_burst:
    cores: 1
    max_p99: 30s
    min_samples: 3
```

`aging_every` is the number of newer admissions that add one point to an older
waiter's class score. Zero disables class-weighted ordering. Omitted values keep
the `auto` defaults. The `interactive_burst` settings apply across workload
classes. Eligible work must have at least `min_samples` and fit within both
`cores` and `max_p99`. One job at a time may exceed CPU reservations by at most
`cores`, and memory and semaphore limits still apply.

## Stress-testing admission

The manual `admission-stress` pipeline supplies repeatable synthetic workloads;
it is not part of `gate` or release checks. Its profiles pin the resource
dimension under test so each admission mode sees the same charge while the work
itself performs real sleeps, hashing, allocation, and page touching. The
CPU-heavy and light-sequential profiles intentionally leave memory unpinned so
host memory pressure cannot obscure a CPU admission experiment.
`light-sequential` pins its complete run so its roughly one-second end-to-end
duration becomes the learned admission unit:

```bash
sparkwing run admission-stress-light-sequential -- --class interactive
sparkwing run admission-stress-light-parallel -- --class normal
sparkwing run admission-stress-medium-fan-in -- --class batch
sparkwing run admission-stress-cpu-heavy -- --class batch
sparkwing run admission-stress-heavy -- --class batch
sparkwing run admission-stress # the complete phased matrix, class=batch
```

Each workload has a stable pipeline name so its measured history cannot be
mixed with a different shape. To exercise duration-aware contention, start one
or more `admission-stress-cpu-heavy` runs as batch work, then submit
`admission-stress-light-sequential` as interactive work. Use
`admission-stress-heavy` to verify that hard memory limits remain intact.
Repeat the same sequence after each admission-mode change and compare queue
decisions and elapsed time. The profiles are intentionally short and bounded:
each heavy node runs for four seconds with two CPU workers; the
combined-resource profile has three such nodes using 512 MiB each.
