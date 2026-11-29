# Design notes

What was decided in building `nf-hypershell`, why, what was checked, and what is still open. The
README says how to use the plugin; this says how to think about it.

> **Frozen record of the 0.1.0 spike (2026-11-21), kept as written when the repo joined the
> factory on 2026-11-29.** It is not updated. The rules it set are `AGENTS.md` § Invariants; the work
> it left open (*What HyperShell should grow*, *Open*) is `ROADMAP.md` and `issues/`; later design
> lives in each cycle's `spec/{slug}/`. Code comments cite its decisions by number.

## The shape

Nextflow decides *what* runs and *when*: it owns the DAG, the work directories, retries and
resume. An executor's job is narrow: take a task whose `.command.run` is already written into a
shared work directory, get it run somewhere, say when it started and how it ended, and stop it on
request. Nextflow's grid executors do that by turning every task into a batch job. On a busy HPC
system that is the wrong grain: thousands of short jobs queue one by one, the scheduler throttles
the user, and a pipeline of small steps spends more time waiting than running.

HyperShell is the right grain. It runs a flat list of shell commands on elastic clients that hold
their allocation and pull work as fast as they can finish it. `nf-hypershell` makes it a Nextflow
executor:

```
nextflow (head)                                                 compute nodes
┌──────────────────────────────────────────┐
│ HyperShellExecutor                       │
│   Submitter ──batch──┐                   │
│   StatusTracker ─────┤ JSON lines        │
│   Killer ────────────┤                   │
│                      ▼                   │
│   bridge.py ── hypershell.data ──► [DB] ◄── hs cluster --forever ──launcher──► hs client ×N
│                                          │      (server + autoscaler)         │  bash .command.run
│   ManagedCluster ── starts/stops ────────┘                                    ▼
└──────────────────────────────────────────┘                        work/ab/cdef…/.command.*
```

Three ideas carry the design:

- **The work directory is the contract; the database is the event source.** Nextflow's own files
  (`.command.begin`, `.exitcode`) stay the authority on whether a task started and how it ended,
  exactly as for Slurm. HyperShell's task table says *when it is worth looking*: a task is only
  checked for `.command.begin` once a client has taken it, and only read for `.exitcode` once its
  row is complete. A thousand running tasks cost one indexed query per poll instead of two
  thousand `stat` calls on a parallel filesystem.
- **One command and the cluster comes with it.** In the default *managed* mode the plugin starts
  an `hs cluster` for the run, scales clients per Nextflow `queue` through the user's launcher
  (`srun`, `sbatch`-style wrappers, `ssh`, anything), and tears it down when the run ends, on
  success or abort. Nothing to start by hand, nothing left running. An *attached* mode submits to a
  site someone else runs.
- **Every Nextflow task is a row you can query.** Tasks carry tags for the run, process, name,
  hash and attempt. `hs list -t nf_run:<id> nf_process:ALIGN --failed` works during and after the
  run, against SQLite or PostgreSQL, with every timing HyperShell records.

## Decisions

**1. A Python bridge for data, the `hs` command line for clusters.** The JVM talks to HyperShell's
database through `bridge.py`, a single-file program shipped inside the plugin and run with the
Python interpreter that runs `hs`. It imports `hypershell.data` and answers JSON-line requests on
stdin/stdout: `hello`, `submit`, `status`, `cancel`. Clusters are started with the `hs` command, as
a child process. This is hypershell-mcp's split (its decision 1) for the same reasons: the library
is fast and typed, the command line is the supported way to run a cluster, and the two never share
a process.

Rejected:
- *Shelling out to `hs submit` / `hs list` per poll.* It works, and it was the first plan. But
  `hs submit` returns no ids, `hs list` has no `IN` filter (status must go by tag and time
  windows, and SQLite stores naive local times), cancel by id is one process per task, and every
  call pays ~0.35 s of interpreter start-up. The bridge pays it once per run.
- *JDBC from the JVM.* Fast reads, but writes would have to reproduce `Task.new` (UUIDv7 ids, JSON
  tags, zones, SQLite partitions) against a schema that is stable in practice but not a declared
  contract, and the plugin would carry SQLite and PostgreSQL drivers.
- *Speaking HyperShell's queue protocol from the JVM.* It is `multiprocessing.managers`: pickle
  framing and an HMAC handshake on CPython internals. And a server with a database refuses
  submissions over the queue anyway.

The bridge depends on `Task.new`, `Task.add_all`, `Task.cancel_all`, `Zone.ensure` and the column
names. `hello` checks the HyperShell version against a supported range (`>=2.9.0a8,<3`: per-zone
autoscaling first ships in 2.9.0a8) and fails
the run at start with a clear message otherwise. When HyperShell grows a documented programmatic
interface (see *What HyperShell should grow*), the bridge shrinks to a shim over it.

**2. Submission is batched and asynchronous.** `TaskHandler.submit()` only queues the task. A
submitter thread flushes the queue every 200 ms or 500 tasks into one `submit` request, which
returns the HyperShell id of each task; only then does a handler become `SUBMITTED`, with its id
as the trace `native_id`. This is the pattern core's `nf-seqera` uses. A transient failure is
retried with backoff; a persistent one fails just those tasks with the bridge's message.

Two rules make this safe. *Every handler handed over gets exactly one answer* (`onSubmitted` or
`onSubmitFailed`), whatever goes wrong: Nextflow already counts it as running, and one left in
`NEW` holds the monitor open forever. That includes tasks handed over just before an
`errorStrategy 'finish'` stops new submissions: they are still sent, because Nextflow waits for
them; only an aborted run fails its unsent batch instead. *A retried request never inserts twice*:
each request carries a batch token, stored as the `nf_batch` tag, and a request whose token is
already in the database (the first attempt committed, its response was lost to a timeout) returns
those rows' ids instead of writing a second set that would run in the same work directories.

**3. One status query per poll, for every task in flight.** The service refreshes a map of
id → row (`schedule_time`, `client_id`, `client_host`, `completion_time`, `exit_status`) at most
once per poll interval; the bridge answers 1000 ids in about 6 ms on SQLite. Handlers read the map.
A status check never throws, because Nextflow kills and fails a task whose check throws. A failed
refresh marks the bridge unavailable, and while it is, handlers ignore the (stale) map and read the
work directory alone (decision 4). A row that a refresh no longer finds is dropped from the map at
once, never served from an earlier sighting. A bridge that comes back but can no longer be used
(a non-transient `hello` failure after a restart) aborts the run with the reason.

**4. Start and end come from the work directory, gated by the row.**
- A handler moves to `RUNNING` when its row has a `client_id` (a client confirmed the bundle) and
  `.command.begin` exists, or when the row is complete.
- It completes when the row is complete and `.exitcode` is readable. `.exitcode` is the wrapper's
  last write, so its presence also means the outputs are visible.
- A complete row without `.exitcode` is given `exitReadTimeout` (270 s, as for grid executors) for
  NFS attribute caches to catch up, with a directory listing to refresh them, and is then settled
  from HyperShell's own exit status (below).
- If the bridge is down, handlers fall back to reading `.command.begin` and `.exitcode` on their
  own every `exitReadTimeout / 10` (at least 5 s), so a run survives a bridge restart.
- A command that exits non-zero before the wrapper began (no `.command.begin`: the work directory
  was not visible, `bash` was missing) will never write `.exitcode`; it fails after 30 s, not 270,
  with the first lines of `.command.log`, where the launch command's own error lands.

**5. Exit status mapping.** HyperShell's sentinels never become 0:

| HyperShell `exit_status` | `.exitcode` | Nextflow sees |
|---|---|---|
| any | present | the file's value |
| `≥ 0` | absent after grace | `Integer.MAX_VALUE` with an error naming the missing file |
| `-N` (killed by signal N; walltime is usually `-2`) | absent after a short grace | `128 + N`, the shell's convention, so nf-core rules such as `exitStatus in 130..145 ? 'retry'` behave as on Slurm |
| `-1` and we cancelled it | — | aborted (Nextflow is already tearing down) |
| `-1` and we did not | — | error: *cancelled outside Nextflow (or killed by SIGHUP)* |
| `-1001` | — | error: *HyperShell could not expand the command template* |
| `-1002` | — | error: *the task asks for N cores / M memory but no client in zone Z offers that* |
| row missing | — | error after grace: *the HyperShell task row disappeared* |

**6. Nextflow owns retries.** Each Nextflow retry is a new work directory, so a HyperShell retry
(same command, same directory) would race it. Managed clusters run with `-r 0`. Attached sites must
run `-r 0` too; the README says so. The bridge cancels any automatic retry row it sees for a
Nextflow task, but that is only a safety net: HyperShell creates a retry row and hands it to a client
in the same step, and the handler stops polling a task once its first row completes, so the net
mostly catches nothing. A per-task "never retry" flag in HyperShell is the real fix.

**7. Resources map onto HyperShell's columns; `queue` maps onto a zone.** `cpus` → `cores`,
`memory` → `memory`, `time` → `timeout` (HyperShell enforces it: SIGINT, then TERM, then KILL).
Nextflow's `queue` directive names the HyperShell zone, which is the unit HyperShell scales clients
by, so `queue 'gpu'` sends the task to the clients the `gpu` zone's launcher started.
`accelerator` has no HyperShell counterpart yet; it is honoured only by routing (`queue`), and a
task that asks for one without a queue gets a warning once.

**8. The launch command makes the wrapper the task's process.** A HyperShell task runs
`/bin/sh -c '<args>'`, and HyperShell's signals reach only that shell. The args are
`{ cd '<workdir>' && exec bash .command.run; } > '<workdir>/.command.log' 2>&1`: `exec` replaces
the shell with Nextflow's wrapper, so HyperShell's walltime signal lands on the wrapper, whose
`on_term` trap stops the whole task tree (containers included) and writes `.exitcode`.
`.command.log` is the launcher log Nextflow shows on failure; because the redirect wraps the `cd`,
a failing `cd` says why there. Paths are single-quoted: a work directory may hold `$` or a glob.

**9. Kill reaches running tasks through the work directory.** HyperShell cannot yet stop a task a
client is running (`hs update --cancel` marks the row; the process runs on). So `kill()` does two
things: it cancels the row (enough if no client has it yet), and it writes `.command.kill` into the
work directory. A watcher in the wrapper's header, `( while kill -0 $$; do [ -e .command.kill ] &&
kill -TERM $$; sleep 10; done ) &`, turns that into a TERM to the wrapper within `killPoll`
(default 10 s). It starts only for the wrapper's main entry and holds none of its descriptors: with
tracing on, Nextflow runs `.command.run` again as `nxf_trace` inside the pipeline that tees the
task's output, and a watcher started there inherited that pipeline's fd 3 and kept `tee` waiting,
so every traced task ran 10 s long (found in a local run, fixed before the cluster runs). It costs one `stat` per running task per interval, on the compute node. Kills are
queued and flushed in one `cancel` per batch; on abort the whole run is cancelled in one request.
`killPoll = 0` turns the watcher off.

**10. Managed clusters are per run and torn down with it.** The executor starts `hs cluster
--forever` lazily, at the first submission, with its site in `<workDir>/.hypershell/<runName>_<id>/`
(shared, so the auto-generated TLS certificate reaches launched clients), its own generated
`config.toml` (a user or system configuration cannot change the run's database or retries;
`hypershell.configFile` overrides this), its own database in HyperShell's user library
(decision 14), a free port, `-r 0`, `-Q 1` (a new task is picked up within
a second instead of HyperShell's default 30), and either local clients or, with a launcher,
per-zone autoscaling. A launcher per zone is rendered into a `launch.sh` that dispatches on
`$HYPERSHELL_ZONE`; `scaling = 'static'` instead runs the launcher once to start every client of an
allocation (`srun --ntasks-per-node=1`), because per-client job steps contend with the batch step
for the first node. The converse holds outside static scaling, where every client is an allocation
of its own. Nextflow often runs in a Slurm job itself, the head job many sites ask for. That job's
`SLURM_*` variables would make an `srun` launcher a step of the head job, or make it fail outright,
as on Gautschi: "cpus-per-task set by two different environment variables". So `launch.sh` clears
them before an elastic launch. Static launches keep them, because they mean to run inside the
allocation.

The cluster never outlives Nextflow. It runs under a small bash watchdog that puts it in a process
group of its own and holds a pipe from the JVM: when the pipe closes, because the plugin stops the
cluster or because the JVM died (SIGKILL, an out-of-memory kill, Nextflow's third Ctrl-C, which skips
`Executor.shutdown()`), the watchdog terminates the whole group, then kills what is left five seconds
later. The group holds launcher children such as `srun`, so their allocations go too, and local
tasks. The watchdog survives a terminal's Ctrl-C (a no-op trap), as does the bridge (it ignores SIGINT and ends at end of input): Nextflow then stops
them in order. At `Executor.shutdown()`, after Nextflow has killed what it meant to kill, tasks still
in flight get one `killPoll` to stop through their watchers and write `.exitcode`, and the pipe is
closed. There is no SIGUSR1 drain: HyperShell 2.9.0a8's autoscaling cluster does not finish one, and
by then there is nothing left to drain. `hs` itself is started through a one-line Python `exec`
that restores SIGINT's default: a JVM started with SIGINT ignored (`nextflow -bg`) would pass that on
to the cluster and its tasks, which would then ignore HyperShell's first walltime signal, and bash
cannot undo an inherited ignore.

A cluster that dies mid-run fails the run with the tail of its log. So does a launcher that cannot
start clients: HyperShell 2.9.0a8 only logs a failed launch and retries it every scaling period,
forever, so a wrong account or partition would otherwise leave tasks waiting. `launch.sh` does not
`exec` the launcher; when it ends, the script reports its zone, status and run time to the cluster's
log, and the plugin reads those reports. A zone fails after five launches in a row that ended
non-zero within a minute, if none of its launches ever lived longer (a zone that worked before is
having a transient problem; a client still waiting in a batch queue has not ended at all). Zones are
counted apart, so a broken GPU zone is found behind a working CPU one. With static scaling there is
one launch for the run, and its end while tasks are in flight is fatal. A database file that already
exists is refused, since a new server would re-run another run's unfinished tasks. The plugin
claims the file with an atomic create, so two runs can never both pass the check. With
`hypershell.configFile` the user's file names the database, and the plugin does not check it.

The plugin logs under `nextflow.hypershell.*`: Nextflow's console shows only the `nextflow`
package, and a warning or an abort reason that reached only `.nextflow.log` would leave a user
looking at a bare `[FAILED]`.

Rejected: *one long-lived cluster shared by runs.* Two servers on one database revert each other's
in-flight tasks, and a run's teardown must not stop someone else's work. That is what attached mode
is for.

**11. Tags make the run queryable, and name its owner.** Every task carries `nf:<session>`, the
owner: the Nextflow session, which `-resume` keeps, so `hs list -t nf` tells Nextflow's tasks from
everything else on a shared site and `-t nf:<key>` selects one instance. `nf_run` names the
execution, and `nf_run_name`, `nf_process`, `nf_name`, `nf_hash` and `nf_attempt` describe the
task. Every cancel the plugin makes is scoped to its own ids, its own `nf_run`, or (at the start of
an attached run) its own session's unfinished rows from earlier runs, which a resumed run reruns in
new work directories anyway and a killed run never cancelled. A tag cannot say whether an owner
that never comes back is alive; that needs a lease in HyperShell (proposed upstream as
`issues/submitter-lease.md`). Until then `hs update --cancel -t nf:<key> --remaining -f` clears one
by hand. Per-process `hints 'hypershell/tags'` are not used: `hints` needs Nextflow 26.04 and the
plugin supports 25.10.

**12. Supported Nextflow: 25.10.0 and later.** It is the oldest stable line with the current
config-scope API and the plugin registry; the build compiles against it and CI runs 25.10, 26.04
and 26.10. The executor extends `Executor` and `TaskHandler` directly, not the grid classes:
HyperShell is not a batch scheduler, and the grid classes are not a published API.

**13. No job arrays.** The `array` directive exists to amortise per-job scheduler cost, which
HyperShell does not have. Without `TaskArrayExecutor` Nextflow warns and runs the tasks one by one,
which here is the fast path.

**14. A managed run's database lives where HyperShell keeps its own, not in the work directory.**
The work directory is on whatever filesystem the clients share, usually a parallel scratch
filesystem, and HyperShell already advises against SQLite there. Only the server and the bridge
open the database, and both run on the machine running Nextflow. So the database needs no shared
filesystem, and it goes to HyperShell's user library: `~/.hypershell/lib` on Linux,
`~/Library/HyperShell` on macOS, the directory that holds a user's `main.db`. That is the home
filesystem (ZFS at RCAC). Home is `$HOME`, as HyperShell's Python reads it, not Java's `user.home`.
The file is `nextflow/<runName>_<id>.db`, one per run, named for the run even when
`hypershell.site` is set, so two projects with the same site name never meet in one file.
`hypershell.database` names another file. The run's other files (configuration, launcher, logs,
TLS certificate) stay in `<workDir>/.hypershell/<runName>_<id>/`. HyperShell run as root keeps
`main.db` in a system library, but the plugin still uses root's home.

It is not `main.db` itself. A managed server schedules every unfinished task in its database, so
two runs sharing one, or a run and a person's own `hs` tasks, would run each other's work on each
other's clients. A long-lived database that keeps every Nextflow run's history the HyperShell way
is what attached mode is for: one `hs cluster --forever` on `main.db` (or PostgreSQL), and every
run attached to it.

The plugin keeps HyperShell's SQLite defaults. On Lustre a default-journal commit costs 4.8 ms,
against 0.5 ms in WAL mode, so a database on scratch is slow to schedule (job 19034701). The fix
is not to put it there. Attached mode uses the site's own configuration, which the plugin never
changes.

## Against the built-in `hq` executor

Nextflow core ships `executor = 'hq'` for HyperQueue: a 98-line subclass of the grid executor
(Nextflow 26.10, `HyperQueueExecutor.groovy`). Read for what it implies, not to copy:

- **Every task is its own HQ job**, forked through `hq submit` one process per task, against HQ's
  own advice to put many tasks in a job. Status is `hq job list --all` once a minute over every job
  the server has ever held, so the server's memory grows for the life of the pipeline (HQ #863).
  Here: one batched request per 500 submissions, and status for exactly the ids in flight.
- **The user runs the infrastructure.** Nextflow never starts the HQ server or workers, never
  configures auto-allocation, never stops anything; sites publish scripts for it. Here: decision 10.
- **`--stream` to a per-task directory** leaks a file descriptor per task on each worker and fails
  near 1000 tasks (Nextflow #8097, open), and turns `.command.log` into a directory, which empties
  Nextflow's error report. Here: `.command.log` is a plain redirect (decision 8).
- **Two retry layers.** HQ silently re-runs a task whose worker died, underneath Nextflow's own
  retry. Here: decision 6.
- **GPU requests name `gpus`**, which HQ has auto-detected as `gpus/nvidia` since v0.15; and HQ's
  `WAITING` maps to `HOLD`, so queued tasks show as running. Here: GPUs route by zone, and a task is
  `RUNNING` only once a client has it and its wrapper has started.
- **CLI drift.** HQ changed memory units (v0.17) and renamed `--log` (v0.20); the second left the
  executor broken for months. Here: the bridge checks HyperShell's version at start and says so.

HQ does have a finer resource model (fractional and indexed GPUs) than HyperShell; that is item 5
below. No HyperQueue, Dask, Ray, Parsl or pilot-job *plugin* exists for Nextflow (survey of the
registry, 2026-11-21), so this is the first many-task executor that manages its own workers.

## Configuration

```groovy
plugins { id 'nf-hypershell@0.1.0' }

process.executor = 'hypershell'

hypershell {
    launcher = 'srun -A myacct -p cpu -N1 -n1 --exclusive -t 4:00:00'   // omit for local clients
    maxClients = 8               // per zone
    clientThreads = 0            // 0 = one per core
    zones {
        gpu { launcher = 'srun -A myacct -p gpu -N1 -n1 --gpus-per-node=2 -t 4:00:00' }
    }
}
```

`executor.$hypershell` takes Nextflow's standard executor options (`queueSize`, default 1000;
`pollInterval`, default 1 s; `submitRateLimit`; `exitReadTimeout`). Everything HyperShell-specific
is in the `hypershell` scope, declared with `@ScopeName` so Nextflow validates it. The full list is
in the README.

## What HyperShell should grow

The plugin works around these today; each is a better fix upstream, and each helps hypershell-mcp
too. Items 6 to 9 are defects found while building the plugin (against 2.9.0a8).

1. **Stop a running task.** A server-to-client cancel (seed
   `evicted-client-fencing-and-cancel-reach`) and process-group signalling (seed
   `process-group-signal-teardown`). With both, decision 9's watcher retires.
2. **A start event.** `start_time` is written only with the result. A row update when a task
   starts would give exact queue-wait times and make `.command.begin` checks unnecessary.
3. **Wake on submit.** An external insert waits for the next poll (`server.poll`); a cheap wake
   (a `NOTIFY` on PostgreSQL, a touch file on SQLite) would cut pickup latency in attached mode.
4. **A documented programmatic interface.** `submit` returning ids, `status(ids)`, `cancel(ids)`
   as a supported API (or `hs serve-api` speaking JSON lines). The bridge is a prototype of it.
5. **GPUs as a resource.** Count and bind devices per task, as cores and memory are.
6. **SIGUSR1 does not drain an autoscaling cluster.** It stops a local cluster in seconds; an
   autoscaling one was still running 90 s later, with its launched client. So the plugin ends a
   cluster with TERM. A client still connected at the end of a run is then killed, after its
   tasks are done. Slurm records the client's job as `FAILED 0:9` (Gautschi, job 19045051), and
   the database never gets its disconnect time. A drain would end both cleanly.
7. **`Task.cancel_all` writes unconditionally**, so a result that lands between a caller's read and
   the cancel is overwritten with `-1`. The bridge uses a conditional update instead.
8. **A failed client launch is only logged.** On develop, `autoscale.failed_launches` stops the
   cluster; 2.9.0a8 relaunches forever.
9. **No per-task "never retry".** A server's `--max-retries` applies to every task; a submitter that
   owns retries (Nextflow, an agent) cannot opt its tasks out.
10. **A client takes work it cannot start.** The server hands a task to whichever client asks first,
    and the client holds it in its own queue until it has the cores. On Gautschi (job 19034701) the
    client that connected first, 0.8 s before the others, took all six 32-core tasks. It could
    start five of them, and the sixth waited 20 s for it while two other nodes had cores free.
    Placement that knows each client's free capacity, or a client that hands back what it cannot
    start, would fix it. Until then, wide tasks do best in a `queue` (zone) of their own.
11. **Scheduling throughput.** The server commits several times per task. That caps it near 150
    tasks/s even when a commit costs nothing (a laptop, 3000 empty tasks), and lower wherever a
    commit is slow. Real pipelines' tasks run for minutes, so this rarely binds. Committing a
    bundle at a time would raise the ceiling for the workloads where it does.

## Verification plan

- **Unit (Spock):** config parsing and defaults; launch-command and header rendering; exit-status
  mapping; handler state machine against a fake bridge (start gating, grace, fallback, kill);
  submitter batching and retry; launcher-script rendering.
- **Bridge (pytest):** every op against a temporary HyperShell site; version gate; stdout
  hygiene; retry-row cancellation; chunking past SQLite's bound-variable limit.
- **Integration:** `nextflow run validation/` with a managed local cluster, on the Mac and in CI,
  covering success, failure exit codes, walltime, retry, kill on abort, and resume.
- **Real site (Gautschi, standby):** a managed run through `srun` inside one allocation (static
  scaling, three nodes) and on one node, on Nextflow 26.04 and the 25.10 minimum; a throughput
  comparison with the local executor on the same many-small-tasks pipeline.
- **Lifecycle (done locally):** Ctrl-C to Nextflow's process group, SIGTERM, and SIGKILL of the JVM
  each leave no task, cluster, watchdog or bridge running; every running wrapper ends through its
  trap.

## Verification results

Locally, on a Mac, with Nextflow 26.10.7 and 25.10.9:
- The validation pipeline passes.
- Abort, `-resume`, walltime, zones and attached-mode sweeps all behave as above.
- 5000 one-line tasks take 49.7 s.

On Gautschi, the cpu partition, Lustre scratch, Nextflow from the site's modules (2026-11-21):

| Job | What | Result |
|---|---|---|
| 19034838 | validation, 1 node, Nextflow 26.04.2 and 25.10.4 | both pass (sum 2870, retry recovers, ignored failure); nothing left running |
| 19034701 | bench, 3 nodes via `srun`, static scaling; 1000 × 1 s tasks plus 6 × 32-core 20 s tasks; database on Lustre scratch | HyperShell 50.2 s (scheduling 38 tasks/s); local executor on one node 42.7 s; SMALL split 374/316/316 across the nodes; all six WIDE tasks on the first node; nothing left running |
| 19044491 | the same bench, and 3000 empty tasks, with the database in `~/.hypershell/lib/nextflow` (home, NFS); validation | bench 26.1 s (scheduling 77 tasks/s), WIDE spread 4/2; 3000 empty tasks 49.2 s (71/s); validation passes; nothing left running |
| 19044718 | elastic: Nextflow in a 4-core head job, clients as their own `srun` jobs (dynamic, at most 2, 90 s idle timeout); 600 × 20 s tasks, then one 200 s task | client 1 started at once; client 2 was added 80 s later and took 211 of the burst; it left on its idle timeout while client 1 ran the long task; both client jobs ended `COMPLETED`, none left queued; 454 s |
| 19044991 | elastic from a head job with a plain `srun` launcher (the `launch.sh` rule of decision 10); validation | the client ran as a job of its own (19045051) and took all 23 tasks; the head job had no extra steps; validation passes; nothing left running |

The bench is a stress test, not a pipeline: a thousand one-second tasks, each doing nothing.
Real pipelines run fewer, longer tasks, so a per-task overhead of milliseconds disappears into
minutes of work, and the local executor cannot reach a second node at all. The bench measures
the plugin's own overhead and how evenly it spreads the work, not what a pipeline gains from it.

Moving the database off scratch halved the bench: 50.2 s to 26.1 s, now ahead of the local
executor's 42.7 s.

Job 19044718 ran its clients from a head job through a wrapper that cleared `SLURM_*`, the rule
`launch.sh` now applies itself (decision 10). Its probe showed what happens without the wrapper:
a plain `srun` from inside the job failed on conflicting settings.

Job 19034701 kept its database in the work directory on Lustre, as the plugin then did. Its time
went to two things: scheduling (38 tasks/s, median wait 15 s, all of it SQLite commits on Lustre),
and one wide task queued behind the other five (item 10). That led to decision 14 and HyperShell
items 10 and 11. SQLite on Lustre works, but slowly.

Shutdown is clean. `srun` turns the cluster's TERM into a forced step termination (the step ends
`CANCELLED` by SIGKILL), and only after every task has ended. While tasks are still in flight,
decision 9's watcher ends them first.

## Open

- Whether a site wants clients that outlive one run (attached mode covers it; a warm pool is not
  built).
- GPU binding inside a client (`CUDA_VISIBLE_DEVICES` from `TASK_SLOT`) is possible with one GPU per
  executor thread; not built until HyperShell has a GPU resource.
