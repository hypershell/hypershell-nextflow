# Design notes

What was decided in building `nf-hypershell`, why, what was checked, and what is still open. The
README says how to use the plugin; this says how to think about it.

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
names. `hello` checks the HyperShell version against a supported range (`>=2.9.0a6,<3`) and fails
the run at start with a clear message otherwise. When HyperShell grows a documented programmatic
interface (see *What HyperShell should grow*), the bridge shrinks to a shim over it.

**2. Submission is batched and asynchronous.** `TaskHandler.submit()` only queues the task. A
submitter thread flushes the queue every 200 ms or 500 tasks into one `submit` request, which
returns the HyperShell id of each task; only then does a handler become `SUBMITTED`, with its id
as the trace `native_id`. This is the pattern core's `nf-seqera` uses. A transient failure is
retried with backoff (the `executor.retry` settings); a persistent one fails just those tasks with
the bridge's message.

**3. One status query per poll, for every task in flight.** A `StatusTracker` refreshes a map of
id → row (`schedule_time`, `client_id`, `client_host`, `completion_time`, `exit_status`) at most
once per poll interval, in chunks of 500 ids. Handlers read the map. A failed refresh leaves the
map as it was and handlers wait: a status check never throws on a transient error, because
Nextflow kills and fails a task whose check throws.

**4. Start and end come from the work directory, gated by the row.**
- A handler moves to `RUNNING` when its row has a `client_id` (a client confirmed the bundle) and
  `.command.begin` exists, or when the row is complete.
- It completes when the row is complete and `.exitcode` is readable. `.exitcode` is the wrapper's
  last write, so its presence also means the outputs are visible.
- A complete row without `.exitcode` is given `exitReadTimeout` (270 s, as for grid executors) for
  NFS attribute caches to catch up, with a directory listing to refresh them, and is then settled
  from HyperShell's own exit status (below).
- If the bridge is down, handlers fall back to reading `.exitcode` on their own every
  `exitReadTimeout / 10`, so a run survives a bridge restart.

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
(same command, same directory) would race it. Managed clusters run with `-r 0`. For attached sites
the bridge cancels any automatic retry row it sees for a Nextflow task and the README says to run
`-r 0`.

**7. Resources map onto HyperShell's columns; `queue` maps onto a zone.** `cpus` → `cores`,
`memory` → `memory`, `time` → `timeout` (HyperShell enforces it: SIGINT, then TERM, then KILL).
Nextflow's `queue` directive names the HyperShell zone, which is the unit HyperShell scales clients
by, so `queue 'gpu'` sends the task to the clients the `gpu` zone's launcher started.
`accelerator` has no HyperShell counterpart yet; it is honoured only by routing (`queue`), and a
task that asks for one without a queue gets a warning once.

**8. The launch command makes the wrapper the task's process.** A HyperShell task runs
`/bin/sh -c '<args>'`, and HyperShell's signals reach only that shell. The args are
`cd <workdir> && exec bash .command.run > .command.log 2>&1`: `exec` replaces the shell with
Nextflow's wrapper, so HyperShell's walltime signal lands on the wrapper, whose `on_term` trap
stops the whole task tree (containers included) and writes `.exitcode`. `.command.log` is the
launcher log Nextflow shows on failure.

**9. Kill reaches running tasks through the work directory.** HyperShell cannot yet stop a task a
client is running (`hs update --cancel` marks the row; the process runs on). So `kill()` does two
things: it cancels the row (enough if no client has it yet), and it writes `.command.kill` into the
work directory. A watcher in the wrapper's header, `( while kill -0 $$; do [ -e .command.kill ] &&
kill -TERM $$; sleep 10; done ) &`, turns that into a TERM to the wrapper within `killPoll`
(default 10 s). It costs one `stat` per running task per interval, on the compute node. Kills are
queued and flushed in one `cancel` per batch; on abort the whole run is cancelled in one request.
`killPoll = 0` turns the watcher off.

**10. Managed clusters are per run and torn down with it.** The executor starts `hs cluster
--forever` lazily, at the first submission, with its site in `<workDir>/.hypershell/<sessionId>/`
(shared, so the auto-generated TLS certificate reaches launched clients), its own generated
`config.toml` (a user or system configuration cannot change the run's database or retries;
`hypershell.configFile` overrides this), a free port, `-r 0`, `-Q 1` (a new task is picked up within
a second instead of HyperShell's default 30), and either local clients or, with a launcher,
per-zone autoscaling. A launcher per zone is rendered into a `launch.sh` that dispatches on
`$HYPERSHELL_ZONE`. At `Executor.shutdown()` — after Nextflow has killed what it meant to kill — the
cluster is drained (SIGUSR1), given `hypershell.stopTimeout` (30 s), then its whole process tree is
terminated, which takes launcher children such as `srun` and their allocations with it. A cluster
that dies mid-run fails the run with the tail of its log.

Rejected: *one long-lived cluster shared by runs.* Two servers on one database revert each other's
in-flight tasks, and a run's teardown must not stop someone else's work. That is what attached mode
is for.

**11. Tags make the run queryable.** Every task carries `nf_run` (session id), `nf_name`,
`nf_process`, `nf_hash` and `nf_attempt`. Per-process `hints 'hypershell/tags'` are not used:
`hints` needs Nextflow 26.04 and the plugin supports 25.10.

**12. Supported Nextflow: 25.10.0 and later.** It is the oldest stable line with the current
config-scope API and the plugin registry; the build compiles against it and CI runs 25.10, 26.04
and 26.10. The executor extends `Executor` and `TaskHandler` directly, not the grid classes:
HyperShell is not a batch scheduler, and the grid classes are not a published API.

**13. No job arrays.** The `array` directive exists to amortise per-job scheduler cost, which
HyperShell does not have. Without `TaskArrayExecutor` Nextflow warns and runs the tasks one by one,
which here is the fast path.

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
`pollInterval`, default 2 s; `submitRateLimit`; `exitReadTimeout`). Everything HyperShell-specific
is in the `hypershell` scope, declared with `@ScopeName` so Nextflow validates it. The full list is
in the README.

## What HyperShell should grow

The plugin works around these today; each is a better fix upstream, and each helps hypershell-mcp
too.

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

## Verification plan

- **Unit (Spock):** config parsing and defaults; launch-command and header rendering; exit-status
  mapping; handler state machine against a fake bridge (start gating, grace, fallback, kill);
  submitter batching and retry; launcher-script rendering.
- **Bridge (pytest):** every op against a temporary HyperShell site; version gate; stdout
  hygiene; retry-row cancellation; chunking past SQLite's bound-variable limit.
- **Integration:** `nextflow run validation/` with a managed local cluster, on the Mac and in CI,
  covering success, failure exit codes, walltime, retry, kill on abort, and resume.
- **Real site (Gautschi, standby):** a managed autoscaling run through `srun`, with two zones and
  an abort mid-run; then a throughput comparison against the `slurm` executor on the same
  many-small-tasks pipeline.

## Open

- Whether a site wants clients that outlive one run (attached mode covers it; a warm pool is not
  built).
- GPU binding inside a client (`CUDA_VISIBLE_DEVICES` from `TASK_SLOT`) is possible with one GPU per
  executor thread; not built until HyperShell has a GPU resource.
