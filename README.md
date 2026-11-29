# nf-hypershell

Run Nextflow pipelines on [HyperShell](https://hypershell.org): elastic many-task clients that
hold their allocation and pull work as fast as they finish it, instead of one batch job per task.

## Summary

`nf-hypershell` adds the `hypershell` executor to Nextflow. By default it starts a HyperShell
cluster for the run, sends every task to it in batches, scales clients per Nextflow `queue`
through any launcher you give it (`srun`, a wrapper script, `ssh`), and stops everything when the
run ends, on success, failure or abort. Every task is a row in HyperShell's database, tagged with
the run, process, name, hash and attempt, so you can query a pipeline's tasks with `hs list` during
the run and after it.

What you get over a job per task:

- **No scheduler storm.** A thousand small tasks are a thousand rows, not a thousand jobs waiting
  in a queue. Clients start once and keep their nodes busy.
- **Nothing to run by hand.** No server to start, no workers to submit, nothing left behind.
- **Correct ends.** Exit codes come from Nextflow's own `.exitcode`; a task HyperShell kills for
  its `time` limit or a signal reports `128 + N`, as on Slurm, so existing retry rules work;
  HyperShell's own conditions (a task asking for more cores than a client has) fail with a message
  that says so, never as success.
- **A queryable record.** `hs list -t nf_run_name:tiny_turing nf_process:ALIGN --failed`; every
  Nextflow task carries `nf:<session>`, so `hs list -t nf` finds them all on a shared site.

## Get Started

Requirements: Nextflow 25.10 or later, HyperShell 2.9.0a8 or later (`hs` on the `PATH` of the machine
running Nextflow and of every client), and a work directory on a filesystem the clients share.

```sh
uv tool install --prerelease allow 'hypershell>=2.9.0a8'     # or: pip install --pre 'hypershell>=2.9.0a8'
```

In `nextflow.config`:

```groovy
plugins {
    id 'nf-hypershell@0.1.0'
}

process.executor = 'hypershell'
```

That runs tasks on clients on the machine running Nextflow. To run them on a cluster, give a
launcher: the command that starts one client on a node.

```groovy
hypershell {
    launcher = 'srun -A myacct -p cpu -N1 -n1 --exclusive -t 4:00:00'
    maxClients = 8
}
```

## Examples

**Inside one allocation.** Submit one job for Nextflow and its clients; the launcher runs once
and starts a client on every node of the job (`scaling = 'static'`: no autoscaling, one zone).

```groovy
hypershell {
    launcher = 'srun --ntasks-per-node=1 --cpus-per-task=128 --overlap --cpu-bind=none'
    scaling = 'static'
}
```

**Zones.** A process's `queue` names a HyperShell zone; each zone scales its own clients.

```groovy
process {
    withLabel: gpu { queue = 'gpu' }
}

hypershell {
    launcher = 'srun -A myacct -p cpu -N1 -n1 --exclusive -t 4:00:00'
    zones {
        gpu { launcher = 'srun -A myacct -p gpu -N1 -n1 --gpus-per-node=1 -t 4:00:00' }
    }
}
```

`{zone}` in a launcher stands for the zone's name, so partitions named after zones need one line:
`launcher = 'srun -p {zone} -N1 -n1 -t 4:00:00'`.

Zones also help when a few wide tasks run among many narrow ones. A HyperShell client accepts a
task as soon as it asks for work, then waits until it has the cores free. Wide tasks sharing a zone
can therefore pile onto one client while other clients sit with cores idle. A zone of their own
(`withLabel: wide { queue = 'wide' }`) gives them clients of their own.

**Launchers.** A launcher must start the client command it is given (appended as arguments) and
stay in the foreground for the client's life, passing the environment through (HyperShell hands the
client its key in `HYPERSHELL_SERVER_AUTH`). `srun` does both. `sbatch` needs `--wait`; plain `ssh`
does not forward the environment, so use HyperShell's own `hs cluster --ssh` in attached mode
instead. Five quick failed launches in a row, in a zone where no launch has ever worked, stop the
run with the cluster's log.

Nextflow may run on a login node or in a Slurm job of its own (a head job). Either way each client
is a job of its own, because the plugin clears the head job's `SLURM_*` variables before it
launches one. With `scaling = 'static'` they are kept, because those clients run inside the
allocation.

**An existing HyperShell site.** Submit to a cluster someone else runs (`hs cluster --forever
--max-retries 0`); the plugin only submits, watches and cancels.

```groovy
hypershell {
    mode = 'attached'
    site = '/depot/mylab/hypershell'
}
```

Every task the plugin submits carries the tag `nf:<session>`, so a shared site can tell Nextflow's
tasks from the rest (`hs list -t nf`) and one Nextflow instance's from another's. A resumed run
cancels whatever an earlier run of its session left unfinished. A run that is killed outright and
never resumed leaves its queued tasks behind; clear them with
`hs update --cancel -t nf:<session-id> --remaining -f` (the session id is in `.nextflow.log` and
in `nextflow log`).

**Looking at a run.** A managed run's tasks are in its own SQLite file in HyperShell's user library,
beside your own HyperShell database: `~/.hypershell/lib/nextflow/<runName>_<id>.db` on Linux,
`~/Library/HyperShell/nextflow/` on macOS. That is the home filesystem, not scratch, where HyperShell
advises against SQLite. The run's configuration, launcher and logs are in
`<workDir>/.hypershell/<runName>_<id>/`:

```sh
HYPERSHELL_DATABASE_FILE=~/.hypershell/lib/nextflow/tiny_turing_1a2b3c4d.db hs list -t nf_process:ALIGN --failed
```

Each run's database is kept after the run, as HyperShell keeps its own history, and each holds one
row per task. Delete old ones when you no longer need them; a home directory has a quota. To gather
every run into one database, run one `hs cluster --forever` and attach to it instead.

Ready-to-adapt files are in `examples/`: `elastic.config` (clients as their own Slurm jobs, with
zones for high-memory and GPU work) and `allocation.config` with `allocation.sbatch` (one job for
everything). `${SLURM_CPUS_ON_NODE}` in a single-quoted launcher is left for the shell to expand
when the client starts.

### Options

All in the `hypershell` scope. Durations take Nextflow units (`'30s'`, `'5m'`).

| Option | Default | Meaning |
|---|---|---|
| `mode` | `managed` | `managed` starts a cluster per run; `attached` uses an existing site |
| `command` | `hs` | The HyperShell command |
| `python` | from `hs` | The interpreter HyperShell is installed in |
| `site` | per run | Attached: the site (`HYPERSHELL_SITE`). Managed: the run's site directory |
| `configFile` | written | A HyperShell config file to use instead |
| `database` | per run | Managed: the run's SQLite file (default `nextflow/<runName>_<id>.db` in HyperShell's user library) |
| `launcher` | none | Starts one client; `{zone}` is the zone. None: local clients |
| `zones.<name>.launcher` | `launcher` | The launcher for tasks with `queue '<name>'` |
| `maxClients` | 4 | Most clients per zone |
| `minClients` | 0 | Fewest clients kept for the default zone |
| `initClients` | 0 | Clients started at once for the default zone |
| `scaling` | `dynamic` | `dynamic` follows the backlog; `fixed` holds `maxClients` while there is work; `static` launches every client at once |
| `scalingPeriod` | `10s` | How often a zone may add a client |
| `scalingFactor` | 1 | The dynamic policy's factor |
| `clientThreads` | 0 | Tasks per client at once; 0 is one per core |
| `clientCores` | all | Cores a client offers |
| `clientMemory` | all | Memory a client offers |
| `clientIdleTimeout` | `5m` | An idle client exits after this; `0` keeps clients for the whole run |
| `bind`, `port` | auto | The server's address and port (launched clients dial this host by name) |
| `monitor` | `false` | Record each task's peak cores and memory in HyperShell |
| `killPoll` | `10s` | How often a running task checks for a stop request; `0` turns it off |
| `stopTimeout` | `30s` | How long the cluster may take to drain before it is terminated |
| `serverPoll` | `1s` | How often an idle server looks for new tasks |
| `submitBatchSize` | 500 | Most tasks per submission request |
| `bundleSize` | 1 | Tasks the server stages, and a client returns results for, at a time |
| `bundleWait` | `5s` | The longest a client holds finished results before returning them |

Nextflow's own executor options apply as usual under `executor.$hypershell`: `queueSize`
(default 1000), `pollInterval` (default 1 s), `submitRateLimit`, `exitReadTimeout` (default 270 s).

### How directives map

| Nextflow | HyperShell |
|---|---|
| `cpus` | `cores`: a client runs a task only when it has the cores free |
| `memory` | `memory`: declared, used for placement, not enforced |
| `time` | `timeout`: HyperShell interrupts, then terminates, then kills |
| `queue` | the zone |
| `accelerator` | not yet a HyperShell resource: route GPU work with `queue` |
| `array` | ignored with a warning; HyperShell has no per-job cost to amortise |

Retries are Nextflow's: a managed cluster never retries on its own, and an attached one must run
with `--max-retries 0`, or HyperShell re-runs a failed task in its old work directory while
Nextflow retries it in a new one.

A managed cluster belongs to its run: it is stopped when the run ends, however it ends (even if
Nextflow is killed), with its clients and their allocations. `-disable-jobs-cancellation` keeps
an attached site's tasks; it cannot keep a managed cluster's.

## Development

```sh
make test        # Spock unit tests (JDK 21)
make test-bridge # pytest for the Python bridge (uv)
make install     # build and install into $NXF_PLUGINS_DIR or ~/.nextflow/plugins
nextflow run validation/ -plugins nf-hypershell@0.1.0
```

`AGENTS.md` is the guide for working on it: its § Invariants are the rules the design rests on, and `ROADMAP.md` is the work ahead. `spec/spike-0.1.0/DESIGN.md` explains how 0.1.0 was built and why.

## License

Apache License 2.0. See `LICENSE`.
