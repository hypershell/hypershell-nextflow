# nf-hypershell Roadmap

`nf-hypershell` 0.1.0 is a working prototype: a Nextflow executor on HyperShell 2.9, verified on a
laptop and on a Slurm cluster (`spec/spike-0.1.0/DESIGN.md` → Verification results). Most of what
it should do next waits on HyperShell itself. HyperShell's 2.9.x patches and 2.10.0 bring active
cancellation, submitter leases and per-task retry control, and the plugin's workarounds for their
absence retire as each one ships.

This is a **forward-looking index, not an implementation plan.** Each entry states a problem and
the intention behind solving it; the *how* belongs to the plan step. The load-bearing rules live in
[`AGENTS.md`](AGENTS.md) § Invariants, which stays ground truth.

Each entry's **Seed** points at an [`issues/{slug}.md`](issues/) file with the evidence. Seeds are
**candidates, not contracts**: `code hypershell-nextflow feature` promotes one into
`spec/{slug}/GOAL.md`, and that is where appetite, non-goals and R-IDs are negotiated. The
`status:` field on each seed is the guard (`unshaped`, `shaped`, `adopted:{slug}`; `declined` and
`accepted-behaviour` close a question and are listed under *Settled questions*).

**Waits on** names the HyperShell seed (in the HyperShell repo's `issues/`) and the release it is
targeted for, from HyperShell's `ROADMAP.md`. An entry becomes workable when that release is
published; its cycle then raises the supported HyperShell range (`AGENTS.md` § Conventions). Work
HyperShell must do is seeded there, never here.

## Part I: now

### Require HyperShell 2.9.0

*Waits on: nothing (2.9.0 is tagged) · Appetite: small*

The plugin still asks users for a 2.9.0a8 pre-release, and keeps its own launch-failure rule from
before 2.9.0's `autoscale.failed_launches`. Raise the floor and decide what the rule defers to.

**Seed:** [`issues/hypershell-2-9-floor.md`](issues/hypershell-2-9-floor.md) · *status: unshaped*

## Part II: with HyperShell 2.9.x

### Drain the managed cluster on shutdown

*Waits on: HyperShell `autoscaling-cluster-ignores-usr1` (2.9.x) · Appetite: small*

The plugin ends an autoscaling cluster with TERM because SIGUSR1 doesn't drain it, so a client
still connected ends `FAILED 0:9` and the database never records its disconnect.

**Seed:** [`issues/drain-on-sigusr1.md`](issues/drain-on-sigusr1.md) · *status: unshaped*

### Use the upstream conditional cancel

*Waits on: HyperShell `cancel-all-conditional` (2.9.x) · Appetite: small*

The bridge carries its own conditional update because `Task.cancel_all` can overwrite a result
that just landed.

**Seed:** [`issues/upstream-conditional-cancel.md`](issues/upstream-conditional-cancel.md) · *status: unshaped*

## Part III: with HyperShell 2.10.0

### Stop running tasks through HyperShell (active cancellation)

*Waits on: HyperShell `evicted-client-fencing-and-cancel-reach` and `process-group-signal-teardown` (2.10.0) · Appetite: big*

Kill reaches a running task only through a watcher polling the work directory. With a
server-to-client cancel and process-group signalling, kill becomes a cancel and the watcher
retires.

**Seed:** [`issues/kill-through-server.md`](issues/kill-through-server.md) · *status: unshaped*

### Hold a submitter lease

*Waits on: HyperShell `submitter-lease` (2.10.0) · Appetite: big*

A dead Nextflow head leaves its unfinished tasks on an attached site until someone cancels them by
hand. A lease the run renews lets the site sweep them.

**Seed:** [`issues/hold-a-submitter-lease.md`](issues/hold-a-submitter-lease.md) · *status: unshaped*

### Mark tasks never-retry

*Waits on: HyperShell `per-task-retry-opt-out` (2.10.0) · Appetite: small*

Nextflow owns retries; the bridge's retry-row cancel is a safety net that mostly catches nothing.

**Seed:** [`issues/never-retry-flag.md`](issues/never-retry-flag.md) · *status: unshaped*

### Wide tasks without a zone of their own

*Waits on: HyperShell `client-takes-unstartable-work` (2.10.0) · Appetite: small*

The README advises a separate zone for wide tasks because a client takes work it can't start yet.

**Seed:** [`issues/wide-task-placement.md`](issues/wide-task-placement.md) · *status: unshaped*

## Part IV: waiting on HyperShell work not yet seeded

Each needs a HyperShell seed first, written in the HyperShell repo.

### Exact start times from a start event

*Waits on: a HyperShell start event (not seeded) · Appetite: small*

**Seed:** [`issues/exact-start-times.md`](issues/exact-start-times.md) · *status: unshaped*

### Faster pickup in attached mode

*Waits on: a HyperShell wake on submit (not seeded) · Appetite: small*

**Seed:** [`issues/attached-pickup-latency.md`](issues/attached-pickup-latency.md) · *status: unshaped*

### The bridge over a documented API

*Waits on: a documented HyperShell programmatic interface (not seeded) · Appetite: big*

**Seed:** [`issues/bridge-over-public-api.md`](issues/bridge-over-public-api.md) · *status: unshaped*

### GPUs as a resource

*Waits on: HyperShell GPU resources (not seeded) · Appetite: big*

**Seed:** [`issues/gpu-binding.md`](issues/gpu-binding.md) · *status: unshaped*

## Part V: open questions

### Clients that outlive one run

*Waits on: a site asking for it · Appetite: big*

**Seed:** [`issues/warm-client-pool.md`](issues/warm-client-pool.md) · *status: unshaped*

## Watching upstream (no plugin change)

- HyperShell `server-per-task-statement-overhead` (2.9.x) raises the server's scheduling ceiling
  (about 150 tasks/s when commits are free). Nothing changes here; rerun the bench when it ships.

## Settled questions

None yet.
