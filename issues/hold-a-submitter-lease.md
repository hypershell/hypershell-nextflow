---
status: unshaped
kind: feature
appetite: big
lane: public
---

# Hold a submitter lease so a dead run's tasks are swept

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** HyperShell `submitter-lease` (target 2.10.0), which itself waits on a conditional cancel.

## Problem

Every task carries its owner tag `nf:<session>` (§ Invariants 6), but a tag cannot say whether its owner is alive. In attached mode, a Nextflow head that dies (node failure, SIGKILL) leaves its unfinished rows on a shared site for clients to run. Today the README tells the user to clear them by hand: `hs update --cancel -t nf:<key> --remaining -f`.

## Why it was deferred

Needs HyperShell to grow a lease row (kind, key, time to live) that tasks reference and a sweeper that cancels a lapsed lease's unfinished tasks. Not buildable in the plugin alone.

## Outcome / vision

An attached run claims a lease for its session at start, renews it from the service thread, and releases it at shutdown; a run that dies stops renewing, and the site sweeps its unfinished tasks without anyone running a command. Managed mode gains nothing it needs (its cluster dies with it) but may use the same path.

## Sketch of the acceptance criteria

- **R1** — WHEN an attached run starts, the plugin SHALL claim a lease for its session and reference it from every task it submits.
- **R2** — WHILE the run is alive, the plugin SHALL renew the lease within its time to live.
- **R3** — WHEN the run shuts down cleanly, the plugin SHALL release the lease.

## Notes

- Upstream: HyperShell `issues/submitter-lease.md` (open questions: whose clock judges expiry; whether the owner is the submitter's signing identity).
- Related: frozen DESIGN.md decision 11.
