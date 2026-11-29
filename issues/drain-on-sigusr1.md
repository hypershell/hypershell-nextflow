---
status: unshaped
kind: fix
appetite: small
lane: public
---

# End a managed autoscaling cluster with a drain, not TERM

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** HyperShell `autoscaling-cluster-ignores-usr1` (target 2.9.x).

## Problem

SIGUSR1 stops a local cluster in seconds; an autoscaling one was still running 90 s later with its launched client. So the plugin ends the cluster with TERM. A client still connected then is killed after its tasks are done; Slurm records its job `FAILED 0:9`, and the database never gets its disconnect time (frozen DESIGN.md item 6).

## Why it was deferred

Needs HyperShell's autoscaling cluster to finish a drain.

## Outcome / vision

At shutdown the plugin sends SIGUSR1, waits a bounded time for the drain, and only then falls back to TERM; launched clients end `COMPLETED` with their disconnect recorded.

## Sketch of the acceptance criteria

- **R1** — WHEN a managed run ends normally, its launched clients SHALL exit cleanly and their jobs SHALL end `COMPLETED`.
- **R2** — IF the drain does not finish in its bound, the plugin SHALL terminate the cluster as today.

## Notes

- Touches high-blast-radius `ManagedCluster.groovy`: § Invariants 5 (the cluster never outlives Nextflow).
