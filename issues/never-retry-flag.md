---
status: unshaped
kind: refactor
appetite: small
lane: public
---

# Mark Nextflow's tasks never-retry in HyperShell

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** HyperShell `per-task-retry-opt-out` (target 2.10.0).

## Problem

Nextflow owns retries (§ Invariants 3), so a HyperShell retry would race Nextflow's in the same work directory. Managed clusters run `-r 0`; attached sites must too, and the README says so. The bridge's retry-row cancel is only a safety net: HyperShell creates a retry row and hands it to a client in the same step, so it mostly catches nothing.

## Why it was deferred

A server's `--max-retries` applies to every task; there is no per-task opt-out until HyperShell grows one.

## Outcome / vision

Every task the plugin submits is marked never-retry, so an attached site's retry setting cannot reach it, and the retry-row cancel and its README caveat are retired.

## Sketch of the acceptance criteria

- **R1** — WHEN the plugin submits a task, it SHALL mark it never-retry.
- **R2** — WHEN an attached site runs with retries on, a failed Nextflow task SHALL NOT be re-run by HyperShell.

## Notes

- Related: frozen DESIGN.md decision 6 and item 9.
