---
status: unshaped
kind: docs
appetite: small
lane: public
---

# Drop the own-zone advice for wide tasks once clients stop taking work they can't start

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** HyperShell `client-takes-unstartable-work` (target 2.10.0).

## Problem

On Gautschi (frozen DESIGN.md, Verification results) the client that connected first took all six 32-core tasks, started five, and held the sixth for 20 s while other nodes had cores free. The README advises giving wide tasks a `queue` (zone) of their own.

## Why it was deferred

Placement is HyperShell's server's job.

## Outcome / vision

With capacity-aware placement upstream, the bench's wide tasks spread across nodes without a zone of their own; the advice is removed or narrowed, and the bench result is recorded in the cycle's REVIEW.

## Sketch of the acceptance criteria

- **R1** — WHEN a pipeline mixes wide and narrow tasks in one zone on HyperShell ≥ the fixing release, no wide task SHALL wait on one client while another has the cores free.

## Notes

- Related: frozen DESIGN.md item 10.
