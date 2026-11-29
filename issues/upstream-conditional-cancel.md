---
status: unshaped
kind: refactor
appetite: small
lane: public
---

# Use HyperShell's conditional cancel in the bridge

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** HyperShell `cancel-all-conditional` (target 2.9.x).

## Problem

`Task.cancel_all` writes unconditionally, so a result that lands between a caller's read and the cancel is overwritten with `-1`. The bridge carries its own conditional update instead (`bridge.py`, cancel; frozen DESIGN.md item 7).

## Why it was deferred

The fix belongs in HyperShell; the bridge's workaround is correct meanwhile.

## Outcome / vision

The bridge calls the upstream conditional cancel and drops its own SQL, raising `MINIMUM` to the release that ships it.

## Sketch of the acceptance criteria

- **R1** — WHEN a task completes between the plugin's read and its cancel, the completed result SHALL survive.

## Notes

- Touches high-blast-radius `bridge.py`: § Invariants 4; raises the supported range (§ Conventions).
