---
status: unshaped
kind: refactor
appetite: big
lane: public
---

# Shrink the bridge to a shim over a documented HyperShell API

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** a documented HyperShell programmatic interface (`submit` returning ids, `status(ids)`, `cancel(ids)`, or `hs serve-api` speaking JSON lines). No upstream seed yet.

## Problem

The bridge depends on `Task.new`, `Task.add_all`, `Task.cancel_all`, `Zone.ensure` and column names: stable in practice, not a declared contract (frozen DESIGN.md decision 1 and item 4). hypershell-mcp depends on the same surface.

## Why it was deferred

The API is HyperShell's to define; the bridge is a working prototype of it.

## Outcome / vision

The bridge calls the supported API only; HyperShell upgrades that keep the API cannot break the plugin.

## Sketch of the acceptance criteria

- **R1** — The bridge SHALL use only HyperShell's documented programmatic interface.

## Notes

- Touches high-blast-radius `bridge.py`: § Invariants 4. Shape it with hypershell-mcp's needs in view.
