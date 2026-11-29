---
status: unshaped
kind: perf
appetite: small
lane: public
---

# Cut pickup latency in attached mode with a wake on submit

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** a HyperShell wake on submit (a `NOTIFY` on PostgreSQL, a touch file on SQLite). No upstream seed yet.

## Problem

A task inserted by the bridge waits for the server's next poll (`server.poll`). Managed clusters set `-Q 1`; an attached site keeps its own setting, 30 s by default (frozen DESIGN.md item 3).

## Why it was deferred

Needs HyperShell to wake on an external insert.

## Outcome / vision

The bridge signals the wake after each submit batch; an attached run's tasks are picked up in about a second without changing the site's poll.

## Sketch of the acceptance criteria

- **R1** — WHEN the bridge commits a batch to an attached site, the server SHALL schedule it without waiting for its poll interval.

## Notes

- Seed the upstream half in the HyperShell repo first (Helios).
