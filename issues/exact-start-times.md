---
status: unshaped
kind: feature
appetite: small
lane: public
---

# Take start times from a HyperShell start event

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** a HyperShell start event: a row update when a task starts. No upstream seed yet.

## Problem

HyperShell writes `start_time` only with the result, so the plugin learns a task started from `.command.begin` in the work directory, gated by the row's `client_id` (frozen DESIGN.md decision 4 and item 2). Queue-wait times in the trace are approximate, and each running task costs a `stat`.

## Why it was deferred

Needs HyperShell to record the start when it happens.

## Outcome / vision

A handler moves to RUNNING from the row alone; `.command.begin` checks are retired, and the trace's queue wait is exact.

## Sketch of the acceptance criteria

- **R1** — WHEN a client starts a task, the handler SHALL report RUNNING from the row within one poll interval, without reading the work directory.

## Notes

- Seed the upstream half in the HyperShell repo first (Helios).
