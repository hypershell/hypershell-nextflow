---
status: unshaped
kind: refactor
appetite: big
lane: public
---

# Stop a running task through HyperShell, and retire the work-directory kill watcher

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** HyperShell `evicted-client-fencing-and-cancel-reach` and `process-group-signal-teardown` (both target 2.10.0): active cancellation.

## Problem

HyperShell cannot yet stop a task a client is running: `hs update --cancel` marks the row and the process runs on. So `kill()` cancels the row and writes `.command.kill`, and a watcher in the wrapper's header polls for it every `killPoll` (10 s) and TERMs the wrapper (`TaskLaunch.groovy`, `HyperShellTaskHandler.kill()`; frozen DESIGN.md decision 9). It costs a `stat` per running task per interval on the compute node, adds up to `killPoll` of latency, and once held the traced `tee` pipeline open.

## Why it was deferred

Needs HyperShell's server-to-client cancel and process-group signalling.

## Outcome / vision

A kill is a cancel through the bridge that reaches the running process group within seconds. The watcher, `.command.kill` and `killPoll` are retired, or kept only as a fallback against older HyperShell, decided at shaping.

## Sketch of the acceptance criteria

- **R1** — WHEN Nextflow kills a running task, the plugin SHALL stop its process tree through HyperShell's cancel without writing to the work directory.
- **R2** — WHEN the connected HyperShell lacks active cancellation, the plugin SHALL either fall back to the watcher or refuse the version (shaping decides).

## Notes

- Touches high-blast-radius `TaskLaunch.groovy` and `HyperShellTaskHandler.groovy`: § Invariants 1 and 7.
- Related: frozen DESIGN.md → What HyperShell should grow, item 1.
