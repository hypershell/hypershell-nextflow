---
status: unshaped
kind: feature
appetite: big
lane: public
---

# Decide whether a site wants clients that outlive one run

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** a site asking for it.

## Problem

Managed clusters live and die with one run (§ Invariants 5). A site running many short pipelines pays client start-up each time. Attached mode covers a long-lived site; a warm pool the plugin manages is not built (frozen DESIGN.md → Open).

## Why it was deferred

An open question, not a defect: no site has asked.

## Outcome / vision

Either a shaped design for a pool that keeps § Invariants 5 (no two servers on one database; nothing left running unowned), or `declined` with the reasoning.

## Sketch of the acceptance criteria

- **R1** — to be drafted at shaping.

## Notes

- Rejected in 0.1.0: one long-lived cluster shared by runs (frozen DESIGN.md decision 10).
