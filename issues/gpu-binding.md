---
status: unshaped
kind: feature
appetite: big
lane: public
---

# Honour `accelerator` with HyperShell GPU resources

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** GPUs as a HyperShell resource, counted and bound per task as cores and memory are. No upstream seed yet.

## Problem

`accelerator` has no HyperShell counterpart; it is honoured only by routing (`queue`), and a task that asks for one without a queue gets a warning once (frozen DESIGN.md decision 7, item 5, and Open). Binding inside a client (`CUDA_VISIBLE_DEVICES` from `TASK_SLOT`) is possible with one GPU per executor thread but was not built.

## Why it was deferred

Needs HyperShell to account for GPUs.

## Outcome / vision

`accelerator` maps to HyperShell's GPU request, and a task sees only its devices.

## Sketch of the acceptance criteria

- **R1** — WHEN a process declares `accelerator N`, its task SHALL run only on a client with N free GPUs and see only those devices.

## Notes

- Seed the upstream half in the HyperShell repo first (Helios).
