---
status: unshaped
kind: fix
appetite: small
lane: public
---

# Require HyperShell 2.9.0, and decide what the launch-failure rule defers to

> **Candidate, not a contract.** `code hypershell-nextflow feature` promotes it into
> `spec/{slug}/GOAL.md`, where appetite, non-goals and R-IDs are negotiated. Body sections mirror
> the GOAL template so promotion is a move-and-fill.

**Waits on:** nothing: HyperShell 2.9.0 is tagged.

## Problem

The plugin supports `>=2.9.0a8,<3` (`MINIMUM` in `bridge.py`, the README, `pyproject.toml`'s dev group, CI's `uv tool install --prerelease allow 'hypershell>=2.9.0a8'`). Users are told to install a pre-release. 2.9.0 also ships `autoscale.failed_launches`, which stops an autoscaling cluster after failed client launches; 2.9.0a8 relaunched forever, so the plugin grew its own rule: a zone fails after five launches in a row that ended non-zero within a minute (`ManagedCluster.groovy`, `launch.sh`'s reports; frozen DESIGN.md decision 10 and item 8).

## Why it was deferred

Pre-existing: written against 2.9.0a8 before 2.9.0 was released. Out of scope for the adoption.

## Outcome / vision

The floor is 2.9.0 everywhere it is stated, CI installs a release (no `--prerelease`), and the plugin's launch-failure handling either defers to `autoscale.failed_launches` or states why it keeps its own (per-zone counting, the reason surfaced in the run's error).

## Sketch of the acceptance criteria

- **R1** — WHEN the bridge's `hello` sees HyperShell older than 2.9.0, the plugin SHALL fail the run at start naming the required version.
- **R2** — WHEN a zone's launcher fails repeatedly, the run SHALL fail with the zone and the launcher's reason, whichever side detects it.

## Notes

- Same-commit rule: § Conventions, the supported HyperShell range.
- Related: frozen `spec/spike-0.1.0/DESIGN.md` → What HyperShell should grow, item 8.
