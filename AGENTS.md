# AGENTS.md

Guidance for agents (and people) working **on** this repository. `CLAUDE.md` is a symlink to this
file. `README.md` is the user's view; `DESIGN.md` records the decisions, what was checked, and
what is open. When this file and the code disagree, the code is ground truth: fix this file.

## What this is

`nf-hypershell` is a Nextflow executor plugin (Groovy, PF4J) that runs tasks on HyperShell. Two
languages, one product:

```
src/main/groovy/org/hypershell/nextflow/
  HyperShellPlugin.groovy     The PF4J entry point; does nothing at start
  HyperShellConfig.groovy     The `hypershell` config scope (@ScopeName): options, defaults, validation
  ZoneOpts.groovy             `hypershell.zones.<name>`
  HyperShellExecutor.groovy   @ServiceName('hypershell'): monitor, handlers, tags and zone per task
  HyperShellTaskHandler.groovy  One task: submit, start/end from row + work dir, kill
  HyperShellService.groovy    Per run: lazy start, batched submit/cancel thread, status cache, shutdown
  Bridge.groovy               The JVM end of the bridge: one child process, JSON lines, restart
  ManagedCluster.groovy       The run's `hs cluster`: config, launch.sh, start, drain, terminate
  TaskLaunch.groovy           The task's command, the wrapper header (kill watcher), tag values
  ExitStatus.groovy           HyperShell exit statuses → Nextflow's
  Commands.groovy             Finding `hs` and the Python that runs it
src/main/resources/org/hypershell/nextflow/bridge.py
                              The Python end: protocol 1 over hypershell.data (stdlib + hypershell)
src/test/groovy/...           Spock specs (unit; one also runs bash for the kill watcher)
tests/                        pytest for the bridge (unit + a real `hs cluster`)
validation/                   The smoke pipeline CI runs after `make install`
```

## Commands

```sh
export JAVA_HOME=<a JDK 21>     # the build's toolchain; Nextflow itself runs on 17+
make test                       # ./gradlew test  (Spock, ~10 s)
make test-bridge                # uv run pytest   (~5 s, starts a real hs cluster)
make install                    # into $NXF_PLUGINS_DIR, else $NXF_HOME/plugins, else ~/.nextflow/plugins
nextflow run validation/ -plugins nf-hypershell@0.1.0   # needs `hs` on the PATH
```

## Rules that hold the design together

1. **A status check never throws.** `checkIfRunning` and `checkIfCompleted` catch everything:
   Nextflow kills and fails a task whose check throws. A bridge outage makes rows stale, not tasks
   failed; handlers fall back to `.exitcode`.
2. **`.exitcode` is the authority on how a task ended; the row is the authority on when to look.**
   Never complete a task with success from HyperShell's row alone. Never map a negative HyperShell
   status to 0 (`ExitStatus`).
3. **Nextflow owns retries.** Managed clusters run `--max-retries 0`; the bridge cancels HyperShell
   retry rows of Nextflow tasks. Don't add a retry anywhere below Nextflow's `errorStrategy`,
   except the submit-request retry for transient bridge errors.
4. **All HyperShell access goes through the bridge or the `hs` command.** No JDBC, no queue
   protocol, no parsing of `hs` output for data. The bridge imports `hypershell` only inside
   `load_hypershell()`, after it has isolated stdout (protocol only) — keep both true.
5. **The bridge protocol is versioned.** Change it on both ends in one commit, keep `PROTOCOL`
   equal on both, and keep the spec in `bridge.py`'s docstring current. A new HyperShell API the
   bridge relies on raises the minimum in `bridge.py` (`MINIMUM`) and the README.
6. **Managed clusters are isolated.** Their environment drops every inherited `HYPERSHELL_*`
   variable and points at the run's own `config.toml`; one cluster per run directory; the cluster
   is always stopped in `Executor.shutdown()`. Never let two servers share a database.
7. **Compile against the minimum.** `nextflowVersion` in `build.gradle` is both the API you
   compile against and `Plugin-Requires`. Use nothing newer (e.g. `hints`, 26.04). CI runs every
   stable line from it up.
8. **Tests never touch a real HyperShell site or a real Nextflow home.** pytest isolates the site
   in `tests/conftest.py`; Spock tests use temp directories; end-to-end runs set `NXF_HOME`,
   `NXF_PLUGINS_DIR` and a scratch work directory. A managed run's database goes to HyperShell's
   user library under `$HOME`, so an end-to-end run also sets `HOME` to a scratch directory (or
   `hypershell.database` to a scratch file).

## Conventions

- Groovy: `@CompileStatic` everywhere, 4-space indent, single quotes, `[HYPERSHELL]` log prefix,
  Java 17 language level. Python: 3.11+, type hints, 120 columns, single quotes.
- SPDX header on every source file (`SPDX-FileCopyrightText: 2026 Geoffrey Lentner`,
  `SPDX-License-Identifier: Apache-2.0`).
- Docstrings say why, and what a caller can rely on.
- Commits: `[category] Imperative summary` (`feature`, `fix`, `docs`, `test`, `ci`, `design`,
  `release`, …), a body that says why. **No `Co-Authored-By` or other trailers.**
- A user-visible change updates `README.md` in the same commit; a design change updates
  `DESIGN.md`.
- `.security/` (gitignored) holds unremediated weaknesses, never the public tree.
