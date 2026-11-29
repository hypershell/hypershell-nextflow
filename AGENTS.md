# AGENTS.md

Guidance for agents (and people) working **on** this repository. `CLAUDE.md` is a symlink to this
file. `README.md` is the user's view; § Invariants below are the rules the design rests on;
`ROADMAP.md` and `issues/` are the work ahead; `spec/spike-0.1.0/DESIGN.md` is the frozen record of
how 0.1.0 was built and why. When this file and the code disagree, the code is ground truth: fix
this file.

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
bin/throwaway.sh              A disposable Nextflow + HyperShell site for end-to-end runs
```

The plugin is coupled to HyperShell: it follows HyperShell's releases, and much of its roadmap waits
on them. `ROADMAP.md` names, for each entry, the HyperShell seed and release it waits on.

## Commands

```sh
export JAVA_HOME=<a JDK 21>     # the build's toolchain; Nextflow itself runs on 17+
make test                       # ./gradlew test  (Spock, ~15 s)
make test-bridge                # uv run pytest   (~7 s, starts a real hs cluster)
make validate                   # the validation pipeline in a throwaway site (needs `nextflow`)
make verify                     # all three: the factory's gate
make install                    # into $NXF_PLUGINS_DIR, else $NXF_HOME/plugins, else ~/.nextflow/plugins
```

`make validate` finds Nextflow on the `PATH`, or through `NEXTFLOW` (the launcher's path); `NXF_VER`
picks the Nextflow line. Set `NXF_FRAMEWORK_CACHE` to share Nextflow's downloaded framework between
runs (default `~/.nextflow/framework`).

## Factory

This repo is built by the spec-driven factory: GOAL → PLAN/TECH → build → blind review → publish.
The method and the skills live in the operator's KB (`method/agentic-engineering.md`,
`skill/code-*.md`). The cycle's records live here: `spec/{slug}/` for work in flight, `issues/` and
`ROADMAP.md` for deferred work. Inside this repo, its own rules win.

### Profile

| Key | Value |
|---|---|
| base | `main`, the branch every cycle starts from and lands on |
| branches | `feature/{slug}`, `fix/{slug}`: the prefix per GOAL `kind`; the set is open |
| commit categories | `[feature]`, `[fix]`, `[perf]`, `[docs]`, `[test]`, `[ci]`, `[design]`, `[release]`, and new lowercase categories where one fits. Branch commits take the GOAL's `kind` verbatim (an open set); landing subjects use these categories |
| branch commits | `[{kind}] Build {slug} P<n>`, a body that says why; no `Co-Authored-By` or other trailers |
| landing | `squash-pr`: one PR per cycle into `main`, squashed on merge, subject `[category] Imperative summary` |
| ci | `gh pr checks` must be green before landing: the `CI` workflow's Bridge (Python 3.11–3.13) and Plugin (Java 17/21 × Nextflow 25.10, 26.04, 26.10) jobs |
| setup | `uv sync && ./gradlew assemble`, with `JAVA_HOME` naming a JDK 21 |
| verify | `make verify`: `make test` (Spock), `make test-bridge` (pytest), then `make validate` (the validation pipeline through `bin/throwaway.sh`). Red is a non-zero exit from any of the three; warnings (Gradle deprecations included) don't count. No baseline file |
| throwaway environment | `bin/throwaway.sh <cmd…>` (contract below) |
| coupled core | `bridge.py` with `Bridge.groovy` (§ Invariants 4: one protocol, two ends); `HyperShellService.groovy` with `HyperShellTaskHandler.groovy` and `ExitStatus.groovy` (the status map and what a handler concludes from it) |
| same-commit rules | see § Conventions |
| high-blast-radius paths | see § Invariants |
| security lane | on: undisclosed security findings go to gitignored `.security/`, never `issues/` |
| release | see Release recipe (`release.trigger`) |

- `push`: by PR into `main`; no freeze window.
- `build environment`: a JDK 21 for the build (Gradle 8.14 refuses newer); `uv`; a Nextflow
  launcher ≥ 25.10 for `make validate`. Gradle and uv fetch dependencies on first use, and Gradle
  writes `~/.gradle`, so a sandboxed session runs the build with its sandbox off.
- `scratch`: `.local/` (gitignored), for logs, probes and tools a resumable step depends on.

### Release recipe

```yaml
release:
  trigger: on-demand
  version:
    source: build.gradle version
    scheme: semver
    tag_format: "{v}"
    prerelease_syntax: '^\d+\.\d+\.\d+-(alpha|beta|rc)\.\d+$'
    propose_next: by-kind
  bump:
    lock: uv lock
    lockstep: []
    files: [build.gradle, pyproject.toml, uv.lock, CHANGELOG.md, README.md, examples/allocation.config,
            examples/elastic.config, validation/nextflow.config, .github/workflows/ci.yml]
    diff_rule: only the version string, the lockfile's own entry, and CHANGELOG.md's `(unreleased)` heading becoming the release date
    subject: "[release] Version {v}"
  gate: [make verify, NXF_VER=26.10.7 make validate, ./gradlew assemble]
  tag:
    message: "Release {v}"
    signed: true
  notes: git-log-by-category
  modes:
    release:
      base: main
      prerelease: forbidden
      final: true
      inputs: []
      work_branch: in-place
      branch_ops: []
      merge_into: none
      tag_on: bump
      back_merge_into: none
      push: [HEAD:main, "{v}"]
      publish: make release
  post_verify:
    - NXF_HOME="$(mktemp -d)" nextflow plugin install nf-hypershell@{v}
    - gh run list --branch main --limit 1
  caveats:
    registry: "`make release` runs Gradle's `releasePlugin` against the Nextflow plugin registry with `NPR_API_KEY` (and `NPR_API_URL`) from the gitignored `.env`; the registry entry must be claimed by the maintainer before the first release."
    hypershell-floor: "a release states the HyperShell range it supports: `MINIMUM` in bridge.py, the README's requirement and CI's install line move together (§ Conventions)."
  clean_paths: [build/, .gradle/]
```

### Throwaway environment

`bin/throwaway.sh <cmd…>` runs `<cmd…>` against a disposable Nextflow and HyperShell site. It:

1. runs from the repo or worktree root;
2. creates a fresh state directory and removes it on every exit path;
3. redirects all app state (`HOME`, so HyperShell's user library and a managed run's database;
   `NXF_HOME`; `NXF_PLUGINS_DIR`; the work directory) into that directory, and drops every
   inherited `HYPERSHELL_*` variable, so real data is never touched. Only Nextflow's downloaded
   framework is shared, read-mostly, through `NXF_FRAMEWORK_CACHE`;
4. runs the command inside it, so relative writes can't reach the worktree;
5. exercises the current tree: it builds the plugin from source and installs it into the
   throwaway plugins directory, and syncs the repo's uv environment, every run;
6. pins tool discovery back to the repo: the repo's `.venv/bin` (`hs`) first on `PATH`, then
   `NEXTFLOW`'s directory if set; `REPO_ROOT` and `NF_HYPERSHELL_VERSION` are exported;
7. writes its own output to stderr and passes the command's exit status through.

### Where deferred work goes

A pass that decides not to fix something records it, and the destination is fixed:

| Home | Holds | Written by |
|---|---|---|
| `issues/{slug}.md` | deferred code work, from the `ISSUE.md` template, `status: unshaped`, `lane: public` | whoever defers it |
| `ROADMAP.md` | the ordered index: one entry per issue, its `**Seed:**` pointing at the `issues/` file | whoever defers it |
| `.security/issues/{slug}.md`, `.security/ROADMAP.md` | undisclosed security findings (gitignored) | whoever defers it |
| `spec/{slug}/` | work in flight | the lifecycle skills |
| the KB inbox | harness friction ("was this the skill's fault?"), as `friction` lines; never code follow-ups | the lifecycle skills |

Work that HyperShell itself must do is seeded in the HyperShell repo's `issues/`, never here; the
plugin's seed for the follow-up names it under *Waits on*.

An `issues/` seed is a candidate, not a contract. The feature step promotes it into
`spec/{slug}/GOAL.md`, and that is where appetite, non-goals and R-IDs get negotiated. A seed is
never copied into a GOAL verbatim.

## Invariants

The gate for every plan and the footgun list for every review. A plan walks only the sections its
change touches. A review grades every violation of a numbered section, lettered subsections
included, as CRITICAL; a violation of § Conventions is HIGH. The decisions cited are in
`spec/spike-0.1.0/DESIGN.md`.

### High-blast-radius paths (human gate)

A CONFIRMED finding in any of these files needs a human decision before the cycle lands; a plan
touching one always runs research. The list only widens: when code moves, add the new home and
never remove the old entry. Skills and templates cite this list and never copy it.

- `src/main/resources/org/hypershell/nextflow/bridge.py`
- `src/main/groovy/org/hypershell/nextflow/Bridge.groovy`
- `src/main/groovy/org/hypershell/nextflow/ManagedCluster.groovy`
- `src/main/groovy/org/hypershell/nextflow/HyperShellTaskHandler.groovy`
- `src/main/groovy/org/hypershell/nextflow/ExitStatus.groovy`
- `src/main/groovy/org/hypershell/nextflow/TaskLaunch.groovy`

### 1. Status and completion (`HyperShellTaskHandler.groovy`, `HyperShellService.groovy`, `ExitStatus.groovy`) — read before touching [human gate]

- **A status check never throws.** `checkIfRunning` and `checkIfCompleted` catch everything:
  Nextflow kills and fails a task whose check throws. A bridge outage makes rows stale, not tasks
  failed; handlers fall back to `.exitcode`.
- **`.exitcode` is the authority on how a task ended; the row is the authority on when to look.**
  Never complete a task with success from HyperShell's row alone. Never map a negative HyperShell
  status to 0 (`ExitStatus`).
- A row that a status refresh no longer finds is dropped from the map at once, never served from an
  earlier sighting (decision 3).

### 2. Submission (`HyperShellService.groovy`, `bridge.py`)

- Every handler handed to the submitter gets exactly one answer, `onSubmitted` or
  `onSubmitFailed`, whatever goes wrong; one left in `NEW` holds Nextflow's monitor open forever
  (decision 2).
- A retried submit request never inserts twice: each request carries its batch token as the
  `nf_batch` tag, and a token already in the database returns those rows' ids (decision 2).

### 3. Retries

- **Nextflow owns retries.** Managed clusters run `--max-retries 0`; the bridge cancels HyperShell
  retry rows of Nextflow tasks. Don't add a retry anywhere below Nextflow's `errorStrategy`,
  except the submit-request retry for transient bridge errors.
- Known limitation (recorded, not fixed): the retry-row cancel is only a safety net →
  `issues/never-retry-flag.md`

### 4. HyperShell access and the bridge (`Bridge.groovy`, `bridge.py`) — read before touching [human gate]

- **All HyperShell access goes through the bridge or the `hs` command.** No JDBC, no queue
  protocol, no parsing of `hs` output for data. The bridge imports `hypershell` only inside
  `load_hypershell()`, after it has isolated stdout (protocol only) — keep both true.
- **The bridge protocol is versioned.** Change it on both ends in one commit, keep `PROTOCOL`
  equal on both, and keep the spec in `bridge.py`'s docstring current. A new HyperShell API the
  bridge relies on raises the minimum in `bridge.py` (`MINIMUM`) and the README.

### 5. Managed clusters (`ManagedCluster.groovy`) — read before touching [human gate]

- **Managed clusters are isolated.** Their environment drops every inherited `HYPERSHELL_*`
  variable and points at the run's own `config.toml`; one cluster per run directory; the cluster
  is always stopped in `Executor.shutdown()`. Never let two servers share a database.
- The cluster never outlives Nextflow: it runs under the watchdog that holds a pipe from the JVM
  and ends the whole process group when the pipe closes, however the JVM ended (decision 10).
- A managed run's database is its own file, never `main.db`; a file that already exists is refused,
  and the plugin claims the name with an atomic create (decisions 10 and 14).
- Known limitation (recorded, not fixed): the cluster ends with TERM, not a drain →
  `issues/drain-on-sigusr1.md`

### 6. Ownership and cancels (`HyperShellExecutor.groovy`, `bridge.py`)

- Every task carries its owner tag, `nf:<session>`. Every cancel the plugin makes is scoped to its
  own ids, its own `nf_run`, or (at the start of an attached run) its own session's unfinished rows
  from earlier runs (decision 11).
- Known limitation (recorded, not fixed): a tag can't say whether its owner is alive →
  `issues/hold-a-submitter-lease.md`

### 7. Launch and kill (`TaskLaunch.groovy`) — read before touching [human gate]

- The launch command `exec`s Nextflow's wrapper, so HyperShell's signals land on the wrapper and
  its trap; paths are single-quoted (decision 8).
- The kill watcher starts only for the wrapper's main entry and holds none of its descriptors
  (decision 9).
- Known limitation (recorded, not fixed): kill reaches a running task only through the work
  directory → `issues/kill-through-server.md`

### 8. Compatibility (`build.gradle`)

- **Compile against the minimum.** `nextflowVersion` in `build.gradle` is both the API you
  compile against and `Plugin-Requires`. Use nothing newer (e.g. `hints`, 26.04). CI runs every
  stable line from it up.

### 9. Tests

- **Tests never touch a real HyperShell site or a real Nextflow home.** pytest isolates the site
  in `tests/conftest.py`; Spock tests use temp directories; end-to-end runs set `NXF_HOME`,
  `NXF_PLUGINS_DIR` and a scratch work directory. A managed run's database goes to HyperShell's
  user library under `$HOME`, so an end-to-end run also sets `HOME` to a scratch directory (or
  `hypershell.database` to a scratch file). `bin/throwaway.sh` does all of this.

### Conventions (same-commit rules)

- Groovy: `@CompileStatic` everywhere, 4-space indent, single quotes, `[HYPERSHELL]` log prefix,
  Java 17 language level. Python: 3.11+, type hints, 120 columns, single quotes.
- SPDX header on every source file (`SPDX-FileCopyrightText: 2026 Geoffrey Lentner`,
  `SPDX-License-Identifier: Apache-2.0`).
- Docstrings say why, and what a caller can rely on.
- Commits: `[category] Imperative summary` (`feature`, `fix`, `docs`, `test`, `ci`, `design`,
  `release`, …), a body that says why. **No `Co-Authored-By` or other trailers.**
- A user-visible change updates `README.md` in the same commit; a design change updates
  § Invariants in the same commit (`spec/spike-0.1.0/DESIGN.md` is frozen; it is never edited).
- `.security/` (gitignored) holds unremediated weaknesses, never the public tree.
- The version moves in every file the release recipe's `bump.files` names, in one commit.
- The supported HyperShell range moves together: `MINIMUM` in `bridge.py`, the README's
  requirement, `pyproject.toml`'s dev dependency and CI's install line.
- No spec R#/P# ids in source code.
- Point to a rule; don't restate it. A rule restated in N places is a same-commit obligation in all N.
- This is a public repo: no site accounts, allocations, user names or home paths in its files,
  commits, issues or PRs.
