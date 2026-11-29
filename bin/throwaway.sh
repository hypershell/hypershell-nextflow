#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Geoffrey Lentner
# SPDX-License-Identifier: Apache-2.0
#
# throwaway.sh <cmd...>: run <cmd...> against a disposable Nextflow and HyperShell site, with this
# tree's plugin installed in it. AGENTS.md § Throwaway environment is the contract it keeps.
#
# Run from the repo (or a worktree) root, with JAVA_HOME naming a JDK 21. It:
#   - builds this tree and installs the plugin into the throwaway plugins directory;
#   - points HOME, NXF_HOME, NXF_PLUGINS_DIR and the work directory into a fresh temporary
#     directory, drops every inherited HYPERSHELL_* variable, and removes it all on exit;
#   - shares only Nextflow's downloaded framework (read-mostly, keyed by version) through
#     NXF_FRAMEWORK_CACHE, default ~/.nextflow/framework, so a run does not fetch it again;
#   - puts the repo's own uv environment (`hs`) first on PATH, and NEXTFLOW's directory if set.
# Inside, REPO_ROOT names the tree and NF_HYPERSHELL_VERSION the plugin's version. The helper's
# own output goes to stderr; the command's exit status is passed through.

set -euo pipefail

say() { printf 'throwaway: %s\n' "$*" >&2; }

[[ $# -gt 0 ]] || { say 'usage: bin/throwaway.sh <cmd...>'; exit 2; }
[[ -f build.gradle && -f bin/throwaway.sh ]] || { say 'run from the repo or worktree root'; exit 2; }
[[ -n "${JAVA_HOME:-}" ]] || { say 'set JAVA_HOME to a JDK 21 (the build toolchain)'; exit 2; }

REPO_ROOT=$(pwd -P)
NF_HYPERSHELL_VERSION=$(sed -n "s/^version = '\(.*\)'$/\1/p" build.gradle)
[[ -n "$NF_HYPERSHELL_VERSION" ]] || { say 'no version in build.gradle'; exit 2; }
FRAMEWORK_CACHE=${NXF_FRAMEWORK_CACHE:-$HOME/.nextflow/framework}

STATE=$(mktemp -d "${TMPDIR:-/tmp}/nf-hypershell-throwaway.XXXXXX")
cleanup() { rm -rf "$STATE"; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$STATE/home" "$STATE/nxf-home" "$STATE/plugins" "$STATE/run" "$FRAMEWORK_CACHE"
ln -s "$FRAMEWORK_CACHE" "$STATE/nxf-home/framework"

# The current tree, every time: the hs that tests run is the repo's own environment, and the
# plugin is built from source into this site only. Both use the caller's caches.
say "state in $STATE"
uv sync --quiet >&2
NXF_PLUGINS_DIR="$STATE/plugins" ./gradlew --quiet install >&2

for name in $(compgen -e); do
    [[ $name == HYPERSHELL_* ]] && unset "$name"
done

export REPO_ROOT NF_HYPERSHELL_VERSION
export HOME="$STATE/home"
export NXF_HOME="$STATE/nxf-home"
export NXF_PLUGINS_DIR="$STATE/plugins"
export NXF_WORK="$STATE/run/work"
export PATH="$REPO_ROOT/.venv/bin:${NEXTFLOW:+$(dirname "$NEXTFLOW"):}$PATH"

cd "$STATE/run"
set +e
"$@"
status=$?
set -e
say "exit $status"
exit "$status"
