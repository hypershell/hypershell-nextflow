# SPDX-FileCopyrightText: 2026 Geoffrey Lentner
# SPDX-License-Identifier: Apache-2.0

"""
Test fixtures for the bridge.

HyperShell reads its configuration once, when it is first imported, so the whole session runs
against one throwaway site chosen here, before anything imports it: every HYPERSHELL_* variable is
removed and the site, configuration file and database are pointed at a temporary directory. The
user's own configuration is never read or written. The bridge under test runs as a real
subprocess (`python -P bridge.py`) with an environment that holds only these variables and the
basics (PATH, HOME, ...); this process opens the same database through HyperShell to check what
the bridge wrote.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Iterator

for _name in [name for name in os.environ if name.startswith('HYPERSHELL_')]:
    del os.environ[_name]

SITE = Path(tempfile.mkdtemp(prefix='nfhs-'))
os.environ['HYPERSHELL_SITE'] = str(SITE)
os.environ['HYPERSHELL_CONFIG_FILE'] = str(SITE / 'config.toml')  # only this file is read
os.environ['HYPERSHELL_DATABASE_FILE'] = str(SITE / 'task.db')

import pytest  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
BRIDGE = ROOT / 'src' / 'main' / 'resources' / 'org' / 'hypershell' / 'nextflow' / 'bridge.py'
BASICS = ('PATH', 'HOME', 'USER', 'LOGNAME', 'TMPDIR', 'LANG', 'LC_ALL', 'SYSTEMROOT')


def pytest_sessionfinish(session, exitstatus):
    shutil.rmtree(SITE, ignore_errors=True)


def site_env(**extra: str) -> dict[str, str]:
    """A clean environment for a child process: the basics and the isolated site, nothing else."""
    env = {name: os.environ[name] for name in BASICS if name in os.environ}
    env.update({name: value for name, value in os.environ.items() if name.startswith('HYPERSHELL_')})
    env.update(extra)
    return env


class BridgeProcess:
    """A running bridge, driven one request at a time. Every line it writes must be JSON."""

    def __init__(self, env: dict[str, str] | None = None, stderr: Path | None = None) -> None:
        self.stderr_path = stderr or Path(tempfile.mkstemp(prefix='bridge-', suffix='.log', dir=SITE)[1])
        self._stderr = open(self.stderr_path, 'wb')
        self.process = subprocess.Popen([sys.executable, '-P', str(BRIDGE)], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=self._stderr, env=env or site_env(),
                                        cwd=SITE)
        self.next_id = 0
        self.lines: list[str] = []

    def send_line(self, line: bytes) -> dict[str, Any]:
        assert self.process.stdin and self.process.stdout
        self.process.stdin.write(line if line.endswith(b'\n') else line + b'\n')
        self.process.stdin.flush()
        reply = self.process.stdout.readline()
        assert reply, f'bridge closed its output; stderr:\n{self.stderr()}'
        text = reply.decode('utf-8')
        self.lines.append(text)
        return json.loads(text)  # every protocol line parses, or the test fails here

    def request(self, op: str, **args: Any) -> dict[str, Any]:
        self.next_id += 1
        response = self.send_line(json.dumps({'id': self.next_id, 'op': op, **args}).encode())
        assert response['id'] == self.next_id
        return response

    def call(self, op: str, **args: Any) -> dict[str, Any]:
        """The result of a request that must succeed."""
        response = self.request(op, **args)
        assert response['ok'], response
        return response['result']

    def fail(self, op: str, **args: Any) -> dict[str, Any]:
        """The failure of a request that must fail."""
        response = self.request(op, **args)
        assert not response['ok'], response
        assert set(response) == {'id', 'ok', 'kind', 'error'}
        return response

    def stderr(self) -> str:
        if not self._stderr.closed:
            self._stderr.flush()
        return self.stderr_path.read_text(errors='replace')

    def close(self, timeout: float = 15) -> int:
        """End input and wait; returns the exit status. Anything left on stdout must be JSON too."""
        if self.process.stdin and not self.process.stdin.closed:
            self.process.stdin.close()
        try:
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        rest = self.process.stdout.read() if self.process.stdout else b''
        for line in (rest or b'').decode().splitlines():
            json.loads(line)
        self._stderr.close()
        return self.process.returncode


@pytest.fixture(scope='session')
def bridge() -> Iterator[BridgeProcess]:
    """One bridge for the session, as the plugin runs one per Nextflow run."""
    process = BridgeProcess()
    process.call('hello', protocol=1)
    yield process
    assert process.close() == 0


@pytest.fixture
def new_bridge() -> Iterator[Any]:
    """Start bridges with a given environment; every one is closed after the test."""
    started: list[BridgeProcess] = []

    def start(env: dict[str, str] | None = None) -> BridgeProcess:
        process = BridgeProcess(env=env)
        started.append(process)
        return process

    yield start
    for process in started:
        if process.process.poll() is None:
            process.close()


@pytest.fixture
def hs():
    """HyperShell in this process, against the same site, with a clean session after each use."""
    from types import SimpleNamespace
    from hypershell.data import ensuredb
    from hypershell.data.core import Session, engine
    from hypershell.data import model
    ensuredb()
    yield SimpleNamespace(Session=Session, Task=model.Task, Zone=model.Zone, model=model, engine=engine)
    Session.rollback()
    Session.remove()


@pytest.fixture
def empty(hs):
    """Start the test with no tasks."""
    hs.Session.query(hs.Task).delete()
    hs.Session.commit()
    hs.Session.remove()
    return hs


def task_spec(args: str = 'echo hello', **fields: Any) -> dict[str, Any]:
    return {'args': args, 'tags': None, 'zone': None, 'cores': None, 'memory': None, 'timeout': None, **fields}
