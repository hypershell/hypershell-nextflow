# SPDX-FileCopyrightText: 2026 Geoffrey Lentner
# SPDX-License-Identifier: Apache-2.0

"""A real local cluster (`hs cluster --forever`) runs what the bridge submits; status follows it."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Iterator

import pytest

from conftest import site_env, task_spec

pytestmark = pytest.mark.integration

HS = Path(sys.executable).parent / 'hs'


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(('localhost', 0))
        return probe.getsockname()[1]


@pytest.fixture
def cluster(empty, tmp_path) -> Iterator[subprocess.Popen]:
    """A managed-mode cluster as the plugin starts one: forever, no retries, a one-second poll."""
    log = open(tmp_path / 'cluster.log', 'wb')
    process = subprocess.Popen([str(HS), 'cluster', '--forever', '-N', '2', '-Q', '1', '-r', '0', '-w', '1',
                                '-p', str(free_port())], stdin=subprocess.DEVNULL, stdout=log,
                               stderr=subprocess.STDOUT, env=site_env(), cwd=tmp_path, start_new_session=True)
    try:
        yield process
    finally:
        for sig, wait in ((signal.SIGTERM, 15), (signal.SIGKILL, 15)):
            if process.poll() is not None:
                break
            try:
                os.killpg(process.pid, sig)
            except ProcessLookupError:
                break
            try:
                process.wait(timeout=wait)
            except subprocess.TimeoutExpired:
                pass
        log.close()
        if process.poll() is None:  # pragma: no cover - never leave it running
            process.kill()


def wait_for(check: Callable[[], Any], seconds: float, what: str, cluster: subprocess.Popen) -> Any:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if value := check():
            return value
        assert cluster.poll() is None, f'the cluster exited ({cluster.returncode}) while waiting for {what}'
        time.sleep(0.25)
    raise AssertionError(f'gave up after {seconds} s waiting for {what}')


def test_a_real_cluster_runs_tasks_and_status_follows(bridge, cluster, tmp_path):
    marker = tmp_path / 'ran'
    ok, bad = bridge.call('submit', tasks=[
        task_spec(f'echo done > {marker} # the rest is not a comment', tags={'nf_run': 'real'}),
        task_spec('exit 3', tags={'nf_run': 'real'}),
    ])['ids']

    def finished():
        tasks = bridge.call('status', ids=[ok, bad])['tasks']
        return tasks if all(task['completed'] for task in tasks.values()) else None

    tasks = wait_for(finished, 90, 'both tasks to complete', cluster)
    assert tasks[ok]['exit_status'] == 0 and tasks[bad]['exit_status'] == 3
    for task in tasks.values():
        assert task['scheduled'] and task['client_id'] and task['client_host']
        assert task['start_time'] and task['completion_time'] and task['attempt'] == 1
    assert marker.read_text().strip() == 'done'  # the full command ran, '#' included verbatim


def test_cancelling_a_task_a_client_holds_reports_it_in_flight(bridge, cluster):
    (sleeper,) = bridge.call('submit', tasks=[task_spec('sleep 30', tags={'nf_run': 'held'})])['ids']

    def taken():
        return bridge.call('status', ids=[sleeper])['tasks'][sleeper]['client_id']

    wait_for(taken, 90, 'a client to take the task', cluster)
    assert bridge.call('cancel', run='held') == {'cancelled': 1, 'in_flight': [sleeper]}
    task = bridge.call('status', ids=[sleeper])['tasks'][sleeper]
    assert task['completed'] and task['exit_status'] == -1
