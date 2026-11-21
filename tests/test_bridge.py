# SPDX-FileCopyrightText: 2026 Geoffrey Lentner
# SPDX-License-Identifier: Apache-2.0

"""The bridge as the plugin runs it: a subprocess speaking JSON lines against a temporary site."""

from __future__ import annotations

import json
import platform
import time
import uuid
from datetime import datetime, timedelta

import pytest

from conftest import SITE, site_env, task_spec

pytestmark = pytest.mark.integration


def rows(hs, ids):
    """The task rows for `ids`, by id, read fresh."""
    hs.Session.remove()
    found = {task.id: task for task in hs.Session.query(hs.Task).filter(hs.Task.id.in_(ids))}
    return [found.get(id) for id in ids]


def complete(hs, id, exit_status=0, client_host='node-1'):
    """Mark a task done as a client would have reported it."""
    now = datetime.now().astimezone()
    hs.Task.update(id, schedule_time=now - timedelta(seconds=5), client_id=str(uuid.uuid4()),
                   client_host=client_host, start_time=now - timedelta(seconds=4), completion_time=now,
                   exit_status=exit_status)
    hs.Session.remove()


def count(hs):
    hs.Session.remove()
    return hs.Session.query(hs.Task).count()


# -------------------------------------------------------------------------------------------------
# hello and ping


def test_hello_reports_the_site(bridge):
    from hypershell import __version__
    result = bridge.call('hello', protocol=1)
    assert result == {'protocol': 1, 'hypershell': __version__, 'python': platform.python_version(),
                      'provider': 'sqlite', 'database': str(SITE / 'task.db'), 'site': str(SITE)}


def test_ping(bridge):
    assert bridge.call('ping') == {}


def test_protocol_mismatch_is_a_request_error(bridge):
    for protocol in (2, 0, '1', None, True):
        failure = bridge.fail('hello', protocol=protocol)
        assert failure['kind'] == 'request' and 'protocol 1' in failure['error']
    assert bridge.fail('hello')['kind'] == 'request'


def test_unknown_op_and_arguments(bridge):
    assert bridge.fail('frobnicate')['kind'] == 'request'
    assert bridge.fail('ping', extra=1)['kind'] == 'request'
    assert bridge.fail('status', ids=[], extra=1)['kind'] == 'request'


@pytest.mark.parametrize('line', [b'not json', b'', b'   ', b'[1, 2]', b'"text"', b'{"op": "ping"}',
                                  b'{"id": "7", "op": "ping"}', b'{"id": 1.5, "op": "ping"}',
                                  b'{"id": true, "op": "ping"}', b'\xff\xfe{}', b'{"id": 3, "op": "ping"'])
def test_a_malformed_line_gets_a_null_id_and_the_loop_goes_on(bridge, line):
    response = bridge.send_line(line)
    assert response['id'] is None and response['ok'] is False and response['kind'] == 'request'
    assert bridge.call('ping') == {}


def test_a_missing_op_keeps_the_id(bridge):
    response = bridge.send_line(b'{"id": 99}')
    assert response == {'id': 99, 'ok': False, 'kind': 'request', 'error': response['error']}


# -------------------------------------------------------------------------------------------------
# submit


def test_submit_returns_ids_in_order_and_writes_the_rows(bridge, empty):
    hs = empty
    tasks = [
        task_spec('cd /work/ab/cdef && exec bash .command.run > .command.log 2>&1 # not a comment',
                  tags={'nf_run': 'run-1', 'nf_name': 'ALIGN (sample 1)', 'nf_process': 'NFCORE:RNASEQ:ALIGN',
                        'nf_hash': 'ab/cdef12', 'nf_attempt': 1, 'flag': True, 'ratio': 0.5},
                  zone='gpu', cores=4, memory=8 * 1024**3, timeout=3600),
        task_spec('echo two', zone='default'),
        task_spec('  echo three  '),
    ]
    ids = bridge.call('submit', tasks=tasks)['ids']
    assert len(ids) == 3 and len(set(ids)) == 3
    assert all(str(uuid.UUID(id)) == id for id in ids)
    first, second, third = rows(hs, ids)
    assert first.args == 'cd /work/ab/cdef && exec bash .command.run > .command.log 2>&1 # not a comment'
    assert first.tag == {'nf_run': 'run-1', 'nf_name': 'ALIGN (sample 1)', 'nf_process': 'NFCORE:RNASEQ:ALIGN',
                         'nf_hash': 'ab/cdef12', 'nf_attempt': 1, 'flag': True, 'ratio': 0.5}
    assert first.zone == hs.model.zone_id('gpu')
    assert hs.Zone.from_id(first.zone).name == 'gpu'
    assert (first.cores, first.memory, first.timeout) == (4, 8 * 1024**3, 3600)
    assert first.source == hs.model.DIRECT_SOURCE_ID
    assert first.schedule_time is None and first.attempt == 1 and first.retried is False
    assert second.zone is None and third.zone is None
    assert second.tag == {} and (second.cores, second.memory, second.timeout) == (None, None, None)
    assert third.args == 'echo three'
    assert first.group == second.group == third.group


def test_submit_nothing(bridge, empty):
    assert bridge.call('submit', tasks=[]) == {'ids': [], 'replayed': False}
    assert count(empty) == 0


def test_submit_past_the_sqlite_variable_limit(bridge, empty):
    tasks = [task_spec(f'echo {n}', tags={'nf_run': 'many', 'n': n}) for n in range(1234)]
    ids = bridge.call('submit', tasks=tasks)['ids']
    assert len(ids) == 1234 and len(set(ids)) == 1234
    assert count(empty) == 1234
    found = rows(empty, ids[:3] + ids[-3:])
    assert [task.args for task in found] == ['echo 0', 'echo 1', 'echo 2', 'echo 1231', 'echo 1232', 'echo 1233']
    status = bridge.call('status', ids=ids)
    assert len(status['tasks']) == 1234 and status['missing'] == []


@pytest.mark.parametrize('bad', [
    {'args': ''}, {'args': '   '}, {'args': 'echo a\necho b'}, {'args': 'echo a\rb'}, {'args': 'echo \x00'},
    {'args': None}, {'args': 7},
    {'tags': {'group': 2}}, {'tags': {'cores': 2}}, {'tags': {'memory': '1G'}}, {'tags': {'timeout': 5}},
    {'tags': {'': 'x'}}, {'tags': {' ': 'x'}}, {'tags': {'k': None}}, {'tags': {'k': [1]}}, {'tags': {'k': {}}},
    {'tags': ['k']}, {'tags': 'k:v'},
    {'zone': 7}, {'zone': ''}, {'zone': 'bad\tzone'}, {'zone': 'z' * 300},
    {'cores': 0}, {'cores': -1}, {'cores': 1.5}, {'cores': True}, {'cores': '2'},
    {'memory': 0}, {'memory': '1G'}, {'timeout': -5}, {'timeout': 1.0},
    {'unknown': 1},
])
def test_a_bad_task_is_refused_and_nothing_is_written(bridge, empty, bad):
    tasks = [task_spec('echo good'), {**task_spec('echo bad'), **bad}, task_spec('echo good again')]
    failure = bridge.fail('submit', tasks=tasks)
    assert failure['kind'] == 'request' and 'task 1' in failure['error']
    assert count(empty) == 0


@pytest.mark.parametrize('tasks', [None, 'echo', {'args': 'echo'}, ['echo']])
def test_bad_task_lists_are_refused(bridge, empty, tasks):
    assert bridge.fail('submit', tasks=tasks)['kind'] == 'request'
    assert count(empty) == 0


# -------------------------------------------------------------------------------------------------
# status


def test_status_of_new_and_missing_tasks(bridge, empty):
    ids = bridge.call('submit', tasks=[task_spec('echo a'), task_spec('echo b')])['ids']
    ghost = str(uuid.uuid4())
    result = bridge.call('status', ids=[*ids, ghost, ids[0]])
    assert result['missing'] == [ghost] and result['retries_cancelled'] == 0
    assert set(result['tasks']) == set(ids)
    for row in result['tasks'].values():
        assert row == {'scheduled': False, 'client_id': None, 'client_host': None, 'completed': False,
                       'exit_status': None, 'start_time': None, 'completion_time': None, 'attempt': 1}


def test_status_keys_are_the_ids_as_sent(bridge, empty):
    (id,) = bridge.call('submit', tasks=[task_spec()])['ids']
    shouted = id.upper()
    assert list(bridge.call('status', ids=[shouted])['tasks']) == [shouted]


def test_status_after_completion(bridge, empty):
    ok, bad = bridge.call('submit', tasks=[task_spec('true'), task_spec('false')])['ids']
    complete(empty, ok, 0)
    complete(empty, bad, 3, client_host='node-2')
    tasks = bridge.call('status', ids=[ok, bad])['tasks']
    assert tasks[ok]['completed'] and tasks[ok]['scheduled'] and tasks[ok]['exit_status'] == 0
    assert tasks[bad]['exit_status'] == 3 and tasks[bad]['client_host'] == 'node-2'
    assert str(uuid.UUID(tasks[bad]['client_id'])) == tasks[bad]['client_id']
    start = datetime.fromisoformat(tasks[ok]['start_time'])
    end = datetime.fromisoformat(tasks[ok]['completion_time'])
    assert start.tzinfo is not None and end.tzinfo is not None
    assert timedelta(seconds=3) < end - start < timedelta(seconds=5)
    assert abs(end - datetime.now().astimezone()) < timedelta(minutes=1)


def test_status_refuses_malformed_ids(bridge):
    for ids in (['not-a-uuid'], [7], [None], 'abc', None):
        assert bridge.fail('status', ids=ids)['kind'] == 'request'
    assert bridge.call('status', ids=[]) == {'tasks': {}, 'missing': [], 'retries_cancelled': 0}


def make_retry(hs, failed_id, *, complete_retry=None):
    """Fail `failed_id` and give it a HyperShell retry row, as the server's scheduler would."""
    original = hs.Task.from_id(failed_id, caching=False)
    retry = hs.Task.new(args=original.args, attempt=original.attempt + 1, tag=dict(original.tag),
                        group=original.group, parse_inline=False, previous_id=original.id)
    hs.Task.add(retry)
    retry_id = retry.id
    hs.Session.remove()
    complete(hs, failed_id, 1)
    hs.Task.update(failed_id, retried=True, next_id=retry_id)
    hs.Session.remove()
    if complete_retry is not None:
        complete(hs, retry_id, complete_retry)
    return retry_id


def test_hypershell_retries_are_cancelled(bridge, empty):
    hs = empty
    first, second = bridge.call('submit', tasks=[task_spec('false'), task_spec('false')])['ids']
    retry = make_retry(hs, first)
    # A chain: the retry of `second` failed too and was itself retried.
    retry_a = make_retry(hs, second)
    retry_b = make_retry(hs, retry_a)
    result = bridge.call('status', ids=[first, second])
    assert result['retries_cancelled'] == 2
    assert result['tasks'][first]['exit_status'] == 1 and result['tasks'][first]['completed']
    cancelled, done, last = rows(hs, [retry, retry_a, retry_b])
    assert cancelled.exit_status == hs.model.CANCEL_STATUS and cancelled.completion_time is not None
    assert done.exit_status == 1
    assert last.exit_status == hs.model.CANCEL_STATUS
    # Once cancelled, they are not counted again.
    assert bridge.call('status', ids=[first, second])['retries_cancelled'] == 0


def test_a_finished_retry_is_left_alone(bridge, empty):
    (first,) = bridge.call('submit', tasks=[task_spec('false')])['ids']
    retry = make_retry(empty, first, complete_retry=0)
    assert bridge.call('status', ids=[first])['retries_cancelled'] == 0
    assert rows(empty, [retry])[0].exit_status == 0


# -------------------------------------------------------------------------------------------------
# cancel


def test_cancel_by_ids(bridge, empty):
    hs = empty
    waiting, running, finished = bridge.call('submit', tasks=[task_spec(), task_spec(), task_spec()])['ids']
    client = str(uuid.uuid4())
    hs.Task.update(running, schedule_time=datetime.now().astimezone(), client_id=client, client_host='n1')
    hs.Session.remove()
    complete(hs, finished, 0)
    ghost = str(uuid.uuid4())
    result = bridge.call('cancel', ids=[waiting, running, finished, ghost])
    assert result == {'cancelled': 2, 'in_flight': [running]}
    a, b, c = rows(hs, [waiting, running, finished])
    assert a.exit_status == b.exit_status == hs.model.CANCEL_STATUS
    assert c.exit_status == 0
    status = bridge.call('status', ids=[waiting, running])['tasks']
    assert status[waiting]['completed'] and status[waiting]['exit_status'] == -1
    # Cancelling again finds nothing unfinished.
    assert bridge.call('cancel', ids=[waiting, running]) == {'cancelled': 0, 'in_flight': []}


def test_cancel_by_run(bridge, empty):
    hs = empty
    mine = [task_spec(f'echo {n}', tags={'nf_run': 'session-a', 'nf_attempt': 1}) for n in range(3)]
    theirs = [task_spec('echo other', tags={'nf_run': 'session-b'}), task_spec('echo untagged')]
    ids = bridge.call('submit', tasks=mine + theirs)['ids']
    complete(hs, ids[2], 0)
    result = bridge.call('cancel', run='session-a')
    assert result == {'cancelled': 2, 'in_flight': []}
    states = [task.exit_status for task in rows(hs, ids)]
    assert states == [-1, -1, 0, None, None]


def test_cancel_by_run_past_the_chunk_size(bridge, empty):
    ids = bridge.call('submit', tasks=[task_spec(f'echo {n}', tags={'nf_run': 'big'}) for n in range(1100)])['ids']
    assert bridge.call('cancel', run='big')['cancelled'] == 1100
    assert bridge.call('cancel', ids=ids)['cancelled'] == 0


def test_cancel_by_owner_keeps_the_asking_run(bridge, empty):
    hs = empty
    old = [task_spec(f'echo old {n}', tags={'nf': 'session-a', 'nf_run': 'run-1'}) for n in range(3)]
    new = [task_spec('echo new', tags={'nf': 'session-a', 'nf_run': 'run-2'})]
    other = [task_spec('echo other', tags={'nf': 'session-b', 'nf_run': 'run-9'}), task_spec('echo outside')]
    ids = bridge.call('submit', tasks=old + new + other)['ids']
    complete(hs, ids[2], 0)
    assert bridge.call('cancel', owner='session-a', keep_run='run-2') == {'cancelled': 2, 'in_flight': []}
    assert [task.exit_status for task in rows(hs, ids)] == [-1, -1, 0, None, None, None]
    assert bridge.call('cancel', owner='session-a')['cancelled'] == 1   # without keep_run, every run


@pytest.mark.parametrize('args', [{}, {'ids': [], 'run': 'x'}, {'run': ''}, {'run': 5}, {'ids': ['nope']},
                                  {'ids': 'abc'}, {'owner': ''}, {'run': 'x', 'owner': 'y'},
                                  {'run': 'x', 'keep_run': 'y'}, {'owner': 'x', 'keep_run': ''}])
def test_cancel_refuses_bad_arguments(bridge, args):
    assert bridge.fail('cancel', **args)['kind'] == 'request'


def test_cancel_never_overwrites_a_result(bridge, empty, monkeypatch):
    """A row that completes between the read of open rows and the write keeps its result."""
    import importlib.util
    from conftest import BRIDGE
    spec = importlib.util.spec_from_file_location('bridge_module', BRIDGE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    hs = empty
    (id,) = bridge.call('submit', tasks=[task_spec()])['ids']
    lib = module.load_hypershell()
    real_query = lib.Session.query
    state = {'reads': 0}

    class RacingQuery:
        """The read of open ids, after which the task's result lands."""

        def __init__(self, query):
            self.query = query

        def filter(self, *args, **kwargs):
            return RacingQuery(self.query.filter(*args, **kwargs))

        def __iter__(self):
            found = list(self.query)
            complete(hs, id, 0)
            return iter(found)

    def racing_query(*args, **kwargs):
        query = real_query(*args, **kwargs)
        if args and args[0] is lib.Task.id and state['reads'] == 0:
            state['reads'] += 1
            return RacingQuery(query)
        return query

    monkeypatch.setattr(lib.Session, 'query', racing_query)
    done = module.cancel_all(lib, [id])
    monkeypatch.undo()
    assert done == [id]  # it was open when read...
    (row,) = rows(hs, [id])
    assert row.exit_status == 0  # ...but the conditional update left the result alone


# -------------------------------------------------------------------------------------------------
# Batches, clients, signals


def test_a_replayed_batch_returns_the_first_ids(bridge, empty):
    tasks = [task_spec(f'echo {n}', tags={'nf_run': 'r'}) for n in range(3)]
    first = bridge.call('submit', tasks=tasks, batch='b-1')
    assert first['replayed'] is False
    again = bridge.call('submit', tasks=tasks, batch='b-1', replay=True)
    assert again == {'ids': first['ids'], 'replayed': True}
    assert count(empty) == 3
    (row,) = rows(empty, [first['ids'][0]])
    assert row.tag['nf_batch'] == 'b-1' and row.tag['nf_run'] == 'r'


def test_a_batch_token_reused_for_other_tasks_is_refused(bridge, empty):
    bridge.call('submit', tasks=[task_spec('echo a')], batch='b-2')
    assert bridge.fail('submit', tasks=[task_spec('echo b')], batch='b-2', replay=True)['kind'] == 'request'
    assert count(empty) == 1


def test_a_first_attempt_does_not_look_for_its_batch(bridge, empty):
    """Without replay the token is only stored: the same token twice inserts twice (a caller bug, not a retry)."""
    bridge.call('submit', tasks=[task_spec('echo a')], batch='b-3')
    bridge.call('submit', tasks=[task_spec('echo a')], batch='b-3')
    assert count(empty) == 2


def test_tag_selection_compiles_for_postgresql():
    """The run and batch lookups must compile to ->> on PostgreSQL (`.astext` does not exist there)."""
    import importlib.util
    from types import SimpleNamespace
    from sqlalchemy.dialects import postgresql, sqlite
    from conftest import BRIDGE
    spec = importlib.util.spec_from_file_location('bridge_module', BRIDGE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    from hypershell.data.model import Task
    clause = module.tag_equals(SimpleNamespace(Task=Task), 'nf_run', 'abc')
    assert '->>' in str(clause.compile(dialect=postgresql.dialect()))
    assert 'JSON_EXTRACT' in str(clause.compile(dialect=sqlite.dialect())).upper()


@pytest.mark.parametrize('batch', ['', 5, 'x' * 121])
def test_bad_batch_tokens_are_refused(bridge, empty, batch):
    assert bridge.fail('submit', tasks=[task_spec()], batch=batch)['kind'] == 'request'


def test_clients_counts_registrations(bridge, empty):
    result = bridge.call('clients')
    assert set(result) == {'registered', 'connected'}
    assert result['connected'] <= result['registered']


def test_sigint_does_not_end_the_bridge(new_bridge):
    import signal
    process = new_bridge()
    assert process.call('ping') == {}
    process.process.send_signal(signal.SIGINT)
    time.sleep(0.5)
    assert process.call('ping') == {}


# -------------------------------------------------------------------------------------------------
# The process


def test_end_of_input_exits_cleanly(new_bridge):
    process = new_bridge()
    assert process.call('ping') == {}
    assert process.close() == 0


def test_nothing_but_responses_reaches_standard_output(new_bridge, tmp_path):
    """Something that prints while HyperShell is imported lands on standard error."""
    hooks = tmp_path / 'hooks'
    hooks.mkdir()
    (hooks / 'sitecustomize.py').write_text(
        'import os, sys\n'
        'class Noisy:\n'
        '    def find_spec(self, name, path=None, target=None):\n'
        '        if name == "hypershell":\n'
        '            print("NOISE from print")\n'
        '            sys.stdout.flush()\n'
        '            os.write(1, b"NOISE from fd 1\\n")\n'
        '        return None\n'
        'sys.meta_path.insert(0, Noisy())\n')
    process = new_bridge(site_env(PYTHONPATH=str(hooks)))
    assert process.call('hello', protocol=1)['provider'] == 'sqlite'
    (id,) = process.call('submit', tasks=[task_spec()])['ids']
    assert id in process.call('status', ids=[id])['tasks']
    assert process.close() == 0
    assert all(json.loads(line) for line in process.lines)
    errors = process.stderr()
    assert 'NOISE from print' in errors and 'NOISE from fd 1' in errors


def test_an_unusable_configuration_is_reported_and_the_bridge_lives_on(new_bridge):
    process = new_bridge(site_env(HYPERSHELL_DATABASE_PROVIDER='bogus'))
    assert process.call('ping') == {}
    failure = process.fail('hello', protocol=1)
    assert failure['kind'] == 'config' and 'configuration' in failure['error']
    for op, args in (('submit', {'tasks': [task_spec()]}), ('status', {'ids': [str(uuid.uuid4())]}),
                     ('cancel', {'run': 'x'})):
        assert process.fail(op, **args)['kind'] == 'config'
    assert process.call('ping') == {}
    assert process.close() == 0
    assert 'bogus' in process.stderr()


def test_an_unreachable_database_is_a_database_error(new_bridge, tmp_path):
    process = new_bridge(site_env(HYPERSHELL_DATABASE_FILE=str(tmp_path / 'no' / 'such' / 'dir' / 'task.db')))
    failure = process.fail('hello', protocol=1)
    assert failure['kind'] == 'database', failure
    assert process.fail('status', ids=[str(uuid.uuid4())])['kind'] == 'database'
    assert process.call('ping') == {}
    assert process.close() == 0


def test_round_trip_times(bridge, empty, capsys):
    """Submit 1000 tasks and query their status; report the times (and catch a gross regression)."""
    tasks = [task_spec(f'cd /work/{n:04d} && exec bash .command.run > .command.log 2>&1',
                       tags={'nf_run': 'timing', 'nf_process': 'P', 'nf_name': f'P ({n})', 'nf_hash': f'ab/{n:06x}',
                             'nf_attempt': 1}, cores=1, memory=1024**3, timeout=600) for n in range(1000)]
    start = time.perf_counter()
    ids = bridge.call('submit', tasks=tasks)['ids']
    submitted = time.perf_counter() - start
    timings = []
    for _ in range(5):
        start = time.perf_counter()
        bridge.call('status', ids=ids)
        timings.append(time.perf_counter() - start)
    with capsys.disabled():
        print(f'\n[timing] submit 1000: {submitted * 1000:.0f} ms; status 1000: '
              f'{min(timings) * 1000:.0f} ms best, {sum(timings) / len(timings) * 1000:.0f} ms mean')
    assert submitted < 10 and min(timings) < 5
