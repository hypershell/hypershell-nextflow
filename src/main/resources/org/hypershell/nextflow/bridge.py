# SPDX-FileCopyrightText: 2026 Geoffrey Lentner
# SPDX-License-Identifier: Apache-2.0

"""
The nf-hypershell bridge: HyperShell's task table, spoken as JSON lines.

The plugin starts this program once per Nextflow run, with the Python interpreter that runs `hs`:

    <python> -P bridge.py

HYPERSHELL_* environment variables select the HyperShell site and database exactly as they do for
`hs`. The program needs only the standard library and HyperShell (`>=2.9.0a8,<3`).

Protocol, version 1
-------------------

Transport. One JSON object per line in each direction, UTF-8. Every line read gets exactly one line
written, in order, flushed at once. A bad request never ends the loop; end of input ends the
program with status 0.

    request   {"id": <int>, "op": <str>, ...arguments}
    success   {"id": <id>, "ok": true, "result": {...}}
    failure   {"id": <id>, "ok": false, "kind": <kind>, "error": <message for a person>}

A line that is not a JSON object with an integer `id` is answered with `"id": null`, kind `request`.

Kinds of failure:

    request    the request is malformed or its arguments are wrong; repeating it will not help
    version    the installed HyperShell is outside the supported range (or missing)
    config     HyperShell's configuration is unusable (HyperShell exits at import when it is)
    database   the database is unreachable, uninitialised, or failed a statement; from the caller's
               side this is transient: retry with backoff
    internal   anything else (a bug here or in HyperShell); the message names the exception

Operations:

    ping     {}                                   -> {}
             Answered without touching HyperShell: a liveness check.

    hello    {"protocol": 1}
             -> {"protocol": 1, "hypershell": "<version>", "python": "<x.y.z>",
                 "provider": "<dialect: sqlite, postgresql, ...>",
                 "database": "<file path for SQLite, else the URL with its password hidden>",
                 "site": "<HYPERSHELL_SITE or null>"}
             Checks the protocol (else `request`), the HyperShell version (else `version`), imports
             HyperShell (else `config`) and creates or checks the database (else `database`), so
             one `hello` at start-up surfaces every problem a later request would meet.

    submit   {"tasks": [{"args": <str>, "tags": {<str>: <str|int|float|bool>} | null,
                         "zone": <str|null>, "cores": <int|null>, "memory": <int bytes|null>,
                         "timeout": <int seconds|null>}, ...],
              "batch": <str|null>, "replay": <bool>}
             -> {"ids": [<uuid>, ...], "replayed": <bool>}     one id per task, in input order
             `batch` makes a retried request safe: every task is tagged `nf_batch:<batch>`. With
             `"replay": true` (a retry of the same request), a batch already in the database (an
             earlier attempt committed, but its response was lost) returns the ids of those rows,
             matched by `args`, with `replayed: true`, instead of inserting the tasks a second
             time. The lookup scans tags (HyperShell has no tag index), so a first attempt, which
             cannot have been committed before, skips it.
             `args` is stored verbatim (stripped of surrounding blanks): a `#` is not a comment
             and no inline tag is read. It must be one line (no CR, LF or NUL). Tags follow
             HyperShell's rules for JSON-sourced tags: a non-empty text key and a scalar value
             (any text, no character-set limit); `group`, `cores`, `memory` and `timeout` are
             refused as tag keys because HyperShell would lift them into task columns untyped.
             A null zone, or the zone named `default`, is the default zone; any other name is
             recorded with `Zone.ensure`. Tasks join HyperShell's current group and the reserved
             direct source. Every task is checked before anything is written, and all rows are
             inserted in one transaction, flushed 500 at a time (SQLite's bound-variable limit):
             a failed submit writes no task. (A zone row it recorded first may remain; that is
             harmless.) An empty list returns {"ids": []}.

    status   {"ids": [<uuid>, ...]}
             -> {"tasks": {<id>: {"scheduled": <bool>, "client_id": <str|null>,
                                  "client_host": <str|null>, "completed": <bool>,
                                  "exit_status": <int|null>, "start_time": <iso8601|null>,
                                  "completion_time": <iso8601|null>, "attempt": <int>}},
                 "missing": [<ids with no row>], "retries_cancelled": <int>}
             Times carry a UTC offset; SQLite stores naive local times, which are read as the
             local time of this process. Nextflow owns retries: when a returned row has been
             retried by HyperShell (`retried` with a `next_id`), the unfinished retry row is
             cancelled (following the chain if a retry was itself retried) and counted.
             The keys of `tasks` and the entries of `missing` are the ids as the caller sent them.

    cancel   {"ids": [<uuid>, ...]}  or  {"run": "<nf_run tag value>"}
             or  {"owner": "<nf tag value>", "keep_run": "<nf_run tag value>" | null}   (exactly one)
             -> {"cancelled": <int>, "in_flight": [<ids that a client had already taken>]}
             Only unfinished rows (no completion time) are cancelled, by a conditional update, so
             a result that lands at the same moment is never overwritten. `run` selects every task
             tagged `nf_run:<value>`; `owner` every task tagged `nf:<value>` (a Nextflow session,
             which `-resume` keeps) except those of `keep_run`. A cancelled row a client had taken
             keeps running on that
             client (HyperShell cannot yet stop it); its late result is discarded.

    clients  {}
             -> {"registered": <int>, "connected": <int>}
             Clients that have ever registered with this database's servers, and those not yet
             disconnected. Lets the caller tell "clients are still queued" from "none ever came".

Any other `op` is a `request` failure.

Signals. SIGINT is ignored: a Ctrl-C at the terminal reaches every process in Nextflow's group, and
the bridge must outlive it to cancel the run's tasks during Nextflow's shutdown. The bridge ends at
end of input, which also comes when Nextflow dies.

Output hygiene. Before HyperShell is imported, the real standard output is moved to a private file
descriptor used only for responses, and file descriptor 1 (and `sys.stdout`) point at standard
error. Nothing HyperShell, SQLAlchemy or a library prints can reach the protocol stream. All
logging goes to standard error; NF_HYPERSHELL_BRIDGE_LOG sets the bridge's own level (default
WARNING).

Importing this file has no side effects; the program runs under `if __name__ == '__main__'`.
"""

from __future__ import annotations

import json
import logging
import math
import os
import platform
import signal
import re
import sys
import uuid as uuidlib
from datetime import datetime
from types import SimpleNamespace
from typing import Any, BinaryIO, Callable, Final, Iterable

__all__ = ['PROTOCOL', 'SUPPORTED', 'BridgeError', 'Bridge', 'parse_version', 'version_supported', 'main']

log = logging.getLogger('nf-hypershell.bridge')

PROTOCOL: Final[int] = 1
CHUNK: Final[int] = 500  # rows per statement; well under SQLite's bound-variable limit
MINIMUM: Final[str] = '2.9.0a8'  # per-zone autoscaling ({zone}, HYPERSHELL_ZONE) first ships in 2.9.0a8
BELOW: Final[str] = '3'
SUPPORTED: Final[str] = f'>={MINIMUM},<{BELOW}'
RETRY_DEPTH: Final[int] = 32  # how far a chain of HyperShell retries is followed

OPTION_TAGS: Final[frozenset[str]] = frozenset({'group', 'cores', 'memory', 'timeout'})
"""Tag keys HyperShell lifts into task columns without checking their type: never accepted as tags."""

TASK_FIELDS: Final[frozenset[str]] = frozenset({'args', 'tags', 'zone', 'cores', 'memory', 'timeout'})
BATCH_TAG: Final[str] = 'nf_batch'
OWNER_TAG: Final[str] = 'nf'  # the Nextflow session that owns a task; every plugin task carries it


class BridgeError(Exception):
    """An expected failure: a `kind` from the protocol and a message fit to show a person."""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


# -------------------------------------------------------------------------------------------------
# Versions

VERSION: Final[re.Pattern[str]] = re.compile(
    r'^v?(?P<release>\d+(?:\.\d+)*)'
    r'(?:[-_.]?(?P<pre>a|alpha|b|beta|rc|c)[-_.]?(?P<pre_n>\d*))?'
    r'(?:[-_.]?(?:post|rev|r)[-_.]?(?P<post>\d*))?'
    r'(?:[-_.]?dev[-_.]?(?P<dev>\d*))?'
    r'(?:\+[a-z0-9]+(?:[-_.][a-z0-9]+)*)?$', re.IGNORECASE)

PRE_RANK: Final[dict[str, int]] = {'a': 0, 'alpha': 0, 'b': 1, 'beta': 1, 'rc': 2, 'c': 2}

INFINITY: Final[float] = math.inf


def parse_version(text: str) -> tuple:
    """
    A sortable key for a PEP 440 version, for the subset HyperShell releases use.

    Handles N(.N)*, an optional pre-release (aN, bN, rcN), and an optional .postN and .devN, with
    local labels (+...) ignored. Keys compare as PEP 440 orders versions: 2.9.0.dev1 < 2.9.0a1 <
    2.9.0 < 2.9.0.post1, and trailing zeros do not matter (3 == 3.0.0). Raises ValueError for
    anything else, so a caller never gets a guess.
    """
    match = VERSION.match(str(text).strip())
    if not match:
        raise ValueError(f'not a version: {text!r}')
    release = tuple(int(part) for part in match['release'].split('.'))
    while len(release) > 1 and release[-1] == 0:
        release = release[:-1]
    pre, post, dev = match['pre'], match['post'], match['dev']
    # A development release of a final version sorts before its pre-releases; otherwise a final
    # version sorts after them.
    if pre:
        pre_key: tuple = (PRE_RANK[pre.lower()], int(match['pre_n'] or 0))
    elif dev is not None and post is None:
        pre_key = (-INFINITY, 0)
    else:
        pre_key = (INFINITY, 0)
    post_key = -INFINITY if post is None else int(post or 0)
    dev_key = INFINITY if dev is None else int(dev or 0)
    return release, pre_key, post_key, dev_key


def version_supported(text: str, minimum: str = MINIMUM, below: str = BELOW) -> bool:
    """
    Whether `text` is within `>=minimum,<below`.

    The upper bound excludes the pre-releases of `below` too (3.0.0a1 is not < 3 for this
    purpose), because a new major version may break the API whatever its stage.
    """
    key = parse_version(text)
    if key < parse_version(minimum):
        return False
    return key[0] < parse_version(below)[0]


# -------------------------------------------------------------------------------------------------
# HyperShell, loaded lazily


def hypershell_version() -> str:
    """The installed HyperShell's version, from its metadata, without importing it."""
    from importlib.metadata import PackageNotFoundError, version
    try:
        return version('hypershell')
    except PackageNotFoundError:
        raise BridgeError('version', f'HyperShell is not installed for {sys.executable} '
                                     f'(nf-hypershell needs hypershell{SUPPORTED})') from None


def check_version(found: str) -> None:
    try:
        good = version_supported(found)
    except ValueError:
        good = False
    if not good:
        raise BridgeError('version', f'HyperShell {found} is installed for {sys.executable}, but nf-hypershell '
                                     f'supports hypershell{SUPPORTED}. Install a supported version, or point '
                                     'the plugin at an interpreter that has one.')


def load_hypershell() -> SimpleNamespace:
    """
    Check HyperShell's version, import it, and return the pieces used here.

    HyperShell reads its configuration and builds its database engine when it is imported, and
    exits the interpreter when the configuration is unusable: that `SystemExit` becomes a `config`
    failure. Its own message has gone to standard error.
    """
    found = hypershell_version()
    check_version(found)
    try:
        import sqlalchemy
        from sqlalchemy import exc as sa_exc
        from hypershell.data import core as dbcore
        from hypershell.data import ensuredb
        from hypershell.data import model
    except SystemExit as exit_:
        raise BridgeError('config', f'HyperShell could not start (exit status {exit_.code}): its configuration is '
                                    'not usable. Its message is on standard error; '
                                    "'hs config get database' in the same environment shows the settings.") from None
    return SimpleNamespace(
        version=found, sa=sqlalchemy, sa_exc=sa_exc, db=dbcore, Session=dbcore.Session, ensuredb=ensuredb,
        model=model, Task=model.Task, Client=model.Client, Zone=model.Zone, Source=model.Source,
        DIRECT_SOURCE_ID=model.DIRECT_SOURCE_ID, DEFAULT_ZONE_NAME=model.DEFAULT_ZONE_NAME,
    )


# -------------------------------------------------------------------------------------------------
# Argument checks


def require_keys(args: dict[str, Any], allowed: Iterable[str], what: str) -> None:
    unknown = sorted(set(args) - set(allowed))
    if unknown:
        raise BridgeError('request', f"unknown argument{'s' if len(unknown) > 1 else ''} for {what}: "
                                     f"{', '.join(unknown)}")


def is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def positive_or_none(task: dict[str, Any], name: str, index: int) -> int | None:
    value = task.get(name)
    if value is None:
        return None
    if not is_int(value) or value < 1:
        raise BridgeError('request', f'task {index}: {name} must be a positive integer or null, not {value!r}')
    return value


def check_args(value: Any, index: int) -> str:
    if not isinstance(value, str) or not value.strip():
        raise BridgeError('request', f'task {index}: args must be a non-empty string')
    if '\n' in value or '\r' in value or '\x00' in value:
        raise BridgeError('request', f'task {index}: args must be one line (no line break or NUL)')
    return value.strip()


def check_tags(value: Any, index: int) -> dict[str, str | int | float | bool]:
    """HyperShell's rules for JSON-sourced tags, plus the refusal of option names."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise BridgeError('request', f'task {index}: tags must be an object')
    for key, item in value.items():
        if not key.strip():
            raise BridgeError('request', f'task {index}: a tag key is empty')
        if key in OPTION_TAGS:
            raise BridgeError('request', f'task {index}: {key!r} cannot be a tag key: HyperShell reads it as a '
                                         'task option; use the field of that name')
        if not isinstance(value[key], (str, int, float, bool)):
            raise BridgeError('request', f'task {index}: the value of tag {key!r} must be text, a number or a '
                                         f'boolean, not {value[key]!r}')
        if isinstance(item, float) and not math.isfinite(item):
            raise BridgeError('request', f'task {index}: the value of tag {key!r} must be a finite number')
    return dict(value)


ZONE_MAX: Final[int] = 256  # HyperShell's ZONE_NAME_MAX


def check_zone(value: Any, index: int) -> str | None:
    """A zone name as HyperShell's `zone_name` accepts it (stripped), or None for the default zone."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise BridgeError('request', f'task {index}: zone must be a string or null')
    name = value.strip()
    if not name or len(name) > ZONE_MAX or not name.isprintable():
        raise BridgeError('request', f'task {index}: zone must be 1 to {ZONE_MAX} printable characters, '
                                     f'not {value[:40]!r}')
    return name


def check_ids(args: dict[str, Any]) -> dict[str, str]:
    """Map each distinct id, normalised, to the form the caller sent; refuse anything not a UUID."""
    ids = args.get('ids')
    if not isinstance(ids, list):
        raise BridgeError('request', 'ids must be a list of task ids')
    normal: dict[str, str] = {}
    for item in ids:
        try:
            key = str(uuidlib.UUID(item)) if isinstance(item, str) else None
        except ValueError:
            key = None
        if key is None:
            raise BridgeError('request', f'not a task id: {item!r}')
        normal.setdefault(key, item)
    return normal


def chunks(items: list, size: int = CHUNK) -> Iterable[list]:
    for start in range(0, len(items), size):
        yield items[start:start + size]


def iso(value: datetime | None) -> str | None:
    """ISO 8601 with a UTC offset. A naive time (SQLite) is the local time of this process."""
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.astimezone()
    return value.isoformat()


# -------------------------------------------------------------------------------------------------
# Operations


class Bridge:
    """
    Answers requests. One instance per process, used from one thread.

    HyperShell is imported on the first request that needs it; a failure to import is remembered
    and reported for every later request, because a configuration does not repair itself within a
    run. Database access goes through `guarded`, which gives every request a clean session.
    """

    def __init__(self) -> None:
        self._hs: SimpleNamespace | None = None
        self._load_error: BridgeError | None = None
        self._ready = False
        self.ops: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
            'ping': self.ping, 'hello': self.hello, 'submit': self.submit, 'status': self.status,
            'cancel': self.cancel, 'clients': self.clients,
        }

    # Plumbing ------------------------------------------------------------------------------------

    @property
    def hs(self) -> SimpleNamespace:
        if self._hs is None:
            if self._load_error is not None:
                raise self._load_error
            try:
                self._hs = load_hypershell()
            except BridgeError as error:
                self._load_error = error
                raise
        return self._hs

    def handle(self, line: bytes | str) -> dict[str, Any]:
        """Answer one line of input. Never raises (short of interpreter exit)."""
        try:
            request = json.loads(line)
        except (ValueError, UnicodeDecodeError) as error:
            return failure(None, 'request', f'not a JSON line: {error}')
        if not isinstance(request, dict):
            return failure(None, 'request', 'a request must be a JSON object')
        ident = request.get('id')
        if not is_int(ident):
            return failure(None, 'request', 'a request needs an integer "id"')
        op = request.get('op')
        if not isinstance(op, str) or op not in self.ops:
            return failure(ident, 'request', f'unknown op {op!r}; ops are: {", ".join(self.ops)}')
        args = {key: value for key, value in request.items() if key not in ('id', 'op')}
        try:
            return {'id': ident, 'ok': True, 'result': self.ops[op](args)}
        except BridgeError as error:
            return failure(ident, error.kind, str(error))
        except Exception as error:  # noqa: BLE001 - the loop must survive anything
            kind = self.classify(error)
            log.log(logging.WARNING if kind == 'database' else logging.ERROR,
                    f'{op} failed: {type(error).__name__}: {error}', exc_info=kind == 'internal')
            return failure(ident, kind, f'{type(error).__name__}: {error}')

    def classify(self, error: Exception) -> str:
        """The protocol kind of an unexpected exception."""
        name = type(error).__name__
        # A row deleted between our read and a write (StaleDataError) is gone on retry: transient too.
        if name in ('DatabaseUninitialized', 'StaleDataError'):
            return 'database'
        if self._hs is not None:
            sa_exc = self._hs.sa_exc
            if isinstance(error, (sa_exc.OperationalError, sa_exc.InterfaceError, sa_exc.DisconnectionError,
                                  sa_exc.TimeoutError, sa_exc.InternalError)):
                return 'database'
        return 'internal'

    def guarded(self, function: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        """Run `function` with a clean session: rolled back on error, released after."""
        hs = self.hs
        try:
            self.ensure_database(hs)
            return function()
        except BaseException:
            try:
                hs.Session.rollback()
            except Exception as error:  # noqa: BLE001 - keep the original failure
                log.warning(f'rollback failed: {type(error).__name__}: {error}')
            raise
        finally:
            hs.Session.remove()

    def ensure_database(self, hs: SimpleNamespace) -> None:
        """Create or upgrade a SQLite database, or check another is initialised. Once per process."""
        if self._ready:
            return
        try:
            hs.ensuredb()
        except Exception as error:
            name = type(error).__name__
            if name == 'ConfigurationError':
                raise BridgeError('config', 'HyperShell has no database file configured (it would run in memory, '
                                            'which another process cannot see). Set database.file or '
                                            f'HYPERSHELL_DATABASE_FILE. ({error})') from None
            if name == 'DatabaseUninitialized':
                raise BridgeError('database', "the database has no HyperShell tables yet; run 'hs initdb' "
                                              f'against it ({error})') from None
            raise
        self._ready = True

    # Requests ------------------------------------------------------------------------------------

    @staticmethod
    def ping(args: dict[str, Any]) -> dict[str, Any]:
        require_keys(args, (), 'ping')
        return {}

    def hello(self, args: dict[str, Any]) -> dict[str, Any]:
        require_keys(args, ('protocol',), 'hello')
        protocol = args.get('protocol')
        if protocol != PROTOCOL or not is_int(protocol):
            raise BridgeError('request', f'this bridge speaks protocol {PROTOCOL}, not {protocol!r}')
        hs = self.hs
        self.guarded(lambda: {})
        url = hs.db.engine.url
        provider = hs.db.engine.dialect.name
        if provider == 'sqlite':
            database = url.database
        else:
            database = url.render_as_string(hide_password=True)
        return {'protocol': PROTOCOL, 'hypershell': hs.version, 'python': platform.python_version(),
                'provider': provider, 'database': database, 'site': os.environ.get('HYPERSHELL_SITE')}

    def submit(self, args: dict[str, Any]) -> dict[str, Any]:
        require_keys(args, ('tasks', 'batch', 'replay'), 'submit')
        batch = args.get('batch')
        replay = args.get('replay', False)
        if not isinstance(replay, bool):
            raise BridgeError('request', 'replay must be true or false')
        if batch is not None and (not isinstance(batch, str) or not batch.strip() or len(batch) > 120):
            raise BridgeError('request', 'batch must be a non-empty string of at most 120 characters')
        tasks = args.get('tasks')
        if not isinstance(tasks, list):
            raise BridgeError('request', 'tasks must be a list')
        checked = []
        for index, task in enumerate(tasks):
            if not isinstance(task, dict):
                raise BridgeError('request', f'task {index} must be an object')
            require_keys(task, TASK_FIELDS, f'task {index}')
            checked.append({
                'args': check_args(task.get('args'), index), 'tags': check_tags(task.get('tags'), index),
                'zone': check_zone(task.get('zone'), index), 'cores': positive_or_none(task, 'cores', index),
                'memory': positive_or_none(task, 'memory', index),
                'timeout': positive_or_none(task, 'timeout', index)})
        if not checked:
            return {'ids': [], 'replayed': False}
        if batch is not None:
            for item in checked:
                item['tags'] = {**(item['tags'] or {}), BATCH_TAG: batch}
        return self.guarded(lambda: self._submit(self.hs, checked, batch if replay else None))

    @staticmethod
    def _submit(hs: SimpleNamespace, checked: list[dict[str, Any]], batch: str | None) -> dict[str, Any]:
        """Insert the tasks; with `batch` (a replayed request), first return that batch's rows if present."""
        Task, Session = hs.Task, hs.Session
        if batch is not None:
            earlier = {args: str(id) for id, args in
                       Session.query(Task.id, Task.args).filter(tag_equals(hs, BATCH_TAG, batch))}
            Session.rollback()
            if earlier:
                if all(item['args'] in earlier for item in checked):
                    log.warning(f'submit batch {batch} was already committed; returning its ids')
                    return {'ids': [earlier[item['args']] for item in checked], 'replayed': True}
                raise BridgeError('request', f'batch {batch} is already in the database with other tasks')
        zones: dict[str | None, str | None] = {None: None}
        for name in {item['zone'] for item in checked} - {None}:
            zones[name] = None if name == hs.DEFAULT_ZONE_NAME else hs.Zone.ensure(name)
        group = Task.current_group().value
        source = hs.Source.reserved(hs.DIRECT_SOURCE_ID).id
        new = []
        for index, item in enumerate(checked):
            try:
                new.append(Task.new(args=item['args'], raw_args=item['args'], parse_inline=False,
                                    tag=item['tags'], strict_tag=False, group=group, source=source,
                                    zone=zones[item['zone']], cores=item['cores'], memory=item['memory'],
                                    timeout=item['timeout']))
            except (ValueError, TypeError, RuntimeError) as error:
                raise BridgeError('request', f'task {index}: {error}') from None
        ids = [task.id for task in new]  # read before commit, which expires the objects
        for chunk in chunks(new):
            Session.add_all(chunk)
            Session.flush()
        Session.commit()
        return {'ids': ids, 'replayed': False}

    def status(self, args: dict[str, Any]) -> dict[str, Any]:
        require_keys(args, ('ids',), 'status')
        given = check_ids(args)
        if not given:
            return {'tasks': {}, 'missing': [], 'retries_cancelled': 0}
        return self.guarded(lambda: self._status(self.hs, given))

    @staticmethod
    def _status(hs: SimpleNamespace, given: dict[str, str]) -> dict[str, Any]:
        Task, Session = hs.Task, hs.Session
        columns = (Task.id, Task.schedule_time, Task.client_id, Task.client_host, Task.completion_time,
                   Task.exit_status, Task.start_time, Task.attempt, Task.retried, Task.next_id)
        found: dict[str, dict[str, Any]] = {}
        follow: list[str] = []
        for chunk in chunks(list(given)):
            for (id, schedule_time, client_id, client_host, completion_time, exit_status, start_time, attempt,
                 retried, next_id) in Session.query(*columns).filter(Task.id.in_(chunk)):
                found[str(id)] = {
                    'scheduled': schedule_time is not None, 'client_id': none_or_str(client_id),
                    'client_host': client_host, 'completed': completion_time is not None,
                    'exit_status': exit_status, 'start_time': iso(start_time),
                    'completion_time': iso(completion_time), 'attempt': attempt}
                if retried and next_id:
                    follow.append(str(next_id))
        cancelled = cancel_retries(hs, follow)
        return {'tasks': {given[id]: row for id, row in found.items()},
                'missing': [given[id] for id in given if id not in found], 'retries_cancelled': cancelled}

    def clients(self, args: dict[str, Any]) -> dict[str, Any]:
        require_keys(args, (), 'clients')

        def count() -> dict[str, Any]:
            hs = self.hs
            Client, Session = hs.Client, hs.Session
            registered = Session.query(hs.sa.func.count(Client.id)).scalar() or 0
            connected = (Session.query(hs.sa.func.count(Client.id))
                         .filter(Client.disconnected_at.is_(None)).scalar() or 0)
            return {'registered': int(registered), 'connected': int(connected)}
        return self.guarded(count)

    def cancel(self, args: dict[str, Any]) -> dict[str, Any]:
        require_keys(args, ('ids', 'run', 'owner', 'keep_run'), 'cancel')
        if sum(key in args for key in ('ids', 'run', 'owner')) != 1:
            raise BridgeError('request', 'cancel takes exactly one of ids, run or owner')
        if 'keep_run' in args and 'owner' not in args:
            raise BridgeError('request', 'keep_run goes with owner')
        for key in ('run', 'owner'):
            if key in args and (not isinstance(args[key], str) or not args[key].strip()):
                raise BridgeError('request', f'{key} must be a non-empty string')
        keep_run = args.get('keep_run')
        if keep_run is not None and (not isinstance(keep_run, str) or not keep_run.strip()):
            raise BridgeError('request', 'keep_run must be a non-empty string or null')
        if 'run' in args:
            return self.guarded(lambda: self._cancel(self.hs, None, tag_equals(self.hs, 'nf_run', args['run'])))
        if 'owner' in args:
            return self.guarded(lambda: self._cancel_owner(self.hs, args['owner'], keep_run))
        given = check_ids(args)
        if not given:
            return {'cancelled': 0, 'in_flight': []}
        return self.guarded(lambda: self._cancel(self.hs, given, None))

    @classmethod
    def _cancel_owner(cls, hs: SimpleNamespace, owner: str, keep_run: str | None) -> dict[str, Any]:
        """Cancel an owner's unfinished tasks, except those of the run that is asking."""
        where = tag_equals(hs, OWNER_TAG, owner)
        if keep_run is not None:
            run = hs.Task.tag['nf_run'].as_string()
            where = hs.sa.and_(where, hs.sa.or_(run.is_(None), run != keep_run))
        return cls._cancel(hs, None, where)

    @staticmethod
    def _cancel(hs: SimpleNamespace, given: dict[str, str] | None, where: Any) -> dict[str, Any]:
        Task, Session = hs.Task, hs.Session
        open_rows: list[tuple[str, Any]] = []
        if given is not None:
            for chunk in chunks(list(given)):
                open_rows.extend(Session.query(Task.id, Task.client_id)
                                 .filter(Task.id.in_(chunk), Task.completion_time.is_(None)).all())
        else:
            open_rows = (Session.query(Task.id, Task.client_id)
                         .filter(where, Task.completion_time.is_(None)).all())
        Session.rollback()  # end the read transaction before writing (SQLite takes its lock on write)
        ids = [str(id) for id, _ in open_rows]
        cancelled = set(cancel_all(hs, ids))
        names = given or {}
        in_flight = [names.get(str(id), str(id)) for id, client in open_rows
                     if client is not None and str(id) in cancelled]
        return {'cancelled': len(cancelled), 'in_flight': in_flight}


def tag_equals(hs: SimpleNamespace, key: str, value: str) -> Any:
    """A text tag equal to `value`, on SQLite and PostgreSQL (as hypershell-mcp selects tags)."""
    # `as_string()` compiles to JSON_EXTRACT on SQLite and `->>` on PostgreSQL. (`.astext` exists
    # only on the PostgreSQL JSON comparator, and HyperShell's `tag` is the generic JSON type.)
    return hs.Task.tag[key].as_string() == value


def cancel_all(hs: SimpleNamespace, ids: list[str]) -> list[str]:
    """
    Cancel the unfinished rows among `ids`, 500 at a time; return the ids cancelled.

    The same fields `Task.cancel_all` writes (schedule and completion time now, exit status -1),
    but by a conditional update on `completion_time IS NULL`: HyperShell's own `cancel_all` writes
    unconditionally, so a result landing between our read and the write would be overwritten.
    Each chunk is its own transaction.
    """
    Task, Session = hs.Task, hs.Session
    done: list[str] = []
    for chunk in chunks(ids):
        open_ids = [str(id) for (id,) in Session.query(Task.id)
                    .filter(Task.id.in_(chunk), Task.completion_time.is_(None))]
        if not open_ids:
            Session.rollback()
            continue
        now = datetime.now().astimezone()
        (Session.query(Task)
         .filter(Task.id.in_(open_ids), Task.completion_time.is_(None))
         .update({Task.schedule_time: now, Task.completion_time: now, Task.exit_status: hs.model.CANCEL_STATUS},
                 synchronize_session=False))
        Session.commit()
        done.extend(open_ids)
    return done


def cancel_retries(hs: SimpleNamespace, follow: list[str]) -> int:
    """
    Cancel the unfinished HyperShell retry rows reached from `follow`, following retried retries.

    Nextflow makes its own retry in a fresh work directory; a HyperShell retry of the same command
    in the old directory would race it.
    """
    Task, Session = hs.Task, hs.Session
    to_cancel: list[str] = []
    seen: set[str] = set()
    for _ in range(RETRY_DEPTH):
        follow = [id for id in follow if id not in seen]
        if not follow:
            break
        seen.update(follow)
        after: list[str] = []
        for chunk in chunks(follow):
            for id, completion_time, retried, next_id in (
                    Session.query(Task.id, Task.completion_time, Task.retried, Task.next_id)
                    .filter(Task.id.in_(chunk))):
                if completion_time is None:
                    to_cancel.append(str(id))
                elif retried and next_id:
                    after.append(str(next_id))
        follow = after
    if not to_cancel:
        return 0
    Session.rollback()  # end the read transaction before writing
    cancelled = cancel_all(hs, to_cancel)
    log.info(f'cancelled {len(cancelled)} HyperShell retry row(s): Nextflow owns retries')
    return len(cancelled)


def none_or_str(value: Any) -> str | None:
    return None if value is None else str(value)


def failure(ident: int | None, kind: str, message: str) -> dict[str, Any]:
    return {'id': ident, 'ok': False, 'kind': kind, 'error': message}


# -------------------------------------------------------------------------------------------------
# Program


def isolate_stdout() -> BinaryIO:
    """
    Keep standard output for responses only, and return it.

    The real standard output moves to a private descriptor; descriptor 1 and `sys.stdout` then
    point at standard error, so anything else that prints (HyperShell, SQLAlchemy, a C library)
    lands there instead of in the protocol stream.
    """
    private = os.dup(1)
    os.set_inheritable(private, False)
    sys.stdout.flush()
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    return os.fdopen(private, 'wb', buffering=0)


def encode(response: dict[str, Any]) -> bytes:
    try:
        text = json.dumps(response, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
    except (TypeError, ValueError) as error:
        text = json.dumps(failure(response.get('id'), 'internal', f'response could not be encoded: {error}'))
    return text.encode('utf-8') + b'\n'


def main() -> int:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    out = isolate_stdout()
    level = os.environ.get('NF_HYPERSHELL_BRIDGE_LOG', 'WARNING').upper()
    logging.basicConfig(stream=sys.stderr, level=level if level in logging.getLevelNamesMapping() else 'WARNING',
                        format='%(asctime)s %(levelname)s [%(name)s] %(message)s')
    bridge = Bridge()
    try:
        for line in sys.stdin.buffer:
            out.write(encode(bridge.handle(line)))
    except (BrokenPipeError, KeyboardInterrupt):
        return 0
    return 0


if __name__ == '__main__':
    sys.exit(main())
