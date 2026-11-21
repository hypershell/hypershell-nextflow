# SPDX-FileCopyrightText: 2026 Geoffrey Lentner
# SPDX-License-Identifier: Apache-2.0

"""The bridge as a module: importable without side effects, its version gate and its checks."""

from __future__ import annotations

import importlib.util
import sys

import pytest

from conftest import BRIDGE

pytestmark = pytest.mark.unit


@pytest.fixture(scope='module')
def bridge_module():
    before = set(sys.modules)
    spec = importlib.util.spec_from_file_location('nf_hypershell_bridge', BRIDGE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Importing it must not import HyperShell or touch standard output.
    assert not any(name == 'hypershell' or name.startswith('hypershell.') for name in set(sys.modules) - before)
    return module


@pytest.mark.parametrize('lower, higher', [
    ('2.9.0.dev1', '2.9.0a1'),
    ('2.9.0a1', '2.9.0a6'),
    ('2.9.0a6', '2.9.0a10'),
    ('2.9.0a10', '2.9.0b1'),
    ('2.9.0b2', '2.9.0rc1'),
    ('2.9.0rc1', '2.9.0'),
    ('2.9.0', '2.9.0.post1'),
    ('2.9.0a6.dev3', '2.9.0a6'),
    ('2.9.0a6', '2.9.0a6.post1'),
    ('2.8.9', '2.9'),
    ('2.9.1', '2.10.0'),
    ('2.99', '3.0.0a1'),
])
def test_versions_order_as_pep_440(bridge_module, lower, higher):
    assert bridge_module.parse_version(lower) < bridge_module.parse_version(higher)


def test_trailing_zeros_and_prefixes_do_not_matter(bridge_module):
    parse = bridge_module.parse_version
    assert parse('3') == parse('3.0') == parse('3.0.0') == parse('v3.0.0')
    assert parse('2.9.0a6') == parse('2.9.0-alpha6') == parse('2.9.0.a6')
    assert parse('2.9.0+local.1') == parse('2.9.0')


@pytest.mark.parametrize('text', ['', 'two', '2.x', '2.9.0zz1', '2..9', '2.9.0 a1'])
def test_unreadable_versions_are_refused(bridge_module, text):
    with pytest.raises(ValueError):
        bridge_module.parse_version(text)


@pytest.mark.parametrize('version, supported', [
    ('2.9.0a5', False), ('2.9.0a6', False), ('2.9.0a7', False), ('2.9.0a8', True), ('2.9.0', True), ('2.10.3', True),
    ('2.99.0.post2', True), ('2.8.4', False), ('3.0.0.dev1', False), ('3.0.0a1', False), ('3.0.0', False),
    ('2.9.0a6.dev1', False),
])
def test_supported_range(bridge_module, version, supported):
    assert bridge_module.version_supported(version) is supported


def test_version_failure_names_the_version_and_the_range(bridge_module):
    with pytest.raises(bridge_module.BridgeError) as caught:
        bridge_module.check_version('3.1.0')
    assert caught.value.kind == 'version'
    assert '3.1.0' in str(caught.value) and '>=2.9.0a8,<3' in str(caught.value)
    with pytest.raises(bridge_module.BridgeError) as caught:
        bridge_module.check_version('nonsense')
    assert caught.value.kind == 'version'
    bridge_module.check_version('2.9.0a8')


def test_installed_hypershell_is_supported(bridge_module):
    assert bridge_module.version_supported(bridge_module.hypershell_version())


def test_requests_are_answered_without_hypershell_when_they_can_be(bridge_module):
    bridge = bridge_module.Bridge()
    assert bridge.handle(b'{"id": 1, "op": "ping"}') == {'id': 1, 'ok': True, 'result': {}}
    assert bridge.handle(b'{"id": 2, "op": "hello", "protocol": 2}')['kind'] == 'request'
    assert bridge.handle(b'{"id": 3, "op": "submit", "tasks": [{"args": ""}]}')['kind'] == 'request'
    assert bridge.handle(b'{"id": 4, "op": "status", "ids": ["x"]}')['kind'] == 'request'
    assert bridge.handle(b'{"id": 5, "op": "cancel"}')['kind'] == 'request'
    assert bridge.handle(b'{"id": 6, "op": "submit", "tasks": []}')['result'] == {'ids': [], 'replayed': False}
    assert bridge._hs is None  # none of these needed HyperShell


def test_iso_times_carry_an_offset(bridge_module):
    from datetime import datetime, timezone
    assert bridge_module.iso(None) is None
    assert bridge_module.iso(datetime(2026, 11, 21, 12, 0, tzinfo=timezone.utc)) == '2026-11-21T12:00:00+00:00'
    naive = bridge_module.iso(datetime(2026, 11, 21, 12, 0))
    assert naive.startswith('2026-11-21T12:00:00') and naive[19] in '+-'
