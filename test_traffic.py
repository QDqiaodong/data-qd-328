"""Acceptance tests for traffic-protected shared dependency call chains.

Real loopback processes only: a front fans out through left/right into a
shared base whose source concurrency is capped, credentials are minted by
the pool proxies and forwarded by the trusted fixture services, and repair
keeps the cached entry ports.
"""
import json
import os
import signal
import socket
import sys
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory

from startup import DeploymentPool, Service, fetch

FIXTURE = Path(__file__).with_name('fixture.py')
PY = sys.executable


def wait_until(predicate, timeout=12.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError('condition was not reached in time')


def traffic_service(name, requires=(), tmp=None, *, marker=None,
                    traffic_gate=None, park_gate=None, token_file=None,
                    counter=None, result_file=None, deps_file=None,
                    fanout=None, value=None, hold_gate=None,
                    concurrency_file=None):
    argv = [PY, '-B', str(FIXTURE), '--traffic']
    if traffic_gate is not None:
        argv += ['--traffic-gate', str(traffic_gate)]
    if park_gate is not None:
        argv += ['--park-gate', str(park_gate)]
    if token_file is not None:
        argv += ['--token-file', str(token_file)]
    if counter is not None:
        argv += ['--traffic-counter', str(counter)]
    if concurrency_file is not None:
        argv += ['--concurrency-file', str(concurrency_file)]
    if result_file is not None:
        argv += ['--result-file', str(result_file)]
    if deps_file is not None:
        argv += ['--deps-file', str(deps_file)]
    if fanout is not None:
        argv += ['--fanout-json', json.dumps(fanout)]
    if value is not None:
        argv += ['--value', str(value)]
    if hold_gate is not None:
        argv += ['--hold-gate', str(hold_gate)]
    argv += [name]
    if marker is not None:
        argv.append(str(marker))
    return Service(name, tuple(argv), tuple(requires))


def http_get(port, path, headers=None, timeout=20.0):
    client = HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        client.request('GET', path, headers=headers or {})
        response = client.getresponse()
        body = response.read()
        return response.status, body
    finally:
        client.close()


def raw_request(port, path, headers=None, timeout=10.0, send_only=False):
    """Send one raw GET; return (status, body_bytes) or the socket."""
    sock = socket.create_connection(('127.0.0.1', port), timeout=timeout)
    request = [f'GET {path} HTTP/1.0']
    for key, value in (headers or {}).items():
        request.append(f'{key}: {value}')
    request.append('')
    request.append('')
    sock.sendall('\r\n'.join(request).encode('ascii'))
    if send_only:
        return sock
    sock.settimeout(timeout)
    data = b''
    while b'\r\n\r\n' not in data:
        chunk = sock.recv(4096)
        if not chunk:
            break
        data += chunk
    head, _, rest = data.partition(b'\r\n\r\n')
    lines = head.decode('iso-8859-1').split('\r\n')
    status = int(lines[0].split()[1]) if lines and lines[0] else 0
    length = 0
    for line in lines[1:]:
        key, _, value = line.partition(':')
        if key.strip().lower() == 'content-length':
            length = int(value.strip())
    body = rest
    while len(body) < length:
        chunk = sock.recv(4096)
        if not chunk:
            break
        body += chunk
    sock.close()
    return status, body[:length] if length else body


def get_async(port, path, headers=None, timeout=30.0):
    holder = {}

    def worker():
        try:
            holder['status'], holder['body'] = http_get(
                port, path, headers=headers, timeout=timeout)
        except BaseException as error:  # noqa: BLE001 - across threads
            holder['error'] = error

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    return thread, holder


def counter_value(path):
    try:
        return int(Path(path).read_text('ascii').strip() or 0)
    except (OSError, ValueError):
        return 0


def read_result(path):
    return json.loads(Path(path).read_text('utf-8'))


class TrafficValidationTests(unittest.TestCase):
    def test_constructor_requires_repair_and_is_exclusive(self):
        with self.assertRaisesRegex(ValueError, 'repairable'):
            DeploymentPool(4, traffic=True)
        with self.assertRaisesRegex(ValueError, 'mutually exclusive'):
            DeploymentPool(4, repairable=True, traffic=True, rollouts=True)
        with self.assertRaisesRegex(ValueError, 'mutually exclusive'):
            DeploymentPool(4, repairable=True, traffic=True, downloads=True)
        with self.assertRaises(ValueError):
            DeploymentPool(4, repairable=True, traffic='yes')
        # Other modes and the plain pool keep working.
        DeploymentPool(2, repairable=True)
        DeploymentPool(2)

    def test_start_requires_complete_valid_maps_before_spawn(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4, repairable=True, traffic=True)
            base = traffic_service('base', tmp=tmp)
            with self.assertRaises(ValueError):
                pool.start('g', (base,))
            with self.assertRaises(ValueError):
                pool.start('g', (base,), traffic_limits={'base': 0}, fanout={})
            with self.assertRaises(ValueError):
                pool.start('g', (base,), traffic_limits={'base': 9}, fanout={})
            with self.assertRaises(ValueError):
                pool.start('g', (base,),
                           traffic_limits={'base': True}, fanout={})
            with self.assertRaises(ValueError):
                pool.start('g', (base,),
                           traffic_limits={'base': 1, 'extra': 2}, fanout={})
            with self.assertRaises(ValueError):
                pool.start('g', (base,),
                           traffic_limits={'base': 1},
                           fanout={('base', 'missing'): 1})
            # A chain edge must be declared with a value in 1..4.
            chain = (traffic_service('front', ('base',), tmp=tmp),
                     traffic_service('base', tmp=tmp))
            with self.assertRaises(ValueError):
                pool.start('g', chain,
                           traffic_limits={'front': 8, 'base': 2},
                           fanout={('front', 'base'): 0})
            with self.assertRaises(ValueError):
                pool.start('g', chain,
                           traffic_limits={'front': 8, 'base': 2},
                           fanout={('front', 'base'): 5})
            with self.assertRaises(ValueError):
                pool.start('g', chain,
                           traffic_limits={'front': 8, 'base': 2},
                           fanout={})
            self.assertIsNone(pool.status('g'))
            self.assertEqual(pool.peak_children, 0)

    def test_shared_declaration_conflict_rejected_before_spawn(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(8, repairable=True, traffic=True)
            # Identical argv -> identical recursive binding signature, so the
            # second group really reuses the first group's base instance.
            base_spec = traffic_service('base')
            first = pool.start(
                'first', (base_spec,), shared=('base',),
                traffic_limits={'base': 2}, fanout={})
            self.assertEqual(http_get(first['base'], '/identity')[0], 200)

            # Same binding identity, different cap -> ValueError, no group.
            with self.assertRaises(ValueError):
                pool.start(
                    'second', (traffic_service('base'),), shared=('base',),
                    traffic_limits={'base': 3}, fanout={})
            self.assertIsNone(pool.status('second'))
            self.assertEqual(pool.peak_children, 1)
            self.assertEqual(set(pool._groups), {'first'})

            # Same cap but a conflicting outgoing fanout declaration on a
            # shared caller is rejected as well.
            pool2 = DeploymentPool(8, repairable=True, traffic=True)
            base = traffic_service('base')
            worker = traffic_service('worker', ('base',))
            services = (base, worker)
            maps1 = ({'base': 2, 'worker': 8},
                     {('worker', 'base'): 1})
            pool2.start('a', services, shared=('base', 'worker'),
                        traffic_limits=maps1[0], fanout=maps1[1])
            with self.assertRaises(ValueError):
                pool2.start(
                    'b', (traffic_service('base'),
                          traffic_service('worker', ('base',))),
                    shared=('base', 'worker'),
                    traffic_limits={'base': 2, 'worker': 8},
                    fanout={('worker', 'base'): 2})
            self.assertIsNone(pool2.status('b'))
            self.assertEqual(pool2.peak_children, 2)
            pool.close('first')
            pool2.close('a')


class TrafficAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def _build_main_pool(self, base_limit=2, pool_size=8):
        pool = DeploymentPool(pool_size, repairable=True, traffic=True)
        front_gate = self.tmp / 'front-gate'
        base_park = self.tmp / 'base-park'
        base_counter = self.tmp / 'base.counter'
        main_services = (
            traffic_service('base', tmp=self.tmp, counter=base_counter,
                            park_gate=base_park),
            traffic_service('left', ('base',), tmp=self.tmp,
                            result_file=self.tmp / 'left.result',
                            fanout={'base': 1}),
            traffic_service('right', ('base',), tmp=self.tmp,
                            result_file=self.tmp / 'right.result',
                            fanout={'base': 1}),
            traffic_service('front', ('left', 'right'), tmp=self.tmp,
                            traffic_gate=front_gate,
                            token_file=self.tmp / 'front.token',
                            result_file=self.tmp / 'front.result',
                            fanout={'left': 1, 'right': 1}),
            traffic_service('metrics', tmp=self.tmp, value='metrics'),
        )
        limits = {'base': base_limit, 'left': 8, 'right': 8,
                  'front': 8, 'metrics': 8}
        fanout = {('front', 'left'): 1, ('front', 'right'): 1,
                  ('left', 'base'): 1, ('right', 'base'): 1}
        main_ports = pool.start(
            'main', main_services, shared=('base',),
            traffic_limits=limits, fanout=fanout)

        other_services = (
            traffic_service('base', tmp=self.tmp, counter=base_counter,
                            park_gate=base_park),
            traffic_service('viewer', ('base',), tmp=self.tmp,
                            result_file=self.tmp / 'viewer.result',
                            fanout={'base': 1}),
        )
        other_ports = pool.start(
            'other', other_services, shared=('base',),
            traffic_limits={'base': base_limit, 'viewer': 8},
            fanout={('viewer', 'base'): 1})
        return pool, main_ports, other_ports, dict(
            front_gate=front_gate, base_park=base_park,
            base_counter=base_counter)

    def test_full_shared_chain_admission_credentials_and_isolation(self):
        pool, ports, other_ports, gates = self._build_main_pool()
        try:
            base_park = gates['base_park']
            base_counter = gates['base_counter']
            front_gate = gates['front_gate']

            with pool._cond:
                metrics_inst = pool._groups['main'].private['metrics']
            metrics_pid = metrics_inst.child.pid
            self.assertEqual(http_get(ports['metrics'], '/identity'),
                             (200, b'metrics'))

            # Park the front inside its source before it issues any call.
            front_thread, front_holder = get_async(ports['front'], '/traffic')
            token_file = self.tmp / 'front.token'
            wait_until(token_file.exists)
            t0 = token_file.read_text('ascii').strip()
            self.assertTrue(t0)
            time.sleep(0.2)
            self.assertTrue(front_thread.is_alive())

            # Another group's public entry asking for the shared base while
            # the front chain holds the full demand is rejected (the spec
            # allows reject-or-admit; this implementation protects by
            # reservation and rejects).
            status, _ = http_get(other_ports['viewer'], '/traffic', timeout=10)
            self.assertEqual(status, 429)
            status, _ = http_get(ports['base'], '/traffic-leaf', timeout=10)
            self.assertEqual(status, 429)
            self.assertEqual(counter_value(base_counter), 0)

            # The unrelated metrics process keeps serving its own response.
            self.assertEqual(http_get(ports['metrics'], '/identity'),
                             (200, b'metrics'))
            self.assertEqual(metrics_inst.child.pid, metrics_pid)

            # Credential probes against the strict dependency listener never
            # reach the base source.
            strict_base = pool._groups['main'].traffic_entries['base'].port
            self.assertEqual(
                pool._groups['main'].traffic['base'].port, strict_base)
            self.assertEqual(raw_request(strict_base, '/traffic-leaf')[0], 403)
            self.assertEqual(
                raw_request(strict_base, '/traffic-leaf',
                            headers={'X-Pool-Call': ''})[0], 403)
            self.assertEqual(
                raw_request(strict_base, '/traffic-leaf',
                            headers={'X-Pool-Call': 'not-a-pool-token'})[0], 403)
            # A header carried to a PUBLIC entry is never a credential: the
            # request is still a new chain, which reservation refuses with 429
            # while the front chain protects the full base demand.
            self.assertEqual(
                raw_request(ports['base'], '/identity',
                            headers={'X-Pool-Call': 'spoofed'})[0], 429)
            # t0 is live but bound to front; front has no direct edge to base.
            self.assertEqual(
                raw_request(strict_base, '/traffic-leaf',
                             headers={'X-Pool-Call': t0})[0], 403)
            self.assertEqual(counter_value(base_counter), 0)

            # Release the parked front; both branches reach the shared base
            # and park inside it (base cap is 2, demand is exactly 2).
            base_park.write_text('hold')
            front_gate.write_text('go')
            wait_until(lambda: counter_value(base_counter) == 2)
            time.sleep(0.3)

            # While the two base GETs occupy the instance, another external
            # request to the base public entry is refused before the source.
            status, _ = http_get(ports['base'], '/identity', timeout=5)
            self.assertEqual(status, 429)
            status, _ = http_get(ports['base'], '/traffic-leaf', timeout=5)
            self.assertEqual(status, 429)
            time.sleep(0.2)
            self.assertEqual(counter_value(base_counter), 2)

            # Let the parked base calls finish; the whole chain completes.
            base_park.unlink()
            front_thread.join(20)
            self.assertFalse(front_thread.is_alive())
            self.assertNotIn('error', front_holder)
            self.assertEqual(front_holder['status'], 200)
            self.assertTrue(front_holder['body'].startswith(
                b'traffic-ok front left=1,right=1'))

            front_result = read_result(self.tmp / 'front.result')
            self.assertEqual(
                [(c['status'], c['body']) for c in front_result['results']['left']],
                [(200, 'traffic-ok left base=1')])
            self.assertEqual(
                [(c['status'], c['body']) for c in front_result['results']['right']],
                [(200, 'traffic-ok right base=1')])
            left_result = read_result(self.tmp / 'left.result')
            self.assertEqual(left_result['results']['base'][0]['status'], 200)
            self.assertEqual(left_result['results']['base'][0]['body'], 'base')
            self.assertEqual(counter_value(base_counter), 2)

            wait_until(lambda: pool._traffic_guard.active_chains == 0)

            # The root credential is now invalidated: replaying it (or sending
            # no credential) against the strict dependency port yields 403 and
            # the base source sees no extra leaf request.
            self.assertEqual(
                raw_request(strict_base, '/traffic-leaf',
                            headers={'X-Pool-Call': t0})[0], 403)
            self.assertEqual(
                raw_request(strict_base, '/traffic-leaf')[0], 403)
            time.sleep(0.2)
            self.assertEqual(counter_value(base_counter), 2)

            # The same stale header on the PUBLIC port is ignored as a
            # credential: the GET opens a fresh chain and reaches /identity.
            status, body = http_get(
                ports['base'], '/identity', headers={'X-Pool-Call': t0})
            self.assertEqual((status, body), (200, b'base'))
            self.assertEqual(counter_value(base_counter), 2)

            # Metrics still runs in its original process.
            self.assertEqual(http_get(ports['metrics'], '/identity'),
                             (200, b'metrics'))
            self.assertEqual(metrics_inst.child.pid, metrics_pid)
        finally:
            pool.close('other')
            pool.close('main')

    def test_demand_over_instance_cap_rejected_before_root_source(self):
        pool, ports, _other, gates = self._build_main_pool(base_limit=1)
        try:
            # Same shape: one front chain demands 2 concurrent base GETs,
            # but base's cap is 1 -> impossible even on an empty pool.
            status, body = http_get(ports['front'], '/traffic', timeout=10)
            self.assertEqual(status, 429)
            self.assertNotEqual(body, b'')
            # The front process never received the external GET.
            self.assertFalse((self.tmp / 'front.token').exists())
            self.assertFalse((self.tmp / 'front.result').exists())
            self.assertEqual(counter_value(gates['base_counter']), 0)
            # A direct base GET with demand 1 is still feasible (cap 1).
            status, _ = http_get(ports['base'], '/identity', timeout=10)
            self.assertEqual(status, 200)
        finally:
            pool.close('other')
            pool.close('main')

    def test_disconnected_external_client_still_allows_chain_to_complete(self):
        pool = DeploymentPool(8, repairable=True, traffic=True)
        front_gate = self.tmp / 'disc-front-gate'
        base_counter = self.tmp / 'disc-base.counter'
        services = (
            traffic_service('base', tmp=self.tmp, counter=base_counter),
            traffic_service('left', ('base',), tmp=self.tmp,
                            result_file=self.tmp / 'disc-left.result',
                            fanout={'base': 1}),
            traffic_service('right', ('base',), tmp=self.tmp,
                            result_file=self.tmp / 'disc-right.result',
                            fanout={'base': 1}),
            traffic_service('front', ('left', 'right'), tmp=self.tmp,
                            traffic_gate=front_gate,
                            token_file=self.tmp / 'disc-front.token',
                            result_file=self.tmp / 'disc-front.result',
                            fanout={'left': 1, 'right': 1}),
        )
        ports = pool.start(
            'disc', services, shared=('base',),
            traffic_limits={'base': 2, 'left': 8, 'right': 8, 'front': 8},
            fanout={('front', 'left'): 1, ('front', 'right'): 1,
                    ('left', 'base'): 1, ('right', 'base'): 1})
        try:
            # Open the public connection, send the GET and drop the client
            # side while the front is parked inside its source.
            sock = socket.create_connection(
                ('127.0.0.1', ports['front']), timeout=10)
            sock.sendall(b'GET /traffic HTTP/1.0\r\n\r\n')
            wait_until(lambda: (self.tmp / 'disc-front.token').exists())
            time.sleep(0.3)
            sock.close()

            front_gate.write_text('go')
            wait_until(lambda: (self.tmp / 'disc-front.result').exists(),
                       timeout=15)
            wait_until(lambda: counter_value(base_counter) == 2)
            result = read_result(self.tmp / 'disc-front.result')
            self.assertEqual(result['results']['left'][0]['status'], 200)
            self.assertEqual(result['results']['right'][0]['status'], 200)
            wait_until(lambda: pool._traffic_guard.active_chains == 0)

            # Quota and credentials are reset; a fresh compliant chain runs.
            status, body = http_get(ports['front'], '/traffic', timeout=20)
            self.assertEqual(status, 200, body)
            wait_until(lambda: counter_value(base_counter) == 4)
            wait_until(lambda: pool._traffic_guard.active_chains == 0)

            # The stale root credential no longer authorizes anything.
            t0 = (self.tmp / 'disc-front.token').read_text('ascii').strip()
            strict_base = pool._groups['disc'].traffic_entries['base'].port
            self.assertEqual(
                raw_request(strict_base, '/traffic-leaf',
                            headers={'X-Pool-Call': t0})[0], 403)
        finally:
            pool.close('disc')

    def test_edge_fanout_over_declaration_returns_429_without_source(self):
        pool = DeploymentPool(4, repairable=True, traffic=True)
        front_gate = self.tmp / 'edge-front-gate'
        left_park = self.tmp / 'left-park'
        left_counter = self.tmp / 'left.counter'
        token_file = self.tmp / 'edge-front.token'
        services = (
            traffic_service('left', tmp=self.tmp, counter=left_counter,
                            park_gate=left_park),
            traffic_service('front', ('left',), tmp=self.tmp,
                            traffic_gate=front_gate, token_file=token_file),
        )
        ports = pool.start(
            'edge', services,
            traffic_limits={'left': 8, 'front': 8},
            fanout={('front', 'left'): 1})
        try:
            front_thread, _holder = get_async(ports['front'], '/traffic')
            wait_until(token_file.exists)
            t0 = token_file.read_text('ascii').strip()
            strict_left = pool._groups['edge'].traffic_entries['left'].port

            # Hold the one allowed edge call inside the left source.
            left_park.write_text('hold')
            outcomes = {}

            def probe(label):
                try:
                    outcomes[label] = raw_request(
                        strict_left, '/traffic-leaf',
                        headers={'X-Pool-Call': t0}, timeout=10)[0]
                except BaseException as error:  # noqa: BLE001
                    outcomes[label] = repr(error)

            t1 = threading.Thread(target=probe, args=('a',), daemon=True)
            t2 = threading.Thread(target=probe, args=('b',), daemon=True)
            t1.start()
            wait_until(lambda: counter_value(left_counter) == 1)
            t2.start()
            t2.join(8)
            self.assertEqual(outcomes.get('b'), 429)
            self.assertEqual(counter_value(left_counter), 1)

            # Release the accepted probe; it completes with 200.
            left_park.unlink()
            t1.join(8)
            self.assertEqual(outcomes.get('a'), 200)
            self.assertEqual(counter_value(left_counter), 1)

            # Now the parked real front may issue its own compliant call.
            front_gate.write_text('go')
            front_thread.join(20)
            self.assertFalse(front_thread.is_alive())
            wait_until(lambda: counter_value(left_counter) == 2)
        finally:
            pool.close('edge')

    def test_repair_restores_cached_port_and_original_declarations(self):
        pool = DeploymentPool(4, repairable=True, traffic=True)
        base_counter = self.tmp / 'repair-base.counter'
        services = (
            traffic_service('base', tmp=self.tmp, counter=base_counter),
            traffic_service('front', ('base',), tmp=self.tmp,
                            result_file=self.tmp / 'repair-front.result',
                            fanout={'base': 1}),
        )
        ports = pool.start(
            'repair', services,
            traffic_limits={'base': 2, 'front': 8},
            fanout={('front', 'base'): 1})
        cached_base = ports['base']
        try:
            with pool._cond:
                base_inst = pool._groups['repair'].private['base']
            old_pid = base_inst.child.pid
            os.kill(old_pid, signal.SIGKILL)
            base_inst.child.wait()
            wait_until(lambda: http_get(cached_base, '/identity')[0] == 503)
            self.assertEqual(http_get(ports['front'], '/identity')[0], 503)

            self.assertIsNone(pool.repair('repair', 'base'))
            self.assertEqual(ports['base'], cached_base)
            with pool._cond:
                self.assertIsNotNone(base_inst.child)
                self.assertNotEqual(base_inst.child.pid, old_pid)
            self.assertEqual(http_get(cached_base, '/identity'),
                             (200, b'base'))

            # Compliant traffic through the unchanged declarations and cache.
            status, body = http_get(ports['front'], '/traffic', timeout=20)
            self.assertEqual(status, 200, body)
            wait_until(lambda: counter_value(base_counter) == 1)
            result = read_result(self.tmp / 'repair-front.result')
            self.assertEqual(result['results']['base'][0]['status'], 200)
            wait_until(lambda: pool._traffic_guard.active_chains == 0)
        finally:
            pool.close('repair')

    def test_shared_base_exit_repair_restores_both_groups_cached_ports(self):
        pool, ports, other_ports, gates = self._build_main_pool(base_limit=2)
        base_counter = gates['base_counter']
        try:
            self.assertEqual(other_ports['base'], ports['base'])
            with pool._cond:
                base_inst = pool._instances[
                    pool._groups['main'].signatures['base']]
            old_pid = base_inst.child.pid

            os.kill(old_pid, signal.SIGKILL)
            base_inst.child.wait()
            wait_until(lambda: http_get(ports['base'], '/identity')[0] == 503)
            # Every entry that directly or indirectly binds the instance 503s.
            self.assertEqual(http_get(ports['front'], '/identity')[0], 503)
            self.assertEqual(http_get(ports['left'], '/identity')[0], 503)
            self.assertEqual(http_get(other_ports['viewer'], '/identity')[0], 503)
            # Unrelated metrics keeps its original process response.
            self.assertEqual(http_get(ports['metrics'], '/identity'),
                             (200, b'metrics'))

            self.assertIsNone(pool.repair('main', 'base'))
            self.assertEqual(ports['base'], other_ports['base'])
            with pool._cond:
                self.assertNotEqual(base_inst.child.pid, old_pid)
                self.assertIsNone(base_inst.child.poll())
            self.assertEqual(http_get(ports['base'], '/identity'),
                             (200, b'base'))

            # The original declarations and cached ports admit chains again.
            gates['front_gate'].write_text('go')
            status, body = http_get(ports['front'], '/traffic', timeout=20)
            self.assertEqual(status, 200, body)
            wait_until(lambda: counter_value(base_counter) == 2)
            front_result = read_result(self.tmp / 'front.result')
            self.assertEqual(front_result['results']['left'][0]['status'], 200)
            self.assertEqual(front_result['results']['right'][0]['status'], 200)

            status, body = http_get(other_ports['viewer'], '/traffic', timeout=20)
            self.assertEqual(status, 200, body)
            wait_until(lambda: counter_value(base_counter) == 3)
            viewer_result = read_result(self.tmp / 'viewer.result')
            self.assertEqual(viewer_result['results']['base'][0]['status'], 200)
            wait_until(lambda: pool._traffic_guard.active_chains == 0)
        finally:
            pool.close('other')
            pool.close('main')

    def test_pool_caps_unfinished_chains_at_32(self):
        pool = DeploymentPool(8, repairable=True, traffic=True)
        gate = self.tmp / 'cap-gate'
        counts = (7, 7, 6, 6, 6)
        services = []
        limits = {}
        for i, count in enumerate(counts):
            name = f'svc{i}'
            services.append(traffic_service(
                name, tmp=self.tmp, traffic_gate=gate,
                token_file=self.tmp / f'cap-token-{i}'))
            limits[name] = 8
        ports = pool.start('cap', tuple(services),
                           traffic_limits=limits, fanout={})
        threads = []
        holders = []
        for i, count in enumerate(counts):
            for _ in range(count):
                thread, holder = get_async(ports[f'svc{i}'], '/traffic',
                                            timeout=30)
                threads.append(thread)
                holders.append(holder)
        wait_until(lambda: pool._traffic_guard.active_chains == 32,
                   timeout=15)
        # The 33rd unfinished chain is rejected pool-wide.
        status, _ = http_get(ports['svc4'], '/traffic', timeout=5)
        self.assertEqual(status, 429)

        gate.write_text('go')
        for thread in threads:
            thread.join(25)
            self.assertFalse(thread.is_alive())
        for holder in holders:
            self.assertNotIn('error', holder)
            self.assertEqual(holder['status'], 200)
        wait_until(lambda: pool._traffic_guard.active_chains == 0)
        pool.close('cap')


if __name__ == '__main__':
    unittest.main()
