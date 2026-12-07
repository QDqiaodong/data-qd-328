"""Acceptance tests for in-place configuration rollouts on real loopback services."""
import os
import signal
import sys
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory

import startup
from startup import (
    DeploymentPool,
    Service,
    StartupFailed,
    fetch,
)

FIXTURE = Path(__file__).with_name('fixture.py')
PY = sys.executable


def service(name, requires=(), *, value=None, hold_gate=None,
            announce_gate=None, fail_once=None, marker=None):
    argv = [PY, '-B', str(FIXTURE)]
    if value is not None:
        argv += ['--value', str(value)]
    if hold_gate is not None:
        argv += ['--hold-gate', str(hold_gate)]
    if announce_gate is not None:
        argv += ['--gate-announce', str(announce_gate)]
    if fail_once is not None:
        argv += ['--fail-once', str(fail_once)]
    argv.append(name)
    if marker is not None:
        argv.append(str(marker))
    return Service(name, tuple(argv), tuple(requires))


def wait_until(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError('condition was not reached in time')


def get_async(port, path):
    holder = {}

    def worker():
        try:
            client = HTTPConnection('127.0.0.1', port, timeout=20)
            client.request('GET', path)
            response = client.getresponse()
            holder['status'] = response.status
            holder['body'] = response.read()
            client.close()
        except BaseException as error:  # noqa: BLE001 - transport across threads
            holder['error'] = error

    thread = threading.Thread(target=worker)
    thread.start()
    return thread, holder


class RolloutValidationTests(unittest.TestCase):
    def test_constructor_flags(self):
        with self.assertRaisesRegex(ValueError, 'repairable'):
            DeploymentPool(4, rollouts=True)
        with self.assertRaisesRegex(ValueError, 'mutually exclusive'):
            DeploymentPool(4, repairable=True, downloads=True, rollouts=True)
        # Non-rollout pools keep working and reject the new method.
        pool = DeploymentPool(2, repairable=True)
        with self.assertRaisesRegex(ValueError, 'rollout mode'):
            pool.rollout('g', 's', (PY, '-c', 'pass'))
        pool2 = DeploymentPool(2)
        with self.assertRaisesRegex(ValueError, 'rollout mode'):
            pool2.rollout('g', 's', (PY, '-c', 'pass'))

    def test_bad_arguments_raise_value_error_without_side_effects(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4, repairable=True, rollouts=True)
            ports = pool.start(
                'blue',
                (service('base', marker=tmp / 'base'),
                 service('api', ('base',), marker=tmp / 'api'),
                 service('front', ('api',), marker=tmp / 'front')),
                shared=('base',),
            )
            with self.assertRaises(ValueError):
                pool.rollout('', 'api', (PY, '-c', 'pass'))
            with self.assertRaises(ValueError):
                pool.rollout('blue', '', (PY, '-c', 'pass'))
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'api', ())
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'api', 'not-a-sequence')
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'api', (PY, ''))
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'api', (PY, '-c', 'pass'),
                             observe=object())
            with self.assertRaises(ValueError):
                pool.rollout('missing', 'api', (PY, '-c', 'pass'))
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'missing', (PY, '-c', 'pass'))
            # Shared services are outside the private rollout contract.
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'base', (PY, '-c', 'pass'))
            self.assertEqual(pool.peak_children, 3)
            self.assertEqual(fetch(ports['api'], '/value'), (200, b'api'))
            pool.close('blue')

    def test_unhealthy_target_is_rejected(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4, repairable=True, rollouts=True)
            ports = pool.start(
                'blue',
                (service('api', marker=tmp / 'api'),),
            )
            with pool._cond:
                inst = pool._groups['blue'].private['api']
            os.kill(inst.child.pid, signal.SIGKILL)
            wait_until(lambda: inst.child.poll() is not None)
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'api',
                             (PY, '-B', str(FIXTURE), 'api'))
            self.assertEqual(fetch(ports['api'], '/value')[0], 503)
            pool.close('blue')


class RolloutAcceptanceTests(unittest.TestCase):
    def test_full_rollout_lifecycle_with_generation_pinning(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            hold_gate = tmp / 'hold'
            pool = DeploymentPool(6, repairable=True, rollouts=True)

            # blue: shared base, private api, private front.  The front keeps
            # a hold gate so a request can be parked inside the old process
            # across the cutover.  The base carries no marker so its argv is
            # identical to green's base and the two groups really share it.
            blue = pool.start(
                'blue',
                (service('base'),
                 service('api', ('base',), marker=tmp / 'api.marker'),
                 service('front', ('api',), hold_gate=hold_gate,
                         marker=tmp / 'front.marker')),
                shared=('base',),
            )
            # green shares the very same base instance.
            green = pool.start(
                'green',
                (service('base'),
                 service('view', ('base',), marker=tmp / 'view.marker')),
                shared=('base',),
            )
            self.assertEqual(blue['base'], green['base'])
            with pool._cond:
                signatures = pool._groups['blue'].signatures
                base_inst = pool._instances[signatures['base']]
                old_api = pool._groups['blue'].private['api']
                old_front = pool._groups['blue'].private['front']
                # One shared base instance backs both groups.
                self.assertIs(
                    pool._instances[pool._groups['green'].signatures['base']],
                    base_inst)
            base_pid = base_inst.child.pid
            old_api_pid = old_api.child.pid
            old_front_pid = old_front.child.pid
            self.assertEqual(pool.peak_children, 4)
            self.assertEqual(fetch(blue['api'], '/value'), (200, b'api'))
            self.assertEqual(fetch(blue['front'], '/value'),
                             (200, b'front'))

            # ---- first candidate pauses before announcing, then fails ----
            announce_gate = tmp / 'announce'
            fail_once = tmp / 'fail-once'
            candidate_marker = tmp / 'api2.marker'
            new_argv = [
                PY, '-B', str(FIXTURE),
                '--gate-announce', str(announce_gate),
                '--fail-once', str(fail_once),
                '--value', 'api-v2',
                'api', str(candidate_marker),
            ]
            fail_once.write_text('fail')
            first = {}
            t1 = threading.Thread(
                target=lambda: first.setdefault(
                    'r', _try(pool.rollout, 'blue', 'api', new_argv)))
            t1.start()
            wait_until(lambda: candidate_marker.exists())
            # While the candidate is parked pre-announcement, the old api
            # still answers on the original public port.
            self.assertEqual(fetch(blue['api'], '/value'), (200, b'api'))
            self.assertEqual(pool.peak_children, 5)
            announce_gate.write_text('go')
            t1.join(15)
            self.assertIsInstance(first['r'], StartupFailed)
            # Old generation untouched after the failed attempt.
            self.assertEqual(fetch(blue['api'], '/value'), (200, b'api'))
            self.assertEqual(fetch(blue['front'], '/chain'),
                             (200, b'front,api,base'))
            with pool._cond:
                self.assertEqual(
                    pool._groups['blue'].private['api'].child.pid,
                    old_api_pid)
                self.assertEqual(pool._nchildren, 4)
                self.assertEqual(pool._reserved, 0)

            # ---- retry: park one request in the old front first ----------
            parked, parked_result = get_async(blue['front'], '/hold')
            time.sleep(0.5)
            self.assertTrue(parked.is_alive())

            switching = threading.Event()

            def observe(phase):
                self.assertEqual(phase, 'switching')
                switching.set()

            # Same command; the consumed one-shot failure no longer exists and
            # the announce gate file is already present, so it runs straight
            # through readiness this time.
            parked_rollout = {}

            def do_rollout():
                parked_rollout['r'] = pool.rollout(
                    'blue', 'api', new_argv, observe=observe)

            t2 = threading.Thread(target=do_rollout)
            t2.start()
            self.assertTrue(switching.wait(10))

            # New external GETs to the original public ports read the new
            # configuration; one of them parks inside the new front.
            api_status, api_body = fetch(blue['api'], '/value')
            self.assertEqual((api_status, api_body), (200, b'api-v2'))
            new_front, new_front_result = get_async(blue['front'], '/hold')

            # green still reaches the same, untouched shared base process.
            self.assertEqual(fetch(green['view'], '/chain'),
                             (200, b'view,base'))
            self.assertEqual(base_inst.child.pid, base_pid)
            self.assertTrue(parked.is_alive())

            # Release both parked requests.
            hold_gate.write_text('go')
            parked.join(15)
            new_front.join(15)
            t2.join(15)
            self.assertIsNone(parked_rollout['r'])
            self.assertNotIn('error', parked_result)
            self.assertNotIn('error', new_front_result)
            # The request admitted before the cutover walked the whole chain
            # on the old generation; the post-cutover one reads the new api.
            self.assertEqual(parked_result['status'], 200)
            self.assertEqual(parked_result['body'], b'front|api=api')
            self.assertEqual(new_front_result['status'], 200)
            self.assertEqual(new_front_result['body'], b'front|api=api-v2')

            # Capacity, process replacement and stable entry checks.
            self.assertEqual(pool.peak_children, 6)
            self.assertLessEqual(pool.peak_children, 6)
            wait_until(lambda: old_api.child.poll() is not None)
            wait_until(lambda: old_front.child.poll() is not None)
            with pool._cond:
                self.assertEqual(pool._nchildren, 4)
                self.assertEqual(pool._reserved, 0)
            ports_after = pool.status('blue')
            self.assertEqual(ports_after, 'ready')
            self.assertEqual(fetch(blue['api'], '/value'),
                             (200, b'api-v2'))
            self.assertEqual(fetch(blue['front'], '/chain'),
                             (200, b'front,api,base'))
            self.assertEqual(fetch(green['view'], '/chain'),
                             (200, b'view,base'))

            # ---- repair after rollout uses the effective configuration ----
            with pool._cond:
                new_api = pool._groups['blue'].private['api']
            new_api_pid = new_api.child.pid
            self.assertNotEqual(new_api_pid, old_api_pid)
            os.kill(new_api_pid, signal.SIGKILL)
            new_api.child.wait()
            wait_until(lambda: fetch(blue['api'], '/value')[0] == 503)
            self.assertEqual(fetch(green['view'], '/chain'),
                             (200, b'view,base'))
            self.assertIsNone(pool.repair('blue', 'api'))
            self.assertEqual(fetch(blue['api'], '/value'),
                             (200, b'api-v2'))
            # The original front entry still serves, now against the repaired
            # new-generation api.
            status, body = fetch(blue['front'], '/hold')
            self.assertEqual(status, 200)
            self.assertEqual(body, b'front|api=api-v2')
            self.assertEqual(fetch(green['view'], '/chain'),
                             (200, b'view,base'))

            pool.close('green')
            pool.close('blue')
            for port in blue.values():
                with self.assertRaises(ConnectionRefusedError):
                    fetch(port)

    def test_capacity_rejection_keeps_the_old_chain(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(3, repairable=True, rollouts=True)
            ports = pool.start(
                'blue',
                (service('base', marker=tmp / 'base'),
                 service('api', ('base',), marker=tmp / 'api'),
                 service('front', ('api',), marker=tmp / 'front')),
                shared=('base',),
            )
            self.assertEqual(pool.peak_children, 3)
            argv = (PY, '-B', str(FIXTURE), '--value', 'api-v2', 'api')
            with self.assertRaises(StartupFailed):
                pool.rollout('blue', 'api', argv)
            # No spare generation was even spawned.
            self.assertEqual(pool.peak_children, 3)
            self.assertEqual(fetch(ports['api'], '/value'), (200, b'api'))
            self.assertEqual(fetch(ports['front'], '/chain'),
                             (200, b'front,api,base'))
            self.assertEqual(fetch(ports['base'], '/value'),
                             (200, b'base'))
            pool.close('blue')

    def test_mutating_calls_overlapping_a_rollout_are_rejected(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4, repairable=True, rollouts=True)
            ports = pool.start(
                'blue',
                (service('api', marker=tmp / 'api'),),
            )
            announce_gate = tmp / 'announce'
            new_argv = [PY, '-B', str(FIXTURE),
                        '--gate-announce', str(announce_gate),
                        '--value', 'api-v2', 'api']
            result = {}
            thread = threading.Thread(
                target=lambda: result.setdefault(
                    'r', _try(pool.rollout, 'blue', 'api', new_argv)))
            thread.start()
            time.sleep(0.5)
            self.assertEqual(pool.status('blue'), 'ready')
            with self.assertRaises(ValueError):
                pool.close('blue')
            with self.assertRaises(ValueError):
                pool.repair('blue', 'api')
            with self.assertRaises(ValueError):
                pool.rollout('blue', 'api', new_argv)
            # The old generation kept serving while the candidate parked.
            self.assertEqual(fetch(ports['api'], '/value'), (200, b'api'))
            announce_gate.write_text('go')
            thread.join(15)
            self.assertIsNone(result['r'])
            self.assertEqual(fetch(ports['api'], '/value'),
                             (200, b'api-v2'))
            pool.close('blue')

    def test_observer_exception_does_not_break_the_rollout(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4, repairable=True, rollouts=True)
            ports = pool.start(
                'blue',
                (service('api', marker=tmp / 'api'),),
            )

            def observe(_phase):
                raise RuntimeError('observer blew up')

            self.assertIsNone(pool.rollout(
                'blue', 'api',
                (PY, '-B', str(FIXTURE), '--value', 'api-v2', 'api'),
                observe=observe))
            self.assertEqual(fetch(ports['api'], '/value'),
                             (200, b'api-v2'))
            pool.close('blue')

    def test_new_request_waiting_past_the_switch_window_gets_503(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(3, repairable=True, rollouts=True)
            ports = pool.start(
                'blue',
                (service('api', marker=tmp / 'api'),),
            )
            entry = pool._groups['blue'].entries['api']
            original_timeout = startup._SWITCH_TIMEOUT
            startup._SWITCH_TIMEOUT = 0.3
            try:
                with pool._cond:
                    entry.switching = True
                    pool._cond.notify_all()
                started = time.monotonic()
                status, _ = fetch(ports['api'], '/value')
                elapsed = time.monotonic() - started
                self.assertEqual(status, 503)
                self.assertGreaterEqual(elapsed, 0.25)
            finally:
                with pool._cond:
                    entry.switching = False
                    pool._cond.notify_all()
                startup._SWITCH_TIMEOUT = original_timeout
            self.assertEqual(fetch(ports['api'], '/value'),
                             (200, b'api'))
            pool.close('blue')


def _try(function, *args, **kwargs):
    try:
        return function(*args, **kwargs)
    except BaseException as error:  # noqa: BLE001 - transport across threads
        return error


if __name__ == '__main__':
    unittest.main()
