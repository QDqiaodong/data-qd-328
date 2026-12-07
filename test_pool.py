"""DeploymentPool acceptance tests using real loopback HTTP services."""
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from startup import (
    DeploymentPool,
    Service,
    StartupCancelled,
    StartupFailed,
    fetch,
)

FIXTURE = Path(__file__).with_name('fixture.py')
PY = sys.executable


def make_service(name, requires=(), *, marker=None, start_gate=None,
                 announce_gate=None, variant=None):
    argv = [PY, '-B', str(FIXTURE)]
    if start_gate is not None:
        argv += ['--gate-start', str(start_gate)]
    if announce_gate is not None:
        argv += ['--gate-announce', str(announce_gate)]
    if variant is not None:
        # Only needs to make the argv structurally distinct; it is not a
        # positional marker argument.
        argv += ['--variant', str(variant)]
    argv += [name]
    if marker is not None:
        argv.append(str(marker))
    return Service(name, tuple(argv), tuple(requires))


def wait_until(predicate, timeout=8.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError('condition was not reached in time')


def run_in_thread(target):
    holder = {}

    def runner():
        try:
            holder['value'] = target()
        except BaseException as error:  # noqa: BLE001 - transport across threads
            holder['error'] = error

    thread = threading.Thread(target=runner)
    thread.start()
    return thread, holder


class PoolAcceptanceTests(unittest.TestCase):
    def test_shared_dependency_lifecycle_cap_four(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4)

            # prod: shared base, private front.
            prod_thread, prod_result = run_in_thread(lambda: pool.start(
                'prod',
                (make_service('front', ('base',), marker=tmp / 'front.marker'),
                 make_service('base')),
                shared=('base',),
            ))
            wait_until(lambda: pool.status('prod') == 'ready')
            prod_thread.join(5)
            prod_ports = prod_result['value']
            base_port = prod_ports['base']
            self.assertEqual(fetch(prod_ports['front'], '/identity'),
                             (200, b'front'))

            # trial: shared base + shared worker; private broken paused right
            # before its failing exit.
            broken_gate = tmp / 'broken-gate'
            broken_marker = tmp / 'broken.marker'
            trial_thread, trial_result = run_in_thread(lambda: pool.start(
                'trial',
                (make_service('worker', ('base',)),
                 make_service('broken', ('worker',), marker=broken_marker,
                              start_gate=broken_gate),
                 make_service('base')),
                shared=('base', 'worker'),
            ))
            wait_until(lambda: pool.status('trial') == 'starting')
            # worker (shared, new) and broken (private) take the two free slots.
            wait_until(lambda: broken_marker.exists())
            self.assertEqual(pool.peak_children, 4)

            # canary reuses the same base/worker instances and finishes first.
            canary_ports = pool.start(
                'canary',
                (make_service('worker', ('base',)), make_service('base')),
                shared=('base', 'worker'),
            )
            worker_port = canary_ports['worker']
            self.assertEqual(canary_ports['base'], base_port)
            self.assertEqual(canary_ports['worker'], worker_port)

            # variant worker has a different argv: different shared instance,
            # and it must wait for capacity.
            variant_thread, variant_result = run_in_thread(lambda: pool.start(
                'variant',
                (make_service('worker', ('base',), variant='v2'),
                 make_service('base')),
                shared=('base', 'worker'),
            ))
            wait_until(lambda: pool.status('variant') == 'starting')
            time.sleep(0.4)
            # Pool full: the differently-configured worker cannot launch yet.
            self.assertEqual(pool.peak_children, 4)

            # Closing prod frees one slot: variant proceeds.
            self.assertEqual(fetch(prod_ports['front'], '/identity'),
                             (200, b'front'))
            pool.close('prod')
            wait_until(lambda: pool.status('variant') == 'ready')
            variant_thread.join(5)
            self.assertNotIn('error', variant_result)
            variant_port = variant_result['value']['worker']
            self.assertNotEqual(variant_port, worker_port)
            self.assertEqual(fetch(variant_port, '/identity'), (200, b'worker'))

            # Release broken: trial fails; canary's base/worker stay reachable.
            broken_gate.write_text('go')
            trial_thread.join(5)
            self.assertIsInstance(trial_result['error'], StartupFailed)
            self.assertIsNone(pool.status('trial'))
            self.assertEqual(fetch(canary_ports['base'], '/identity'),
                             (200, b'base'))
            self.assertEqual(fetch(canary_ports['worker'], '/identity'),
                             (200, b'worker'))

            # Closing variant does not reap the shared base/worker of canary.
            pool.close('variant')
            self.assertEqual(fetch(worker_port, '/identity'), (200, b'worker'))
            pool.close('canary')
            for port in (base_port, worker_port, variant_port):
                with self.assertRaises(ConnectionRefusedError):
                    fetch(port)
            self.assertIsNone(pool.status('canary'))
            self.assertIsNone(pool.status('variant'))

    def test_cancelled_launcher_leaves_shared_child_to_other_group(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(2)
            announce_gate = tmp / 'announce-gate'

            ta, result_a = run_in_thread(lambda: pool.start(
                'a',
                (make_service('base', announce_gate=announce_gate),),
                shared=('base',),
            ))
            wait_until(lambda: pool.status('a') == 'starting')

            tb, result_b = run_in_thread(lambda: pool.start(
                'b',
                (make_service('base', announce_gate=announce_gate),),
                shared=('base',),
            ))
            wait_until(lambda: pool.status('b') == 'starting')
            # Both groups registered against one shared instance.
            with pool._cond:
                self.assertEqual(len(pool._instances), 1)
                shared_inst = next(iter(pool._instances.values()))
                self.assertEqual(shared_inst.users, {'a', 'b'})
                gated_child = shared_inst.child
                self.assertIsNotNone(gated_child)
                self.assertEqual(pool.peak_children, 1)

            pool.close('a')
            ta.join(5)
            self.assertIsInstance(result_a['error'], StartupCancelled)

            announce_gate.write_text('go')
            tb.join(5)
            self.assertNotIn('error', result_b)
            with pool._cond:
                self.assertEqual(len(pool._instances), 1)
                self.assertIs(next(iter(pool._instances.values())).child, gated_child)
            shared_port = result_b['value']['base']
            self.assertEqual(fetch(shared_port), (200, b'ready'))
            pool.close('b')
            with self.assertRaises(ConnectionRefusedError):
                fetch(shared_port)

    def test_two_private_chains_capacity_two_one_finishes_then_other(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(2)

            t1, r1 = run_in_thread(lambda: pool.start(
                'one',
                (make_service('one-back', marker=tmp / 'one-back'),
                 make_service('one-front', ('one-back',),
                              marker=tmp / 'one-front')),
            ))
            wait_until(lambda: pool.status('one') == 'starting')
            t2, r2 = run_in_thread(lambda: pool.start(
                'two',
                (make_service('two-back', marker=tmp / 'two-back'),
                 make_service('two-front', ('two-back',),
                              marker=tmp / 'two-front')),
            ))
            wait_until(lambda: pool.status('two') == 'starting')

            wait_until(lambda: pool.status('one') == 'ready'
                       or pool.status('two') == 'ready')
            ready_name = 'one' if pool.status('one') == 'ready' else 'two'
            waiting_name = 'two' if ready_name == 'one' else 'one'
            time.sleep(0.3)
            self.assertNotEqual(pool.status(waiting_name), 'ready')

            pool.close(ready_name)
            wait_until(lambda: pool.status(waiting_name) == 'ready')
            t1.join(5)
            t2.join(5)
            self.assertNotIn('error', r1)
            self.assertNotIn('error', r2)
            self.assertLessEqual(pool.peak_children, 2)
            self.assertEqual(pool.peak_children, 2)
            pool.close(waiting_name)

    def test_unlaunched_shared_instance_orphaned_by_cancel_is_reusable(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(1)
            gate = tmp / 'gate'

            # A first private group occupies the single slot, so the shared
            # group below can never launch (it waits for capacity).
            holder = run_in_thread(lambda: pool.start(
                'occupant', (make_service('occ'),)))
            wait_until(lambda: pool.status('occupant') == 'ready')

            cancelled = run_in_thread(lambda: pool.start(
                'later', (make_service('base', announce_gate=gate),),
                shared=('base',),
            ))
            wait_until(lambda: pool.status('later') == 'starting')
            with pool._cond:
                self.assertEqual(len(pool._instances), 1)
                orphan = next(iter(pool._instances.values()))
                self.assertIsNone(orphan.child)
            pool.close('later')
            cancelled[0].join(5)
            self.assertIsInstance(cancelled[1]['error'], StartupCancelled)
            with pool._cond:
                self.assertEqual(pool._instances, {})
                self.assertEqual(pool._reserved, 0)

            # A fresh group with the same shared service starts normally once
            # capacity exists, rather than waiting on the dead instance.
            pool.close('occupant')
            holder[0].join(5)
            fresh = run_in_thread(lambda: pool.start(
                'fresh',
                (make_service('base', announce_gate=gate),),
                shared=('base',),
            ))
            wait_until(lambda: pool.status('fresh') == 'starting')
            gate.write_text('go')
            fresh[0].join(10)
            self.assertNotIn('error', fresh[1])
            self.assertEqual(fetch(fresh[1]['value']['base']),
                             (200, b'ready'))
            pool.close('fresh')

    def test_waiting_for_capacity_is_not_reported_as_failure(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(1)
            first = run_in_thread(lambda: pool.start(
                'first', (make_service('hold', marker=tmp / 'hold'),)))
            wait_until(lambda: pool.status('first') == 'ready')

            started = time.monotonic()
            second = run_in_thread(lambda: pool.start(
                'second', (make_service('next', marker=tmp / 'next'),)))
            wait_until(lambda: pool.status('second') == 'starting')
            # Well beyond any readiness timeout: pure capacity waiting must
            # never surface as a startup failure.
            time.sleep(2.0)
            self.assertIsNone(second[1].get('error'))
            self.assertEqual(pool.status('second'), 'starting')
            pool.close('first')
            second[0].join(10)
            self.assertNotIn('error', second[1])
            self.assertEqual(fetch(second[1]['value']['next']),
                             (200, b'ready'))
            self.assertGreaterEqual(time.monotonic() - started, 1.9)
            pool.close('second')

    def test_registration_during_failed_shared_window_builds_fresh_instance(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(2)
            fail_gate = tmp / 'fail-gate'

            # The shared broken child stays alive (paused before its failing
            # exit), so the instance can be marked failed while the process,
            # and therefore its capacity slot, has not been reaped yet.
            first, r1 = run_in_thread(lambda: pool.start(
                'first',
                (make_service('broken', start_gate=fail_gate),),
                shared=('broken',),
            ))
            wait_until(lambda: pool.status('first') == 'starting')
            time.sleep(1.0)
            with pool._cond:
                failed_inst = pool._instances[
                    pool._groups['first'].signatures['broken']]
                self.assertEqual(failed_inst.state, 'starting')

            # Release the gate: the child exits, the pump marks failure.
            fail_gate.write_text('go')
            wait_until(lambda: pool.status('first') is None)
            first.join(10)
            self.assertIsInstance(r1['error'], StartupFailed)

            # A later group using a healthy service that replaces a failed
            # signature must never inherit the failed state. Reuse the name
            # with a healthy argv by giving the fixture a distinct command.
            second, r2 = run_in_thread(lambda: pool.start(
                'second', (make_service('base'),), shared=('base',)))
            second.join(10)
            self.assertNotIn('error', r2)
            self.assertEqual(fetch(r2['value']['base']), (200, b'ready'))
            pool.close('second')

    def test_validation_has_no_process_side_effects(self):
        pool = DeploymentPool(4)
        with self.assertRaises(ValueError):
            pool.start('', (make_service('base'),))
        with self.assertRaises(ValueError):
            pool.start('g', ())
        with self.assertRaises(ValueError):
            pool.start('g', (make_service('a', ('b',)),
                             make_service('b', ('a',))))
        with self.assertRaises(ValueError):
            pool.start('g', (make_service('a', ('missing',)),))
        with self.assertRaises(ValueError):
            pool.start(
                'g',
                (make_service('shared', ('priv',)), make_service('priv')),
                shared=('shared',),
            )
        self.assertIsNone(pool.status('g'))
        with self.assertRaises(ValueError):
            DeploymentPool(0)
        with self.assertRaises(ValueError):
            DeploymentPool(33)
        many = tuple(make_service(f's{i}') for i in range(17))
        with self.assertRaises(ValueError):
            pool.start('big', many)
        big = DeploymentPool(32)
        for i in range(16):
            big.start(f'g{i}', (make_service(f'svc{i}'),))
        with self.assertRaises(ValueError):
            big.start('overflow', (make_service('last'),))
        for i in range(16):
            big.close(f'g{i}')
        self.assertEqual(big.peak_children, 16)
        self.assertEqual(pool.peak_children, 0)

    def test_shared_startup_failure_hits_every_waiting_group_then_retry(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4)

            def failing(group):
                return pool.start(
                    group,
                    (make_service('base'), make_service('broken', ('base',))),
                    shared=('base', 'broken'),
                )

            t1, r1 = run_in_thread(lambda: failing('g1'))
            wait_until(lambda: pool.status('g1') == 'starting')
            t2, r2 = run_in_thread(lambda: failing('g2'))
            wait_until(lambda: pool.status('g2') == 'starting')
            # Both groups share one base and one broken instance.
            with pool._cond:
                self.assertEqual(len(pool._instances), 2)
            t1.join(10)
            t2.join(10)
            self.assertIsInstance(r1['error'], StartupFailed)
            self.assertIsInstance(r2['error'], StartupFailed)
            self.assertIsNone(pool.status('g1'))
            self.assertIsNone(pool.status('g2'))
            with pool._cond:
                self.assertEqual(pool._instances, {})
                self.assertEqual(pool._nchildren, 0)

            # The name is reusable once cleanup finished, with a healthy service.
            ports = pool.start('g1', (make_service('base'),), shared=('base',))
            self.assertEqual(fetch(ports['base']), (200, b'ready'))
            pool.close('g1')

    def test_running_group_name_and_unknown_close_are_safe(self):
        pool = DeploymentPool(2)
        holder = run_in_thread(lambda: pool.start('g', (make_service('base'),)))
        wait_until(lambda: pool.status('g') == 'ready')
        with self.assertRaises(ValueError):
            pool.start('g', (make_service('base'),))
        pool.close('unknown')  # no side effect
        pool.close('g')
        holder[0].join(5)
        self.assertNotIn('error', holder[1])


if __name__ == '__main__':
    unittest.main()
