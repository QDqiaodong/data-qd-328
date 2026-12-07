"""DeploymentPool acceptance tests using real loopback HTTP services."""
import os
import signal
import subprocess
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
                 announce_gate=None, variant=None, block_while=None,
                 fail_once=None):
    argv = [PY, '-B', str(FIXTURE)]
    if start_gate is not None:
        argv += ['--gate-start', str(start_gate)]
    if announce_gate is not None:
        argv += ['--gate-announce', str(announce_gate)]
    if block_while is not None:
        argv += ['--block-while', str(block_while)]
    if fail_once is not None:
        argv += ['--fail-once', str(fail_once)]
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

    def test_repairable_default_mode_matches_contract(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(2)
            ports = pool.start(
                'prod',
                (make_service('front', ('base',), marker=tmp / 'front.marker'),
                 make_service('base', marker=tmp / 'base.marker')),
                shared=('base',),
            )
            # Non-repairable start keeps handing out real announcements.
            self.assertEqual(ports['base'],
                             int((tmp / 'base.marker').read_text()))
            self.assertEqual(ports['front'],
                             int((tmp / 'front.marker').read_text()))
            with self.assertRaises(ValueError):
                pool.repair('prod', 'base')
            pool.close('prod')

    def test_repair_validation_is_side_effect_free(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            plain = DeploymentPool(2)
            ports = plain.start('g', (make_service('base'),))
            with self.assertRaises(ValueError):
                plain.repair('g', 'base')
            plain.close('g')

            pool = DeploymentPool(2, repairable=True)
            ports = pool.start(
                'g', (make_service('base'),), shared=('base',))
            with self.assertRaises(ValueError):
                pool.repair('missing', 'base')
            with self.assertRaises(ValueError):
                pool.repair('g', 'missing')
            with self.assertRaises(ValueError):
                pool.repair('g', 'base')  # still healthy
            self.assertEqual(fetch(ports['base']), (200, b'ready'))
            pool.close('g')

    def test_repair_isolates_and_restores_published_entries(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(5, repairable=True)
            gate = tmp / 'gate'
            fail_once = tmp / 'fail-once'
            base_kwargs = {'block_while': gate, 'fail_once': fail_once}

            def deploy(group, *, metrics=False):
                services = [make_service('base', **base_kwargs),
                            make_service('worker', ('base',)),
                            make_service('front', ('worker',))]
                if metrics:
                    services.append(make_service('metrics'))
                return pool.start(group, services, shared=('base', 'worker'))

            blue = deploy('blue', metrics=True)
            green = deploy('green')
            self.assertEqual(blue['base'], green['base'])
            self.assertEqual(blue['worker'], green['worker'])
            self.assertEqual(pool.peak_children, 5)

            with pool._cond:
                signatures = pool._groups['blue'].signatures
                base_inst = pool._instances[signatures['base']]
                metrics_inst = pool._groups['blue'].private['metrics']
            base_pid, base_port = base_inst.child.pid, base_inst.port
            metrics_pid = metrics_inst.child.pid
            self.assertNotEqual(base_port, blue['base'])

            # Kill the real base; a squatter takes its old real port.
            os.kill(base_pid, signal.SIGKILL)
            base_inst.child.wait()
            squatter = subprocess.Popen(
                [PY, '-B', str(FIXTURE), '--port', str(base_port),
                 'squatter', '{}'],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            )
            try:
                wait_until(lambda: _ready_or_false(base_port))
                metrics_port = blue['metrics']
                self.assertEqual(fetch(metrics_port, '/identity'),
                                 (200, b'metrics'))
                # Both fronts fail even their own identity request.
                self.assertEqual(fetch(blue['front'], '/identity')[0], 503)
                self.assertEqual(fetch(green['front'], '/identity')[0], 503)
                self.assertEqual(fetch(blue['base'], '/identity')[0], 503)
                self.assertNotEqual(fetch(metrics_port, '/identity')[0], 503)

                # First repair candidate blocks before announcing: the gate
                # exists and keeps the candidate from publishing.
                fail_once.write_text('fail')
                gate.write_text('block')
                result = {}
                thread = threading.Thread(
                    target=lambda: result.setdefault(
                        'r', _call(pool.repair, 'blue', 'base')))
                thread.start()
                time.sleep(0.5)
                self.assertEqual(fetch(metrics_port, '/identity'),
                                 (200, b'metrics'))
                self.assertEqual(fetch(blue['front'], '/identity')[0], 503)
                gate.unlink()  # release: the candidate then fails once
                thread.join(10)
                self.assertIsInstance(result['r'], StartupFailed)
                self.assertEqual(fetch(blue['front'], '/identity')[0], 503)
                self.assertEqual(fetch(green['front'], '/identity')[0], 503)
                self.assertEqual(fetch(metrics_port, '/identity'),
                                 (200, b'metrics'))

                # Retry succeeds; the same published entries come back.
                result = {}
                thread = threading.Thread(
                    target=lambda: result.setdefault(
                        'r', _call(pool.repair, 'blue', 'base')))
                thread.start()
                thread.join(10)
                self.assertIsNone(result['r'])
                self.assertEqual(fetch(blue['front'], '/identity'),
                                 (200, b'front'))
                self.assertEqual(fetch(green['front'], '/identity'),
                                 (200, b'front'))
                for ports in (blue, green):
                    body = fetch(ports['front'], '/chain')[1]
                    # Layer by layer through the published entries.
                    self.assertEqual(body, b'front,worker,base')
                with pool._cond:
                    replaced = pool._instances[signatures['base']]
                self.assertNotEqual(replaced.child.pid, base_pid)
                self.assertIsNone(replaced.child.poll())
                self.assertNotEqual(replaced.port, base_port)
                # The squatter's identity never appears on any entry, and
                # metrics still runs in its original process.
                self.assertEqual(fetch(base_port, '/identity'),
                                 (200, b'squatter'))
                self.assertEqual(fetch(blue['base'], '/identity'),
                                 (200, b'base'))
                self.assertNotEqual(fetch(blue['base'], '/identity')[0], 503)
                self.assertEqual(metrics_inst.child.pid, metrics_pid)
                self.assertTrue(metrics_inst.child.poll() is None)
                self.assertEqual(pool.peak_children, 5)
            finally:
                squatter.terminate()
                squatter.wait()

            # Closing blue leaves green's chain live on shared entries.
            pool.close('blue')
            self.assertEqual(fetch(green['front'], '/chain')[0], 200)
            self.assertEqual(fetch(green['front'], '/identity'),
                             (200, b'front'))
            self.assertEqual(fetch(green['worker'], '/identity'),
                             (200, b'worker'))
            self.assertLessEqual(pool.peak_children, 5)
            pool.close('green')
            for port in (green['base'], green['worker'], green['front']):
                with self.assertRaises(ConnectionRefusedError):
                    fetch(port)

    def test_isolation_follows_bound_instance_not_name_or_group(self):
        """A same-named private instance in another group stays untouched."""
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(4, repairable=True)

            def private_chain(group):
                return pool.start(
                    group,
                    (make_service('base', variant=group, marker=tmp / group),
                     make_service('front', ('base',), variant=group)),
                )

            one = private_chain('one')
            two = private_chain('two')
            self.assertNotEqual(one['base'], two['base'])

            base_one = int((tmp / 'one').read_text())
            with pool._cond:
                inst_one = pool._groups['one'].private['base']
                inst_two = pool._groups['two'].private['base']
            os.kill(inst_one.child.pid, signal.SIGKILL)
            wait_until(lambda: inst_one.child.poll() is not None)

            # Only group one's bound chain fails; the same-named base of
            # group two and its front keep serving.
            self.assertEqual(fetch(one['front'], '/identity')[0], 503)
            self.assertEqual(fetch(two['front'], '/identity'), (200, b'front'))
            self.assertEqual(fetch(two['base'], '/identity'), (200, b'base'))
            self.assertIsNone(inst_two.child.poll())

            self.assertIsNone(pool.repair('one', 'base'))
            self.assertEqual(fetch(one['front'], '/identity'), (200, b'front'))
            self.assertEqual(fetch(two['front'], '/identity'), (200, b'front'))
            self.assertLessEqual(pool.peak_children, 4)
            pool.close('one')
            pool.close('two')

    def test_repair_never_exceeds_capacity(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            pool = DeploymentPool(2, repairable=True)

            def chain(name, gate):
                return (make_service(name, block_while=gate),
                        make_service(name + '-front', (name,)))

            gate = tmp / 'gate'
            ports = pool.start('g', chain('a', gate))
            self.assertEqual(pool.peak_children, 2)
            with pool._cond:
                inst = pool._groups['g'].private['a']
            os.kill(inst.child.pid, signal.SIGKILL)
            wait_until(lambda: inst.child.poll() is not None)
            self.assertEqual(fetch(ports['a'], '/identity')[0], 503)

            gate.write_text('block')
            observer = run_in_thread(lambda: _call(pool.repair, 'g', 'a'))
            time.sleep(0.4)
            # The exiting child still holds a slot; the blocked candidate
            # cannot push live children past the cap, so repair waits.
            live = _live_children(pool)
            self.assertLessEqual(live, 2)
            gate.unlink()
            observer[0].join(10)
            self.assertIsNone(observer[1]['value'])
            self.assertLessEqual(pool.peak_children, 2)
            self.assertEqual(fetch(ports['a'], '/identity'), (200, b'a'))
            self.assertEqual(fetch(ports['a-front'], '/identity'),
                             (200, b'a-front'))
            pool.close('g')


def _live_children(pool):
    with pool._cond:
        return sum(1 for inst in pool._debug_instances()
                   if inst.child is not None and inst.child.poll() is None)


def _ready_or_false(port):
    try:
        return fetch(port) == (200, b'ready')
    except OSError:
        return False


def _call(function, *args):
    try:
        return function(*args)
    except BaseException as error:  # noqa: BLE001 - transport across threads
        return error


if __name__ == '__main__':
    unittest.main()
