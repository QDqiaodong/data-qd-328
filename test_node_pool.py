"""Acceptance tests for the node-wide NodeDeploymentPool.

The full blue/green rollout scenario runs each controller in its own
subprocess so a real SIGKILL exercises the manager's orphan cleanup.
"""
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from startup import (
    NodeCapacityUnavailable,
    NodeDeploymentPool,
    Service,
    StartupFailed,
    fetch,
)

PROJECT = Path(__file__).parent
FIXTURE = PROJECT / 'fixture.py'
PY = sys.executable


def make_service(name, requires=(), *, marker=None, announce_gate=None,
                 block_while=None, term_gate=None, value=None, fail_once=None):
    argv = [PY, '-B', str(FIXTURE)]
    if announce_gate is not None:
        argv += ['--gate-announce', str(announce_gate)]
    if block_while is not None:
        argv += ['--block-while', str(block_while)]
    if term_gate is not None:
        argv += ['--term-gate', str(term_gate)]
    if value is not None:
        argv += ['--value', str(value)]
    if fail_once is not None:
        argv += ['--fail-once', str(fail_once)]
    argv += [name]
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


def wait_while(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not predicate():
            return
        time.sleep(0.02)
    raise AssertionError('condition stayed true too long')


def start_when_reaped(pool, group, services, timeout=10.0):
    """Retry a start until the manager's reap accounting frees the seats.

    A rejected NodeCapacityUnavailable creates no services, so retrying is
    side-effect free.  This waits for the manager to finish reaping, which can
    lag the observed OS-process exit by the reap thread's wait().
    """
    deadline = time.monotonic() + timeout
    while True:
        try:
            return pool.start(group, services)
        except NodeCapacityUnavailable:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.02)


# --------------------------------------------------------------------------- #
# Subprocess controller driver (used to SIGKILL a real controller process).
# --------------------------------------------------------------------------- #

def _controller_script():
    return PROJECT / '_node_controller_driver.py'


def start_controller(runtime_dir, max_children, name, workdir, ready_marker):
    proc = subprocess.Popen(
        [PY, '-B', str(_controller_script()), runtime_dir,
         str(max_children), name, str(workdir)],
        stdout=subprocess.PIPE,
    )
    wait_until(lambda: (workdir / ready_marker).exists())
    return proc


def reap_controller(proc):
    # Reap so a SIGKILLed driver does not linger as a zombie.
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    elif proc.returncode is None:
        proc.wait()
    if proc.stdout is not None:
        proc.stdout.close()


def no_fixture_named(service_name):
    result = subprocess.run(
        ['pgrep', '-f', f'fixture.py {service_name}'],
        stdout=subprocess.DEVNULL)
    return result.returncode != 0


class ControllerDriverTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_full_blue_green_node_capacity_three(self):
        runtime = self.tmp / 'runtime'
        runtime.mkdir()
        work = self.tmp / 'work'
        work.mkdir()
        cap = 3

        # green publishes its own release group; oncall answers green's id.
        green = start_controller(str(runtime), cap, 'green', work,
                                 'green.ready')
        self.addCleanup(reap_controller, green)
        green_ready = json.loads((work / 'green.ports').read_text())
        self.assertEqual(
            fetch(green_ready['oncall'], '/value'), (200, b'green-oncall'))

        # blue starts the same group name in its own controller.  base exists
        # but is paused before its port announcement; front is never created.
        blue = start_controller(str(runtime), cap, 'blue', work,
                                'blue.base.started')
        self.addCleanup(reap_controller, blue)
        self.assertTrue(no_fixture_named('front'))

        # Node is full: green's one-process probe must be rejected and must
        # not create any service.
        green_pool = NodeDeploymentPool(runtime, cap)
        probe_marker = work / 'probe.marker'
        with self.assertRaises(NodeCapacityUnavailable):
            green_pool.start(
                'probe',
                (make_service('probe', marker=probe_marker),))
        time.sleep(0.15)
        self.assertFalse(probe_marker.exists())
        self.assertTrue(no_fixture_named('probe'))

        # SIGKILL blue while base is still parked before announcing.  The
        # manager must reap blue's base (SIGTERM delivered) but base stays at
        # its exit door until the term gate opens.
        blue_pid = int((work / 'blue.pid').read_text())
        base_pid = int((work / 'blue.base.pid').read_text())
        os.kill(blue_pid, signal.SIGKILL)
        wait_until(lambda: (work / 'blue.term.open.term').exists())
        # Door still closed: base process lingers but its (reserved) front
        # seat must already be reusable because no more processes are created.
        self.assertTrue(_pid_alive(base_pid))
        self.assertTrue(no_fixture_named('front'))

        # green can now start probe even while base lingers at the door.
        ports = green_pool.start('probe', (make_service('probe'),))
        self.assertEqual(fetch(ports['probe'], '/identity'),
                         (200, b'probe'))
        green_pool.close('probe')

        # With base still lingering, a two-process trial still does not fit.
        trial_marker = work / 'trial-front.marker'
        with self.assertRaises(NodeCapacityUnavailable):
            green_pool.start(
                'trial',
                (make_service('front', ('base',), marker=trial_marker),
                 make_service('base')))
        time.sleep(0.15)
        self.assertFalse(trial_marker.exists())
        self.assertTrue(no_fixture_named('front'))
        # oncall keeps being served by the original green process.
        self.assertEqual(
            fetch(green_ready['oncall'], '/value'),
            (200, b'green-oncall'))

        # Open the door; base is reaped and its live seat is returned.
        (work / 'blue.term.open').write_text('go')
        wait_while(lambda: _pid_alive(base_pid))

        # trial now starts; front reaches its own base through the chain.
        # Retry across the brief window between the observed process exit and
        # the manager completing its reap accounting.
        trial_ports = start_when_reaped(
            green_pool, 'trial',
            (make_service('front', ('base',)), make_service('base')))
        self.assertEqual(
            fetch(trial_ports['front'], '/identity'), (200, b'front'))
        self.assertEqual(
            fetch(trial_ports['front'], '/hold'), (200, b'front|base=base'))
        green_pool.close('trial')

        green_pool.shutdown()
        (work / 'green.shutdown').write_text('go')
        green.wait(timeout=10)
        self.assertEqual(green.returncode, 0)

    def test_two_controllers_compete_for_two_slots(self):
        runtime = self.tmp / 'runtime'
        runtime.mkdir()
        work = self.tmp / 'work'
        work.mkdir()
        cap = 3
        # Hold one seat so only a two-process group can fit at a time.
        anchor = NodeDeploymentPool(runtime, cap)
        anchor.start('anchor', (make_service('anchor'),))

        winner = start_controller(str(runtime), cap, 'winner', work,
                                  'winner.pid')
        loser = start_controller(str(runtime), cap, 'loser', work,
                                 'loser.pid')
        self.addCleanup(reap_controller, winner)
        self.addCleanup(reap_controller, loser)
        # Both controllers race two-process groups.
        (work / 'race.go').write_text('go')
        results = {}
        for name in ('winner', 'loser'):
            wait_until(lambda: (work / f'{name}.race').exists())
            results[name] = (work / f'{name}.race').read_text().strip()
        self.assertEqual(sorted(results.values()),
                         ['capacity', 'started'])
        loser_name = next(n for n, v in results.items() if v == 'capacity')
        winner_name = next(n for n, v in results.items() if v == 'started')
        # The loser created no service.
        self.assertFalse((work / f'{loser_name}.a.marker').exists())
        # The winner keeps its services while the loser has already errored.
        winner_ports = json.loads((work / f'{winner_name}.ports').read_text())
        self.assertEqual(
            fetch(winner_ports['a'], '/ready'), (200, b'ready'))

        (work / f'{winner_name}.shutdown').write_text('go')
        winner_proc = winner if winner_name == 'winner' else loser
        loser_proc = loser if loser_name == 'loser' else winner
        winner_proc.wait(timeout=10)
        loser_proc.wait(timeout=10)
        self.assertEqual(loser_proc.returncode, 0)
        self.assertEqual(winner_proc.returncode, 0)
        anchor.shutdown()


def _pid_alive(pid):
    # Distinguish a not-yet-reaped zombie from a live process.
    try:
        data = Path(f'/proc/{pid}/stat').read_bytes()
    except FileNotFoundError:
        return False
    except OSError:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True
    state = data[data.rfind(b')') + 2:data.rfind(b')') + 3]
    return state != b'Z'


class InProcessTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_validation_rules(self):
        with self.assertRaises(ValueError):
            NodeDeploymentPool(self.tmp, 0)
        with self.assertRaises(ValueError):
            NodeDeploymentPool(self.tmp, 33)
        with self.assertRaises(ValueError):
            NodeDeploymentPool(self.tmp, True)
        missing = self.tmp / 'does-not-exist'
        with self.assertRaises(ValueError):
            NodeDeploymentPool(missing, 3)

    def test_capacity_mismatch_rejected(self):
        pool = NodeDeploymentPool(self.tmp, 4)
        try:
            with self.assertRaises(ValueError):
                NodeDeploymentPool(self.tmp, 5)
        finally:
            pool.shutdown()

    def test_at_most_sixteen_groups_per_controller(self):
        pool = NodeDeploymentPool(self.tmp, 32)
        try:
            for index in range(16):
                pool.start(f'g{index}', (make_service(f's{index}'),))
            with self.assertRaises(ValueError):
                pool.start('overflow', (make_service('overflow'),))
            for index in range(16):
                pool.close(f'g{index}')
            # After closing, the budget is reusable.
            ports = pool.start('fresh', (make_service('fresh'),))
            self.assertEqual(fetch(ports['fresh'], '/ready'),
                             (200, b'ready'))
            pool.close('fresh')
        finally:
            pool.shutdown()

    def test_at_most_sixteen_controllers_per_directory(self):
        handles = []
        try:
            for _ in range(16):
                handles.append(NodeDeploymentPool(self.tmp, 8))
            with self.assertRaises(ValueError):
                NodeDeploymentPool(self.tmp, 8)
        finally:
            for handle in handles:
                handle.shutdown()
        # The slot is reusable once a controller disconnects.
        again = NodeDeploymentPool(self.tmp, 8)
        again.shutdown()

    def test_simultaneous_handles_share_one_manager(self):
        import threading
        barrier = threading.Barrier(6)
        outcomes = []

        def open_handle():
            barrier.wait()
            try:
                outcomes.append(('ok', NodeDeploymentPool(self.tmp, 5)))
            except BaseException as exc:  # noqa: BLE001 - test transport
                outcomes.append(('err', exc))

        threads = [threading.Thread(target=open_handle) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
            self.assertFalse(thread.is_alive())
        manager_pids = set()
        for kind, value in outcomes:
            self.assertEqual(kind, 'ok', value)
            manager_pids.add(
                int((self.tmp / 'node-pool.pid').read_text()))
        self.assertEqual(len(manager_pids), 1)
        for _, handle in outcomes:
            handle.shutdown()

    def test_returned_ports_are_real_loopback_ports(self):
        pool = NodeDeploymentPool(self.tmp, 4)
        try:
            ports = pool.start(
                'g',
                (make_service('front', ('base',)), make_service('base')))
            for name, port in ports.items():
                self.assertIsInstance(port, int)
                self.assertTrue(1 <= port <= 65535)
                # The published port answers the service directly, not a proxy.
                self.assertEqual(fetch(port, '/ready'), (200, b'ready'))
            self.assertEqual(fetch(ports['front'], '/hold'),
                             (200, b'front|base=base'))
            pool.close('g')
        finally:
            pool.shutdown()

    def test_group_name_scoped_per_controller_and_limits(self):
        pool = NodeDeploymentPool(self.tmp, 8)
        try:
            ports_a = pool.start('rel', (make_service('svc'),))
            self.assertEqual(fetch(ports_a['svc'], '/ready'),
                             (200, b'ready'))
            # Same group name in an independent controller handle is allowed.
            other = NodeDeploymentPool(self.tmp, 8)
            try:
                ports_b = other.start('rel', (make_service('svc'),))
                self.assertNotEqual(ports_a['svc'], ports_b['svc'])
                other.close('rel')
            finally:
                other.shutdown()
            with self.assertRaises(ValueError):
                pool.start('rel', (make_service('svc2'),))
            pool.close('rel')
            # Unknown group close is a no-op, repeatedly.
            pool.close('nope')
            pool.close('nope')
        finally:
            pool.shutdown()
        # Idempotent shutdown.
        pool.shutdown()

    def test_dependency_order_and_failed_startup_rolls_back_and_retries(self):
        pool = NodeDeploymentPool(self.tmp, 6)
        try:
            fail_once = self.tmp / 'fail-once'
            fail_once.write_text('x')
            with self.assertRaises(StartupFailed):
                pool.start(
                    'g',
                    (make_service('front', ('base',)),
                     make_service('base', fail_once=fail_once)))
            # The same group name is reusable after rollback.
            ports = pool.start(
                'g',
                (make_service('front', ('base',)), make_service('base')))
            self.assertEqual(fetch(ports['front'], '/hold'),
                             (200, b'front|base=base'))
            pool.close('g')
        finally:
            pool.shutdown()

    def test_close_signals_in_reverse_dependency_order(self):
        pool = NodeDeploymentPool(self.tmp, 4)
        try:
            front_gate = self.tmp / 'front.term.open'
            base_gate = self.tmp / 'base.term.open'
            ports = pool.start(
                'g',
                (make_service('front', ('base',), term_gate=front_gate),
                 make_service('base', term_gate=base_gate)))
            self.assertEqual(len(ports), 2)

            closer = threading.Thread(target=lambda: pool.close('g'))
            closer.start()
            # The dependant (front) must be signalled before its backend.
            wait_until(lambda: (self.tmp / 'front.term.open.term').exists())
            # base has not yet been told to leave while front is parked.
            self.assertFalse(
                (self.tmp / 'base.term.open.term').exists())
            front_gate.write_text('go')
            wait_until(lambda: (self.tmp / 'base.term.open.term').exists())
            base_gate.write_text('go')
            closer.join(10)
            self.assertFalse(closer.is_alive())
        finally:
            pool.shutdown()

    def test_unresponsive_child_is_force_killed_after_five_seconds(self):
        pool = NodeDeploymentPool(self.tmp, 2)
        try:
            # A term gate that never opens makes the service ignore SIGTERM
            # until the manager escalates to SIGKILL.
            stuck_gate = self.tmp / 'stuck.term.never'
            ports = pool.start(
                'g',
                (make_service('stuck', term_gate=stuck_gate),))
            child_pid = self._manager_child_pid(ports['stuck'])
            started = time.monotonic()
            pool.close('g')
            elapsed = time.monotonic() - started
            self.assertGreaterEqual(elapsed, 4.8)
            self.assertLess(elapsed, 8.0)
            self.assertFalse(_pid_alive(child_pid))
        finally:
            pool.shutdown()

    def _manager_child_pid(self, port):
        mgr_pid = int((self.tmp / 'node-pool.pid').read_text())
        result = subprocess.run(
            ['pgrep', '-P', str(mgr_pid)], capture_output=True, text=True)
        for pid_text in result.stdout.split():
            pid = int(pid_text)
            try:
                cmdline = Path(f'/proc/{pid}/cmdline').read_text()
            except OSError:
                continue
            if 'fixture.py' in cmdline:
                return pid
        self.fail('no manager child found')

    def test_group_larger_than_node_capacity_rejected_without_process(self):
        pool = NodeDeploymentPool(self.tmp, 2)
        try:
            marker = self.tmp / 'x.marker'
            with self.assertRaises(ValueError):
                pool.start(
                    'big',
                    (make_service('a'), make_service('b'),
                     make_service('c', marker=marker)))
            time.sleep(0.1)
            self.assertFalse(marker.exists())
        finally:
            pool.shutdown()

    def test_sigkill_controller_mid_startup_cleans_up(self):
        runtime = self.tmp / 'runtime'
        runtime.mkdir()
        work = self.tmp / 'work'
        work.mkdir()
        victim = start_controller(str(runtime), 3, 'victim', work,
                                  'victim.base.started')
        self.addCleanup(reap_controller, victim)
        base_pid = int((work / 'victim.base.pid').read_text())
        os.kill(victim.pid, signal.SIGKILL)
        (work / 'victim.term.open').write_text('go')
        wait_while(lambda: _pid_alive(base_pid))

        pool = NodeDeploymentPool(runtime, 3)
        try:
            # Retry across the brief window between the observed process exit
            # and the manager completing its reap accounting.
            ports = start_when_reaped(
                pool, 'after',
                (make_service('a'), make_service('b'), make_service('c')))
            self.assertEqual(len(ports), 3)
            pool.close('after')
        finally:
            pool.shutdown()

    def test_concurrent_controllers_never_overspend_capacity(self):
        import threading
        cap = 4
        # Independent handles stand in for independent controller processes.
        handles = [NodeDeploymentPool(self.tmp, cap) for _ in range(4)]
        errors = []
        peak = {'live': 0}
        peak_lock = threading.Lock()
        mgr_pid = int((self.tmp / 'node-pool.pid').read_text())

        def live_children():
            # Count fixture children of the manager by walking /proc.
            count = 0
            for entry in Path('/proc').iterdir():
                if not entry.name.isdigit():
                    continue
                try:
                    stat = entry.joinpath('stat').read_text()
                except OSError:
                    continue
                ppid = int(stat[stat.rfind(')') + 2:].split()[1])
                if ppid != mgr_pid:
                    continue
                try:
                    cmdline = entry.joinpath('cmdline').read_text()
                except OSError:
                    continue
                if 'fixture.py' in cmdline:
                    count += 1
            return count

        def worker(handle_index):
            handle = handles[handle_index]
            for round_no in range(6):
                group = f'c{handle_index}-r{round_no}'
                size = (round_no % 3) + 1
                services = tuple(
                    make_service(f'{group}-s{j}') for j in range(size))
                try:
                    ports = handle.start(group, services)
                    self.assertEqual(len(ports), size)
                    live = live_children()
                    with peak_lock:
                        peak['live'] = max(peak['live'], live)
                    self.assertLessEqual(live, cap)
                    handle.close(group)
                except NodeCapacityUnavailable:
                    # A full-node rejection must have spawned nothing.
                    pass
                except BaseException as exc:  # noqa: BLE001 - test transport
                    errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertLessEqual(peak['live'], cap)
        for handle in handles:
            handle.shutdown()
        # After every controller leaves, no orphan children remain.
        wait_while(lambda: live_children() != 0, timeout=10.0)


if __name__ == '__main__':
    unittest.main()
