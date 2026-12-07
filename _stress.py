"""Adversarial concurrency stress for DeploymentPool scheduling liveness."""
import random
import sys
import threading
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from startup import DeploymentPool, StartupCancelled, StartupFailed, fetch
from test_pool import make_service, wait_until

random.seed(20261207)


def main():
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        pool = DeploymentPool(4)
        errors = []

        def deploy(name, kind, shared_names):
            try:
                services = []
                if kind == 'chain':
                    services = [make_service(f'{name}-a', marker=tmp / f'{name}-a'),
                                make_service(f'{name}-b', (f'{name}-a',),
                                             marker=tmp / f'{name}-b')]
                else:
                    services = [make_service('base'),
                                make_service('leaf', ('base',))]
                ports = pool.start(name, services, shared=tuple(shared_names))
                if kind == 'shared':
                    fetch(ports['leaf'])
                time.sleep(random.uniform(0.01, 0.15))
                pool.close(name)
            except ValueError:
                # Pool legitimately rejected an over-limit registration.
                pass
            except (StartupFailed, StartupCancelled):
                pass
            except BaseException as exc:  # pragma: no cover - test only
                errors.append((name, repr(exc)))

        # A semaphore keeps at most 12 registrations in flight, under the
        # pool's 16-group cap; rejections still get exercised occasionally.
        gate_sem = threading.Semaphore(12)
        stop = threading.Event()

        def auditor():
            while not stop.wait(0.01):
                with pool._cond:
                    live = sum(1 for inst in pool._debug_instances()
                               if inst.child is not None)
                    reserved = sum(1 for inst in pool._debug_instances()
                                   if inst.reserved)
                    # Reaping instances leave the group/shared maps before
                    # their wait completes; _nchildren still holds their slot.
                    reaping = pool._nchildren - live
                    assert reaping >= 0, (pool._nchildren, live)
                    assert pool._reserved == reserved, (pool._reserved, reserved)
                    assert pool._nchildren + pool._reserved <= 4, \
                        (pool._nchildren, pool._reserved)

        audit = threading.Thread(target=auditor, daemon=True)
        audit.start()
        threads = []
        for i in range(40):
            kind = random.choice(('chain', 'shared'))
            shared = ('base', 'leaf') if kind == 'shared' else ()

            def worker(idx=i, kind=kind, shared=shared):
                with gate_sem:
                    deploy(f'g{idx}', kind, shared)

            t = threading.Thread(target=worker)
            threads.append(t)
            t.start()
            if i % 5 == 4:
                time.sleep(0.05)
        for t in threads:
            t.join(30)
            if t.is_alive():
                errors.append((t.name, 'thread still alive: deadlock'))
        stop.set()
        audit.join(5)

        # Cancellation storm: repeatedly start and cancel a gated shared group.
        for round_no in range(6):
            gate = tmp / f'gate-{round_no}'
            holder = {}
            t = threading.Thread(target=lambda: holder.setdefault(
                'r', _safe(pool, gate, round_no)))
            t.start()
            wait_until(lambda: pool.status('storm') == 'starting')
            time.sleep(random.uniform(0.01, 0.08))
            pool.close('storm')
            t.join(10)
            gate.write_text('go')
            if isinstance(holder.get('r'), BaseException) and not isinstance(
                    holder['r'], StartupCancelled):
                errors.append(('storm', repr(holder['r'])))

        if errors:
            print('ERRORS:', errors)
            return 1
        print(f'peak={pool.peak_children} (cap 4)')
        assert pool.peak_children <= 4
        with pool._cond:
            assert pool._nchildren == 0, pool._nchildren
            assert pool._groups == {}
            assert pool._instances == {}
        print('stress ok')
        return 0


def _safe(pool, gate, round_no):
    try:
        ports = pool.start(
            'storm',
            (make_service('base', announce_gate=gate),),
            shared=('base',),
        )
        pool.close('storm')
        return ports
    except BaseException as exc:
        try:
            gate.write_text('go')
        except OSError:
            pass
        return exc


if __name__ == '__main__':
    sys.exit(main())
