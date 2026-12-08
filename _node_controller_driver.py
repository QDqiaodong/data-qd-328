"""Subprocess controller used by test_node_pool.py.

Each invocation is one independent NodeDeploymentPool controller that can be
SIGKILLed to exercise the node manager's automatic orphan cleanup.
"""
import json
import os
import subprocess as sp
import sys
import threading
import time
from pathlib import Path

from startup import NodeCapacityUnavailable, NodeDeploymentPool, Service

FIXTURE = Path(__file__).with_name('fixture.py')
PY = sys.executable


def make_service(name, requires=(), *, marker=None, announce_gate=None,
                 block_while=None, term_gate=None, value=None):
    argv = [PY, '-B', str(FIXTURE)]
    if announce_gate is not None:
        argv += ['--gate-announce', str(announce_gate)]
    if block_while is not None:
        argv += ['--block-while', str(block_while)]
    if term_gate is not None:
        argv += ['--term-gate', str(term_gate)]
    if value is not None:
        argv += ['--value', str(value)]
    argv += [name]
    if marker is not None:
        argv.append(str(marker))
    return Service(name, tuple(argv), tuple(requires))


def wait_gate(path):
    gate = Path(path)
    while not gate.exists():
        time.sleep(0.02)


def find_child_pid(runtime_dir, marker):
    """Return the fixture child pid for ``marker``.

    The manager owns the children, so enumerate its process tree rather than
    pattern-matching a command line whose flag order can vary.
    """
    mgr_pid = int((Path(runtime_dir) / 'node-pool.pid').read_text())
    needle = str(marker)
    stack = [mgr_pid]
    seen = set()
    while stack:
        parent = stack.pop()
        if parent in seen:
            continue
        seen.add(parent)
        try:
            out = sp.check_output(['pgrep', '-P', str(parent)], text=True)
        except sp.CalledProcessError:
            continue
        for pid_text in out.split():
            pid = int(pid_text)
            try:
                cmdline = Path(f'/proc/{pid}/cmdline').read_bytes().replace(
                    b'\x00', b' ').decode('utf-8', 'replace')
            except OSError:
                continue
            if 'fixture.py' in cmdline and needle in cmdline:
                return pid
            stack.append(pid)
    raise RuntimeError(f'no fixture child found for {needle}')


def main():
    runtime_dir, max_children, name, workdir = (
        sys.argv[1], int(sys.argv[2]), sys.argv[3], Path(sys.argv[4]))
    workdir.mkdir(parents=True, exist_ok=True)
    pool = NodeDeploymentPool(runtime_dir, max_children)
    (workdir / f'{name}.pid').write_text(str(os.getpid()))

    if name == 'green':
        ports = pool.start(
            'release',
            (make_service('oncall', value='green-oncall'),))
        (workdir / 'green.ports').write_text(json.dumps(ports))
        (workdir / 'green.ready').write_text('go')
        while not (workdir / 'green.shutdown').exists():
            time.sleep(0.05)
        pool.shutdown()
        return 0

    if name in ('blue', 'victim'):
        term_gate = workdir / f'{name}.term.open'
        announce_gate = workdir / f'{name}.announce.open'
        base_marker = workdir / f'{name}.base.marker'
        base = make_service('base', marker=base_marker,
                            announce_gate=announce_gate, term_gate=term_gate)
        front = make_service('front', ('base',))

        def run_group():
            try:
                pool.start('release', (front, base))
            except Exception as error:  # noqa: BLE001 - test kills this process
                (workdir / f'{name}.error').write_text(repr(error))

        threading.Thread(target=run_group, daemon=True).start()
        wait_gate(base_marker)
        base_pid = find_child_pid(runtime_dir, base_marker)
        (workdir / f'{name}.base.pid').write_text(str(base_pid))
        (workdir / f'{name}.base.started').write_text('go')
        # The fixture writes a sibling marker from its SIGTERM handler.
        wait_gate(Path(str(term_gate) + '.term'))
        while not (workdir / f'{name}.exit').exists():
            time.sleep(0.05)
        return 0

    if name in ('winner', 'loser'):
        wait_gate(workdir / 'race.go')
        try:
            ports = pool.start(
                'pair',
                (make_service('a', marker=workdir / f'{name}.a.marker'),
                 make_service('b', ('a',))))
        except NodeCapacityUnavailable:
            (workdir / f'{name}.race').write_text('capacity')
            pool.shutdown()
            return 0
        (workdir / f'{name}.ports').write_text(json.dumps(ports))
        (workdir / f'{name}.race').write_text('started')
        wait_gate(workdir / f'{name}.shutdown')
        pool.shutdown()
        return 0

    return 2


if __name__ == '__main__':
    raise SystemExit(main())
