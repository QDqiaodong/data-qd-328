import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from startup import Group, Service, StartupFailed, fetch


def service(name, requires=(), marker=None):
    command = (sys.executable, '-B', str(Path(__file__).with_name('fixture.py')), name)
    if marker is not None:
        command += (str(marker),)
    return Service(name, command, requires)


def exercise():
    group = Group()
    with TemporaryDirectory() as temp:
        marker = Path(temp) / 'rolled-back-port'
        try:
            group.start((service('broken', ('base',)), service('base', marker=marker)))
        except StartupFailed:
            assert not group.ports
        else:
            group.close()
            raise AssertionError('broken service started')
        port = int(marker.read_text(encoding='ascii'))
        try:
            fetch(port)
        except ConnectionRefusedError:
            pass
        else:
            raise AssertionError('a previously ready process still serves after rollback')
    try:
        ports = group.start((service('front', ('base',)), service('base')))
        return fetch(ports['base'], '/identity'), fetch(ports['front'], '/identity')
    finally:
        group.close()


if __name__ == '__main__':
    assert exercise() == ((200, b'base'), (200, b'front'))
    print('failed_group=rolled_back dependency=ready restarted_front=serving')
