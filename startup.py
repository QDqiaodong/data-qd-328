"""Start a service group by dependency readiness and roll back a failed startup."""
import json
import os
import selectors
import subprocess
from dataclasses import dataclass
from http.client import HTTPConnection


@dataclass(frozen=True)
class Service:
    name: str
    argv: tuple
    requires: tuple = ()


class StartupFailed(RuntimeError):
    pass


def fetch(port, path='/ready'):
    client = HTTPConnection('127.0.0.1', port, timeout=2)
    try:
        client.request('GET', path)
        with client.getresponse() as response:
            return response.status, response.read(1024)
    finally:
        client.close()


class Group:
    """Own a group of trusted, foreground child processes in one controller."""
    def __init__(self):
        self._children = []
        self.ports = {}

    @staticmethod
    def _order(services):
        pending = dict.fromkeys(service.name for service in services)
        if len(pending) != len(services) or not services:
            raise ValueError('expected distinct service names')
        specs = {spec.name: spec for spec in services}
        ordered = []
        while pending:
            ready = [name for name in pending if set(specs[name].requires) <= specs.keys() - pending.keys()]
            if not ready:
                raise ValueError('dependency graph is incomplete or cyclic')
            for name in ready:
                ordered.append(specs[name])
                del pending[name]
        return ordered

    def start(self, services):
        if self._children:
            raise ValueError('group is already running')
        ordered = self._order(tuple(services))
        try:
            for spec in ordered:
                data = json.dumps({name: self.ports[name] for name in spec.requires})
                child = subprocess.Popen([*spec.argv, data], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
                self._children.append(child)
                with selectors.DefaultSelector() as selector:
                    selector.register(child.stdout, selectors.EVENT_READ)
                    if not selector.select(timeout=3):
                        raise StartupFailed(f'{spec.name} readiness timed out')
                    announcement = os.read(child.stdout.fileno(), 32)
                try:
                    port = int(announcement)
                    if not 1 <= port <= 65535 or fetch(port) != (200, b'ready'):
                        raise ValueError('readiness check rejected')
                except (ValueError, OSError) as error:
                    raise StartupFailed(f'{spec.name} readiness failed') from error
                self.ports[spec.name] = port
        except BaseException:
            self.close()
            raise
        return dict(self.ports)

    def close(self):
        for child in reversed(self._children):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            child.stdout.close()
        self._children.clear()
        self.ports.clear()
