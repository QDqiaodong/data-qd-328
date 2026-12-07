"""Start a service group by dependency readiness and roll back a failed startup."""
import json
import os
import selectors
import subprocess
import threading
import time
from dataclasses import dataclass
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


_POOL_READY_TIMEOUT = 30.0
_POLL_INTERVAL = 0.25
_MAX_GROUPS = 16
_MAX_SERVICES = 16
_MAX_CHILDREN_CAP = 32


@dataclass(frozen=True)
class Service:
    name: str
    argv: tuple
    requires: tuple = ()

    def __init__(self, name, argv, requires=()):
        object.__setattr__(self, 'name', name)
        object.__setattr__(self, 'argv', tuple(argv))
        object.__setattr__(self, 'requires', tuple(requires))


class StartupFailed(RuntimeError):
    pass


class StartupCancelled(StartupFailed):
    pass


def fetch(port, path='/ready'):
    client = HTTPConnection('127.0.0.1', port, timeout=2)
    try:
        client.request('GET', path)
        with client.getresponse() as response:
            return response.status, response.read(1024)
    finally:
        client.close()


def _topological_order(services):
    pending = dict.fromkeys(service.name for service in services)
    if len(pending) != len(services) or not services:
        raise ValueError('expected distinct service names')
    specs = {spec.name: spec for spec in services}
    ordered = []
    while pending:
        ready = [name for name in pending
                 if set(specs[name].requires) <= specs.keys() - pending.keys()]
        if not ready:
            raise ValueError('dependency graph is incomplete or cyclic')
        for name in ready:
            ordered.append(specs[name])
            del pending[name]
    return ordered


def _recursive_signatures(specs):
    """Return a structural signature per service, including dependencies recursively."""
    memo = {}

    def build(name):
        if name not in memo:
            spec = specs[name]
            memo[name] = (spec.name, tuple(spec.argv), tuple(spec.requires),
                          tuple(build(dep) for dep in spec.requires))
        return memo[name]

    return {name: build(name) for name in specs}


_PROXY_TIMEOUT = 2.0


class _Instance:
    """One child process, shared between groups or private to a single group."""
    __slots__ = ('signature', 'name', 'argv', 'requires', 'state', 'child',
                 'port', 'error', 'launcher', 'users', 'reserved', 'entry',
                 'repairing')

    def __init__(self, signature, name, argv, requires):
        self.signature = signature
        self.name = name
        self.argv = argv
        self.requires = requires
        # starting -> ready | failed -> reaping -> (removed)
        self.state = 'starting'
        self.child = None
        self.port = None
        self.error = None
        self.launcher = None
        self.users = set()
        # A capacity slot reserved for this not-yet-launched instance.
        self.reserved = False
        # Stable public entry (repairable mode only).
        self.entry = None
        self.repairing = False

    def serving(self):
        """True when requests may be forwarded to this instance."""
        return (self.state == 'ready' and self.child is not None
                and self.child.poll() is None)


class _Entry:
    """Stable loopback HTTP entry that proxies GET to an instance.

    The entry outlives the real process: repair replaces the backend while
    callers (and dependants) keep using the same port.  Its health is the
    health of the bound instance *and* of every entry it actually depends on,
    so an unrelated live service never masks a dead dependency.
    """

    def __init__(self, instance, dependencies):
        self.instance = instance
        self.dependencies = tuple(dependencies)
        self.port = None
        self._server = None
        self._thread = None

    def start(self):
        server = _EntryServer(('127.0.0.1', 0), _EntryHandler)
        server.entry = self
        self._server = server
        self.port = server.server_port
        self._thread = threading.Thread(target=server.serve_forever, daemon=True)
        self._thread.start()

    def healthy(self):
        if not self.instance.serving():
            return False
        return all(dependency.healthy() for dependency in self.dependencies)

    def close(self):
        server, thread = self._server, self._thread
        self._server = self._thread = None
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=2)


class _EntryServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class _EntryHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.0'

    def do_GET(self):
        entry = self.server.entry
        if not entry.healthy():
            self._reply(503, b'unavailable')
            return
        port = entry.instance.port
        try:
            client = HTTPConnection('127.0.0.1', port, timeout=_PROXY_TIMEOUT)
            try:
                client.request('GET', self.path)
                with client.getresponse() as response:
                    status = response.status
                    body = response.read()
                    content_type = response.getheader('Content-Type')
            finally:
                client.close()
        except (OSError, ValueError):
            # The process died between the liveness check and the request.
            self._reply(503, b'unavailable')
            return
        if content_type is None:
            self._reply(status, body)
        else:
            self._reply(status, body, content_type)

    def _reply(self, status, body, content_type=None):
        self.send_response(status)
        self.send_header('Content-Length', str(len(body)))
        if content_type is not None:
            self.send_header('Content-Type', content_type)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


class _GroupState:
    __slots__ = ('name', 'ordered', 'specs', 'signatures', 'shared', 'private',
                 'state', 'cancel', 'seq', 'claim', 'admitted', 'ports', 'new_instances',
                 'entries')

    def __init__(self, name, ordered, signatures, shared, private, seq):
        self.name = name
        self.ordered = ordered
        self.specs = {spec.name: spec for spec in ordered}
        self.signatures = signatures
        self.shared = shared
        self.private = private
        # starting -> ready | failed | cancelled
        self.state = 'starting'
        self.cancel = False
        self.seq = seq
        self.claim = 0
        self.admitted = False
        self.ports = None
        self.new_instances = ()
        # Published entries per service name (repairable mode only).
        self.entries = {}

    def instance(self, pool, name):
        if name in self.shared:
            return pool._instances[self.signatures[name]]
        return self.private[name]

    def all_instances(self, pool):
        for spec in self.ordered:
            yield self.instance(pool, spec.name)


class Group:
    """Own a group of trusted, foreground child processes in one controller."""
    def __init__(self):
        self._children = []
        self.ports = {}

    @staticmethod
    def _order(services):
        return _topological_order(services)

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


class DeploymentPool:
    """Schedule many deployment groups sharing dependency processes.

    All public methods are safe to call from multiple threads of one POSIX
    controller process. Child counts (including starting and exiting children
    and outstanding capacity reservations) never exceed ``max_children``.
    """

    def __init__(self, max_children, *, repairable=False):
        if isinstance(max_children, bool) or not isinstance(max_children, int) \
                or not 1 <= max_children <= _MAX_CHILDREN_CAP:
            raise ValueError('max_children must be an integer between 1 and 32')
        if not isinstance(repairable, bool):
            raise ValueError('repairable must be a boolean')
        self._max = max_children
        self._repairable = repairable
        self._cond = threading.Condition()
        self._instances = {}
        self._groups = {}
        self._nchildren = 0
        self._reserved = 0
        self._peak = 0
        self._seq = 0

    @property
    def peak_children(self):
        with self._cond:
            return self._peak

    def status(self, group):
        with self._cond:
            state = self._groups.get(group)
            if state is None:
                return None
            return 'ready' if state.state == 'ready' else 'starting'

    def start(self, group, services, *, shared=()):
        # ---- pure validation, must not leave any process side effect ----
        if not isinstance(group, str) or not group:
            raise ValueError('group must be a non-empty string')
        services = tuple(services)
        if not 1 <= len(services) <= _MAX_SERVICES:
            raise ValueError('each group needs between 1 and 16 distinct services')
        ordered = _topological_order(services)
        specs = {spec.name: spec for spec in ordered}
        shared_set = frozenset(shared)
        if shared_set - specs.keys():
            raise ValueError('shared names must be services of this group')
        for name in shared_set:
            if not set(specs[name].requires) <= shared_set:
                raise ValueError('every dependency of a shared service must be shared too')
        signatures = _recursive_signatures(specs)

        with self._cond:
            if group in self._groups:
                raise ValueError(f'group {group!r} is already starting, running or closing')
            if len(self._groups) >= _MAX_GROUPS:
                raise ValueError('at most 16 groups may be active at once')

            private = {}
            gs = _GroupState(group, ordered, signatures, shared_set, private, self._seq)
            self._seq += 1

            claim = 0
            new_instances = []
            for spec in ordered:
                name = spec.name
                if name in shared_set:
                    inst = self._instances.get(signatures[name])
                    if inst is None or inst.state in ('failed', 'reaping'):
                        # Absent, or an earlier instance already failed / lost
                        # its last user and is being torn down: replace it so
                        # the new group never attaches to a doomed instance.
                        inst = _Instance(signatures[name], name, tuple(spec.argv),
                                         tuple(spec.requires))
                        self._instances[signatures[name]] = inst
                        claim += 1
                        new_instances.append(inst)
                    inst.users.add(group)
                else:
                    inst = _Instance(None, name, tuple(spec.argv), tuple(spec.requires))
                    private[name] = inst
                    claim += 1
                    new_instances.append(inst)
            gs.claim = claim
            gs.new_instances = tuple(new_instances)
            self._groups[group] = gs
            self._cond.notify_all()

        try:
            return self._run(gs)
        except BaseException:
            # The pump always cleans up its own group; guard against surprises.
            reaps = []
            with self._cond:
                if group in self._groups:
                    reaps = self._detach_locked(gs)
            self._shutdown_all(reaps)
            raise

    def close(self, group):
        with self._cond:
            gs = self._groups.get(group)
            if gs is None:
                return
            if gs.state == 'starting':
                gs.cancel = True
                self._cond.notify_all()
                while group in self._groups:
                    self._cond.wait()
                return
            reaps = self._detach_locked(gs)
        self._shutdown_all(reaps)

    # ------------------------------------------------------------------ #
    # Scheduling pump
    # ------------------------------------------------------------------ #

    def _run(self, gs):
        group = gs.name
        while True:
            action = None
            launch = None
            with self._cond:
                if gs.cancel:
                    reaps = self._detach_locked(gs, cancelled=True)
                    self._cond.notify_all()
                    cancelled = True
                    failure = None
                else:
                    failed = next((inst for inst in gs.all_instances(self)
                                   if inst.state == 'failed'), None)
                    if failed is not None:
                        reaps = self._detach_locked(gs)
                        self._cond.notify_all()
                        cancelled = False
                        failure = failed.error
                    else:
                        reaps = None
                        cancelled = False
            if cancelled:
                self._shutdown_all(reaps)
                raise StartupCancelled(f'{group!r} startup was cancelled')
            if reaps is not None:
                self._shutdown_all(reaps)
                raise failure

            with self._cond:
                if not gs.admitted:
                    if gs.claim == 0 or self._admittable_locked(gs):
                        gs.admitted = True
                        # Only the instances this group itself must create take
                        # reservations; instances shared with earlier groups
                        # already carry theirs.
                        for inst in gs.new_instances:
                            if inst.child is None and not inst.reserved:
                                inst.reserved = True
                                self._reserved += 1
                        self._cond.notify_all()
                    else:
                        self._cond.wait(_POLL_INTERVAL)
                        continue

                own = set(id(inst) for inst in gs.new_instances)
                if self._repairable:
                    # Any instance already ready must have its stable entry
                    # before dependants launch with it as their payload; a
                    # request made later therefore keeps going through the
                    # proxy even if the backend process is replaced.
                    for spec in gs.ordered:
                        if gs.instance(self, spec.name).state == 'ready':
                            self._ensure_entry_locked(gs, spec)
                for spec in gs.ordered:
                    inst = gs.instance(self, spec.name)
                    if inst.state == 'ready':
                        continue
                    if inst.child is None:
                        if id(inst) in own:
                            # This group holds the slot reservation that backs
                            # the not-yet-launched child.
                            action = 'launch'
                            launch = (spec, inst)
                            break
                        # Another (still alive) group is committed to create
                        # this shared instance; wait for it.
                        action = 'wait'
                        break
                    if inst.launcher is None or self._launcher_gone_locked(inst.launcher):
                        # The original launcher went away (group cancelled or
                        # failed before the child reached readiness): adopt it.
                        inst.launcher = group
                        action = 'drive'
                        launch = (spec, inst)
                        break
                    action = 'wait'
                    break
                else:
                    action = 'ready'

                if action == 'wait':
                    self._cond.wait(_POLL_INTERVAL)
                    continue
                if action == 'ready':
                    if self._repairable:
                        for spec in gs.ordered:
                            self._ensure_entry_locked(gs, spec)
                        gs.ports = {spec.name: gs.entries[spec.name].port
                                    for spec in gs.ordered}
                    else:
                        gs.ports = {spec.name: gs.instance(self, spec.name).port
                                    for spec in gs.ordered}
                    gs.state = 'ready'
                    self._cond.notify_all()
                    return dict(gs.ports)
                if action == 'launch':
                    spec, inst = launch
                    if self._repairable:
                        dependency_ports = {
                            dep: gs.entries[dep].port for dep in spec.requires
                        }
                    else:
                        dependency_ports = {
                            dep: gs.instance(self, dep).port
                            for dep in spec.requires
                        }
                    payload = json.dumps(dependency_ports)
                    child = subprocess.Popen(
                        [*spec.argv, payload],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                    )
                    inst.child = child
                    inst.launcher = group
                    if inst.reserved:
                        # The reservation turns into the live child slot.
                        inst.reserved = False
                        self._reserved -= 1
                    self._nchildren += 1
                    if self._nchildren > self._peak:
                        self._peak = self._nchildren
                    self._cond.notify_all()

            self._drive_instance(gs, launch[1])

    def _ensure_entry_locked(self, gs, spec):
        """Return the stable published entry for a ready service of ``gs``."""
        existing = gs.entries.get(spec.name)
        if existing is not None:
            return existing
        inst = gs.instance(self, spec.name)
        if inst.entry is None:
            dependencies = [gs.entries[dep] for dep in spec.requires]
            entry = _Entry(inst, dependencies)
            entry.start()
            inst.entry = entry
        gs.entries[spec.name] = inst.entry
        return inst.entry

    def _launcher_gone_locked(self, name):
        """True when the launcher group was removed or is shutting down."""
        owner = self._groups.get(name)
        return owner is None or owner.cancel or owner.state != 'starting'

    def _debug_instances(self):
        """All instances currently owned by a group or shared across groups."""
        seen = set()
        instances = []
        for inst in self._instances.values():
            if id(inst) not in seen:
                seen.add(id(inst))
                instances.append(inst)
        for gs in self._groups.values():
            for inst in gs.private.values():
                if id(inst) not in seen:
                    seen.add(id(inst))
                    instances.append(inst)
        return instances

    def _admittable_locked(self, gs):
        if self._nchildren + self._reserved + gs.claim > self._max:
            return False
        # FIFO: an earlier-registered group still waiting for admission goes
        # first, which guarantees the oldest waiting group can always finish.
        return not any(other.state == 'starting' and not other.admitted
                       and other.seq < gs.seq
                       for other in self._groups.values())

    def _drive_instance(self, gs, inst):
        """Readiness protocol, executed without holding the pool lock."""
        deadline = time.monotonic() + _POOL_READY_TIMEOUT
        selector = selectors.DefaultSelector()
        selector.register(inst.child.stdout, selectors.EVENT_READ)
        try:
            while True:
                with self._cond:
                    if gs.cancel or inst.launcher != gs.name \
                            or inst.state in ('failed', 'reaping'):
                        return
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._mark_failed_locked(
                            inst, StartupFailed(f'{inst.name} readiness timed out'))
                        return
                events = selector.select(min(_POLL_INTERVAL, max(0.0, remaining)))
                if not events:
                    continue
                try:
                    announcement = os.read(inst.child.stdout.fileno(), 32)
                except OSError:
                    announcement = b''
                if not announcement:
                    with self._cond:
                        self._mark_failed_locked(
                            inst, StartupFailed(f'{inst.name} exited before readiness'))
                    return
                try:
                    port = int(announcement)
                    if not 1 <= port <= 65535:
                        raise ValueError('port out of range')
                except ValueError:
                    with self._cond:
                        self._mark_failed_locked(
                            inst, StartupFailed(f'{inst.name} readiness announcement invalid'))
                    return
                try:
                    healthy = fetch(port) == (200, b'ready')
                except OSError:
                    healthy = False
                with self._cond:
                    if gs.cancel or inst.state != 'starting' or inst.launcher != gs.name:
                        return
                    if healthy:
                        inst.state = 'ready'
                        inst.port = port
                    else:
                        self._mark_failed_locked(
                            inst, StartupFailed(f'{inst.name} readiness failed'))
                    self._cond.notify_all()
                return
        finally:
            selector.close()

    def _mark_failed_locked(self, inst, error):
        if inst.state == 'starting':
            inst.state = 'failed'
            inst.error = error
            self._cond.notify_all()

    # ------------------------------------------------------------------ #
    # Post-deployment repair
    # ------------------------------------------------------------------ #

    def repair(self, group, service):
        """Replace one exited instance of a published group, returning ``None``.

        Published entry ports never change: callers that cached them keep
        using the same proxy, which resumes forwarding to the replacement
        once it satisfies the normal readiness protocol.
        """
        if not isinstance(group, str) or not isinstance(service, str):
            raise ValueError('group and service must be strings')
        with self._cond:
            if not self._repairable:
                raise ValueError('repair mode is not enabled')
            gs = self._groups.get(group)
            if gs is None or gs.state != 'ready':
                raise ValueError(f'group {group!r} is not published')
            spec = gs.specs.get(service)
            if spec is None:
                raise ValueError(f'{service!r} is not a service of group {group!r}')
            inst = gs.instance(self, service)
            if inst.serving():
                raise ValueError(f'{service!r} is healthy')
            inst.repairing = True
            inst.state = 'starting'
            inst.error = None
            self._cond.notify_all()
        try:
            self._repair_run(gs, spec, inst)
            return None
        finally:
            with self._cond:
                inst.repairing = False
                self._cond.notify_all()

    def _repair_run(self, gs, spec, inst):
        group = gs.name
        with self._cond:
            # Reap the process that already exited.  It still held a capacity
            # slot until now, so account for that before asking for another.
            old = inst.child
            if old is not None:
                old.wait()
                old.stdout.close()
                inst.child = None
                self._nchildren -= 1
                self._cond.notify_all()
            # Wait for one free slot without ever releasing the entry: the
            # blocker keeps every affected entry at 503 meanwhile.  Capacity
            # is only granted once an exiting process has really left, so
            # the cap holds even across "about to be reaped" children.
            deadline = time.monotonic() + _POOL_READY_TIMEOUT
            while self._max - (self._nchildren + self._reserved) < 1:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    inst.state = 'failed'
                    inst.error = StartupFailed(
                        f'{inst.name} repair could not obtain a capacity slot')
                    self._cond.notify_all()
                    raise inst.error
                self._cond.wait(min(_POLL_INTERVAL, remaining))
            inst.reserved = True
            self._reserved += 1
            payload = json.dumps({dep: gs.entries[dep].port
                                  for dep in spec.requires})

        try:
            child = subprocess.Popen(
                [*spec.argv, payload],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
            )
        except BaseException:
            with self._cond:
                if inst.reserved:
                    inst.reserved = False
                    self._reserved -= 1
                self._cond.notify_all()
            raise
        with self._cond:
            inst.child = child
            inst.launcher = group
            if inst.reserved:
                inst.reserved = False
                self._reserved -= 1
            self._nchildren += 1
            if self._nchildren > self._peak:
                self._peak = self._nchildren
            self._cond.notify_all()

        self._drive_instance(gs, inst)

        with self._cond:
            if inst.state == 'ready' and inst.child is child:
                return
            error = inst.error or StartupFailed(
                f'{inst.name} readiness failed')
            inst.state = 'failed'
        self._discard_failed_repair(inst, child, error)
        raise error

    def _discard_failed_repair(self, inst, child, error):
        """Reap a failed repair candidate while keeping its entry blocked."""
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        else:
            child.wait()
        child.stdout.close()
        with self._cond:
            if inst.child is child:
                inst.child = None
                self._nchildren -= 1
            inst.state = 'failed'
            inst.error = error
            self._cond.notify_all()

    # ------------------------------------------------------------------ #
    # Teardown
    # ------------------------------------------------------------------ #

    def _detach_locked(self, gs, *, cancelled=False):
        """Remove a group and mark every process losing its last user for reap."""
        gs.state = 'cancelled' if cancelled else 'failed'
        own_ids = set(id(inst) for inst in gs.new_instances)
        transfers = []
        reaps = []
        for spec in reversed(gs.ordered):
            name = spec.name
            if name in gs.shared:
                inst = self._instances[gs.signatures[name]]
                inst.users.discard(gs.name)
                if inst.users or inst.state == 'reaping':
                    # Still needed by another group (including one starting).
                    if inst.child is None and id(inst) in own_ids \
                            and inst.state == 'starting':
                        transfers.append(inst)
                    continue
            else:
                inst = gs.private.pop(name, None)
                if inst is None or inst.state == 'reaping':
                    continue
            if inst.reserved:
                inst.reserved = False
                self._reserved -= 1
            inst.state = 'reaping'
            reaps.append(inst)
        for inst in transfers:
            self._transfer_creation_locked(inst)
        self._groups.pop(gs.name, None)
        self._cond.notify_all()
        return reaps

    def _transfer_creation_locked(self, inst):
        """Give a reserved, unlaunched instance to another group that needs it."""
        target = None
        for other in self._groups.values():
            if other.state != 'starting' or other.cancel:
                continue
            if inst.signature not in other.signatures.values():
                continue
            if id(inst) in set(id(i) for i in other.new_instances):
                continue
            if target is None or other.seq < target.seq:
                target = other
        if target is None:
            # No remaining user: drop the orphaned, unlaunched instance so a
            # later registration builds a fresh one instead of waiting forever.
            if inst.reserved:
                inst.reserved = False
                self._reserved -= 1
            current = self._instances.get(inst.signature)
            if current is inst:
                del self._instances[inst.signature]
            return
        target.new_instances = target.new_instances + (inst,)
        target.claim += 1
        if not target.admitted:
            # Re-evaluate admission against the extra claim; the reservation
            # stays attached to the instance.
            target.admitted = False

    def _shutdown_all(self, instances):
        """Block on reverse-dependency-order shutdown, then release capacity."""
        for inst in instances:
            entry = inst.entry
            if entry is not None:
                # Stop accepting requests before the backend goes away.
                entry.close()
                inst.entry = None
            child = inst.child
            if child is not None:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                else:
                    child.wait()
                child.stdout.close()
        if not instances:
            return
        with self._cond:
            for inst in instances:
                if inst.child is not None:
                    self._nchildren -= 1
                if inst.signature is not None:
                    current = self._instances.get(inst.signature)
                    if current is inst:
                        del self._instances[inst.signature]
                    # A newer instance may have replaced this one while it was
                    # being torn down; leave that mapping untouched.
            self._cond.notify_all()
