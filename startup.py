"""Start a service group by dependency readiness and roll back a failed startup."""
import atexit
import errno
import fcntl
import json
import os
import secrets
import selectors
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import warnings
from collections.abc import Mapping
from dataclasses import dataclass
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


_POOL_READY_TIMEOUT = 30.0
_POLL_INTERVAL = 0.25
_MAX_GROUPS = 16
_MAX_SERVICES = 16
_MAX_CHILDREN_CAP = 32

# Node-wide deployment pool: capacity shared by independent controller
# processes through one manager process per runtime directory.
_NODE_MAX_CONTROLLERS = 16
_NODE_TERM_TIMEOUT = 5.0
_NODE_MANAGER_IDLE_SECONDS = 1.0
_NODE_MANAGER_READY_TIMEOUT = 15.0

# Node managers are deliberately detached daemon processes that outlive the
# controller call which spawns them and self-exit once idle.  Their handles are
# not awaited, so silence the otherwise-spurious "subprocess is still running"
# ResourceWarning for that specific, intentional lifecycle.
warnings.filterwarnings(
    'ignore', message=r'subprocess \d+ is still running',
    category=ResourceWarning, module=__name__)

# Traffic-protected call chains.
_TRAFFIC_MAX_CHAINS = 32
_TRAFFIC_LIMIT_MIN = 1
_TRAFFIC_LIMIT_MAX = 8
_TRAFFIC_FANOUT_MIN = 1
_TRAFFIC_FANOUT_MAX = 4
_TRAFFIC_PROXY_TIMEOUT = 30.0
_TRAFFIC_DRAIN_TIMEOUT = 45.0
_TRAFFIC_HEADER = 'X-Pool-Call'

# Rate-limited object download limits.
_DOWNLOAD_PREFIX = '/download/'
_MAX_OBJECT_BYTES = 16 * 1024 * 1024
_MAX_BATCHES = 4
_MAX_READERS_PER_BATCH = 8
_MAX_UPSTREAM_PER_BATCH = 2
_BATCH_MEMORY_CAP = 256 * 1024
# The pump may briefly hold one chunk alongside bytes checked out by readers;
# readers budget for that so the combined total never exceeds the cap.
_PUMP_CHUNK = 8192
_READER_MEMORY_CAP = _BATCH_MEMORY_CAP - _PUMP_CHUNK
_POOL_SPOOL_CAP = 64 * 1024 * 1024
_PROXY_READ_TIMEOUT = 30.0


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


class NodeCapacityUnavailable(RuntimeError):
    """The whole group cannot fit in the node's remaining child capacity now."""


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
# A new request that reaches a public entry while its backend generation is
# being swapped waits at most this long for the switch to finish.
_SWITCH_TIMEOUT = 5.0


class _Instance:
    """One child process, shared between groups or private to a single group."""
    __slots__ = ('signature', 'name', 'argv', 'requires', 'state', 'child',
                 'port', 'error', 'launcher', 'users', 'reserved', 'entry',
                 'repairing', 'internal', 'in_flight',
                 'traffic_limit', 'traffic_fanout', 'traffic_entry')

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
        # Per-generation internal entry wiring this instance's dependants
        # (rollout mode only).
        self.internal = None
        # Requests currently being forwarded to this instance.
        self.in_flight = 0
        # Traffic mode: the source-process GET concurrency cap (1..8) and the
        # declared per-edge inner-GET fanout {dependency name: 1..4}.
        self.traffic_limit = None
        self.traffic_fanout = None
        # Credential-enforcing dependency entry handed to this instance's
        # direct callers in traffic mode.
        self.traffic_entry = None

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

    With ``downloads`` enabled, GETs below ``/download/`` are coalesced and
    streamed by the pool's download manager instead of being buffered whole.

    In rollout mode an entry can briefly be ``switching`` while its bound
    instance is replaced by a new generation: requests that arrive during
    that window wait a bounded time for the cutover instead of racing the
    swap.
    """

    def __init__(self, instance, dependencies, downloads=False, manager=None,
                 cond=None, rollout=False, traffic_guard=None,
                 traffic_strict=False):
        self.instance = instance
        self.dependencies = tuple(dependencies)
        self.downloads = downloads
        self.manager = manager
        self.port = None
        self._server = None
        self._thread = None
        self._cond = cond
        self.rollout = rollout
        self.switching = False
        # Traffic mode: when a guard is attached every GET is governed by the
        # call-chain admission / credential protocol.  A strict entry is the
        # dependency-facing listener handed to source processes: every data
        # GET must carry a live, correctly bound X-Pool-Call credential.
        self.traffic_guard = traffic_guard
        self.traffic_strict = traffic_strict
        # Traffic handler legs currently active on this entry.
        self.traffic_active = 0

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

    def wait_switch_done(self):
        """Block until the in-progress generation swap finishes or times out."""
        if self._cond is None:
            return True
        deadline = time.monotonic() + _SWITCH_TIMEOUT
        with self._cond:
            while self.switching:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(min(_POLL_INTERVAL, remaining))
        return True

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
        if entry.traffic_guard is not None:
            self._do_traffic_get(entry)
            return
        if entry.downloads and self.path.split('?', 1)[0].startswith(
                _DOWNLOAD_PREFIX):
            entry.manager.handle(self, entry)
            return
        if entry.rollout and not entry.wait_switch_done():
            # A new request waited longer than the bounded cutover window.
            self._reply(503, b'unavailable')
            return
        if not entry.healthy():
            self._reply(503, b'unavailable')
            return
        # Pin the instance before forwarding: a cutover may rebind the entry
        # while this request is in flight, and an admitted request must keep
        # talking to the generation it was accepted against.
        inst = entry.instance
        cond = entry._cond
        if cond is not None:
            with cond:
                inst.in_flight += 1
        try:
            self._forward(entry, inst)
        finally:
            if cond is not None:
                with cond:
                    inst.in_flight -= 1
                    cond.notify_all()
    def _forward(self, entry, inst):
        port = inst.port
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

    # ------------------------------------------------------------------ #
    # Traffic-protected call chains
    # ------------------------------------------------------------------ #

    def _do_traffic_get(self, entry):
        if entry.traffic_strict:
            # The dependency-facing listener only serves credentialed inner
            # calls.  The startup readiness probes use plain GET /ready and
            # are explicitly exempted.
            token = self.headers.get(_TRAFFIC_HEADER)
            if token is None:
                if self.path.split('?', 1)[0] == '/ready':
                    self._forward(entry, entry.instance)
                    return
                self._traffic_reply(403, b'forbidden')
                return
            self._traffic_inner(entry, token)
            return
        # A published public entry handles every GET as a fresh external call
        # chain.  Any X-Pool-Call the caller supplied itself is never used as
        # a credential; the forwarded origin GET carries a newly minted hop
        # token instead.
        self._traffic_public(entry)

    def _traffic_public(self, entry):
        guard = entry.traffic_guard
        if not entry.healthy():
            self._traffic_reply(503, b'unavailable')
            return
        try:
            admission = guard.admit(entry)
        except _TrafficReject as reject:
            self._traffic_reply(reject.status, reject.body)
            return
        self._traffic_bump(entry, 1)
        token = None
        try:
            token = guard.issue_token(entry.instance, admission.chain_id)
            with entry._cond:
                entry.instance.in_flight += 1
            try:
                self._traffic_forward(entry, entry.instance, token)
            finally:
                with entry._cond:
                    entry.instance.in_flight -= 1
                    entry._cond.notify_all()
        finally:
            if token is not None:
                guard.revoke_token(token)
            guard.release(admission)
            self._traffic_bump(entry, -1)

    def _traffic_inner(self, entry, token):
        guard = entry.traffic_guard
        try:
            credential, fanout = guard.authenticate(token, entry)
        except _TrafficDeny as deny:
            self._traffic_reply(deny.status, deny.body)
            return
        try:
            edge_key = guard.enter_edge(credential, entry.instance, fanout)
        except _TrafficDeny as deny:
            self._traffic_reply(deny.status, deny.body)
            return
        self._traffic_bump(entry, 1)
        hop_token = None
        try:
            if not entry.instance.serving():
                self._traffic_reply(503, b'unavailable')
                return
            hop_token = guard.issue_token(entry.instance, credential.chain_id)
            with entry._cond:
                entry.instance.in_flight += 1
            try:
                self._traffic_forward(entry, entry.instance, hop_token)
            finally:
                with entry._cond:
                    entry.instance.in_flight -= 1
                    entry._cond.notify_all()
        finally:
            if hop_token is not None:
                guard.revoke_token(hop_token)
            guard.leave_edge(edge_key)
            self._traffic_bump(entry, -1)

    def _traffic_forward(self, entry, inst, token):
        """Forward the original path/query to the real instance, injecting the
        hop credential that the source process may forward to its deps."""
        try:
            client = HTTPConnection('127.0.0.1', inst.port,
                                   timeout=_TRAFFIC_PROXY_TIMEOUT)
            try:
                client.request('GET', self.path,
                               headers={_TRAFFIC_HEADER: token})
                with client.getresponse() as response:
                    status = response.status
                    body = response.read()
                    content_type = response.getheader('Content-Type')
            finally:
                client.close()
        except (OSError, ValueError):
            self._traffic_reply(503, b'unavailable')
            return
        self._traffic_reply(status, body, content_type)

    def _traffic_bump(self, entry, delta):
        cond = entry._cond
        if cond is None:
            return
        with cond:
            entry.traffic_active += delta
            cond.notify_all()

    def _traffic_reply(self, status, body, content_type=None):
        try:
            self._reply(status, body, content_type)
        except OSError:
            # The external connection (or the calling source) vanished; the
            # admitted chain still runs to completion upstream.
            self.close_connection = True

    def do_HEAD(self):
        # Only GET is part of the published contract.
        self._reply(501, b'not implemented')

    def _reply(self, status, body, content_type=None):
        self.send_response(status)
        self.send_header('Content-Length', str(len(body)))
        if content_type is not None:
            self.send_header('Content-Type', content_type)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


class _SourceUnavailable(OSError):
    """The bound instance (or a real dependency) cannot answer right now."""


class _SourceProtocolError(RuntimeError):
    """The origin answered, but violated the object download protocol."""


class _BatchBroken(RuntimeError):
    """The shared upstream ended before the object was fully captured."""


def _single_strong_tag(header_value):
    """Return one strong entity-tag from If-Match, or None for anything else."""
    value = header_value.strip()
    if not value or ',' in header_value or header_value.startswith('W/') \
            or value == '*' or not value.startswith('"') or not value.endswith('"'):
        return None
    return value


def _open_source(port, method, path, headers):
    client = HTTPConnection('127.0.0.1', port, timeout=_PROXY_READ_TIMEOUT)
    try:
        client.request(method, path, headers=headers)
        response = client.getresponse()
    except OSError as error:
        client.close()
        raise _SourceUnavailable(str(error)) from error
    return client, response


def _head_object(port, path):
    """Probe the origin: 200 HEAD with a strong ETag and a definite length."""
    client, response = _open_source(port, 'HEAD', path, {})
    try:
        status = response.status
        etag = response.getheader('ETag')
        length_raw = response.getheader('Content-Length')
        response.read()
    finally:
        client.close()
    if status != 200:
        raise _SourceProtocolError(f'HEAD answered {status}, expected 200')
    if etag is None or etag.startswith('W/') or not etag.startswith('"'):
        raise _SourceProtocolError('HEAD lacks a strong ETag')
    try:
        length = int(length_raw)
    except (TypeError, ValueError):
        raise _SourceProtocolError('HEAD lacks a definite Content-Length')
    if not 0 <= length <= _MAX_OBJECT_BYTES:
        raise _SourceProtocolError('object is larger than 16 MiB')
    return etag, length


class _DownloadManager:
    """Pool-wide admission, coalescing and accounting for object downloads."""

    def __init__(self, cond):
        self._cond = cond
        self._batches = {}
        self._spool_root = tempfile.mkdtemp(prefix='deployment-pool-spool-')
        self._spool_bytes = 0
        self._peak_spool = 0
        self._peak_body = 0
        atexit.register(shutil.rmtree, self._spool_root, True)

    def handle(self, handler, entry):
        if not entry.healthy():
            handler._reply(503, b'unavailable')
            return
        requested = handler.headers.get('If-Match')
        if requested is not None:
            requested = _single_strong_tag(requested)
            if requested is None:
                handler._reply(400, b'unsupported If-Match header')
                return
        instance = entry.instance
        try:
            current_etag, length = _head_object(instance.port, handler.path)
        except _SourceUnavailable:
            handler._reply(503, b'unavailable')
            return
        except _SourceProtocolError:
            handler._reply(502, b'bad gateway')
            return
        if requested is not None and requested != current_etag:
            # Never send object bytes for a version the caller did not ask for.
            handler._reply(412, b'precondition failed')
            return

        with self._cond:
            key = (instance, handler.path, current_etag)
            batch = self._batches.get(key)
            if batch is None:
                if len(self._batches) >= _MAX_BATCHES:
                    handler._reply(429, b'too many download batches')
                    return
                if self._spool_bytes >= _POOL_SPOOL_CAP:
                    handler._reply(429, b'spool capacity exhausted')
                    return
                batch = _DownloadBatch(key, instance, handler.path,
                                       current_etag, length, self)
                self._batches[key] = batch
            elif len(batch.readers) >= _MAX_READERS_PER_BATCH:
                handler._reply(429, b'download batch is full')
                return
            reader = batch.attach_reader()
        try:
            try:
                batch.serve(handler, reader)
            except (OSError, _BatchBroken, _SourceProtocolError,
                    _SourceUnavailable):
                # Already started: dropping the socket ends the response.
                # Pre-start failures are answered in full by serve().
                handler.close_connection = True
        finally:
            self._release(batch, reader)

    def note_body(self, size):
        if size > self._peak_body:
            self._peak_body = size

    def note_spool(self, size):
        self._spool_bytes += size
        if self._spool_bytes > self._peak_spool:
            self._peak_spool = self._spool_bytes

    def _release(self, batch, reader):
        with self._cond:
            batch.readers.pop(reader.ident, None)
            if not batch.readers and not batch.removed:
                # The last reader leaves: nothing may keep fetching or spooling.
                batch.removed = True
                self._batches.pop(batch.key, None)
                batch.teardown_locked()

    def stats(self):
        with self._cond:
            return {
                'active_transfers': len(self._batches),
                'peak_body_bytes': self._peak_body,
                'peak_spool_bytes': self._peak_spool,
            }


class _DownloadReader:
    __slots__ = ('ident', 'pos', 'held', 'reread_used', 'headers_sent')

    def __init__(self, ident):
        self.ident = ident
        self.pos = 0
        self.held = 0
        self.reread_used = False
        self.headers_sent = False


class _DownloadBatch:
    """One coalesced upstream object capture shared by up to eight readers.

    The pump streams the origin body into an unlinked spool file while every
    reader serves its own byte range out of that spool.  Body bytes held in
    proxy memory (pump chunks in flight plus checked-out reader chunks) are
    capped at ``_BATCH_MEMORY_CAP``; kernel socket buffers do not count.
    """

    _next_id = 0

    def __init__(self, key, instance, path, etag, length, manager):
        self.key = key
        self.instance = instance
        self.path = path
        self.etag = etag
        self.length = length
        self.manager = manager
        cond = manager._cond
        self._cond = cond
        spool_path = os.path.join(manager._spool_root, f'batch-{id(self)}.tmp')
        self.fd = os.open(spool_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        os.unlink(spool_path)
        self.readers = {}
        self.total = 0
        self.memory = 0
        self.pump_memory = 0
        self.peak_body = 0
        self.headers_ready = False
        self.complete = False
        self.fatal = False
        self.fatal_status = 502
        self.removed = False
        self.upstream_slots = _MAX_UPSTREAM_PER_BATCH
        self.client = None
        self.response = None
        self._next_reader = 0
        thread = threading.Thread(target=self._pump, name='download-pump',
                                  daemon=True)
        with cond:
            type(self)._next_id += 1
            self.pump_thread = thread
        thread.start()

    # ------------------------------------------------------------------ #
    # Reader side
    # ------------------------------------------------------------------ #

    def attach_reader(self):
        ident = self._next_reader
        self._next_reader += 1
        reader = _DownloadReader(ident)
        self.readers[ident] = reader
        return reader

    def serve(self, handler, reader):
        cond = self._cond
        with cond:
            while not self.headers_ready and not self.fatal:
                cond.wait(_POLL_INTERVAL)
            # A protocol violation discovered before any object byte flowed is
            # answered in full; a transport failure can still be repaired for
            # this reader by a validated range re-read from its position.
            if self.fatal and self.fatal_status == 502:
                handler._reply(502, b'bad gateway')
                return
        handler.send_response(200)
        handler.send_header('ETag', self.etag)
        handler.send_header('Content-Length', str(self.length))
        handler.end_headers()
        reader.headers_sent = True
        wfile = handler.wfile
        while True:
            try:
                chunk = self._take_chunk(reader)
            except _BatchBroken:
                # The shared capture cannot continue; finish this one reader
                # with a validated single-range re-read, or drop the response.
                self._range_reread(wfile, reader)
                return
            if chunk is None:
                return
            wfile.write(chunk)
            with cond:
                reader.held -= len(chunk)
                self.memory -= len(chunk)
                cond.notify_all()

    def _take_chunk(self, reader):
        """Return the next spooled chunk for this reader, or None at the end.

        Memory accounting covers only bytes physically present in the proxy:
        a reader reserves headroom, copies its chunk out of the spool and
        releases the reservation only after the bytes have been written to
        its socket.  A reader that stops writing waits here but never blocks
        the pump or the other readers' sockets.
        """
        cond = self._cond
        with cond:
            while reader.pos >= self.total and not self.complete and not self.fatal:
                cond.wait(_POLL_INTERVAL)
            if reader.pos >= self.total:
                if self.complete and reader.pos >= self.length:
                    return None
                raise _BatchBroken('origin stream ended before the object')
            want = min(_PUMP_CHUNK, self.total - reader.pos)
            # Wait for headroom drained by other readers.  The pump's own
            # chunk is excluded from this gate so a blocked reader can never
            # stop the shared upstream capture.
            while (self.memory - self.pump_memory) + want \
                    > _READER_MEMORY_CAP and not self.fatal:
                cond.wait(_POLL_INTERVAL)
            if self.fatal and reader.pos >= self.total:
                raise _BatchBroken('origin stream failed')
            self.memory += want
            reader.held += want
            self._track_memory_locked()
        try:
            data = os.pread(self.fd, want, reader.pos)
        except OSError:
            with cond:
                reader.held -= want
                self.memory -= want
                cond.notify_all()
            raise
        if not data:
            with cond:
                reader.held -= want
                self.memory -= want
                cond.notify_all()
            raise _BatchBroken('spool read failed')
        with cond:
            delta = len(data) - want
            reader.held += delta
            self.memory += delta
            reader.pos += len(data)
        return data

    def _range_reread(self, wfile, reader):
        """Re-read the missed suffix with one closed-interval Range GET."""
        cond = self._cond
        if reader.reread_used or reader.pos >= self.length:
            raise _BatchBroken('no validated re-read is possible')
        reader.reread_used = True
        with cond:
            while self.upstream_slots <= 0 and not self.removed:
                cond.wait(_POLL_INTERVAL)
            if self.removed:
                raise _BatchBroken('batch released')
            self.upstream_slots -= 1
        start = reader.pos
        headers = {
            'Range': f'bytes={start}-{self.length - 1}',
            'If-Match': self.etag,
        }
        client = None
        try:
            client, response = _open_source(self.instance.port, 'GET',
                                            self.path, headers)
            if response.status != 206:
                raise _SourceProtocolError(f'range GET answered {response.status}')
            etag = response.getheader('ETag')
            if etag != self.etag or etag.startswith('W/'):
                raise _SourceProtocolError('range GET returned a foreign ETag')
            content_range = response.getheader('Content-Range')
            if not self._valid_content_range(content_range, start):
                raise _SourceProtocolError('range GET returned a bad range')
            delivered = self._stream_reread(wfile, reader, response, start)
            if delivered != self.length - start:
                raise _BatchBroken('range re-read did not complete the object')
            reader.pos = self.length
        finally:
            if client is not None:
                client.close()
            with cond:
                self.upstream_slots += 1
                cond.notify_all()

    def _stream_reread(self, wfile, reader, response, start):
        cond = self._cond
        delivered = 0
        while True:
            with cond:
                # Same reader-side headroom rule as the spool path: the
                # re-reader only contends with other readers' held bytes.
                while (self.memory - self.pump_memory) + _PUMP_CHUNK \
                        > _READER_MEMORY_CAP and not self.removed:
                    cond.wait(_POLL_INTERVAL)
                if self.removed:
                    raise _BatchBroken('batch released')
            try:
                chunk = response.read(_PUMP_CHUNK)
            except OSError as error:
                raise _BatchBroken('range re-read interrupted') from error
            if not chunk:
                return delivered
            size = len(chunk)
            with cond:
                self.memory += size
                reader.held += size
                self._track_memory_locked()
            try:
                wfile.write(chunk)
                delivered += size
            finally:
                with cond:
                    reader.held -= size
                    self.memory -= size
                    cond.notify_all()

    def _valid_content_range(self, value, start):
        if not value or not value.startswith('bytes '):
            return False
        try:
            span, _, total = value[len('bytes '):].partition('/')
            first, _, last = span.partition('-')
            return int(first) == start and int(last) == self.length - 1 \
                and int(total) == self.length
        except ValueError:
            return False

    # ------------------------------------------------------------------ #
    # Upstream pump: one full GET per batch, captured into the spool
    # ------------------------------------------------------------------ #

    def _pump(self):
        cond = self._cond
        client = None
        held_slot = False
        try:
            with cond:
                while self.upstream_slots <= 0 and not self.removed:
                    cond.wait(_POLL_INTERVAL)
                if self.removed:
                    return
                self.upstream_slots -= 1
                held_slot = True
            client, response = _open_source(
                self.instance.port, 'GET', self.path,
                {'If-Match': self.etag})
            status = response.status
            etag = response.getheader('ETag')
            length_raw = response.getheader('Content-Length')
            if status != 200:
                raise _SourceProtocolError(f'GET answered {status}')
            if etag != self.etag or etag.startswith('W/'):
                raise _SourceProtocolError('GET returned a foreign ETag')
            try:
                length = int(length_raw)
            except (TypeError, ValueError):
                raise _SourceProtocolError('GET lacks a definite length')
            if length != self.length:
                raise _SourceProtocolError('GET length differs from HEAD')
            with cond:
                if self.removed:
                    return
                self.client = client
                self.response = response
                self.headers_ready = True
                cond.notify_all()
            self._pump_body(cond, response)
        except _SourceUnavailable:
            self._fail_locked(503)
        except (_SourceProtocolError, ValueError):
            self._fail_locked(502)
        except OSError:
            # Mid-stream connection loss: pre-start readers get 503, started
            # responses are simply disconnected.
            self._fail_locked(503)
        finally:
            if client is not None and self.client is not client:
                client.close()
            if held_slot:
                with cond:
                    self.upstream_slots += 1
                    cond.notify_all()

    def _pump_body(self, cond, response):
        # Test hook: break the shared capture after this many body bytes, so
        # a lagging reader must validate and use a 206 range re-read.
        break_after = int(os.environ.get('_POOL_TEST_BREAK_AFTER', '0') or 0)
        while True:
            with cond:
                # The pump's own in-flight chunk is the only thing it gates
                # on: readers' held bytes must not stall the shared capture,
                # and one chunk never approaches the batch cap by itself.
                while self.pump_memory + _PUMP_CHUNK > _BATCH_MEMORY_CAP \
                        and not self.removed:
                    cond.wait(_POLL_INTERVAL)
                if self.removed:
                    return
            try:
                chunk = response.read(_PUMP_CHUNK)
            except OSError:
                self._fail_locked(503)
                return
            if not chunk:
                with cond:
                    if self.total != self.length:
                        self._fail_locked(502)
                        return
                    self.complete = True
                    cond.notify_all()
                return
            size = len(chunk)
            with cond:
                # Briefly hold the chunk in proxy memory while it lands in
                # the spool; readers cannot double-count these bytes because
                # their gate excludes pump_memory.
                self.pump_memory += size
                self.memory += size
                self._track_memory_locked()
            try:
                os.write(self.fd, chunk)
            except OSError:
                with cond:
                    self.pump_memory -= size
                    self.memory -= size
                self._fail_locked(502)
                return
            with cond:
                self.pump_memory -= size
                self.memory -= size
                self.total += size
                self.manager.note_spool(size)
                if break_after and self.total >= break_after:
                    self._fail_locked(503)
                    return
                cond.notify_all()

    # ------------------------------------------------------------------ #
    # Bookkeeping and teardown
    # ------------------------------------------------------------------ #

    def _track_memory_locked(self):
        if self.memory > self.peak_body:
            self.peak_body = self.memory
        self.manager.note_body(self.memory)

    def _fail_locked(self, status):
        with self._cond:
            if self.removed or self.complete:
                return
            self.fatal = True
            self.fatal_status = status
            self._cond.notify_all()

    def teardown_locked(self):
        """Close every upstream resource and release the spooled body."""
        client, response = self.client, self.response
        self.client = self.response = None
        self._cond.notify_all()
        if response is not None:
            try:
                response.close()
            except OSError:
                pass
        if client is not None:
            try:
                client.close()
            except OSError:
                pass
        try:
            os.close(self.fd)
        except OSError:
            pass
        spool = self.total
        if spool:
            self.manager._spool_bytes -= spool
        self.manager._cond.notify_all()


class _TrafficReject(Exception):
    """A public GET cannot be admitted as a new call chain right now."""

    def __init__(self, status, body=b'too many requests'):
        super().__init__(body.decode('ascii', 'replace'))
        self.status = status
        self.body = body


class _TrafficDeny(Exception):
    """An inner GET failed credential or edge-fanout enforcement."""

    def __init__(self, status=403, body=b'forbidden'):
        super().__init__(body.decode('ascii', 'replace'))
        self.status = status
        self.body = body


class _TrafficCredential:
    __slots__ = ('token', 'caller', 'chain_id')

    def __init__(self, token, caller, chain_id):
        self.token = token
        # The instance whose in-flight source request owns this credential;
        # it is the direct caller of every entry that may accept the token.
        self.caller = caller
        self.chain_id = chain_id


class _TrafficAdmission:
    __slots__ = ('chain_id', 'demand')

    def __init__(self, chain_id, demand):
        self.chain_id = chain_id
        # Per-instance maximum concurrent source GETs this chain may produce.
        self.demand = demand


class _TrafficGuard:
    """Pool-wide admission, demand reservation and call credentials.

    A public GET opens one chain.  Its maximum concurrency demand on every
    bound instance is the root call multiplied by the declared fanout along
    each edge, summed where paths converge on a shared instance.  Admitting
    the chain reserves that worst-case demand against each instance's cap;
    admitted chains therefore never starve their compliant late inner calls.

    Each proxy->origin leg mints an opaque credential carried in
    ``X-Pool-Call``; the trusted source forwards the value it received to its
    direct dependencies' credential entries.  A credential stays valid only
    while the owning source request is still being processed and only binds
    the caller instance to a declared direct edge.
    """

    def __init__(self, cond):
        self._cond = cond
        self._chains = 0
        self._next_chain = 0
        # instance -> reserved worst-case demand across active chains.
        self._committed = {}
        # token -> _TrafficCredential for currently processing legs.
        self._tokens = {}
        # (caller token, callee instance id) -> concurrent inner GET count.
        self._edge_inflight = {}

    # ------------------------------------------------------------------ #
    # Demand and chain admission
    # ------------------------------------------------------------------ #

    def demand_for(self, root_entry):
        """Path-product fanout demand over the entry/instance DAG."""
        order = []
        seen = set()

        def visit(entry):
            if id(entry) in seen:
                return
            seen.add(id(entry))
            for dependency in entry.dependencies:
                visit(dependency)
            order.append(entry)

        visit(root_entry)
        amounts = {root_entry.instance: 1}
        for entry in reversed(order):
            caller = entry.instance
            amount = amounts.get(caller, 0)
            if not amount:
                continue
            fanouts = caller.traffic_fanout or {}
            for dependency in entry.dependencies:
                callee = dependency.instance
                fanout = fanouts.get(callee.name)
                if fanout is None:
                    # Every traffic-mode edge carries a validated declaration.
                    raise _TrafficReject(503, b'traffic declaration missing')
                amounts[callee] = amounts.get(callee, 0) + amount * fanout
        return amounts

    def admit(self, root_entry):
        demand = self.demand_for(root_entry)
        with self._cond:
            if self._chains >= _TRAFFIC_MAX_CHAINS:
                raise _TrafficReject(429, b'too many active call chains')
            # Hard feasibility first: a demand that exceeds an involved
            # instance's cap is impossible even on an empty pool.
            for inst, required in demand.items():
                limit = inst.traffic_limit
                if limit is None or required > limit:
                    raise _TrafficReject(
                        429, b'call chain demand exceeds service limit')
            # Then protect the full demand against current commitments.
            for inst, required in demand.items():
                if self._committed.get(inst, 0) + required > inst.traffic_limit:
                    raise _TrafficReject(
                        429, b'concurrency demand cannot be protected')
            self._next_chain += 1
            admission = _TrafficAdmission(self._next_chain, dict(demand))
            for inst, required in demand.items():
                self._committed[inst] = self._committed.get(inst, 0) + required
            self._chains += 1
            self._cond.notify_all()
            return admission

    def release(self, admission):
        with self._cond:
            for inst, required in admission.demand.items():
                remaining = self._committed.get(inst, 0) - required
                if remaining > 0:
                    self._committed[inst] = remaining
                else:
                    self._committed.pop(inst, None)
            self._chains = max(0, self._chains - 1)
            self._cond.notify_all()

    @property
    def active_chains(self):
        with self._cond:
            return self._chains

    # ------------------------------------------------------------------ #
    # Credentials and per-edge fanout enforcement
    # ------------------------------------------------------------------ #

    def issue_token(self, caller_instance, chain_id):
        token = secrets.token_hex(16)
        with self._cond:
            self._tokens[token] = _TrafficCredential(
                token, caller_instance, chain_id)
        return token

    def revoke_token(self, token):
        with self._cond:
            self._tokens.pop(token, None)
            self._cond.notify_all()

    def authenticate(self, token, callee_entry):
        """Validate an inner-call credential and its direct-edge binding."""
        with self._cond:
            credential = self._tokens.get(token)
            if credential is None:
                # Missing, unknown or already invalidated (reused) token.
                raise _TrafficDeny(403, b'forbidden')
            caller = credential.caller
            callee = callee_entry.instance
            fanout = (caller.traffic_fanout or {}).get(callee.name)
            if fanout is None:
                raise _TrafficDeny(403, b'forbidden')
            # Binding must match the actual bound instance of the entry this
            # request reached: the caller's declared dependency graph has to
            # contain exactly this callee instance.
            caller_entry = caller.entry
            if caller_entry is not None and not any(
                    dep.instance is callee
                    for dep in caller_entry.dependencies):
                raise _TrafficDeny(403, b'forbidden')
            return credential, fanout

    def enter_edge(self, credential, callee_instance, fanout):
        key = (credential.token, id(callee_instance))
        with self._cond:
            current = self._edge_inflight.get(key, 0)
            if current >= fanout:
                raise _TrafficDeny(
                    429, b'edge fanout concurrency exceeded')
            self._edge_inflight[key] = current + 1
            return key

    def leave_edge(self, key):
        with self._cond:
            current = self._edge_inflight.get(key, 0) - 1
            if current > 0:
                self._edge_inflight[key] = current
            else:
                self._edge_inflight.pop(key, None)
            self._cond.notify_all()


class _GroupState:
    __slots__ = ('name', 'ordered', 'specs', 'signatures', 'shared', 'private',
                 'state', 'cancel', 'seq', 'claim', 'admitted', 'ports', 'new_instances',
                 'entries', 'internal', 'rolling', 'rollout_candidates',
                 'traffic_entries', 'traffic')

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
        # Per-generation internal entries per private service name; their
        # stable ports are the dependency ports handed to child processes in
        # rollout mode, so an old chain keeps reaching its own generation
        # after the published entries switch to the new one.
        self.internal = {}
        # Credential-enforcing dependency entries per service name in traffic
        # mode (the same per-instance entry is shared across groups).
        self.traffic_entries = {}
        # Short alias for the same wiring map.
        self.traffic = self.traffic_entries
        # A rollout currently in progress blocks other mutating operations.
        self.rolling = False
        # Candidate instances of the in-flight rollout, before cutover.
        self.rollout_candidates = ()

    def instance(self, pool, name):
        if name in self.shared:
            return pool._instances[self.signatures[name]]
        return self.private[name]

    def all_instances(self, pool):
        for spec in self.ordered:
            yield self.instance(pool, spec.name)


class _RolloutPlan:
    """Bookkeeping for one in-flight configuration rollout."""
    __slots__ = ('gs', 'scope', 'old_instances', 'new_instances',
                 'new_internal')

    def __init__(self, gs, scope, old_instances, new_instances, new_internal):
        self.gs = gs
        # Service names in dependency order.
        self.scope = scope
        self.old_instances = old_instances
        self.new_instances = new_instances
        # Per-generation internal dependency entries for the candidates.
        self.new_internal = new_internal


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

    def __init__(self, max_children, *, repairable=False, downloads=False,
                 rollouts=False, traffic=False):
        if isinstance(max_children, bool) or not isinstance(max_children, int) \
                or not 1 <= max_children <= _MAX_CHILDREN_CAP:
            raise ValueError('max_children must be an integer between 1 and 32')
        if not isinstance(repairable, bool):
            raise ValueError('repairable must be a boolean')
        if not isinstance(downloads, bool):
            raise ValueError('downloads must be a boolean')
        if not isinstance(rollouts, bool):
            raise ValueError('rollouts must be a boolean')
        if not isinstance(traffic, bool):
            raise ValueError('traffic must be a boolean')
        if downloads and not repairable:
            raise ValueError('downloads requires repairable mode')
        if rollouts and not repairable:
            raise ValueError('rollouts requires repairable mode')
        if rollouts and downloads:
            raise ValueError('rollouts and downloads are mutually exclusive')
        if traffic and not repairable:
            raise ValueError('traffic mode requires repairable mode')
        if traffic and rollouts:
            raise ValueError('traffic and rollouts are mutually exclusive')
        if traffic and downloads:
            raise ValueError('traffic and downloads are mutually exclusive')
        self._max = max_children
        self._repairable = repairable
        self._downloads = downloads
        self._rollouts = rollouts
        self._traffic = traffic
        self._cond = threading.Condition()
        self._instances = {}
        self._groups = {}
        self._nchildren = 0
        self._reserved = 0
        self._peak = 0
        self._seq = 0
        self._download_manager = (
            _DownloadManager(self._cond) if downloads else None)
        self._traffic_guard = (
            _TrafficGuard(self._cond) if traffic else None)
        # Stable alias for the traffic admission/credential coordinator.
        self._traffic_manager = self._traffic_guard

    def download_stats(self):
        """Report coalesced download activity for this pool."""
        if self._download_manager is None:
            raise ValueError('download mode is not enabled')
        return self._download_manager.stats()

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

    def start(self, group, services, *, shared=(), traffic_limits=None,
               fanout=None):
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

        traffic_limits_map = None
        traffic_fanout_map = None
        if self._traffic:
            traffic_limits_map, traffic_fanout_map = self._validate_traffic_maps(
                ordered, traffic_limits, fanout)

        with self._cond:
            if group in self._groups:
                raise ValueError(f'group {group!r} is already starting, running or closing')
            if len(self._groups) >= _MAX_GROUPS:
                raise ValueError('at most 16 groups may be active at once')

            if self._traffic:
                # Shared instances are matched by the original binding
                # identity (the recursive structural signature).  When a
                # later group reuses one, its cap and every outgoing edge
                # declaration must match the first group's; validate before
                # registering anything or spawning a process.
                for spec in ordered:
                    if spec.name not in shared_set:
                        continue
                    existing = self._instances.get(signatures[spec.name])
                    if existing is not None and existing.state not in (
                            'failed', 'reaping'):
                        self._check_traffic_consistency(
                            existing, spec, traffic_limits_map,
                            traffic_fanout_map)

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
                    if self._traffic and inst.traffic_limit is None:
                        self._attach_traffic_config(
                            inst, spec, traffic_limits_map, traffic_fanout_map)
                    inst.users.add(group)
                else:
                    inst = _Instance(None, name, tuple(spec.argv), tuple(spec.requires))
                    private[name] = inst
                    claim += 1
                    new_instances.append(inst)
                    if self._traffic:
                        self._attach_traffic_config(
                            inst, spec, traffic_limits_map, traffic_fanout_map)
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

    @staticmethod
    def _validate_int_range(value, low, high, what):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f'{what} must be an integer')
        if not low <= value <= high:
            raise ValueError(f'{what} must be between {low} and {high}')
        return value

    def _validate_traffic_maps(self, ordered, traffic_limits, fanout):
        if not isinstance(traffic_limits, Mapping):
            raise ValueError(
                'traffic mode requires traffic_limits as a service-name mapping')
        if not isinstance(fanout, Mapping):
            raise ValueError(
                'traffic mode requires fanout as a (caller, dependency) mapping')
        expected_limits = {spec.name for spec in ordered}
        if set(traffic_limits.keys()) != expected_limits:
            raise ValueError(
                'traffic_limits must declare exactly every service of the group')
        limits = {}
        for name, value in traffic_limits.items():
            if not isinstance(name, str) or not name:
                raise ValueError('traffic_limits keys must be service name strings')
            limits[name] = self._validate_int_range(
                value, _TRAFFIC_LIMIT_MIN, _TRAFFIC_LIMIT_MAX,
                f'traffic_limits[{name!r}]')
        expected_edges = {
            (spec.name, dep)
            for spec in ordered for dep in spec.requires
        }
        if set(fanout.keys()) != expected_edges:
            raise ValueError(
                'fanout must declare exactly every (caller, dependency) requires edge')
        fanouts = {}
        for key, value in fanout.items():
            if (not isinstance(key, tuple) or len(key) != 2
                    or not all(isinstance(part, str) and part for part in key)):
                raise ValueError(
                    'fanout keys must be (caller service, dependency name) tuples')
            caller, dependency = key
            if (caller, dependency) not in expected_edges:
                raise ValueError(
                    f'fanout edge {(caller, dependency)!r} is not a requires edge')
            fanouts[key] = self._validate_int_range(
                value, _TRAFFIC_FANOUT_MIN, _TRAFFIC_FANOUT_MAX,
                f'fanout[{key!r}]')
        return limits, fanouts

    @staticmethod
    def _attach_traffic_config(inst, spec, limits, fanouts):
        inst.traffic_limit = limits[spec.name]
        inst.traffic_fanout = {
            dep: fanouts[(spec.name, dep)] for dep in spec.requires
        }

    @staticmethod
    def _check_traffic_consistency(inst, spec, limits, fanouts):
        if inst.traffic_limit != limits[spec.name]:
            raise ValueError(
                f'traffic limit for shared service {spec.name!r} conflicts with '
                f'the declaration of the bound instance '
                f'({inst.traffic_limit!r} != {limits[spec.name]!r})')
        declared = inst.traffic_fanout or {}
        for dep in spec.requires:
            wanted = fanouts[(spec.name, dep)]
            if declared.get(dep) != wanted:
                raise ValueError(
                    f'fanout for shared edge ({spec.name!r}, {dep!r}) conflicts '
                    f'with the declaration of the bound instance '
                    f'({declared.get(dep)!r} != {wanted!r})')

    def close(self, group):
        with self._cond:
            gs = self._groups.get(group)
            if gs is None:
                return
            if gs.rolling:
                raise ValueError(
                    f'group {group!r} is being rolled out')
            if gs.state == 'starting':
                gs.cancel = True
                self._cond.notify_all()
                while group in self._groups:
                    self._cond.wait()
                return
            if self._traffic:
                # Control operations are serial with real processing: an
                # admitted chain (including its late dependency calls) must
                # finish before the group's entries and children are torn
                # down.
                self._traffic_drain_group_locked(gs)
            reaps = self._detach_locked(gs)
        self._shutdown_all(reaps)

    def _traffic_group_entries_locked(self, gs):
        entries = []
        for spec in gs.ordered:
            inst = gs.instance(self, spec.name)
            if inst.entry is not None:
                entries.append(inst.entry)
            if inst.traffic_entry is not None:
                entries.append(inst.traffic_entry)
        return entries

    def _traffic_drain_group_locked(self, gs):
        deadline = time.monotonic() + _TRAFFIC_DRAIN_TIMEOUT
        while True:
            active = sum(getattr(entry, 'traffic_active', 0)
                         for entry in self._traffic_group_entries_locked(gs))
            if active == 0:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                # Never wedge control forever; the proxy timeouts guarantee
                # handlers unwind.  Teardown still closes the listeners.
                return
            self._cond.wait(min(_POLL_INTERVAL, remaining))

    def _traffic_drain_instance_locked(self, inst):
        deadline = time.monotonic() + _TRAFFIC_DRAIN_TIMEOUT
        entries = [entry for entry in (inst.entry, inst.traffic_entry)
                   if entry is not None]
        while True:
            active = sum(getattr(entry, 'traffic_active', 0) for entry in entries)
            if active == 0:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self._cond.wait(min(_POLL_INTERVAL, remaining))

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
                        inst = gs.instance(self, spec.name)
                        if inst.state == 'ready':
                            self._ensure_entry_locked(gs, spec)
                            if self._traffic:
                                self._ensure_traffic_entry_locked(gs, spec, inst)
                            if self._rollouts and spec.name not in gs.shared:
                                self._ensure_internal_locked(
                                    gs, spec, inst, gs.internal)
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
                            inst = gs.instance(self, spec.name)
                            self._ensure_entry_locked(gs, spec)
                            if self._traffic:
                                self._ensure_traffic_entry_locked(gs, spec, inst)
                            if self._rollouts and spec.name not in gs.shared:
                                self._ensure_internal_locked(
                                    gs, spec, gs.instance(self, spec.name),
                                    gs.internal)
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
                    dependency_ports = self._dependency_ports_locked(gs, spec)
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
            entry = _Entry(inst, dependencies,
                           downloads=self._downloads,
                           manager=self._download_manager,
                           cond=self._cond,
                           rollout=self._rollouts,
                           traffic_guard=self._traffic_guard)
            entry.start()
            inst.entry = entry
        gs.entries[spec.name] = inst.entry
        return inst.entry

    def _ensure_traffic_entry_locked(self, gs, spec, inst):
        """Return the credential-enforcing dependency entry for an instance.

        The entry is per actual bound instance (like the public entry), so
        groups sharing a process also share its dependency listener and the
        same declaration/credential enforcement.
        """
        existing = inst.traffic_entry
        if existing is None:
            entry = _Entry(inst, (), cond=self._cond,
                           traffic_guard=self._traffic_guard,
                           traffic_strict=True)
            entry.start()
            inst.traffic_entry = entry
        gs.traffic_entries[spec.name] = inst.traffic_entry
        # Compatibility alias for tooling/tests that look at the group's
        # internal dependency wiring.
        gs.internal[spec.name] = inst.traffic_entry
        return inst.traffic_entry

    def _ensure_internal_locked(self, gs, spec, inst, internal_map):
        """Return the per-generation internal entry for a private service."""
        existing = internal_map.get(spec.name)
        if existing is not None:
            return existing
        dependencies = [
            internal_map[dep] if dep in internal_map else gs.entries[dep]
            for dep in spec.requires
        ]
        entry = _Entry(inst, dependencies, cond=self._cond,
                       rollout=self._rollouts)
        entry.start()
        inst.internal = entry
        internal_map[spec.name] = entry
        return entry

    def _dependency_ports_locked(self, gs, spec):
        """Dependency ports for a new child of ``gs`` (pool lock held)."""
        if not self._repairable:
            return {dep: gs.instance(self, dep).port
                    for dep in spec.requires}
        if self._traffic:
            # Sources keep calling the stable credential entries bound to the
            # actual dependency instances; these ports never change across a
            # repair and carry the X-Pool-Call protocol.
            return {dep: gs.instance(self, dep).traffic_entry.port
                    for dep in spec.requires}
        if not self._rollouts:
            return {dep: gs.entries[dep].port for dep in spec.requires}
        ports = {}
        for dep in spec.requires:
            internal = gs.internal.get(dep)
            ports[dep] = (internal.port if internal is not None
                          else gs.entries[dep].port)
        return ports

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
            for inst in gs.rollout_candidates:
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
            if gs.rolling:
                raise ValueError(
                    f'group {group!r} is being rolled out')
            spec = gs.specs.get(service)
            if spec is None:
                raise ValueError(f'{service!r} is not a service of group {group!r}')
            inst = gs.instance(self, service)
            if inst.serving():
                raise ValueError(f'{service!r} is healthy')
            if self._traffic:
                # Wait for chains still using this instance's entries before
                # replacing the exited process; the cached ports stay fixed.
                self._traffic_drain_instance_locked(inst)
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
            payload = json.dumps(self._dependency_ports_locked(gs, spec))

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
    # In-place configuration rollout
    # ------------------------------------------------------------------ #

    def rollout(self, group, service, argv, *, observe=None):
        """Replace one healthy private service and its dependants in place.

        The published entry ports never change.  Candidate processes run
        alongside the old generation until every one of them is ready; the
        cutover then rebinds the affected entries atomically, waits for the
        requests already forwarded to the old generation to finish and only
        then reaps the replaced processes.  Returns ``None`` on success.
        """
        if not isinstance(group, str) or not group \
                or not isinstance(service, str) or not service:
            raise ValueError('group and service must be non-empty strings')
        if isinstance(argv, (str, bytes)) or not isinstance(
                argv, (list, tuple)) or not argv:
            raise ValueError('argv must be a non-empty command')
        argv = tuple(argv)
        if any(not isinstance(part, str) or not part for part in argv):
            raise ValueError('argv must be a non-empty command of strings')
        if observe is not None and not callable(observe):
            raise ValueError('observe must be callable')

        with self._cond:
            if not self._rollouts:
                raise ValueError('rollout mode is not enabled')
            gs = self._groups.get(group)
            if gs is None or gs.state != 'ready':
                raise ValueError(f'group {group!r} is not published')
            if gs.rolling:
                raise ValueError(
                    f'group {group!r} is already being rolled out')
            spec = gs.specs.get(service)
            if spec is None:
                raise ValueError(
                    f'{service!r} is not a service of group {group!r}')
            if service in gs.shared:
                raise ValueError(
                    f'{service!r} is shared and cannot be rolled out')
            target = gs.private[service]
            if not target.serving():
                raise ValueError(f'{service!r} is not healthy')

            scope = self._rollout_scope_locked(gs, service)
            free = self._max - (self._nchildren + self._reserved)
            if free < len(scope):
                # Reject before reserving anything: the old generation must
                # keep serving untouched when no spare generation fits.
                raise StartupFailed(
                    f'rollout of {service!r} needs {len(scope)} free slots, '
                    f'{free} available')

            old_instances = {name: gs.private[name] for name in scope}
            new_instances = {}
            new_internal = {}
            for name in scope:
                old = old_instances[name]
                candidate = _Instance(None, name, old.argv, old.requires)
                candidate.argv = (argv if name == service else old.argv)
                candidate.reserved = True
                self._reserved += 1
                new_instances[name] = candidate
            gs.rolling = True
            gs.rollout_candidates = tuple(new_instances.values())
            self._cond.notify_all()

        plan = _RolloutPlan(gs, scope, old_instances, new_instances,
                            new_internal)
        try:
            self._rollout_launch(plan)
            self._rollout_cutover(plan, observe)
            self._rollout_drain_and_reap(plan)
            return None
        except BaseException:
            self._rollout_abandon(plan)
            raise
        finally:
            with self._cond:
                gs.rolling = False
                gs.rollout_candidates = ()
                self._cond.notify_all()

    def _rollout_scope_locked(self, gs, service):
        """Private target plus every private service that depends on it."""
        dependants = {service}
        changed = True
        while changed:
            changed = False
            for spec in gs.ordered:
                if spec.name in gs.shared or spec.name in dependants:
                    continue
                if set(spec.requires) & dependants:
                    dependants.add(spec.name)
                    changed = True
        return [spec.name for spec in gs.ordered if spec.name in dependants]

    def _rollout_launch(self, plan):
        gs = plan.gs
        for name in plan.scope:
            spec = gs.specs[name]
            inst = plan.new_instances[name]
            with self._cond:
                # The internal entry exists before any dependant launches,
                # because services are processed in dependency order.
                self._ensure_internal_locked(gs, spec, inst, plan.new_internal)
                ports = {}
                for dep in spec.requires:
                    if dep in plan.new_internal:
                        ports[dep] = plan.new_internal[dep].port
                    elif dep in gs.internal:
                        ports[dep] = gs.internal[dep].port
                    else:
                        ports[dep] = gs.entries[dep].port
                payload = json.dumps(ports)
                child = subprocess.Popen(
                    [*inst.argv, payload],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                )
                inst.child = child
                inst.launcher = gs.name
                if inst.reserved:
                    inst.reserved = False
                    self._reserved -= 1
                self._nchildren += 1
                if self._nchildren > self._peak:
                    self._peak = self._nchildren
                self._cond.notify_all()

            self._drive_instance(gs, inst)

            with self._cond:
                ready = inst.state == 'ready' and inst.child is child
            if not ready:
                error = inst.error or StartupFailed(
                    f'{inst.name} rollout candidate did not become ready')
                raise error

    def _rollout_cutover(self, plan, observe):
        gs = plan.gs
        switching = []
        with self._cond:
            for name in plan.scope:
                candidate = plan.new_instances[name]
                if not candidate.serving():
                    raise StartupFailed(
                        f'{name!r} rollout candidate stopped before switch')
            for name in plan.scope:
                entry = gs.entries[name]
                entry.switching = True
                switching.append(entry)
                old = plan.old_instances[name]
                new = plan.new_instances[name]
                # Rebind the stable public entry and the group's ownership.
                entry.instance = new
                new.entry = entry
                old.entry = None
                gs.private[name] = new
                gs.internal[name] = plan.new_internal[name]
                spec = gs.specs[name]
                gs.specs[name] = Service(name, new.argv, spec.requires)
                new.state = 'ready'
            self._cond.notify_all()

        # The boundary is fixed; third parties may act on this signal even
        # while requests of the previous generation are still finishing.
        if observe is not None:
            try:
                observe('switching')
            except Exception:
                # An observer callback must never break the rollout itself.
                pass

        with self._cond:
            for entry in switching:
                entry.switching = False
            self._cond.notify_all()

    def _rollout_drain_and_reap(self, plan):
        with self._cond:
            # Every forwarded old-generation request finishes before its
            # backend is reaped; trusted dependency GETs complete within the
            # request that started them.
            while any(inst.in_flight for inst in plan.old_instances.values()):
                self._cond.wait(_POLL_INTERVAL)

        reaps = []
        for name in reversed(plan.scope):
            old = plan.old_instances[name]
            internal = old.internal
            if internal is not None:
                # The old generation's private dependency ports stop here;
                # only old in-flight chains could still be using them and
                # those have all drained above.
                internal.close()
                old.internal = None
            reaps.append(old)
        self._shutdown_all(reaps)

    def _rollout_abandon(self, plan):
        """Reap every candidate after a failed rollout, leaving the old chain."""
        gs = plan.gs
        reaps = []
        with self._cond:
            for name in plan.scope:
                candidate = plan.new_instances[name]
                if candidate.internal is not None:
                    candidate.internal = None
                if candidate.reserved:
                    candidate.reserved = False
                    self._reserved -= 1
                if candidate.child is not None:
                    reaps.append(candidate)
            self._cond.notify_all()
        for entry in plan.new_internal.values():
            entry.close()
        for inst in reaps:
            child = inst.child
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
            for inst in reaps:
                self._nchildren -= 1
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
            traffic_entry = inst.traffic_entry
            if traffic_entry is not None:
                traffic_entry.close()
                inst.traffic_entry = None
            internal = inst.internal
            if internal is not None:
                internal.close()
                inst.internal = None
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


# --------------------------------------------------------------------------- #
# Node-wide deployment pool
#
# Independent controller processes share one node's child capacity through a
# small manager process per runtime directory.  The manager owns every service
# child; the management process itself never counts toward ``max_children``.
# Capacity is reserved for a whole group before any of its processes are
# created, reserved slots are released the moment creation is abandoned, and a
# controller that dies (even with SIGKILL mid-startup) leaves no orphaned
# child because the manager detects the closed control connection and reaps
# that controller's groups in reverse dependency order.
# --------------------------------------------------------------------------- #


class _NodeInstance:
    """One service child managed by the node manager."""
    __slots__ = ('name', 'argv', 'requires', 'state', 'child', 'port',
                 'error', 'reserved')

    def __init__(self, spec):
        self.name = spec.name
        self.argv = tuple(spec.argv)
        self.requires = tuple(spec.requires)
        # starting -> ready | failed -> reaping -> (removed)
        self.state = 'starting'
        self.child = None
        self.port = None
        self.error = None
        # The capacity slot backing this not-yet-launched instance.
        self.reserved = True


class _NodeGroup:
    """A group of private foreground services owned by one controller."""
    __slots__ = ('name', 'ordered', 'specs', 'instances', 'state')

    def __init__(self, name, ordered):
        self.name = name
        self.ordered = ordered
        self.specs = {spec.name: spec for spec in ordered}
        self.instances = {}
        # starting -> ready | failed -> reaping -> (removed)
        self.state = 'starting'


class _NodeSession:
    """A connected controller's bookkeeping inside the manager."""
    __slots__ = ('conn', 'pid', 'groups', 'alive', 'lock')

    def __init__(self, conn, pid):
        self.conn = conn
        self.pid = pid
        # Group names are scoped to this controller: two controllers may use
        # the same group name at once.
        self.groups = {}
        self.alive = True
        self.lock = threading.Lock()


class _NodeManager:
    """Singleton per runtime directory; owns all node service children."""

    def __init__(self, runtime_dir, max_children):
        self.dir = os.fspath(runtime_dir)
        self.max = max_children
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.sessions = {}
        self.session_seq = 0
        self.nchildren = 0
        self.reserved = 0
        self.peak = 0
        self.shutting_down = False
        self.idle_since = None
        self.socket_path = os.path.join(self.dir, 'node-pool.sock')
        self.pid_path = os.path.join(self.dir, 'node-pool.pid')
        self.server = None
        self.janitor = None

    # ------------------------------------------------------------------ #
    # Process lifecycle
    # ------------------------------------------------------------------ #

    def serve(self):
        # A stale socket/pid can only remain from a manager that did not shut
        # down cleanly; the spawn lock guarantees no live manager owns it.
        for path in (self.socket_path, self.pid_path):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            server.bind(self.socket_path)
            os.chmod(self.socket_path, 0o600)
            server.listen(_NODE_MAX_CONTROLLERS * 2)
            # Service children must not inherit the control socket.
            flags = fcntl.fcntl(server.fileno(), fcntl.F_GETFD)
            fcntl.fcntl(server.fileno(), fcntl.F_SETFD,
                        flags | fcntl.FD_CLOEXEC)
            self.server = server
            with open(self.pid_path, 'w', encoding='ascii') as handle:
                handle.write(str(os.getpid()))
        except BaseException:
            server.close()
            raise

        # Termination signals shut the manager down cleanly: it first reaps
        # every group still under its care.
        signal.signal(signal.SIGTERM, self._on_signal)
        signal.signal(signal.SIGINT, self._on_signal)
        signal.signal(signal.SIGHUP, signal.SIG_IGN)

        self.janitor = threading.Thread(target=self._janitor_loop,
                                        name='node-pool-janitor', daemon=True)
        self.janitor.start()
        try:
            # A blocking accept() is not interrupted by closing the listening
            # socket from the janitor thread on Linux, so poll with a timeout
            # and re-check the shutdown flag.
            server.settimeout(0.5)
            while not self.shutting_down:
                try:
                    conn, _ = server.accept()
                except socket.timeout:
                    continue
                except OSError as error:
                    if error.errno in (errno.EBADF, errno.EINVAL):
                        break
                    raise
                # Each controller owns one long-lived control connection and
                # is serviced by its own thread, so a blocking start never
                # stops the manager from accepting another controller.
                thread = threading.Thread(
                    target=self._handle_connection, args=(conn,),
                    name='node-pool-conn', daemon=True)
                thread.start()
        finally:
            self._shutdown_everything()
            self._remove_runtime_files()

    def _on_signal(self, signum, frame):
        with self.lock:
            self.shutting_down = True
            if self.server is not None:
                try:
                    self.server.close()
                except OSError:
                    pass

    def _remove_runtime_files(self):
        for path in (self.socket_path, self.pid_path):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass

    # ------------------------------------------------------------------ #
    # Connection handling
    # ------------------------------------------------------------------ #

    def _handle_connection(self, conn):
        # Controller connections must be CLOEXEC so service children never
        # inherit them: an inherited socket would keep a killed controller's
        # connection open and hide the EOF that triggers orphan cleanup.
        flags = fcntl.fcntl(conn.fileno(), fcntl.F_GETFD)
        fcntl.fcntl(conn.fileno(), fcntl.F_SETFD,
                    flags | fcntl.FD_CLOEXEC)
        try:
            line = _recv_line(conn)
        except (OSError, ValueError):
            _close_conn(conn)
            return
        if line is None:
            _close_conn(conn)
            return
        try:
            hello = json.loads(line)
        except ValueError:
            _close_conn(conn)
            return
        if hello.get('op') != 'hello' or not isinstance(
                hello.get('pid'), int) or isinstance(hello.get('pid'), bool):
            _send_error(conn, ValueError('invalid handshake'))
            _close_conn(conn)
            return
        with self.lock:
            if self.shutting_down:
                _send_error(conn, RuntimeError('node manager is shutting down'))
                _close_conn(conn)
                return
            if len(self.sessions) >= _NODE_MAX_CONTROLLERS:
                _send_error(conn, ValueError(
                    'at most 16 controllers may share one node directory'))
                _close_conn(conn)
                return
            self.session_seq += 1
            session_id = self.session_seq
            session = _NodeSession(conn, hello['pid'])
            self.sessions[session_id] = session
            self.idle_since = None
        try:
            _send_response(conn, {'ok': True, 'session': session_id,
                                  'max_children': self.max})
        except OSError:
            self._drop_session(session_id)
            _close_conn(conn)
            return
        # The request loop blocks on recv and learns of a killed controller
        # via EOF; the janitor's pid liveness check is a second safety net.
        self._request_loop(session_id, session)

    def _request_loop(self, session_id, session):
        conn = session.conn
        while session.alive:
            try:
                line = _recv_line(conn)
            except (OSError, ValueError):
                break
            if line is None:
                break
            try:
                request = json.loads(line)
            except ValueError:
                try:
                    _send_error(conn, ValueError('invalid request'))
                except OSError:
                    break
                continue
            # Serialize calls made on one controller connection as required.
            with session.lock:
                if not session.alive:
                    break
                closing = self._dispatch(session_id, session, conn, request)
            if closing:
                # A shutdown request is the graceful end of this connection:
                # drop the session now so the manager can idle out even if
                # the client lingers before closing its socket.
                break
        self._drop_session(session_id)
        _close_conn(conn)

    def _dispatch(self, session_id, session, conn, request):
        op = request.get('op')
        try:
            if op == 'start':
                result = self._handle_start(session, request)
            elif op == 'close':
                result = self._handle_close(session, request)
            elif op == 'shutdown':
                self._handle_session_shutdown(session)
                result = {'ok': True}
            else:
                raise ValueError(f'unknown request {op!r}')
        except (ValueError, NodeCapacityUnavailable, StartupFailed) as error:
            if session.alive:
                _send_error(conn, error)
            return op == 'shutdown'
        except BaseException as error:  # pragma: no cover - defensive
            if session.alive:
                _send_error(conn, RuntimeError(repr(error)))
            return op == 'shutdown'
        if session.alive:
            try:
                _send_response(conn, result)
            except OSError:
                self._drop_session(session_id)
        return op == 'shutdown'

    # ------------------------------------------------------------------ #
    # start / close / shutdown
    # ------------------------------------------------------------------ #

    def _handle_start(self, session, request):
        group = request.get('group')
        if not isinstance(group, str) or not group:
            raise ValueError('group must be a non-empty string')
        services = request.get('services')
        if not isinstance(services, list) or not services:
            raise ValueError('each group needs between 1 and 16 distinct services')
        if len(services) > _MAX_SERVICES:
            raise ValueError('each group needs between 1 and 16 distinct services')
        specs = []
        for item in services:
            if not isinstance(item, dict) or not isinstance(
                    item.get('name'), str) or not isinstance(
                    item.get('argv'), list) or not isinstance(
                    item.get('requires'), list):
                raise ValueError('invalid service description')
            specs.append(Service(item['name'], tuple(item['argv']),
                                 tuple(item['requires'])))
        ordered = _topological_order(specs)
        if len(session.groups) >= _MAX_GROUPS:
            raise ValueError('a controller may manage at most 16 groups')
        with self.lock:
            if not session.alive:
                raise StartupFailed('controller connection is gone')
            if group in session.groups:
                raise ValueError(f'group {group!r} is already in use')
            size = len(ordered)
            if size > self.max:
                raise ValueError(
                    'group is larger than the node child capacity')
            if self.nchildren + self.reserved + size > self.max:
                # No waiting: the whole group must fit right now, and nothing
                # belonging to this request may be created on rejection.
                raise NodeCapacityUnavailable(
                    'node has no room for the whole group')
            gs = _NodeGroup(group, ordered)
            for spec in ordered:
                inst = _NodeInstance(spec)
                gs.instances[spec.name] = inst
                self.reserved += 1
            session.groups[group] = gs
            self.idle_since = None

        try:
            ports = self._run_group(session, gs)
        except BaseException:
            reaps = self._detach_group(session, gs)
            self._reap_instances(reaps)
            raise
        return {'ok': True, 'ports': ports}

    def _run_group(self, session, gs):
        for spec in gs.ordered:
            inst = gs.instances[spec.name]
            with self.lock:
                if not session.alive:
                    raise StartupFailed('controller vanished during startup')
                if gs.state != 'starting' or inst.state != 'starting':
                    raise StartupFailed(
                        f'{spec.name} group is being torn down')
                dependency_ports = {
                    dep: gs.instances[dep].port for dep in spec.requires}
                payload = json.dumps(dependency_ports)
            self._launch_and_ready(session, gs, spec, inst, payload)
        with self.lock:
            if not session.alive:
                raise StartupFailed('controller vanished during startup')
            gs.state = 'ready'
            return {spec.name: gs.instances[spec.name].port
                    for spec in gs.ordered}

    def _launch_and_ready(self, session, gs, spec, inst, payload):
        # Hold the manager lock across Popen and the reservation-to-child
        # handover so a controller disappearance racing process creation can
        # neither double-release the seat nor lose the new child: every state
        # transition is atomic with respect to the reaper.  Popen only forks
        # and execs a trusted program, so the critical section stays short.
        with self.lock:
            if not session.alive or gs.state != 'starting' \
                    or inst.state != 'starting' or inst.child is not None:
                raise StartupFailed(
                    f'{spec.name} group is being torn down')
            try:
                child = subprocess.Popen(
                    [*inst.argv, payload],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    start_new_session=True,
                    # Service children must never hold a control socket:
                    # otherwise a killed controller's connection would stay
                    # half-open through its own child and the manager could
                    # not see the EOF that triggers orphan cleanup.
                    close_fds=True,
                )
            except OSError as error:
                # The reserved seat is released immediately and the group's
                # failure is handled by the caller's rollback.
                inst.state = 'failed'
                inst.error = StartupFailed(
                    f'{spec.name} could not be started: {error}')
                raise inst.error
            inst.child = child
            # The reserved slot turns into the live child slot; the process
            # keeps the seat until it is reaped even if termination starts.
            inst.reserved = False
            self.reserved -= 1
            self.nchildren += 1
            if self.nchildren > self.peak:
                self.peak = self.nchildren
            self.cond.notify_all()

        deadline = time.monotonic() + _POOL_READY_TIMEOUT
        selector = selectors.DefaultSelector()
        selector.register(child.stdout, selectors.EVENT_READ)
        try:
            while True:
                with self.lock:
                    if not session.alive or gs.state != 'starting' \
                            or inst.state != 'starting':
                        raise StartupFailed(
                            f'{spec.name} group is being torn down')
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        error = StartupFailed(
                            f'{spec.name} readiness timed out')
                        inst.state = 'failed'
                        inst.error = error
                        raise error
                events = selector.select(min(_POLL_INTERVAL, max(0.0, remaining)))
                if not events:
                    continue
                try:
                    announcement = os.read(child.stdout.fileno(), 32)
                except OSError:
                    announcement = b''
                if not announcement:
                    with self.lock:
                        error = StartupFailed(
                            f'{spec.name} exited before readiness')
                        inst.state = 'failed'
                        inst.error = error
                    raise error
                try:
                    port = int(announcement)
                    if not 1 <= port <= 65535:
                        raise ValueError('port out of range')
                except ValueError:
                    with self.lock:
                        error = StartupFailed(
                            f'{spec.name} readiness announcement invalid')
                        inst.state = 'failed'
                        inst.error = error
                    raise error
                try:
                    healthy = fetch(port) == (200, b'ready')
                except OSError:
                    healthy = False
                with self.lock:
                    if not session.alive or gs.state != 'starting' \
                            or inst.state != 'starting':
                        raise StartupFailed(
                            f'{spec.name} group is being torn down')
                    if not healthy:
                        error = StartupFailed(
                            f'{spec.name} readiness check failed')
                        inst.state = 'failed'
                        inst.error = error
                        raise error
                    inst.state = 'ready'
                    inst.port = port
                    self.cond.notify_all()
                return
        finally:
            selector.close()

    def _handle_close(self, session, request):
        group = request.get('group')
        if not isinstance(group, str) or not group:
            raise ValueError('group must be a non-empty string')
        with self.lock:
            gs = session.groups.pop(group, None)
            if gs is None:
                # Unknown group: no side effects.
                return {'ok': True}
            reaps = self._detach_group_locked(session, gs)
        self._reap_instances(reaps)
        return {'ok': True}

    def _handle_session_shutdown(self, session):
        with self.lock:
            reaps = []
            for gs in list(session.groups.values()):
                reaps.extend(self._detach_group_locked(session, gs))
            session.groups.clear()
        self._reap_instances(reaps)

    # ------------------------------------------------------------------ #
    # Controller disappearance and reaping
    # ------------------------------------------------------------------ #

    def _drop_session(self, session_id):
        with self.lock:
            session = self.sessions.get(session_id)
            if session is None:
                return
            session.alive = False
            reaps = []
            for gs in list(session.groups.values()):
                reaps.extend(self._detach_group_locked(session, gs))
            session.groups.clear()
            del self.sessions[session_id]
        self._reap_instances(reaps)

    def _detach_group(self, session, gs):
        with self.lock:
            if gs.name not in session.groups:
                return []
            session.groups.pop(gs.name, None)
            return self._detach_group_locked(session, gs)

    def _detach_group_locked(self, session, gs):
        if gs.state == 'reaping':
            return []
        gs.state = 'reaping'
        reaps = []
        # Reverse dependency order: dependants leave before their backends.
        for spec in reversed(gs.ordered):
            inst = gs.instances.pop(spec.name, None)
            if inst is None or inst.state == 'reaping':
                continue
            if inst.reserved:
                # This instance will never create a process: its seat is free
                # for another group immediately, without waiting for siblings.
                inst.reserved = False
                self.reserved -= 1
            inst.state = 'reaping'
            reaps.append(inst)
        self.cond.notify_all()
        return reaps

    def _reap_instances(self, instances):
        """SIGTERM each child (reverse order set by caller), wait 5s, kill."""
        if not instances:
            return
        for inst in instances:
            child = inst.child
            if child is None:
                continue
            if child.poll() is None:
                try:
                    child.terminate()
                except ProcessLookupError:
                    pass
                try:
                    child.wait(timeout=_NODE_TERM_TIMEOUT)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            else:
                child.wait()
            try:
                child.stdout.close()
            except OSError:
                pass
        with self.lock:
            for inst in instances:
                if inst.child is not None:
                    self.nchildren -= 1
            self.cond.notify_all()

    def _janitor_loop(self):
        while True:
            reaps = []
            with self.lock:
                if self.shutting_down:
                    return
                # Belt and braces: the control socket's EOF is the primary
                # liveness signal; this pid check also covers environments
                # where a half-closed socket takes longer to notice.
                for session_id, session in list(self.sessions.items()):
                    if session.alive and not _pid_alive(session.pid):
                        session.alive = False
                        for gs in list(session.groups.values()):
                            reaps.extend(
                                self._detach_group_locked(session, gs))
                        session.groups.clear()
                        del self.sessions[session_id]
                if self.sessions:
                    # Busy: any idle countdown restarts once all controllers
                    # leave again.
                    self.idle_since = None
                elif self.nchildren == 0 and self.reserved == 0:
                    if self.idle_since is None:
                        self.idle_since = time.monotonic()
                    elif time.monotonic() - self.idle_since \
                            >= _NODE_MANAGER_IDLE_SECONDS:
                        self.shutting_down = True
                        try:
                            if self.server is not None:
                                self.server.close()
                        except OSError:
                            pass
                # Bounded wait so a dead controller is detected by pid even
                # if no other activity wakes the condition.
                self.cond.wait(0.25)
            if reaps:
                self._reap_instances(reaps)

    def _shutdown_everything(self):
        with self.lock:
            reaps = []
            for session in list(self.sessions.values()):
                session.alive = False
                for gs in list(session.groups.values()):
                    reaps.extend(
                        self._detach_group_locked(session, gs))
                session.groups.clear()
            self.sessions.clear()
        self._reap_instances(reaps)
        with self.lock:
            while self.nchildren or self.reserved:
                self.cond.wait(_POLL_INTERVAL)


def _pid_alive(pid):
    # A SIGKILLed peer whose parent has not reaped it stays a zombie:
    # kill(pid, 0) still succeeds, so consult the real run state.
    try:
        with open(f'/proc/{pid}/stat', 'rb') as handle:
            data = handle.read()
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
    # pid (comm) state ...  -- the comm field may contain spaces/parens.
    state = data[data.rfind(b')') + 2:data.rfind(b')') + 3]
    return state != b'Z'


# Per-socket framed readers, keyed by file descriptor.  Entries are removed in
# _close_conn before an fd can be reused.
_NODE_RECV_BUFFERS = {}


def _recv_line(conn):
    """Read one newline-terminated UTF-8 frame from a stream socket.

    Returns ``None`` on a clean EOF before any data.  A partial frame at EOF
    is an error.  The socket is always used serially per connection, so a
    buffered file object can safely hold any bytes beyond the newline.
    """
    key = conn.fileno()
    buffer = _NODE_RECV_BUFFERS.get(key)
    if buffer is None:
        buffer = conn.makefile('rb')
        _NODE_RECV_BUFFERS[key] = buffer
    line = buffer.readline()
    if line == b'':
        return None
    if not line.endswith(b'\n'):
        raise ValueError('connection closed mid-message')
    return line[:-1].decode('utf-8')


def _send_all(conn, payload):
    conn.sendall(payload)


def _send_response(conn, payload):
    _send_all(conn, (json.dumps(payload) + '\n').encode('utf-8'))


def _send_error(conn, error):
    payload = {'ok': False, 'error': type(error).__name__,
               'message': str(error)}
    try:
        _send_all(conn, (json.dumps(payload) + '\n').encode('utf-8'))
    except OSError:
        pass


def _close_conn(conn):
    try:
        key = conn.fileno()
    except OSError:
        key = None
    if key is not None:
        buffer = _NODE_RECV_BUFFERS.pop(key, None)
        if buffer is not None:
            try:
                buffer.close()
            except OSError:
                pass
    try:
        conn.close()
    except OSError:
        pass


def _node_manager_main(runtime_dir, max_children):
    manager = _NodeManager(runtime_dir, max_children)
    manager.serve()
    return 0


class NodeDeploymentPool:
    """One controller's handle to the node-wide shared child capacity.

    Several ``NodeDeploymentPool`` instances created by independent controller
    processes with the same ``runtime_dir`` share one node manager and one
    ``max_children`` budget.  The manager process is not counted as a child.
    Calls within one controller are serial; different controllers may call
    concurrently.
    """

    def __init__(self, runtime_dir, max_children):
        if isinstance(max_children, bool) or not isinstance(max_children, int) \
                or not 1 <= max_children <= _MAX_CHILDREN_CAP:
            raise ValueError('max_children must be an integer between 1 and 32')
        if not isinstance(runtime_dir, (str, os.PathLike)) or not os.fspath(
                runtime_dir):
            raise ValueError('runtime_dir must be a non-empty local path')
        runtime_dir = os.path.abspath(os.fspath(runtime_dir))
        if not os.path.isdir(runtime_dir):
            raise ValueError('runtime_dir must be an existing directory')
        self._dir = runtime_dir
        self._max = max_children
        self._groups = set()
        self._closed = False
        self._conn = None
        self._session = None
        self._ensure_manager()
        self._connect()
        atexit.register(self._atexit_shutdown)

    # ------------------------------------------------------------------ #
    # Manager bootstrap and connection management
    # ------------------------------------------------------------------ #

    def _lock_path(self):
        return os.path.join(self._dir, 'node-pool.bootstrap.lock')

    def _socket_path(self):
        return os.path.join(self._dir, 'node-pool.sock')

    def _pid_path(self):
        return os.path.join(self._dir, 'node-pool.pid')

    def _ensure_manager(self):
        lock_handle = open(self._lock_path(), 'a+')
        try:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
            if self._manager_live():
                self._check_capacity_matches()
                return
            # A stale socket/pid from an unclean exit is replaced by the
            # freshly spawned manager.  It is a deliberately detached daemon:
            # it serves until every controller leaves, then exits on its own.
            # The module-level filter below silences the "still running"
            # ResourceWarning that the unreferenced child raises at shutdown.
            argv = [sys.executable, '-B', '-I', os.path.abspath(__file__),
                    '--node-pool-manager', self._dir, str(self._max)]
            subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
                close_fds=True,
            )
            deadline = time.monotonic() + _NODE_MANAGER_READY_TIMEOUT
            while time.monotonic() < deadline:
                if os.path.exists(self._socket_path()):
                    try:
                        probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                        probe.settimeout(1.0)
                        probe.connect(self._socket_path())
                        probe.close()
                        break
                    except OSError:
                        time.sleep(0.02)
                time.sleep(0.02)
            else:
                raise RuntimeError('node manager did not start')
        finally:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
            lock_handle.close()

    def _read_manager_pid(self):
        try:
            with open(self._pid_path(), encoding='ascii') as handle:
                return int(handle.read().strip())
        except (OSError, ValueError):
            return None

    def _manager_live(self):
        pid = self._read_manager_pid()
        return pid is not None and _pid_alive(pid)

    def _check_capacity_matches(self):
        # Ask the running manager for its configured capacity by performing a
        # throwaway handshake; mismatched constructors are rejected.
        conn = self._open_connection()
        try:
            _send_response(conn, {'op': 'hello', 'pid': os.getpid()})
            reply = json.loads(_recv_line(conn))
        finally:
            _close_conn(conn)
        if not reply.get('ok'):
            raise ValueError(reply.get('message', 'manager rejected handshake'))
        if reply.get('max_children') != self._max:
            raise ValueError(
                'max_children differs from the existing node manager for this '
                f'directory ({reply.get("max_children")} != {self._max})')

    def _open_connection(self):
        conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        conn.connect(self._socket_path())
        flags = fcntl.fcntl(conn.fileno(), fcntl.F_GETFD)
        fcntl.fcntl(conn.fileno(), fcntl.F_SETFD,
                    flags | fcntl.FD_CLOEXEC)
        return conn

    def _connect(self):
        last_error = None
        for _ in range(50):
            try:
                conn = self._open_connection()
            except OSError as error:
                # The manager may have idled out between discovery and
                # connection; re-bootstrap it and try again.
                last_error = error
                try:
                    self._ensure_manager()
                except OSError:
                    pass
                time.sleep(0.05)
                continue
            try:
                _send_response(conn, {'op': 'hello', 'pid': os.getpid()})
                reply = json.loads(_recv_line(conn))
            except (OSError, ValueError) as error:
                _close_conn(conn)
                last_error = error
                time.sleep(0.05)
                continue
            if not reply.get('ok'):
                _close_conn(conn)
                raise ValueError(
                    reply.get('message', 'manager rejected handshake'))
            if reply.get('max_children') != self._max:
                _close_conn(conn)
                raise ValueError(
                    'max_children differs from the existing node manager '
                    f'for this directory ({reply.get("max_children")} '
                    f'!= {self._max})')
            self._conn = conn
            self._session = reply['session']
            return
        raise RuntimeError(
            f'could not connect to node manager: {last_error!r}')

    def _request(self, payload):
        if self._closed:
            raise RuntimeError('this node pool handle is shut down')
        _send_response(self._conn, payload)
        line = _recv_line(self._conn)
        if line is None:
            raise RuntimeError('node manager connection closed')
        reply = json.loads(line)
        if reply.get('ok'):
            return reply
        kind = reply.get('error')
        message = reply.get('message', '')
        if kind == 'ValueError':
            raise ValueError(message)
        if kind == 'NodeCapacityUnavailable':
            raise NodeCapacityUnavailable(message)
        if kind in ('StartupFailed', 'StartupCancelled'):
            raise StartupFailed(message)
        raise RuntimeError(message)

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #

    def start(self, group, services):
        if self._closed:
            raise RuntimeError('this node pool handle is shut down')
        if not isinstance(group, str) or not group:
            raise ValueError('group must be a non-empty string')
        services = tuple(services)
        if not 1 <= len(services) <= _MAX_SERVICES:
            raise ValueError(
                'each group needs between 1 and 16 distinct services')
        ordered = _topological_order(services)
        payload = {
            'op': 'start',
            'group': group,
            'services': [
                {'name': spec.name, 'argv': list(spec.argv),
                 'requires': list(spec.requires)}
                for spec in ordered],
        }
        reply = self._request(payload)
        self._groups.add(group)
        return dict(reply['ports'])

    def close(self, group):
        if self._closed:
            return
        if group not in self._groups:
            # Still inform the manager in case its bookkeeping differs; an
            # unknown group there is a documented no-op.
            try:
                self._request({'op': 'close', 'group': group})
            except (OSError, RuntimeError):
                pass
            return
        self._request({'op': 'close', 'group': group})
        self._groups.discard(group)

    def shutdown(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._request({'op': 'shutdown'})
        except (OSError, RuntimeError):
            pass
        self._groups.clear()
        _close_conn(self._conn)
        self._conn = None

    def _atexit_shutdown(self):
        try:
            self.shutdown()
        except Exception:  # pragma: no cover - best effort at interpreter exit
            pass


if __name__ == '__main__' and len(sys.argv) >= 4 \
        and sys.argv[1] == '--node-pool-manager':
    raise SystemExit(
        _node_manager_main(runtime_dir=sys.argv[2],
                           max_children=int(sys.argv[3])))
