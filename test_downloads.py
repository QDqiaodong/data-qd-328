"""Acceptance tests for coalesced, rate-limited object downloads."""
import hashlib
import os
import socket
import sys
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory

import fixture
from fixture import object_etag, object_payload, OBJECT_SIZE, PAUSE_PREFIX
from startup import (
    DeploymentPool,
    Service,
    fetch,
)

PY = sys.executable
FIXTURE = Path(fixture.__file__)


def make_download_service(tmp, *, name='store', pause_gate=None,
                          counter=None, version_file=None):
    argv = [PY, '-B', str(FIXTURE), '--download']
    if pause_gate is not None:
        argv += ['--pause-gate', str(pause_gate)]
    if counter is not None:
        argv += ['--counter', str(counter)]
    if version_file is not None:
        argv += ['--version-file', str(version_file)]
    argv += [name, str(tmp / f'{name}.marker'), '{}']
    return Service(name, tuple(argv))


def wait_until(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError('condition was not reached in time')


def raw_get(port, path, headers=None):
    """Open a raw socket GET so reads can be paced independently of the pump."""
    request = [f'GET {path} HTTP/1.0']
    for key, value in (headers or {}).items():
        request.append(f'{key}: {value}')
    request.append('')
    request.append('')
    sock = socket.create_connection(('127.0.0.1', port), timeout=15)
    sock.sendall('\r\n'.join(request).encode('ascii'))
    return sock


def read_headers(sock):
    data = b''
    while b'\r\n\r\n' not in data:
        chunk = sock.recv(4096)
        if not chunk:
            raise AssertionError('connection closed before headers')
        data += chunk
    head, _, rest = data.partition(b'\r\n\r\n')
    lines = head.decode('iso-8859-1').split('\r\n')
    status = int(lines[0].split()[1])
    headers = {}
    for line in lines[1:]:
        key, _, value = line.partition(':')
        headers[key.strip().lower()] = value.strip()
    return status, headers, rest


def http_get(port, path, headers=None, timeout=30):
    client = HTTPConnection('127.0.0.1', port, timeout=timeout)
    client.request('GET', path, headers=headers or {})
    response = client.getresponse()
    body = response.read()
    result = response.status, dict(response.getheaders()), body
    client.close()
    return result


class DownloadAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.pool = DeploymentPool(8, repairable=True, downloads=True)

    def tearDown(self):
        self._tmp.cleanup()

    def start_store(self, **kwargs):
        service = make_download_service(self.tmp, **kwargs)
        return self.pool.start('g', (service,))['store']

    def test_slow_and_fast_readers_share_one_upstream_get(self):
        gate = self.tmp / 'pause'
        gate.write_text('hold')
        counter = self.tmp / 'counter'
        entry = self.start_store(pause_gate=gate, counter=counter)

        start = threading.Event()

        def open_reader():
            start.wait(5)
            return raw_get(entry, '/download/release.tar')

        slow_sock_holder = {}
        fast_sock_holder = {}

        def slow_thread():
            slow_sock_holder['sock'] = open_reader()

        def fast_thread():
            fast_sock_holder['sock'] = open_reader()

        t_slow = threading.Thread(target=slow_thread)
        t_fast = threading.Thread(target=fast_thread)
        t_slow.start()
        t_fast.start()
        start.set()
        t_slow.join(5)
        t_fast.join(5)
        slow_sock = slow_sock_holder['sock']
        fast_sock = fast_sock_holder['sock']

        try:
            slow_status, slow_headers, slow_seed = read_headers(slow_sock)
            fast_status, fast_headers, fast_seed = read_headers(fast_sock)
            self.assertEqual(slow_status, 200)
            self.assertEqual(fast_status, 200)
            self.assertEqual(slow_headers['etag'], object_etag('1'))
            self.assertEqual(int(slow_headers['content-length']), OBJECT_SIZE)

            # Both readers receive the source-held prefix while it is paused.
            def drain(sock, seed, amount):
                data = bytearray(seed)
                while len(data) < amount:
                    chunk = sock.recv(min(65536, amount - len(data)))
                    if not chunk:
                        raise AssertionError('source closed at the prefix')
                    data.extend(chunk)
                return bytes(data)

            slow_prefix = drain(slow_sock, slow_seed, PAUSE_PREFIX)
            fast_prefix = drain(fast_sock, fast_seed, PAUSE_PREFIX)
            self.assertEqual(slow_prefix, object_payload('1')[:PAUSE_PREFIX])
            self.assertEqual(fast_prefix, slow_prefix)

            # slow stops reading; the source is released and fast must finish
            # without waiting on the blocked reader.
            gate.unlink()
            fast = bytearray(fast_prefix)
            fast_sock.settimeout(15)
            finished = threading.Event()

            def finish_fast():
                while len(fast) < OBJECT_SIZE:
                    chunk = fast_sock.recv(65536)
                    if not chunk:
                        break
                    fast.extend(chunk)
                finished.set()

            t = threading.Thread(target=finish_fast, daemon=True)
            t.start()
            finished.wait(15)
            self.assertTrue(finished.is_set())
            self.assertEqual(len(fast), OBJECT_SIZE)
            self.assertEqual(
                hashlib.sha256(fast).hexdigest(),
                hashlib.sha256(object_payload('1')).hexdigest())

            # Now slow resumes and independently checks the full object.
            slow = bytearray(slow_prefix)
            slow_sock.settimeout(15)
            while len(slow) < OBJECT_SIZE:
                chunk = slow_sock.recv(65536)
                if not chunk:
                    break
                slow.extend(chunk)
            self.assertEqual(len(slow), OBJECT_SIZE)
            self.assertEqual(
                hashlib.sha256(slow).hexdigest(),
                hashlib.sha256(object_payload('1')).hexdigest())
            self.assertEqual(bytes(fast), bytes(slow))
        finally:
            slow_sock.close()
            fast_sock.close()

        # Exactly one complete upstream GET despite two downstream clients.
        wait_until(lambda: self.pool.download_stats()['active_transfers'] == 0)
        self.assertEqual(counter.read_text('ascii').strip(), '1')
        stats = self.pool.download_stats()
        self.assertEqual(stats['active_transfers'], 0)
        self.assertLessEqual(stats['peak_body_bytes'], 256 * 1024)
        self.assertGreater(stats['peak_body_bytes'], 0)
        self.assertGreaterEqual(stats['peak_spool_bytes'], OBJECT_SIZE)
        self.pool.close('g')

    def test_source_exit_then_repair_pins_old_connections_to_old_version(self):
        gate = self.tmp / 'pause'
        gate.write_text('hold')
        counter = self.tmp / 'counter'
        version_file = self.tmp / 'version'
        version_file.write_text('1')
        entry = self.start_store(pause_gate=gate, counter=counter,
                                 version_file=version_file)

        with self.pool._cond:
            inst = self.pool._groups['g'].private['store']
        old_pid = inst.child.pid

        # An in-flight reader reaches the old-version prefix, then the source
        # process exits before the body is complete.
        sock = raw_get(entry, '/download/release.tar')
        try:
            status, headers, seed = read_headers(sock)
            self.assertEqual(status, 200)
            old_etag = headers['etag']
            self.assertEqual(old_etag, object_etag('1'))
            prefix = bytearray(seed)
            while len(prefix) < PAUSE_PREFIX:
                chunk = sock.recv(65536)
                self.assertTrue(chunk)
                prefix.extend(chunk)
            self.assertEqual(bytes(prefix),
                             object_payload('1')[:PAUSE_PREFIX])

            import os
            import signal
            os.kill(old_pid, signal.SIGKILL)
            inst.child.wait()
            gate.unlink()

            # Even though bytes were captured, new requests answer 503.
            wait_until(lambda: fetch(entry, '/download/release.tar')[0] == 503)
            self.assertEqual(fetch(entry, '/ready')[0], 503)

            # Repair restores service with byte-different new content.
            version_file.write_text('2')
            self.assertIsNone(self.pool.repair('g', 'store'))
            new_etag = object_etag('2')
            self.assertNotEqual(new_etag, old_etag)

            # A cached request carrying the old tag is rejected without bytes.
            status, _, body = http_get(entry, '/download/release.tar',
                                       {'If-Match': old_etag})
            self.assertEqual(status, 412)
            self.assertEqual(body, b'precondition failed')

            # The new tag reads the complete new object through the same port.
            status, new_headers, new_body = http_get(
                entry, '/download/release.tar', {'If-Match': new_etag})
            self.assertEqual(status, 200)
            self.assertEqual(new_headers['ETag'], new_etag)
            self.assertEqual(len(new_body), OBJECT_SIZE)
            self.assertEqual(
                hashlib.sha256(new_body).digest(),
                hashlib.sha256(object_payload('2')).digest())

            # The old connection never received any new-version bytes: it only
            # holds the old prefix and ends rather than switching versions.
            sock.settimeout(5)
            tail = b''
            try:
                while True:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    tail += chunk
            except (socket.timeout, OSError):
                pass
            received = bytes(prefix) + tail
            new_payload = object_payload('2')
            self.assertFalse(new_payload.startswith(received[:PAUSE_PREFIX]))
            self.assertEqual(received[:PAUSE_PREFIX],
                             object_payload('1')[:PAUSE_PREFIX])
            self.assertFalse(new_payload[:len(received)] == received)
        finally:
            sock.close()

        # A plain readiness request works normally on the repaired entry.
        self.assertEqual(fetch(entry, '/ready'), (200, b'ready'))
        stats = self.pool.download_stats()
        self.assertEqual(stats['active_transfers'], 0)
        self.pool.close('g')

    def test_batch_and_pool_limits_return_429(self):
        gate = self.tmp / 'pause'
        gate.write_text('hold')
        entry = self.start_store(pause_gate=gate)
        sockets = []
        try:
            # One batch accepts at most eight downstream connections.  Wait
            # until every earlier connection is actually admitted (HEAD done
            # and registered as a reader) before probing the limit, so the
            # ninth request cannot sneak in as reader number six.
            for i in range(8):
                sockets.append(raw_get(entry, '/download/limit.bin'))
            wait_until(lambda: self._readers('/download/limit.bin') == 8)
            status, _, body = http_get(entry, '/download/limit.bin')
            self.assertEqual(status, 429)
            self.assertTrue(body)

            # Four distinct keys fill the pool-wide batch budget; each opener
            # stays parked behind the gate, so no batch can finish and vanish.
            extra_paths = ['/download/obj-2.bin', '/download/obj-3.bin',
                           '/download/obj-4.bin']
            for path in extra_paths:
                sockets.append(raw_get(entry, path))
            wait_until(lambda: self.pool.download_stats()
                       ['active_transfers'] == 4)
            wait_until(lambda: all(
                len(batch.readers) >= 1
                for batch in self.pool._download_manager._batches.values()))
            status, _, _ = http_get(entry, '/download/another.bin')
            self.assertEqual(status, 429)

            stats = self.pool.download_stats()
            self.assertEqual(stats['active_transfers'], 4)
            self.assertLessEqual(stats['peak_body_bytes'], 256 * 1024)
        finally:
            for held in sockets:
                held.close()
            gate.unlink()
        wait_until(lambda: self.pool.download_stats()
                   ['active_transfers'] == 0)
        stats = self.pool.download_stats()
        self.assertEqual(stats['active_transfers'], 0)
        self.pool.close('g')

    def _readers(self, path):
        with self.pool._cond:
            return sum(len(batch.readers)
                       for (inst, key_path, etag), batch
                       in self.pool._download_manager._batches.items()
                       if key_path == path)

    def test_full_path_and_query_distinguish_batches(self):
        entry = self.start_store()
        status_a, _, body_a = http_get(entry, '/download/a?x=1')
        status_b, _, body_b = http_get(entry, '/download/a?x=2')
        status_c, _, body_c = http_get(entry, '/download/b?x=1')
        self.assertEqual((status_a, status_b, status_c), (200, 200, 200))
        self.assertEqual(len(body_a), OBJECT_SIZE)
        self.assertEqual(body_a, body_b)
        # Different path, same object store: still independently served.
        self.assertEqual(len(body_c), OBJECT_SIZE)
        self.pool.close('g')

    def test_if_match_rules_and_protocol_guards(self):
        entry = self.start_store()
        etag = object_etag('1')
        status, _, body = http_get(entry, '/download/x',
                                   {'If-Match': etag})
        self.assertEqual(status, 200)
        self.assertEqual(len(body), OBJECT_SIZE)

        status, _, body = http_get(entry, '/download/x',
                                   {'If-Match': '"other"'})
        self.assertEqual(status, 412)
        self.assertEqual(body, b'precondition failed')

        # More than one tag is not a supported precondition.
        status, _, _ = http_get(entry, '/download/x',
                                {'If-Match': f'{etag}, {etag}'})
        self.assertEqual(status, 400)

        # Weak tags are not the strong tag the protocol requires.
        status, _, _ = http_get(entry, '/download/x',
                                {'If-Match': 'W/' + etag})
        self.assertEqual(status, 400)
        self.pool.close('g')

    def test_batch_resources_are_released_with_the_last_reader(self):
        entry = self.start_store()
        manager = self.pool._download_manager
        spool_root = manager._spool_root

        status, _, body = http_get(entry, '/download/cleanup.bin')
        self.assertEqual(status, 200)
        self.assertEqual(len(body), OBJECT_SIZE)
        wait_until(lambda: self.pool.download_stats()
                   ['active_transfers'] == 0)

        # The last reader leaves: no batch, no held spool bytes, no temp file
        # and no lingering pump thread may remain behind.
        self.assertEqual(manager._batches, {})
        self.assertEqual(manager._spool_bytes, 0)
        self.assertEqual(list(Path(spool_root).glob('*')), [])
        pump_threads = [thread for thread in threading.enumerate()
                        if thread.name == 'download-pump' and thread.is_alive()]
        self.assertEqual(pump_threads, [])
        stats = self.pool.download_stats()
        self.assertEqual(stats['active_transfers'], 0)
        self.assertEqual(stats['peak_spool_bytes'], OBJECT_SIZE)
        self.pool.close('g')

    def test_non_download_paths_keep_whole_body_behavior(self):
        entry = self.start_store()
        status, headers, body = http_get(entry, '/identity')
        self.assertEqual(status, 200)
        self.assertEqual(body, b'store')
        status, _, body = http_get(entry, '/ready')
        self.assertEqual(status, 200)
        self.assertEqual(body, b'ready')
        self.pool.close('g')

    def test_failed_capture_is_finished_by_validated_range_reread(self):
        # The shared upstream capture breaks mid-object; the reader must keep
        # its response alive and complete it with one validated 206 Range GET.
        os.environ['_POOL_TEST_BREAK_AFTER'] = str(512 * 1024)
        try:
            gate = self.tmp / 'pause'
            gate.write_text('hold')
            counter = self.tmp / 'counter'
            entry = self.start_store(pause_gate=gate, counter=counter)
            sock = raw_get(entry, '/download/release.tar')
            try:
                status, headers, seed = read_headers(sock)
                self.assertEqual(status, 200)
                self.assertEqual(headers['etag'], object_etag('1'))
                # Hold the downstream at the source-paused prefix while the
                # shared capture is broken underneath it.
                data = bytearray(seed)
                while len(data) < PAUSE_PREFIX:
                    chunk = sock.recv(65536)
                    self.assertTrue(chunk)
                    data.extend(chunk)
                gate.unlink()
                sock.settimeout(15)
                while len(data) < OBJECT_SIZE:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    data.extend(chunk)
                self.assertEqual(len(data), OBJECT_SIZE)
                self.assertEqual(
                    hashlib.sha256(data).digest(),
                    hashlib.sha256(object_payload('1')).digest())
            finally:
                sock.close()
            wait_until(lambda: self.pool.download_stats()
                       ['active_transfers'] == 0)
            # One full GET (the broken capture) plus the 206 re-read, which
            # must not be counted as another complete origin GET.
            self.assertEqual(counter.read_text('ascii').strip(), '1')
            self.pool.close('g')
        finally:
            os.environ.pop('_POOL_TEST_BREAK_AFTER', None)


class DownloadModeValidationTests(unittest.TestCase):
    def test_downloads_requires_repair_mode(self):
        with self.assertRaisesRegex(ValueError, 'repairable'):
            DeploymentPool(4, downloads=True)
        pool = DeploymentPool(4, repairable=True)
        with self.assertRaisesRegex(ValueError, 'download mode'):
            pool.download_stats()


if __name__ == '__main__':
    unittest.main()
