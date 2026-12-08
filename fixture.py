import hashlib
import json
import signal
import sys
import threading
import time
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from startup import fetch


def _wait_gate(path):
    gate = Path(path)
    while not gate.exists():
        time.sleep(0.02)


def _wait_while(path):
    gate = Path(path)
    while gate.exists():
        time.sleep(0.02)


def _traffic_fetch(port, path, token, timeout=30.0):
    """One trusted inner GET, forwarding the pool call credential."""
    client = HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        headers = {}
        if token:
            headers['X-Pool-Call'] = token
        client.request('GET', path, headers=headers)
        with client.getresponse() as response:
            return response.status, response.read()
    finally:
        client.close()


def _record_text(path, text):
    if path is None:
        return
    try:
        Path(path).write_text(text or '', encoding='ascii')
    except OSError:
        pass


def _count_hit(counter_file):
    if counter_file is None:
        return None
    with _COUNTER_LOCK:
        target = Path(counter_file)
        current = 0
        if target.exists():
            try:
                current = int(target.read_text('ascii') or 0)
            except ValueError:
                current = 0
        current += 1
        target.write_text(str(current), encoding='ascii')
        return current


def _concurrency_enter(path):
    if path is None:
        return
    with _COUNTER_LOCK:
        target = Path(path)
        try:
            state = json.loads(target.read_text('utf-8') or '{}')
        except (OSError, ValueError):
            state = {}
        active = int(state.get('active', 0)) + 1
        peak = max(int(state.get('peak', 0)), active)
        target.write_text(json.dumps({'active': active, 'peak': peak}),
                          encoding='utf-8')


def _concurrency_exit(path):
    if path is None:
        return
    with _COUNTER_LOCK:
        target = Path(path)
        try:
            state = json.loads(target.read_text('utf-8') or '{}')
        except (OSError, ValueError):
            state = {}
        active = max(0, int(state.get('active', 0)) - 1)
        target.write_text(
            json.dumps({'active': active,
                        'peak': int(state.get('peak', 0))}),
            encoding='utf-8')


# Shared parameters of the downloadable test object.  The published size is
# always OBJECT_SIZE bytes; the prefix is held back behind a gate on every
# full GET so two readers can be parked at the same byte boundary.
OBJECT_SIZE = 8 * 1024 * 1024
PAUSE_PREFIX = 1024 * 1024
_CHUNK = 64 * 1024
_COUNTER_LOCK = threading.Lock()


def object_payload(version):
    """Deterministic, version-specific object bytes."""
    seed = hashlib.sha256(f'object-v{version}'.encode('ascii')).digest()
    blocks = []
    while sum(map(len, blocks)) < OBJECT_SIZE:
        seed = hashlib.sha256(seed).digest()
        blocks.append(seed * 2048)  # 64 KiB per block
    return b''.join(blocks)[:OBJECT_SIZE]


def object_etag(version):
    return '"' + hashlib.sha256(object_payload(version)).hexdigest() + '"'


def _read_version(version_file, default='1'):
    if version_file is not None:
        try:
            return Path(version_file).read_text(encoding='ascii').strip() or default
        except OSError:
            pass
    return default


def _download_handler(payload, etag, pause_gate, counter_file):
    size = len(payload)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.0'

        def _if_match_ok(self):
            requested = self.headers.get('If-Match')
            if requested is None:
                return True
            if requested != etag:
                self.send_response(412)
                self.send_header('Content-Length', '0')
                self.end_headers()
                return False
            return True

        def do_HEAD(self):
            if not self._if_match_ok():
                return
            self.send_response(200)
            self.send_header('ETag', etag)
            self.send_header('Content-Length', str(size))
            self.end_headers()

        def do_GET(self):
            if self.path == '/ready':
                body = b'ready'
                self.send_response(200)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path == '/identity':
                body = b'store'
                self.send_response(200)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if not self._if_match_ok():
                return
            range_header = self.headers.get('Range')
            if range_header is not None:
                start, end = _parse_range(range_header, size)
                if start is None:
                    self.send_response(416)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
                self.send_response(206)
                self.send_header('ETag', etag)
                self.send_header('Content-Length', str(end - start + 1))
                self.send_header(
                    'Content-Range', f'bytes {start}-{end}/{size}')
                self.end_headers()
                self._stream(payload[start:end + 1], pause=False)
                return
            # One full GET per served version.  Range re-reads never count.
            if counter_file is not None:
                with _COUNTER_LOCK:
                    target = Path(counter_file)
                    target.write_text(
                        str(int(target.read_text('ascii') or 0) + 1),
                        encoding='ascii')
            self.send_response(200)
            self.send_header('ETag', etag)
            self.send_header('Content-Length', str(size))
            self.end_headers()
            self._stream(payload, pause=True)

        def _stream(self, data, pause):
            sent = 0
            paused = False
            view = memoryview(data)
            while sent < len(view):
                if pause and pause_gate is not None and not paused \
                        and sent >= PAUSE_PREFIX:
                    _wait_while(pause_gate)
                    paused = True
                chunk = view[sent:sent + _CHUNK]
                try:
                    self.wfile.write(chunk)
                except OSError:
                    return
                sent += len(chunk)

        def log_message(self, *_):
            pass

    return Handler


def _parse_range(header, size):
    if not header.startswith('bytes='):
        return None, None
    spec = header[len('bytes='):].strip()
    if ',' in spec:
        return None, None
    start_text, _, end_text = spec.partition('-')
    try:
        start = int(start_text)
        end = int(end_text) if end_text else size - 1
    except ValueError:
        return None, None
    if start < 0 or end < start or end >= size:
        return None, None
    return start, end


def run(name, dependencies, marker=None, start_gate=None, announce_gate=None,
        block_while=None, fail_once=None, fixed_port=0, download=False,
        pause_gate=None, version_file=None, counter_file=None,
        hold_gate=None, value=None, traffic=False, traffic_gate=None,
        park_gate=None, token_file=None, traffic_counter=None,
        result_file=None, deps_file=None, fanout_json=None,
        traffic_path='/traffic', concurrency_file=None, term_gate=None):
    # When a term gate is configured the service acknowledges SIGTERM but
    # stays parked at the exit door until the gate file appears, so tests can
    # observe a process that has received the termination signal without
    # releasing its capacity seat yet.
    if term_gate is not None:
        term_marker = Path(
            str(Path(term_gate).with_name(Path(term_gate).name + '.term')))

        def _term_handler(signum, frame):
            # Record that the termination signal arrived while the service is
            # still parked at its exit door.
            _record_text(str(term_marker), 'term')
            _wait_gate(term_gate)
            raise SystemExit(0)

        signal.signal(signal.SIGTERM, _term_handler)
    if deps_file is not None:
        _record_text(deps_file, json.dumps(dependencies, sort_keys=True))
    for port in dependencies.values():
        if fetch(port) != (200, b'ready'):
            return 8
    if name == 'broken':
        if marker is not None:
            Path(marker).write_text('broken', encoding='ascii')
        # Pause right before the failing exit, after all dependency traffic.
        if start_gate is not None:
            _wait_gate(start_gate)
        return 7
    for port in dependencies.values():
        if fetch(port) != (200, b'ready'):
            return 8

    if download:
        version = _read_version(version_file)
        payload = object_payload(version)
        etag = object_etag(version)
        if counter_file is not None and not Path(counter_file).exists():
            Path(counter_file).write_text('0', encoding='ascii')
        handler = _download_handler(payload, etag, pause_gate, counter_file)
        if marker is not None:
            Path(marker).write_text(version, encoding='ascii')
        if announce_gate is not None:
            _wait_gate(announce_gate)
        with ThreadingHTTPServer(('127.0.0.1', fixed_port), handler) as server:
            print(server.server_port, flush=True)
            server.serve_forever()
        return 0

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = self.path.split('?', 1)[0]
            if path == '/traffic':
                self._traffic_orchestrate()
                return
            if path == '/traffic-leaf':
                self._traffic_leaf()
                return
            if self.path.startswith('/chain'):
                # Walk the real dependency entries transitively and report
                # what is reachable.  Lets an acceptance test prove traffic
                # round-trips through newly bound processes rather than a
                # squatter of an old real port.
                names = [name]

                def walk(ports):
                    for port in ports.values():
                        try:
                            status, body = fetch(port, '/chain')
                        except (OSError, ValueError):
                            names.append('?')
                            continue
                        if status != 200:
                            names.append('?')
                            continue
                        head, _, rest = body.decode('ascii').partition(':')
                        names.append(head)
                        if rest:
                            names.extend(rest.split(','))

                walk(dependencies)
                body = ','.join(names).encode('ascii')
            elif self.path == '/ready':
                body = b'ready'
            elif self.path == '/value':
                body = (value or name).encode('ascii')
            elif self.path == '/hold':
                # Park inside the front service until an external gate opens,
                # then walk the dependency chain using the ports this process
                # received at startup, so the request stays pinned to one
                # configuration generation across a rollout cutover.
                if hold_gate is not None:
                    _wait_gate(hold_gate)
                parts = [value or name]
                for dep_name, port in dependencies.items():
                    status, dep_body = fetch(port, '/value')
                    parts.append(
                        f'{dep_name}={dep_body.decode("ascii", "replace")}'
                        if status == 200 else f'{dep_name}=?')
                body = '|'.join(parts).encode('ascii')
            else:
                body = name.encode('ascii')
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_bytes(self, status, body, content_type=None):
            self.send_response(status)
            self.send_header('Content-Length', str(len(body)))
            if content_type is not None:
                self.send_header('Content-Type', content_type)
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                # The external caller (or a downstream proxy) went away; the
                # real processing above still ran to completion.
                self.close_connection = True

        def _traffic_leaf_body(self):
            _count_hit(traffic_counter)
            _concurrency_enter(concurrency_file)
            if token_file is not None:
                # Record the hop credential this source process received.
                _record_text(token_file + '.leaf',
                              self.headers.get('X-Pool-Call') or '')
            if park_gate is not None:
                # Park inside the real dependency process while the acceptance
                # test observes concurrent occupancy.
                _wait_while(park_gate)
            return (value or name).encode('ascii')

        def _traffic_leaf_done(self):
            _concurrency_exit(concurrency_file)

        def _traffic_leaf(self):
            try:
                body = self._traffic_leaf_body()
                self._send_bytes(200, body)
            finally:
                self._traffic_leaf_done()

        def _traffic_orchestrate(self):
            token = self.headers.get('X-Pool-Call')
            _record_text(token_file, token or '')
            if traffic_gate is not None:
                # The external request has already reached this source; park
                # before issuing the planned dependency calls.
                _wait_gate(traffic_gate)
            if not dependencies:
                # A chain endpoint with no declared dependencies is itself a
                # leaf source: count the real reach and honor its park gate.
                try:
                    body = self._traffic_leaf_body()
                    self._send_bytes(200, body)
                finally:
                    self._traffic_leaf_done()
                return
            try:
                declared = json.loads(fanout_json) if fanout_json else {}
            except ValueError:
                declared = {}
            results = {}
            results_lock = threading.Lock()
            threads = []

            def one_call(dep_name, port, index):
                try:
                    status, body = _traffic_fetch(
                        port, traffic_path, token)
                    outcome = {'index': index, 'status': status,
                               'body': body.decode('ascii', 'replace')}
                except BaseException as error:  # noqa: BLE001 - recorded
                    outcome = {'index': index, 'error': repr(error)}
                with results_lock:
                    results.setdefault(dep_name, []).append(outcome)

            for dep_name, port in dependencies.items():
                parallel = max(1, int(declared.get(dep_name, 1)))
                for index in range(parallel):
                    thread = threading.Thread(
                        target=one_call,
                        args=(dep_name, port, index),
                        name=f'traffic-{name}-{dep_name}-{index}',
                        daemon=True)
                    thread.start()
                    threads.append(thread)
            for thread in threads:
                thread.join(35)
            payload = {'service': name, 'token': token, 'results': results}
            _record_text(result_file,
                         json.dumps(payload, sort_keys=True))
            branches = ','.join(
                f'{dep}={len(calls)}' for dep, calls in sorted(results.items()))
            self._send_bytes(200, f'traffic-ok {name} {branches}'.encode('ascii'))

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(('127.0.0.1', fixed_port), Handler) as server:
        if marker is not None:
            Path(marker).write_text(str(server.server_port), encoding='ascii')
        if announce_gate is not None:
            _wait_gate(announce_gate)
        if block_while is not None:
            _wait_while(block_while)
        if fail_once is not None and Path(fail_once).exists():
            # A one-shot failure: consume the marker and exit before
            # announcing, so the caller sees a readiness failure.
            Path(fail_once).unlink()
            return 6
        print(server.server_port, flush=True)
        server.serve_forever()
    return 0


if __name__ == '__main__':
    args = sys.argv[1:]
    options = {}
    boolean_flags = {'--download', '--traffic'}
    while args and args[0].startswith('--'):
        flag = args[0]
        if flag in boolean_flags:
            options[flag] = '1'
            args = args[1:]
        else:
            options[flag] = args[1]
            args = args[2:]
    # Remaining positional args: name [marker] dependency-json.
    name = args[0]
    dependencies = json.loads(args[-1])
    marker = args[1] if len(args) > 2 else None
    raise SystemExit(run(
        name,
        dependencies,
        marker,
        options.get('--gate-start'),
        options.get('--gate-announce'),
        options.get('--block-while'),
        options.get('--fail-once'),
        int(options.get('--port', 0)),
        download='--download' in options,
        pause_gate=options.get('--pause-gate'),
        version_file=options.get('--version-file'),
        counter_file=options.get('--counter'),
        hold_gate=options.get('--hold-gate'),
        value=options.get('--value'),
        traffic='--traffic' in options,
        traffic_gate=options.get('--traffic-gate'),
        park_gate=options.get('--park-gate'),
        token_file=options.get('--token-file'),
        traffic_counter=options.get('--traffic-counter'),
        result_file=options.get('--result-file'),
        deps_file=options.get('--deps-file'),
        fanout_json=options.get('--fanout-json'),
        traffic_path=options.get('--traffic-path', '/traffic'),
        concurrency_file=options.get('--concurrency-file'),
        term_gate=options.get('--term-gate'),
    ))
