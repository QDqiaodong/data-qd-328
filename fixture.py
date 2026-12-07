import hashlib
import json
import sys
import threading
import time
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
        hold_gate=None, value=None):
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
    boolean_flags = {'--download'}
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
    ))
