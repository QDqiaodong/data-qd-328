import json
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from startup import fetch


def _wait_gate(path):
    gate = Path(path)
    while not gate.exists():
        time.sleep(0.02)


def run(name, dependencies, marker=None, start_gate=None, announce_gate=None):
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

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = b'ready' if self.path == '/ready' else name.encode('ascii')
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    with HTTPServer(('127.0.0.1', 0), Handler) as server:
        if marker is not None:
            Path(marker).write_text(str(server.server_port), encoding='ascii')
        if announce_gate is not None:
            _wait_gate(announce_gate)
        print(server.server_port, flush=True)
        server.serve_forever()
    return 0


if __name__ == '__main__':
    args = sys.argv[1:]
    options = {}
    while args and args[0].startswith('--'):
        flag, value, args = args[0], args[1], args[2:]
        options[flag] = value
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
    ))
