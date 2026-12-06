import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from startup import fetch


def run(name, dependencies, marker=None):
    if name == 'broken':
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
        print(server.server_port, flush=True)
        server.serve_forever()
    return 0


if __name__ == '__main__':
    raise SystemExit(run(sys.argv[1], json.loads(sys.argv[-1]), sys.argv[2] if len(sys.argv) == 4 else None))
