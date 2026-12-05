"""LoopbackHTTPServer binds without a hostname lookup."""

import socket
import urllib.request
from http.server import BaseHTTPRequestHandler

from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.testing.loopback import serve_on_loopback


class _Ok(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


def test_a_loopback_server_starts_and_serves_without_a_host_lookup(monkeypatch):
    def no_lookup(*args):
        raise AssertionError("socket.getfqdn was called")

    monkeypatch.setattr(socket, "getfqdn", no_lookup)
    with serve_on_loopback(_Ok) as port:
        with urllib.request.urlopen(f"http://{LOOPBACK_HOST}:{port}/", timeout=5) as resp:
            assert resp.read() == b"ok"
