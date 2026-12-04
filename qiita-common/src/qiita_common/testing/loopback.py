"""A local HTTP server for tests that need a stand-in for a remote service."""

import socketserver
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer

from qiita_common.api_paths import LOOPBACK_HOST

# How long shutdown() waits for the serve_forever loop to notice the stop flag;
# the 0.5s default adds ~0.5s of pure wall-clock wait to every teardown.
_POLL_INTERVAL_SECONDS = 0.01


class LoopbackHTTPServer(HTTPServer):
    """An `HTTPServer` whose bind does not look up its host's name.

    `HTTPServer.server_bind` sets `server_name` from `socket.getfqdn(host)`, a
    reverse lookup. On GitHub's macos-latest runners that lookup of `127.0.0.1`
    took 35 s, so every test that started a server waited 35 s. Nothing here
    reads `server_name`; it is set to the bound host as given.
    """

    def server_bind(self) -> None:
        # HTTPServer.server_bind's parent, so the bind is unchanged.
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = host
        self.server_port = port


@contextmanager
def serve_on_loopback(handler_class: type[BaseHTTPRequestHandler]) -> Iterator[int]:
    """Serve `handler_class` on an OS-picked loopback port for the life of the
    block, yielding the port; the server is shut down and closed on exit."""
    server = LoopbackHTTPServer((LOOPBACK_HOST, 0), handler_class)
    port = server.server_address[1]
    thread = threading.Thread(
        target=server.serve_forever, args=(_POLL_INTERVAL_SECONDS,), daemon=True
    )
    thread.start()
    try:
        yield port
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
