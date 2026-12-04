"""An HTTP server for a loopback port that skips the stdlib's hostname lookup."""

import socketserver
from http.server import HTTPServer


class LoopbackHTTPServer(HTTPServer):
    """An `HTTPServer` whose bind does not look up its host's name.

    `HTTPServer.server_bind` sets `server_name` from `socket.getfqdn(host)`, a
    reverse lookup. On GitHub's macos-latest runners each start of a test's
    loopback server waited 35 s. Nothing reads `server_name` here; it is set to
    the bound host as given.
    """

    def server_bind(self) -> None:
        # HTTPServer.server_bind's parent, so the bind itself is unchanged.
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = host
        self.server_port = port
