"""A stand-in for AuthRocket's LoginRocket page, on a second local host name.

`/auth/login` sends the browser to `<AUTHROCKET_LOGINROCKET_URL>/login?redirect_uri=…`.
The stand-in answers that with a redirect to the `redirect_uri` plus `&token=<JWT>`,
the JWT signed by the repo's JWKS harness for `subject`, as LoginRocket appends it
(the realm's behavior is recorded in `docs/runbooks/authrocket-realm-setup.md`). It
is served over https at 127.0.0.1 while the control plane is at localhost, so the
redirect back is a cross-site navigation, as it is from AuthRocket.
"""

from __future__ import annotations

import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit, urlunsplit

from qiita_control_plane.testing.jwks import JwksHarness

STAND_IN_HOST = "127.0.0.1"


class LoginRocketStandIn:
    def __init__(self, harness: JwksHarness, *, certfile: Path, keyfile: Path) -> None:
        self.harness = harness
        self.subject: str | None = None
        # When set, the stand-in answers 200 with the return address as the body
        # instead of redirecting to it, so a test can change the browser's cookies
        # before it goes back to the handoff.
        self.hold = False
        # When set, the return goes to this path on the control plane instead of
        # the one `/auth/login` named, with the same query.
        self.return_path: str | None = None
        self.requests: list[str] = []
        stand_in = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                stand_in.requests.append(self.path)
                parts = urlsplit(self.path)
                query = parse_qs(parts.query)
                redirect_uri = query.get("redirect_uri", [None])[0]
                if parts.path != "/login" or redirect_uri is None or stand_in.subject is None:
                    self.send_error(404)
                    return
                if stand_in.return_path is not None:
                    redirect_uri = urlunsplit(
                        urlsplit(redirect_uri)._replace(path=stand_in.return_path)
                    )
                separator = "&" if "?" in redirect_uri else "?"
                location = f"{redirect_uri}{separator}token={stand_in.token()}"
                if stand_in.hold:
                    body = location.encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(302)
                self.send_header("Location", location)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args, **kwargs) -> None:
                pass

        self.server = ThreadingHTTPServer((STAND_IN_HOST, 0), Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile, keyfile)
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        return f"https://{STAND_IN_HOST}:{self.port}"

    def token(self) -> str:
        now = int(time.time())
        return self.harness.sign(
            {
                "iss": self.harness.issuer,
                "sub": self.subject,
                "email": f"{self.subject}@example.com",
                "iat": now,
                "exp": now + 3600,
            }
        )

    def shutdown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
