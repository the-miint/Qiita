"""The demo (`qiita_control_plane.testing.demo`, `make demo`) in Chromium, Firefox and WebKit:
it serves https only, with its own self-signed certificate, and an anonymous visitor's
Settings save is kept as in the deployed app. Why https: which of the app's cookies
each engine stores from a plain-http page, at `localhost` and at this machine's
network address.

The demo runs as a subprocess on a free port of this machine, outside its container
(`--browser-test-tier`), against its own database on the test Postgres
(`demo.DEMO_DATABASE`). Its `TMPDIR` is a directory of this test's, so the
certificate it writes there can be read: each request below checks that the server
answering holds that certificate's key, and the directory is checked to be gone once
the demo stops.
"""

from __future__ import annotations

import ipaddress
import os
import socket
import ssl
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
from conftest import ARTIFACTS_DIR, BIBLIOGRAPHY, ENGINES, MIGRATIONS_DIR, STARTUP_TIMEOUT_S
from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.models.user import UiColorScheme
from qiita_common.page_paths import PAGE_ABOUT, PAGE_SETTINGS
from qiita_control_plane.pages.names import FIELD_COLOR_SCHEME, PREFERENCES_COOKIE_NAME
from qiita_control_plane.pages.preferences import (
    PREFERENCES_COOKIE_TRANSPORT,
    Preferences,
    new_csrf_value,
    set_preferences_cookie,
)
from qiita_control_plane.root_paths import HEALTHZ_PATH
from qiita_control_plane.testing.demo import ANONYMOUS, DEMO_VIEW_PATH
from qiita_control_plane.testing.local_stack import (
    CERTIFICATE_FILE,
    DEMO_CONTAINER_VARIABLE,
    KEY_FILE,
)
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Route


@dataclass
class Demo:
    base_url: str
    port: int
    certfile: Path

    def verified(self) -> ssl.SSLContext:
        """A TLS context that trusts only the demo's own certificate."""
        return ssl.create_default_context(cafile=self.certfile)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((LOOPBACK_HOST, 0))
        return sock.getsockname()[1]


def _wait_for_certificate(tmpdir: Path, proc: subprocess.Popen, log_path: Path) -> Path:
    """The certificate the demo wrote under `tmpdir` (`demo.write_certificate`), once
    its key is there too."""
    deadline = time.monotonic() + STARTUP_TIMEOUT_S
    while True:
        found = sorted(tmpdir.glob(f"qiita-demo-*/tls/{CERTIFICATE_FILE}"))
        if found and (found[0].parent / KEY_FILE).exists():
            assert len(found) == 1, found
            return found[0]
        if proc.poll() is not None:
            raise RuntimeError(f"the demo exited at startup; see {log_path}")
        if time.monotonic() > deadline:
            raise RuntimeError(f"the demo wrote no certificate within {STARTUP_TIMEOUT_S} s")
        time.sleep(0.25)


@pytest.fixture(scope="module")
def demo_server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Demo]:
    tmpdir = tmp_path_factory.mktemp("demo")
    port = _free_port()
    log_path = ARTIFACTS_DIR / "demo.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log = log_path.open("w")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "qiita_control_plane.testing.demo",
            "--port",
            str(port),
            "--migrations-dir",
            str(MIGRATIONS_DIR),
            "--bibliography",
            str(BIBLIOGRAPHY),
            "--browser-test-tier",
        ],
        # Without the container's mark, so the switch is what lets the demo start.
        env={
            **{k: v for k, v in os.environ.items() if k != DEMO_CONTAINER_VARIABLE},
            "TMPDIR": str(tmpdir),
        },
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    try:
        demo = Demo(
            f"https://localhost:{port}", port, _wait_for_certificate(tmpdir, proc, log_path)
        )
        deadline = time.monotonic() + STARTUP_TIMEOUT_S
        while True:
            if proc.poll() is not None:
                raise RuntimeError(f"the demo exited at startup; see {log_path}")
            try:
                if httpx.get(demo.base_url + HEALTHZ_PATH, verify=demo.verified()).is_success:
                    break
            except httpx.ConnectError:
                pass
            if time.monotonic() > deadline:
                raise RuntimeError(f"the demo not up within {STARTUP_TIMEOUT_S} s; see {log_path}")
            time.sleep(0.25)
        yield demo
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
    # Once stopped, the demo has removed the directory holding its key and scratch.
    assert not list(tmpdir.glob("qiita-demo-*")), f"the demo left {sorted(tmpdir.iterdir())}"


def test_the_demo_serves_its_own_certificate_and_no_plain_http(demo_server):
    """The demo's page answers over https with the certificate it wrote, and a
    plain-http request to its port gets no HTTP answer at all."""
    response = httpx.get(demo_server.base_url + PAGE_ABOUT, verify=demo_server.verified())
    assert response.status_code == 200
    with pytest.raises(httpx.RemoteProtocolError):
        httpx.get(f"http://localhost:{demo_server.port}{PAGE_ABOUT}")


@pytest.mark.parametrize("engine", ENGINES)
def test_an_anonymous_settings_save_is_kept(demo_server, engines, engine):
    """As anonymous, pick the dark scheme in Settings and save: the POST answers 303,
    the preferences cookie is stored, and the next page is dark (why this needs
    https: the `testing.demo` docstring)."""
    context = engines(engine).new_context(ignore_https_errors=True, locale="en-US")
    try:
        page = context.new_page()
        page.goto(
            f"{demo_server.base_url}{DEMO_VIEW_PATH}?as={ANONYMOUS}&lang=en-US&next={PAGE_SETTINGS}"
        )
        html = page.locator("html")
        assert html.get_attribute("data-scheme") != UiColorScheme.DARK.value
        page.locator(
            f'input[name="{FIELD_COLOR_SCHEME}"][value="{UiColorScheme.DARK.value}"]'
        ).check()
        with page.expect_response(
            lambda r: r.request.method == "POST" and r.url.endswith(PAGE_SETTINGS)
        ) as posted:
            page.locator("main form button[type=submit]").first.click()
        assert posted.value.status == 303
        page.wait_for_load_state("load")
        assert PREFERENCES_COOKIE_NAME in {cookie["name"] for cookie in context.cookies()}
        page.goto(demo_server.base_url + PAGE_ABOUT)
        assert html.get_attribute("data-scheme") == UiColorScheme.DARK.value
    finally:
        context.close()


# The cookies a plain-http page sets in the test below: the app's preferences cookie
# (which carries the anonymous forms' CSRF value) as the app sets it, the same
# attributes without the `__Host-` prefix, and a cookie with neither, which shows
# the page set cookies at all.
_SECURE_ONLY_COOKIE = "secure_only"
_PLAIN_COOKIE = "plain"


async def _set_cookies(request: Request) -> PlainTextResponse:
    response = PlainTextResponse("set")
    set_preferences_cookie(response, Preferences(csrf_value=new_csrf_value()))
    response.set_cookie(_SECURE_ONLY_COOKIE, "1", **PREFERENCES_COOKIE_TRANSPORT)
    response.set_cookie(_PLAIN_COOKIE, "1", path="/")
    return response


def _network_address() -> str | None:
    """This machine's IPv4 address on the network its default route leaves by, or
    None when it has none. Connecting a UDP socket sends nothing."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.connect(("192.0.2.1", 9))
        except OSError:
            return None
        address = sock.getsockname()[0]
    parsed = ipaddress.ip_address(address)
    return None if parsed.is_loopback or parsed.is_unspecified else address


@pytest.fixture(scope="module")
def plain_http_cookie_pages() -> Iterator[dict[str, str]]:
    """Plain-http pages that set `_set_cookies`'s cookies, keyed by how a browser
    reaches them: `localhost`, and `network` at `_network_address` when there is one.
    Each server listens on its own address only, never on every address."""
    import uvicorn

    app = Starlette(routes=[Route("/", _set_cookies)])
    hosts = {"localhost": LOOPBACK_HOST}
    network = _network_address()
    if network is not None:
        hosts["network"] = network
    servers: list[tuple[uvicorn.Server, threading.Thread]] = []
    urls: dict[str, str] = {}
    try:
        for label, host in hosts.items():
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind((host, 0))
            port = sock.getsockname()[1]
            server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
            thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
            thread.start()
            servers.append((server, thread))
            urls[label] = f"http://{'localhost' if label == 'localhost' else host}:{port}/"
        deadline = time.monotonic() + STARTUP_TIMEOUT_S
        while not all(server.started for server, _ in servers):
            if time.monotonic() > deadline:
                raise RuntimeError("a plain-http cookie page did not start")
            time.sleep(0.05)
        yield urls
    finally:
        for server, _ in servers:
            server.should_exit = True
        for _, thread in servers:
            thread.join(timeout=10)


# What each engine stores from a plain-http page: at a network address, no `Secure`
# cookie; at localhost, every cookie in Chromium and Firefox, and in WebKit every one
# but the `__Host-` one.
_STORED_OVER_PLAIN_HTTP = {
    ("chromium", "localhost"): {PREFERENCES_COOKIE_NAME, _SECURE_ONLY_COOKIE, _PLAIN_COOKIE},
    ("firefox", "localhost"): {PREFERENCES_COOKIE_NAME, _SECURE_ONLY_COOKIE, _PLAIN_COOKIE},
    ("webkit", "localhost"): {_SECURE_ONLY_COOKIE, _PLAIN_COOKIE},
    **{(engine, "network"): {_PLAIN_COOKIE} for engine in ENGINES},
}


@pytest.mark.parametrize("where", ["localhost", "network"])
@pytest.mark.parametrize("engine", ENGINES)
def test_which_cookies_a_plain_http_page_gets_stored(
    plain_http_cookie_pages, engines, engine, where
):
    """The reason the demo serves https (the `testing.demo` docstring), per engine:
    the cookies a plain-http page sets that the browser stores."""
    if where not in plain_http_cookie_pages:
        # On CI the network-address cases must run: there a missing address fails.
        if os.environ.get("CI"):
            pytest.fail("this machine has no IPv4 address outside loopback")
        pytest.skip("this machine has no IPv4 address outside loopback")
    context = engines(engine).new_context()
    try:
        page = context.new_page()
        response = page.goto(plain_http_cookie_pages[where])
        assert response is not None and response.status == 200
        stored = {cookie["name"] for cookie in context.cookies()}
    finally:
        context.close()
    assert stored == _STORED_OVER_PLAIN_HTTP[engine, where]
