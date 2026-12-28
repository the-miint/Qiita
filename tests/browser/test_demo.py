"""`make demo` (`qiita_control_plane.testing.demo`) in Chromium, Firefox and WebKit:
it serves https only, with its own self-signed certificate, and an anonymous visitor's
Settings save is kept as in the deployed app.

The demo runs as a subprocess on a free port of this machine, against its own
database on the test Postgres (`demo.DEMO_DATABASE`). Its `TMPDIR` is a directory of
this test's, so the certificate it writes there can be read: each request below
checks that the server answering holds that certificate's key.
"""

from __future__ import annotations

import os
import socket
import ssl
import subprocess
import sys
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
from qiita_control_plane.root_paths import HEALTHZ_PATH
from qiita_control_plane.testing.demo import ANONYMOUS, DEMO_VIEW_PATH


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
    """The certificate the demo wrote under `tmpdir` (`demo.write_certificate`)."""
    deadline = time.monotonic() + STARTUP_TIMEOUT_S
    while True:
        found = sorted(tmpdir.glob("qiita-demo-*/tls/cert.pem"))
        if found:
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
        ],
        env={**os.environ, "TMPDIR": str(tmpdir)},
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
