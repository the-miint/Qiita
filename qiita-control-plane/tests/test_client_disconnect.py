"""What the server does with a request whose client gave up."""

import asyncio
import socket
import threading

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from qiita_common.auth_constants import API_PREFIX

from qiita_control_plane.main import app as control_plane

# Under the API prefix, as the transfer is: the pages' CSRF check refuses a POST to a
# page path that carries no CSRF value.
_SLOW_PATH = f"{API_PREFIX}/slow"


def test_a_request_whose_client_timed_out_runs_to_its_end():
    """`qiita-admin principal transfer-ownership` and docs/auth.md say so: a transfer can
    be committed after its caller saw a timeout."""
    app = FastAPI()
    # So that the control plane's middlewares are covered.
    app.user_middleware = list(control_plane.user_middleware)
    release, finished = threading.Event(), threading.Event()

    @app.post(_SLOW_PATH)
    async def slow():
        await asyncio.to_thread(release.wait, 10)
        finished.set()

    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    config = uvicorn.Config(app, port=port, log_level="error", lifespan="off", ws="none")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run)
    thread.start()
    try:
        with pytest.raises(httpx.ReadTimeout):
            # The transport connects again until the server listens.
            with httpx.Client(transport=httpx.HTTPTransport(retries=8)) as client:
                client.post(
                    f"http://127.0.0.1:{port}{_SLOW_PATH}", timeout=httpx.Timeout(5, read=0.5)
                )
        assert not finished.wait(0.5)
        release.set()
        assert finished.wait(5)
    finally:
        release.set()
        server.should_exit = True
        thread.join(10)
