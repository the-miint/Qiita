"""What the server does with a request whose client gave up."""

import asyncio
import socket
import threading

import httpx
import pytest
import uvicorn
from fastapi import FastAPI

from qiita_control_plane.main import app as control_plane


def test_a_request_whose_client_timed_out_runs_to_its_end():
    """`qiita-admin principal transfer-ownership` and docs/auth.md say so: a transfer can
    be committed after its caller saw a timeout."""
    app = FastAPI()
    # So that a middleware added to the control plane is covered; it has none today.
    app.user_middleware = list(control_plane.user_middleware)
    release, finished = threading.Event(), threading.Event()

    @app.post("/slow")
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
                client.post(f"http://127.0.0.1:{port}/slow", timeout=httpx.Timeout(5, read=0.5))
        assert not finished.wait(0.5)
        release.set()
        assert finished.wait(5)
    finally:
        release.set()
        server.should_exit = True
        thread.join(10)
