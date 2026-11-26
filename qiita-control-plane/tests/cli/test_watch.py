"""`watch_work_ticket`, the watch behind `qiita reference load` and `qiita
submit-reads`: which failed polls it retries, and what it reports when it
runs out of time. Each verb's own test module shows the watch surviving a
restart end to end."""

from __future__ import annotations

import httpx
import pytest


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="http://cp.test")


async def test_a_4xx_poll_ends_the_watch():
    from qiita_control_plane.cli.reference_load import watch_work_ticket

    polls = []

    def handler(request):
        polls.append(request.url.path)
        return httpx.Response(404, json={"detail": "work_ticket not found"})

    async with _client(handler) as http:
        with pytest.raises(httpx.HTTPStatusError):
            await watch_work_ticket(http, "t", 7, poll_interval_seconds=0.001)
    assert len(polls) == 1


async def test_an_outage_past_the_timeout_names_the_last_state_seen(capsys):
    from qiita_control_plane.cli.reference_load import watch_work_ticket

    polls = []

    def handler(request):
        polls.append(request.url.path)
        assert len(polls) <= 200, "watch kept polling past its deadline"
        if len(polls) == 1:
            return httpx.Response(200, json={"work_ticket_idx": 7, "state": "processing"})
        return httpx.Response(503, text="control plane restarting")

    async with _client(handler) as http:
        with pytest.raises(TimeoutError, match="work_ticket 7 .*last state: 'processing'"):
            await watch_work_ticket(http, "t", 7, poll_interval_seconds=0.001, timeout_seconds=0.05)
    assert "work_ticket 7: http error 503, retrying" in capsys.readouterr().err


async def test_a_zero_timeout_polls_once_and_does_not_retry(capsys):
    from qiita_control_plane.cli.reference_load import watch_work_ticket

    polls = []

    def handler(request):
        polls.append(request.url.path)
        raise httpx.ConnectError("connection refused", request=request)

    async with _client(handler) as http:
        with pytest.raises(TimeoutError, match="last state: None"):
            await watch_work_ticket(http, "t", 7, poll_interval_seconds=1, timeout_seconds=0)
    assert len(polls) == 1
    assert "retrying" not in capsys.readouterr().err
