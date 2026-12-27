"""Home and the ticket pages against the test database, as a browser session: the
in-process API reads they make, the refresh fragment's idle behavior, and the
rerun and dismiss posts end to end."""

import asyncio

import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.actions import STEP_STDERR_FILENAME, STEP_STDOUT_FILENAME
from qiita_common.auth_constants import SystemRole
from qiita_common.models import FailureType, StepProgressState, WorkTicketState
from qiita_common.page_paths import (
    PAGE_HOME,
    PAGE_TICKET,
    PAGE_TICKET_DISMISS,
    PAGE_TICKET_RERUN,
    PAGE_TICKET_STATUS,
)

from qiita_control_plane.auth.browser_session import REFRESH_HEADER, SESSION_COOKIE_NAME
from qiita_control_plane.pages.names import CSRF_FORM_FIELD, FIELD_RETURN_TO
from qiita_control_plane.testing.sessions import mint_browser_session
from qiita_control_plane.workspace import step_attempt_dir, step_logs_dir, ticket_workspace

pytestmark = pytest.mark.db

_FORM = {"content-type": "application/x-www-form-urlencoded"}


@pytest.fixture
async def pages(ticket_env, postgres_pool, tmp_path):
    """The production app over https with page settings (a help address, a ticket
    scratch root under `tmp_path`), and a browser session for a new user, whose
    tickets `ticket_env` seeds and tears down."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    saved = getattr(app.state, "settings", None)
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        contact_email="qiita-help@example.org",
        path_scratch_ticket=tmp_path,
    )
    session = await mint_browser_session(postgres_pool, prefix="ticket-pages")
    ticket_env.principals.append(session.principal_idx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
        client.cookies.set(SESSION_COOKIE_NAME, session.token)
        client.session = session  # type: ignore[attr-defined]
        yield client
    app.state.settings = saved


async def _drain_use_writes() -> None:
    from qiita_control_plane.auth import token as token_module

    if token_module._background_tasks:
        await asyncio.gather(*token_module._background_tasks)


def _main(html: str) -> str:
    return html.split('<main id="main"', 1)[1].split("</main>", 1)[0]


async def test_home_shows_the_summary_groups_of_the_users_own_tickets(pages, ticket_env):
    me = pages.session.principal_idx
    other = await ticket_env.caller()
    held = await ticket_env.ticket(
        me, state=WorkTicketState.FAILED.value, failure_type=FailureType.RETRIABLE.value
    )
    refused = await ticket_env.ticket(me, follow_on_error="follow-on refused here")
    running = await ticket_env.ticket(me, state=WorkTicketState.PROCESSING.value)
    canceled = await ticket_env.ticket(me, state=WorkTicketState.CANCELLED.value)
    not_mine = await ticket_env.ticket(other.principal_idx, state=WorkTicketState.PROCESSING.value)

    response = await pages.get(PAGE_HOME)

    assert response.status_code == 200, response.text
    main = _main(response.text)
    attention = main.split('id="h-attention"')[1].split('id="h-running"')[0]
    running_section = main.split('id="h-running"')[1].split('id="h-counts"')[0]
    counts = main.split('id="h-counts"')[1]
    for idx in (held, refused):
        assert f'href="{PAGE_TICKET.format(n=idx)}"' in attention
    assert "follow-on refused here" in attention
    assert f'href="{PAGE_TICKET.format(n=running)}"' in running_section
    assert PAGE_TICKET.format(n=canceled) not in attention + running_section
    assert "Canceled" in counts
    assert PAGE_TICKET.format(n=not_mine) not in main
    # The reference each ticket targets is named, never shown by its idx.
    assert "ticket-env-" in running_section and "reference_idx" not in main


async def test_a_ticket_page_shows_its_steps_log_and_rerun_from_real_reads(
    pages, ticket_env, tmp_path
):
    me = pages.session.principal_idx
    idx = await ticket_env.ticket(
        me, state=WorkTicketState.FAILED.value, failure_type=FailureType.PERMANENT.value
    )
    await ticket_env.pool.execute(
        "UPDATE qiita.work_ticket SET failure_stage = 'step_run', failure_step_name = 'align',"
        " failure_reason = 'exit code 3' WHERE work_ticket_idx = $1",
        idx,
    )
    await ticket_env.pool.execute(
        "INSERT INTO qiita.work_ticket_step (work_ticket_idx, step_index, attempt, step_name,"
        "  compute_target, state, failure_kind, failure_reason)"
        " VALUES ($1, 0, 0, 'align', 'control_plane', $2, 'exit_nonzero', 'exit code 3')",
        idx,
        StepProgressState.FAILED.value,
    )
    logs = step_logs_dir(step_attempt_dir(ticket_workspace(tmp_path, idx), "align", 0))
    logs.mkdir(parents=True)
    (logs / STEP_STDOUT_FILENAME).write_text("aligned 0 reads\n")
    (logs / STEP_STDERR_FILENAME).write_text("error: index <missing>\n")

    response = await pages.get(PAGE_TICKET.format(n=idx))

    assert response.status_code == 200, response.text
    main = _main(response.text)
    assert "Step 1:" in main and ">align<" in main
    log = main.split('id="h-log"')[1].split("</section>")[0]
    assert '<pre class="log" lang="en" translate="no">error: index &lt;missing&gt;' in log, log
    assert "Rerunning as is will repeat this failure." in main
    assert "mailto:qiita-help@example.org" in main
    # ticket_env's action is enabled and open to every role, so `GET /action` lists it.
    assert f'href="{PAGE_TICKET_RERUN.format(n=idx)}"' in main


async def test_an_unknown_ticket_is_the_404_page(pages):
    response = await pages.get(PAGE_TICKET.format(n=2_000_000_000))
    assert response.status_code == 404
    assert "<h1>Page not found</h1>" in response.text


async def test_someone_elses_ticket_is_the_404_page_for_a_user(pages, ticket_env):
    other = await ticket_env.caller()
    idx = await ticket_env.ticket(other.principal_idx, state=WorkTicketState.PROCESSING.value)
    response = await pages.get(PAGE_TICKET.format(n=idx))
    assert response.status_code == 404


async def test_the_refresh_fragment_records_no_use_and_the_page_does(
    pages, ticket_env, postgres_pool
):
    idx = await ticket_env.ticket(
        pages.session.principal_idx, state=WorkTicketState.PROCESSING.value
    )
    fragment = await pages.get(PAGE_TICKET_STATUS.format(n=idx), headers={REFRESH_HEADER: "1"})
    await _drain_use_writes()
    after_fragment = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", pages.session.token_idx
    )
    page = await pages.get(PAGE_TICKET.format(n=idx))
    await _drain_use_writes()
    after_page = await postgres_pool.fetchval(
        "SELECT last_used_at FROM qiita.api_token WHERE token_idx = $1", pages.session.token_idx
    )
    assert fragment.status_code == 200 and page.status_code == 200
    assert fragment.text.lstrip().startswith('<div id="ticket-status"')
    assert after_fragment is None
    assert after_page is not None


async def test_rerun_and_dismiss_posts_act_through_the_api(pages, ticket_env):
    me = pages.session.principal_idx
    rerun_idx = await ticket_env.ticket(me, state=WorkTicketState.CANCELLED.value)
    dismiss_idx = await ticket_env.ticket(
        me, state=WorkTicketState.FAILED.value, failure_type=FailureType.RETRIABLE.value
    )
    csrf = {CSRF_FORM_FIELD: pages.session.csrf_value}

    rerun = await pages.post(PAGE_TICKET_RERUN.format(n=rerun_idx), data=csrf, headers=_FORM)
    dismiss = await pages.post(
        PAGE_TICKET_DISMISS.format(n=dismiss_idx),
        data={**csrf, FIELD_RETURN_TO: PAGE_HOME},
        headers=_FORM,
    )

    assert (rerun.status_code, rerun.headers["location"]) == (
        303,
        f"{PAGE_TICKET.format(n=rerun_idx)}?notice=rerun",
    )
    assert await ticket_env.pool.fetchval(
        "SELECT state::text FROM qiita.work_ticket WHERE work_ticket_idx = $1", rerun_idx
    ) in (WorkTicketState.PENDING.value, WorkTicketState.QUEUED.value)
    assert (dismiss.status_code, dismiss.headers["location"]) == (
        303,
        f"{PAGE_HOME}?dismissed={dismiss_idx}",
    )
    home = _main((await pages.get(dismiss.headers["location"])).text)
    attention = home.split('id="h-attention"')[1].split('id="h-running"')[0]
    assert PAGE_TICKET.format(n=dismiss_idx) not in attention


async def test_a_rerun_refused_for_a_pending_reap_shows_why(pages, ticket_env):
    idx = await ticket_env.ticket(
        pages.session.principal_idx, state=WorkTicketState.CANCELLED.value
    )
    await ticket_env.pool.execute(
        "UPDATE qiita.work_ticket SET reap_pending_since = now(), reap_note = 'reap pending'"
        " WHERE work_ticket_idx = $1",
        idx,
    )
    page = _main((await pages.get(PAGE_TICKET.format(n=idx))).text)
    refused = await pages.post(
        PAGE_TICKET_RERUN.format(n=idx),
        data={CSRF_FORM_FIELD: pages.session.csrf_value},
        headers=_FORM,
    )
    assert PAGE_TICKET_RERUN.format(n=idx) not in page
    assert "until an operator finishes canceling it" in page
    assert refused.status_code == 409
    assert "reap_pending" in _main(refused.text)


async def test_a_wet_lab_admin_reads_and_may_rerun_another_users_ticket(
    ticket_env, postgres_pool, tmp_path
):
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    saved = getattr(app.state, "settings", None)
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        contact_email="qiita-help@example.org",
        path_scratch_ticket=tmp_path,
    )
    admin = await mint_browser_session(
        postgres_pool, prefix="ticket-pages-admin", system_role=SystemRole.WET_LAB_ADMIN
    )
    ticket_env.principals.append(admin.principal_idx)
    owner = await ticket_env.caller()
    idx = await ticket_env.ticket(
        owner.principal_idx, state=WorkTicketState.FAILED.value, failure_type="retriable"
    )
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as c:
            c.cookies.set(SESSION_COOKIE_NAME, admin.token)
            response = await c.get(PAGE_TICKET.format(n=idx))
    finally:
        app.state.settings = saved
    main = _main(response.text)
    assert response.status_code == 200
    assert f'href="{PAGE_TICKET_RERUN.format(n=idx)}"' in main
    assert PAGE_TICKET_DISMISS.format(n=idx) not in main
