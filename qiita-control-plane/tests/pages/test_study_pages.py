"""The study pages against stubbed in-process API answers: the list's scan and
sections, the anonymous list's paging, the three views of a study, and the access
and traditional-knowledge forms with their refusals."""

import dataclasses
import re

import pytest
from qiita_common.api_paths import (
    URL_AUTH_LOGIN,
    URL_AUTH_WHOAMI,
    URL_STUDY_ACCESS,
    URL_STUDY_ACCESS_BY_PRINCIPAL,
    URL_STUDY_BY_HANDLE,
    URL_STUDY_PREFIX,
    URL_STUDY_PUBLIC,
    URL_STUDY_TRADITIONAL_KNOWLEDGE,
    URL_TERMS,
    URL_WORK_TICKET_LIST,
)
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import (
    STUDY_LIST_MAX_LIMIT,
    STUDY_LIST_MAX_QUERY_LENGTH,
    StudyAccessVia,
    StudyRecordView,
    Tier,
    UiLanguage,
)
from qiita_common.page_paths import (
    PAGE_HOME,
    PAGE_STUDY,
    PAGE_STUDY_ACCESS,
    PAGE_STUDY_LIST,
    PAGE_STUDY_TRADITIONAL_KNOWLEDGE,
)

from qiita_control_plane.auth import study_access_policy as policy
from qiita_control_plane.pages import i18n
from qiita_control_plane.pages.api_client import ApiAnswer
from qiita_control_plane.pages.locations import sign_in_location, terms_prompt_location
from qiita_control_plane.pages.names import CSRF_FORM_FIELD
from qiita_control_plane.pages.rendering import asset_url
from qiita_control_plane.pages.return_path import return_path_to
from qiita_control_plane.pages.study import (
    FIELD_ACTION,
    FIELD_ANSWER,
    FIELD_EMAIL,
    FIELD_TIER,
    PUBLIC_LIST_PAGE_SIZE,
    QUERY_SEARCH,
)
from qiita_control_plane.pages.study_view import (
    TIER_WORDS,
    StudyPageView,
    StudySection,
    study_page_view,
    study_section,
)
from qiita_control_plane.pages.ticket_view import LIST_LIMIT
from qiita_control_plane.testing.html_checks import assert_no_inline_style_or_script

from .conftest import (
    SESSION_CSRF,
    SESSION_TOKEN,
    client_for,
    return_fields,
    sign_in_next,
    stub_session,
)
from .ticket_fixtures import ticket_body

_FORM = {"content-type": "application/x-www-form-urlencoded"}
# Internal ids the stubs carry, chosen so that a page that printed one would show a
# number found nowhere else on it.
_STUDY_IDX = 987_654
_OWNER_IDX = 2  # stub_session's principal_idx
_GRANTEE_IDX = 55_501
_HANDLE = "QS41"
_NOTICE = "Users of these data should share benefits <script>x</script>."


def _ok(body: object) -> ApiAnswer:
    return ApiAnswer(status_code=200, body=body)


def _cli_profile() -> dict[str, object]:
    return {
        "ui_language": "",
        "ui_color_scheme": "",
        "ui_density": "",
        "ui_show_cli_commands": True,
    }


def _signed_in(as_viewer, *, cli: bool = False) -> None:
    as_viewer(stub_session(profile=_cli_profile() if cli else None))


def _main(html: str) -> str:
    return html.split('<main id="main"', 1)[1].split("</main>", 1)[0]


def summary_row(handle: str, access_via: str, *, study_idx: int, tier: str = "admin") -> dict:
    return {
        "study_idx": study_idx,
        "export_entity_id": handle,
        "title": f"Title of {handle}",
        "alias": None,
        "bioproject_accession": None,
        "ena_study_accession": "PRJEB1",
        "default_tier": "member",
        "caller_tier": tier,
        "access_via": access_via,
        "record_view": "full",
        "updated_at": "2026-12-01T10:00:00+00:00",
    }


def public_row(handle: str, access_via: str = "public") -> dict:
    return {
        "export_entity_id": handle,
        "title": f"Title of {handle}",
        "alias": None,
        "bioproject_accession": None,
        "ena_study_accession": None,
        "default_tier": "public",
        "caller_tier": "public",
        "access_via": access_via,
        "record_view": "public",
    }


def public_record(handle: str = _HANDLE) -> dict:
    return {
        "view": "public",
        "export_entity_id": handle,
        "title": "Soil of the <b>coast</b>",
        "alias": "coast",
        "description": "A description.",
        "abstract": "An abstract.",
        "funding": None,
        "bioproject_accession": None,
        "ena_study_accession": "PRJEB9",
        "default_tier": "public",
    }


def full_record(handle: str = _HANDLE, *, owner_idx: int = _OWNER_IDX, tk: str = "unanswered"):
    return {
        "view": "full",
        "study_idx": _STUDY_IDX,
        "export_entity_id": handle,
        "owner_idx": owner_idx,
        "principal_investigator_idx": None,
        "title": "Soil of the coast",
        "alias": None,
        "description": None,
        "abstract": "An abstract.",
        "funding": None,
        "ena_study_accession": None,
        "bioproject_accession": None,
        "notes": "lab notes",
        "last_submission_at": None,
        "submission_error": None,
        "extra_metadata": None,
        "default_tier": "member",
        "traditional_knowledge": tk,
        "traditional_knowledge_answered_by_idx": owner_idx if tk != "unanswered" else None,
        "traditional_knowledge_answered_at": (
            "2026-12-02T10:00:00+00:00" if tk != "unanswered" else None
        ),
        "created_by_idx": owner_idx,
        "created_at": "2026-11-01T10:00:00+00:00",
        "updated_at": "2026-12-01T10:00:00+00:00",
    }


def access_rows() -> list[dict]:
    return [
        {
            "study_idx": _STUDY_IDX,
            "principal_idx": _OWNER_IDX,
            "email": "owner@example.org",
            "access_tier": "admin",
            "granted_by_idx": None,
            "granted_at": "2026-11-01T10:00:00+00:00",
        },
        {
            "study_idx": _STUDY_IDX,
            "principal_idx": _GRANTEE_IDX,
            "email": "grantee@example.org",
            "access_tier": "viewer",
            "granted_by_idx": _OWNER_IDX,
            "granted_at": "2026-11-05T10:00:00+00:00",
        },
    ]


def _terms() -> ApiAnswer:
    return _ok(
        {
            "version": "v1",
            "terms_url": "https://x/terms",
            "terms": "terms",
            "abs_statement": "abs",
            "data_user_notice": _NOTICE,
        }
    )


def whoami_body(
    *,
    scopes: tuple[str, ...] = (Scope.STUDY_READ.value, Scope.STUDY_WRITE.value),
    role: str = "user",
    principal_idx: int = _OWNER_IDX,
) -> dict:
    return {
        "kind": "human",
        "principal_idx": principal_idx,
        "email": "reader@example.org",
        "system_role": role,
        "scopes": list(scopes),
        "profile_complete": True,
        "terms_acceptance": "accepted",
    }


def _stub_study(
    api_stub, record: dict, *, access: ApiAnswer | None = None, whoami: dict | None = None
) -> None:
    api_stub.answers[("GET", URL_STUDY_BY_HANDLE.format(handle=_HANDLE))] = _ok(record)
    api_stub.answers[("GET", URL_AUTH_WHOAMI)] = _ok(whoami or whoami_body())
    api_stub.answers[("GET", URL_TERMS)] = _terms()
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(
        {"tickets": [], "count": 0, "truncated": False}
    )
    api_stub.answers[("GET", URL_STUDY_ACCESS.format(study_idx=_STUDY_IDX))] = (
        access if access is not None else _ok(access_rows())
    )


def _no_idx(html: str) -> None:
    for idx in (_STUDY_IDX, _GRANTEE_IDX):
        assert str(idx) not in html, idx


# ---------- the list ----------


def test_every_access_via_has_a_section():
    assert {study_section(via) for via in StudyAccessVia} == set(StudySection)
    assert study_section(StudyAccessVia.OWNER) is StudySection.OWN_AND_SHARED
    assert study_section(StudyAccessVia.GRANT) is StudySection.OWN_AND_SHARED
    assert study_section(StudyAccessVia.PUBLIC) is StudySection.PUBLIC
    assert study_section(StudyAccessVia.ROLE) is StudySection.PUBLIC


async def test_the_signed_in_list_follows_the_cursor_and_lists_each_study_once(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)

    def pages(*, params, json, token):
        if params.get("after_study_idx") is None:
            rows = [summary_row("QS3", "owner", study_idx=30), public_row("QS2")]
            return _ok({"studies": rows, "next_after_study_idx": 7})
        assert params["after_study_idx"] == 7
        rows = [summary_row("QS1", "grant", study_idx=10, tier="viewer")]
        return _ok({"studies": rows, "next_after_study_idx": None})

    api_stub.answers[("GET", URL_STUDY_PREFIX)] = pages
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST)

    assert response.status_code == 200, response.text
    calls = api_stub.calls_to("GET", URL_STUDY_PREFIX)
    assert [call["params"] for call in calls] == [
        {"limit": STUDY_LIST_MAX_LIMIT},
        {"limit": STUDY_LIST_MAX_LIMIT, "after_study_idx": 7},
    ]
    assert all(call["token"] == SESSION_TOKEN for call in calls)
    main = _main(response.text)
    own = main.split('id="h-own"')[1].split('id="h-public"')[0]
    public = main.split('id="h-public"')[1]
    for handle in ("QS3", "QS1"):
        assert f'href="{PAGE_STUDY.format(handle=handle)}"' in own
    assert f'href="{PAGE_STUDY.format(handle="QS2")}"' in public
    for handle in ("QS1", "QS2", "QS3"):
        assert main.count(f'href="{PAGE_STUDY.format(handle=handle)}"') == 1
    # No cursor and no study_idx reaches the page: every link is a handle.
    hrefs = re.findall(r'href="(/study[^"]*)"', main)
    assert all(re.fullmatch(r"/study(/QS\d+)?", href) for href in hrefs), hrefs
    assert "after" not in main and ">30<" not in main and ">10<" not in main
    assert "Public studies" in public and "Public and other studies" not in public
    assert '<div lang="en-US">Title of QS3' in own
    assert_no_inline_style_or_script(response.text)


async def test_a_study_the_scan_answers_twice_is_the_500_page(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)

    def pages(*, params, json, token):
        if params.get("after_study_idx") is None:
            return _ok({"studies": [public_row("QS2")], "next_after_study_idx": 7})
        return _ok({"studies": [public_row("QS2")], "next_after_study_idx": None})

    api_stub.answers[("GET", URL_STUDY_PREFIX)] = pages
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST)
    assert response.status_code == 500


async def test_role_rows_head_the_second_section_public_and_other(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    rows = [public_row("QS2"), summary_row("QS5", "role", study_idx=50, tier="public")]
    api_stub.answers[("GET", URL_STUDY_PREFIX)] = _ok(
        {"studies": rows, "next_after_study_idx": None}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST)
    public = _main(response.text).split('id="h-public"')[1]
    assert "Public and other studies" in public
    assert "QS5" in public and "QS2" in public


@pytest.mark.parametrize(
    ("query", "params", "command"),
    [
        ("", {"limit": STUDY_LIST_MAX_LIMIT}, "qiita study list --min-tier public --all"),
        (
            "?min_tier=viewer",
            {"limit": STUDY_LIST_MAX_LIMIT, "min_tier": "viewer"},
            "qiita study list --min-tier viewer --all",
        ),
        (
            "?q=soil+water&min_tier=public",
            {"limit": STUDY_LIST_MAX_LIMIT, "q": "soil water"},
            "qiita study list --query &#39;soil water&#39; --min-tier public --all",
        ),
    ],
)
async def test_the_filter_and_search_set_the_scan_and_the_command(
    main_app, as_viewer, api_stub, query, params, command
):
    _signed_in(as_viewer, cli=True)
    api_stub.answers[("GET", URL_STUDY_PREFIX)] = _ok({"studies": [], "next_after_study_idx": None})
    async with client_for(main_app) as client:
        response = await client.get(f"{PAGE_STUDY_LIST}{query}")
    assert response.status_code == 200, response.text
    assert api_stub.calls_to("GET", URL_STUDY_PREFIX)[0]["params"] == params
    assert command in response.text
    # The filter keeps both sections.
    assert 'id="h-own"' in response.text and 'id="h-public"' in response.text


async def test_the_signed_in_list_carries_the_results_the_search_puts_in_place(
    main_app, as_viewer, api_stub
):
    """The search form, a status region outside the results, the results region
    with the count it announces (both sections), and, outside the results, each
    value the page carries from its address marked with the attribute it is in
    (`rendering.page_return_path`), for `study_search.js`."""
    _signed_in(as_viewer, cli=True)
    rows = [summary_row("QS3", "owner", study_idx=30), public_row("QS2"), public_row("QS1")]
    api_stub.answers[("GET", URL_STUDY_PREFIX)] = _ok(
        {"studies": rows, "next_after_study_idx": None}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST, params={QUERY_SEARCH: "soil"})
    main = _main(response.text)
    assert '<form id="study-search" class="toolbar" method="get"' in main
    status = '<div id="study-results-status" class="sr-only" role="status" aria-live="polite">'
    assert main.index(status) < main.index('<div id="study-results" data-announce="3 studies">')
    results = main.split('<div id="study-results"', 1)[1]
    assert 'id="h-own"' in results and 'id="h-public"' in results
    assert "qiita study list --query soil" in results
    script = asset_url(main_app.state.settings, "pages/study_search.js")
    assert f'<script src="{script}"></script>' in response.text
    here = return_path_to(PAGE_STUDY_LIST, f"{QUERY_SEARCH}=soil")
    marked = re.findall(r"<(input|a) [^>]*data-page-address=\"([a-z]+)\"[^>]*>", response.text)
    assert marked == [("input", "value"), ("input", "value"), ("a", "href")]
    assert return_fields(response.text) == {here}
    assert f'<a href="{sign_in_location(here)}" data-page-address="href">' in response.text
    assert "data-page-address" not in results
    # No other element carries the address: with the marked elements and the results
    # taken out, neither the return path nor its quoted form, as the sign-in link
    # carries it, is left.
    rest = re.sub(r"<(?:input|a) [^>]*data-page-address=[^>]*>", "", response.text)
    rest = rest.split('<div id="study-results"', 1)[0] + rest.split("</main>", 1)[1]
    quoted = sign_in_location(here).split("=", 1)[1]
    assert quoted != here
    for carried in (here, quoted):
        assert carried not in rest, carried


async def test_a_failed_scan_puts_the_reason_in_the_results_without_a_count(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_STUDY_PREFIX)] = ApiAnswer(
        status_code=503, body={"detail": "down"}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST)
    results = _main(response.text).split('<div id="study-results"', 1)[1]
    assert results.startswith(">")
    assert "The studies could not be read." in results and "down" in results


async def test_the_anonymous_list_has_no_search_to_put_in_place(main_app, api_stub):
    api_stub.answers[("GET", URL_STUDY_PUBLIC)] = _ok({"studies": [], "next_after": None})
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST)
    assert 'id="study-results' not in response.text
    assert "study_search.js" not in response.text


async def test_the_search_takes_the_longest_q_the_api_accepts(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_STUDY_PREFIX)] = _ok({"studies": [], "next_after_study_idx": None})
    longest = "x" * STUDY_LIST_MAX_QUERY_LENGTH
    async with client_for(main_app) as client:
        accepted = await client.get(PAGE_STUDY_LIST, params={QUERY_SEARCH: longest})
        refused = await client.get(PAGE_STUDY_LIST, params={QUERY_SEARCH: f"{longest}x"})
    assert accepted.status_code == 200, accepted.text
    assert f'maxlength="{STUDY_LIST_MAX_QUERY_LENGTH}"' in accepted.text
    assert refused.status_code == 422
    calls = api_stub.calls_to("GET", URL_STUDY_PREFIX)
    assert [call["params"].get("q") for call in calls] == [longest]


async def test_a_failed_scan_shows_the_servers_reason(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_STUDY_PREFIX)] = ApiAnswer(
        status_code=422, body={"detail": "bad query"}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST)
    assert response.status_code == 422
    assert "The studies could not be read." in response.text and "bad query" in response.text


@pytest.mark.parametrize("accepted", [None, False])
async def test_the_anonymous_list_reads_one_public_page_without_a_token(
    main_app, as_viewer, api_stub, accepted
):
    if accepted is not None:
        as_viewer(stub_session(accepted=accepted))
    api_stub.answers[("GET", URL_STUDY_PUBLIC)] = _ok(
        {"studies": [public_row("QS9"), public_row("QS8")], "next_after": "QS8"}
    )
    async with client_for(main_app) as client:
        first = await client.get(PAGE_STUDY_LIST)
        second = await client.get(f"{PAGE_STUDY_LIST}?after=QS8")

    assert first.status_code == 200, first.text
    calls = api_stub.calls_to("GET", URL_STUDY_PUBLIC)
    assert [call["params"] for call in calls] == [
        {"limit": PUBLIC_LIST_PAGE_SIZE},
        {"limit": PUBLIC_LIST_PAGE_SIZE, "after": "QS8"},
    ]
    assert all(call["token"] is None for call in calls)
    assert not api_stub.calls_to("GET", URL_STUDY_PREFIX)
    main = _main(first.text)
    assert f'href="{PAGE_STUDY_LIST}?after=QS8"' in main
    assert 'role="search"' not in main
    assert 'href="/study">First page' in _main(second.text)
    assert "data-requires-js" not in first.text


async def test_an_anonymous_cursor_no_public_study_holds_answers_404(main_app, api_stub):
    api_stub.answers[("GET", URL_STUDY_PUBLIC)] = ApiAnswer(
        status_code=404, body={"detail": "study QS7 not found"}
    )
    async with client_for(main_app) as client:
        response = await client.get(f"{PAGE_STUDY_LIST}?after=QS7")
    assert response.status_code == 404
    assert "study QS7 not found" in response.text
    assert 'href="/study">First page' in response.text


# ---------- one study ----------


@pytest.mark.parametrize(
    ("record_view", "signed_in", "reads", "expected"),
    [
        (StudyRecordView.PUBLIC, False, False, StudyPageView.PUBLIC),
        (StudyRecordView.PUBLIC, True, False, StudyPageView.PUBLIC),
        (StudyRecordView.PUBLIC, True, True, StudyPageView.READER),
        (StudyRecordView.SUMMARY, True, True, StudyPageView.READER),
        (StudyRecordView.FULL, True, True, StudyPageView.FULL),
    ],
)
def test_the_page_view_for_each_record_view(record_view, signed_in, reads, expected):
    assert study_page_view(record_view, signed_in=signed_in, reads_studies=reads) is expected


async def test_an_anonymous_visitor_gets_the_public_view_and_nothing_else(main_app, api_stub):
    _stub_study(api_stub, public_record())
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))

    assert response.status_code == 200, response.text
    record_call = api_stub.calls_to("GET", URL_STUDY_BY_HANDLE.format(handle=_HANDLE))[0]
    assert record_call["token"] is None
    main = _main(response.text)
    assert '<h1 lang="en-US">Soil of the &lt;b&gt;coast&lt;/b&gt;</h1>' in main
    assert '<p class="user-text" lang="en-US">An abstract.</p>' in main
    for absent in ('id="h-notice"', 'id="h-tickets"', 'id="h-access"', 'id="h-tk"'):
        assert absent not in main
    called = {(call["method"], call["url"]) for call in api_stub.calls}
    assert called == {("GET", URL_STUDY_BY_HANDLE.format(handle=_HANDLE))}
    assert "data-requires-js" not in response.text


@pytest.mark.parametrize("status", [401, 404])
async def test_a_refused_study_read_links_to_sign_in_only_on_a_401(
    main_app, as_viewer, api_stub, status
):
    """A 401 on the record read links to sign-in, back to this study's page; the
    header shows the session that the page route read, which may have ended since,
    so the header shows no sign-in link."""
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("GET", URL_STUDY_BY_HANDLE.format(handle=_HANDLE))] = ApiAnswer(
        status_code=status, body={"detail": "SERVER-TEXT"}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == status
    main = _main(response.text)
    assert '<span lang="en">SERVER-TEXT</span>' in main
    link = f'<a class="btn btn-primary" href="{URL_AUTH_LOGIN}?next=/study/{_HANDLE}">Sign in</a>'
    if status == 401:
        assert "<h1>Sign in to see this page</h1>" in main and link in main
        assert "Sign out" in response.text
    else:
        assert URL_AUTH_LOGIN not in main


async def test_a_signed_in_reader_without_study_read_gets_the_public_view(
    main_app, as_viewer, api_stub
):
    """The API answers a token without `study:read` a public study's public view;
    the page shows the public view too, not the reader's."""
    _signed_in(as_viewer)
    _stub_study(api_stub, public_record(), whoami=whoami_body(scopes=("self:profile",)))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    main = _main(response.text)
    assert 'id="h-notice"' not in main and 'id="h-tickets"' not in main
    assert not api_stub.calls_to("GET", URL_WORK_TICKET_LIST)


async def test_a_signed_in_reader_of_a_public_study_gets_the_notice_and_their_tickets(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer, cli=True)
    _stub_study(api_stub, public_record(), whoami=whoami_body(scopes=(Scope.STUDY_READ.value,)))
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(
        {"tickets": [ticket_body(81234)], "count": 1, "truncated": False}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))

    assert response.status_code == 200, response.text
    main = _main(response.text)
    notice = main.split('id="h-notice"')[1].split("</section>")[0]
    assert "Users of these data should share benefits &lt;script&gt;x&lt;/script&gt;." in notice
    tickets_call = api_stub.calls_to("GET", URL_WORK_TICKET_LIST)[0]
    assert tickets_call["params"] == {"study": _HANDLE, "limit": LIST_LIMIT}
    assert 'href="/ticket/81234"' in main.split('id="h-tickets"')[1]
    # A public record view has no study_idx, so no access list is read.
    assert not any("/access" in str(call["url"]) for call in api_stub.calls)
    assert f"qiita study get --study-export-id {_HANDLE}" in main
    assert f"qiita ticket list --study {_HANDLE} --limit {LIST_LIMIT}" in main


async def test_the_owner_gets_the_full_view_with_the_access_list_and_forms(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer, cli=True)
    _stub_study(api_stub, full_record(tk="used"))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))

    assert response.status_code == 200, response.text
    main = _main(response.text)
    access = main.split('id="h-access"')[1].split("</section>")[0]
    assert "grantee@example.org" in access and "owner@example.org" in access
    access_path = PAGE_STUDY_ACCESS.format(handle=_HANDLE)
    # The grant form, and change and remove on the viewer's row; the owner's own
    # admin row is one only wet_lab_admin+ may change (`policy`).
    assert access.count(f'action="{access_path}"') == 3
    assert f'name="{FIELD_EMAIL}" value="grantee@example.org"' in access
    assert f'name="{FIELD_EMAIL}" value="owner@example.org"' not in access
    tk = main.split('id="h-tk"')[1].split("</section>")[0]
    assert "Traditional knowledge was used" in tk and "owner@example.org" in tk
    assert f'action="{PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=_HANDLE)}"' in tk
    assert 'id="h-notice"' in main
    assert 'Owner</dt><dd translate="no">owner@example.org' in main
    assert f"qiita study access list --study-export-id {_HANDLE}" in main
    assert "--answer {used,not_used}" in main
    _no_idx(response.text)
    assert_no_inline_style_or_script(response.text)


async def test_a_reader_whom_the_access_list_refuses_sees_no_access_forms(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_study(
        api_stub,
        full_record(owner_idx=77),
        access=ApiAnswer(status_code=403, body={"detail": "listing study access requires"}),
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    main = _main(response.text)
    assert 'id="h-access"' not in main
    assert PAGE_STUDY_ACCESS.format(handle=_HANDLE) not in main
    # Not the owner: the answer is shown, without the form.
    assert 'id="h-tk"' in main
    assert PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=_HANDLE) not in main


async def test_the_notice_says_when_the_terms_cannot_be_read(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("GET", URL_TERMS)] = ApiAnswer(
        status_code=503, body={"detail": "terms unavailable; write to help@x"}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    notice = _main(response.text).split('id="h-notice"')[1].split("</section>")[0]
    assert "The notice for data users cannot be shown right now." in notice
    assert "terms unavailable; write to help@x" in notice


@pytest.mark.parametrize(
    ("status", "heading"), [(404, "Page not found"), (403, "You cannot see this page")]
)
async def test_a_study_the_api_does_not_show_is_its_error_page(
    main_app, as_viewer, api_stub, status, heading
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_STUDY_BY_HANDLE.format(handle=_HANDLE))] = ApiAnswer(
        status_code=status, body={"detail": f"study {_HANDLE}: refused"}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == status
    assert f"<h1>{heading}</h1>" in response.text
    assert f"study {_HANDLE}: refused" in response.text


# ---------- access changes ----------


def _post(client, path: str, fields: dict[str, str]):
    return client.post(path, data={CSRF_FORM_FIELD: SESSION_CSRF, **fields}, headers=_FORM)


@pytest.mark.parametrize(
    ("post_path", "fields"),
    [
        (
            PAGE_STUDY_ACCESS,
            {FIELD_ACTION: "grant", FIELD_EMAIL: "new@example.org", FIELD_TIER: "member"},
        ),
        (PAGE_STUDY_TRADITIONAL_KNOWLEDGE, {FIELD_ANSWER: "no"}),
    ],
    ids=["access", "traditional-knowledge"],
)
async def test_a_401_after_a_study_post_returns_to_the_study_page(
    main_app, as_viewer, api_stub, post_path, fields
):
    """The page answering a study post whose record read answers 401 links to
    sign-in, and its header forms return, to the study's page, which a GET reaches;
    the post's own path answers a GET with 405."""
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    record_url = URL_STUDY_BY_HANDLE.format(handle=_HANDLE)
    api_stub.answers[("GET", record_url)] = ApiAnswer(status_code=401, body={"detail": "x"})
    async with client_for(main_app) as client:
        response = await _post(client, post_path.format(handle=_HANDLE), fields)
        assert response.status_code == 401
        back = sign_in_next(response.text)
        assert back == PAGE_STUDY.format(handle=_HANDLE)
        assert return_fields(response.text) == {back}
        api_stub.answers[("GET", record_url)] = _ok(full_record())
        again = await client.get(back, follow_redirects=False)
        direct = await client.get(post_path.format(handle=_HANDLE), follow_redirects=False)
    assert again.status_code == 200
    assert direct.status_code == 405


async def test_a_study_post_whose_handle_is_a_dot_segment_returns_home(
    main_app, as_viewer, api_stub
):
    """A handle that decodes to `..` makes the study's page `/study/..`, which
    `safe_return_path` refuses, so the header forms return to the home page."""
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle="%2e%2e"),
            {FIELD_ACTION: "grant", FIELD_EMAIL: "new@example.org", FIELD_TIER: "member"},
        )
    assert return_fields(response.text) == {PAGE_HOME}


async def test_a_refused_grant_page_returns_its_header_forms_to_the_study(
    main_app, as_viewer, api_stub
):
    """The study page shown for a refused grant is the study's page: the header's
    forms return to it, not to the access path."""
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("POST", URL_STUDY_ACCESS.format(study_idx=_STUDY_IDX))] = ApiAnswer(
        status_code=409, body={"detail": "SERVER-REASON"}
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: "grant", FIELD_EMAIL: "new@example.org", FIELD_TIER: "member"},
        )
    assert response.status_code == 409
    assert return_fields(response.text) == {PAGE_STUDY.format(handle=_HANDLE)}


async def test_a_grant_sends_the_email_and_tier_and_comes_back_to_the_study(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    grant_url = URL_STUDY_ACCESS.format(study_idx=_STUDY_IDX)
    api_stub.answers[("POST", grant_url)] = ApiAnswer(status_code=201, body=access_rows()[1])
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: "grant", FIELD_EMAIL: "new@example.org", FIELD_TIER: "member"},
        )
    assert response.status_code == 303
    assert (
        response.headers["location"] == f"{PAGE_STUDY.format(handle=_HANDLE)}?notice=access_granted"
    )
    (call,) = api_stub.calls_to("POST", grant_url)
    assert call["json"] == {"email": "new@example.org", "access_tier": "member"}
    assert call["token"] == SESSION_TOKEN


@pytest.mark.parametrize(
    ("action", "method", "body"),
    [("change", "PATCH", {"access_tier": "member"}), ("revoke", "DELETE", None)],
)
async def test_a_change_or_revoke_finds_the_person_by_email_in_the_access_list(
    main_app, as_viewer, api_stub, action, method, body
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    target = URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=_STUDY_IDX, principal_idx=_GRANTEE_IDX)
    api_stub.answers[(method, target)] = _ok(access_rows()[1])
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: action, FIELD_EMAIL: "grantee@example.org", FIELD_TIER: "member"},
        )
    assert response.status_code == 303, response.text
    notice = {"change": "access_changed", "revoke": "access_revoked"}[action]
    assert response.headers["location"].endswith(f"?notice={notice}")
    (call,) = api_stub.calls_to(method, target)
    assert call["json"] == body


async def test_a_change_for_someone_not_in_the_list_is_refused_without_a_call(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: "revoke", FIELD_EMAIL: "nobody@example.org"},
        )
    assert response.status_code == 404
    assert "That person has no access to this study" in response.text
    assert not [call for call in api_stub.calls if call["method"] in ("PATCH", "DELETE")]


@pytest.mark.parametrize(
    ("status", "detail", "message"),
    [
        (
            409,
            f"that account already has 'viewer' access on study {_STUDY_IDX}; change the tier"
            " instead",
            "That person already has access to this study.",
        ),
        (403, "your access on this study cannot grant 'admin'", "does not allow this change"),
        (
            422,
            "no Qiita account uses that email; the person must log in to Qiita once",
            "No active Qiita account uses that email",
        ),
        (404, f"study {_STUDY_IDX} not found", "This study does not exist, or you cannot see it."),
    ],
)
async def test_a_refused_grant_shows_our_words_and_the_servers_with_the_handle(
    main_app, as_viewer, api_stub, status, detail, message
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("POST", URL_STUDY_ACCESS.format(study_idx=_STUDY_IDX))] = ApiAnswer(
        status_code=status, body={"detail": detail}
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: "grant", FIELD_EMAIL: "x@example.org", FIELD_TIER: "admin"},
        )
    assert response.status_code == status
    main = _main(response.text)
    assert message in main
    assert detail.replace(f"study {_STUDY_IDX}", f"study {_HANDLE}").replace("'", "&#39;") in main
    _no_idx(response.text)


async def test_a_refused_revoke_names_the_person_by_email(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    target = URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=_STUDY_IDX, principal_idx=_GRANTEE_IDX)
    api_stub.answers[("DELETE", target)] = ApiAnswer(
        status_code=404,
        body={"detail": f"principal {_GRANTEE_IDX} has no access row on study {_STUDY_IDX}"},
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: "revoke", FIELD_EMAIL: "grantee@example.org"},
        )
    assert response.status_code == 404
    assert f"grantee@example.org has no access row on study {_HANDLE}" in response.text
    _no_idx(response.text)


async def test_an_access_change_before_acceptance_goes_to_the_terms_prompt(
    main_app, as_viewer, api_stub
):
    as_viewer(stub_session(accepted=False))
    async with client_for(main_app) as client:
        response = await _post(
            client, PAGE_STUDY_ACCESS.format(handle=_HANDLE), {FIELD_ACTION: "grant"}
        )
    assert response.status_code == 303
    assert response.headers["location"] == terms_prompt_location(None)
    assert not api_stub.calls


# ---------- traditional knowledge ----------


async def test_the_owners_answer_is_put_and_the_page_comes_back(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    put_url = URL_STUDY_TRADITIONAL_KNOWLEDGE.format(study_idx=_STUDY_IDX)
    api_stub.answers[("PUT", put_url)] = _ok(full_record(tk="not_used"))
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=_HANDLE),
            {FIELD_ANSWER: "not_used"},
        )
    assert response.status_code == 303
    assert response.headers["location"].endswith("?notice=traditional_knowledge_saved")
    (call,) = api_stub.calls_to("PUT", put_url)
    assert call["json"] == {"answer": "not_used"}


async def test_a_refused_answer_shows_why(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record(owner_idx=77))
    api_stub.answers[("PUT", URL_STUDY_TRADITIONAL_KNOWLEDGE.format(study_idx=_STUDY_IDX))] = (
        ApiAnswer(
            status_code=403,
            body={
                "detail": f"only the owner of study {_STUDY_IDX} may answer its"
                " traditional-knowledge question"
            },
        )
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=_HANDLE),
            {FIELD_ANSWER: "used"},
        )
    assert response.status_code == 403
    assert "Only the study's owner can answer this question." in response.text
    assert f"only the owner of study {_HANDLE} may answer" in response.text
    _no_idx(response.text)


_TK_GLOSS = '<span lang="en">(traditional knowledge)</span>'


@pytest.mark.parametrize("language", ["en-US", "es-MX"])
async def test_the_es_mx_text_gives_the_english_term_marked_as_english(
    main_app, as_viewer, api_stub, language
):
    """The es-MX heading, answer, choices and question give "(traditional
    knowledge)" beside the Spanish term, marked `lang="en"`; an en-US page does not
    show it."""
    as_viewer(stub_session(profile={**_cli_profile(), "ui_language": language}))
    _stub_study(api_stub, full_record(tk="used"))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    tk = _main(response.text).split('id="h-tk"')[1].split("</section>")[0]
    if language == "en-US":
        assert "(traditional knowledge)" not in response.text
        assert ">Traditional knowledge</h2>" in tk
        return
    assert f">Conocimientos tradicionales {_TK_GLOSS}</h2>" in tk
    assert f"<p>Se usaron conocimientos tradicionales {_TK_GLOSS}" in tk
    assert f"> Se usaron conocimientos tradicionales {_TK_GLOSS}</label>" in tk
    assert f"> No se usaron conocimientos tradicionales {_TK_GLOSS}</label>" in tk
    assert f"<legend>¿Se usaron conocimientos tradicionales {_TK_GLOSS} asociados" in tk


@pytest.mark.parametrize("language", ["en-US", "es-MX"])
async def test_the_choose_refusal_gives_the_english_term_only_in_es_mx(
    main_app, as_viewer, api_stub, language
):
    as_viewer(stub_session(profile={**_cli_profile(), "ui_language": language}))
    _stub_study(api_stub, full_record())
    api_stub.answers[("PUT", URL_STUDY_TRADITIONAL_KNOWLEDGE.format(study_idx=_STUDY_IDX))] = (
        ApiAnswer(status_code=422, body={"detail": "answer must be used or not_used"})
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=_HANDLE),
            {FIELD_ANSWER: "used"},
        )
    assert response.status_code == 422
    if language == "en-US":
        assert "Choose whether traditional knowledge was used." in response.text
        assert "(traditional knowledge)" not in response.text
    else:
        assert f"Elige si se usaron conocimientos tradicionales {_TK_GLOSS}." in response.text


# Each message that carries the traditional-knowledge gloss.
_TK_MESSAGES = (
    "Traditional knowledge%(english_term)s",
    "Traditional knowledge was used%(english_term)s",
    "Traditional knowledge was not used%(english_term)s",
    "Was traditional knowledge%(english_term)s associated with this study's genetic"
    " resources used?",
    "Choose whether traditional knowledge%(english_term)s was used.",
)


class _Misspelled:
    """A catalog whose traditional-knowledge translations name `%(english_terms)s`."""

    def __init__(self, inner):
        self._inner = inner

    def gettext(self, message):
        text = self._inner.gettext(message)
        if message in _TK_MESSAGES:
            return text.replace("%(english_term)s", "%(english_terms)s")
        return text

    def ngettext(self, singular, plural, n):
        return self._inner.ngettext(singular, plural, n)


@pytest.fixture
def tk_catalog_broken(monkeypatch):
    """Make the es-MX catalog lack (`absent`) or misspell (`misspelled`) the
    traditional-knowledge translations; returns the setter."""
    real = i18n.load_translations

    def broken(case: str) -> None:
        def load(language):
            translations = real(language)
            if language is not UiLanguage.ES_MX:
                return translations
            if case == "absent":
                return dataclasses.replace(
                    translations, translated=translations.translated - set(_TK_MESSAGES)
                )
            return dataclasses.replace(
                translations, translations=_Misspelled(translations.translations)
            )

        monkeypatch.setattr(i18n, "load_translations", load)

    return broken


@pytest.mark.parametrize("case", ["absent", "misspelled"])
async def test_an_untranslated_tk_message_on_an_es_mx_page_gives_no_gloss(
    main_app, as_viewer, api_stub, tk_catalog_broken, case
):
    """Where the en-US text stands in for the translation, it names the term
    itself: the gloss is not added beside it."""
    for message in _TK_MESSAGES:
        assert message in i18n.load_translations(UiLanguage.ES_MX).translated, message
    tk_catalog_broken(case)
    as_viewer(stub_session(profile={**_cli_profile(), "ui_language": "es-MX"}))
    _stub_study(api_stub, full_record(tk="used"))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    assert "(traditional knowledge)" not in response.text
    tk = _main(response.text).split('id="h-tk"')[1].split("</section>")[0]
    assert '><span lang="en">Traditional knowledge</span></h2>' in tk
    assert '<span lang="en">Traditional knowledge was used</span>' in tk
    assert '<span lang="en">Traditional knowledge was not used</span>' in tk
    assert '<legend><span lang="en">Was traditional knowledge associated' in tk


@pytest.mark.parametrize("case", ["absent", "misspelled"])
async def test_an_untranslated_choose_refusal_on_an_es_mx_page_gives_no_gloss(
    main_app, as_viewer, api_stub, tk_catalog_broken, case
):
    tk_catalog_broken(case)
    as_viewer(stub_session(profile={**_cli_profile(), "ui_language": "es-MX"}))
    _stub_study(api_stub, full_record())
    api_stub.answers[("PUT", URL_STUDY_TRADITIONAL_KNOWLEDGE.format(study_idx=_STUDY_IDX))] = (
        ApiAnswer(status_code=422, body={"detail": "answer must be used or not_used"})
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=_HANDLE),
            {FIELD_ANSWER: "used"},
        )
    assert response.status_code == 422
    assert "(traditional knowledge)" not in response.text
    assert '<span lang="en">Choose whether traditional knowledge was used.</span>' in response.text


# ---------- handles, record bodies and the reader's standing ----------


async def _raw(app, method: str, path: str, body: bytes = b"") -> tuple[int, str]:
    """Send one request straight to the ASGI app, so a path such as `/study/..`
    reaches it as written (an HTTP client removes the dot segment first)."""
    sent: list[dict] = []
    headers = [(b"host", b"test")]
    if body:
        headers.append((b"content-type", b"application/x-www-form-urlencoded"))
        headers.append((b"content-length", str(len(body)).encode()))

    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "https",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": headers,
        "client": ("127.0.0.1", 1),
        "server": ("test", 443),
        "state": {},
    }
    await app(scope, receive, send)
    (start,) = [m for m in sent if m["type"] == "http.response.start"]
    text = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    return start["status"], text.decode()


@pytest.mark.parametrize("handle", ["..", ".", "QS", "QS4a", "study", "-1", "QS" + "9" * 30])
@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_a_handle_of_neither_form_is_404_before_any_api_call(
    main_app, as_viewer, api_stub, handle, method
):
    _signed_in(as_viewer)
    if method == "GET":
        path = PAGE_STUDY.format(handle=handle)
        body = b""
    else:
        path = PAGE_STUDY_ACCESS.format(handle=handle)
        body = f"{CSRF_FORM_FIELD}={SESSION_CSRF}&{FIELD_ACTION}=grant".encode()
    status, _ = await _raw(main_app, method, path, body)
    assert status == 404
    assert not api_stub.calls


async def test_a_classic_study_id_is_read_by_handle(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_STUDY_BY_HANDLE.format(handle="41"))] = _ok(public_record())
    api_stub.answers[("GET", URL_AUTH_WHOAMI)] = _ok(whoami_body(scopes=("self:profile",)))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle="41"))
    assert response.status_code == 200, response.text
    assert api_stub.calls_to("GET", URL_STUDY_BY_HANDLE.format(handle="41"))


@pytest.mark.parametrize(
    "body",
    [
        {"studies": [], "next_after_study_idx": None},
        {"view": "full", "export_entity_id": _HANDLE},
        {"view": "unknown", "export_entity_id": _HANDLE},
    ],
)
@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_a_record_body_that_is_not_a_study_record_is_the_502_page(
    main_app, as_viewer, api_stub, body, method
):
    _signed_in(as_viewer)
    api_stub.answers[("GET", URL_STUDY_BY_HANDLE.format(handle=_HANDLE))] = _ok(body)
    async with client_for(main_app) as client:
        if method == "GET":
            response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
        else:
            response = await _post(
                client,
                PAGE_STUDY_ACCESS.format(handle=_HANDLE),
                {FIELD_ACTION: "grant", FIELD_EMAIL: "x@example.org", FIELD_TIER: "viewer"},
            )
    assert response.status_code == 502
    assert not [call for call in api_stub.calls if call["method"] != "GET"]


def _access_rows_with(*extra: dict) -> list[dict]:
    return [*access_rows(), *extra]


def _row(principal_idx: int, email: str, tier: str) -> dict:
    return {
        "study_idx": _STUDY_IDX,
        "principal_idx": principal_idx,
        "email": email,
        "access_tier": tier,
        "granted_by_idx": _OWNER_IDX,
        "granted_at": "2026-11-06T10:00:00+00:00",
    }


_MEMBER_IDX = 55_502
_ADMIN_IDX = 55_503


def _forms_for(access: str, email: str) -> tuple[bool, bool]:
    """Whether the access section offers a change form and a remove form for `email`."""
    change = re.search(
        rf'value="change">\s*<input type="hidden" name="{FIELD_EMAIL}" value="{re.escape(email)}"',
        access,
    )
    revoke = re.search(
        rf'value="revoke">\s*<input type="hidden" name="{FIELD_EMAIL}" value="{re.escape(email)}"',
        access,
    )
    return change is not None, revoke is not None


def _grant_options(access: str) -> list[str]:
    grant = access.split('value="grant">', 1)[1].split("</form>", 1)[0]
    return re.findall(r'<option value="([a-z]+)"', grant)


@pytest.mark.parametrize(
    ("whoami", "owner_idx", "grant", "owner_row", "admin_row", "member_row"),
    [
        # The owner: an admin standing; admin rows are wet_lab_admin+'s to change.
        (
            whoami_body(),
            _OWNER_IDX,
            ["viewer", "member", "admin"],
            (False, False),
            (False, False),
            (True, True),
        ),
        # A study admin who is not the owner: the same.
        (
            whoami_body(principal_idx=_ADMIN_IDX),
            77,
            ["viewer", "member", "admin"],
            (False, False),
            (False, False),
            (True, True),
        ),
        # A study member: grants member and viewer only, no admin row to change.
        (
            whoami_body(principal_idx=_MEMBER_IDX),
            77,
            ["viewer", "member"],
            (False, False),
            (False, False),
            (True, True),
        ),
        # wet_lab_admin with no row: every row and tier.
        (
            whoami_body(principal_idx=99_999, role="wet_lab_admin"),
            77,
            ["viewer", "member", "admin"],
            (True, True),
            (True, True),
            (True, True),
        ),
    ],
    ids=["owner", "study-admin", "study-member", "wet-lab-admin"],
)
async def test_the_access_forms_offer_only_what_the_readers_standing_allows(
    main_app, as_viewer, api_stub, whoami, owner_idx, grant, owner_row, admin_row, member_row
):
    _signed_in(as_viewer)
    rows = _access_rows_with(
        _row(_MEMBER_IDX, "member@example.org", "member"),
        _row(_ADMIN_IDX, "admin@example.org", "admin"),
    )
    _stub_study(api_stub, full_record(owner_idx=owner_idx), access=_ok(rows), whoami=whoami)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    access = _main(response.text).split('id="h-access"')[1].split("</section>")[0]
    assert _grant_options(access) == grant
    assert _forms_for(access, "owner@example.org") == owner_row
    assert _forms_for(access, "admin@example.org") == admin_row
    assert _forms_for(access, "member@example.org") == member_row
    # Each change form offers only the tiers the standing may set the row to.
    for email in ("member@example.org", "grantee@example.org"):
        form = access.split(f'name="{FIELD_EMAIL}" value="{email}"', 1)[1].split("</form>", 1)[0]
        assert re.findall(r'<option value="([a-z]+)"', form) == grant


async def test_an_unread_whoami_lists_access_without_forms(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("GET", URL_AUTH_WHOAMI)] = ApiAnswer(status_code=503, body=None)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    access = _main(response.text).split('id="h-access"')[1].split("</section>")[0]
    assert "grantee@example.org" in access
    assert PAGE_STUDY_ACCESS.format(handle=_HANDLE) not in access


def test_the_page_derives_standings_as_the_policy_does():
    """The page's standing (`policy.standing_from`) is the one the routes use
    (`policy.standing_of`), for each role, owner and row tier."""
    from qiita_control_plane.auth.principal import HumanUser
    from qiita_control_plane.repositories.study_access import CallerStudyAccessRow

    for role in SystemRole:
        for owner in (True, False):
            for tier in (None, *policy.STORABLE_ACCESS_TIERS):
                caller = HumanUser(
                    principal_idx=5,
                    email="x@example.org",
                    system_role=role,
                    scopes=frozenset(),
                    profile_complete=True,
                    disabled=False,
                    retired=False,
                )
                row = CallerStudyAccessRow(
                    owner_idx=5 if owner else 6, access_tier=tier, default_tier=policy.Tier.MEMBER
                )
                assert policy.standing_of(caller, row) == policy.standing_from(
                    staff=policy.is_staff_role(role), owner=owner, access_tier=tier
                )


# ---------- read failures and guards ----------


async def test_an_access_list_failure_shows_the_reason_with_the_handle(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_study(
        api_stub,
        full_record(),
        access=ApiAnswer(status_code=404, body={"detail": f"study {_STUDY_IDX} not found"}),
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    access = _main(response.text).split('id="h-access"')[1].split("</section>")[0]
    assert "The access list could not be read." in access
    assert f"study {_HANDLE} not found" in access
    assert PAGE_STUDY_ACCESS.format(handle=_HANDLE) not in access
    _no_idx(response.text)


async def test_an_access_list_failure_without_a_reason_shows_the_catalog_message(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record(), access=ApiAnswer(status_code=500, body=None))
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    access = _main(response.text).split('id="h-access"')[1].split("</section>")[0]
    assert "The server answered with status 500 and no explanation." in access


async def test_a_ticket_list_failure_shows_the_reason(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = ApiAnswer(
        status_code=503, body={"detail": "tickets are resting"}
    )
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    tickets = _main(response.text).split('id="h-tickets"')[1].split("</section>")[0]
    assert "The tickets could not be read." in tickets and "tickets are resting" in tickets


_UNREADABLE = "The server answered, but not in a form this page can read."


@pytest.mark.parametrize(
    "body",
    [None, {"unexpected": 1}, {"tickets": [{"unexpected": 1}], "count": 1, "truncated": False}],
)
async def test_a_ticket_list_body_the_page_cannot_use_fails_only_its_section(
    main_app, as_viewer, api_stub, caplog, body
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("GET", URL_WORK_TICKET_LIST)] = _ok(body)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    main = _main(response.text)
    tickets = main.split('id="h-tickets"')[1].split("</section>")[0]
    assert "The tickets could not be read." in tickets and _UNREADABLE in tickets
    assert "grantee@example.org" in main.split('id="h-access"')[1]
    assert "Users of these data should share benefits" in main
    if body is not None:
        assert "WorkTicketListResponse" in caplog.text


@pytest.mark.parametrize("body", [None, {"version": "v1", "terms_url": "https://x/terms"}])
async def test_a_terms_body_the_page_cannot_use_fails_only_the_notice(
    main_app, as_viewer, api_stub, caplog, body
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("GET", URL_TERMS)] = _ok(body)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    main = _main(response.text)
    notice = main.split('id="h-notice"')[1].split("</section>")[0]
    assert "The notice for data users cannot be shown right now." in notice
    assert _UNREADABLE in notice
    assert 'id="h-tickets"' in main and "grantee@example.org" in main
    if body is not None:
        assert "TermsResponse" in caplog.text


@pytest.mark.parametrize("body", [None, {"studies": [{"unexpected": 1}]}])
@pytest.mark.parametrize("signed_in", [True, False])
async def test_a_study_list_body_the_page_cannot_use_is_the_502_page(
    main_app, as_viewer, api_stub, body, signed_in
):
    if signed_in:
        _signed_in(as_viewer)
    api_stub.answers[("GET", URL_STUDY_PREFIX if signed_in else URL_STUDY_PUBLIC)] = _ok(body)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY_LIST)
    assert response.status_code == 502
    assert "<h1>Something went wrong</h1>" in response.text


# An access row whose email is the one value the log must not carry.
_UNREADABLE_ACCESS = [{"unexpected": 1}, {"email": "leaky@example.org", "access_tier": 7}]


@pytest.mark.parametrize("body", [None, _UNREADABLE_ACCESS])
async def test_an_access_list_body_the_page_cannot_use_fails_only_its_section(
    main_app, as_viewer, api_stub, caplog, body
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    api_stub.answers[("GET", URL_STUDY_ACCESS.format(study_idx=_STUDY_IDX))] = _ok(body)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    main = _main(response.text)
    access = main.split('id="h-access"')[1].split("</section>")[0]
    assert "The access list could not be read." in access and _UNREADABLE in access
    assert "<form" not in access
    assert "Users of these data should share benefits" in main
    assert 'id="h-tickets"' in main
    assert "StudyAccessResponse" in caplog.text
    assert "leaky@example.org" not in caplog.text


@pytest.mark.parametrize(
    ("record", "view_marker"),
    [(full_record, 'id="h-access"'), (public_record, None)],
)
async def test_a_whoami_body_the_page_cannot_use_leaves_the_reader_no_standing(
    main_app, as_viewer, api_stub, caplog, record, view_marker
):
    _signed_in(as_viewer)
    _stub_study(api_stub, record(), whoami={"kind": "human", "email": "leaky@example.org"})
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    main = _main(response.text)
    # No standing: no form to grant, change or revoke access.
    assert f'action="{PAGE_STUDY_ACCESS.format(handle=_HANDLE)}"' not in main
    if view_marker is None:
        # A public record with whoami unread: the public view, as for a failed whoami.
        assert 'id="h-notice"' not in main and 'id="h-tickets"' not in main
    else:
        assert view_marker in main and "grantee@example.org" in main
    assert "whoami for a study page" in caplog.text
    assert "leaky@example.org" not in caplog.text


async def test_a_refused_grant_keeps_its_refusal_when_the_access_list_is_unreadable(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record(), access=_ok(_UNREADABLE_ACCESS))
    api_stub.answers[("POST", URL_STUDY_ACCESS.format(study_idx=_STUDY_IDX))] = ApiAnswer(
        status_code=409, body={"detail": "the access list changed while the grant ran"}
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: "grant", FIELD_EMAIL: "x@example.org", FIELD_TIER: "member"},
        )
    assert response.status_code == 409
    main = _main(response.text)
    assert "That person already has access to this study." in main
    assert "the access list changed while the grant ran" in main
    access = main.split('id="h-access"')[1].split("</section>")[0]
    assert "The access list could not be read." in access and _UNREADABLE in access


@pytest.mark.parametrize("action", ["change", "revoke"])
async def test_a_change_whose_access_list_is_unreadable_is_refused_without_a_call(
    main_app, as_viewer, api_stub, action
):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record(), access=_ok(_UNREADABLE_ACCESS))
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: action, FIELD_EMAIL: "grantee@example.org", FIELD_TIER: "member"},
        )
    assert response.status_code == 502
    main = _main(response.text)
    assert "<h1>Something went wrong</h1>" not in main
    assert "The access list could not be read, so the access was not changed." in main
    assert main.count(_UNREADABLE) == 1  # the access section
    assert not [call for call in api_stub.calls if call["method"] != "GET"]


async def test_a_failed_whoami_on_a_public_study_gives_the_public_view(
    main_app, as_viewer, api_stub
):
    _signed_in(as_viewer)
    _stub_study(api_stub, public_record())
    api_stub.answers[("GET", URL_AUTH_WHOAMI)] = ApiAnswer(status_code=500, body=None)
    async with client_for(main_app) as client:
        response = await client.get(PAGE_STUDY.format(handle=_HANDLE))
    assert response.status_code == 200, response.text
    main = _main(response.text)
    assert 'id="h-notice"' not in main and 'id="h-tickets"' not in main
    assert not api_stub.calls_to("GET", URL_WORK_TICKET_LIST)


async def test_a_cursor_that_does_not_move_down_is_the_500_page(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)

    def pages(*, params, json, token):
        if params.get("after_study_idx") is None:
            return _ok({"studies": [public_row("QS3")], "next_after_study_idx": 7})
        return _ok({"studies": [public_row("QS2")], "next_after_study_idx": 7})

    api_stub.answers[("GET", URL_STUDY_PREFIX)] = pages
    async with client_for(main_app, raise_app_exceptions=False) as client:
        response = await client.get(PAGE_STUDY_LIST)
    assert response.status_code == 500
    assert len(api_stub.calls_to("GET", URL_STUDY_PREFIX)) == 2


@pytest.mark.parametrize(
    ("path", "fields"),
    [
        (PAGE_STUDY_ACCESS, {FIELD_ACTION: "grant", FIELD_EMAIL: "x@example.org"}),
        (PAGE_STUDY_TRADITIONAL_KNOWLEDGE, {FIELD_ANSWER: "used"}),
    ],
)
async def test_a_post_on_a_public_record_view_is_403_without_a_write(
    main_app, as_viewer, api_stub, path, fields
):
    _signed_in(as_viewer)
    _stub_study(api_stub, public_record(), whoami=whoami_body(scopes=("self:profile",)))
    async with client_for(main_app) as client:
        response = await _post(client, path.format(handle=_HANDLE), fields)
    assert response.status_code == 403
    assert not [call for call in api_stub.calls if call["method"] != "GET"]


async def test_an_unknown_action_is_the_422_page_without_a_call(main_app, as_viewer, api_stub):
    _signed_in(as_viewer)
    _stub_study(api_stub, full_record())
    async with client_for(main_app) as client:
        response = await _post(
            client, PAGE_STUDY_ACCESS.format(handle=_HANDLE), {FIELD_ACTION: "promote"}
        )
    assert response.status_code == 422
    assert not api_stub.calls


@pytest.mark.parametrize("language", ["en-US", "es-MX"])
async def test_a_person_the_page_cannot_name_is_a_person_in_the_servers_text(
    main_app, as_viewer, api_stub, language
):
    """A `principal <idx>` the access list does not name becomes the English words
    "a person" inside the server's untranslated sentence, in every page language, so
    no idx reaches the page."""
    as_viewer(stub_session(profile={**_cli_profile(), "ui_language": language}))
    _stub_study(api_stub, full_record())
    target = URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=_STUDY_IDX, principal_idx=_GRANTEE_IDX)
    unknown = 66_601
    api_stub.answers[("DELETE", target)] = ApiAnswer(
        status_code=409, body={"detail": f"principal {unknown} changed the row first"}
    )
    async with client_for(main_app) as client:
        response = await _post(
            client,
            PAGE_STUDY_ACCESS.format(handle=_HANDLE),
            {FIELD_ACTION: "revoke", FIELD_EMAIL: "grantee@example.org"},
        )
    assert response.status_code == 409
    assert f'<html lang="{language}"' in response.text
    assert (
        '<pre class="server-text" lang="en">a person changed the row first</pre>' in response.text
    )
    assert str(unknown) not in response.text


def test_every_tier_has_a_word():
    assert set(TIER_WORDS) == set(Tier)
