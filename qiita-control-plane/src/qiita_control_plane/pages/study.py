"""The study pages, each reading the API in process.

  - `GET /study`: the studies the reader may read. A signed-in user who has
    accepted the terms gets one scan of `GET /study`, its cursor followed to the end
    inside the request (so no cursor reaches a URL), split by each row's
    `access_via` into their own and shared studies and the public ones
    (`study_view.study_section`), with a search box and an access filter. Anyone
    else gets one page of `GET /study/public`, read without a token, and a link to
    the next page by the API's handle cursor (`?after=QS<n>`).
  - `GET /study/{handle}`: one study by its handle (`QS<n>`) or a classic study id,
    in the view `study_view.study_page_view` picks; a study the API does not show
    the reader answers the API's status as an error page.
  - `POST /study/{handle}/access`: grant, change or revoke someone's access. The
    person is named by email, in a form field: a grant sends it to the API, as
    `qiita study access grant --email` does; a change or revoke finds the person's
    row in the study's access list by it, so no `principal_idx` reaches the page.
  - `POST /study/{handle}/traditional-knowledge`: the owner's answer
    (`PUT /study/{study_idx}/traditional-knowledge`).

A refused change renders the study page with the refusal and the API's status, the
server's reason beside our words with the study's idx written as its handle and a
person's idx as their email (`study_view.public_server_text`). Each POST passes the
pages' CSRF check (`pages.csrf`) before its handler runs. The page's reads (the
record, the access list, the tickets, the notice) are separate calls; each section
renders from its own answer, and a form shown from one read is refused by its route
if the study changed since.
"""

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, assert_never
from urllib.parse import quote

from fastapi import Query
from markupsafe import Markup
from pydantic import Field, TypeAdapter
from qiita_common.api_paths import (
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
from qiita_common.auth_constants import Scope
from qiita_common.models import (
    STORABLE_ACCESS_TIERS,
    STUDY_LIST_MAX_LIMIT,
    StudyAccessResponse,
    StudyAccessVia,
    StudyPublicListResponse,
    StudyPublicSummary,
    StudyRecordPublic,
    StudyRecordSummary,
    StudyRecordView,
    StudyResponse,
    StudySummary,
    StudySummaryListResponse,
    TermsResponse,
    Tier,
    TraditionalKnowledgeAnswer,
    WhoAmIHumanResponse,
    WhoAmIResponse,
    names_a_study_form,
)
from qiita_common.models.work_ticket import WorkTicketListResponse
from qiita_common.page_paths import (
    PAGE_STUDY,
    PAGE_STUDY_ACCESS,
    PAGE_STUDY_LIST,
    PAGE_STUDY_TRADITIONAL_KNOWLEDGE,
)
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from ..auth import study_access_policy as policy
from .access import PageAccess
from .api_client import ApiAnswer, UnreadableAnswer, call_api, read_body
from .errors import render_api_error_page, render_error_page
from .formatting import template_helpers
from .forms import read_page_form
from .i18n import page_text
from .markdown import render_markdown
from .refusal import Refusal
from .rendering import failed_read_status, render_page, render_read_error, set_form_page
from .routing import page_router
from .session import cached_viewer
from .study_view import (
    AccessChange,
    StudyPageView,
    StudySection,
    access_refusal,
    access_row_missing_refusal,
    min_tier_option,
    public_server_text,
    study_commands,
    study_list_command,
    study_page_view,
    study_section,
    tier_label,
    tier_option,
    traditional_knowledge_gloss,
    traditional_knowledge_label,
    traditional_knowledge_refusal,
)
from .ticket_data import TicketRow, ticket_rows
from .ticket_view import LIST_LIMIT

_log = logging.getLogger(__name__)

router = page_router(PageAccess.PUBLIC)
signed_in_router = page_router(PageAccess.SIGNED_IN)

# The rows one anonymous page of the list reads (`GET /study/public`'s `limit`).
PUBLIC_LIST_PAGE_SIZE = 100

# The list's query parameters: the search, the access filter, and the anonymous
# list's cursor, a study handle.
QUERY_SEARCH = "q"
QUERY_MIN_TIER = "min_tier"
QUERY_AFTER = "after"
# `GET /study`'s longest `q`.
_MAX_SEARCH_LENGTH = 200

# The query parameter a POST's redirect opens the study page with.
QUERY_NOTICE = "notice"

# The access form's fields beside the CSRF value.
FIELD_ACTION = "action"
FIELD_EMAIL = "email"
FIELD_TIER = "tier"
# The traditional-knowledge form's field.
FIELD_ANSWER = "answer"

# csrf_token, action, email, tier, with room for one more.
_MAX_ACCESS_FIELDS = 5
# csrf_token, answer, with room for one more.
_MAX_ANSWER_FIELDS = 3

_ACCESS_LIST = TypeAdapter(list[StudyAccessResponse])
_STUDY_LIST = TypeAdapter(StudySummaryListResponse)
_PUBLIC_STUDY_LIST = TypeAdapter(StudyPublicListResponse)
_TICKET_LIST = TypeAdapter(WorkTicketListResponse)
_TERMS = TypeAdapter(TermsResponse)


class StudyNotice(StrEnum):
    ACCESS_GRANTED = "access_granted"
    ACCESS_CHANGED = "access_changed"
    ACCESS_REVOKED = "access_revoked"
    TRADITIONAL_KNOWLEDGE_SAVED = "traditional_knowledge_saved"


def _notice_text(notice: StudyNotice | None) -> Markup | None:
    match notice:
        case None:
            return None
        case StudyNotice.ACCESS_GRANTED:
            return page_text("Access was given.")
        case StudyNotice.ACCESS_CHANGED:
            return page_text("Access was changed.")
        case StudyNotice.ACCESS_REVOKED:
            return page_text("Access was removed.")
        case StudyNotice.TRADITIONAL_KNOWLEDGE_SAVED:
            return page_text("Your answer was recorded.")
    assert_never(notice)


def _change_notice(change: AccessChange) -> StudyNotice:
    match change:
        case AccessChange.GRANT:
            return StudyNotice.ACCESS_GRANTED
        case AccessChange.CHANGE:
            return StudyNotice.ACCESS_CHANGED
        case AccessChange.REVOKE:
            return StudyNotice.ACCESS_REVOKED
    assert_never(change)


def study_href(handle: str) -> str:
    return PAGE_STUDY.format(handle=handle)


def _token(request: Request) -> str | None:
    return cached_viewer(request).api_token


# ---------- the list ----------


@dataclass(frozen=True)
class StudyRow:
    handle: str
    href: str
    title: str
    alias: str | None
    accession: str | None
    # The reader's own tier, shown only on the signed-in list.
    tier: Markup | None
    # None on a public-view row, which carries no `updated_at`.
    updated_at: datetime | None


def _row(study: StudySummary | StudyPublicSummary, *, signed_in: bool) -> StudyRow:
    return StudyRow(
        handle=study.export_entity_id,
        href=study_href(study.export_entity_id),
        title=study.title,
        alias=study.alias,
        accession=study.ena_study_accession or study.bioproject_accession,
        tier=tier_label(study.caller_tier) if signed_in else None,
        updated_at=study.updated_at if isinstance(study, StudySummary) else None,
    )


async def _scan_studies(
    request: Request, *, min_tier: Tier, query: str | None
) -> list[StudySummary | StudyPublicSummary] | ApiAnswer:
    """Every study `GET /study` answers the reader, its cursor followed to the end,
    or the first answer that failed. The default filter (public) sends no
    `min_tier`, as the page's default lists everything the reader may read."""
    params: dict[str, Any] = {"limit": STUDY_LIST_MAX_LIMIT}
    if min_tier is not Tier.PUBLIC:
        params["min_tier"] = min_tier.value
    if query:
        params["q"] = query
    studies: list[StudySummary | StudyPublicSummary] = []
    seen: set[str] = set()
    cursor: int | None = None
    while True:
        answer = await call_api(
            request,
            "GET",
            URL_STUDY_PREFIX,
            token=_token(request),
            params={**params, "after_study_idx": cursor} if cursor is not None else params,
        )
        if not answer.ok:
            return answer
        page = read_body(answer, _STUDY_LIST)
        for study in page.studies:
            if study.export_entity_id in seen:
                raise RuntimeError(
                    f"GET /study answered {study.export_entity_id} twice in one scan"
                )
            seen.add(study.export_entity_id)
            studies.append(study)
        following = page.next_after_study_idx
        if following is None:
            return studies
        if cursor is not None and following >= cursor:
            # The list runs highest study first, so each cursor is lower than the last.
            raise RuntimeError(f"GET /study's cursor did not move down: {cursor} then {following}")
        cursor = following


def _search_value(raw: str | None) -> str | None:
    return raw.strip() or None if raw is not None else None


async def _signed_in_list(request: Request, min_tier: Tier, query: str | None) -> HTMLResponse:
    context: dict[str, object] = {
        **template_helpers(),
        "nav_current": PAGE_STUDY_LIST,
        "show_cli": cached_viewer(request).shows_cli_commands,
        "signed_in_list": True,
        "query_search": QUERY_SEARCH,
        "query_min_tier": QUERY_MIN_TIER,
        "search": query or "",
        "min_tier": min_tier,
        "tiers": [(tier, min_tier_option(tier)) for tier in Tier],
        "max_search_length": _MAX_SEARCH_LENGTH,
        "commands": [study_list_command(min_tier, query)],
    }
    scanned = await _scan_studies(request, min_tier=min_tier, query=query)
    if isinstance(scanned, ApiAnswer):
        return await render_read_error(request, "study_list.html", context, scanned)
    sections: dict[StudySection, list[StudyRow]] = {section: [] for section in StudySection}
    for study in scanned:
        sections[study_section(study.access_via)].append(_row(study, signed_in=True))
    return await render_page(
        request,
        "study_list.html",
        {
            **context,
            "read_error": None,
            "own_rows": sections[StudySection.OWN_AND_SHARED],
            "public_rows": sections[StudySection.PUBLIC],
            # wet_lab_admin+ read studies through their role too; the section that
            # lists them says so (the CLI's words).
            "public_includes_role": any(
                study.access_via is StudyAccessVia.ROLE for study in scanned
            ),
        },
    )


async def _public_list(request: Request, after: str | None) -> HTMLResponse:
    params: dict[str, Any] = {"limit": PUBLIC_LIST_PAGE_SIZE}
    if after is not None:
        params[QUERY_AFTER] = after
    answer = await call_api(request, "GET", URL_STUDY_PUBLIC, params=params)
    context: dict[str, object] = {
        **template_helpers(),
        "nav_current": PAGE_STUDY_LIST,
        "show_cli": False,
        "signed_in_list": False,
        "commands": [],
        "first_page_href": PAGE_STUDY_LIST if after is not None else None,
    }
    if not answer.ok:
        return await render_read_error(
            request, "study_list.html", {**context, "public_rows": []}, answer
        )
    page = read_body(answer, _PUBLIC_STUDY_LIST)
    return await render_page(
        request,
        "study_list.html",
        {
            **context,
            "read_error": None,
            "public_rows": [_row(study, signed_in=False) for study in page.studies],
            "next_href": (
                f"{PAGE_STUDY_LIST}?{QUERY_AFTER}={quote(page.next_after)}"
                if page.next_after is not None
                else None
            ),
        },
    )


@router.get(PAGE_STUDY_LIST, response_class=HTMLResponse)
async def study_list(
    request: Request,
    search: str | None = Query(None, alias=QUERY_SEARCH, max_length=_MAX_SEARCH_LENGTH),
    min_tier: Tier = Query(Tier.PUBLIC, alias=QUERY_MIN_TIER),
    after: str | None = Query(None, alias=QUERY_AFTER),
) -> Response:
    if cached_viewer(request).signed_in:
        return await _signed_in_list(request, min_tier, _search_value(search))
    return await _public_list(request, after)


# ---------- one study ----------


@dataclass(frozen=True)
class AccessRow:
    email: str | None
    tier: Tier
    granted_at: datetime
    # The tiers the change form offers (`policy.can_change_tier`), empty when the
    # reader may not change this row; whether the reader may remove it
    # (`policy.can_revoke`). Neither form shows for a row without an email.
    change_tiers: list[tuple[Tier, str]]
    revocable: bool


@dataclass(frozen=True)
class StudyPage:
    """The study page's context, and what a POST needs from its reads."""

    context: dict[str, object]
    handle: str
    study_idx: int | None


StudyRecord = StudyResponse | StudyRecordSummary | StudyRecordPublic
_STUDY_RECORD: TypeAdapter[StudyRecord] = TypeAdapter(
    Annotated[StudyRecord, Field(discriminator="view")]
)
_WHOAMI: TypeAdapter[WhoAmIResponse] = TypeAdapter(WhoAmIResponse)


async def _whoami(request: Request) -> WhoAmIHumanResponse | None:
    """The signed-in reader's `GET /auth/whoami`, or None when the read failed or
    its body could not be read (the page then shows what needs no scope or role: the
    public view, no access forms)."""
    answer = await call_api(request, "GET", URL_AUTH_WHOAMI, token=_token(request))
    if not answer.ok:
        _log.warning("whoami for a study page answered %s", answer.status_code)
        return None
    try:
        who = read_body(answer, _WHOAMI)
    except UnreadableAnswer:
        _log.exception("whoami for a study page")
        return None
    if not isinstance(who, WhoAmIHumanResponse):
        raise RuntimeError(f"whoami for a browser session answered a {who.kind} principal")
    return who


async def _read_record(request: Request, handle: str) -> StudyRecord | Response:
    """The study `handle` names, in the view the API gives the reader; or the error
    page: 404 for a value that is neither a study handle nor a classic study id
    (before any API call, so a path segment such as `..` never reaches a URL), the
    API's status for a study it does not show the reader. A body that is not a study
    record raises `UnreadableAnswer`."""
    if not names_a_study_form(handle):
        return await render_error_page(request, 404)
    answer = await call_api(
        request,
        "GET",
        URL_STUDY_BY_HANDLE.format(handle=quote(handle, safe="")),
        token=_token(request),
    )
    if not answer.ok:
        return await render_api_error_page(request, answer)
    return read_body(answer, _STUDY_RECORD)


async def _read_access(request: Request, study_idx: int) -> ApiAnswer:
    return await call_api(
        request, "GET", URL_STUDY_ACCESS.format(study_idx=study_idx), token=_token(request)
    )


async def _read_tickets(request: Request, handle: str) -> tuple[list[TicketRow], Markup | None]:
    """The study's tickets, or the section's message when they could not be read."""
    answer = await call_api(
        request,
        "GET",
        URL_WORK_TICKET_LIST,
        token=_token(request),
        params={"study": handle, "limit": LIST_LIMIT},
    )
    if not answer.ok:
        return [], answer.error_message()
    try:
        listing = read_body(answer, _TICKET_LIST)
    except UnreadableAnswer:
        _log.exception("the ticket list of study %s", handle)
        return [], answer.error_message()
    return await ticket_rows(request, listing.tickets), None


async def _read_notice(request: Request) -> tuple[Markup | None, Markup | None]:
    """The notice for data users from the terms route (the terms file's notice
    section, its only home), rendered, or the reason it could not be read."""
    answer = await call_api(request, "GET", URL_TERMS)
    if not answer.ok:
        return None, answer.error_message()
    try:
        terms = read_body(answer, _TERMS)
    except UnreadableAnswer:
        _log.exception("the terms for the notice on a study page")
        return None, answer.error_message()
    return render_markdown(terms.data_user_notice), None


def _emails(rows: list[StudyAccessResponse]) -> dict[int, str]:
    return {row.principal_idx: row.email for row in rows if row.email is not None}


def _standing(
    who: WhoAmIHumanResponse | None, record: StudyRecord, rows: list[StudyAccessResponse]
) -> policy.Standing:
    """The reader's standing on the study (`policy.standing_from`), from their role,
    the record's owner and their own row in the access list. `Standing.NONE` when
    whoami could not be read, so the page offers no change it cannot vouch for."""
    if who is None:
        return policy.Standing.NONE
    own = [row for row in rows if row.principal_idx == who.principal_idx]
    return policy.standing_from(
        staff=policy.is_staff_role(who.system_role),
        owner=isinstance(record, StudyResponse) and record.owner_idx == who.principal_idx,
        access_tier=own[0].access_tier if own else None,
    )


def _access_row(row: StudyAccessResponse, standing: policy.Standing) -> AccessRow:
    return AccessRow(
        email=row.email,
        tier=row.access_tier,
        granted_at=row.granted_at,
        change_tiers=[
            (tier, tier_option(tier))
            for tier in Tier
            if tier in STORABLE_ACCESS_TIERS
            and policy.can_change_tier(standing, current=row.access_tier, new=tier)
        ],
        revocable=policy.can_revoke(standing, row.access_tier),
    )


async def _study_page(request: Request, handle: str) -> StudyPage | Response:
    """The study page's context, or the error page `_read_record` answers. Each other
    read that fails, or answers a body the page cannot read, costs only its section:
    tickets, notice and access show their message. An unread whoami (None from
    `_whoami`) gives a public record the public view, without tickets or the notice,
    and otherwise leaves the reader no standing (`_standing`)."""
    viewer = cached_viewer(request)
    record = await _read_record(request, handle)
    if isinstance(record, Response):
        return record
    public_handle = record.export_entity_id
    study_idx = getattr(record, "study_idx", None)
    who: WhoAmIHumanResponse | None = None
    if viewer.signed_in and record.view is StudyRecordView.PUBLIC:
        who = await _whoami(request)
        reads_studies = who is not None and Scope.STUDY_READ.value in who.scopes
    else:
        reads_studies = viewer.signed_in
    view = study_page_view(record.view, signed_in=viewer.signed_in, reads_studies=reads_studies)

    tickets: list[TicketRow] = []
    tickets_error = notice = notice_error = None
    access_rows: list[StudyAccessResponse] | None = None
    access_error = None
    if view is not StudyPageView.PUBLIC:
        reads: list[Any] = [_read_tickets(request, public_handle), _read_notice(request)]
        if study_idx is not None:
            reads += [_read_access(request, study_idx), _whoami(request)]
        results = await asyncio.gather(*reads)
        tickets, tickets_error = results[0]
        notice, notice_error = results[1]
        if study_idx is not None:
            access_answer: ApiAnswer = results[2]
            who = results[3]
            if access_answer.ok:
                try:
                    access_rows = read_body(access_answer, _ACCESS_LIST)
                except UnreadableAnswer:
                    _log.exception("the access list of study %s", public_handle)
                    access_error = access_answer.error_message()
            elif access_answer.status_code != 403:
                # 403: the reader's standing does not list access; the section is
                # left out, as are its forms.
                access_error = _access_read_error(access_answer, study_idx, public_handle)
    emails = _emails(access_rows or [])
    standing = _standing(who, record, access_rows or [])
    owner = isinstance(record, StudyResponse) and (
        viewer.session is not None and record.owner_idx == viewer.session.principal_idx
    )
    full = record if isinstance(record, StudyResponse) else None
    rows = [_access_row(r, standing) for r in access_rows] if access_rows is not None else None
    return StudyPage(
        handle=public_handle,
        study_idx=study_idx,
        context={
            **template_helpers(),
            "nav_current": PAGE_STUDY_LIST,
            "show_cli": viewer.shows_cli_commands,
            "view": view,
            "views": StudyPageView,
            "record": record,
            "full": full,
            "summary_only": record.view is StudyRecordView.SUMMARY,
            "handle": public_handle,
            "default_tier": tier_label(record.default_tier),
            "owner_email": emails.get(full.owner_idx) if full else None,
            "pi_email": (
                emails.get(full.principal_investigator_idx)
                if full and full.principal_investigator_idx is not None
                else None
            ),
            "tk_answer": traditional_knowledge_label(full.traditional_knowledge) if full else None,
            "tk_answered_by": (
                emails.get(full.traditional_knowledge_answered_by_idx)
                if full and full.traditional_knowledge_answered_by_idx is not None
                else None
            ),
            "tk_form": owner,
            "tk_term": traditional_knowledge_gloss(),
            "tk_path": PAGE_STUDY_TRADITIONAL_KNOWLEDGE.format(handle=public_handle),
            "tk_choices": [
                (answer, traditional_knowledge_label(answer))
                for answer in TraditionalKnowledgeAnswer
                if answer is not TraditionalKnowledgeAnswer.UNANSWERED
            ],
            "field_answer": FIELD_ANSWER,
            "notice": notice,
            "notice_error": notice_error,
            "tickets": tickets,
            "tickets_error": tickets_error,
            "access_rows": rows,
            "access_error": access_error,
            "access_path": PAGE_STUDY_ACCESS.format(handle=public_handle),
            "grantable": [
                (tier, tier_option(tier))
                for tier in Tier
                if tier in STORABLE_ACCESS_TIERS and policy.can_grant(standing, tier)
            ],
            "row_forms": any(row.change_tiers or row.revocable for row in rows or []),
            "access_changes": AccessChange,
            "field_action": FIELD_ACTION,
            "field_email": FIELD_EMAIL,
            "field_tier": FIELD_TIER,
            "tier_label": tier_label,
            "commands": study_commands(
                public_handle, view=view, access_listed=access_rows is not None, owner=owner
            ),
            "refusal": None,
        },
    )


def _access_read_error(answer: ApiAnswer, study_idx: int, handle: str) -> Markup:
    """The access section's message for a failed read: the server's reason with the
    study's idx written as its handle (`public_server_text`), or the catalog message
    when it gave none."""
    server = public_server_text(answer, study_idx=study_idx, handle=handle, emails={})
    if server is None:
        return answer.error_message()
    return Markup('<span lang="en">{}</span>').format(server)


async def _render_study(
    request: Request,
    handle: str,
    *,
    notice: StudyNotice | None = None,
    refusal: Refusal | None = None,
    status_code: int = 200,
) -> Response:
    page = await _study_page(request, handle)
    if isinstance(page, Response):
        return page
    return await render_page(
        request,
        "study.html",
        {**page.context, "live_message": _notice_text(notice), "refusal": refusal},
        status_code=status_code,
    )


@router.get(PAGE_STUDY, response_class=HTMLResponse)
async def study_page(
    request: Request, handle: str, notice: StudyNotice | None = Query(None, alias=QUERY_NOTICE)
) -> Response:
    return await _render_study(request, handle, notice=notice)


def _redirect_to_study(handle: str, notice: StudyNotice) -> RedirectResponse:
    return RedirectResponse(f"{study_href(handle)}?{QUERY_NOTICE}={notice.value}", status_code=303)


async def _record_for_post(request: Request, handle: str) -> tuple[str, int | None] | Response:
    """The study's handle and its `study_idx` (None for a record view without one,
    which holds no grant to act with), or the error page `_read_record` answers."""
    record = await _read_record(request, handle)
    if isinstance(record, Response):
        return record
    return record.export_entity_id, getattr(record, "study_idx", None)


def _field(form: Any, name: str) -> str:
    value = form.get(name)
    return value if isinstance(value, str) else ""


@signed_in_router.post(PAGE_STUDY_ACCESS)
async def change_access(request: Request, handle: str) -> Response:
    set_form_page(request, study_href(handle))
    form = await read_page_form(request, max_fields=_MAX_ACCESS_FIELDS)
    try:
        change = AccessChange(_field(form, FIELD_ACTION))
    except ValueError:
        return await render_error_page(request, 422)
    email = _field(form, FIELD_EMAIL)
    tier = _field(form, FIELD_TIER)
    found = await _record_for_post(request, handle)
    if isinstance(found, Response):
        return found
    public_handle, study_idx = found
    if study_idx is None:
        return await _render_study(
            request,
            handle,
            refusal=Refusal(
                message=page_text("Your access on this study does not allow this change."),
                server_text=None,
            ),
            status_code=403,
        )
    token = _token(request)
    rows: list[StudyAccessResponse] = []
    if change is AccessChange.GRANT:
        answer = await call_api(
            request,
            "POST",
            URL_STUDY_ACCESS.format(study_idx=study_idx),
            token=token,
            json={"email": email, "access_tier": tier},
        )
    else:
        listed = await _read_access(request, study_idx)
        if not listed.ok:
            return await _refused_access(
                request, handle, listed, change, study_idx, public_handle, rows
            )
        try:
            rows = read_body(listed, _ACCESS_LIST)
        except UnreadableAnswer:
            # Nothing was changed: the change needs the row's principal, from this list.
            _log.exception("the access list of study %s, before a change", public_handle)
            return await _render_study(
                request,
                handle,
                refusal=Refusal(
                    message=page_text(
                        "The access list could not be read, so the access was not changed."
                    ),
                    server_text=None,
                ),
                status_code=failed_read_status(listed),
            )
        matching = [row for row in rows if row.email is not None and row.email == email]
        if not matching:
            return await _render_study(
                request, handle, refusal=access_row_missing_refusal(), status_code=404
            )
        target = URL_STUDY_ACCESS_BY_PRINCIPAL.format(
            study_idx=study_idx, principal_idx=matching[0].principal_idx
        )
        if change is AccessChange.CHANGE:
            answer = await call_api(
                request, "PATCH", target, token=token, json={"access_tier": tier}
            )
        else:
            answer = await call_api(request, "DELETE", target, token=token)
    if answer.ok:
        return _redirect_to_study(public_handle, _change_notice(change))
    return await _refused_access(request, handle, answer, change, study_idx, public_handle, rows)


async def _refused_access(
    request: Request,
    handle: str,
    answer: ApiAnswer,
    change: AccessChange,
    study_idx: int,
    public_handle: str,
    rows: list[StudyAccessResponse],
) -> Response:
    server = public_server_text(
        answer, study_idx=study_idx, handle=public_handle, emails=_emails(rows)
    )
    return await _render_study(
        request,
        handle,
        refusal=access_refusal(answer, change, server),
        status_code=failed_read_status(answer),
    )


@signed_in_router.post(PAGE_STUDY_TRADITIONAL_KNOWLEDGE)
async def answer_traditional_knowledge(request: Request, handle: str) -> Response:
    set_form_page(request, study_href(handle))
    form = await read_page_form(request, max_fields=_MAX_ANSWER_FIELDS)
    found = await _record_for_post(request, handle)
    if isinstance(found, Response):
        return found
    public_handle, study_idx = found
    if study_idx is None:
        return await _render_study(
            request,
            handle,
            refusal=Refusal(
                message=page_text("Only the study's owner can answer this question."),
                server_text=None,
            ),
            status_code=403,
        )
    answer = await call_api(
        request,
        "PUT",
        URL_STUDY_TRADITIONAL_KNOWLEDGE.format(study_idx=study_idx),
        token=_token(request),
        json={"answer": _field(form, FIELD_ANSWER)},
    )
    if answer.ok:
        return _redirect_to_study(public_handle, StudyNotice.TRADITIONAL_KNOWLEDGE_SAVED)
    server = public_server_text(answer, study_idx=study_idx, handle=public_handle, emails={})
    return await _render_study(
        request,
        handle,
        refusal=traditional_knowledge_refusal(answer, server),
        status_code=answer.status_code,
    )
