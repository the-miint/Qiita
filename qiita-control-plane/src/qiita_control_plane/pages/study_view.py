"""What the study pages show, decided from the API's answers: the section a list row
belongs to, which of the three study views a reader gets, the words for tiers and
for the traditional-knowledge answer, the `qiita` commands under each view, and the
page messages for refused access changes and traditional-knowledge answers.

Labels use the CLI's words (en-US). People are named by email, never by
`principal_idx`; a study by its handle, never by `study_idx`.
"""

import re
import shlex
from enum import StrEnum
from typing import assert_never

from markupsafe import Markup
from qiita_common.models import (
    StudyAccessVia,
    StudyRecordView,
    Tier,
    TraditionalKnowledgeAnswer,
)

from .api_client import ApiAnswer
from .i18n import attribute_text, english_gloss, gettext_noop, page_text
from .refusal import Refusal, server_text
from .ticket_view import LIST_LIMIT

# Each tier's word, the message id both `tier_label` and `tier_option` translate.
TIER_WORDS: dict[Tier, str] = {
    Tier.PUBLIC: gettext_noop("Public"),
    Tier.VIEWER: gettext_noop("Viewer"),
    Tier.MEMBER: gettext_noop("Member"),
    Tier.ADMIN: gettext_noop("Admin"),
}


def tier_label(tier: Tier) -> Markup:
    return page_text(TIER_WORDS[tier])


def tier_option(tier: Tier) -> str:
    """`tier_label` as plain text, for an `<option>`."""
    return attribute_text(TIER_WORDS[tier])


def min_tier_option(tier: Tier) -> str:
    """The access filter's choice for `tier` (the list's `min_tier`): at least that
    tier, so public is every study the reader may read."""
    match tier:
        case Tier.PUBLIC:
            return attribute_text("Any access")
        case Tier.VIEWER:
            return attribute_text("Viewer or higher")
        case Tier.MEMBER:
            return attribute_text("Member or higher")
        case Tier.ADMIN:
            return attribute_text(TIER_WORDS[Tier.ADMIN])
    assert_never(tier)


# The English term the es-MX text gives beside "conocimientos tradicionales".
TRADITIONAL_KNOWLEDGE_TERM = "traditional knowledge"


def traditional_knowledge_gloss() -> Markup:
    """The `english_term` of each message about traditional knowledge."""
    return english_gloss(TRADITIONAL_KNOWLEDGE_TERM)


def traditional_knowledge_label(answer: TraditionalKnowledgeAnswer) -> Markup:
    match answer:
        case TraditionalKnowledgeAnswer.UNANSWERED:
            return page_text("Not answered yet")
        case TraditionalKnowledgeAnswer.USED:
            return page_text(
                "Traditional knowledge was used%(english_term)s",
                english_term=traditional_knowledge_gloss(),
            )
        case TraditionalKnowledgeAnswer.NOT_USED:
            return page_text(
                "Traditional knowledge was not used%(english_term)s",
                english_term=traditional_knowledge_gloss(),
            )
    assert_never(answer)


# ---------- the list ----------


class StudySection(StrEnum):
    """The two sections of the signed-in study list."""

    # Studies the reader owns or holds a grant on.
    OWN_AND_SHARED = "own_and_shared"
    # Studies only their public default admits the reader to and, for wet_lab_admin+,
    # those the role alone admits them to.
    PUBLIC = "public"


def study_section(access_via: StudyAccessVia) -> StudySection:
    """The section a `GET /study` row is listed in, by its `access_via`. One scan
    gives each study one row, so each study is in one section."""
    match access_via:
        case StudyAccessVia.OWNER | StudyAccessVia.GRANT:
            return StudySection.OWN_AND_SHARED
        case StudyAccessVia.PUBLIC | StudyAccessVia.ROLE:
            return StudySection.PUBLIC
    assert_never(access_via)


def study_list_command(min_tier: Tier, query: str | None) -> str:
    """The command that lists what the signed-in list shows: every page (`--all`), at
    the filter's tier (the page's default is public, which lists everything the
    reader may read)."""
    query_flag = f" --query {shlex.quote(query)}" if query else ""
    return f"qiita study list{query_flag} --min-tier {min_tier.value} --all"


# ---------- one study ----------


class StudyPageView(StrEnum):
    """Which of a study's pages a reader gets.

    `PUBLIC`: the record's public view and nothing else, for a visitor without a
    session, a session whose user has not accepted the terms, and a signed-in reader
    whose token lacks `study:read` (the API answers them a public study's public
    view). `READER`: a signed-in reader with `study:read` whose record view is the
    summary or the public one; they read the study's data, so the page adds the
    notice for data users and their tickets on the study. `FULL`: the record's full
    view (the owner, a grant at or above the study's default tier, wet_lab_admin+),
    with the same additions and the traditional-knowledge answer."""

    PUBLIC = "public"
    READER = "reader"
    FULL = "full"


def study_page_view(
    record_view: StudyRecordView, *, signed_in: bool, reads_studies: bool
) -> StudyPageView:
    """`reads_studies`: the signed-in reader's token carries `study:read`; asked only
    for a public record view, since the API gives the other two views only to a
    token that carries it."""
    match record_view:
        case StudyRecordView.FULL:
            return StudyPageView.FULL
        case StudyRecordView.SUMMARY:
            return StudyPageView.READER
        case StudyRecordView.PUBLIC:
            if signed_in and reads_studies:
                return StudyPageView.READER
            return StudyPageView.PUBLIC
    assert_never(record_view)


def study_commands(
    handle: str, *, view: StudyPageView, access_listed: bool, owner: bool
) -> list[str]:
    """The commands under a study's page: the record; on the reader's and the full
    view their tickets on it; the access list when the page shows it; and, for the
    owner, the traditional-knowledge answer."""
    commands = [f"qiita study get --study-export-id {handle}"]
    if view is not StudyPageView.PUBLIC:
        commands.append(f"qiita ticket list --study {handle} --limit {LIST_LIMIT}")
    if access_listed:
        commands.append(f"qiita study access list --study-export-id {handle}")
    if owner:
        answers = ",".join(
            a.value
            for a in TraditionalKnowledgeAnswer
            if a is not TraditionalKnowledgeAnswer.UNANSWERED
        )
        commands.append(
            f"qiita study traditional-knowledge set --study-export-id {handle}"
            f" --answer {{{answers}}}"
        )
    return commands


# ---------- refusals ----------


class AccessChange(StrEnum):
    """The access form's `action` field."""

    GRANT = "grant"
    CHANGE = "change"
    REVOKE = "revoke"


_UNNAMED_PERSON = "a person"


def public_server_text(
    answer: ApiAnswer, *, study_idx: int, handle: str, emails: dict[int, str]
) -> str | None:
    """The server's reason (`refusal.server_text`), with `study <study_idx>`
    written as `study <handle>`, and `principal <idx>` as the person's email where the
    page has it (`emails`, from the access list) and as "a person" where it does
    not, so no idx reaches the page. "a person" is English, not catalog text: it is
    part of the server's sentence, which the page shows untranslated."""
    text = server_text(answer)
    if text is None:
        return None
    text = re.sub(rf"\bstudy {study_idx}\b", f"study {handle}", text)
    return re.sub(
        r"\bprincipal (\d+)\b",
        lambda m: emails.get(int(m.group(1))) or _UNNAMED_PERSON,
        text,
    )


def access_refusal(answer: ApiAnswer, change: AccessChange, server: str | None) -> Refusal:
    """The page message for a refused grant, change or revoke."""
    status = answer.status_code
    if status == 403:
        message = page_text("Your access on this study does not allow this change.")
    elif status == 404 and change is AccessChange.GRANT:
        message = page_text("This study does not exist, or you cannot see it.")
    elif status == 404:
        message = page_text("That person has no access to this study, or the study is gone.")
    elif status == 409 and change is AccessChange.GRANT:
        message = page_text(
            "That person already has access to this study. Change their access in the list"
            " instead, or try again if another change was being made at the same time."
        )
    elif status == 409:
        message = page_text("Another access change on this study ran at the same time. Try again.")
    elif status == 422 and change is AccessChange.GRANT:
        message = page_text(
            "No active Qiita account uses that email, or the email is not valid. The person"
            " must sign in to Qiita once before they can be given access."
        )
    elif status == 422:
        message = page_text("The form's values are not ones the server accepts.")
    else:
        message = page_text(
            "The server answered with status %(status)s and did not change the access.",
            status=status,
        )
    return Refusal(message=message, server_text=server)


def access_row_missing_refusal() -> Refusal:
    """The person the change or revoke form names is not in the access list any
    more."""
    return Refusal(
        message=page_text("That person has no access to this study, or the study is gone."),
        server_text=None,
    )


def traditional_knowledge_refusal(answer: ApiAnswer, server: str | None) -> Refusal:
    status = answer.status_code
    if status == 403:
        message = page_text("Only the study's owner can answer this question.")
    elif status == 404:
        message = page_text("This study does not exist, or you cannot see it.")
    elif status == 422:
        message = page_text(
            "Choose whether traditional knowledge%(english_term)s was used.",
            english_term=traditional_knowledge_gloss(),
        )
    else:
        message = page_text(
            "The server answered with status %(status)s and did not record the answer.",
            status=status,
        )
    return Refusal(message=message, server_text=server)
