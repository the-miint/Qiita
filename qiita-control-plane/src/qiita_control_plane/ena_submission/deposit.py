"""Depositing a study to ENA: its preconditions, checked against the database at
the moment of submission, and the two submits that check them.

Section 15(b) of the terms of use lets a study be deposited to ENA only once its
owner has confirmed the statement in 15(a) and has answered the traditional-knowledge
question. Qiita takes the confirmation as the owner's acceptance of the current terms
version, which asks for it (section 16(a)). `check_ena_deposit` reads the study, that
acceptance against the terms this process loaded, and, for samples, each biosample's
link to the study, in one snapshot. `submit_project` and `submit_samples` call it,
map what it read, and insert through the catalog (`catalog.py`), and nothing else
submits.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Sequence

import asyncpg
from fastapi import FastAPI
from qiita_common.auth_constants import (
    STUDY_EXPORT_ID_FLAG,
    STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND,
    TERMS_ACCEPT_COMMAND,
    TRADITIONAL_KNOWLEDGE_ANSWER_FLAG,
)
from qiita_common.models import (
    ANSWERED_TRADITIONAL_KNOWLEDGE,
    TermsAcceptanceState,
    TraditionalKnowledgeAnswer,
)

from qiita_control_plane.auth.terms_gate import terms_acceptance_state, terms_contact_clause
from qiita_control_plane.config import Settings
from qiita_control_plane.repositories.biosample import fetch_linked_biosample_export_ids
from qiita_control_plane.terms import load_app_terms

from .catalog import EnaObjectKind, EnaSubmissionCatalog
from .mapping import (
    EnaDepositStudy,
    EnaSampleSource,
    map_biosample_to_ena_sample_row,
    map_study_to_ena_project_row,
)

_log = logging.getLogger(__name__)


class EnaDepositRefused(Exception):
    """A study, or a biosample named with it, does not meet the preconditions of
    its deposit to ENA. The message names every unmet precondition."""


class EnaDepositStudyNotFound(LookupError):
    """No study has the `study_idx` a submit was given."""


def acceptance_refusal(
    export_entity_id: str, state: TermsAcceptanceState, settings: Settings
) -> str | None:
    """The refusal for the owner's acceptance state, or None when it passes.

    Only `accepted` passes. A state this function does not name raises, so a member
    added to TermsAcceptanceState is refused until it is given a branch here.
    """
    if state is TermsAcceptanceState.ACCEPTED:
        return None
    if state is TermsAcceptanceState.NOT_ACCEPTED:
        return (
            f"study {export_entity_id} cannot be deposited to ENA until its owner accepts"
            f" the current terms of use: `{TERMS_ACCEPT_COMMAND}`"
        )
    if state is TermsAcceptanceState.TERMS_UNAVAILABLE:
        return (
            f"study {export_entity_id} cannot be deposited to ENA while the terms of use"
            " are unavailable on this deployment, since its owner's acceptance of them"
            f" cannot be checked; {terms_contact_clause(settings)}"
        )
    raise ValueError(f"no ENA deposit rule for terms acceptance state {state!r}")


def traditional_knowledge_refusal(
    export_entity_id: str, answer: TraditionalKnowledgeAnswer
) -> str | None:
    """The refusal for the study's traditional-knowledge answer, or None when it is
    answered."""
    if answer is not TraditionalKnowledgeAnswer.UNANSWERED:
        return None
    answers = "|".join(a.value for a in ANSWERED_TRADITIONAL_KNOWLEDGE)
    return (
        f"study {export_entity_id} cannot be deposited to ENA until its owner answers"
        " whether traditional knowledge was used:"
        f" `{STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND} {STUDY_EXPORT_ID_FLAG}"
        f" {export_entity_id} {TRADITIONAL_KNOWLEDGE_ANSWER_FLAG} {answers}`"
    )


def _not_linked_refusal(biosample_export_id: str, study_export_id: str) -> str:
    """The refusal for a biosample named with a study it is not linked to."""
    return (
        f"biosample {biosample_export_id} cannot be deposited to ENA with study"
        f" {study_export_id}, as it is not a biosample of that study"
    )


# The study and its public handle. Every study holds a handle from the transaction
# that creates it, so the inner join drops no study.
_STUDY_SQL = (
    "SELECT s.owner_idx, s.title, s.description, s.traditional_knowledge,"
    "       ee.export_entity_id"
    "  FROM qiita.study s"
    "  JOIN qiita.exported_entity ee ON ee.study_idx = s.idx"
    " WHERE s.idx = $1"
)


async def check_ena_deposit(
    app: FastAPI, *, study_idx: int, biosample_export_ids: Sequence[str] = ()
) -> EnaDepositStudy:
    """Read the study `study_idx` and refuse its deposit to ENA unless its
    preconditions hold; return the columns the mappers read.

    Reads in one read-only REPEATABLE READ transaction on one connection from
    `app.state.pool`: the study row, its owner's acceptance of the terms version
    `app` loaded (`load_app_terms`), and which of `biosample_export_ids` are
    biosamples linked to the study. Raises EnaDepositRefused naming every unmet
    precondition: the acceptance first, because until the owner accepts, the terms
    gate refuses the request that records the answer; then the traditional-knowledge
    answer; then each biosample that is not the study's. Raises
    EnaDepositStudyNotFound when no study has `study_idx`.
    """
    terms = load_app_terms(app)
    pool: asyncpg.Pool = app.state.pool
    requested = list(biosample_export_ids)
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            study = await conn.fetchrow(_STUDY_SQL, study_idx)
            if study is None:
                raise EnaDepositStudyNotFound("the study does not exist")
            acceptance = await terms_acceptance_state(conn, terms, study["owner_idx"])
            linked = (
                await fetch_linked_biosample_export_ids(
                    conn, study_idx=study_idx, export_entity_ids=requested
                )
                if requested
                else set()
            )

    export_id: str = study["export_entity_id"]
    settings: Settings = app.state.settings
    refusals = [
        acceptance_refusal(export_id, acceptance, settings),
        traditional_knowledge_refusal(
            export_id, TraditionalKnowledgeAnswer(study["traditional_knowledge"])
        ),
        *(_not_linked_refusal(b, export_id) for b in requested if b not in linked),
    ]
    unmet = [refusal for refusal in refusals if refusal is not None]
    if unmet:
        raise EnaDepositRefused("; ".join(unmet))
    deposit_study = EnaDepositStudy(
        export_entity_id=export_id, title=study["title"], description=study["description"]
    )
    return deposit_study


async def _run_to_completion[T](
    fn: Callable[[], T], *, object_kind: EnaObjectKind, aliases: Sequence[str]
) -> T:
    """Run `fn` in one worker-thread call and return its result, so no part of it
    runs on the event loop.

    An exception `fn` raises is logged at WARNING from inside that call, then
    re-raised. The record holds `object_kind`, `aliases`, the exception's type and
    its full text as the exception renders it. That text can span several lines
    and can quote values from the submitted rows: DuckDB 2.0.0's conversion error
    repeats the bound value. A checklist refusal carries miint's validator text
    word for word (`EnaChecklistValidationError`). The Webin password is not in the
    session's SQL (`catalog._close_session`).

    Cancelling the caller does not stop the thread: `asyncio.to_thread` hands the
    cancellation back at once, and `fn` runs on to its end, its `finally` blocks
    and that log line included, so the failure of a cancelled submit still reaches
    the log. A call cancelled before a worker takes it up never starts. Not
    `run_on_connection`: that interrupts a connection the loop holds, and the loop
    holds none here.
    """

    def run_logging_failure() -> T:
        try:
            return fn()
        except Exception as exc:
            _log.warning(
                "ENA %s submission of %s failed: %s: %s",
                object_kind,
                ", ".join(aliases),
                type(exc).__name__,
                exc,
            )
            raise

    result = await asyncio.to_thread(run_logging_failure)
    return result


async def submit_project(
    catalog: EnaSubmissionCatalog,
    app: FastAPI,
    *,
    study_idx: int,
    project_type: str | None = None,
) -> tuple[str, str] | None:
    """Deposit the study `study_idx` as one `ena.projects` row and return its
    (prjeb_accession, erp_accession), or None under dry-run.

    `check_ena_deposit` reads the study and refuses it first. One worker-thread call
    then maps the row, inserts it in an ENA session of its own, which it opens and
    closes; the catalog logs what ENA returned (`EnaSubmissionCatalog._submit_project_row`),
    and a mapping, insert or answer that fails is logged too (`_run_to_completion`).
    A submit cancelled during the insert raises `CancelledError` to its caller, while
    the thread runs on and logs the outcome: what ENA returned, the error, or both
    when ENA's answer is refused. Not handled here; the Qiita issue on
    reading sample content in the check and closing the check-to-insert window
    covers a change committed between the check's snapshot and the insert, such as
    a new owner, which is not seen.
    """
    study = await check_ena_deposit(app, study_idx=study_idx)

    def map_and_insert() -> tuple[str, str] | None:
        row = map_study_to_ena_project_row(study, project_type=project_type)
        assigned = catalog._submit_project_row(row)
        return assigned

    assigned = await _run_to_completion(
        map_and_insert, object_kind=EnaObjectKind.PROJECT, aliases=[study.export_entity_id]
    )
    return assigned


async def submit_samples(
    catalog: EnaSubmissionCatalog,
    app: FastAPI,
    *,
    study_idx: int,
    samples: list[EnaSampleSource],
) -> list[tuple[str, str] | None]:
    """Deposit every biosample in `samples`, each a biosample of the study
    `study_idx`, as one submission of `ena.samples` rows, and return each row's
    (ers_accession, samea_accession) in input order, or None per row under dry-run.

    `check_ena_deposit` reads the study and each biosample's link to it, and refuses
    them first. One worker-thread call then maps the rows and inserts them; the
    catalog logs every row ENA returned (`EnaSubmissionCatalog._submit_sample_rows`),
    and a failure is logged as in `submit_project`. Cancellation behaves as in
    `submit_project`. The change `submit_project` names holds here too; a link
    retired after the check is one such change. Not handled here; the same issue
    also covers:
    - a sample's checklist, requirements and metadata come from the caller; the
      check reads only its handle's link to the study;
    - a biosample withdrawn from use (`biosample.retired`) is not refused, only a
      retired link to the study.
    """
    study = await check_ena_deposit(
        app,
        study_idx=study_idx,
        biosample_export_ids=[sample.export_entity_id for sample in samples],
    )

    def map_and_insert() -> list[tuple[str, str] | None]:
        rows = [map_biosample_to_ena_sample_row(study, sample) for sample in samples]
        assigned = catalog._submit_sample_rows(rows)
        return assigned

    assigned = await _run_to_completion(
        map_and_insert,
        object_kind=EnaObjectKind.SAMPLE,
        aliases=[sample.export_entity_id for sample in samples],
    )
    return assigned
