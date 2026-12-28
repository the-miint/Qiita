"""The preconditions of depositing a study to ENA, checked against the database at
the moment of submission.

Section 15(b) of the terms of use lets a study be deposited to ENA only once its
owner has confirmed the statement in 15(a) and has answered the traditional-knowledge
question. Qiita takes the confirmation as the owner's acceptance of the current terms
version, which asks for it (section 16(a)). `check_ena_deposit` reads the study, that
acceptance against the terms this process loaded, and, for samples, each biosample's
link to the study, in one snapshot. `EnaSubmissionCatalog`'s two submit methods call
it immediately before they map and insert, and nothing else submits.
"""

from __future__ import annotations

from collections.abc import Sequence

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
from qiita_control_plane.terms import load_app_terms

from .mapping import EnaDepositStudy


class EnaDepositRefused(Exception):
    """A study, or a biosample named with it, does not meet the preconditions of
    its deposit to ENA. The message names every unmet precondition."""


class EnaDepositStudyNotFound(LookupError):
    """No study has the `study_idx` a submit method was given."""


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

# Each requested biosample handle that names a biosample with an active link to the
# study. A retired link means the study has lost permission to use the biosample.
_LINKED_BIOSAMPLES_SQL = (
    "SELECT ee.export_entity_id"
    "  FROM qiita.exported_entity ee"
    "  JOIN qiita.biosample_to_study bts"
    "    ON bts.biosample_idx = ee.biosample_idx"
    "   AND bts.study_idx = $1"
    "   AND NOT bts.retired"
    " WHERE ee.export_entity_id = ANY($2::text[])"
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
    precondition: the acceptance first, since until the owner accepts the terms gate
    refuses the request that records the answer; then the traditional-knowledge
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
                raise EnaDepositStudyNotFound(f"no study has study_idx {study_idx}")
            acceptance = await terms_acceptance_state(conn, terms, study["owner_idx"])
            linked_rows = (
                await conn.fetch(_LINKED_BIOSAMPLES_SQL, study_idx, requested) if requested else []
            )

    export_id: str = study["export_entity_id"]
    settings: Settings = app.state.settings
    linked = {row["export_entity_id"] for row in linked_rows}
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
