"""PUT /study/{study_idx}/traditional-knowledge: the owner's traditional-knowledge
answer (`TraditionalKnowledgeAnswer`).

The owner sets and changes it; no one else does, an admin grant or a bypass role
included. `unanswered` is never set, and a trigger refuses any write that sets an
answered study back to it. Each write records who and when and moves the study's
ETag; the full study record carries the answer. The CHECK keeps who and when set
exactly when there is an answer.
"""

import uuid

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.api_paths import URL_STUDY_BY_IDX, URL_STUDY_TRADITIONAL_KNOWLEDGE
from qiita_common.auth_constants import Scope
from qiita_common.http_headers import ETAG_HEADER
from qiita_common.models import Tier, TraditionalKnowledgeAnswer

from qiita_control_plane.testing.db_seeds import seed_study, seed_study_access
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """A study owned by the regular user, on which the wet_lab_admin holds an admin
    grant. The system_admin holds nothing on it."""
    pool = role_keyed_clients["pool"]
    owner_idx = role_keyed_clients["user_session"]["principal_idx"]
    study_idx = await seed_study(pool, owner_idx=owner_idx, title=f"tk-{uuid.uuid4()}")
    await seed_study_access(
        pool,
        study_idx=study_idx,
        principal_idx=role_keyed_clients["wet_session"]["principal_idx"],
        access_tier=Tier.ADMIN,
    )
    yield {**role_keyed_clients, "study_idx": study_idx, "owner_idx": owner_idx}
    await teardown_entity_graph(
        pool, study_idxs=[study_idx], biosample_idxs=[], prep_sample_idxs=[]
    )


def _url(study_idx: int) -> str:
    return URL_STUDY_TRADITIONAL_KNOWLEDGE.format(study_idx=study_idx)


async def _answer_columns(pool, study_idx: int) -> asyncpg.Record:
    return await pool.fetchrow(
        "SELECT traditional_knowledge, traditional_knowledge_answered_by_idx,"
        " traditional_knowledge_answered_at, updated_at FROM qiita.study WHERE idx = $1",
        study_idx,
    )


async def test_a_new_study_is_unanswered(ctx):
    resp = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=ctx["study_idx"]))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["traditional_knowledge"] == TraditionalKnowledgeAnswer.UNANSWERED
    assert body["traditional_knowledge_answered_by_idx"] is None
    assert body["traditional_knowledge_answered_at"] is None


async def test_the_owner_answers_and_changes_the_answer(ctx):
    pool, study_idx, owner_idx = ctx["pool"], ctx["study_idx"], ctx["owner_idx"]
    before = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=study_idx))

    used = await ctx["user"].put(_url(study_idx), json={"answer": TraditionalKnowledgeAnswer.USED})
    assert used.status_code == 200, used.text
    assert used.json()["traditional_knowledge"] == TraditionalKnowledgeAnswer.USED
    assert used.json()["traditional_knowledge_answered_by_idx"] == owner_idx
    first = await _answer_columns(pool, study_idx)
    assert first["traditional_knowledge"] == TraditionalKnowledgeAnswer.USED
    assert first["traditional_knowledge_answered_by_idx"] == owner_idx
    assert first["traditional_knowledge_answered_at"] is not None
    assert used.headers[ETAG_HEADER] != before.headers[ETAG_HEADER]

    changed = await ctx["user"].put(
        _url(study_idx), json={"answer": TraditionalKnowledgeAnswer.NOT_USED}
    )
    assert changed.status_code == 200, changed.text
    second = await _answer_columns(pool, study_idx)
    assert second["traditional_knowledge"] == TraditionalKnowledgeAnswer.NOT_USED
    assert second["traditional_knowledge_answered_at"] >= first["traditional_knowledge_answered_at"]
    assert second["updated_at"] > first["updated_at"]
    assert changed.headers[ETAG_HEADER] != used.headers[ETAG_HEADER]
    reread = await ctx["user"].get(URL_STUDY_BY_IDX.format(study_idx=study_idx))
    assert reread.headers[ETAG_HEADER] == changed.headers[ETAG_HEADER]


@pytest.mark.parametrize("caller", ["wet", "admin"])
async def test_no_one_but_the_owner_answers(ctx, caller):
    """`wet` holds an admin grant on the study and the wet_lab_admin role; `admin` is
    a system_admin with no grant. Neither is the owner."""
    resp = await ctx[caller].put(
        _url(ctx["study_idx"]), json={"answer": TraditionalKnowledgeAnswer.USED}
    )
    assert resp.status_code == 403
    assert "owner" in resp.json()["detail"]
    row = await _answer_columns(ctx["pool"], ctx["study_idx"])
    assert row["traditional_knowledge"] == TraditionalKnowledgeAnswer.UNANSWERED


# `unanswered` is a member the route refuses; `unknown` is not a member at all.
@pytest.mark.parametrize("answer", [TraditionalKnowledgeAnswer.UNANSWERED, "unknown"])
async def test_only_used_and_not_used_are_accepted(ctx, answer):
    await ctx["user"].put(_url(ctx["study_idx"]), json={"answer": TraditionalKnowledgeAnswer.USED})
    resp = await ctx["user"].put(_url(ctx["study_idx"]), json={"answer": answer})
    assert resp.status_code == 422
    row = await _answer_columns(ctx["pool"], ctx["study_idx"])
    assert row["traditional_knowledge"] == TraditionalKnowledgeAnswer.USED


async def test_a_missing_study_is_404(ctx):
    resp = await ctx["user"].put(_url(2**62), json={"answer": TraditionalKnowledgeAnswer.USED})
    assert resp.status_code == 404


async def test_the_answer_needs_study_write(ctx, make_pat_client):
    client = await make_pat_client(label="tk-no-write", scopes=[Scope.STUDY_READ])
    resp = await client.put(
        _url(ctx["study_idx"]), json={"answer": TraditionalKnowledgeAnswer.USED}
    )
    assert resp.status_code == 403


async def _write_answer_columns(
    pool, study_idx: int, answer: str, *, with_by: bool, with_at: bool
) -> None:
    """A direct UPDATE of the three answer columns: `answer`, and who and when set to
    the owner and now() when asked, else NULL."""
    await pool.execute(
        "UPDATE qiita.study SET traditional_knowledge = $2,"
        " traditional_knowledge_answered_by_idx = CASE WHEN $3 THEN owner_idx END,"
        " traditional_knowledge_answered_at = CASE WHEN $4 THEN now() END"
        " WHERE idx = $1",
        study_idx,
        answer,
        with_by,
        with_at,
    )


# The study starts unanswered. `maybe` is not a member.
@pytest.mark.parametrize(
    "answer, with_by, with_at",
    [
        (TraditionalKnowledgeAnswer.USED, False, False),
        (TraditionalKnowledgeAnswer.USED, True, False),
        (TraditionalKnowledgeAnswer.USED, False, True),
        (TraditionalKnowledgeAnswer.UNANSWERED, True, True),
        ("maybe", True, True),
    ],
)
async def test_the_check_keeps_who_and_when_with_the_answer(ctx, answer, with_by, with_at):
    with pytest.raises(asyncpg.CheckViolationError):
        await _write_answer_columns(
            ctx["pool"], ctx["study_idx"], answer, with_by=with_by, with_at=with_at
        )


async def test_no_write_sets_an_answered_study_back_to_unanswered(ctx):
    """Who and when are cleared too, so the CHECK would admit the row: the trigger is
    what refuses it."""
    pool, study_idx = ctx["pool"], ctx["study_idx"]
    await _write_answer_columns(
        pool, study_idx, TraditionalKnowledgeAnswer.USED, with_by=True, with_at=True
    )
    with pytest.raises(asyncpg.CheckViolationError, match="cannot be set back to unanswered") as e:
        await _write_answer_columns(
            pool, study_idx, TraditionalKnowledgeAnswer.UNANSWERED, with_by=False, with_at=False
        )
    assert (e.value.schema_name, e.value.table_name, e.value.column_name) == (
        "qiita",
        "study",
        "traditional_knowledge",
    )
    row = await _answer_columns(pool, study_idx)
    assert row["traditional_knowledge"] == TraditionalKnowledgeAnswer.USED


async def test_a_direct_write_changes_the_answer_between_used_and_not_used(ctx):
    pool, study_idx = ctx["pool"], ctx["study_idx"]
    for answer in (
        TraditionalKnowledgeAnswer.USED,
        TraditionalKnowledgeAnswer.NOT_USED,
        TraditionalKnowledgeAnswer.USED,
    ):
        await _write_answer_columns(pool, study_idx, answer, with_by=True, with_at=True)
        assert (await _answer_columns(pool, study_idx))["traditional_knowledge"] == answer
