"""PUT /study/{study_idx}/traditional-knowledge: the owner's answer to whether
traditional knowledge was used (CBD Decision 16/2, paragraph 10(c)).

The owner sets and changes it; no one else does, an admin grant or a bypass role
included. `unanswered` is never set. Each write records who and when and moves the
study's ETag; the full study record carries the answer. The CHECK keeps who and when
set exactly when there is an answer.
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

    used = await ctx["user"].put(_url(study_idx), json={"answer": "used"})
    assert used.status_code == 200, used.text
    assert used.json()["traditional_knowledge"] == TraditionalKnowledgeAnswer.USED
    assert used.json()["traditional_knowledge_answered_by_idx"] == owner_idx
    first = await _answer_columns(pool, study_idx)
    assert first["traditional_knowledge"] == TraditionalKnowledgeAnswer.USED
    assert first["traditional_knowledge_answered_by_idx"] == owner_idx
    assert first["traditional_knowledge_answered_at"] is not None
    assert used.headers[ETAG_HEADER] != before.headers[ETAG_HEADER]

    changed = await ctx["user"].put(_url(study_idx), json={"answer": "not_used"})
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
    resp = await ctx[caller].put(_url(ctx["study_idx"]), json={"answer": "used"})
    assert resp.status_code == 403
    assert "owner" in resp.json()["detail"]
    row = await _answer_columns(ctx["pool"], ctx["study_idx"])
    assert row["traditional_knowledge"] == TraditionalKnowledgeAnswer.UNANSWERED


@pytest.mark.parametrize("answer", ["unanswered", "unknown"])
async def test_only_used_and_not_used_are_accepted(ctx, answer):
    await ctx["user"].put(_url(ctx["study_idx"]), json={"answer": "used"})
    resp = await ctx["user"].put(_url(ctx["study_idx"]), json={"answer": answer})
    assert resp.status_code == 422
    row = await _answer_columns(ctx["pool"], ctx["study_idx"])
    assert row["traditional_knowledge"] == TraditionalKnowledgeAnswer.USED


async def test_a_missing_study_is_404(ctx):
    resp = await ctx["user"].put(_url(2**62), json={"answer": "used"})
    assert resp.status_code == 404


async def test_the_answer_needs_study_write(ctx, make_pat_client):
    client = await make_pat_client(label="tk-no-write", scopes=[Scope.STUDY_READ])
    resp = await client.put(_url(ctx["study_idx"]), json={"answer": "used"})
    assert resp.status_code == 403


@pytest.mark.parametrize(
    "assignment",
    [
        "traditional_knowledge = 'used'",
        "traditional_knowledge = 'used', traditional_knowledge_answered_by_idx = owner_idx",
        "traditional_knowledge = 'used', traditional_knowledge_answered_at = now()",
        "traditional_knowledge_answered_by_idx = owner_idx,"
        " traditional_knowledge_answered_at = now()",
        "traditional_knowledge = 'maybe', traditional_knowledge_answered_by_idx = owner_idx,"
        " traditional_knowledge_answered_at = now()",
    ],
)
async def test_the_check_keeps_who_and_when_with_the_answer(ctx, assignment):
    with pytest.raises(asyncpg.CheckViolationError):
        await ctx["pool"].execute(
            f"UPDATE qiita.study SET {assignment} WHERE idx = $1", ctx["study_idx"]
        )
