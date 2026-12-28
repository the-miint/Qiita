"""Depositing a study to ENA waits for its owner's acceptance of the current terms
version and their traditional-knowledge answer (section 15(b) of the terms of use),
and deposits with it only its own biosamples. `deposit.check_ena_deposit` reads all of
these from Postgres when `deposit.submit_project` or `submit_samples` is called, and
those two are the only way a row reaches ENA."""

import ast
import inspect
from pathlib import Path

import pytest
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

import qiita_control_plane
from qiita_control_plane.config import Settings
from qiita_control_plane.ena_submission import catalog as catalog_module
from qiita_control_plane.ena_submission import deposit as deposit_module
from qiita_control_plane.ena_submission.catalog import EnaSubmissionCatalog
from qiita_control_plane.ena_submission.deposit import (
    EnaDepositRefused,
    EnaDepositStudyNotFound,
    acceptance_refusal,
    submit_project,
    submit_samples,
    traditional_knowledge_refusal,
)
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.repositories.study import set_study_traditional_knowledge
from qiita_control_plane.terms import (
    TermsUnavailable,
    TermsUnavailableCause,
    load_terms,
    packaged_terms_file,
)
from qiita_control_plane.testing.db_seeds import (
    fetch_export_entity_id,
    record_terms_acceptance,
    retire_biosample_to_study_link,
    seed_biosample,
    seed_biosample_to_study_link,
    seed_study,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph, teardown_principals

from .conftest import (
    _INSERT,
    _catalog_over,
    _last_insert_parameters,
    _RecordingConn,
    _sample_source,
)

_CONTACT_EMAIL = "qiita-help@example.org"
_SETTINGS = Settings(
    database_url="unused",
    flight_signing_key=b"\x00" * 32,
    data_plane_url="unused",
    contact_email=_CONTACT_EMAIL,
)
_ANSWERS = "|".join(a.value for a in ANSWERED_TRADITIONAL_KNOWLEDGE)
# Any export id: the pure-unit tests below only interpolate it.
_EXPORT_ID = "QS41"


def _acceptance_refusal(export_id: str) -> str:
    return (
        f"study {export_id} cannot be deposited to ENA until its owner accepts"
        f" the current terms of use: `{TERMS_ACCEPT_COMMAND}`"
    )


def _traditional_knowledge_refusal(export_id: str) -> str:
    return (
        f"study {export_id} cannot be deposited to ENA until its owner answers"
        " whether traditional knowledge was used:"
        f" `{STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND} {STUDY_EXPORT_ID_FLAG}"
        f" {export_id} {TRADITIONAL_KNOWLEDGE_ANSWER_FLAG} {_ANSWERS}`"
    )


def _unavailable_refusal(export_id: str) -> str:
    return (
        f"study {export_id} cannot be deposited to ENA while the terms of use are"
        " unavailable on this deployment, since its owner's acceptance of them cannot"
        f" be checked; write to {_CONTACT_EMAIL}"
    )


# ---------------------------------------------------------------------------
# The refusal rules, pure
# ---------------------------------------------------------------------------

_EXPECTED_ACCEPTANCE_OUTCOME = {
    TermsAcceptanceState.ACCEPTED: None,
    TermsAcceptanceState.NOT_ACCEPTED: _acceptance_refusal(_EXPORT_ID),
    TermsAcceptanceState.TERMS_UNAVAILABLE: _unavailable_refusal(_EXPORT_ID),
}


@pytest.mark.parametrize("state", list(TermsAcceptanceState))
def test_every_acceptance_state_has_its_outcome(state):
    """Only `accepted` passes. A member added to TermsAcceptanceState fails here on
    the missing key until its outcome is decided."""
    assert acceptance_refusal(_EXPORT_ID, state, _SETTINGS) == _EXPECTED_ACCEPTANCE_OUTCOME[state]


def test_a_state_the_rule_does_not_name_raises():
    """A value that is no member fails closed, by raising, rather than passing. The
    enum's own string value is not the member, so it is refused too."""
    with pytest.raises(ValueError, match="no ENA deposit rule"):
        acceptance_refusal(_EXPORT_ID, TermsAcceptanceState.ACCEPTED.value, _SETTINGS)


@pytest.mark.parametrize("answer", list(TraditionalKnowledgeAnswer))
def test_only_an_unanswered_study_is_refused_for_traditional_knowledge(answer):
    expected = (
        _traditional_knowledge_refusal(_EXPORT_ID)
        if answer is TraditionalKnowledgeAnswer.UNANSWERED
        else None
    )
    assert traditional_knowledge_refusal(_EXPORT_ID, answer) == expected


# ---------------------------------------------------------------------------
# The submits are the only way in, and take no study model
# ---------------------------------------------------------------------------

# What reaches ENA from outside catalog.py: the catalog's two submits, the session
# they run in, and what builds or sends a statement; and the mappers, whose rows
# only the submits should send. Each name maps to the files besides catalog.py that
# may name it.
_SUBMIT_INTERNALS: dict[str, frozenset[str]] = {
    "_submit_project_row": frozenset({"deposit.py"}),
    "_submit_sample_rows": frozenset({"deposit.py"}),
    "_run_session": frozenset(),
    "_open_ena_submission_session": frozenset(),
    "_close_session": frozenset(),
    "_insert_returning_rows": frozenset(),
    "_insert_one_returning": frozenset(),
    "_bind_values": frozenset(),
    "_PROJECT_SPEC": frozenset(),
    "_SAMPLE_SPEC": frozenset(),
    "map_study_to_ena_project_row": frozenset({"deposit.py"}),
    "map_biosample_to_ena_sample_row": frozenset({"deposit.py"}),
}
_ENA_SUBMISSION_DIR = Path(catalog_module.__file__).parent


def _named(node: ast.AST) -> str | None:
    """The name `node` spells, as an attribute, a bare name or an import."""
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.alias):
        return node.name
    return None


def test_only_the_catalog_and_the_submits_reach_the_inserts():
    """Catches accidental direct use: a module of the package that names one of these
    outside the files allowed it. A name built at run time (`getattr` on a computed
    string) or code outside `qiita_control_plane` passes unseen."""
    package_root = Path(qiita_control_plane.__file__).parent
    offenders = []
    for path in sorted(package_root.rglob("*.py")):
        if path == _ENA_SUBMISSION_DIR / "catalog.py":
            continue
        allowed_here = path.parent == _ENA_SUBMISSION_DIR
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            name = _named(node)
            if name not in _SUBMIT_INTERNALS:
                continue
            if allowed_here and path.name in _SUBMIT_INTERNALS[name]:
                continue
            offenders.append(f"{path.relative_to(package_root)}:{node.lineno}: {name}")
    assert offenders == []


def test_the_submits_take_no_study_model():
    """Neither submit takes a study, a row, or a terms file: the check reads those
    itself. The catalog has no public method that writes."""
    public = {
        name
        for name, _ in inspect.getmembers(EnaSubmissionCatalog, inspect.isfunction)
        if not name.startswith("_")
    }
    assert public == set()
    assert list(inspect.signature(submit_project).parameters) == [
        "catalog",
        "app",
        "study_idx",
        "project_type",
    ]
    assert list(inspect.signature(submit_samples).parameters) == [
        "catalog",
        "app",
        "study_idx",
        "samples",
    ]


# ---------------------------------------------------------------------------
# The check reads Postgres at submission
# ---------------------------------------------------------------------------


def _current_terms():
    terms = load_terms(packaged_terms_file())
    assert not isinstance(terms, TermsUnavailable)
    return terms


def _app(pool, terms=None) -> FastAPI:
    """An app holding what the check reads: the pool, the settings and the terms."""
    app = FastAPI()
    app.state.pool = pool
    app.state.settings = _SETTINGS
    app.state.terms = _current_terms() if terms is None else terms
    return app


class _Graph:
    """Two studies of one owner, each with one linked biosample, and their handles."""

    owner_idx: int
    study_idx: int
    study_export_id: str
    biosample_idx: int
    biosample_export_id: str
    other_study_idx: int
    other_biosample_idx: int
    other_biosample_export_id: str


@pytest.fixture
async def graph(postgres_pool):
    g = _Graph()
    g.owner_idx = await seed_user_principal(
        postgres_pool, prefix="ena-deposit", suffix="owner", accept_terms=False
    )
    studies: list[int] = []
    biosamples: list[int] = []
    try:
        for _ in range(2):
            study_idx = await seed_study(postgres_pool, owner_idx=g.owner_idx, title="Penguins")
            studies.append(study_idx)
            biosample_idx = await seed_biosample(
                postgres_pool, owner_idx=g.owner_idx, created_by_idx=g.owner_idx
            )
            biosamples.append(biosample_idx)
            await seed_biosample_to_study_link(
                postgres_pool,
                biosample_idx=biosample_idx,
                study_idx=study_idx,
                created_by_idx=g.owner_idx,
            )
        g.study_idx, g.other_study_idx = studies
        g.biosample_idx, g.other_biosample_idx = biosamples
        g.study_export_id = await fetch_export_entity_id(
            postgres_pool, kind=EntityKind.STUDY, entity_idx=g.study_idx
        )
        g.biosample_export_id = await fetch_export_entity_id(
            postgres_pool, kind=EntityKind.BIOSAMPLE, entity_idx=g.biosample_idx
        )
        g.other_biosample_export_id = await fetch_export_entity_id(
            postgres_pool, kind=EntityKind.BIOSAMPLE, entity_idx=g.other_biosample_idx
        )
        yield g
    finally:
        await teardown_entity_graph(
            postgres_pool, study_idxs=studies, biosample_idxs=biosamples, prep_sample_idxs=[]
        )
        await teardown_principals(postgres_pool, g.owner_idx)


async def _answer(pool, g: _Graph, answer=TraditionalKnowledgeAnswer.NOT_USED) -> None:
    async with pool.acquire() as conn:
        await set_study_traditional_knowledge(
            conn, g.study_idx, answer=answer, answered_by_idx=g.owner_idx
        )


def _inserts(conn: _RecordingConn) -> list[str]:
    return [sql for sql in conn.statements if sql.startswith(_INSERT)]


@pytest.mark.db
async def test_a_stored_unanswered_study_is_refused(
    postgres_pool, graph, monkeypatch, password_file
):
    """The answer is the stored one: the submit takes the study's idx, never a
    model that could say otherwise. No statement reaches ENA."""
    await record_terms_acceptance(postgres_pool, graph.owner_idx)
    conn = _RecordingConn([("PRJEB1", "ERP1")])

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused) as excinfo:
        await submit_project(catalog, _app(postgres_pool), study_idx=graph.study_idx)

    assert str(excinfo.value) == _traditional_knowledge_refusal(graph.study_export_id)
    assert _inserts(conn) == []


@pytest.mark.db
async def test_an_owner_on_an_older_terms_version_is_refused_and_on_the_current_passes(
    postgres_pool, graph, monkeypatch, password_file
):
    terms = _current_terms()
    await _answer(postgres_pool, graph)
    await postgres_pool.execute(
        "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, $2)",
        graph.owner_idx,
        f"before-{terms.version}",
    )
    conn = _RecordingConn([("PRJEB1", "ERP1")])
    app = _app(postgres_pool, terms)

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused) as excinfo:
        await submit_project(catalog, app, study_idx=graph.study_idx)
    assert str(excinfo.value) == _acceptance_refusal(graph.study_export_id)
    assert _inserts(conn) == []

    await record_terms_acceptance(postgres_pool, graph.owner_idx)
    assigned = await submit_project(catalog, app, study_idx=graph.study_idx)

    assert assigned == ("PRJEB1", "ERP1")
    assert len(_inserts(conn)) == 1
    assert _last_insert_parameters(conn) == [graph.study_export_id, "Penguins", None, None]


@pytest.mark.db
async def test_a_study_failing_both_is_refused_with_both_acceptance_first(
    postgres_pool, graph, monkeypatch, password_file
):
    conn = _RecordingConn([])

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused) as excinfo:
        await submit_project(catalog, _app(postgres_pool), study_idx=graph.study_idx)

    export_id = graph.study_export_id
    assert str(excinfo.value) == (
        f"{_acceptance_refusal(export_id)}; {_traditional_knowledge_refusal(export_id)}"
    )


@pytest.mark.db
async def test_unavailable_terms_refuse_with_the_help_address(
    postgres_pool, graph, monkeypatch, password_file
):
    """No terms version exists to have accepted, so no owner has accepted it."""
    await record_terms_acceptance(postgres_pool, graph.owner_idx)
    await _answer(postgres_pool, graph)
    unavailable = TermsUnavailable(TermsUnavailableCause.MISSING, "no such file", "/x/terms.md")
    conn = _RecordingConn([])

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused) as excinfo:
        await submit_project(catalog, _app(postgres_pool, unavailable), study_idx=graph.study_idx)

    assert str(excinfo.value) == _unavailable_refusal(graph.study_export_id)
    assert _inserts(conn) == []


@pytest.mark.db
async def test_a_biosample_of_another_study_is_refused_by_its_handle(
    postgres_pool, graph, monkeypatch, password_file
):
    """The study's own biosample passes alone; with another study's beside it the
    whole submission is refused, naming the other one, and nothing is sent."""
    await record_terms_acceptance(postgres_pool, graph.owner_idx)
    await _answer(postgres_pool, graph)
    conn = _RecordingConn([(graph.biosample_export_id, "ERS1", "SAMEA1")])
    app = _app(postgres_pool)

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused) as excinfo:
        await submit_samples(
            catalog,
            app,
            study_idx=graph.study_idx,
            samples=[
                _sample_source(graph.biosample_export_id),
                _sample_source(graph.other_biosample_export_id),
            ],
        )
    assert str(excinfo.value) == (
        f"biosample {graph.other_biosample_export_id} cannot be deposited to ENA with"
        f" study {graph.study_export_id}, as it is not a biosample of that study"
    )
    assert _inserts(conn) == []

    assigned = await submit_samples(
        catalog,
        app,
        study_idx=graph.study_idx,
        samples=[_sample_source(graph.biosample_export_id)],
    )
    assert _last_insert_parameters(conn)[0] == graph.biosample_export_id

    assert assigned == [("ERS1", "SAMEA1")]


@pytest.mark.db
async def test_a_biosample_whose_link_is_retired_is_refused(
    postgres_pool, graph, monkeypatch, password_file
):
    await record_terms_acceptance(postgres_pool, graph.owner_idx)
    await _answer(postgres_pool, graph)
    await retire_biosample_to_study_link(
        postgres_pool,
        biosample_idx=graph.biosample_idx,
        study_idx=graph.study_idx,
        retired_by_idx=graph.owner_idx,
    )
    conn = _RecordingConn([])

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused, match=graph.biosample_export_id):
        await submit_samples(
            catalog,
            _app(postgres_pool),
            study_idx=graph.study_idx,
            samples=[_sample_source(graph.biosample_export_id)],
        )

    assert _inserts(conn) == []


@pytest.mark.db
async def test_a_samples_submit_refuses_an_unanswered_study(
    postgres_pool, graph, monkeypatch, password_file
):
    """The study's preconditions hold for its biosamples as for its project."""
    await record_terms_acceptance(postgres_pool, graph.owner_idx)
    conn = _RecordingConn([])

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused) as excinfo:
        await submit_samples(
            catalog,
            _app(postgres_pool),
            study_idx=graph.study_idx,
            samples=[_sample_source(graph.biosample_export_id)],
        )

    assert str(excinfo.value) == _traditional_knowledge_refusal(graph.study_export_id)
    assert _inserts(conn) == []


@pytest.mark.db
async def test_a_study_idx_naming_no_study_raises(postgres_pool, graph, monkeypatch, password_file):
    missing = await postgres_pool.fetchval("SELECT coalesce(max(idx), 0) + 1000 FROM qiita.study")
    conn = _RecordingConn([])

    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositStudyNotFound):
        await submit_project(catalog, _app(postgres_pool), study_idx=missing)

    assert _inserts(conn) == []


# ---------------------------------------------------------------------------
# The check's reads see one snapshot
# ---------------------------------------------------------------------------


@pytest.mark.db
async def test_an_acceptance_committed_after_the_study_read_is_not_seen(
    postgres_pool, graph, monkeypatch, password_file
):
    """The owner's acceptance, committed by another connection after the check has
    read the study row and before it reads the acceptance, is not in the check's
    snapshot: the deposit is refused for the acceptance. Under READ COMMITTED the
    acceptance read would see it and the deposit would go through."""
    await _answer(postgres_pool, graph)
    real_state = deposit_module.terms_acceptance_state

    async def accept_then_read(conn, terms, principal_idx):
        await record_terms_acceptance(postgres_pool, graph.owner_idx)
        return await real_state(conn, terms, principal_idx)

    monkeypatch.setattr(deposit_module, "terms_acceptance_state", accept_then_read)
    conn = _RecordingConn([("PRJEB1", "ERP1")])
    catalog = _catalog_over(monkeypatch, password_file, conn)
    with pytest.raises(EnaDepositRefused) as excinfo:
        await submit_project(catalog, _app(postgres_pool), study_idx=graph.study_idx)

    assert str(excinfo.value) == _acceptance_refusal(graph.study_export_id)
    assert _inserts(conn) == []


@pytest.mark.db
async def test_a_link_retired_after_the_acceptance_read_is_not_seen(
    postgres_pool, graph, monkeypatch, password_file
):
    """The biosample's link to the study, retired and committed by another
    connection after the check has read the study and the acceptance and before it
    reads the links, is still live in the check's snapshot: the biosample passes."""
    await record_terms_acceptance(postgres_pool, graph.owner_idx)
    await _answer(postgres_pool, graph)
    real_linked = deposit_module.fetch_linked_biosample_export_ids

    async def retire_then_read(conn, **kwargs):
        await retire_biosample_to_study_link(
            postgres_pool,
            biosample_idx=graph.biosample_idx,
            study_idx=graph.study_idx,
            retired_by_idx=graph.owner_idx,
        )
        return await real_linked(conn, **kwargs)

    monkeypatch.setattr(deposit_module, "fetch_linked_biosample_export_ids", retire_then_read)
    conn = _RecordingConn([(graph.biosample_export_id, "ERS1", "SAMEA1")])
    catalog = _catalog_over(monkeypatch, password_file, conn)
    assigned = await submit_samples(
        catalog,
        _app(postgres_pool),
        study_idx=graph.study_idx,
        samples=[_sample_source(graph.biosample_export_id)],
    )

    assert assigned == [("ERS1", "SAMEA1")]
    assert _last_insert_parameters(conn)[0] == graph.biosample_export_id
