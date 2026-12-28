"""The preconditions section 15(b) of the terms of use sets on depositing a study to
ENA: its owner has accepted the current terms version and has answered the
traditional-knowledge question. Both the study's project row and its biosamples'
rows are built only from the clearance that checks them, and the catalog takes rows
only inside the deposits built from it."""

from collections.abc import Callable

import pytest
from qiita_common.auth_constants import (
    STUDY_EXPORT_ID_FLAG,
    STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND,
    TERMS_ACCEPT_COMMAND,
    TRADITIONAL_KNOWLEDGE_ANSWER_FLAG,
)
from qiita_common.models import (
    ANSWERED_TRADITIONAL_KNOWLEDGE,
    BIOSAMPLE_FIELD_TAXON_ID,
    FieldDataType,
    MetadataChecklistRef,
    StudyResponse,
    TerminologyTermRef,
    TraditionalKnowledgeAnswer,
)

from qiita_control_plane.ena_submission.mapping import (
    EnaDepositClearance,
    EnaDepositRefused,
    EnaProjectDeposit,
    EnaSampleDeposit,
    clear_study_for_ena_deposit,
    map_biosample_to_ena_sample_row,
    map_study_to_ena_project_row,
)
from qiita_control_plane.repositories._sample_helpers import (
    ChecklistRequirementRow,
    GlobalMetadataRow,
)
from qiita_control_plane.terms import (
    TermsUnavailable,
    TermsUnavailableCause,
    load_terms,
    packaged_terms_file,
)
from qiita_control_plane.testing.db_seeds import record_terms_acceptance, seed_user_principal
from qiita_control_plane.testing.db_teardown import teardown_principals

from .conftest import (
    _STUDY_EXPORT_ENTITY_ID,
    _AcceptanceConnection,
    _clear,
    _project_row,
    _sample_row,
    _study,
)

_UNANSWERED = TraditionalKnowledgeAnswer.UNANSWERED

_ACCEPTANCE_REFUSAL = (
    f"study {_STUDY_EXPORT_ENTITY_ID} cannot be deposited to ENA until its owner accepts"
    f" the current terms of use: `{TERMS_ACCEPT_COMMAND}`"
)
_TRADITIONAL_KNOWLEDGE_REFUSAL = (
    f"study {_STUDY_EXPORT_ENTITY_ID} cannot be deposited to ENA until its owner answers"
    " whether traditional knowledge was used:"
    f" `{STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND} {STUDY_EXPORT_ID_FLAG}"
    f" {_STUDY_EXPORT_ENTITY_ID} {TRADITIONAL_KNOWLEDGE_ANSWER_FLAG}"
    f" {'|'.join(a.value for a in ANSWERED_TRADITIONAL_KNOWLEDGE)}`"
)

_CHECKLIST = MetadataChecklistRef(idx=1, name="ERC000011")
_COLLECTION_DATE = ChecklistRequirementRow(
    checklist_field_name="collection date", internal_name="collection_date", unit=None
)


def _metadata() -> dict[str, GlobalMetadataRow]:
    """A biosample that maps under `_CHECKLIST`."""
    entries = [
        (
            BIOSAMPLE_FIELD_TAXON_ID,
            TerminologyTermRef(idx=7, term_id="408170", label="human gut metagenome"),
            FieldDataType.TERMINOLOGY,
        ),
        ("collection_date", "2026-03-11", FieldDataType.TEXT),
    ]
    return {
        name: GlobalMetadataRow(
            display_name=name, description=None, data_type=kind, value=value, internal_name=name
        )
        for name, value, kind in entries
    }


def _map_project(clearance: EnaDepositClearance) -> EnaProjectDeposit:
    return map_study_to_ena_project_row(clearance)


def _map_sample(clearance: EnaDepositClearance) -> EnaSampleDeposit:
    return map_biosample_to_ena_sample_row(
        clearance,
        export_entity_id="QB812",
        checklist=_CHECKLIST,
        requirements=[_COLLECTION_DATE],
        metadata=_metadata(),
    )


_DEPOSIT_PATHS = pytest.mark.parametrize("map_deposit", [_map_project, _map_sample])


async def _deposit(
    study: StudyResponse, map_deposit: Callable[[EnaDepositClearance], object], *, accepted: bool
) -> object:
    """A deposit path as a caller takes it: clear the study, then map it."""
    return map_deposit(await _clear(study, accepted=accepted))


# ---------------------------------------------------------------------------
# Each precondition, on the project and on the samples
# ---------------------------------------------------------------------------


@_DEPOSIT_PATHS
async def test_an_owner_who_has_not_accepted_the_current_terms_is_refused(map_deposit):
    study = _study(description=None)

    with pytest.raises(EnaDepositRefused) as excinfo:
        await _deposit(study, map_deposit, accepted=False)

    assert str(excinfo.value) == _ACCEPTANCE_REFUSAL


@_DEPOSIT_PATHS
async def test_an_unanswered_study_is_refused(map_deposit):
    """The refusal names the study by its export_entity_id, never its study_idx."""
    study = _study(description=None, traditional_knowledge=_UNANSWERED)

    with pytest.raises(EnaDepositRefused) as excinfo:
        await _deposit(study, map_deposit, accepted=True)

    message = str(excinfo.value)
    assert message == _TRADITIONAL_KNOWLEDGE_REFUSAL
    assert str(study.study_idx) not in message


@_DEPOSIT_PATHS
async def test_a_study_failing_both_is_refused_with_both_acceptance_first(map_deposit):
    study = _study(description=None, traditional_knowledge=_UNANSWERED)

    with pytest.raises(EnaDepositRefused) as excinfo:
        await _deposit(study, map_deposit, accepted=False)

    assert str(excinfo.value) == f"{_ACCEPTANCE_REFUSAL}; {_TRADITIONAL_KNOWLEDGE_REFUSAL}"


async def test_unavailable_terms_refuse_every_deposit():
    """No terms version exists to have accepted, so no owner has accepted it."""
    unavailable = TermsUnavailable(TermsUnavailableCause.MISSING, "no such file", "/x/terms.md")

    with pytest.raises(EnaDepositRefused, match="terms of use are unavailable"):
        await clear_study_for_ena_deposit(
            _AcceptanceConnection(accepted=True), unavailable, _study(description=None)
        )


@_DEPOSIT_PATHS
@pytest.mark.parametrize("answer", ANSWERED_TRADITIONAL_KNOWLEDGE)
async def test_an_answered_study_whose_owner_accepted_is_deposited(map_deposit, answer):
    study = _study(description=None, traditional_knowledge=answer)

    deposit = await _deposit(study, map_deposit, accepted=True)

    assert isinstance(deposit, EnaProjectDeposit | EnaSampleDeposit)


# ---------------------------------------------------------------------------
# Nothing but the clearance and the mappers builds what the catalog takes
# ---------------------------------------------------------------------------


@_DEPOSIT_PATHS
def test_a_mapper_refuses_a_study_that_was_not_cleared(map_deposit):
    with pytest.raises(TypeError, match="EnaDepositClearance"):
        map_deposit(_study(description=None))


@pytest.mark.parametrize(
    "build",
    [
        lambda: EnaDepositClearance(_study(description=None), object()),
        lambda: EnaProjectDeposit(_project_row(), object()),
        lambda: EnaSampleDeposit(_sample_row("QB11"), object()),
    ],
    ids=["clearance", "project", "sample"],
)
def test_a_clearance_or_deposit_built_by_hand_is_refused(build):
    with pytest.raises(TypeError, match="built only by ena_submission.mapping"):
        build()


# ---------------------------------------------------------------------------
# The acceptance is the owner's, of the current version, read from Postgres
# ---------------------------------------------------------------------------


@pytest.mark.db
async def test_an_owner_who_accepted_only_an_older_version_is_refused(postgres_pool):
    terms = load_terms(packaged_terms_file())
    assert not isinstance(terms, TermsUnavailable)
    owner_idx = await seed_user_principal(
        postgres_pool, prefix="ena-deposit", suffix="owner", accept_terms=False
    )
    try:
        await postgres_pool.execute(
            "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, $2)",
            owner_idx,
            f"before-{terms.version}",
        )
        study = _study(description=None, owner_idx=owner_idx)

        with pytest.raises(EnaDepositRefused) as excinfo:
            await clear_study_for_ena_deposit(postgres_pool, terms, study)
        assert str(excinfo.value) == _ACCEPTANCE_REFUSAL

        await record_terms_acceptance(postgres_pool, owner_idx)
        clearance = await clear_study_for_ena_deposit(postgres_pool, terms, study)
        assert clearance.study is study
    finally:
        await teardown_principals(postgres_pool, owner_idx)
