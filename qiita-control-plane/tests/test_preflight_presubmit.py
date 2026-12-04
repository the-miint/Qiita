"""The presubmit rules for a preflight, and the database reads behind them.

The rules are pure: the facts the database would supply are handed in, so every
rule is exercised without Postgres. The reads are db-marked test by test, and
each runs in a transaction that is rolled back.
"""

import asyncpg
import pytest
from qiita_common.auth_constants import MAX_ACCESSION_LENGTH
from qiita_common.control_types import PreflightControlTemplate
from qiita_common.models import RequestItemProblem, RequestItemWarning, normalize_matrix_tube_id
from qiita_common.models.biosample import MAX_ROSTER_TUBE_TEXT_LENGTH
from run_preflight import (
    InputSampleIdentifiers,
    InputSampleIdentity,
    ProjectIdentity,
    dump_db_bytes,
    get_input_sample_identities,
    get_project_identities,
    load_db_bytes,
    set_input_sample_do_not_use,
    set_input_sample_identifier,
)
from run_preflight.constants import SAMPLE_TYPE_STANDARD, InputSampleIdentifierKind
from run_preflight.db import ProjectIdentifiers

from qiita_control_plane.preflight_presubmit import (
    LEGACY_SAMPLE_NAME_DISPLAY_NAME,
    ControlBiosampleToCreate,
    MalformedPreflightError,
    PreflightPresubmitFacts,
    PreflightPresubmitPlan,
    PreflightPresubmitResult,
    classify_preflight,
    fetch_presubmit_facts,
    presubmit_preflight,
)
from qiita_control_plane.repositories._sample_helpers import MetadataUnknownFieldsError
from qiita_control_plane.repositories.biosample import import_biosample_from_owner_biosample_id
from qiita_control_plane.repositories.study import insert_study
from qiita_control_plane.testing.db_seeds import (
    retire_biosample,
    retire_biosample_to_study_link,
    seed_user_principal,
)
from qiita_control_plane.testing.postgres import rolled_back
from qiita_control_plane.testing.tiers import ADMIN_EVERYWHERE
from qiita_control_plane.testing.unique_names import (
    unique_ena_accession,
    unique_field_name,
    unique_matrix_tube_id,
)

TUBE = "0363157924"
OVERLONG_ACCESSION = "P" * (MAX_ACCESSION_LENGTH + 1)
OVERLONG_TUBE = "1" * (MAX_ROSTER_TUBE_TEXT_LENGTH + 1)
BLANK_TEMPLATE = PreflightControlTemplate(
    qiita_sample_type_term_id="control_blank",
    metadata_checklist="ERC000011",
    fixed_metadata={"taxon_id": "256318"},
)
TEMPLATES = {"extraction_blank": BLANK_TEMPLATE}
# Every lookup key of each kind, holding nothing, as a read that finds nothing returns them
NO_BIOSAMPLES = {
    "biosample_accession": {},
    "ena_sample_accession": {},
    "export_entity_id": {},
    "matrix_tube_id": {},
}
NO_STUDIES = {"bioproject_accession": {}, "ena_study_accession": {}, "export_entity_id": {}}
# A standard sample and an extraction_blank control in the amplicon fixture
AMPLICON_STANDARD_SAMPLE = "sample.00001"
AMPLICON_CONTROL_SAMPLE = "BLANK.S4.4.D2"

# Project 1 resolves by bioproject to study 101, project 2 by export id to 102;
# project 3's bioproject names nothing, project 4 has no identifier at all,
# project 5's bioproject is too long for a study ref, and project 6 names
# project 1's study by export id
PROJECT_IDENTITIES = {
    1: ProjectIdentity(1, "P1", ProjectIdentifiers("PRJNA1", None, None)),
    2: ProjectIdentity(2, "P2", ProjectIdentifiers(None, None, "QS2")),
    3: ProjectIdentity(3, "P3", ProjectIdentifiers("PRJNA404", None, None)),
    4: ProjectIdentity(4, "P4", ProjectIdentifiers(None, None, None)),
    5: ProjectIdentity(5, "P5", ProjectIdentifiers(OVERLONG_ACCESSION, None, None)),
    6: ProjectIdentity(6, "P6", ProjectIdentifiers(None, None, "QS101")),
}

# Biosample 29 is retired and linked to study 101 only, and biosample 28 is
# retired with no links; study 101 holds a biosample 25 whose sample_name is "S5"
FACTS = PreflightPresubmitFacts(
    biosample_by_key={
        "biosample_accession": {"SAMN1": 21, "SAMN8": 28, "SAMN9": 29},
        "ena_sample_accession": {},
        "export_entity_id": {"QB22": 22},
        "matrix_tube_id": {TUBE: 23},
    },
    study_by_key={
        "bioproject_accession": {"PRJNA1": 101},
        "ena_study_accession": {},
        "export_entity_id": {"QS2": 102, "QS101": 101},
    },
    legacy_sample_name_matches={101: {"S5": 25}},
    links_of_retired_biosamples={28: frozenset(), 29: frozenset({101})},
)


def _sample(
    idx: int,
    *,
    name: str | None = None,
    sample_type: str = SAMPLE_TYPE_STANDARD,
    accession: str | None = None,
    export_id: str | None = None,
    tube: str | None = None,
    primary: int = 1,
    secondaries: tuple[int, ...] = (),
    do_not_use: bool = False,
) -> InputSampleIdentity:
    return InputSampleIdentity(
        input_sample_idx=idx,
        sample_name=name,
        sample_type=sample_type,
        biosample=InputSampleIdentifiers(accession, None, export_id, tube),
        primary_project_idx=primary,
        secondary_project_idxs=secondaries,
        effective_do_not_use=do_not_use,
        locator=_locator(idx),
    )


def _locator(idx: int) -> str:
    return f"input_sample_idx={idx};run=R1;plate=PL1"


def _item[ItemT: (RequestItemProblem, RequestItemWarning)](
    item_type: type[ItemT], idx: int, message: str
) -> ItemT:
    return item_type(item_id=_locator(idx), message=message)


@pytest.mark.parametrize(
    ("samples", "check_legacy_sample_name", "expected"),
    [
        pytest.param(
            [_sample(1, name="S1", accession="SAMN1")],
            False,
            PreflightPresubmitPlan(),
            id="standard-resolves",
        ),
        pytest.param(
            [_sample(1, name="S1", accession="SAMN404")],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        1,
                        "sample_name 'S1': no biosample has biosample_accession 'SAMN404'",
                    )
                ]
            ),
            id="standard-identifier-names-nothing",
        ),
        pytest.param(
            [_sample(5, name="S5")],
            True,
            PreflightPresubmitPlan(export_ids_to_write_back={5: 25}),
            id="standard-sample-name-match",
        ),
        pytest.param(
            [_sample(6, name="S6")],
            True,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        6,
                        "sample_name 'S6': no biosample in the study with"
                        " bioproject_accession 'PRJNA1' has sample_name 'S6'",
                    )
                ]
            ),
            id="standard-sample-name-no-match",
        ),
        pytest.param(
            [_sample(5, name="S5")],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        5,
                        "sample_name 'S5': has no biosample identifier, and the"
                        " legacy sample_name lookup is off",
                    )
                ]
            ),
            id="standard-no-identifier-lookup-off",
        ),
        pytest.param(
            [_sample(5, name="S5", tube="404")],
            True,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        5,
                        "sample_name 'S5': no biosample has matrix_tube_id '0000000404';"
                        " register it before submitting",
                    )
                ]
            ),
            id="standard-identifier-misses-so-no-sample-name-lookup",
        ),
        pytest.param(
            [_sample(1, name="S1", accession="SAMN1", do_not_use=True)],
            False,
            PreflightPresubmitPlan(
                warnings=[
                    _item(
                        RequestItemWarning,
                        1,
                        "sample_name 'S1': is flagged do-not-use, so presubmit leaves it out",
                    )
                ]
            ),
            id="do-not-use",
        ),
        pytest.param(
            [_sample(7, sample_type="katharoseq_cells_positive_control")],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        7,
                        "control sample_type 'katharoseq_cells_positive_control' has no"
                        " template; every control sample_type needs one",
                    )
                ]
            ),
            id="control-type-unsupported",
        ),
        pytest.param(
            [_sample(8, sample_type="extraction_blank", export_id="QB22", secondaries=(2,))],
            False,
            PreflightPresubmitPlan(study_links_to_add=[(22, 101), (22, 102)]),
            id="control-resolves-active",
        ),
        pytest.param(
            [_sample(9, sample_type="extraction_blank", accession="SAMN9", secondaries=(2,))],
            False,
            PreflightPresubmitPlan(
                warnings=[
                    _item(
                        RequestItemWarning,
                        9,
                        "the biosample with biosample_accession 'SAMN9' is retired, so it is"
                        " not linked to the study with export_entity_id 'QS2'",
                    )
                ]
            ),
            id="control-resolves-retired",
        ),
        pytest.param(
            [_sample(10, sample_type="extraction_blank", tube="404", secondaries=(2,))],
            False,
            PreflightPresubmitPlan(
                control_biosamples_to_create=[
                    ControlBiosampleToCreate(
                        _sample(10, sample_type="extraction_blank", tube="404", secondaries=(2,)),
                        101,
                        (102,),
                        BLANK_TEMPLATE,
                    )
                ]
            ),
            id="control-only-tube-names-nothing",
        ),
        pytest.param(
            [_sample(11, name="BLANK.11", sample_type="extraction_blank")],
            False,
            PreflightPresubmitPlan(
                control_biosamples_to_create=[
                    ControlBiosampleToCreate(
                        _sample(11, name="BLANK.11", sample_type="extraction_blank"),
                        101,
                        (),
                        BLANK_TEMPLATE,
                    )
                ]
            ),
            id="control-no-identifier",
        ),
        pytest.param(
            [_sample(12, sample_type="extraction_blank", export_id="QB404")],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(RequestItemProblem, 12, "no biosample has export_entity_id 'QB404'")
                ]
            ),
            id="control-export-id-names-nothing",
        ),
        pytest.param(
            [_sample(13, sample_type="extraction_blank", accession="SAMN1", tube="404")],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        13,
                        "no biosample has matrix_tube_id '0000000404'; register it before"
                        " submitting",
                    )
                ]
            ),
            id="control-tube-misses-beside-hit",
        ),
        pytest.param(
            [_sample(14, sample_type="extraction_blank", primary=3)],
            False,
            PreflightPresubmitPlan(
                problems=[
                    RequestItemProblem(
                        item_id="P3", message="no study has bioproject_accession 'PRJNA404'"
                    )
                ]
            ),
            id="project-identifier-names-nothing",
        ),
        pytest.param(
            [_sample(15, sample_type="extraction_blank", primary=4)],
            False,
            PreflightPresubmitPlan(
                problems=[RequestItemProblem(item_id="P4", message="has no study identifier")]
            ),
            id="project-no-identifier",
        ),
        pytest.param(
            [_sample(16, sample_type="extraction_blank", primary=5)],
            False,
            PreflightPresubmitPlan(
                problems=[
                    RequestItemProblem(
                        item_id="P5",
                        message="project bioproject_accession: Value should have"
                        f" at most {MAX_ACCESSION_LENGTH} items after validation,"
                        f" not {MAX_ACCESSION_LENGTH + 1}",
                    )
                ]
            ),
            id="project-identifier-refused",
        ),
        pytest.param(
            [_sample(17, name="S17", tube=OVERLONG_TUBE)],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        17,
                        "sample_name 'S17': biosample matrix_tube_id: Value should"
                        f" have at most {MAX_ROSTER_TUBE_TEXT_LENGTH} items after validation,"
                        f" not {MAX_ROSTER_TUBE_TEXT_LENGTH + 1}",
                    )
                ]
            ),
            id="sample-identifier-refused",
        ),
        pytest.param(
            [_sample(18, sample_type="extraction_blank", export_id="QB22", secondaries=(6,))],
            False,
            PreflightPresubmitPlan(study_links_to_add=[(22, 101)]),
            id="control-projects-share-a-study-linked-once",
        ),
        pytest.param(
            [_sample(19, sample_type="extraction_blank", secondaries=(6,))],
            False,
            PreflightPresubmitPlan(
                control_biosamples_to_create=[
                    ControlBiosampleToCreate(
                        _sample(19, sample_type="extraction_blank", secondaries=(6,)),
                        101,
                        (),
                        BLANK_TEMPLATE,
                    )
                ]
            ),
            id="control-projects-share-a-study-created-with-it-once",
        ),
        pytest.param(
            [_sample(21, sample_type="extraction_blank", accession="SAMN8", secondaries=(6,))],
            False,
            PreflightPresubmitPlan(
                warnings=[
                    _item(
                        RequestItemWarning,
                        21,
                        "the biosample with biosample_accession 'SAMN8' is retired, so it is"
                        " not linked to the study with bioproject_accession 'PRJNA1'",
                    )
                ]
            ),
            id="control-retired-projects-share-a-study-warned-once",
        ),
        pytest.param(
            [_sample(22, name="S22", primary=3)],
            True,
            PreflightPresubmitPlan(
                problems=[
                    RequestItemProblem(
                        item_id="P3", message="no study has bioproject_accession 'PRJNA404'"
                    )
                ]
            ),
            id="standard-sample-name-lookup-project-unresolved",
        ),
    ],
)
def test_classify_preflight(samples, check_legacy_sample_name, expected):
    """Tests the case where one rule decides each sample's outcome: the plan
    holds exactly that outcome, and only the projects the samples use."""
    used = {s.primary_project_idx for s in samples} | {
        p for s in samples for p in s.secondary_project_idxs
    }
    project_identities = {idx: PROJECT_IDENTITIES[idx] for idx in sorted(used)}

    plan = classify_preflight(
        samples,
        project_identities,
        TEMPLATES,
        FACTS,
        check_legacy_sample_name=check_legacy_sample_name,
    )

    assert plan == expected


def test_classify_preflight_project_not_in_run_raises():
    """Tests the case where a sample names a project that the run's project list
    lacks: the inputs are inconsistent, so classification raises naming it."""
    sample = _sample(20, primary=99)

    with pytest.raises(MalformedPreflightError, match="project_idx 99"):
        classify_preflight(
            [sample], PROJECT_IDENTITIES, TEMPLATES, FACTS, check_legacy_sample_name=False
        )


async def _seed_caller_and_study(
    conn: asyncpg.Connection, bioproject: str | None = None
) -> tuple[int, int, str]:
    """Seed a caller and a study named by `bioproject`, or by a fresh bioproject
    accession when None; return (caller_idx, study_idx, bioproject_accession)."""
    caller_idx = await seed_user_principal(conn, prefix="psf", suffix="caller")
    bioproject = bioproject or unique_ena_accession("PRJNA")
    study_idx = await insert_study(
        conn,
        owner_idx=caller_idx,
        created_by_idx=caller_idx,
        title="presubmit facts",
        bioproject_accession=bioproject,
    )
    return caller_idx, study_idx, bioproject


async def _seed_biosample(
    conn: asyncpg.Connection,
    *,
    caller_idx: int,
    primary_study_idx: int,
    secondary_study_idxs: tuple[int, ...] = (),
    owner_id_field: str | None = None,
    owner_id_value: str = "owner-id",
    biosample_accession: str | None = None,
    matrix_tube_id: str | None = None,
) -> int:
    """Seed a biosample in `primary_study_idx` (and linked to each secondary)
    whose owner id `owner_id_value` sits in field `owner_id_field`, a fresh
    name when None; return its idx."""
    result = await import_biosample_from_owner_biosample_id(
        conn,
        primary_study_idx=primary_study_idx,
        secondary_study_idxs=secondary_study_idxs,
        owner_idx=caller_idx,
        owner_biosample_id_field_name=owner_id_field or unique_field_name(),
        owner_biosample_id_value=owner_id_value,
        caller_idx=caller_idx,
        metadata={},
        tiers=ADMIN_EVERYWHERE,
        biosample_accession=biosample_accession,
        matrix_tube_id=matrix_tube_id,
    )
    return result.biosample_idx


@pytest.mark.db
async def test_fetch_presubmit_facts(postgres_pool):
    """Tests the case where samples are named by external identifiers: a live
    and a retired biosample are found, the retired one with every link row it
    has, a value naming nothing is absent, and a do-not-use sample is not
    looked up."""
    async with rolled_back(postgres_pool) as conn:
        # One live biosample by accession; one retired, by tube, with a retired
        # link to a second study; one that only a do-not-use sample names
        caller_idx, study_idx, bioproject = await _seed_caller_and_study(conn)
        _, other_study_idx, _ = await _seed_caller_and_study(conn)
        live_accession = unique_ena_accession("SAMN")
        live_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            biosample_accession=live_accession,
        )
        tube = unique_matrix_tube_id()
        retired_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            secondary_study_idxs=(other_study_idx,),
            matrix_tube_id=tube,
        )
        await retire_biosample_to_study_link(
            conn, biosample_idx=retired_idx, study_idx=other_study_idx, retired_by_idx=caller_idx
        )
        await retire_biosample(conn, biosample_idx=retired_idx, retired_by_idx=caller_idx)
        unused_accession = unique_ena_accession("SAMN")
        await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            biosample_accession=unused_accession,
        )

        input_sample_identities = [
            _sample(1, accession=live_accession),
            _sample(2, sample_type="extraction_blank", tube=tube.lstrip("0")),
            _sample(3, accession=unique_ena_accession("SAMN")),
            _sample(4, accession=unused_accession, do_not_use=True),
        ]
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        facts = await fetch_presubmit_facts(
            conn,
            input_sample_identities,
            project_identities,
            check_legacy_sample_name=False,
            tiers=ADMIN_EVERYWHERE,
        )

    expected = PreflightPresubmitFacts(
        biosample_by_key={
            **NO_BIOSAMPLES,
            "biosample_accession": {live_accession: live_idx},
            "matrix_tube_id": {tube: retired_idx},
        },
        study_by_key={**NO_STUDIES, "bioproject_accession": {bioproject: study_idx}},
        legacy_sample_name_matches={},
        links_of_retired_biosamples={retired_idx: frozenset({study_idx, other_study_idx})},
    )
    assert facts == expected


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name(postgres_pool):
    """Tests the case where the legacy sample_name lookup is on: a standard
    sample with no biosample identifier is found by its sample_name in its
    primary study, a sample_name naming nothing is absent, and a control is not
    looked up by its sample_name."""
    async with rolled_back(postgres_pool) as conn:
        # Two biosamples whose sample_name field holds "S1" and "BLANK.1"
        caller_idx, study_idx, bioproject = await _seed_caller_and_study(conn)
        named_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            owner_id_field=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            owner_id_value="S1",
        )
        await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            owner_id_field=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            owner_id_value="BLANK.1",
        )

        input_sample_identities = [
            _sample(1, name="S1"),
            _sample(2, name="S2"),
            _sample(3, name="BLANK.1", sample_type="extraction_blank"),
        ]
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        facts = await fetch_presubmit_facts(
            conn,
            input_sample_identities,
            project_identities,
            check_legacy_sample_name=True,
            tiers=ADMIN_EVERYWHERE,
        )

    expected = PreflightPresubmitFacts(
        biosample_by_key=NO_BIOSAMPLES,
        study_by_key={**NO_STUDIES, "bioproject_accession": {bioproject: study_idx}},
        legacy_sample_name_matches={study_idx: {"S1": named_idx}},
        links_of_retired_biosamples={},
    )
    assert facts == expected


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name_off(postgres_pool):
    """Tests the case where the legacy sample_name lookup is off: a study with
    no sample_name field is not read, so nothing is matched and nothing is
    raised."""
    async with rolled_back(postgres_pool) as conn:
        _, study_idx, bioproject = await _seed_caller_and_study(conn)
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        facts = await fetch_presubmit_facts(
            conn,
            [_sample(1, name="S1")],
            project_identities,
            check_legacy_sample_name=False,
            tiers=ADMIN_EVERYWHERE,
        )

    expected = PreflightPresubmitFacts(
        biosample_by_key=NO_BIOSAMPLES,
        study_by_key={**NO_STUDIES, "bioproject_accession": {bioproject: study_idx}},
        legacy_sample_name_matches={},
        links_of_retired_biosamples={},
    )
    assert facts == expected


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name_field_missing_raises(postgres_pool):
    """Tests the case where the legacy sample_name lookup is on but the primary
    study has no sample_name field: the lookup's exception is raised, naming
    the field."""
    async with rolled_back(postgres_pool) as conn:
        _, _, bioproject = await _seed_caller_and_study(conn)
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        with pytest.raises(MetadataUnknownFieldsError) as caught:
            await fetch_presubmit_facts(
                conn,
                [_sample(1, name="S1")],
                project_identities,
                check_legacy_sample_name=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert vars(caught.value) == {"field_keys": [LEGACY_SAMPLE_NAME_DISPLAY_NAME]}


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name_absent_raises(postgres_pool):
    """Tests the case where the legacy sample_name lookup is on and a standard
    sample has neither a biosample identifier nor a sample_name, which the
    preflight's schema forbids: the read raises, naming the sample by locator."""
    async with rolled_back(postgres_pool) as conn:
        _, _, bioproject = await _seed_caller_and_study(conn)
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        with pytest.raises(MalformedPreflightError) as caught:
            await fetch_presubmit_facts(
                conn,
                [_sample(1)],
                project_identities,
                check_legacy_sample_name=True,
                tiers=ADMIN_EVERYWHERE,
            )

    expected = f"input sample {_locator(1)} has neither a biosample identifier nor a sample_name"
    assert str(caught.value) == expected


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name_project_missing(postgres_pool):
    """Tests the case where the legacy sample_name lookup is on and a sample's
    primary project is not among the projects: the sample is not looked up, and
    nothing is raised."""
    async with rolled_back(postgres_pool) as conn:
        _, study_idx, bioproject = await _seed_caller_and_study(conn)
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        facts = await fetch_presubmit_facts(
            conn,
            [_sample(1, name="S1", primary=99)],
            project_identities,
            check_legacy_sample_name=True,
            tiers=ADMIN_EVERYWHERE,
        )

    expected = PreflightPresubmitFacts(
        biosample_by_key=NO_BIOSAMPLES,
        study_by_key={**NO_STUDIES, "bioproject_accession": {bioproject: study_idx}},
        legacy_sample_name_matches={},
        links_of_retired_biosamples={},
    )
    assert facts == expected


def _edit_preflight(
    preflight_bytes: bytes,
    *,
    keep: set[int],
    clear: dict[int, tuple[InputSampleIdentifierKind, ...]],
) -> bytes:
    """Return `preflight_bytes` with every input sample outside `keep` flagged
    do-not-use and, for each input_sample_idx in `clear`, those identifier
    kinds cleared."""
    sqlite_conn = load_db_bytes(preflight_bytes)
    try:
        for input_sample_identity in get_input_sample_identities(
            sqlite_conn, include_do_not_use=True
        ):
            if input_sample_identity.input_sample_idx not in keep:
                set_input_sample_do_not_use(sqlite_conn, input_sample_identity.input_sample_idx)
        for input_sample_idx, identifier_kinds in clear.items():
            for identifier_kind in identifier_kinds:
                set_input_sample_identifier(
                    sqlite_conn, identifier_kind, None, input_sample_idx=input_sample_idx
                )
        edited = dump_db_bytes(sqlite_conn)
    finally:
        sqlite_conn.close()
    return edited


def _read_preflight(
    preflight_bytes: bytes,
) -> tuple[list[InputSampleIdentity], dict[int, ProjectIdentity]]:
    """Return every input sample's identity, do-not-use ones included, and the
    project identities of `preflight_bytes`."""
    sqlite_conn = load_db_bytes(preflight_bytes)
    try:
        input_sample_identities = get_input_sample_identities(sqlite_conn, include_do_not_use=True)
        project_identities = get_project_identities(sqlite_conn)
    finally:
        sqlite_conn.close()
    return input_sample_identities, project_identities


def _by_sample_name(
    input_sample_identities: list[InputSampleIdentity], sample_name: str
) -> InputSampleIdentity:
    """Return the input sample whose sample_name is `sample_name`."""
    (named,) = (
        input_sample_identity
        for input_sample_identity in input_sample_identities
        if input_sample_identity.sample_name == sample_name
    )
    return named


def _do_not_use_warnings(
    input_sample_identities: list[InputSampleIdentity],
) -> list[RequestItemWarning]:
    """Return the warning presubmit gives each do-not-use sample, in order."""
    warnings = [
        RequestItemWarning(
            item_id=input_sample_identity.locator,
            message=f"sample_name {input_sample_identity.sample_name!r}: is flagged"
            " do-not-use, so presubmit leaves it out",
        )
        for input_sample_identity in input_sample_identities
        if input_sample_identity.effective_do_not_use
    ]
    return warnings


async def _fetch_active_linked_study_idxs(
    conn: asyncpg.Connection, biosample_idx: int
) -> list[int]:
    """Return the study_idxs that `biosample_idx` has an active link to, ascending."""
    rows = await conn.fetch(
        "SELECT study_idx FROM qiita.biosample_to_study"
        " WHERE biosample_idx = $1 AND NOT retired ORDER BY study_idx",
        biosample_idx,
    )
    study_idxs = [row["study_idx"] for row in rows]
    return study_idxs


@pytest.mark.db
async def test_presubmit_preflight_legacy_write_back(postgres_pool, build_amplicon_preflight):
    """Tests the case where a standard sample is named only by its sample_name
    and the legacy lookup is on: the returned preflight carries the matched
    biosample's export id, and every do-not-use sample gets a warning."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = _read_preflight(original)
    standard = _by_sample_name(original_identities, AMPLICON_STANDARD_SAMPLE)
    preflight_bytes = _edit_preflight(
        original,
        keep={standard.input_sample_idx},
        clear={standard.input_sample_idx: ("biosample_accession", "matrix_tube_id")},
    )
    input_sample_identities, project_identities = _read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()

    async with rolled_back(postgres_pool) as conn:
        # A biosample whose sample_name field in the project's study holds the name
        caller_idx, study_idx, _ = await _seed_caller_and_study(
            conn, project_identity.identifiers.bioproject_accession
        )
        biosample_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            owner_id_field=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            owner_id_value=standard.sample_name,
        )
        export_id = await conn.fetchval(
            "SELECT export_entity_id FROM qiita.exported_entity WHERE biosample_idx = $1",
            biosample_idx,
        )

        result = await presubmit_preflight(
            conn,
            preflight_bytes,
            caller_idx=caller_idx,
            tiers=ADMIN_EVERYWHERE,
            check_legacy_sample_name=True,
        )

    expected = PreflightPresubmitResult(
        presubmitted_preflight=result.presubmitted_preflight,
        problems=[],
        warnings=_do_not_use_warnings(input_sample_identities),
        item_count=len(input_sample_identities) + len(project_identities),
    )
    assert result == expected

    # The written-back export id is the sample's only identifier
    returned_identities, _ = _read_preflight(result.presubmitted_preflight)
    returned_by_idx = {i.input_sample_idx: i for i in returned_identities}
    actual_identifiers = returned_by_idx[standard.input_sample_idx].biosample
    assert actual_identifiers == InputSampleIdentifiers(None, None, export_id, None)


@pytest.mark.db
async def test_presubmit_preflight_links_existing_control(postgres_pool, build_amplicon_preflight):
    """Tests the case where a control's tube names an existing active biosample
    linked elsewhere: that biosample is linked to the project's study, and the
    preflight is returned."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = _read_preflight(original)
    control = _by_sample_name(original_identities, AMPLICON_CONTROL_SAMPLE)
    preflight_bytes = _edit_preflight(
        original,
        keep={control.input_sample_idx},
        clear={control.input_sample_idx: ("biosample_accession",)},
    )
    input_sample_identities, project_identities = _read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()

    async with rolled_back(postgres_pool) as conn:
        # The control's biosample exists, linked only to another study
        caller_idx, study_idx, _ = await _seed_caller_and_study(
            conn, project_identity.identifiers.bioproject_accession
        )
        _, other_study_idx, _ = await _seed_caller_and_study(conn)
        biosample_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=other_study_idx,
            matrix_tube_id=normalize_matrix_tube_id(control.biosample.matrix_tube_id),
        )

        result = await presubmit_preflight(
            conn,
            preflight_bytes,
            caller_idx=caller_idx,
            tiers=ADMIN_EVERYWHERE,
            check_legacy_sample_name=False,
        )
        linked_study_idxs = await _fetch_active_linked_study_idxs(conn, biosample_idx)

    expected = (
        PreflightPresubmitResult(
            presubmitted_preflight=result.presubmitted_preflight,
            problems=[],
            warnings=_do_not_use_warnings(input_sample_identities),
            item_count=len(input_sample_identities) + len(project_identities),
        ),
        sorted([study_idx, other_study_idx]),
    )
    assert (result, linked_study_idxs) == expected

    # The existing control keeps exactly the identifiers it was uploaded with
    returned_identities, _ = _read_preflight(result.presubmitted_preflight)
    uploaded_control = _by_sample_name(input_sample_identities, AMPLICON_CONTROL_SAMPLE)
    returned_control = _by_sample_name(returned_identities, AMPLICON_CONTROL_SAMPLE)
    assert returned_control.biosample == uploaded_control.biosample


@pytest.mark.db
async def test_presubmit_preflight_problems(postgres_pool, build_amplicon_preflight):
    """Tests the case where a standard sample's accession names nothing: the
    problem is returned with no preflight, and the link the control would
    otherwise get is not added."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = _read_preflight(original)
    standard = _by_sample_name(original_identities, AMPLICON_STANDARD_SAMPLE)
    control = _by_sample_name(original_identities, AMPLICON_CONTROL_SAMPLE)
    preflight_bytes = _edit_preflight(
        original,
        keep={standard.input_sample_idx, control.input_sample_idx},
        clear={
            standard.input_sample_idx: ("matrix_tube_id",),
            control.input_sample_idx: ("biosample_accession",),
        },
    )
    input_sample_identities, project_identities = _read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()

    async with rolled_back(postgres_pool) as conn:
        # The control's biosample exists in another study; the standard's does not
        caller_idx, _, _ = await _seed_caller_and_study(
            conn, project_identity.identifiers.bioproject_accession
        )
        _, other_study_idx, _ = await _seed_caller_and_study(conn)
        biosample_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=other_study_idx,
            matrix_tube_id=normalize_matrix_tube_id(control.biosample.matrix_tube_id),
        )

        result = await presubmit_preflight(
            conn,
            preflight_bytes,
            caller_idx=caller_idx,
            tiers=ADMIN_EVERYWHERE,
            check_legacy_sample_name=False,
        )
        linked_study_idxs = await _fetch_active_linked_study_idxs(conn, biosample_idx)

    accession = standard.biosample.biosample_accession
    expected = (
        PreflightPresubmitResult(
            presubmitted_preflight=None,
            problems=[
                RequestItemProblem(
                    item_id=standard.locator,
                    message=f"sample_name {standard.sample_name!r}: no biosample has"
                    f" biosample_accession {accession!r}",
                )
            ],
            warnings=_do_not_use_warnings(input_sample_identities),
            item_count=len(input_sample_identities) + len(project_identities),
        ),
        [other_study_idx],
    )
    assert (result, linked_study_idxs) == expected


@pytest.mark.db
@pytest.mark.parametrize("kind", ["not-sqlite", "truncated"])
async def test_presubmit_preflight_malformed(postgres_pool, build_amplicon_preflight, kind):
    """Tests the case where the uploaded bytes are not a SQLite database, or are
    one cut short: MalformedPreflightError is raised."""
    whole = build_amplicon_preflight().read_bytes()
    preflight_bytes = b"not a preflight" if kind == "not-sqlite" else whole[:4096]

    async with rolled_back(postgres_pool) as conn:
        caller_idx, _, _ = await _seed_caller_and_study(conn)
        with pytest.raises(MalformedPreflightError):
            await presubmit_preflight(
                conn,
                preflight_bytes,
                caller_idx=caller_idx,
                tiers=ADMIN_EVERYWHERE,
                check_legacy_sample_name=False,
            )
