"""The presubmit rules for a preflight, and the database reads behind them.

The rules are pure: the facts the database would supply are handed in, so every
rule is exercised without Postgres. The reads are db-marked test by test, and
each runs in a transaction that is rolled back.
"""

import hashlib
from uuid import uuid5

import asyncpg
import pytest
from qiita_common.auth_constants import MAX_ACCESSION_LENGTH
from qiita_common.control_types import PreflightControlTemplate, load_preflight_control_templates
from qiita_common.models import (
    BIOSAMPLE_FIELD_CONTROL_SOURCE,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    MissingReasonRef,
    RequestItemProblem,
    RequestItemWarning,
    TerminologyTermRef,
    normalize_matrix_tube_id,
)
from qiita_common.models.biosample import MAX_ROSTER_TUBE_TEXT_LENGTH
from run_preflight import (
    InputSampleIdentifiers,
    InputSampleIdentity,
    ProjectIdentity,
)
from run_preflight.constants import (
    DB_TYPE_EXTRACTION_BLANK,
    DB_TYPE_KATHAROSEQ_POSITIVE,
    SAMPLE_TYPE_STANDARD,
)
from run_preflight.db import ProjectIdentifiers

from qiita_control_plane.preflight_presubmit import (
    CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD,
    CONSTRUCTED_OWNER_BIOSAMPLE_ID_NAMESPACE,
    LEGACY_SAMPLE_NAME_DISPLAY_NAME,
    ControlBiosampleToCreate,
    LegacySampleNameFieldError,
    MalformedPreflightError,
    PreflightPresubmitFacts,
    PreflightPresubmitPlan,
    PreflightPresubmitResult,
    _constructed_owner_biosample_id,
    _control_source,
    _create_control_biosample,
    classify_preflight,
    fetch_presubmit_facts,
    presubmit_preflight,
)
from qiita_control_plane.repositories._sample_helpers import (
    fetch_global_metadata,
    fetch_local_metadata,
    fetch_metadata_checklist_idx_by_name,
    resolve_local_study_field,
)
from qiita_control_plane.repositories.biosample import (
    fetch_biosamples_by_idxs,
    import_biosample_from_owner_biosample_id,
)
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.study import insert_study
from qiita_control_plane.testing.db_seeds import (
    retire_biosample,
    retire_biosample_to_study_link,
    seed_user_principal,
)
from qiita_control_plane.testing.postgres import rolled_back
from qiita_control_plane.testing.preflight import (
    AMPLICON_CONTROL_SAMPLE,
    AMPLICON_CONTROL_SAMPLE_STORED_TUBE,
    AMPLICON_SECOND_CONTROL_SAMPLE,
    AMPLICON_STANDARD_SAMPLE,
    by_sample_name,
    do_not_use_warnings,
    edit_preflight,
    read_preflight,
)
from qiita_control_plane.testing.tiers import ADMIN_EVERYWHERE
from qiita_control_plane.testing.unique_names import (
    unique_ena_accession,
    unique_field_name,
    unique_matrix_tube_id,
)

TUBE = "0363157924"
FAKE_PREFLIGHT_SHA256 = "ab" * 32
OVERLONG_ACCESSION = "P" * (MAX_ACCESSION_LENGTH + 1)
OVERLONG_TUBE = "1" * (MAX_ROSTER_TUBE_TEXT_LENGTH + 1)
BLANK_TEMPLATE = PreflightControlTemplate(
    qiita_sample_type_term_id="control_blank",
    metadata_checklist="ERC000011",
    fixed_metadata={"taxon_id": "256318"},
)
TEMPLATES = {DB_TYPE_EXTRACTION_BLANK: BLANK_TEMPLATE}
# Every lookup key of each kind, holding nothing, as a read that finds nothing returns them
NO_BIOSAMPLES = {
    "biosample_accession": {},
    "ena_sample_accession": {},
    "export_entity_id": {},
    "matrix_tube_id": {},
}
NO_STUDIES = {"bioproject_accession": {}, "ena_study_accession": {}, "export_entity_id": {}}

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
# retired with no links; biosample 27 is live, with a retired link to study 102;
# input sample 5's sample_name matches biosample 25; an earlier presubmit of the
# file created biosample 22 for input sample 30 and biosample 29 for 31
FACTS = PreflightPresubmitFacts(
    biosample_by_key={
        "biosample_accession": {"SAMN1": 21, "SAMN7": 27, "SAMN8": 28, "SAMN9": 29},
        "ena_sample_accession": {},
        "export_entity_id": {"QB22": 22},
        "matrix_tube_id": {TUBE: 23},
    },
    study_by_key={
        "bioproject_accession": {"PRJNA1": 101},
        "ena_study_accession": {},
        "export_entity_id": {"QS2": 102, "QS101": 101},
    },
    legacy_sample_name_matches={5: 25},
    links_of_retired_biosamples={28: frozenset(), 29: frozenset({101})},
    retired_links_of_live_biosamples={27: frozenset({102})},
    previously_created_controls={30: 22, 31: 29},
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
            # A control sample_type with no template
            [_sample(7, sample_type="mock_community_positive_control")],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(
                        RequestItemProblem,
                        7,
                        "control sample_type 'mock_community_positive_control' has no"
                        " template; every control sample_type needs one",
                    )
                ]
            ),
            id="control-type-unsupported",
        ),
        pytest.param(
            [_sample(8, sample_type=DB_TYPE_EXTRACTION_BLANK, export_id="QB22", secondaries=(2,))],
            False,
            PreflightPresubmitPlan(study_links_to_add=[(22, 101), (22, 102)]),
            id="control-resolves-active",
        ),
        pytest.param(
            [_sample(9, sample_type=DB_TYPE_EXTRACTION_BLANK, accession="SAMN9", secondaries=(2,))],
            False,
            PreflightPresubmitPlan(
                warnings=[
                    _item(
                        RequestItemWarning,
                        9,
                        "the biosample with biosample_accession 'SAMN9' is retired, so it is"
                        " not linked to the study with export_entity_id 'QS2', and the"
                        " sequenced sample for this well will be refused until the biosample"
                        " is un-retired",
                    )
                ]
            ),
            id="control-resolves-retired",
        ),
        pytest.param(
            [_sample(9, sample_type=DB_TYPE_EXTRACTION_BLANK, accession="SAMN9")],
            False,
            PreflightPresubmitPlan(
                warnings=[
                    _item(
                        RequestItemWarning,
                        9,
                        "the biosample with biosample_accession 'SAMN9' is retired and the"
                        " sequenced sample for this well will be refused until the biosample"
                        " is un-retired",
                    )
                ]
            ),
            id="control-resolves-retired-linked-to-every-study",
        ),
        pytest.param(
            [
                _sample(
                    26, sample_type=DB_TYPE_EXTRACTION_BLANK, accession="SAMN7", secondaries=(2,)
                )
            ],
            False,
            PreflightPresubmitPlan(
                study_links_to_add=[(27, 101)],
                warnings=[
                    _item(
                        RequestItemWarning,
                        26,
                        "the link between the biosample with biosample_accession 'SAMN7' and"
                        " the study with export_entity_id 'QS2' is retired, so presubmit does"
                        " not relink them",
                    )
                ],
            ),
            id="control-resolves-live-with-retired-link",
        ),
        pytest.param(
            [_sample(30, sample_type=DB_TYPE_EXTRACTION_BLANK, secondaries=(2,))],
            False,
            PreflightPresubmitPlan(
                study_links_to_add=[(22, 101), (22, 102)], export_ids_to_write_back={30: 22}
            ),
            id="control-previously-created-live",
        ),
        pytest.param(
            [_sample(31, sample_type=DB_TYPE_EXTRACTION_BLANK, secondaries=(2,))],
            False,
            PreflightPresubmitPlan(
                export_ids_to_write_back={31: 29},
                warnings=[
                    _item(
                        RequestItemWarning,
                        31,
                        "the biosample that an earlier presubmit of this file created is"
                        " retired, so it is not linked to the study with export_entity_id"
                        " 'QS2', and the sequenced sample for this well will be refused until"
                        " the biosample is un-retired",
                    )
                ],
            ),
            id="control-previously-created-retired",
        ),
        pytest.param(
            [_sample(10, sample_type=DB_TYPE_EXTRACTION_BLANK, tube="404", secondaries=(2,))],
            False,
            PreflightPresubmitPlan(
                control_biosamples_to_create=[
                    ControlBiosampleToCreate(
                        _sample(
                            10, sample_type=DB_TYPE_EXTRACTION_BLANK, tube="404", secondaries=(2,)
                        ),
                        101,
                        (102,),
                        BLANK_TEMPLATE,
                    )
                ]
            ),
            id="control-only-tube-names-nothing",
        ),
        pytest.param(
            [_sample(11, name="BLANK.11", sample_type=DB_TYPE_EXTRACTION_BLANK)],
            False,
            PreflightPresubmitPlan(
                control_biosamples_to_create=[
                    ControlBiosampleToCreate(
                        _sample(11, name="BLANK.11", sample_type=DB_TYPE_EXTRACTION_BLANK),
                        101,
                        (),
                        BLANK_TEMPLATE,
                    )
                ]
            ),
            id="control-no-identifier",
        ),
        pytest.param(
            [_sample(12, sample_type=DB_TYPE_EXTRACTION_BLANK, export_id="QB404")],
            False,
            PreflightPresubmitPlan(
                problems=[
                    _item(RequestItemProblem, 12, "no biosample has export_entity_id 'QB404'")
                ]
            ),
            id="control-export-id-names-nothing",
        ),
        pytest.param(
            [_sample(13, sample_type=DB_TYPE_EXTRACTION_BLANK, accession="SAMN1", tube="404")],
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
            [_sample(14, sample_type=DB_TYPE_EXTRACTION_BLANK, primary=3)],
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
            [_sample(15, sample_type=DB_TYPE_EXTRACTION_BLANK, primary=4)],
            False,
            PreflightPresubmitPlan(
                problems=[RequestItemProblem(item_id="P4", message="has no study identifier")]
            ),
            id="project-no-identifier",
        ),
        pytest.param(
            [_sample(16, sample_type=DB_TYPE_EXTRACTION_BLANK, primary=5)],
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
            [_sample(18, sample_type=DB_TYPE_EXTRACTION_BLANK, export_id="QB22", secondaries=(6,))],
            False,
            PreflightPresubmitPlan(study_links_to_add=[(22, 101)]),
            id="control-projects-share-a-study-linked-once",
        ),
        pytest.param(
            [_sample(19, sample_type=DB_TYPE_EXTRACTION_BLANK, secondaries=(6,))],
            False,
            PreflightPresubmitPlan(
                control_biosamples_to_create=[
                    ControlBiosampleToCreate(
                        _sample(19, sample_type=DB_TYPE_EXTRACTION_BLANK, secondaries=(6,)),
                        101,
                        (),
                        BLANK_TEMPLATE,
                    )
                ]
            ),
            id="control-projects-share-a-study-created-with-it-once",
        ),
        pytest.param(
            [
                _sample(23, sample_type=DB_TYPE_EXTRACTION_BLANK, tube="404"),
                _sample(24, sample_type=DB_TYPE_EXTRACTION_BLANK, tube="0000000404"),
            ],
            False,
            PreflightPresubmitPlan(
                control_biosamples_to_create=[
                    ControlBiosampleToCreate(
                        _sample(23, sample_type=DB_TYPE_EXTRACTION_BLANK, tube="404"),
                        101,
                        (),
                        BLANK_TEMPLATE,
                    ),
                    ControlBiosampleToCreate(
                        _sample(24, sample_type=DB_TYPE_EXTRACTION_BLANK, tube="0000000404"),
                        101,
                        (),
                        BLANK_TEMPLATE,
                    ),
                ],
                problems=[
                    _item(
                        RequestItemProblem,
                        23,
                        f"shares matrix_tube_id '0000000404' with {_locator(24)}, and"
                        " presubmit cannot create a biosample for a tube that several"
                        " controls share",
                    ),
                    _item(
                        RequestItemProblem,
                        24,
                        f"shares matrix_tube_id '0000000404' with {_locator(23)}, and"
                        " presubmit cannot create a biosample for a tube that several"
                        " controls share",
                    ),
                ],
            ),
            id="controls-to-create-share-a-tube",
        ),
        pytest.param(
            [
                _sample(
                    21, sample_type=DB_TYPE_EXTRACTION_BLANK, accession="SAMN8", secondaries=(6,)
                )
            ],
            False,
            PreflightPresubmitPlan(
                warnings=[
                    _item(
                        RequestItemWarning,
                        21,
                        "the biosample with biosample_accession 'SAMN8' is retired, so it is"
                        " not linked to the study with bioproject_accession 'PRJNA1', and the"
                        " sequenced sample for this well will be refused until the biosample"
                        " is un-retired",
                    )
                ]
            ),
            id="control-retired-projects-share-a-study-warned-once",
        ),
        pytest.param(
            [
                _sample(
                    32, sample_type=DB_TYPE_EXTRACTION_BLANK, accession="SAMN8", secondaries=(2,)
                )
            ],
            False,
            PreflightPresubmitPlan(
                warnings=[
                    _item(
                        RequestItemWarning,
                        32,
                        "the biosample with biosample_accession 'SAMN8' is retired, so it is"
                        " not linked to the study with bioproject_accession 'PRJNA1' or the"
                        " study with export_entity_id 'QS2', and the sequenced sample for this"
                        " well will be refused until the biosample is un-retired",
                    )
                ]
            ),
            id="control-retired-unlinked-from-two-studies",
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
    """Tests the case where one rule decides each input sample's outcome: the
    plan holds exactly that outcome, and only the projects the input samples
    use."""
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
    """Tests the case where an input sample names a project that the run's
    project list lacks: the inputs are inconsistent, so classification raises
    naming it."""
    sample = _sample(20, primary=99)

    with pytest.raises(MalformedPreflightError, match="project_idx 99"):
        classify_preflight(
            [sample], PROJECT_IDENTITIES, TEMPLATES, FACTS, check_legacy_sample_name=False
        )


def test__constructed_owner_biosample_id():
    """Tests the case where a fixed control's owner biosample id is derived: the id
    equals a stored literal, so any change to its derivation fails here."""
    control = _sample(7, sample_type=DB_TYPE_EXTRACTION_BLANK)
    control_source = _control_source(FAKE_PREFLIGHT_SHA256, control)

    owner_biosample_id = _constructed_owner_biosample_id(control_source)

    assert owner_biosample_id == "c4d3e0d0-d90c-5667-aa30-be1b6013475c"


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
    owner_biosample_id_field_name: str | None = None,
    owner_biosample_id_value: str = "owner-id",
    biosample_accession: str | None = None,
    matrix_tube_id: str | None = None,
) -> int:
    """Seed a biosample in `primary_study_idx` (and linked to each secondary)
    whose owner biosample id `owner_biosample_id_value` sits in field
    `owner_biosample_id_field_name`, a fresh name when None; return its idx."""
    result = await import_biosample_from_owner_biosample_id(
        conn,
        primary_study_idx=primary_study_idx,
        secondary_study_idxs=secondary_study_idxs,
        owner_idx=caller_idx,
        owner_biosample_id_field_name=owner_biosample_id_field_name or unique_field_name(),
        owner_biosample_id_value=owner_biosample_id_value,
        caller_idx=caller_idx,
        metadata={},
        tiers=ADMIN_EVERYWHERE,
        biosample_accession=biosample_accession,
        matrix_tube_id=matrix_tube_id,
    )
    return result.biosample_idx


@pytest.mark.db
async def test_fetch_presubmit_facts(postgres_pool):
    """Tests the case where input samples are named by external identifiers: a
    live and a retired biosample are found, the retired one with every link row
    it has and the live one with its retired links, a value naming nothing is
    absent, and a do-not-use input sample is not looked up."""
    async with rolled_back(postgres_pool) as conn:
        # One live biosample by accession, with a retired link to a second study;
        # one retired, by tube, with a retired link to that study; one that only a
        # do-not-use input sample names
        caller_idx, study_idx, bioproject = await _seed_caller_and_study(conn)
        _, other_study_idx, _ = await _seed_caller_and_study(conn)
        live_accession = unique_ena_accession("SAMN")
        live_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            secondary_study_idxs=(other_study_idx,),
            biosample_accession=live_accession,
        )
        await retire_biosample_to_study_link(
            conn, biosample_idx=live_idx, study_idx=other_study_idx, retired_by_idx=caller_idx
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
            _sample(2, sample_type=DB_TYPE_EXTRACTION_BLANK, tube=tube.lstrip("0")),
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
            preflight_sha256=FAKE_PREFLIGHT_SHA256,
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
        retired_links_of_live_biosamples={live_idx: frozenset({other_study_idx})},
    )
    assert facts == expected


@pytest.mark.db
async def test_fetch_presubmit_facts_previously_created_control(postgres_pool):
    """Tests the case where a biosample in a nameless control's primary study holds
    the owner biosample id derived from the file's hash and that control's
    locator: that biosample is found for the control, with its links read, and a
    nameless control whose derived id no biosample holds finds nothing."""
    found_control = _sample(1, sample_type=DB_TYPE_EXTRACTION_BLANK)
    unmatched_control = _sample(2, sample_type=DB_TYPE_EXTRACTION_BLANK)
    control_source = f"preflight_sha256={FAKE_PREFLIGHT_SHA256};{found_control.locator}"
    owner_biosample_id = str(uuid5(CONSTRUCTED_OWNER_BIOSAMPLE_ID_NAMESPACE, control_source))

    async with rolled_back(postgres_pool) as conn:
        # The biosample an earlier presubmit of this file created for the first control
        caller_idx, study_idx, bioproject = await _seed_caller_and_study(conn)
        biosample_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            owner_biosample_id_field_name=CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD,
            owner_biosample_id_value=owner_biosample_id,
        )

        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        facts = await fetch_presubmit_facts(
            conn,
            [found_control, unmatched_control],
            project_identities,
            preflight_sha256=FAKE_PREFLIGHT_SHA256,
            check_legacy_sample_name=False,
            tiers=ADMIN_EVERYWHERE,
        )

    expected = PreflightPresubmitFacts(
        biosample_by_key=NO_BIOSAMPLES,
        study_by_key={**NO_STUDIES, "bioproject_accession": {bioproject: study_idx}},
        retired_links_of_live_biosamples={biosample_idx: frozenset()},
        previously_created_controls={1: biosample_idx},
    )
    assert facts == expected


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name(postgres_pool):
    """Tests the case where the legacy sample_name lookup is on: a standard
    input sample with no biosample identifier is found by its sample_name in its
    primary study, a sample_name naming nothing is absent, and a control is not
    looked up by its sample_name."""
    async with rolled_back(postgres_pool) as conn:
        # Two biosamples whose sample_name field holds "S1" and "BLANK.1"
        caller_idx, study_idx, bioproject = await _seed_caller_and_study(conn)
        named_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            owner_biosample_id_field_name=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            owner_biosample_id_value="S1",
        )
        await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            owner_biosample_id_field_name=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            owner_biosample_id_value="BLANK.1",
        )

        input_sample_identities = [
            _sample(1, name="S1"),
            _sample(2, name="S2"),
            _sample(3, name="BLANK.1", sample_type=DB_TYPE_EXTRACTION_BLANK),
        ]
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        facts = await fetch_presubmit_facts(
            conn,
            input_sample_identities,
            project_identities,
            preflight_sha256=FAKE_PREFLIGHT_SHA256,
            check_legacy_sample_name=True,
            tiers=ADMIN_EVERYWHERE,
        )

    expected = PreflightPresubmitFacts(
        biosample_by_key=NO_BIOSAMPLES,
        study_by_key={**NO_STUDIES, "bioproject_accession": {bioproject: study_idx}},
        legacy_sample_name_matches={1: named_idx},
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
            preflight_sha256=FAKE_PREFLIGHT_SHA256,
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
@pytest.mark.parametrize(
    ("seed_non_unique_field", "expected_template"),
    [
        pytest.param(
            False,
            "{study} has no biosample field 'sample_name', so the legacy sample_name"
            " lookup cannot run there",
            id="field-missing",
        ),
        pytest.param(
            True,
            "{study}'s biosample field 'sample_name' is not unique within the study,"
            " so the legacy sample_name lookup cannot run there",
            id="field-not-unique",
        ),
    ],
)
async def test_fetch_presubmit_facts_legacy_sample_name_field_unusable_raises(
    postgres_pool, seed_non_unique_field, expected_template
):
    """Tests the case where the legacy sample_name lookup is on but the primary
    study has no sample_name field, or one that is not unique within the study:
    LegacySampleNameFieldError is raised, naming the study by the project's
    identifier."""
    async with rolled_back(postgres_pool) as conn:
        caller_idx, study_idx, bioproject = await _seed_caller_and_study(conn)
        if seed_non_unique_field:
            await resolve_local_study_field(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                study_idx=study_idx,
                display_name=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
                created_by_idx=caller_idx,
            )
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        with pytest.raises(LegacySampleNameFieldError) as caught:
            await fetch_presubmit_facts(
                conn,
                [_sample(1, name="S1")],
                project_identities,
                preflight_sha256=FAKE_PREFLIGHT_SHA256,
                check_legacy_sample_name=True,
                tiers=ADMIN_EVERYWHERE,
            )

    study = f"the study with bioproject_accession {bioproject!r}"
    assert str(caught.value) == expected_template.format(study=study)


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name_absent_raises(postgres_pool):
    """Tests the case where the legacy sample_name lookup is on and a standard
    input sample has neither a biosample identifier nor a sample_name, which the
    preflight's schema forbids: the read raises, naming the input sample by
    locator."""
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
                preflight_sha256=FAKE_PREFLIGHT_SHA256,
                check_legacy_sample_name=True,
                tiers=ADMIN_EVERYWHERE,
            )

    expected = f"input sample {_locator(1)} has neither a biosample identifier nor a sample_name"
    assert str(caught.value) == expected


@pytest.mark.db
async def test_fetch_presubmit_facts_legacy_sample_name_project_missing(postgres_pool):
    """Tests the case where the legacy sample_name lookup is on and an input
    sample's primary project is not among the projects: the input sample is not
    looked up, and nothing is raised."""
    async with rolled_back(postgres_pool) as conn:
        _, study_idx, bioproject = await _seed_caller_and_study(conn)
        project_identities = {
            1: ProjectIdentity(1, "P1", ProjectIdentifiers(bioproject, None, None))
        }
        facts = await fetch_presubmit_facts(
            conn,
            [_sample(1, name="S1", primary=99)],
            project_identities,
            preflight_sha256=FAKE_PREFLIGHT_SHA256,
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


async def _presubmit(
    conn: asyncpg.Connection,
    preflight_bytes: bytes,
    caller_idx: int,
    *,
    check_legacy_sample_name: bool = False,
) -> PreflightPresubmitResult:
    """Presubmit `preflight_bytes` as `caller_idx` with admin tiers everywhere."""
    result = await presubmit_preflight(
        conn,
        preflight_bytes,
        caller_idx=caller_idx,
        tiers=ADMIN_EVERYWHERE,
        check_legacy_sample_name=check_legacy_sample_name,
    )
    return result


def _expected_success(
    result: PreflightPresubmitResult,
    input_sample_identities: list[InputSampleIdentity],
    project_identities: dict[int, ProjectIdentity],
) -> PreflightPresubmitResult:
    """Return the successful result expected for a preflight with these
    identities, warning about every do-not-use input sample, with the
    presubmitted bytes copied from `result`."""
    expected = PreflightPresubmitResult(
        presubmitted_preflight=result.presubmitted_preflight,
        problems=[],
        warnings=do_not_use_warnings(input_sample_identities),
        item_count=len(input_sample_identities) + len(project_identities),
    )
    return expected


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


async def _fetch_created_control(
    conn: asyncpg.Connection, biosample_idx: int, primary_study_idx: int
) -> dict[str, object]:
    """Return, for biosample `biosample_idx`, a dict of its stored tube,
    checklist name and owner, the studies it is actively linked to, its global
    metadata with each value in text form, and its local metadata in
    `primary_study_idx`."""
    rows = await fetch_biosamples_by_idxs(conn, [biosample_idx])
    row = rows[biosample_idx]
    linked_study_idxs = await _fetch_active_linked_study_idxs(conn, biosample_idx)
    global_rows = await fetch_global_metadata(
        conn, spec=BIOSAMPLE_METADATA_SPEC, entity_idx=biosample_idx, tiers=ADMIN_EVERYWHERE
    )
    local_rows = await fetch_local_metadata(
        conn,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=biosample_idx,
        study_idx=primary_study_idx,
        tiers=ADMIN_EVERYWHERE,
    )
    created = {
        "matrix_tube_id": row["matrix_tube_id"],
        "metadata_checklist_name": row["metadata_checklist_name"],
        "owner_idx": row["owner_idx"],
        "linked_study_idxs": linked_study_idxs,
        "global_metadata": {name: _metadata_text(r.value) for name, r in global_rows.items()},
        "local_metadata": {name: r.value for name, r in local_rows.items()},
    }
    return created


def _metadata_text(value: object) -> str:
    """Return the text form of `value`: a missing-value reason's name, a term's
    id, or the value as a string."""
    if isinstance(value, MissingReasonRef):
        return value.name
    if isinstance(value, TerminologyTermRef):
        return value.term_id
    return str(value)


def _expected_created_control(
    *,
    matrix_tube_id: str | None,
    owner_idx: int,
    linked_study_idxs: list[int],
    control_source: str,
    qiita_sample_type: str = "control_blank",
) -> dict[str, object]:
    """Return the dict expected for a control biosample created from a packaged
    template (extraction_blank's, unless `qiita_sample_type` names another): the
    given tube, owner, study links and control_source; the ERC000011 checklist;
    the template's metadata in text form; and a constructed_sample_name owner
    biosample id derived from the control_source."""
    owner_biosample_id = str(uuid5(CONSTRUCTED_OWNER_BIOSAMPLE_ID_NAMESPACE, control_source))
    expected = {
        "matrix_tube_id": matrix_tube_id,
        "metadata_checklist_name": "ERC000011",
        "owner_idx": owner_idx,
        "linked_study_idxs": linked_study_idxs,
        "global_metadata": {
            "taxon_id": "256318",
            "collection_date": "missing: control sample",
            "geographic_location_country_or_sea": "missing: control sample",
            BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE: qiita_sample_type,
            BIOSAMPLE_FIELD_CONTROL_SOURCE: control_source,
        },
        "local_metadata": {CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD: owner_biosample_id},
    }
    return expected


@pytest.mark.db
async def test_presubmit_preflight_legacy_write_back(postgres_pool, build_amplicon_preflight):
    """Tests the case where a standard input sample is named only by its
    sample_name and the legacy lookup is on: the returned preflight carries the
    matched biosample's export id, and every do-not-use input sample gets a
    warning."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    standard = by_sample_name(original_identities, AMPLICON_STANDARD_SAMPLE)
    preflight_bytes = edit_preflight(
        original,
        keep={standard.input_sample_idx},
        clear={standard.input_sample_idx: ("biosample_accession", "matrix_tube_id")},
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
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
            owner_biosample_id_field_name=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            owner_biosample_id_value=standard.sample_name,
        )
        export_id = await conn.fetchval(
            "SELECT export_entity_id FROM qiita.exported_entity WHERE biosample_idx = $1",
            biosample_idx,
        )

        result = await _presubmit(conn, preflight_bytes, caller_idx, check_legacy_sample_name=True)

    expected = _expected_success(result, input_sample_identities, project_identities)
    assert result == expected

    # The written-back export id is the input sample's only identifier
    returned_identities, _ = read_preflight(result.presubmitted_preflight)
    returned_by_idx = {i.input_sample_idx: i for i in returned_identities}
    actual_identifiers = returned_by_idx[standard.input_sample_idx].biosample
    assert actual_identifiers == InputSampleIdentifiers(None, None, export_id, None)


@pytest.mark.db
async def test_presubmit_preflight_links_existing_control(postgres_pool, build_amplicon_preflight):
    """Tests the case where a control's tube names an existing active biosample
    linked elsewhere: that biosample is linked to the project's study, and the
    preflight is returned."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    control = by_sample_name(original_identities, AMPLICON_CONTROL_SAMPLE)
    preflight_bytes = edit_preflight(
        original,
        keep={control.input_sample_idx},
        clear={control.input_sample_idx: ("biosample_accession",)},
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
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

        result = await _presubmit(conn, preflight_bytes, caller_idx)
        linked_study_idxs = await _fetch_active_linked_study_idxs(conn, biosample_idx)

    expected = (
        _expected_success(result, input_sample_identities, project_identities),
        sorted([study_idx, other_study_idx]),
    )
    assert (result, linked_study_idxs) == expected

    # The existing control keeps exactly the identifiers it was uploaded with
    returned_identities, _ = read_preflight(result.presubmitted_preflight)
    uploaded_control = by_sample_name(input_sample_identities, AMPLICON_CONTROL_SAMPLE)
    returned_control = by_sample_name(returned_identities, AMPLICON_CONTROL_SAMPLE)
    assert returned_control.biosample == uploaded_control.biosample


@pytest.mark.db
async def test_presubmit_preflight_existing_control_retired_link_warned(
    postgres_pool, build_amplicon_preflight
):
    """Tests the case where a control's tube names an existing active biosample
    whose link to the project's study is retired: the link stays retired, the
    preflight is returned, and a warning names the biosample and the study."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    control = by_sample_name(original_identities, AMPLICON_CONTROL_SAMPLE)
    preflight_bytes = edit_preflight(
        original,
        keep={control.input_sample_idx},
        clear={control.input_sample_idx: ("biosample_accession",)},
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()
    bioproject = project_identity.identifiers.bioproject_accession
    tube = normalize_matrix_tube_id(control.biosample.matrix_tube_id)

    async with rolled_back(postgres_pool) as conn:
        # The control's biosample lives in another study; its link to the
        # project's study is retired
        caller_idx, study_idx, _ = await _seed_caller_and_study(conn, bioproject)
        _, other_study_idx, _ = await _seed_caller_and_study(conn)
        biosample_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=other_study_idx,
            secondary_study_idxs=(study_idx,),
            matrix_tube_id=tube,
        )
        await retire_biosample_to_study_link(
            conn, biosample_idx=biosample_idx, study_idx=study_idx, retired_by_idx=caller_idx
        )

        result = await _presubmit(conn, preflight_bytes, caller_idx)
        linked_study_idxs = await _fetch_active_linked_study_idxs(conn, biosample_idx)

    # Each do-not-use input sample is warned about, and the control's warning
    # comes in its own place among them
    retired_link_warning = RequestItemWarning(
        item_id=control.locator,
        message=f"sample_name {control.sample_name!r}: the link between the biosample with"
        f" matrix_tube_id {tube!r} and the study with bioproject_accession {bioproject!r}"
        " is retired, so presubmit does not relink them",
    )
    expected_warnings = []
    for input_sample_identity in input_sample_identities:
        if input_sample_identity.input_sample_idx == control.input_sample_idx:
            expected_warnings.append(retired_link_warning)
        else:
            expected_warnings.extend(do_not_use_warnings([input_sample_identity]))
    expected_result = PreflightPresubmitResult(
        presubmitted_preflight=result.presubmitted_preflight,
        problems=[],
        warnings=expected_warnings,
        item_count=len(input_sample_identities) + len(project_identities),
    )
    expected = (expected_result, [other_study_idx])
    assert (result, linked_study_idxs) == expected


@pytest.mark.db
async def test_presubmit_preflight_standard_resolves_unchanged(
    postgres_pool, build_amplicon_preflight
):
    """Tests the case where a standard input sample's accession names an
    existing biosample: the preflight is returned with that input sample's
    identifiers exactly as uploaded, nothing written in, and the biosample's
    study links unchanged."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    standard = by_sample_name(original_identities, AMPLICON_STANDARD_SAMPLE)
    preflight_bytes = edit_preflight(
        original,
        keep={standard.input_sample_idx},
        clear={standard.input_sample_idx: ("matrix_tube_id",)},
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()
    uploaded_standard = by_sample_name(input_sample_identities, AMPLICON_STANDARD_SAMPLE)

    async with rolled_back(postgres_pool) as conn:
        # The standard input sample's biosample exists, named by its accession
        caller_idx, study_idx, _ = await _seed_caller_and_study(
            conn, project_identity.identifiers.bioproject_accession
        )
        biosample_idx = await _seed_biosample(
            conn,
            caller_idx=caller_idx,
            primary_study_idx=study_idx,
            biosample_accession=uploaded_standard.biosample.biosample_accession,
        )

        result = await _presubmit(conn, preflight_bytes, caller_idx)
        linked_study_idxs = await _fetch_active_linked_study_idxs(conn, biosample_idx)

    returned_identities, _ = read_preflight(result.presubmitted_preflight)
    returned_standard = by_sample_name(returned_identities, AMPLICON_STANDARD_SAMPLE)
    expected = (
        _expected_success(result, input_sample_identities, project_identities),
        uploaded_standard.biosample,
        [study_idx],
    )
    assert (result, returned_standard.biosample, linked_study_idxs) == expected


@pytest.mark.db
@pytest.mark.parametrize(
    ("cleared", "expected_tube"),
    [
        pytest.param(("biosample_accession", "matrix_tube_id"), None, id="no-identifier"),
        pytest.param(
            ("biosample_accession",), AMPLICON_CONTROL_SAMPLE_STORED_TUBE, id="unmatched-tube"
        ),
    ],
)
@pytest.mark.parametrize(
    ("sample_type", "qiita_sample_type"),
    [
        pytest.param(DB_TYPE_EXTRACTION_BLANK, "control_blank", id="blank"),
        pytest.param(DB_TYPE_KATHAROSEQ_POSITIVE, "control_katharoseq", id="katharoseq"),
    ],
)
async def test_presubmit_preflight_creates_control(
    postgres_pool, build_amplicon_preflight, cleared, expected_tube, sample_type, qiita_sample_type
):
    """Tests the case where a control has no identifier, or only a tube that no
    biosample has: a biosample is created from its type's template, linked to the
    project's study, and its export id is written into the returned preflight."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    control = by_sample_name(original_identities, AMPLICON_CONTROL_SAMPLE)
    preflight_bytes = edit_preflight(
        original,
        keep={control.input_sample_idx},
        clear={control.input_sample_idx: cleared},
        sample_type={control.input_sample_idx: sample_type},
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()
    uploaded_control = by_sample_name(input_sample_identities, AMPLICON_CONTROL_SAMPLE)

    async with rolled_back(postgres_pool) as conn:
        caller_idx, study_idx, _ = await _seed_caller_and_study(
            conn, project_identity.identifiers.bioproject_accession
        )

        result = await _presubmit(conn, preflight_bytes, caller_idx)

        # Find the created biosample by the export id written back for the control
        returned_identities, _ = read_preflight(result.presubmitted_preflight)
        returned_control = by_sample_name(returned_identities, AMPLICON_CONTROL_SAMPLE)
        export_id = returned_control.biosample.biosample_export_entity_id
        biosample_idx = await conn.fetchval(
            "SELECT biosample_idx FROM qiita.exported_entity WHERE export_entity_id = $1",
            export_id,
        )
        created = await _fetch_created_control(conn, biosample_idx, study_idx)

    preflight_sha256 = hashlib.sha256(preflight_bytes).hexdigest()
    expected = (
        _expected_success(result, input_sample_identities, project_identities),
        uploaded_control.biosample._replace(biosample_export_entity_id=export_id),
        _expected_created_control(
            matrix_tube_id=expected_tube,
            owner_idx=caller_idx,
            linked_study_idxs=[study_idx],
            control_source=f"preflight_sha256={preflight_sha256};{uploaded_control.locator}",
            qiita_sample_type=qiita_sample_type,
        ),
    )
    assert (result, returned_control.biosample, created) == expected


@pytest.mark.db
@pytest.mark.parametrize(
    "sample_type",
    [DB_TYPE_EXTRACTION_BLANK, DB_TYPE_KATHAROSEQ_POSITIVE],
    ids=["blank", "katharoseq"],
)
async def test_presubmit_preflight_rerun_reuses_created_control(
    postgres_pool, build_amplicon_preflight, sample_type
):
    """Tests the case where the same preflight bytes, whose control has no
    identifier, are presubmitted twice: the second presubmit creates no
    biosample, and writes into its returned preflight the export id of the
    biosample the first one created."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    control = by_sample_name(original_identities, AMPLICON_CONTROL_SAMPLE)
    preflight_bytes = edit_preflight(
        original,
        keep={control.input_sample_idx},
        clear={control.input_sample_idx: ("biosample_accession", "matrix_tube_id")},
        sample_type={control.input_sample_idx: sample_type},
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
    (project_identity,) = project_identities.values()

    async with rolled_back(postgres_pool) as conn:
        caller_idx, study_idx, _ = await _seed_caller_and_study(
            conn, project_identity.identifiers.bioproject_accession
        )

        first_result = await _presubmit(conn, preflight_bytes, caller_idx)
        second_result = await _presubmit(conn, preflight_bytes, caller_idx)
        linked_biosample_count = await conn.fetchval(
            "SELECT count(*) FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx
        )

    # Each run names the control by the export id it wrote back
    first_identities, _ = read_preflight(first_result.presubmitted_preflight)
    second_identities, _ = read_preflight(second_result.presubmitted_preflight)
    first_control = by_sample_name(first_identities, AMPLICON_CONTROL_SAMPLE)
    second_control = by_sample_name(second_identities, AMPLICON_CONTROL_SAMPLE)
    expected = (
        _expected_success(second_result, input_sample_identities, project_identities),
        first_control.biosample,
        1,
    )
    assert (second_result, second_control.biosample, linked_biosample_count) == expected


@pytest.mark.db
async def test__create_control_biosample_secondary_studies(postgres_pool):
    """Tests the case where a control's projects name a second study: the new
    biosample is linked to both, carries the template's metadata and the
    control_source built from the hash and locator, and stores its tube
    zero-padded."""
    identity = _sample(7, name="BLANK.1", sample_type=DB_TYPE_EXTRACTION_BLANK, tube="12345")
    template = load_preflight_control_templates()[DB_TYPE_EXTRACTION_BLANK]
    preflight_sha256 = "ab" * 32

    async with rolled_back(postgres_pool) as conn:
        caller_idx, primary_study_idx, _ = await _seed_caller_and_study(conn)
        _, secondary_study_idx, _ = await _seed_caller_and_study(conn)
        checklist_idx = await fetch_metadata_checklist_idx_by_name(
            conn, template.metadata_checklist
        )
        control_biosample_to_create = ControlBiosampleToCreate(
            identity, primary_study_idx, (secondary_study_idx,), template
        )

        biosample_idx = await _create_control_biosample(
            conn,
            control_biosample_to_create,
            caller_idx=caller_idx,
            tiers=ADMIN_EVERYWHERE,
            preflight_sha256=preflight_sha256,
            metadata_checklist_idx=checklist_idx,
        )
        created = await _fetch_created_control(conn, biosample_idx, primary_study_idx)

    expected = _expected_created_control(
        matrix_tube_id="0000012345",
        owner_idx=caller_idx,
        linked_study_idxs=sorted([primary_study_idx, secondary_study_idx]),
        control_source=f"preflight_sha256={preflight_sha256};{_locator(7)}",
    )
    assert created == expected


@pytest.mark.db
async def test_presubmit_preflight_problems(postgres_pool, build_amplicon_preflight):
    """Tests the case where a standard input sample's accession names nothing:
    the problem is returned with no preflight, the link the control would
    otherwise get is not added, and no biosample is created for the control
    without one."""
    original = build_amplicon_preflight().read_bytes()
    original_identities, _ = read_preflight(original)
    standard = by_sample_name(original_identities, AMPLICON_STANDARD_SAMPLE)
    control = by_sample_name(original_identities, AMPLICON_CONTROL_SAMPLE)
    second_control = by_sample_name(original_identities, AMPLICON_SECOND_CONTROL_SAMPLE)
    preflight_bytes = edit_preflight(
        original,
        keep={standard.input_sample_idx, control.input_sample_idx, second_control.input_sample_idx},
        clear={
            standard.input_sample_idx: ("matrix_tube_id",),
            control.input_sample_idx: ("biosample_accession",),
            second_control.input_sample_idx: ("biosample_accession", "matrix_tube_id"),
        },
    )
    input_sample_identities, project_identities = read_preflight(preflight_bytes)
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
        biosample_count_before = await conn.fetchval("SELECT count(*) FROM qiita.biosample")

        result = await _presubmit(conn, preflight_bytes, caller_idx)
        linked_study_idxs = await _fetch_active_linked_study_idxs(conn, biosample_idx)
        biosample_count_after = await conn.fetchval("SELECT count(*) FROM qiita.biosample")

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
            warnings=do_not_use_warnings(input_sample_identities),
            item_count=len(input_sample_identities) + len(project_identities),
        ),
        [other_study_idx],
        biosample_count_before,
    )
    assert (result, linked_study_idxs, biosample_count_after) == expected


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
            await _presubmit(conn, preflight_bytes, caller_idx)
