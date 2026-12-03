"""The presubmit rules for a pre-flight.

Pure: the facts the database would supply are handed in, so every rule is
exercised without Postgres.
"""

import pytest
from qiita_common.auth_constants import MAX_ACCESSION_LENGTH
from qiita_common.control_types import PreflightControlTemplate
from qiita_common.models import RequestItemProblem, RequestItemWarning
from qiita_common.models.biosample import MAX_ROSTER_TUBE_TEXT_LENGTH
from run_preflight import InputSampleIdentifiers, InputSampleIdentity, ProjectIdentity
from run_preflight.constants import SAMPLE_TYPE_STANDARD
from run_preflight.db import ProjectIdentifiers

from qiita_control_plane.preflight_presubmit import (
    ControlBiosampleToCreate,
    PreflightPresubmitFacts,
    PreflightPresubmitPlan,
    classify_preflight,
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

# Project 1 resolves by bioproject to study 101, project 2 by export id to 102;
# project 3's bioproject names nothing, project 4 has no identifier at all,
# project 5's bioproject is too long for a study ref, and project 6 names
# project 1's study by export id
PROJECTS = {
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
    sample_name_matches={101: {"S5": 25}},
    retired_biosample_links={28: frozenset(), 29: frozenset({101})},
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
    ("samples", "check_sample_name", "expected"),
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
                        " sample_name lookup is off",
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
def test_classify_preflight(samples, check_sample_name, expected):
    """Tests the case where one rule decides each sample's outcome: the plan
    holds exactly that outcome, and only the projects the samples use."""
    used = {s.primary_project_idx for s in samples} | {
        p for s in samples for p in s.secondary_project_idxs
    }
    projects = {idx: PROJECTS[idx] for idx in sorted(used)}

    plan = classify_preflight(
        samples, projects, TEMPLATES, FACTS, check_sample_name=check_sample_name
    )

    assert plan == expected


def test_classify_preflight_project_not_in_run_raises():
    """Tests the case where a sample names a project that the run's project list
    lacks: the inputs are inconsistent, so classification raises naming it."""
    sample = _sample(20, primary=99)

    with pytest.raises(ValueError, match="project_idx 99"):
        classify_preflight([sample], PROJECTS, TEMPLATES, FACTS, check_sample_name=False)
