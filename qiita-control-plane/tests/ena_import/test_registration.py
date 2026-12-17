"""DB-bound tests for `ena_import.registration.register_ena_study` against a real
Postgres: study upsert, cross-study biosample de-dup, one sequenced_sample per run,
mixed-platform grouping, provenance columns, idempotent re-import, and per-run failure
isolation.

`register_ena_study` commits its own writes (one registration transaction, savepoint
isolation per run), so nothing can be wrapped in an outer rolled-back transaction;
`_cleanup` below sweeps each tracked study's entity graph, then its runs and
principals.
"""

import json
import re
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.models import (
    BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
    BIOSAMPLE_DISPLAY_TAXON_ID,
    LEGACY_IDX_RESERVED_CEILING,
    MISSING_REASON_NOT_PROVIDED,
    FieldDataType,
)
from qiita_common.models.ena import (
    EnaRunRecord,
    EnaSampleAttributes,
    EnaStatus,
    EnaStudyHeader,
)

from qiita_control_plane.ena_import.registration import (
    ENA_LIBRARY_LAYOUT_FIELD_NAME,
    ENA_LIBRARY_SELECTION_FIELD_NAME,
    ENA_LIBRARY_SOURCE_FIELD_NAME,
    ENA_LIBRARY_STRATEGY_FIELD_NAME,
    EnaRunRegistrationStatus,
    register_ena_study,
)
from qiita_control_plane.repositories import INT4_MASK
from qiita_control_plane.repositories._sample_helpers import (
    StudyFieldDataTypeNotTextError,
    StudyFieldUniqueInStudyError,
    create_study_field,
)
from qiita_control_plane.repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.study import get_or_create_study_by_ena_accessions
from qiita_control_plane.testing.db_seeds import seed_user_principal
from qiita_control_plane.testing.db_teardown import (
    delete_principal,
    teardown_ena_study_graph,
)
from qiita_control_plane.testing.postgres import until_advisory_lock_awaited
from qiita_control_plane.testing.tiers import ADMIN_EVERYWHERE
from qiita_control_plane.testing.unique_names import unique_accession, unique_ena_accession

pytestmark = pytest.mark.db

FIXTURES = Path(__file__).parent / "fixtures"


# ---------------------------------------------------------------------------
# Fixture builders
# ---------------------------------------------------------------------------


def _study_header(
    *,
    study_accession: str,
    secondary_study_accession: str | None = None,
    status: EnaStatus = EnaStatus.PUBLIC,
) -> EnaStudyHeader:
    return EnaStudyHeader(
        study_accession=study_accession,
        status=status,
        secondary_study_accession=secondary_study_accession,
        study_title=f"title for {study_accession}",
    )


def _run(
    *,
    run_accession: str,
    experiment_accession: str,
    sample_accession: str,
    study_accession: str,
    library_layout: str = "SINGLE",
    sample_alias: str | None = None,
    library_strategy: str | None = "WGS",
    library_source: str | None = "GENOMIC",
    library_selection: str | None = None,
    instrument_platform: str | None = "ILLUMINA",
    status: EnaStatus = EnaStatus.PUBLIC,
    tax_id: str | None = None,
    host_tax_id: str | None = None,
    host: str | None = None,
) -> EnaRunRecord:
    return EnaRunRecord(
        run_accession=run_accession,
        experiment_accession=experiment_accession,
        sample_accession=sample_accession,
        sample_alias=sample_alias,
        study_accession=study_accession,
        status=status,
        library_layout=library_layout,
        library_strategy=library_strategy,
        library_source=library_source,
        library_selection=library_selection,
        instrument_platform=instrument_platform,
        tax_id=tax_id,
        host_tax_id=host_tax_id,
        host=host,
    )


def _fixture_run(fixture: str, *, study_accession: str, row: int = 0) -> EnaRunRecord:
    """A recorded run's taxon and host fields under fresh accessions, so reruns never collide."""
    data = json.loads((FIXTURES / fixture).read_text())
    recorded = dict(zip(data["columns"], data["rows"][row], strict=True))
    return _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        tax_id=recorded["tax_id"] or None,
        host_tax_id=recorded["host_tax_id"] or None,
        host=recorded["host"] or None,
    )


async def _taxon_fields(pool, sample_accession: str) -> dict[str, str]:
    """`host taxon id` / `taxon id` as stored: the term_id, or the missing-reason name."""
    rows = await pool.fetch(
        "SELECT gf.display_name, tt.term_id, mvr.name AS reason"
        " FROM qiita.biosample b"
        " JOIN qiita.biosample_metadata bm ON bm.biosample_idx = b.idx"
        " JOIN qiita.biosample_global_field gf ON gf.idx = bm.global_field_idx"
        " LEFT JOIN qiita.terminology_term tt ON tt.idx = bm.value_terminology_term_idx"
        " LEFT JOIN qiita.missing_value_reason mvr ON mvr.idx = bm.value_missing_reason_idx"
        " WHERE b.ena_sample_accession = $1 AND gf.display_name = ANY($2::text[])",
        sample_accession,
        [BIOSAMPLE_DISPLAY_HOST_TAXON_ID, BIOSAMPLE_DISPLAY_TAXON_ID],
    )
    return {r["display_name"]: r["term_id"] or r["reason"] for r in rows}


async def _library_metadata_by_run(pool, run_accessions: list[str]) -> dict[str, dict[str, str]]:
    """Study-local (non-global) prep_sample metadata keyed by run accession,
    then by display name, for the given runs."""
    rows = await pool.fetch(
        "SELECT ss.ena_run_accession, psf.display_name, pm.value_text"
        " FROM qiita.prep_sample_metadata pm"
        " JOIN qiita.prep_sample_study_field psf ON psf.idx = pm.prep_sample_study_field_idx"
        " JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = pm.prep_sample_idx"
        " WHERE ss.ena_run_accession = ANY($1::text[]) AND pm.global_field_idx IS NULL",
        run_accessions,
    )
    by_run: dict[str, dict[str, str]] = {}
    for row in rows:
        by_run.setdefault(row["ena_run_accession"], {})[row["display_name"]] = row["value_text"]
    return by_run


# ---------------------------------------------------------------------------
# Per-test tracker fixture + teardown
# ---------------------------------------------------------------------------


class _Tracker:
    def __init__(self) -> None:
        self.study_idxs: list[int] = []
        self.study_accessions: list[str] = []
        self.principal_idxs: list[int] = []


async def _cleanup(pool, tracker: _Tracker) -> None:
    """Tear down everything a test registered: the studies it tracked, their
    entity graphs, the runs named after the accessions it tracked, and its
    principals."""
    await teardown_ena_study_graph(
        pool,
        study_idxs=tracker.study_idxs,
        run_accessions=tracker.study_accessions,
    )
    await delete_principal(pool, tracker.principal_idxs)


@pytest_asyncio.fixture
async def reg(postgres_pool):
    """Per-test (pool, owner_idx, caller_idx, tracker)."""
    tracker = _Tracker()
    owner_idx = await seed_user_principal(postgres_pool, prefix="ena-owner", suffix="t02")
    caller_idx = await seed_user_principal(postgres_pool, prefix="ena-caller", suffix="t02")
    tracker.principal_idxs.extend([owner_idx, caller_idx])
    yield {
        "pool": postgres_pool,
        "owner_idx": owner_idx,
        "caller_idx": caller_idx,
        "tracker": tracker,
    }
    await _cleanup(postgres_pool, tracker)


async def _resolve_tracked_study(reg, *, study_header) -> int:
    """Resolve (creating if needed) and track the study for cleanup -- the
    first half of `_register`, for a test that must pre-seed study state
    before `register_ena_study` runs. Tracked up front so a register that
    raises still cleans up after itself."""
    async with reg["pool"].acquire() as conn:
        study_row, study_created = await get_or_create_study_by_ena_accessions(
            conn,
            bioproject_accession=study_header.study_accession,
            ena_study_accession=study_header.secondary_study_accession,
            owner_idx=reg["owner_idx"],
            created_by_idx=reg["caller_idx"],
            title=study_header.study_title or study_header.study_accession,
        )
    reg["study_created"] = study_created
    reg["tracker"].study_idxs.append(study_row["idx"])
    reg["tracker"].study_accessions.append(study_header.study_accession)
    return study_row["idx"]


async def _register(reg, *, study_header, ena_runs, sample_attributes=()):
    """Resolve the study then register into it, the same two steps the batch
    driver does. Records whether this call created the study in
    `reg["study_created"]` -- the driver's import-created guard keys off it."""
    study_idx = await _resolve_tracked_study(reg, study_header=study_header)
    return await register_ena_study(
        reg["pool"],
        study_idx=study_idx,
        study_header=study_header,
        ena_runs=ena_runs,
        sample_attributes=list(sample_attributes),
        owner_idx=reg["owner_idx"],
        caller_idx=reg["caller_idx"],
        tiers=ADMIN_EVERYWHERE,
    )


# ---------------------------------------------------------------------------
# metadata harmonization into the checklist model
# ---------------------------------------------------------------------------
# A MIxS-tagged fixture: five mappable tags, one "hard" value (`depth` = an INSDC
# missing-value string, exercising the known_missing_reasons wiring), and four
# deliberately-unmapped tags (`host` + the ENVO-typed environmental-context triad).
# ---------------------------------------------------------------------------


def _mixs_sample_attributes(sample_accession: str, **overrides: str) -> EnaSampleAttributes:
    attributes = {
        "collection date": "2019-06-01",
        "geographic location (country and/or sea)": "USA: California",
        "geographic location (latitude)": "32.88",
        "geographic location (longitude)": "-117.24",
        # Hard value: an INSDC missing-value string on a NUMERIC field -- resolves as a
        # MissingReasonRef via known_missing_reasons, not a MetadataParseError.
        "depth": "not collected",
        # Deliberately unmapped: ENVO-typed fields, retained as local metadata.
        "broad-scale environmental context": "marine biome",
        "local environmental context": "coastal water",
        "environmental medium": "sea water",
        # Deliberately unmapped -- free text, not an NCBI taxon id.
        "host": "Homo sapiens",
    }
    attributes.update(overrides)
    return EnaSampleAttributes(
        sample_accession=sample_accession,
        attributes={tag: [value] for tag, value in attributes.items()},
    )


async def test_harmonized_attributes_land_on_global_fields_and_checklist(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    sample_accession = unique_accession("SAMN")
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=sample_accession,
        study_accession=study_accession,
        sample_alias="MH0001",
    )
    attrs = _mixs_sample_attributes(sample_accession)

    result = await _register(reg, study_header=header, ena_runs=[run], sample_attributes=[attrs])

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    harmonization = result.ena_runs[0].harmonization
    assert harmonization is not None
    # 9 tags: 5 mapped, 4 unmapped (host + the environmental-context triad).
    assert harmonization.mapped_count == 5
    assert harmonization.retained_unmapped == [
        "broad-scale environmental context",
        "environmental medium",
        "host",
        "local environmental context",
    ]

    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1", sample_accession
    )

    # biosample.metadata_checklist_idx names ERC000011.
    checklist_name = await reg["pool"].fetchval(
        "SELECT mc.name FROM qiita.biosample b"
        " JOIN qiita.metadata_checklist mc ON mc.idx = b.metadata_checklist_idx"
        " WHERE b.idx = $1",
        biosample_idx,
    )
    assert checklist_name == "ERC000011"

    # Mapped attrs land on the correct biosample_global_fields.
    rows = await reg["pool"].fetch(
        "SELECT gf.display_name, bm.value_text, bm.value_numeric,"
        " bm.value_missing_reason_idx"
        " FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_global_field gf ON gf.idx = bm.global_field_idx"
        " WHERE bm.biosample_idx = $1",
        biosample_idx,
    )
    by_display_name = {r["display_name"]: r for r in rows}
    assert set(by_display_name) == {
        "collection date",
        "geographic location (country and/or sea)",
        "geographic location (latitude)",
        "geographic location (longitude)",
        "depth",
        BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
        BIOSAMPLE_DISPLAY_TAXON_ID,
    }
    assert by_display_name[BIOSAMPLE_DISPLAY_HOST_TAXON_ID]["value_text"] is None
    assert by_display_name[BIOSAMPLE_DISPLAY_HOST_TAXON_ID]["value_missing_reason_idx"] is not None
    # collection_date is TEXT (rebound from DATE) -- verbatim ISO8601 text.
    assert by_display_name["collection date"]["value_text"] == "2019-06-01"
    assert (
        by_display_name["geographic location (country and/or sea)"]["value_text"]
        == "USA: California"
    )
    assert by_display_name["geographic location (latitude)"]["value_numeric"] == Decimal("32.88")
    assert by_display_name["geographic location (longitude)"]["value_numeric"] == Decimal("-117.24")
    # 'depth' = 'not collected' resolves as a missing-reason marker, not a parse error.
    depth_row = by_display_name["depth"]
    assert depth_row["value_numeric"] is None
    assert depth_row["value_missing_reason_idx"] is not None

    # Unmapped tags retained as local TEXT metadata -- 'host' + the env-context triad.
    local_rows = await reg["pool"].fetch(
        "SELECT bsf.display_name, bm.value_text"
        " FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_study_field bsf ON bsf.idx = bm.biosample_study_field_idx"
        " WHERE bm.biosample_idx = $1 AND bm.global_field_idx IS NULL",
        biosample_idx,
    )
    local_by_display_name = {r["display_name"]: r["value_text"] for r in local_rows}
    assert local_by_display_name == {
        "host": "Homo sapiens",
        # Spelled exactly like their ENVO-typed globals, which is why they are
        # retained locally rather than passed to the import as global metadata.
        "broad-scale environmental context": "marine biome",
        "local environmental context": "coastal water",
        "environmental medium": "sea water",
        # ENA's submitter-supplied sample_alias, as the owner-biosample-id.
        "ena sample id": run.sample_alias,
    }


async def test_out_of_range_longitude_is_kept_as_submitted(reg):
    # A longitude past +/-180 is unparseable (range, not just type), so the run keeps it
    # as submitted rather than failing.
    study_accession = unique_ena_accession("PRJNA")
    sample_accession = unique_accession("SAMN")
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=sample_accession,
        study_accession=study_accession,
    )
    attrs = _mixs_sample_attributes(sample_accession, **{"geographic location (longitude)": "200"})

    result = await _register(
        reg,
        study_header=_study_header(study_accession=study_accession),
        ena_runs=[run],
        sample_attributes=[attrs],
    )

    outcome = result.ena_runs[0]
    assert outcome.status == EnaRunRegistrationStatus.REGISTERED, outcome.failure_reason
    assert outcome.harmonization is not None
    assert any("-180 and 180 degrees" in w for w in outcome.harmonization.warnings)

    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1", sample_accession
    )
    assert biosample_idx is not None

    # The global longitude field stores `not provided`; the submitted text is kept local.
    lon_missing_reason = await reg["pool"].fetchval(
        "SELECT bm.value_missing_reason_idx FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_global_field gf ON gf.idx = bm.global_field_idx"
        " WHERE bm.biosample_idx = $1 AND gf.display_name = 'geographic location (longitude)'",
        biosample_idx,
    )
    assert lon_missing_reason is not None
    lon_submitted = await reg["pool"].fetchval(
        "SELECT bm.value_text FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_study_field bsf ON bsf.idx = bm.biosample_study_field_idx"
        " WHERE bm.biosample_idx = $1"
        " AND bsf.display_name = 'geographic location (longitude) (as submitted)'",
        biosample_idx,
    )
    assert lon_submitted == "200"


async def test_shared_biosample_harmonizes_once_across_two_studies(reg):
    shared_sample_accession = unique_accession("SAMN")
    attrs = _mixs_sample_attributes(shared_sample_accession)

    study_a_accession = unique_ena_accession("PRJNA")
    header_a = _study_header(study_accession=study_a_accession)
    run_a = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=shared_sample_accession,
        study_accession=study_a_accession,
    )

    study_b_accession = unique_ena_accession("PRJNA")
    header_b = _study_header(study_accession=study_b_accession)
    run_b = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=shared_sample_accession,
        study_accession=study_b_accession,
    )

    result_a = await _register(
        reg, study_header=header_a, ena_runs=[run_a], sample_attributes=[attrs]
    )
    result_b = await _register(
        reg, study_header=header_b, ena_runs=[run_b], sample_attributes=[attrs]
    )

    # Write-once: harmonization ran only on the first import; the second reuses the
    # biosample and does not re-harmonize.
    assert result_a.ena_runs[0].harmonization is not None
    assert result_b.ena_runs[0].harmonization is None

    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1",
        shared_sample_accession,
    )

    # ONE canonical biosample_metadata value per global field: the five mapped
    # attributes plus the two taxon fields.
    count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx IS NOT NULL",
        biosample_idx,
    )
    assert count == 7

    # Reachable from both studies via biosample_to_study (cross-study de-dup).
    linked_studies = {
        r["study_idx"]
        for r in await reg["pool"].fetch(
            "SELECT study_idx FROM qiita.biosample_to_study WHERE biosample_idx = $1",
            biosample_idx,
        )
    }
    assert linked_studies == {result_a.study_idx, result_b.study_idx}


async def test_unparseable_mapped_value_is_kept_study_local_and_the_run_registers(reg):
    """A mapped value its global field's type cannot hold no longer fails the run: the
    global gets `not provided` and the submitted text is kept study-local, with a
    warning. A hemisphere-suffixed coordinate is signed, not treated as unparseable."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    sample_accession = unique_accession("SAMN")
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=sample_accession,
        study_accession=study_accession,
    )
    attrs = _mixs_sample_attributes(
        sample_accession,
        **{
            "geographic location (latitude)": "39N",
            # a latitude-axis hemisphere is not signed onto a longitude
            "geographic location (longitude)": "117N",
        },
    )

    result = await _register(reg, study_header=header, ena_runs=[run], sample_attributes=[attrs])

    outcome = result.ena_runs[0]
    assert outcome.status == EnaRunRegistrationStatus.REGISTERED
    assert outcome.harmonization is not None
    assert "geographic location (longitude) (as submitted)" in (
        outcome.harmonization.retained_unmapped
    )
    assert any(
        "'geographic location (longitude)' value '117N'" in w
        for w in outcome.harmonization.warnings
    )

    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1", sample_accession
    )
    rows = await reg["pool"].fetch(
        "SELECT gf.display_name, bm.value_numeric, mvr.name AS missing_reason"
        " FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_global_field gf ON gf.idx = bm.global_field_idx"
        " LEFT JOIN qiita.missing_value_reason mvr ON mvr.idx = bm.value_missing_reason_idx"
        " WHERE bm.biosample_idx = $1",
        biosample_idx,
    )
    by_display_name = {r["display_name"]: r for r in rows}
    assert by_display_name["geographic location (latitude)"]["value_numeric"] == Decimal("39")
    longitude = by_display_name["geographic location (longitude)"]
    assert longitude["value_numeric"] is None
    assert longitude["missing_reason"] == MISSING_REASON_NOT_PROVIDED

    submitted = await reg["pool"].fetchval(
        "SELECT bm.value_text FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_study_field bsf ON bsf.idx = bm.biosample_study_field_idx"
        " WHERE bm.biosample_idx = $1 AND bm.global_field_idx IS NULL"
        " AND bsf.display_name = 'geographic location (longitude) (as submitted)'",
        biosample_idx,
    )
    assert submitted == "117N"


async def test_underscore_mixs_tags_harmonize_to_correct_global_fields(reg):
    """Real DDBJ submitters use the underscore MIxS vocabulary (`collection_date`,
    `geo_loc_name`, `lat_lon`, `depth`); these must land on the same global fields as
    their display-name twins, not stay unmapped."""
    study_accession = unique_ena_accession("PRJDB")
    header = _study_header(study_accession=study_accession)
    sample_accession = unique_accession("SAMD")
    run = _run(
        run_accession=unique_accession("DRR"),
        experiment_accession=unique_accession("DRX"),
        sample_accession=sample_accession,
        study_accession=study_accession,
    )
    attrs = EnaSampleAttributes(
        sample_accession=sample_accession,
        attributes={
            "collection_date": ["2021-11-15"],
            # Real observed shape: PRJDB40386's SAMD01820063.
            "geo_loc_name": ["Japan:Shinga, Ritsumeikan University BKC"],
            "lat_lon": ["35.6895 N 139.6917 E"],
            "depth": ["10"],
            # Underscore form of the ENVO-typed triad -- stays unmapped/local.
            "env_broad_scale": ["marine biome"],
        },
    )

    result = await _register(reg, study_header=header, ena_runs=[run], sample_attributes=[attrs])

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    harmonization = result.ena_runs[0].harmonization
    assert harmonization is not None
    # lat_lon splits into latitude + longitude, so 4 mappable tags produce 5 entries.
    assert harmonization.mapped_count == 5
    assert harmonization.retained_unmapped == ["env_broad_scale"]

    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1", sample_accession
    )
    rows = await reg["pool"].fetch(
        "SELECT gf.display_name, bm.value_text, bm.value_numeric"
        " FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_global_field gf ON gf.idx = bm.global_field_idx"
        " WHERE bm.biosample_idx = $1",
        biosample_idx,
    )
    by_display_name = {r["display_name"]: r for r in rows}
    assert set(by_display_name) == {
        "collection date",
        "geographic location (country and/or sea)",
        "geographic location (latitude)",
        "geographic location (longitude)",
        "depth",
        BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
        BIOSAMPLE_DISPLAY_TAXON_ID,
    }
    assert by_display_name[BIOSAMPLE_DISPLAY_HOST_TAXON_ID]["value_text"] is None
    assert by_display_name["collection date"]["value_text"] == "2021-11-15"
    assert by_display_name["geographic location (country and/or sea)"]["value_text"] == "Japan"
    assert by_display_name["geographic location (latitude)"]["value_numeric"] == Decimal("35.6895")
    assert by_display_name["geographic location (longitude)"]["value_numeric"] == Decimal(
        "139.6917"
    )
    assert by_display_name["depth"]["value_numeric"] == Decimal("10")

    local_rows = await reg["pool"].fetch(
        "SELECT bsf.display_name, bm.value_text"
        " FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_study_field bsf ON bsf.idx = bm.biosample_study_field_idx"
        " WHERE bm.biosample_idx = $1 AND bm.global_field_idx IS NULL",
        biosample_idx,
    )
    assert {r["display_name"]: r["value_text"] for r in local_rows} == {
        "env_broad_scale": "marine biome",
        # No sample_alias on this run, so the accession stands in as the owner id.
        "ena sample id": sample_accession,
    }


async def test_repeated_handled_tags_register_as_study_local_json_arrays(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    sample_accession = unique_accession("SAMN")
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=sample_accession,
        study_accession=study_accession,
    )
    attrs = EnaSampleAttributes(
        sample_accession=sample_accession,
        attributes={
            "collection_date": ["2017", "2019-06-01"],
            "depth": ["10", "5"],
            "geo_loc_name": ["Argentina"],
        },
    )

    result = await _register(reg, study_header=header, ena_runs=[run], sample_attributes=[attrs])

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1", sample_accession
    )
    global_names = await reg["pool"].fetch(
        "SELECT gf.display_name FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_global_field gf ON gf.idx = bm.global_field_idx"
        " WHERE bm.biosample_idx = $1",
        biosample_idx,
    )
    assert {r["display_name"] for r in global_names} == {
        "geographic location (country and/or sea)",
        BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
        BIOSAMPLE_DISPLAY_TAXON_ID,
    }
    local_rows = await reg["pool"].fetch(
        "SELECT bsf.display_name, bm.value_text FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_study_field bsf ON bsf.idx = bm.biosample_study_field_idx"
        " WHERE bm.biosample_idx = $1 AND bm.global_field_idx IS NULL",
        biosample_idx,
    )
    local = {r["display_name"]: r["value_text"] for r in local_rows}
    assert local["collection_date"] == '["2017", "2019-06-01"]'
    assert local["depth"] == '["10", "5"]'


async def test_blank_sample_alias_falls_back_to_the_accession(reg):
    """ENA leaves sample_alias empty on some samples (DDBJ-brokered ones), and the
    import composer requires a non-blank owner-biosample-id, so the accession
    stands in."""
    study_accession = unique_ena_accession("PRJDB")
    sample_accession = unique_accession("SAMD")
    run = _run(
        run_accession=unique_accession("DRR"),
        experiment_accession=unique_accession("DRX"),
        sample_accession=sample_accession,
        study_accession=study_accession,
        sample_alias="   ",
    )

    result = await _register(
        reg,
        study_header=_study_header(study_accession=study_accession),
        ena_runs=[run],
        sample_attributes=[],
    )

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    owner_id = await reg["pool"].fetchval(
        "SELECT bm.value_text"
        " FROM qiita.biosample_metadata bm"
        " JOIN qiita.biosample_study_field bsf ON bsf.idx = bm.biosample_study_field_idx"
        " JOIN qiita.biosample b ON b.idx = bm.biosample_idx"
        " WHERE b.ena_sample_accession = $1 AND bsf.display_name = 'ena sample id'",
        sample_accession,
    )
    assert owner_id == sample_accession


async def test_empty_sample_attributes_registers_normally(reg):
    """A sample with zero ENA attributes must not fail the study: it registers with
    no globally-linked metadata, not a rejection."""
    study_accession = unique_ena_accession("PRJDB")
    header = _study_header(study_accession=study_accession)
    sample_accession = unique_accession("SAMD")
    run = _run(
        run_accession=unique_accession("DRR"),
        experiment_accession=unique_accession("DRX"),
        sample_accession=sample_accession,
        study_accession=study_accession,
    )

    # sample_attributes=[] -- what the resolvers return for a sample with zero
    # <SAMPLE_ATTRIBUTE> elements.
    result = await _register(reg, study_header=header, ena_runs=[run], sample_attributes=[])

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    harmonization = result.ena_runs[0].harmonization
    assert harmonization is not None
    assert harmonization.mapped_count == 0
    assert harmonization.retained_unmapped == []

    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1", sample_accession
    )
    # Only the two taxon fields: nothing else was harmonized.
    global_metadata_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx IS NOT NULL",
        biosample_idx,
    )
    assert global_metadata_count == 2

    prep_sample_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.prep_sample_to_study WHERE study_idx = $1", result.study_idx
    )
    assert prep_sample_count == 1


# ---------------------------------------------------------------------------
# host / sample taxon ids from ENA
# ---------------------------------------------------------------------------


async def test_human_gut_run_stores_host_and_taxon_as_term_references(reg):
    study_accession = unique_ena_accession("PRJNA")
    run = _fixture_run("ena_runs_human_gut.json", study_accession=study_accession)

    result = await _register(
        reg, study_header=_study_header(study_accession=study_accession), ena_runs=[run]
    )

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    assert result.ena_runs[0].harmonization.warnings == []
    assert await _taxon_fields(reg["pool"], run.sample_accession) == {
        BIOSAMPLE_DISPLAY_HOST_TAXON_ID: "9606",
        BIOSAMPLE_DISPLAY_TAXON_ID: "408170",
    }


async def test_hostless_environment_stores_no_host(reg):
    study_accession = unique_ena_accession("PRJEB")
    run = _fixture_run("ena_runs_seawater.json", study_accession=study_accession)

    result = await _register(
        reg, study_header=_study_header(study_accession=study_accession), ena_runs=[run]
    )

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    assert result.ena_runs[0].harmonization.warnings == []
    assert await _taxon_fields(reg["pool"], run.sample_accession) == {
        BIOSAMPLE_DISPLAY_TAXON_ID: "1561972"
    }


async def test_host_tax_id_outside_the_seeded_terminology_registers_as_not_provided(reg):
    """An unseeded term would fail the import parse; the loaded-set filter prevents that."""
    study_accession = unique_ena_accession("PRJNA")
    run = _fixture_run("ena_runs_unseeded_host.json", study_accession=study_accession)

    result = await _register(
        reg, study_header=_study_header(study_accession=study_accession), ena_runs=[run]
    )

    assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    assert len(result.ena_runs[0].harmonization.warnings) == 2
    assert await _taxon_fields(reg["pool"], run.sample_accession) == {
        BIOSAMPLE_DISPLAY_HOST_TAXON_ID: "not provided",
        BIOSAMPLE_DISPLAY_TAXON_ID: "not provided",
    }


async def test_every_fixture_study_registers_with_only_seeded_terms_or_missing_reasons(reg):
    study_accession = unique_ena_accession("PRJNA")
    runs = [
        _fixture_run(f, study_accession=study_accession)
        for f in (
            "ena_runs_human_gut.json",
            "ena_runs_seawater.json",
            "ena_runs_host_text_only.json",
            "ena_runs_unseeded_host.json",
            "ena_runs_missing_sample_record.json",
        )
    ]

    result = await _register(
        reg, study_header=_study_header(study_accession=study_accession), ena_runs=runs
    )

    assert [o.status for o in result.ena_runs] == [EnaRunRegistrationStatus.REGISTERED] * 5
    for run in runs:
        stored = await _taxon_fields(reg["pool"], run.sample_accession)
        assert set(stored) <= {BIOSAMPLE_DISPLAY_HOST_TAXON_ID, BIOSAMPLE_DISPLAY_TAXON_ID}
        assert BIOSAMPLE_DISPLAY_TAXON_ID in stored
        assert all(v.isdigit() or v == "not provided" for v in stored.values())


@pytest.mark.parametrize("tag", [BIOSAMPLE_DISPLAY_TAXON_ID, BIOSAMPLE_DISPLAY_HOST_TAXON_ID])
async def test_attribute_tag_naming_a_written_taxon_field_is_skipped_with_a_warning(reg, tag):
    study_accession = unique_ena_accession("PRJNA")
    run = _fixture_run("ena_runs_human_gut.json", study_accession=study_accession)
    attrs = EnaSampleAttributes(
        sample_accession=run.sample_accession, attributes={tag: ["408170"], "site": ["lab"]}
    )

    result = await _register(
        reg,
        study_header=_study_header(study_accession=study_accession),
        ena_runs=[run],
        sample_attributes=[attrs],
    )

    (outcome,) = result.ena_runs
    assert outcome.status == EnaRunRegistrationStatus.REGISTERED, outcome.failure_reason
    assert any(repr(tag) in w for w in outcome.harmonization.warnings)
    assert outcome.harmonization.retained_unmapped == ["site"]
    assert await _taxon_fields(reg["pool"], run.sample_accession) == {
        BIOSAMPLE_DISPLAY_HOST_TAXON_ID: "9606",
        BIOSAMPLE_DISPLAY_TAXON_ID: "408170",
    }


async def test_a_second_run_on_the_same_sample_carries_no_warnings(reg):
    study_accession = unique_ena_accession("PRJNA")
    first = _fixture_run("ena_runs_host_text_only.json", study_accession=study_accession)
    second = first.model_copy(
        update={
            "run_accession": unique_accession("SRR"),
            "experiment_accession": unique_accession("SRX"),
        }
    )

    result = await _register(
        reg, study_header=_study_header(study_accession=study_accession), ena_runs=[first, second]
    )

    warned = [o.harmonization.warnings if o.harmonization else [] for o in result.ena_runs]
    assert sorted(len(w) > 0 for w in warned) == [False, True]


# ---------------------------------------------------------------------------
# Study upsert
# ---------------------------------------------------------------------------


async def test_reimport_same_study_reuses_study_row(reg):
    study_accession = unique_ena_accession("PRJNA")
    secondary = unique_ena_accession("SRP")
    header = _study_header(study_accession=study_accession, secondary_study_accession=secondary)
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )

    first = await _register(reg, study_header=header, ena_runs=[run])
    assert reg["study_created"] is True
    second = await _register(reg, study_header=header, ena_runs=[run])
    assert reg["study_created"] is False
    assert first.study_idx == second.study_idx

    count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.study WHERE bioproject_accession = $1", study_accession
    )
    assert count == 1

    row = await reg["pool"].fetchrow(
        "SELECT ena_study_accession, bioproject_accession FROM qiita.study WHERE idx = $1",
        first.study_idx,
    )
    assert row["bioproject_accession"] == study_accession
    assert row["ena_study_accession"] == secondary


# ---------------------------------------------------------------------------
# Cross-study biosample de-dup
# ---------------------------------------------------------------------------


async def test_shared_biosample_across_two_studies_one_row_two_links(reg):
    shared_sample_accession = unique_accession("SAMN")

    study_a_accession = unique_ena_accession("PRJNA")
    header_a = _study_header(study_accession=study_a_accession)
    run_a = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=shared_sample_accession,
        study_accession=study_a_accession,
    )

    study_b_accession = unique_ena_accession("PRJNA")
    header_b = _study_header(study_accession=study_b_accession)
    run_b = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=shared_sample_accession,
        study_accession=study_b_accession,
    )

    result_a = await _register(reg, study_header=header_a, ena_runs=[run_a])
    result_b = await _register(reg, study_header=header_b, ena_runs=[run_b])

    assert result_a.study_idx != result_b.study_idx

    biosample_idx = await reg["pool"].fetchval(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1",
        shared_sample_accession,
    )
    assert biosample_idx is not None

    link_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE biosample_idx = $1", biosample_idx
    )
    assert link_count == 2

    linked_studies = {
        r["study_idx"]
        for r in await reg["pool"].fetch(
            "SELECT study_idx FROM qiita.biosample_to_study WHERE biosample_idx = $1",
            biosample_idx,
        )
    }
    assert linked_studies == {result_a.study_idx, result_b.study_idx}


# The same de-dup under REAL concurrency (asyncio.gather over two register_ena_study
# calls sharing a sample_accession): the biosample get-or-create must still yield ONE
# biosample row + TWO biosample_to_study links when its callers race.
async def test_concurrent_registration_of_shared_biosample_dedupes_to_one_row(reg):
    import asyncio

    shared_sample_accession = unique_accession("SAMN")

    study_a_accession = unique_ena_accession("PRJNA")
    header_a = _study_header(study_accession=study_a_accession)
    run_a = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=shared_sample_accession,
        study_accession=study_a_accession,
    )

    study_b_accession = unique_ena_accession("PRJNA")
    header_b = _study_header(study_accession=study_b_accession)
    run_b = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=shared_sample_accession,
        study_accession=study_b_accession,
    )

    result_a, result_b = await asyncio.gather(
        _register(reg, study_header=header_a, ena_runs=[run_a]),
        _register(reg, study_header=header_b, ena_runs=[run_b]),
    )

    assert result_a.study_idx != result_b.study_idx

    biosample_rows = await reg["pool"].fetch(
        "SELECT idx FROM qiita.biosample WHERE ena_sample_accession = $1",
        shared_sample_accession,
    )
    assert len(biosample_rows) == 1
    biosample_idx = biosample_rows[0]["idx"]

    link_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study WHERE biosample_idx = $1", biosample_idx
    )
    assert link_count == 2

    linked_studies = {
        r["study_idx"]
        for r in await reg["pool"].fetch(
            "SELECT study_idx FROM qiita.biosample_to_study WHERE biosample_idx = $1",
            biosample_idx,
        )
    }
    assert linked_studies == {result_a.study_idx, result_b.study_idx}

    # Exactly one run harmonized (created the biosample); the other reused it --
    # write-once holding under real concurrency.
    harmonized_flags = sorted(
        [
            result_a.ena_runs[0].harmonization is not None,
            result_b.ena_runs[0].harmonization is not None,
        ]
    )
    assert harmonized_flags == [False, True]


async def test_concurrent_registration_same_study_platform_mints_one_pool(reg):
    """Two concurrent batches for the same (study, platform) must converge on one
    sequenced_pool, not mint a duplicate.

    The sequencing_run is committed first so B cannot wait on A's uncommitted
    `instrument_run_id` insert instead. A is held between its "no pool" read and
    its INSERT; B blocks on A's lock, re-reads, and reuses A's pool."""
    import asyncio
    from unittest.mock import patch

    from qiita_common.models import Platform

    from qiita_control_plane.ena_import import registration
    from qiita_control_plane.repositories.sequencing_run import (
        POOL_RESOLVE_LOCK_CLASS,
        insert_sequencing_run,
    )

    study_accession = unique_ena_accession("PRJNA")
    reg["tracker"].study_accessions.append(study_accession)
    header = _study_header(study_accession=study_accession)
    # Same study + platform, distinct runs: each needs a pool on the one run.
    run_1 = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMD"),
        study_accession=study_accession,
    )
    run_2 = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMD"),
        study_accession=study_accession,
    )
    async with reg["pool"].acquire() as conn:
        run_idx, _ = await insert_sequencing_run(
            conn,
            instrument_run_id=f"{study_accession}:{Platform.ILLUMINA.value}",
            platform=Platform.ILLUMINA,
            created_by_idx=reg["caller_idx"],
        )

    insert_runs: list[int] = []
    a_reached_insert = asyncio.Event()  # A read "no pool", paused before INSERT
    release_a = asyncio.Event()  # release A to INSERT + commit

    orig_insert = registration.insert_sequenced_pool

    async def gated_insert(conn, *, sequencing_run_idx, created_by_idx, **kwargs):
        first = not insert_runs
        insert_runs.append(sequencing_run_idx)
        if first:
            a_reached_insert.set()
            await release_a.wait()
        return await orig_insert(
            conn,
            sequencing_run_idx=sequencing_run_idx,
            created_by_idx=created_by_idx,
            **kwargs,
        )

    with patch.object(registration, "insert_sequenced_pool", gated_insert):
        task_a = asyncio.create_task(_register(reg, study_header=header, ena_runs=[run_1]))
        try:
            await asyncio.wait_for(a_reached_insert.wait(), timeout=10)
            task_b = asyncio.create_task(_register(reg, study_header=header, ena_runs=[run_2]))
            # B either queues on the run lock or, were the lock missing, inserts and
            # ends; the single-pool assertions below tell the two apart.
            await asyncio.wait_for(
                until_advisory_lock_awaited(
                    reg["pool"],
                    lock_class=POOL_RESOLVE_LOCK_CLASS,
                    key=run_idx & INT4_MASK,
                    task=task_b,
                ),
                timeout=10,
            )
        finally:
            release_a.set()
        results = await asyncio.wait_for(asyncio.gather(task_a, task_b), timeout=10)

    assert results[0].study_idx == results[1].study_idx
    study_idx = results[0].study_idx

    # One sequencing_run, keyed on instrument_run_id.
    run_rows = await reg["pool"].fetch(
        "SELECT idx FROM qiita.sequencing_run WHERE instrument_run_id = $1",
        f"{study_accession}:{Platform.ILLUMINA.value}",
    )
    assert len(run_rows) == 1
    run_idx = run_rows[0]["idx"]

    # Exactly one sequenced_pool -- the assertion the race breaks.
    pool_rows = await reg["pool"].fetch(
        "SELECT idx FROM qiita.sequenced_pool WHERE sequencing_run_idx = $1",
        run_idx,
    )
    assert len(pool_rows) == 1
    pool_idx = pool_rows[0]["idx"]

    # Both runs landed on that single pool.
    sample_pool_idxs = {
        r["sequenced_pool_idx"]
        for r in await reg["pool"].fetch(
            "SELECT ss.sequenced_pool_idx"
            " FROM qiita.sequenced_sample ss"
            " JOIN qiita.prep_sample_to_study pst"
            "   ON pst.prep_sample_idx = ss.prep_sample_idx"
            " WHERE pst.study_idx = $1",
            study_idx,
        )
    }
    assert sample_pool_idxs == {pool_idx}


async def test_roster_staging_waits_out_inflight_registration(reg, tmp_path):
    """A download ticket's roster read must never observe a pool mid-registration.

    A is held open after it resolves its pool (a gated `_register_one_ena_run`
    pauses before the insert) while B, standing in for the runner's
    `_stage_ena_run_roster` at dispatch, reads the roster. The pool already
    holds one registered run, so without the lock B would stage a
    plausible-but-short roster (the pre-existing run, missing A's) — the
    silent loss shape the race actually had — rather than an obviously empty
    one. The test waits until B is queued on A's advisory lock, then releases A
    and asserts B's staged roster carries both runs. Without the
    resolve-through-insert lock the staging read never waits, B ends first, and
    the assertion that B is still waiting fails."""
    import asyncio
    from unittest.mock import patch

    from qiita_common.models import Platform

    from qiita_control_plane.ena_import import registration
    from qiita_control_plane.repositories.sequencing_run import (
        POOL_RESOLVE_LOCK_CLASS,
        insert_sequenced_pool,
        insert_sequencing_run,
    )
    from qiita_control_plane.runner import ENA_RUN_MAP_BINDING, _stage_ena_run_roster

    study_accession = unique_ena_accession("PRJNA")
    reg["tracker"].study_accessions.append(study_accession)
    header = _study_header(study_accession=study_accession)
    run_1 = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMD"),
        study_accession=study_accession,
    )
    # Precondition, committed before either task: the sequencing_run and the
    # pool A resolves into, so B can address the pool while A is held open.
    async with reg["pool"].acquire() as conn:
        seq_run_idx, _ = await insert_sequencing_run(
            conn,
            instrument_run_id=f"{study_accession}:{Platform.ILLUMINA.value}",
            platform=Platform.ILLUMINA,
            created_by_idx=reg["caller_idx"],
        )
        pool_idx, _ = await insert_sequenced_pool(
            conn, sequencing_run_idx=seq_run_idx, created_by_idx=reg["caller_idx"]
        )

    # One run registered and committed before either task starts, so the
    # no-lock counterfactual is a truncated roster, not an empty one.
    pre_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    pre_result = await _register(reg, study_header=header, ena_runs=[pre_run])
    assert pre_result.ena_runs[0].status is EnaRunRegistrationStatus.REGISTERED

    a_in_insert = asyncio.Event()
    release_a = asyncio.Event()
    orig_register_one = registration._register_one_ena_run

    async def gated_register_one(conn, **kwargs):
        a_in_insert.set()
        await release_a.wait()
        return await orig_register_one(conn, **kwargs)

    results: list = []
    with patch.object(registration, "_register_one_ena_run", gated_register_one):
        task_a = asyncio.create_task(_register(reg, study_header=header, ena_runs=[run_1]))
        task_b = None
        try:
            await asyncio.wait_for(a_in_insert.wait(), timeout=10)
            task_b = asyncio.create_task(
                _stage_ena_run_roster(
                    reg["pool"],
                    pool_idx,
                    sequencing_run_idx=seq_run_idx,
                    workspace=tmp_path / "ws",
                )
            )
            await asyncio.wait_for(
                until_advisory_lock_awaited(
                    reg["pool"],
                    lock_class=POOL_RESOLVE_LOCK_CLASS,
                    key=seq_run_idx & INT4_MASK,
                    task=task_b,
                ),
                timeout=10,
            )
            assert not task_b.done(), "staging ended without waiting on the run lock"
        finally:
            release_a.set()
            tasks = [task_a] + ([task_b] if task_b is not None else [])
            results = await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True), timeout=10
            )
    assert not any(isinstance(r, BaseException) for r in results), results
    reg_result, bound = results
    assert reg_result.ena_runs[0].status is EnaRunRegistrationStatus.REGISTERED

    import pyarrow.parquet as pq

    roster = pq.read_table(bound[ENA_RUN_MAP_BINDING]).column("ena_run_accession").to_pylist()
    # Both the pre-existing run and A's — the truncated-roster counterfactual.
    assert roster == [pre_run.run_accession, run_1.run_accession]


async def test_run_inserts_follow_one_global_sample_order(reg):
    """Runs register in one global (sample_accession, run_accession) order,
    across platforms: biosample de-dup holds unique-row locks study-wide, so
    concurrent imports sharing new ENA samples must take those keys in a
    common order or Postgres deadlocks one of them into a per-run FAILED that
    nothing redrives.

    The input is handed over DESCENDING by sample with platforms interleaved,
    so neither the input order nor the old platform-grouped iteration can
    produce the asserted order."""
    from unittest.mock import patch

    from qiita_control_plane.ena_import import registration

    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    s1, s2, s3 = sorted(unique_accession("SAMN") for _ in range(3))
    runs = [
        _run(
            run_accession=unique_accession("SRR"),
            experiment_accession=unique_accession("SRX"),
            sample_accession=s3,
            study_accession=study_accession,
            instrument_platform="ILLUMINA",
        ),
        _run(
            run_accession=unique_accession("SRR"),
            experiment_accession=unique_accession("SRX"),
            sample_accession=s2,
            study_accession=study_accession,
            instrument_platform="OXFORD_NANOPORE",
        ),
        _run(
            run_accession=unique_accession("SRR"),
            experiment_accession=unique_accession("SRX"),
            sample_accession=s1,
            study_accession=study_accession,
            instrument_platform="ILLUMINA",
        ),
    ]

    recorded: list[str] = []
    orig_register_one = registration._register_one_ena_run

    async def recording_register_one(conn, **kwargs):
        recorded.append(kwargs["ena_run"].run_accession)
        return await orig_register_one(conn, **kwargs)

    with patch.object(registration, "_register_one_ena_run", recording_register_one):
        result = await _register(reg, study_header=header, ena_runs=runs)

    assert {o.status for o in result.ena_runs} == {EnaRunRegistrationStatus.REGISTERED}
    expected = [
        r.run_accession for r in sorted(runs, key=lambda r: (r.sample_accession, r.run_accession))
    ]
    assert recorded == expected


# ---------------------------------------------------------------------------
# prep_sample / sequenced_sample creation, reserved-range invariant
# ---------------------------------------------------------------------------


async def test_paired_and_single_layout_runs_each_get_one_sequenced_sample(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    single_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        library_layout="SINGLE",
    )
    paired_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        library_layout="PAIRED",
    )

    result = await _register(reg, study_header=header, ena_runs=[single_run, paired_run])

    assert {o.status for o in result.ena_runs} == {EnaRunRegistrationStatus.REGISTERED}
    assert {o.run_accession for o in result.ena_runs} == {
        single_run.run_accession,
        paired_run.run_accession,
    }

    for run in (single_run, paired_run):
        row = await reg["pool"].fetchrow(
            "SELECT ena_experiment_accession, ena_run_accession"
            " FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
            run.run_accession,
        )
        assert row is not None
        assert row["ena_experiment_accession"] == run.experiment_accession
        assert row["ena_run_accession"] == run.run_accession

    # study and prep_sample mint above the reserved range --
    # biosample / sequenced_sample / sequencing_run legitimately mint low.
    assert result.study_idx >= LEGACY_IDX_RESERVED_CEILING
    prep_sample_idxs = [
        r["prep_sample_idx"]
        for r in await reg["pool"].fetch(
            "SELECT prep_sample_idx FROM qiita.prep_sample_to_study WHERE study_idx = $1",
            result.study_idx,
        )
    ]
    assert len(prep_sample_idxs) == 2
    assert all(idx >= LEGACY_IDX_RESERVED_CEILING for idx in prep_sample_idxs)


def _multi_lane_experiment(*, study_accession: str, lanes: int) -> list[EnaRunRecord]:
    """One ENA experiment (one library of one sample) sequenced on `lanes` lanes:
    ENA records each lane as its own run under the shared experiment."""
    experiment_accession = unique_accession("SRX")
    sample_accession = unique_accession("SAMN")
    return [
        _run(
            run_accession=unique_accession("SRR"),
            experiment_accession=experiment_accession,
            sample_accession=sample_accession,
            study_accession=study_accession,
        )
        for _ in range(lanes)
    ]


async def test_every_run_of_a_multi_lane_experiment_registers(reg):
    """ENA models one library as one experiment with one run per lane, and the
    import registers one sequenced_sample per run. Every lane must register, each
    on its own sequenced_sample carrying the shared experiment accession; a lane
    dropped here never reaches download or QC."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    lanes = _multi_lane_experiment(study_accession=study_accession, lanes=3)

    result = await _register(reg, study_header=header, ena_runs=lanes)

    outcomes = {o.run_accession: o for o in result.ena_runs}
    assert {a: o.status for a, o in outcomes.items()} == {
        run.run_accession: EnaRunRegistrationStatus.REGISTERED for run in lanes
    }, [o.failure_reason for o in result.ena_runs]
    assert len({o.sequenced_sample_idx for o in outcomes.values()}) == len(lanes)

    rows = await reg["pool"].fetch(
        "SELECT ss.ena_experiment_accession, ss.ena_run_accession, ps.biosample_idx"
        " FROM qiita.sequenced_sample ss JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE ss.ena_run_accession = ANY($1::text[])",
        [run.run_accession for run in lanes],
    )
    assert {r["ena_run_accession"] for r in rows} == {run.run_accession for run in lanes}
    assert {r["ena_experiment_accession"] for r in rows} == {lanes[0].experiment_accession}
    # The lanes are one library of one sample, so they share one biosample.
    assert len({r["biosample_idx"] for r in rows}) == 1


async def test_a_run_accession_still_names_one_sequenced_sample(reg):
    """Runs may share an experiment, but the run accession stays the per-row
    identity: the import's skip-if-present, the download roster and the re-import
    diff each look a sequenced_sample up by it."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    first, second = _multi_lane_experiment(study_accession=study_accession, lanes=2)
    result = await _register(reg, study_header=header, ena_runs=[first, second])
    assert {o.status for o in result.ena_runs} == {EnaRunRegistrationStatus.REGISTERED}

    with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
        await reg["pool"].execute(
            "UPDATE qiita.sequenced_sample SET ena_run_accession = $1 WHERE ena_run_accession = $2",
            first.run_accession,
            second.run_accession,
        )
    assert excinfo.value.constraint_name == "sequenced_sample_ena_run_accession_unique"


async def test_a_run_refused_for_another_biosamples_experiment_names_only_the_accession(reg):
    """ENA ties an experiment to one ENA sample (one biosample), so a run whose
    experiment another biosample's run already holds fails. Its failure_reason is
    served to the import's caller, so it names the experiment accession and carries
    no internal biosample idx, neither the holder's nor the failed run's own, whose
    row was rolled back."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    first, second = _multi_lane_experiment(study_accession=study_accession, lanes=2)
    second = second.model_copy(update={"sample_accession": unique_accession("SAMN")})

    result = await _register(reg, study_header=header, ena_runs=[first, second])

    # Whichever run registers first holds the experiment; the other is refused.
    assert sorted(o.status for o in result.ena_runs) == sorted(
        [EnaRunRegistrationStatus.REGISTERED, EnaRunRegistrationStatus.FAILED]
    )
    (refused,) = [o for o in result.ena_runs if o.status == EnaRunRegistrationStatus.FAILED]
    accession = first.experiment_accession
    assert accession in refused.failure_reason
    # Every number in the reason is the accession's own: no idx of either biosample.
    assert not re.search(r"\d", refused.failure_reason.replace(accession, ""))


async def test_library_fields_land_as_study_local_prep_sample_metadata(reg):
    """All four ENA library_* fields persist on each run's prep_sample as
    study-local TEXT (trimmed, otherwise as deposited); a field ENA left unset
    writes no row, and a re-import mints neither a duplicate value nor a
    duplicate field."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    full_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        library_layout="PAIRED",
        # Stored exactly as deposited -- the protocol mapper uppercases internally,
        # the metadata slot must not.
        library_strategy="RNA-Seq",
        library_source="TRANSCRIPTOMIC",
        library_selection="cDNA",
    )
    # Default shape: library_selection is None, as ENA leaves it on many deposits.
    sparse_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )

    result = await _register(reg, study_header=header, ena_runs=[full_run, sparse_run])
    assert {o.status for o in result.ena_runs} == {EnaRunRegistrationStatus.REGISTERED}

    run_accessions = [full_run.run_accession, sparse_run.run_accession]
    assert await _library_metadata_by_run(reg["pool"], run_accessions) == {
        full_run.run_accession: {
            ENA_LIBRARY_STRATEGY_FIELD_NAME: "RNA-Seq",
            ENA_LIBRARY_SOURCE_FIELD_NAME: "TRANSCRIPTOMIC",
            ENA_LIBRARY_SELECTION_FIELD_NAME: "cDNA",
            ENA_LIBRARY_LAYOUT_FIELD_NAME: "PAIRED",
        },
        sparse_run.run_accession: {
            ENA_LIBRARY_STRATEGY_FIELD_NAME: "WGS",
            ENA_LIBRARY_SOURCE_FIELD_NAME: "GENOMIC",
            # No ena library selection row: ENA deposited no value.
            ENA_LIBRARY_LAYOUT_FIELD_NAME: "SINGLE",
        },
    }

    # One field row per display name for the whole study, purely local -- runs
    # share the field, and none is linked to a prep_sample_global_field.
    field_rows = await reg["pool"].fetch(
        "SELECT display_name, prep_sample_global_field_idx"
        " FROM qiita.prep_sample_study_field WHERE study_idx = $1",
        result.study_idx,
    )
    assert {r["display_name"] for r in field_rows} == {
        ENA_LIBRARY_STRATEGY_FIELD_NAME,
        ENA_LIBRARY_SOURCE_FIELD_NAME,
        ENA_LIBRARY_SELECTION_FIELD_NAME,
        ENA_LIBRARY_LAYOUT_FIELD_NAME,
    }
    assert all(r["prep_sample_global_field_idx"] is None for r in field_rows)

    # Re-import skips the runs, so it writes no second value and mints no field.
    reimport = await _register(reg, study_header=header, ena_runs=[full_run, sparse_run])
    assert {o.status for o in reimport.ena_runs} == {
        EnaRunRegistrationStatus.SKIPPED_ALREADY_PRESENT
    }
    assert await _library_metadata_by_run(reg["pool"], run_accessions) == {
        full_run.run_accession: {
            ENA_LIBRARY_STRATEGY_FIELD_NAME: "RNA-Seq",
            ENA_LIBRARY_SOURCE_FIELD_NAME: "TRANSCRIPTOMIC",
            ENA_LIBRARY_SELECTION_FIELD_NAME: "cDNA",
            ENA_LIBRARY_LAYOUT_FIELD_NAME: "PAIRED",
        },
        sparse_run.run_accession: {
            ENA_LIBRARY_STRATEGY_FIELD_NAME: "WGS",
            ENA_LIBRARY_SOURCE_FIELD_NAME: "GENOMIC",
            ENA_LIBRARY_LAYOUT_FIELD_NAME: "SINGLE",
        },
    }
    field_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.prep_sample_study_field WHERE study_idx = $1",
        result.study_idx,
    )
    assert field_count == 4


async def test_library_field_wrong_data_type_fails_the_whole_study_first(reg):
    """A pre-existing non-text field at a library display name fails
    `register_ena_study` outright, before any run is written, naming the
    field -- instead of each run failing separately against the field-contract
    trigger while earlier runs of the study import and then roll back."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    run_a = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    run_b = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    study_idx = await _resolve_tracked_study(reg, study_header=header)
    async with reg["pool"].acquire() as conn:
        async with conn.transaction():
            await create_study_field(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                study_idx=study_idx,
                display_name=ENA_LIBRARY_STRATEGY_FIELD_NAME,
                created_by_idx=reg["caller_idx"],
                data_type=FieldDataType.NUMERIC,
            )

    with pytest.raises(StudyFieldDataTypeNotTextError) as excinfo:
        await register_ena_study(
            reg["pool"],
            study_idx=study_idx,
            study_header=header,
            ena_runs=[run_a, run_b],
            sample_attributes=[],
            owner_idx=reg["owner_idx"],
            caller_idx=reg["caller_idx"],
            tiers=ADMIN_EVERYWHERE,
        )
    # The refusal names the field, since the fix (rename/clear the field) is
    # the submitter's to make.
    assert ENA_LIBRARY_STRATEGY_FIELD_NAME in str(excinfo.value)

    # Nothing landed: no runs, no sequencing_run/pool minted (the field
    # resolve runs ahead of pool resolution), and only the pre-seeded clash
    # field remains -- the ensure's own rows rolled back with it.
    assert (
        await reg["pool"].fetchval(
            "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = ANY($1::text[])",
            [run_a.run_accession, run_b.run_accession],
        )
        == 0
    )
    assert (
        await reg["pool"].fetchval(
            "SELECT count(*) FROM qiita.sequencing_run WHERE instrument_run_id LIKE $1",
            f"{study_accession}:%",
        )
        == 0
    )
    assert (
        await reg["pool"].fetchval(
            "SELECT count(*) FROM qiita.prep_sample_study_field WHERE study_idx = $1",
            study_idx,
        )
        == 1
    )


async def test_library_field_unique_in_study_fails_the_whole_study_first(reg):
    """A pre-existing unique_in_study field at a library display name fails
    the study before any run: library values repeat across runs by
    construction, so without the up-front refusal the first run imports and
    every later run with the same value is lost to a unique violation."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    run_a = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    run_b = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    study_idx = await _resolve_tracked_study(reg, study_header=header)
    async with reg["pool"].acquire() as conn:
        async with conn.transaction():
            await create_study_field(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                study_idx=study_idx,
                display_name=ENA_LIBRARY_STRATEGY_FIELD_NAME,
                created_by_idx=reg["caller_idx"],
                data_type=FieldDataType.TEXT,
                unique_in_study=True,
            )

    with pytest.raises(StudyFieldUniqueInStudyError) as excinfo:
        await register_ena_study(
            reg["pool"],
            study_idx=study_idx,
            study_header=header,
            ena_runs=[run_a, run_b],
            sample_attributes=[],
            owner_idx=reg["owner_idx"],
            caller_idx=reg["caller_idx"],
            tiers=ADMIN_EVERYWHERE,
        )
    assert ENA_LIBRARY_STRATEGY_FIELD_NAME in str(excinfo.value)

    # Neither run imported -- not even the first one, whose value would have
    # satisfied the unique policy alone.
    assert (
        await reg["pool"].fetchval(
            "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = ANY($1::text[])",
            [run_a.run_accession, run_b.run_accession],
        )
        == 0
    )


async def test_concurrent_same_study_registrations_share_the_library_fields(reg):
    """Two concurrent registrations of the SAME study with disjoint runs both
    land, resolving one shared set of four library fields -- the per-study
    get-or-create race the two-study concurrency tests cannot show, since the
    fields are per-study."""
    import asyncio

    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    run_a = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    run_b = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )

    result_a, result_b = await asyncio.wait_for(
        asyncio.gather(
            _register(reg, study_header=header, ena_runs=[run_a]),
            _register(reg, study_header=header, ena_runs=[run_b]),
        ),
        timeout=10,
    )
    assert {o.status for o in result_a.ena_runs} == {EnaRunRegistrationStatus.REGISTERED}
    assert {o.status for o in result_b.ena_runs} == {EnaRunRegistrationStatus.REGISTERED}
    assert result_a.study_idx == result_b.study_idx

    # One set of four fields, no duplicates minted by the race...
    field_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.prep_sample_study_field WHERE study_idx = $1",
        result_a.study_idx,
    )
    assert field_count == 4
    # ...and each run carries its values against the shared fields.
    by_run = await _library_metadata_by_run(reg["pool"], [run_a.run_accession, run_b.run_accession])
    assert by_run == {
        run_a.run_accession: {
            ENA_LIBRARY_STRATEGY_FIELD_NAME: "WGS",
            ENA_LIBRARY_SOURCE_FIELD_NAME: "GENOMIC",
            ENA_LIBRARY_LAYOUT_FIELD_NAME: "SINGLE",
        },
        run_b.run_accession: {
            ENA_LIBRARY_STRATEGY_FIELD_NAME: "WGS",
            ENA_LIBRARY_SOURCE_FIELD_NAME: "GENOMIC",
            ENA_LIBRARY_LAYOUT_FIELD_NAME: "SINGLE",
        },
    }


# ---------------------------------------------------------------------------
# Mixed-platform study groups into multiple sequencing_run / sequenced_pool rows,
# and protocol mapping is persisted.
# ---------------------------------------------------------------------------


async def test_mixed_platform_study_creates_one_run_and_pool_per_platform(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    illumina_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="ILLUMINA",
        library_strategy="AMPLICON",
    )
    nanopore_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="OXFORD_NANOPORE",
        library_strategy="WGS",
        library_source="METAGENOMIC",
    )

    result = await _register(reg, study_header=header, ena_runs=[illumina_run, nanopore_run])
    assert {o.status for o in result.ena_runs} == {EnaRunRegistrationStatus.REGISTERED}

    runs_rows = await reg["pool"].fetch(
        "SELECT idx, platform FROM qiita.sequencing_run WHERE instrument_run_id LIKE $1",
        f"{study_accession}:%",
    )
    assert len(runs_rows) == 2
    platform_by_run_idx = {r["idx"]: r["platform"] for r in runs_rows}
    assert set(platform_by_run_idx.values()) == {"illumina", "oxford_nanopore"}

    pool_rows = await reg["pool"].fetch(
        "SELECT idx, sequencing_run_idx FROM qiita.sequenced_pool"
        " WHERE sequencing_run_idx = ANY($1::bigint[])",
        list(platform_by_run_idx.keys()),
    )
    assert len(pool_rows) == 2
    pool_idx_by_run_idx = {r["sequencing_run_idx"]: r["idx"] for r in pool_rows}

    # Each run's sequenced_sample sits in the pool matching ITS platform,
    # not a shared/merged pool.
    illumina_pool_idx = pool_idx_by_run_idx[
        next(idx for idx, p in platform_by_run_idx.items() if p == "illumina")
    ]
    nanopore_pool_idx = pool_idx_by_run_idx[
        next(idx for idx, p in platform_by_run_idx.items() if p == "oxford_nanopore")
    ]
    assert illumina_pool_idx != nanopore_pool_idx

    illumina_sample = await reg["pool"].fetchrow(
        "SELECT sequenced_pool_idx FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        illumina_run.run_accession,
    )
    nanopore_sample = await reg["pool"].fetchrow(
        "SELECT sequenced_pool_idx FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        nanopore_run.run_accession,
    )
    assert illumina_sample["sequenced_pool_idx"] == illumina_pool_idx
    assert nanopore_sample["sequenced_pool_idx"] == nanopore_pool_idx

    # Protocol mapping persisted: AMPLICON/illumina -> short_read_amplicon;
    # WGS+METAGENOMIC/nanopore -> long_read_metagenomics.
    illumina_protocol = await reg["pool"].fetchval(
        "SELECT pp.name FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " JOIN qiita.prep_protocol pp ON pp.idx = ps.prep_protocol_idx"
        " WHERE ss.ena_run_accession = $1",
        illumina_run.run_accession,
    )
    nanopore_protocol = await reg["pool"].fetchval(
        "SELECT pp.name FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " JOIN qiita.prep_protocol pp ON pp.idx = ps.prep_protocol_idx"
        " WHERE ss.ena_run_accession = $1",
        nanopore_run.run_accession,
    )
    assert illumina_protocol == "short_read_amplicon"
    assert nanopore_protocol == "long_read_metagenomics"


# ---------------------------------------------------------------------------
# created_pools -- surfaces the (platform, sequenced_pool_idx, sequencing_run_idx)
# triples the batch driver needs to build one download ticket per pool.
# ---------------------------------------------------------------------------


async def test_created_pools_single_platform(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="ILLUMINA",
    )

    result = await _register(reg, study_header=header, ena_runs=[run])

    assert len(result.created_pools) == 1
    created = result.created_pools[0]
    assert created.platform == "illumina"

    pool_row = await reg["pool"].fetchrow(
        "SELECT sp.idx AS sequenced_pool_idx, sp.sequencing_run_idx"
        " FROM qiita.sequenced_pool sp"
        " JOIN qiita.sequencing_run sr ON sr.idx = sp.sequencing_run_idx"
        " WHERE sr.instrument_run_id LIKE $1",
        f"{study_accession}:%",
    )
    assert created.sequenced_pool_idx == pool_row["sequenced_pool_idx"]
    assert created.sequencing_run_idx == pool_row["sequencing_run_idx"]


async def test_created_pools_one_per_distinct_platform(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    illumina_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="ILLUMINA",
        library_strategy="AMPLICON",
    )
    nanopore_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="OXFORD_NANOPORE",
        library_strategy="WGS",
        library_source="METAGENOMIC",
    )

    result = await _register(reg, study_header=header, ena_runs=[illumina_run, nanopore_run])

    assert {c.platform for c in result.created_pools} == {"illumina", "oxford_nanopore"}
    assert len({c.sequenced_pool_idx for c in result.created_pools}) == 2
    assert len({c.sequencing_run_idx for c in result.created_pools}) == 2


async def test_created_pools_empty_when_every_run_fails(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    bad_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="CAPILLARY",
    )

    result = await _register(reg, study_header=header, ena_runs=[bad_run])

    assert result.created_pools == []


# ---------------------------------------------------------------------------
# Provenance columns persisted
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Idempotency + partial-failure semantics
# ---------------------------------------------------------------------------


async def test_reimport_is_idempotent_no_duplicates_and_runs_skipped(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )

    first = await _register(reg, study_header=header, ena_runs=[run])
    assert first.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
    first_sequenced_sample_idx = first.ena_runs[0].sequenced_sample_idx

    second = await _register(reg, study_header=header, ena_runs=[run])
    assert second.ena_runs[0].status == EnaRunRegistrationStatus.SKIPPED_ALREADY_PRESENT
    assert second.ena_runs[0].sequenced_sample_idx == first_sequenced_sample_idx

    count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        run.run_accession,
    )
    assert count == 1


async def test_registration_on_a_caller_connection_rolls_back_with_the_caller(reg):
    class _Rollback(Exception):
        pass

    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    reg["tracker"].study_accessions.append(study_accession)

    with pytest.raises(_Rollback):
        async with reg["pool"].acquire() as conn, conn.transaction():
            study_row, _created = await get_or_create_study_by_ena_accessions(
                conn,
                bioproject_accession=study_accession,
                ena_study_accession=None,
                owner_idx=reg["owner_idx"],
                created_by_idx=reg["caller_idx"],
                title=header.study_title,
            )
            result = await register_ena_study(
                conn,
                study_idx=study_row["idx"],
                study_header=header,
                ena_runs=[run],
                sample_attributes=[],
                owner_idx=reg["owner_idx"],
                caller_idx=reg["caller_idx"],
                tiers=ADMIN_EVERYWHERE,
            )
            assert result.ena_runs[0].status == EnaRunRegistrationStatus.REGISTERED
            raise _Rollback

    pool = reg["pool"]
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM qiita.study WHERE bioproject_accession = $1", study_accession
        )
        == 0
    )
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
            run.run_accession,
        )
        == 0
    )
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM qiita.sequencing_run WHERE instrument_run_id LIKE $1",
            f"{study_accession}:%",
        )
        == 0
    )
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM qiita.prep_sample_study_field WHERE display_name = $1"
            " AND study_idx = $2",
            ENA_LIBRARY_STRATEGY_FIELD_NAME,
            study_row["idx"],
        )
        == 0
    )


async def test_partial_failure_run_leaves_no_orphan_rows_and_rerun_completes(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    ok_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    bad_sample_accession = unique_accession("SAMN")
    bad_run_accession = unique_accession("SRR")
    bad_run = _run(
        run_accession=bad_run_accession,
        experiment_accession=unique_accession("SRX"),
        sample_accession=bad_sample_accession,
        study_accession=study_accession,
        # No curated protocol for this pair -- the run rolls back in its own txn.
        library_strategy="Targeted-Capture",
        library_source="GENOMIC",
        library_selection="PCR",
    )

    result = await _register(reg, study_header=header, ena_runs=[ok_run, bad_run])

    outcomes_by_accession = {o.run_accession: o for o in result.ena_runs}
    assert outcomes_by_accession[ok_run.run_accession].status == EnaRunRegistrationStatus.REGISTERED
    bad_outcome = outcomes_by_accession[bad_run.run_accession]
    assert bad_outcome.status == EnaRunRegistrationStatus.UNSUPPORTED
    assert bad_outcome.failure_reason is not None
    assert "Targeted-Capture" in bad_outcome.failure_reason
    assert "GENOMIC" in bad_outcome.failure_reason

    # No orphan sequenced_sample / prep_sample for the failed run.
    orphan_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        bad_run.run_accession,
    )
    assert orphan_count == 0

    # The per-run txn rolled back entirely -- confirm no biosample-to-study link survived.
    bts_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study bts"
        " JOIN qiita.biosample b ON b.idx = bts.biosample_idx"
        " WHERE b.ena_sample_accession = $1",
        bad_sample_accession,
    )
    assert bts_count == 0
    orphan_biosample_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample WHERE ena_sample_accession = $1",
        bad_sample_accession,
    )
    assert orphan_biosample_count == 0

    # Re-run: the ok run is skipped; the previously-bad run, re-submitted with a mappable
    # strategy, completes -- the partial failure left the identity space clean.
    fixed_run = _run(
        run_accession=bad_run_accession,
        experiment_accession=bad_run.experiment_accession,
        sample_accession=bad_sample_accession,
        study_accession=study_accession,
        library_strategy="WGS",
        library_source="GENOMIC",
    )
    rerun_result = await _register(reg, study_header=header, ena_runs=[ok_run, fixed_run])
    rerun_by_accession = {o.run_accession: o for o in rerun_result.ena_runs}
    assert (
        rerun_by_accession[ok_run.run_accession].status
        == EnaRunRegistrationStatus.SKIPPED_ALREADY_PRESENT
    )
    assert rerun_by_accession[bad_run_accession].status == EnaRunRegistrationStatus.REGISTERED

    final_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        bad_run_accession,
    )
    assert final_count == 1


async def test_pcr_selection_on_a_non_amplicon_run_fails_only_that_run(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    ok_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
    )
    pcr_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        library_strategy="OTHER",
        library_source="METAGENOMIC",
        library_selection="PCR",
    )

    result = await _register(reg, study_header=header, ena_runs=[ok_run, pcr_run])

    by_accession = {o.run_accession: o for o in result.ena_runs}
    assert by_accession[ok_run.run_accession].status == EnaRunRegistrationStatus.REGISTERED
    pcr_outcome = by_accession[pcr_run.run_accession]
    assert pcr_outcome.status == EnaRunRegistrationStatus.FAILED
    assert pcr_outcome.failure_reason is not None
    assert "PCR" in pcr_outcome.failure_reason
    orphan_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        pcr_run.run_accession,
    )
    assert orphan_count == 0


# ---------------------------------------------------------------------------
# Unmappable-platform failure isolation -- a bad `instrument_platform` fails only
# that run, never the whole study import.
# ---------------------------------------------------------------------------


async def test_unmappable_platform_run_isolated_others_registered(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    ok_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="ILLUMINA",
        library_strategy="AMPLICON",
    )
    bad_sample_accession = unique_accession("SAMN")
    bad_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=bad_sample_accession,
        study_accession=study_accession,
        # CAPILLARY has no qiita.platform counterpart.
        instrument_platform="CAPILLARY",
    )

    result = await _register(reg, study_header=header, ena_runs=[ok_run, bad_run])

    outcomes_by_accession = {o.run_accession: o for o in result.ena_runs}
    ok_outcome = outcomes_by_accession[ok_run.run_accession]
    assert ok_outcome.status == EnaRunRegistrationStatus.REGISTERED
    assert ok_outcome.sequenced_sample_idx is not None

    bad_outcome = outcomes_by_accession[bad_run.run_accession]
    assert bad_outcome.status == EnaRunRegistrationStatus.FAILED
    assert bad_outcome.failure_reason is not None
    assert "CAPILLARY" in bad_outcome.failure_reason

    # Exactly one sequencing_run / sequenced_pool -- only the good run's ILLUMINA.
    run_rows = await reg["pool"].fetch(
        "SELECT idx, platform FROM qiita.sequencing_run WHERE instrument_run_id LIKE $1",
        f"{study_accession}:%",
    )
    assert len(run_rows) == 1
    assert run_rows[0]["platform"] == "illumina"
    pool_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_pool WHERE sequencing_run_idx = $1",
        run_rows[0]["idx"],
    )
    assert pool_count == 1

    # No orphan rows for the platform-failed run -- it fails before any per-run write,
    # unlike the protocol-mapping case above.
    orphan_sequenced_sample_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        bad_run.run_accession,
    )
    assert orphan_sequenced_sample_count == 0
    orphan_biosample_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample WHERE ena_sample_accession = $1",
        bad_sample_accession,
    )
    assert orphan_biosample_count == 0
    orphan_link_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_to_study bts"
        " JOIN qiita.biosample b ON b.idx = bts.biosample_idx"
        " WHERE b.ena_sample_accession = $1",
        bad_sample_accession,
    )
    assert orphan_link_count == 0


async def test_all_unmappable_platform_study_all_failed_no_runs_or_pools(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    bad_run_1 = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="CAPILLARY",
    )
    bad_run_2 = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform=None,
    )

    result = await _register(reg, study_header=header, ena_runs=[bad_run_1, bad_run_2])

    assert {o.status for o in result.ena_runs} == {EnaRunRegistrationStatus.FAILED}
    assert {o.run_accession for o in result.ena_runs} == {
        bad_run_1.run_accession,
        bad_run_2.run_accession,
    }

    run_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequencing_run WHERE instrument_run_id LIKE $1",
        f"{study_accession}:%",
    )
    assert run_count == 0


async def test_non_public_run_isolated_others_registered(reg):
    """A suppressed run is excluded before platform mapping even runs -- given an
    unmappable `instrument_platform`, it must still come back `EXCLUDED`, not
    `FAILED`, pinning that the status check precedes platform mapping."""
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    ok_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        instrument_platform="ILLUMINA",
    )
    suppressed_sample_accession = unique_accession("SAMN")
    suppressed_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=suppressed_sample_accession,
        study_accession=study_accession,
        instrument_platform="CAPILLARY",
        status=EnaStatus.SUPPRESSED,
    )

    result = await _register(reg, study_header=header, ena_runs=[ok_run, suppressed_run])

    outcomes_by_accession = {o.run_accession: o for o in result.ena_runs}
    ok_outcome = outcomes_by_accession[ok_run.run_accession]
    assert ok_outcome.status == EnaRunRegistrationStatus.REGISTERED
    assert ok_outcome.sequenced_sample_idx is not None

    excluded_outcome = outcomes_by_accession[suppressed_run.run_accession]
    assert excluded_outcome.status == EnaRunRegistrationStatus.EXCLUDED
    # the reason leaves the accession to the outcome, so runs sharing a status group
    assert excluded_outcome.failure_reason == "run is suppressed"

    # No orphan rows for the excluded run -- it never reaches a per-run write.
    orphan_sequenced_sample_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample WHERE ena_run_accession = $1",
        suppressed_run.run_accession,
    )
    assert orphan_sequenced_sample_count == 0
    orphan_biosample_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample WHERE ena_sample_accession = $1",
        suppressed_sample_accession,
    )
    assert orphan_biosample_count == 0


async def test_all_non_public_runs_study_all_excluded_no_runs_or_pools(reg):
    study_accession = unique_ena_accession("PRJNA")
    header = _study_header(study_accession=study_accession)
    suppressed_run = _run(
        run_accession=unique_accession("SRR"),
        experiment_accession=unique_accession("SRX"),
        sample_accession=unique_accession("SAMN"),
        study_accession=study_accession,
        status=EnaStatus.SUPPRESSED,
    )

    result = await _register(reg, study_header=header, ena_runs=[suppressed_run])

    assert {o.status for o in result.ena_runs} == {EnaRunRegistrationStatus.EXCLUDED}
    assert result.created_pools == []

    run_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequencing_run WHERE instrument_run_id LIKE $1",
        f"{study_accession}:%",
    )
    assert run_count == 0

    field_count = await reg["pool"].fetchval(
        "SELECT count(*) FROM qiita.prep_sample_study_field WHERE study_idx = $1",
        result.study_idx,
    )
    assert field_count == 0
