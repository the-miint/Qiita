"""Tests for the server-side run-preflight reader (`qiita_control_plane.preflight`).

The amplicon tests pin `amplicon_samples`, the one validation the ingest CLI
(`cli/user/amplicon.py`, at submit) and the runner (checking a golay-demux
barcode_map against the pool's stored blob) share, to the CLI's rows in both
barcode orientations, and pin what both refuse.

The stored blob is the single source of truth for a sample's intake intent, and
BOTH the ingest CLI (`cli/user/pacbio.py`, at submit) and the pool-roster route (at
read-back) parse it. They call the same kl-run-preflight accessor
(`get_pacbio_sample_info`), and `test_cli_and_route_readers_agree_on_case5` is what
PINS them to each other: it fails if the two ever disagree on a protocol fact, so
the roster cannot start reporting a twist/syndna value ingest never validated.

These are also the pin on run_preflight's own schema — a dependency bump that
renames `run_pacbio_sample` / `project.human_filtering`, or reshapes
`PacbioSampleRow`, fails HERE, loudly, rather than silently nulling every PacBio
sample's protocol facts at runtime.

Built from run_preflight's own case-5 fixture (via the shared `build_case5_preflight`
fixture, the same builder the CLI and roster tests use), so the assertions are about
real sheet semantics: `pacbio_absquant` + a filled `twist_adaptor_id` +
`syndna_is_twisted == False` is the case-5 signature (syndna and lima both on).
"""

from __future__ import annotations

import argparse
import os
import sqlite3

import pytest
from qiita_common.models import BiosampleRef, StudyRef
from run_preflight.db import InputSampleIdentifiers, PlatformSampleInfo, ProjectIdentifiers

from qiita_control_plane.cli.user.amplicon import _read_amplicon_preflight_rows
from qiita_control_plane.cli.user.pacbio import _read_pacbio_preflight_rows
from qiita_control_plane.preflight import (
    _RECORD_FIELD_RENAMES,
    SHEET_TYPE_PACBIO_ABSQUANT,
    AmpliconBarcode,
    AmpliconPreflightError,
    SampleRefs,
    _ref_from_record,
    amplicon_barcode_from_blob,
    is_pacbio_sheet_type,
    pacbio_protocol_from_blob,
    sample_refs,
)
from qiita_control_plane.testing.parser import RaisingParser

# The pre-flight identifier columns whose values become ref fields
_IDENTIFIER_COLUMNS = (
    ("input_sample", "biosample_accession"),
    ("input_sample", "biosample_export_entity_id"),
    ("input_sample", "matrix_tube_id"),
    ("project", "bioproject_accession"),
    ("project", "study_export_entity_id"),
)
_BLANK_OR_PADDED_VALUES = ("", "  ", " X1", "X1\t")


@pytest.mark.parametrize(
    ("record_type", "ref_model"),
    [(InputSampleIdentifiers, BiosampleRef), (ProjectIdentifiers, StudyRef)],
)
def test__ref_from_record_fields_match_ref_fields(record_type, ref_model):
    """Tests the case where a library identifier record's fields, renamed, are
    compared to its ref's: every record field has a ref field and vice versa."""
    renamed = {_RECORD_FIELD_RENAMES.get(f, f) for f in record_type._fields}
    assert renamed == set(ref_model.model_fields)


@pytest.mark.parametrize(
    ("record", "entity", "expected"),
    [
        (
            InputSampleIdentifiers(
                biosample_accession="SAMN1",
                ena_sample_accession="ERS1",
                biosample_export_entity_id="QB1",
                matrix_tube_id="0363157924",
            ),
            "biosample",
            BiosampleRef(
                biosample_accession="SAMN1",
                ena_sample_accession="ERS1",
                export_entity_id="QB1",
                matrix_tube_id="0363157924",
            ),
        ),
        (
            ProjectIdentifiers(
                bioproject_accession="PRJNA1",
                ena_study_accession="PRJEB1",
                study_export_entity_id="QS1",
            ),
            "primary_project",
            StudyRef(
                bioproject_accession="PRJNA1", ena_study_accession="PRJEB1", export_entity_id="QS1"
            ),
        ),
    ],
)
def test__ref_from_record(record, entity, expected):
    """Tests the case where every field of a record is set: each value lands on
    the ref field of the same meaning."""
    ref = _ref_from_record(record, type(expected), sample_idx=1, entity=entity)
    assert ref == expected


def test_sample_refs():
    """Tests the case where a sample's biosample is named only by export ID and
    its projects by one or two identifiers: absent identifiers stay unset."""
    info = PlatformSampleInfo(
        sample_idx=1,
        sample_type="control blank",
        biosample=InputSampleIdentifiers(
            biosample_accession=None,
            ena_sample_accession=None,
            biosample_export_entity_id="QB1",
            matrix_tube_id=None,
        ),
        primary_project=ProjectIdentifiers(
            bioproject_accession="PRJNA1", ena_study_accession=None, study_export_entity_id="QS1"
        ),
        secondary_projects=(
            ProjectIdentifiers(
                bioproject_accession=None, ena_study_accession=None, study_export_entity_id="QS2"
            ),
            ProjectIdentifiers(
                bioproject_accession="PRJNA3", ena_study_accession=None, study_export_entity_id=None
            ),
        ),
        kind_row=None,
    )
    expected = SampleRefs(
        biosample=BiosampleRef(export_entity_id="QB1"),
        primary_project=StudyRef(bioproject_accession="PRJNA1", export_entity_id="QS1"),
        secondary_projects=(
            StudyRef(export_entity_id="QS2"),
            StudyRef(bioproject_accession="PRJNA3"),
        ),
    )
    assert sample_refs(info) == expected


def test_sample_refs_overlong_identifier(overlong_tube_id, overlong_tube_message):
    """Tests the case where a library record carries an identifier longer than its
    ref allows: the refusal names the sample, the entity and the field."""
    info = PlatformSampleInfo(
        sample_idx=7,
        sample_type="standard",
        biosample=InputSampleIdentifiers(
            biosample_accession=None,
            ena_sample_accession=None,
            biosample_export_entity_id=None,
            matrix_tube_id=overlong_tube_id,
        ),
        primary_project=ProjectIdentifiers(
            bioproject_accession="PRJNA1", ena_study_accession=None, study_export_entity_id=None
        ),
        secondary_projects=(),
        kind_row=None,
    )
    with pytest.raises(ValueError) as exc_info:
        sample_refs(info)
    assert str(exc_info.value) == f"sample_idx 7: {overlong_tube_message}"


@pytest.mark.parametrize("value", _BLANK_OR_PADDED_VALUES)
@pytest.mark.parametrize(("table", "column"), _IDENTIFIER_COLUMNS)
def test_sample_refs_never_reads_a_blank_or_padded_identifier(
    build_case5_preflight, table, column, value
):
    """Tests the case where a blank or padded value is written to an identifier
    column: the pre-flight refuses to store it, so no ref is built from one."""
    conn = sqlite3.connect(build_case5_preflight())
    try:
        with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
            conn.execute(f"UPDATE {table} SET {column} = ?", (value,))
    finally:
        conn.close()


def test_amplicon_barcode_keys_on_prepped_sample_idx(build_amplicon_preflight):
    """`str(prepped_sample_idx)` IS the sequenced_pool_item_id the amplicon composer
    assigns, so this map joins the pool's sequenced samples directly."""
    roster = amplicon_barcode_from_blob(build_amplicon_preflight().read_bytes())
    assert len(roster) == 181
    assert all(item_id.isdigit() for item_id in roster)


@pytest.mark.parametrize("barcodes_are_rc", [True, False])
def test_amplicon_barcode_carries_the_runs_orientation(build_amplicon_preflight, barcodes_are_rc):
    """Both orientations, so a reader that hard-codes either one fails."""
    db = build_amplicon_preflight(barcodes_are_rc=barcodes_are_rc)
    roster = amplicon_barcode_from_blob(db.read_bytes())
    assert {b.barcodes_are_rc for b in roster.values()} == {barcodes_are_rc}
    assert all(b.barcode for b in roster.values())


@pytest.mark.parametrize("barcodes_are_rc", [True, False])
def test_cli_and_server_amplicon_readers_agree(build_amplicon_preflight, barcodes_are_rc):
    """The CLI's submit-time rows and the runner's roster come from the same
    validator and agree sample for sample, in both orientations."""
    db = build_amplicon_preflight(barcodes_are_rc=barcodes_are_rc)
    roster = amplicon_barcode_from_blob(db.read_bytes())
    rows = _read_amplicon_preflight_rows(db.read_bytes(), db, argparse.ArgumentParser())
    assert {
        str(r.prepped_sample_idx): AmpliconBarcode(r.barcode, r.barcodes_are_rc) for r in rows
    } == roster


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        (
            "UPDATE amplicon_sample SET barcode = ''"
            " WHERE rowid = (SELECT min(rowid) FROM amplicon_sample)",
            "carries no Golay barcode",
        ),
        ("DELETE FROM amplicon_sample", "no amplicon_sample rows"),
    ],
)
def test_amplicon_samples_refuse_what_the_cli_refuses(build_amplicon_preflight, sql, message):
    """One validator for both sides: the server refuses exactly the sheets the
    CLI does, with the same message, naming the sample."""
    db = build_amplicon_preflight()
    conn = sqlite3.connect(db)
    conn.execute(sql)
    conn.commit()
    conn.close()
    with pytest.raises(AmpliconPreflightError, match=message):
        amplicon_barcode_from_blob(db.read_bytes())
    with pytest.raises(RaisingParser.Error, match=message):
        _read_amplicon_preflight_rows(db.read_bytes(), db, RaisingParser())


def test_amplicon_samples_overlong_identifier(
    build_amplicon_preflight, set_overlong_matrix_tube_ids, overlong_tube_message
):
    """Tests the case where a sample's identifier is longer than its ref allows: the
    server refuses it as pre-flight content, and the CLI with the same message."""
    db = build_amplicon_preflight()
    set_overlong_matrix_tube_ids(db)
    with pytest.raises(AmpliconPreflightError, match=overlong_tube_message):
        amplicon_barcode_from_blob(db.read_bytes())
    with pytest.raises(RaisingParser.Error, match=overlong_tube_message):
        _read_amplicon_preflight_rows(db.read_bytes(), db, RaisingParser())


def test_amplicon_samples_refuse_a_non_amplicon_preflight(build_case5_preflight):
    """A PacBio pre-flight is refused by name, not read as an empty roster."""
    with pytest.raises(AmpliconPreflightError, match="not an amplicon pre-flight"):
        amplicon_barcode_from_blob(build_case5_preflight().read_bytes())


def test_amplicon_barcode_raises_on_missing_identifier(build_amplicon_preflight):
    """Tests the case where no biosample or project carries an identifier: the
    accessor's "missing required identifier" is surfaced as `AmpliconPreflightError`
    (bad pre-flight content), not a bare `ValueError` that "not a SQLite file" also is."""
    blob = build_amplicon_preflight(populate_accessions=False).read_bytes()
    with pytest.raises(AmpliconPreflightError, match="missing required identifier"):
        amplicon_barcode_from_blob(blob)


def test_amplicon_barcode_raises_on_unreadable_blob():
    with pytest.raises((ValueError, sqlite3.DatabaseError)):
        amplicon_barcode_from_blob(b"this is not a sqlite file")


def test_pacbio_protocol_keys_on_pacbio_sample_idx(build_case5_preflight):
    """`str(pacbio_sample_idx)` IS the sequenced_pool_item_id the PacBio composer
    assigns, so this map joins the pool roster directly. NOT the barcode — that only
    locates the BAM on disk and is not unique across PacBio protocols."""
    facts = pacbio_protocol_from_blob(build_case5_preflight().read_bytes())
    assert facts, "case-5 fixture produced no PacBio rows"
    # Every key is the string form of an integer sample idx, not a `bc####` barcode.
    assert all(k.isdigit() for k in facts), sorted(facts)
    assert sorted(facts) == ["1", "2", "3"]


def test_pacbio_protocol_carries_the_case5_signature(build_case5_preflight):
    """sheet_type pacbio_absquant + twist filled + syndna_is_twisted False.
    The submit reads exactly these three to derive syndna_enabled / lima_enabled."""
    facts = pacbio_protocol_from_blob(build_case5_preflight().read_bytes())
    for idx, p in facts.items():
        assert p.sheet_type == SHEET_TYPE_PACBIO_ABSQUANT, idx
        assert p.twist_adaptor_id, f"{idx} has no twist_adaptor_id"
        assert p.syndna_is_twisted is False, idx
        # The gates the read-mask submit derives from these facts.
        assert (p.sheet_type == SHEET_TYPE_PACBIO_ABSQUANT) is True  # syndna_enabled
        assert (bool(p.twist_adaptor_id) and p.syndna_is_twisted is False) is True  # lima_enabled


def test_cli_and_route_readers_agree_on_case5(build_case5_preflight):
    """PARITY PIN. The ingest CLI validates the protocol facts at submit; the roster
    route reports them at read-back. They must be the same values, or the roster
    would gate a read-mask on facts ingest never saw. Both go through
    `get_pacbio_sample_info`; this asserts they agree field-for-field on the case-5
    fixture — including the KEY, which the rekey turned from the barcode into
    pacbio_sample_idx."""
    db = build_case5_preflight()
    rows = _read_pacbio_preflight_rows(db.read_bytes(), db, argparse.ArgumentParser())
    protocol = pacbio_protocol_from_blob(db.read_bytes())

    assert rows, "case-5 fixture produced no CLI rows"
    # The CLI's pool_item_id (str(pacbio_sample_idx)) is exactly the roster map's key.
    assert {str(r.pacbio_sample_idx) for r in rows} == set(protocol)

    for row in rows:
        key = str(row.pacbio_sample_idx)
        p = protocol[key]
        assert p.sheet_type == row.sheet_type, key
        assert p.twist_adaptor_id == row.twist_adaptor_id, key
        assert p.syndna_is_twisted == row.syndna_is_twisted, key


def test_pacbio_readers_decline_a_non_pacbio_blob(build_case5_preflight):
    """A well-formed pre-flight whose sheet_type is NOT PacBio yields {} rather than
    raising, so the roster route can probe both platforms without branching on
    exception type — and, critically, an Illumina pool never pays for a PacBio read.

    Uses a real pre-flight with its sheet_type swapped (rather than an empty SQLite):
    `load_db_bytes` applies run_preflight's schema patches on load, so a schema-less
    database is not a "non-PacBio blob" — it is an unloadable one."""
    db = build_case5_preflight(sheet_type="bclconvert")
    assert pacbio_protocol_from_blob(db.read_bytes()) == {}


def test_pacbio_protocol_raises_on_an_unreadable_blob():
    """An unreadable blob PROPAGATES: the roster route degrades it to "unknown" and
    warns; the CLI fails fast. Neither is served by swallowing it here.

    Input lacking the SQLite file header is rejected as `ValueError` before any
    deserialize; a blob that carries the header but is truncated raises
    `sqlite3.DatabaseError`. Both callers catch the pair."""
    with pytest.raises(ValueError):
        pacbio_protocol_from_blob(b"this is not a sqlite file")


@pytest.mark.parametrize(
    "sheet_type,expected",
    [
        ("pacbio_absquant", True),
        ("pacbio_metag", True),
        ("bclconvert", False),
        ("", False),
        (None, False),
    ],
)
def test_is_pacbio_sheet_type(sheet_type, expected):
    assert is_pacbio_sheet_type(sheet_type) is expected


def test_an_unreadable_blob_raises_rather_than_looking_non_pacbio(build_case5_preflight):
    """REGRESSION. `run_sheet_type` must not degrade an unreadable blob to None.

    If it did, `pacbio_protocol_by_sample_idx` would return {} — indistinguishable from
    "this blob is not PacBio" — and the consequences run all the way to the compute:
    the roster reports sheet_type null, `submit-host-filter-pool` takes the Illumina
    branch, and every ticket is written `lima_enabled: false, syndna_enabled: false`.
    A case-5 pool would be masked with no lima and no syndna, and its spike-in count
    would be structurally zero — the exact failure the chain's step order prevents,
    reintroduced through the error path.

    So: a CORRUPT blob raises, while a well-formed NON-PacBio blob still returns {}.
    Those two must never collapse into the same answer."""
    corrupt = build_case5_preflight().read_bytes()[:512] + b"\x00" * 64
    with pytest.raises(sqlite3.DatabaseError):
        pacbio_protocol_from_blob(corrupt)

    # ...and the benign case is unchanged: a real, readable, non-PacBio sheet is {}.
    assert (
        pacbio_protocol_from_blob(build_case5_preflight(sheet_type="bclconvert").read_bytes()) == {}
    )


# ---------------------------------------------------------------------------
# control_samples — the ONLY new I/O in the backfill path
# ---------------------------------------------------------------------------


def test_control_samples_reads_is_control_off_the_input_sample_row(build_case5_preflight):
    """Controls come from `input_sample.project_idx IS NULL` — run_preflight's own
    definition of `is_control` — and their accession is read off that SAME row.

    The tempting alternative is to take the names from
    `get_input_sample_project_info` and resolve each to an accession via
    `lookup_input_samples_by_name`. That is BROKEN: the first returns
    `input_sample.sample_name`, the second matches the `prepped_sample_name` view
    (the prep-level EFFECTIVE name, `COALESCE(prepped, input)`). A control whose
    prep overrides its name resolves to zero matches and is silently skipped — and
    a missed blank is handled as an ordinary sample. Hence the
    single-row read; this test is the pin on it.
    """
    from qiita_control_plane.preflight import control_samples, open_blob

    blob = build_case5_preflight().read_bytes()
    with open_blob(blob) as conn:
        found = control_samples(conn)
        # Ground truth, straight from the definition.
        expected = {
            row[0]
            for row in conn.execute(
                "SELECT biosample_accession FROM input_sample WHERE project_idx IS NULL"
            ).fetchall()
            if row[0]
        }

    assert found.accessions == expected
    assert found.unusable == 0
    # And it must not sweep up the non-controls.
    with open_blob(blob) as conn:
        non_control = conn.execute(
            "SELECT count(*) FROM input_sample WHERE project_idx IS NOT NULL"
        ).fetchone()[0]
    assert non_control > 0, "fixture must contain real samples, or this proves nothing"


def test_control_samples_counts_a_control_with_no_accession_rather_than_dropping_it(
    build_case5_preflight,
):
    """A blank the pre-flight KNOWS about but that carries no biosample accession
    cannot be joined to a qiita.biosample — but it must be COUNTED, not silently
    dropped, because it is handled as an ordinary sample, and the
    operator needs to know that was an accession problem and not a curation one."""
    import sqlite3 as _sqlite3

    from qiita_control_plane.preflight import control_samples, open_blob

    db = build_case5_preflight()
    conn = _sqlite3.connect(db)
    # Force one control (or, if the fixture has none, one sample) to be an
    # accession-less blank.
    conn.execute("UPDATE input_sample SET project_idx = NULL, biosample_accession = NULL")
    conn.commit()
    conn.close()

    with open_blob(db.read_bytes()) as c:
        found = control_samples(c)

    assert found.accessions == set()
    assert found.unusable > 0


@pytest.mark.parametrize(
    ("kind", "message"),
    [
        ("missing", "does not exist"),
        ("directory", "is not a regular file"),
        ("empty-file", "is empty"),
    ],
)
def test_read_preflight_blob_refuses_an_unusable_path(tmp_path, kind, message):
    """Tests the cases where --preflight-blob names a missing path, a directory or
    an empty file: the read exits through the parser with a message naming the path."""
    from qiita_control_plane.cli.user._helpers import _read_preflight_blob

    path = tmp_path
    if kind == "missing":
        path = tmp_path / "absent.db"
    elif kind == "empty-file":
        path = tmp_path / "empty.db"
        path.write_bytes(b"")
    with pytest.raises(RaisingParser.Error, match=f"--preflight-blob {path} {message}"):
        _read_preflight_blob(path, RaisingParser(), flag="--preflight-blob")


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads through any permission bits")
@pytest.mark.parametrize("locked", ["file", "parent"])
def test_read_preflight_blob_names_a_permission_failure(tmp_path, locked):
    """Tests the cases where the pre-flight file, or the directory holding it, cannot
    be read: the message says permission was denied, not that the path is not a
    regular file."""
    from qiita_control_plane.cli.user._helpers import _read_preflight_blob

    parent = tmp_path / "shared"
    parent.mkdir()
    path = parent / "preflight.db"
    path.write_bytes(b"SQLite format 3\x00")
    target = path if locked == "file" else parent
    target.chmod(0)
    try:
        with pytest.raises(RaisingParser.Error, match="cannot read: Permission denied"):
            _read_preflight_blob(path, RaisingParser(), flag="--preflight-blob")
    finally:
        target.chmod(0o700)
