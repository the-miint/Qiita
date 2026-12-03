"""Reading per-sample facts back out of a stored run-preflight SQLite blob.

The blob is stored raw on `sequenced_pool.run_preflight_blob` and is the SINGLE
SOURCE OF TRUTH for a sample's intake intent — nothing is copied into a
sequenced_sample column. The pool-roster route therefore parses it server-side to
surface those facts on the roster, which is where `submit-host-filter-pool` reads
them to derive each sample's read-mask gates.

What lives here is PROTOCOL facts (`PacbioProtocol`: sheet_type /
twist_adaptor_id / syndna_is_twisted) — library-prep truths about how the sample
was built, which drive `lima_enabled` / `syndna_enabled` — and the amplicon demux
roster (`amplicon_samples`, `AmpliconBarcode`): each sample's Golay barcode, which
the runner checks a golay-demux submission's `barcode_map` against. `host_filter_enabled` is
deliberately NOT among them: a sample's host is a property of the sample, resolved
from its own `host_taxon_id` metadata, not of the project it was booked under.

The CONTROL reader (`control_samples`) is the one host-filter-adjacent thing here:
a blank is a prep fact (there was nothing in the well), not a policy one.

The PacBio facts come from kl-run-preflight's own `get_pacbio_sample_info` — the
same accessor `cli/user/pacbio.py::_read_pacbio_preflight_rows` uses at ingest, so
the values the roster reports are the values ingest validated. A parity test pins
the two readers to each other (`tests/test_preflight.py`).
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, NamedTuple

from pydantic import ValidationError
from qiita_common.models import BiosampleRef, StudyRef

if TYPE_CHECKING:
    from run_preflight.db import PlatformSampleInfo

# Library record fields whose ref field has another name
_RECORD_FIELD_RENAMES = {
    "biosample_export_entity_id": "export_entity_id",
    "study_export_entity_id": "export_entity_id",
}

# Sheet types the PacBio path recognizes. `pacbio_absquant` is the absolute-
# quantification protocol — the one that carries SynDNA spike-ins. The ingest CLI
# imports this constant rather than re-spelling the literal, so the sheet type has
# one spelling across the client and the server.
SHEET_TYPE_PACBIO_ABSQUANT = "pacbio_absquant"
_PACBIO_SHEET_PREFIX = "pacbio"


@dataclass(frozen=True, slots=True)
class PacbioProtocol:
    """The per-sample PacBio PREP facts the read-mask submit derives its gates from.

    `sheet_type` is run-level (a pre-flight carries exactly one), so one pre-flight
    is one protocol; it is repeated per sample so a caller holding a single roster
    row needs no second lookup.

    The read-mask gates, for reference (derived by the submit, not here — this
    module reports facts, not policy):
        syndna_enabled = sheet_type == 'pacbio_absquant'
        lima_enabled   = twist_adaptor_id filled AND syndna_is_twisted is False

    Host-filtering is deliberately NOT a field here: it is resolved from the
    sample's own metadata, not from the pre-flight.
    """

    sheet_type: str
    twist_adaptor_id: str | None
    syndna_is_twisted: bool | None


class SampleRefs(NamedTuple):
    """A pre-flight sample's biosample and studies, each named by every identifier
    the pre-flight holds for it."""

    biosample: BiosampleRef
    primary_project: StudyRef
    secondary_projects: tuple[StudyRef, ...]


def ref_from_record[RefT: (BiosampleRef, StudyRef)](
    record: NamedTuple, ref_model: type[RefT], *, entity: str
) -> RefT:
    """Build `ref_model` from a kl-run-preflight identifier record.

    RAISES `ValueError` naming the entity and each refused field when the record
    holds a value that the ref refuses.
    """
    fields = {_RECORD_FIELD_RENAMES.get(k, k): v for k, v in record._asdict().items()}
    try:
        ref = ref_model(**fields)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(map(str, error['loc']))}: {error['msg']}" for error in exc.errors()
        )
        raise ValueError(f"{entity} {problems}") from exc
    return ref


def sample_refs(info: PlatformSampleInfo) -> SampleRefs:
    """The refs for one sample read by a kl-run-preflight platform reader.

    RAISES `ValueError` when an identifier holds a value that its ref refuses.
    """
    # Prefix any refusal with the sample's idx
    try:
        biosample = ref_from_record(info.biosample, BiosampleRef, entity="biosample")
        primary_project = ref_from_record(info.primary_project, StudyRef, entity="primary_project")
        secondary_projects = tuple(
            ref_from_record(p, StudyRef, entity="secondary_projects")
            for p in info.secondary_projects
        )
    except ValueError as exc:
        raise ValueError(f"sample_idx {info.sample_idx}: {exc}") from exc
    refs = SampleRefs(biosample, primary_project, secondary_projects)
    return refs


def is_pacbio_sheet_type(sheet_type: str | None) -> bool:
    return bool(sheet_type) and sheet_type.startswith(_PACBIO_SHEET_PREFIX)


@contextmanager
def open_blob(blob: bytes) -> Iterator[sqlite3.Connection]:
    """Open a stored pre-flight blob as a run_preflight sqlite3 connection.

    `load_db_bytes` deserializes into a detached in-memory database and applies any
    pending schema patches there. The run_preflight import is lazy and local so the
    git-pinned dependency loads only on this path.

    RAISES `ValueError` when `blob` is not a SQLite database at all or was written
    against a newer pre-flight schema than this deployment ships, and
    `sqlite3.DatabaseError` when it carries the header but is unreadable.
    """
    from run_preflight import load_db_bytes  # noqa: PLC0415

    conn = load_db_bytes(blob)
    try:
        yield conn
    finally:
        conn.close()


def run_sheet_type(conn: sqlite3.Connection) -> str | None:
    """The pre-flight's run-level sheet_type; None only when the run RECORDS none.

    Used to route a blob to the Illumina or the PacBio reader. `get_run_legacy_format`
    takes a CURSOR (not a connection) and returns `(legacy_format_idx, sheet_type,
    version)`; `get_single_run_idx` takes the connection. Mismatching the two is an
    AttributeError deep inside run_preflight, not a clean failure — hence the explicit
    `.cursor()`.

    RAISES on an unreadable or internally inconsistent blob — it does NOT degrade to
    None. The distinction is load-bearing, and swallowing it caused a real bug: a
    caller cannot tell "this blob says it is not PacBio" from "this blob could not be
    read", and every caller treats the first as `{}` (no PacBio facts). A PacBio pool
    whose blob failed to parse would therefore present as a NON-PacBio pool — the
    roster would report `sheet_type: null`, `submit-host-filter-pool` would take the
    Illumina branch, and every ticket would be written `lima_enabled: false,
    syndna_enabled: false`. That is a case-5 pool masked with no lima and no syndna,
    whose spike-in count is then structurally zero: precisely the failure this chain's
    step order exists to prevent, reintroduced silently through the error path.

    `IndexError` / `TypeError` mean run_preflight's return shape drifted under a
    dependency bump — a broken contract, not a missing sheet type — so they are
    re-raised as ValueError rather than mistaken for "no sheet type".
    """
    from run_preflight.db import get_run_legacy_format, get_single_run_idx  # noqa: PLC0415

    try:
        run_idx = get_single_run_idx(conn)
        row = get_run_legacy_format(conn.cursor(), run_idx)
    except (IndexError, TypeError) as exc:
        raise ValueError(
            f"run_preflight returned an unexpected shape for the run's legacy format "
            f"({type(exc).__name__}: {exc}); the pinned run_preflight may have drifted"
        ) from exc
    return None if row is None else row[1]


def pacbio_protocol_by_sample_idx(conn: sqlite3.Connection) -> dict[str, PacbioProtocol]:
    """Map each PacBio sample's `pacbio_sample_idx` to its protocol facts.

    Keyed on `str(pacbio_sample_idx)` because THAT is the `sequenced_pool_item_id`
    the PacBio composer assigns (see `cli/user/pacbio.py` — the barcode is only the
    BAM-locating key, and it is not unique across PacBio protocols), so this map
    joins the pool roster directly. The Illumina analog keys on
    `str(illumina_sample_idx)`.

    Returns `{}` when the blob is not a PacBio pre-flight, so a caller can probe
    both readers without branching on the exception type. Propagates
    `sqlite3.DatabaseError` / `ValueError` for an unreadable or internally
    inconsistent blob — the roster route degrades that to "unknown", the CLI fails
    fast.
    """
    from run_preflight.db import get_pacbio_sample_info  # noqa: PLC0415

    sheet_type = run_sheet_type(conn)
    if not is_pacbio_sheet_type(sheet_type):
        return {}
    return {
        str(info.sample_idx): PacbioProtocol(
            # Run-level, stamped onto every row: there is no per-sample sheet_type.
            sheet_type=sheet_type,
            twist_adaptor_id=info.kind_row.twist_adaptor_id or None,
            # Already coerced to bool | None by the accessor.
            syndna_is_twisted=info.kind_row.syndna_is_twisted,
        )
        for info in get_pacbio_sample_info(conn)
    }


def pacbio_protocol_from_blob(blob: bytes) -> dict[str, PacbioProtocol]:
    """`pacbio_protocol_by_sample_idx` over a stored blob."""
    with open_blob(blob) as conn:
        return pacbio_protocol_by_sample_idx(conn)


class AmpliconPreflightError(ValueError):
    """An amplicon pre-flight that cannot supply a demux roster: not an amplicon
    sheet, no samples, or a sample missing its barcode or an identifier. The
    message names the sample by `prepped_sample_idx`, its id on the sheet."""


@dataclass(frozen=True, slots=True)
class AmpliconSample:
    """One amplicon pre-flight sample, validated for a golay-demux submission."""

    prepped_sample_idx: int
    barcode: str
    # Run-level in the pre-flight (inferred from the primer), stamped per row.
    barcodes_are_rc: bool
    refs: SampleRefs


def amplicon_samples(conn: sqlite3.Connection) -> list[AmpliconSample]:
    """Every amplicon sample in the pre-flight, refusing one that cannot be
    demultiplexed or registered.

    THE validation of an amplicon pre-flight: the ingest CLI runs it before
    submitting (`cli/user/amplicon.py::_read_amplicon_preflight_rows`) and the
    runner runs it on the pool's stored blob when it verifies the submitted
    `barcode_map` (`runner/_read_ingest.py`), so the two cannot accept different
    sheets. Reads kl-run-preflight's own `get_amplicon_sample_info`.

    Identifiers are required even though the roster itself uses only the barcode:
    `get_amplicon_sample_info` refuses a biosample or project with none, and such
    a sample cannot be registered anyway, so the barcode lookup asks for the same
    identified pre-flight the submission does.

    RAISES `AmpliconPreflightError` for a non-amplicon sheet, an empty sample set,
    a sample with an empty or NULL barcode, or a sample with an identifier that its
    ref refuses — the accessor's "missing required identifier" is re-raised as
    this type too, so a pre-flight whose CONTENT cannot supply a roster is one
    exception kind.
    `sqlite3.DatabaseError` / `ValueError` still surface for a pre-flight that
    cannot be READ (an unreadable blob, or `run_sheet_type`'s dependency-drift
    `ValueError`) — a different failure the caller maps differently.
    """
    from run_preflight.db import SHEET_TYPE_AMPLICON, get_amplicon_sample_info  # noqa: PLC0415

    sheet_type = run_sheet_type(conn)
    if sheet_type != SHEET_TYPE_AMPLICON:
        raise AmpliconPreflightError(f"not an amplicon pre-flight (sheet_type {sheet_type!r})")
    try:
        infos = get_amplicon_sample_info(conn)
    except ValueError as exc:
        # The accessor refuses an entity with no identifier.
        # run_sheet_type already confirmed a readable amplicon sheet above, so a
        # ValueError here is about the sheet's CONTENT, not its readability —
        # re-raise it as the pre-flight-content error it is (this class's contract),
        # so a caller maps it with the other content failures.
        raise AmpliconPreflightError(str(exc)) from exc
    if not infos:
        raise AmpliconPreflightError(
            "no amplicon_sample rows; a golay-demux submission needs at least"
            " one sample to demultiplex"
        )
    samples: list[AmpliconSample] = []
    for info in infos:
        row = info.kind_row
        if not row.barcode:
            raise AmpliconPreflightError(
                f"prepped_sample_idx {info.sample_idx} carries no Golay barcode; a sample"
                " cannot be demultiplexed without it"
            )
        try:
            refs = sample_refs(info)
        except ValueError as exc:
            raise AmpliconPreflightError(str(exc)) from exc
        samples.append(
            AmpliconSample(
                prepped_sample_idx=info.sample_idx,
                barcode=row.barcode,
                barcodes_are_rc=bool(row.barcodes_are_rc),
                refs=refs,
            )
        )
    return samples


@dataclass(frozen=True, slots=True)
class AmpliconBarcode:
    """One sample's golay-demux roster facts: its Golay barcode and whether the
    run's barcodes are reverse-complemented."""

    barcode: str
    barcodes_are_rc: bool


def amplicon_barcode_by_item_id(conn: sqlite3.Connection) -> dict[str, AmpliconBarcode]:
    """Map each amplicon sample's `sequenced_pool_item_id` to its barcode facts.

    Keyed on `str(prepped_sample_idx)` because THAT is the `sequenced_pool_item_id`
    the amplicon composer assigns (see `cli/user/amplicon.py`), so it joins a
    pool's sequenced samples directly; the runner makes that join to rebuild the
    `{prep_sample_idx, barcode, barcodes_are_rc}` roster golay-demux consumes.
    Validates through `amplicon_samples`, so it refuses (never returns `{}` for)
    a sheet the submission would refuse.
    """
    return {
        str(sample.prepped_sample_idx): AmpliconBarcode(
            barcode=sample.barcode, barcodes_are_rc=sample.barcodes_are_rc
        )
        for sample in amplicon_samples(conn)
    }


def amplicon_barcode_from_blob(blob: bytes) -> dict[str, AmpliconBarcode]:
    """`amplicon_barcode_by_item_id` over a stored blob. RAISES as that does,
    plus `ValueError` / `sqlite3.DatabaseError` (via `open_blob`) for a blob that
    is not a readable pre-flight."""
    with open_blob(blob) as conn:
        return amplicon_barcode_by_item_id(conn)


class ControlSamples(NamedTuple):
    """The run's control (blank) samples, split by whether we can identify them.

    `accessions` are the controls we can join to a `qiita.biosample`.
    `unusable` counts controls the pre-flight KNOWS are blanks but that carry no
    biosample accession — surfaced rather than dropped, because a missed blank
    is handled as an ordinary biosample, and "the pre-flight said blank but we
    couldn't match it" is a very different problem from "this sample's metadata
    needs curating."
    """

    accessions: set[str]
    unusable: int


def control_samples(conn: sqlite3.Connection) -> ControlSamples:
    """Return the run's CONTROL samples (blanks), keyed by biosample accession.

    A control is a sample with no project of its own — `input_sample.project_idx
    IS NULL`. That is run_preflight's own definition (see
    `db.get_input_sample_project_info`, whose `is_control` is exactly this
    predicate), and it is the one we use.

    Deliberately NOT derived from either of the two tempting proxies:

      * the sample's NAME. Controls are conventionally named `BLANK.*`, and on
        the live data 650 of 652 are — but a naming convention is not a fact, and
        the two that aren't would be silently mis-depleted.
      * a non-empty `secondary_projects`. Controls carry one secondary
        per non-primary plate project, so "has secondaries" implies control — but
        NOT the converse: a blank on a plate with a SINGLE project has no
        secondaries at all, and would read as a normal sample.

    Reads `input_sample` directly, which is a known smell (the reader should own
    its schema — there are open issues to give run_preflight the accessors this
    path wants). It is done here on purpose, because the accessor route is WRONG:
    `get_input_sample_project_info` returns `input_sample.sample_name`, while
    `lookup_input_samples_by_name` matches the `prepped_sample_name` view — the
    prep-level EFFECTIVE name (`COALESCE(prepped.sample_name, input.sample_name)`).
    The two are different columns, so a control whose prep carries an override
    name resolves to zero matches and would be silently skipped. `project_idx`
    and `biosample_accession` are columns on the SAME row, so reading them
    together removes the join, the lossy key, and the failure mode at once.
    """
    rows = conn.execute(
        "SELECT biosample_accession FROM input_sample WHERE project_idx IS NULL"
    ).fetchall()
    accessions = {r[0] for r in rows if r[0]}
    return ControlSamples(accessions=accessions, unusable=len(rows) - len(accessions))


def control_samples_from_blob(blob: bytes) -> ControlSamples:
    """`control_samples` over a stored blob."""
    with open_blob(blob) as conn:
        return control_samples(conn)
