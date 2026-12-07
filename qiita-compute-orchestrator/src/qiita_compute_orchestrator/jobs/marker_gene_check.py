"""Native job: classify the subsampled reads from nhmmer hits against the Rfam rRNA models
and write the `data_type` QC check.

Parsing nhmmer's tblout here (`_TBLOUT_LINES`, `_HIT_CTES`, `_check_option_settings`) is a
workaround for duckdb-miint#56: miint has no HMMER search, so the scan runs in a container
and hands this job a text table."""

from __future__ import annotations

import json
import re
from fractions import Fraction
from pathlib import Path
from typing import NamedTuple

from pydantic import BaseModel, TypeAdapter
from qiita_common.models import QcCheck, QcCheckResult, QcSeverity
from qiita_common.qc_metrics import (
    DATA_TYPE_THRESHOLD_KINDS,
    DataTypeMetrics,
    DataTypeThresholdKind,
    MarkerClass,
)

from ..miint import apply_duckdb_settings, duckdb_tmp_dir, open_miint_conn, resolve_duckdb_memory_gb

YAML_STEP_NAME = "verify_data_type"
QC_CHECKS_FILENAME = "qc_checks.json"

RFAM_RELEASE = "15.1"
MODEL_SHA256 = "b6f90923d3a2c3bb805a75ca7b70547d19dbdf0d445953c22a5c64b6e7497abd"
HMMER_VERSION = "3.4"
# nhmmer's `-Z` database size in Mb, fixed so an E-value cutoff means the same for every
# input. `_check_option_settings` refuses a table from a stale image that used another.
HMMER_Z_MB = "1.5"

# One accession per Rfam model in the vendored file.
CLASS_BY_ACCESSION = {
    "RF00177": MarkerClass.MARKER_16S,
    "RF01959": MarkerClass.MARKER_16S,
    "RF01960": MarkerClass.MARKER_18S,
    "RF02541": MarkerClass.MARKER_23S_28S,
    "RF02540": MarkerClass.MARKER_23S_28S,
    "RF02543": MarkerClass.MARKER_23S_28S,
    "RF00001": MarkerClass.MARKER_5S_5_8S,
    "RF00002": MarkerClass.MARKER_5S_5_8S,
}

MIN_SAMPLED_READS = 1_000
# Amplicon: under AMPLICON_MIN_CLASSIFIED of reads classified is no rRNA marker at all (ITS,
# say), not a mismatch; above it the top class must hold AMPLICON_MIN_TOP of them. Exact
# fractions so a boundary count is never decided by float rounding.
AMPLICON_MIN_CLASSIFIED = Fraction(1, 2)
AMPLICON_MIN_TOP = Fraction(9, 10)
METAGENOMIC_MAX_RRNA = Fraction(1, 20)

# A read counts toward a class when that class's hits cover at least this fraction of it.
_MIN_SPAN = Fraction(1, 2)
# A hit counts only at or below this E-value (`_CLASS_COUNTS_SQL`). A scan run with a smaller
# `-E` leaves out the hits between the two, so `_check_option_settings` refuses it.
_MAX_EVALUE = 1e-5
# The options workflows/verify-data-type/entrypoint.sh passes nhmmer. The counts assume a scan
# run with these, so a table recording any other option is refused.
_SCAN_OPTIONS = frozenset({"-o", "--tblout", "-E", "-Z", "--cpu"})

_DUCKDB_FALLBACK_MEMORY_GB = 1
_DUCKDB_THREADS = 1

# A tie goes to the class earlier in `_TIE_ORDER`.
_TIE_ORDER = list(MarkerClass)

_TBLOUT_LINES = (
    "read_csv(?, columns={'line': 'VARCHAR'}, header=false, delim='\\t', quote='', escape='')"
)

_OPTION_SETTINGS_SQL = (
    f"SELECT line FROM {_TBLOUT_LINES} WHERE starts_with(line, '# Option settings:') LIMIT 1"
)

# tblout fields: target, -, query name, query accession, hmmfrom, hmmto, alifrom, alito,
# envfrom, envto, sq len, strand, E-value, score, bias; the description after them is free text.
# `lo` and `hi` are 1-based inclusive.
_HIT_CTES = f"""
parsed AS (
    SELECT string_split_regex(trim(line), ' +') AS f FROM {_TBLOUT_LINES}
    WHERE trim(line) <> '' AND NOT starts_with(line, '#')
),
hit AS (
    SELECT f[1]::BIGINT AS sequence_idx, f[4] AS accession, m.class,
           least(f[7]::BIGINT, f[8]::BIGINT) AS lo, greatest(f[7]::BIGINT, f[8]::BIGINT) AS hi,
           f[13]::DOUBLE AS evalue, f[14]::DOUBLE AS score
    FROM parsed LEFT JOIN (
        SELECT unnest(?::VARCHAR[]) AS accession, unnest(?::VARCHAR[]) AS class
    ) AS m ON f[4] = m.accession
)
"""

_UNKNOWN_ACCESSION_SQL = (
    f"WITH {_HIT_CTES} SELECT sequence_idx, accession FROM hit WHERE class IS NULL LIMIT 1"
)

_SAMPLED_CTE = (
    "sampled AS (SELECT read_id::BIGINT AS sequence_idx, length(sequence1) AS len"
    " FROM read_fastx(?))"
)

_UNSAMPLED_HIT_SQL = (
    f"WITH {_HIT_CTES}, {_SAMPLED_CTE}"
    " SELECT sequence_idx FROM hit ANTI JOIN sampled USING (sequence_idx) LIMIT 1"
)

# Per read: the class of its best-scoring hit, then the length covered by the union of that
# class's hit intervals, merged by miint's `compress_intervals`
# (https://the-miint.github.io/duckdb-miint/alignment_analysis/#merge-overlapping-intervals).
# `lo - 1, hi` makes nhmmer's inclusive `[lo, hi]` half-open, the form `compress_intervals` merges.
_CLASS_COUNTS_SQL = f"""
WITH {_HIT_CTES},
{_SAMPLED_CTE},
kept AS (
    SELECT h.sequence_idx, h.class, h.lo, h.hi, h.score, s.len
    FROM hit h JOIN sampled s USING (sequence_idx) WHERE h.evalue <= ?
),
winner AS (
    SELECT sequence_idx, class FROM (
        SELECT sequence_idx, class, row_number() OVER (
            PARTITION BY sequence_idx ORDER BY score DESC, list_position(?::VARCHAR[], class)
        ) AS rn
        FROM kept
    ) WHERE rn = 1
)
SELECT class, count(*) FROM (
    SELECT k.sequence_idx, k.class, k.len,
           list_sum(list_transform(
               compress_intervals(k.lo - 1, k.hi), lambda i: i.stop - i.start
           )) AS covered
    FROM kept k SEMI JOIN winner w ON k.sequence_idx = w.sequence_idx AND k.class = w.class
    GROUP BY k.sequence_idx, k.class, k.len
)
WHERE covered * ? >= len * ?
GROUP BY class
"""


class Inputs(BaseModel):
    marker_sample_fasta: Path
    marker_hits: Path
    marker_model: Path
    prep_protocol: str
    prep_sample_idx: int
    work_ticket_idx: int


class Verdict(NamedTuple):
    severity: QcSeverity
    reason: str | None
    measured_value: float | None
    threshold: float | None


def _amplicon(n_sampled: int, counts: dict[MarkerClass, int]) -> Verdict:
    classified_n = sum(counts.values())
    if Fraction(classified_n, n_sampled) < AMPLICON_MIN_CLASSIFIED:
        return Verdict(
            QcSeverity.INFO,
            "no_rrna_marker",
            classified_n / n_sampled,
            float(AMPLICON_MIN_CLASSIFIED),
        )
    top = Fraction(max(counts.values()), classified_n)
    return _graded(top < AMPLICON_MIN_TOP, top, AMPLICON_MIN_TOP)


def _metagenomic(n_sampled: int, counts: dict[MarkerClass, int]) -> Verdict:
    rrna = Fraction(sum(counts.values()), n_sampled)
    return _graded(rrna >= METAGENOMIC_MAX_RRNA, rrna, METAGENOMIC_MAX_RRNA)


def _transcriptomic(n_sampled: int, counts: dict[MarkerClass, int]) -> Verdict:
    return Verdict(QcSeverity.INFO, None, None, None)


_VERDICT_RULES = {
    DataTypeThresholdKind.AMPLICON: _amplicon,
    DataTypeThresholdKind.METAGENOMIC: _metagenomic,
    DataTypeThresholdKind.TRANSCRIPTOMIC: _transcriptomic,
}


def _verdict_rule(protocol: str):
    """The verdict rule for `protocol`'s threshold kind; raises for a protocol with no
    threshold kind, or a kind with no rule."""
    kind = DATA_TYPE_THRESHOLD_KINDS.get(protocol)
    if kind is None:
        raise ValueError(f"no data-type threshold for prep_protocol {protocol!r}")
    rule = _VERDICT_RULES.get(kind)
    if rule is None:
        raise ValueError(f"no verdict rule for threshold kind {kind!r}")
    return rule


def _verdict(protocol: str, n_sampled: int, counts: dict[MarkerClass, int]) -> Verdict:
    """The data-type verdict for `protocol` from per-class read counts: `insufficient_reads`
    under `MIN_SAMPLED_READS`, else its threshold kind's rule. Raises as `_verdict_rule` does,
    whatever the counts."""
    rule = _verdict_rule(protocol)
    if n_sampled < MIN_SAMPLED_READS:
        return Verdict(QcSeverity.INFO, "insufficient_reads", None, None)
    return rule(n_sampled, counts)


def _graded(failed: bool, measured: Fraction, threshold: Fraction) -> Verdict:
    if failed:
        return Verdict(QcSeverity.FAIL, "data_type_mismatch", float(measured), float(threshold))
    return Verdict(QcSeverity.INFO, None, float(measured), float(threshold))


def _check_model(marker_model: Path) -> None:
    """`marker_model` is the sha and HMMER version the scan's image reports; refuse a stale
    SIF whose model or HMMER differs from the constants pinned here."""
    info = json.loads(marker_model.read_text())
    if info.get("model_sha256") != MODEL_SHA256:
        raise ValueError(
            f"scan used model sha256 {info.get('model_sha256')!r}, expected {MODEL_SHA256}"
        )
    if not re.match(rf"HMMER {re.escape(HMMER_VERSION)}( |$)", info.get("hmmer_version", "")):
        raise ValueError(f"scan used {info.get('hmmer_version')!r}, expected HMMER {HMMER_VERSION}")


def _check_option_settings(conn, marker_hits: Path) -> None:
    """The scan used the pinned `-Z`, an `-E` of at least `_MAX_EVALUE`, and no option outside
    `_SCAN_OPTIONS`; a stale image may not have."""
    row = conn.execute(_OPTION_SETTINGS_SQL, [str(marker_hits)]).fetchone()
    line = row[0] if row else ""
    if not re.search(rf" -Z {re.escape(HMMER_Z_MB)}( |$)", line):
        raise ValueError(f"{marker_hits} was not produced with `-Z {HMMER_Z_MB}`")
    unexpected = sorted({t for t in line.split() if t.startswith("-")} - _SCAN_OPTIONS)
    if unexpected:
        raise ValueError(
            f"{marker_hits} was produced with {unexpected}, which the scan step does not pass"
        )
    evalue = re.search(r" -E (\S+)", line)
    if evalue is None:
        raise ValueError(f"{marker_hits} was not produced with an explicit `-E`")
    if float(evalue[1]) < _MAX_EVALUE:
        raise ValueError(
            f"{marker_hits} was produced with `-E {evalue[1]}`, so it lacks the hits with an"
            f" E-value between that and the job's cutoff of {_MAX_EVALUE}"
        )


def _class_counts(conn, inputs: Inputs) -> dict[MarkerClass, int]:
    hits = str(inputs.marker_hits)
    class_map = [list(CLASS_BY_ACCESSION), [c.value for c in CLASS_BY_ACCESSION.values()]]
    unknown = conn.execute(_UNKNOWN_ACCESSION_SQL, [hits, *class_map]).fetchone()
    if unknown:
        raise ValueError(f"hit for {unknown[0]} names accession {unknown[1]}, not a known model")
    sample = str(inputs.marker_sample_fasta)
    unsampled = conn.execute(_UNSAMPLED_HIT_SQL, [hits, *class_map, sample]).fetchone()
    if unsampled:
        raise ValueError(f"{hits} has a hit for read {unsampled[0]}, which is not in {sample}")
    counts = dict.fromkeys(MarkerClass, 0)
    for name, n in conn.execute(
        _CLASS_COUNTS_SQL,
        [
            hits,
            *class_map,
            sample,
            _MAX_EVALUE,
            [c.value for c in _TIE_ORDER],
            _MIN_SPAN.denominator,
            _MIN_SPAN.numerator,
        ],
    ).fetchall():
        counts[MarkerClass(name)] = n
    return counts


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """Classify the subsampled reads and write the `data_type` QC check. Fewer than
    `MIN_SAMPLED_READS` reads grades `insufficient_reads`."""
    _verdict_rule(inputs.prep_protocol)
    _check_model(inputs.marker_model)

    workspace.mkdir(parents=True, exist_ok=True)
    memory_gb = resolve_duckdb_memory_gb(_DUCKDB_FALLBACK_MEMORY_GB, threads=_DUCKDB_THREADS)
    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=_DUCKDB_THREADS)
        _check_option_settings(conn, inputs.marker_hits)
        (n_sampled,) = conn.execute(
            "SELECT count(*) FROM read_fastx(?)", [str(inputs.marker_sample_fasta)]
        ).fetchone()
        if n_sampled == 0:
            raise ValueError(f"{inputs.marker_sample_fasta} holds no reads")
        counts = _class_counts(conn, inputs)

    metrics = DataTypeMetrics.model_validate(
        {
            "n_sampled": n_sampled,
            "counts": {
                **{cls.value: n for cls, n in counts.items()},
                "unclassified": n_sampled - sum(counts.values()),
            },
            "rfam_release": RFAM_RELEASE,
            "model_sha256": MODEL_SHA256,
        }
    )
    verdict = _verdict(inputs.prep_protocol, n_sampled, counts)
    check = QcCheckResult(
        prep_sample_idx=inputs.prep_sample_idx,
        check=QcCheck.DATA_TYPE,
        severity=verdict.severity,
        reason=verdict.reason,
        measured_value=verdict.measured_value,
        threshold=verdict.threshold,
        metrics=metrics,
    )
    out = workspace / QC_CHECKS_FILENAME
    out.write_bytes(TypeAdapter(list[QcCheckResult]).dump_json([check]))
    return {"qc_checks": out}
