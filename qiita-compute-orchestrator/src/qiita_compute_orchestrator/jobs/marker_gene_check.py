"""Native job: classify the sampled reads from nhmmer hits against the Rfam rRNA models and
write the `data_type` QC check."""

from __future__ import annotations

import json
import re
from fractions import Fraction
from pathlib import Path
from typing import NamedTuple

import pyarrow as pa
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
# Fixed so a given E-value cutoff means the same for every input; `entrypoint.sh` passes it.
HMMER_Z_MB = "1.5"

# One accession per Rfam model in the vendored file; a test ties the keys to its ACC lines.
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
_MAX_EVALUE = 1e-5

_DUCKDB_FALLBACK_MEMORY_GB = 1
_DUCKDB_THREADS = 1

# tblout fields: target, -, query name, query accession, hmmfrom, hmmto, alifrom, alito,
# envfrom, envto, sq len, strand, E-value, score, bias; the description after them is free text.
_TBLOUT_FIELDS = 15

# A tie goes to the class earlier in `_TIE_ORDER`.
_TIE_ORDER = list(MarkerClass)

_HIT_SCHEMA = pa.schema(
    [
        ("read_id", pa.string()),
        ("class", pa.string()),
        ("lo", pa.int64()),
        ("hi", pa.int64()),
        ("sq_len", pa.int64()),
        ("evalue", pa.float64()),
        ("score", pa.float64()),
    ]
)

# Per read: the class of its best-scoring hit, then the length covered by the union of that
# class's hit intervals (sorted by start, each adds what lies past the running maximum end).
# `lo` and `hi` are 1-based inclusive.
_CLASS_COUNTS_SQL = """
WITH kept AS (SELECT * FROM hit WHERE evalue <= ?),
winner AS (
    SELECT read_id, class FROM (
        SELECT read_id, class, row_number() OVER (
            PARTITION BY read_id ORDER BY score DESC, list_position(?::VARCHAR[], class)
        ) AS rn
        FROM kept
    ) WHERE rn = 1
),
spans AS (
    SELECT k.read_id, k.class, k.lo, k.hi, k.sq_len,
           max(k.hi) OVER (
               PARTITION BY k.read_id ORDER BY k.lo, k.hi
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ) AS prev_hi
    FROM kept k SEMI JOIN winner w ON k.read_id = w.read_id AND k.class = w.class
)
SELECT class, count(*) FROM (
    SELECT read_id, class, max(sq_len) AS sq_len,
           sum(greatest(0, hi - greatest(lo - 1, coalesce(prev_hi, 0)))) AS covered
    FROM spans GROUP BY read_id, class
)
WHERE covered * ? >= sq_len * ?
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


def _threshold_kind(protocol: str) -> DataTypeThresholdKind:
    kind = DATA_TYPE_THRESHOLD_KINDS.get(protocol)
    if kind is None:
        raise ValueError(f"no data-type threshold for prep_protocol {protocol!r}")
    return kind


def _verdict(protocol: str, n_sampled: int, counts: dict[MarkerClass, int]) -> Verdict:
    """The data-type verdict for `protocol` from per-class read counts; an unregistered
    protocol raises."""
    kind = _threshold_kind(protocol)
    if n_sampled < MIN_SAMPLED_READS:
        return Verdict(QcSeverity.INFO, "insufficient_reads", None, None)
    if kind is DataTypeThresholdKind.AMPLICON:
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
    if kind is DataTypeThresholdKind.METAGENOMIC:
        rrna = Fraction(sum(counts.values()), n_sampled)
        return _graded(rrna >= METAGENOMIC_MAX_RRNA, rrna, METAGENOMIC_MAX_RRNA)
    return Verdict(QcSeverity.INFO, None, None, None)


def _graded(failed: bool, measured: Fraction, threshold: Fraction) -> Verdict:
    if failed:
        return Verdict(QcSeverity.FAIL, "data_type_mismatch", float(measured), float(threshold))
    return Verdict(QcSeverity.INFO, None, float(measured), float(threshold))


def _check_model(marker_model: Path) -> None:
    """The image that ran the scan is the one the constants describe."""
    info = json.loads(marker_model.read_text())
    if info.get("model_sha256") != MODEL_SHA256:
        raise ValueError(
            f"scan used model sha256 {info.get('model_sha256')!r}, expected {MODEL_SHA256}"
        )
    if not re.match(rf"HMMER {re.escape(HMMER_VERSION)}( |$)", info.get("hmmer_version", "")):
        raise ValueError(f"scan used {info.get('hmmer_version')!r}, expected HMMER {HMMER_VERSION}")


def _parse_hits(marker_hits: Path) -> list[dict]:
    """The tblout's hit rows, keyed as `_HIT_SCHEMA`; raises on a scan that was not run with
    the pinned `-Z` or on an accession outside the class map."""
    lines = marker_hits.read_text().splitlines()
    options = next((ln.split() for ln in lines if ln.startswith("# Option settings:")), [])
    if ("-Z", HMMER_Z_MB) not in zip(options, options[1:]):
        raise ValueError(f"{marker_hits} was not produced with `-Z {HMMER_Z_MB}`")
    rows = []
    for line in lines:
        if not line.strip() or line.startswith("#"):
            continue
        f = line.split()[:_TBLOUT_FIELDS]
        marker_class = CLASS_BY_ACCESSION.get(f[3])
        if marker_class is None:
            raise ValueError(f"hit for {f[0]} names accession {f[3]}, which is not a known model")
        ali_from, ali_to = int(f[6]), int(f[7])
        rows.append(
            {
                "read_id": f[0],
                "class": marker_class.value,
                "lo": min(ali_from, ali_to),
                "hi": max(ali_from, ali_to),
                "sq_len": int(f[10]),
                "evalue": float(f[12]),
                "score": float(f[13]),
            }
        )
    return rows


def _class_counts(conn, rows) -> dict[MarkerClass, int]:
    conn.register("hit_rows", pa.Table.from_pylist(rows, schema=_HIT_SCHEMA))
    conn.execute("CREATE TABLE hit AS SELECT * FROM hit_rows")
    counts = dict.fromkeys(MarkerClass, 0)
    for name, n in conn.execute(
        _CLASS_COUNTS_SQL,
        [_MAX_EVALUE, [c.value for c in _TIE_ORDER], _MIN_SPAN.denominator, _MIN_SPAN.numerator],
    ).fetchall():
        counts[MarkerClass(name)] = n
    return counts


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """Classify the scanned sample and write the `data_type` QC check. A sample under
    `MIN_SAMPLED_READS` is scanned and graded `insufficient_reads` on purpose."""
    _threshold_kind(inputs.prep_protocol)
    _check_model(inputs.marker_model)
    rows = _parse_hits(inputs.marker_hits)

    workspace.mkdir(parents=True, exist_ok=True)
    memory_gb = resolve_duckdb_memory_gb(_DUCKDB_FALLBACK_MEMORY_GB, threads=_DUCKDB_THREADS)
    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=_DUCKDB_THREADS)
        sampled = {
            read_id
            for (read_id,) in conn.execute(
                "SELECT read_id FROM read_fastx(?)", [str(inputs.marker_sample_fasta)]
            ).fetchall()
        }
        if not sampled:
            raise ValueError(f"{inputs.marker_sample_fasta} holds no reads")
        unknown = {r["read_id"] for r in rows} - sampled
        if unknown:
            raise ValueError(
                f"hits name {len(unknown)} read(s) not in the sample, e.g. {min(unknown)}"
            )
        counts = _class_counts(conn, rows)
    n_sampled = len(sampled)

    fractions = {cls: n / n_sampled for cls, n in counts.items()}
    unclassified = (n_sampled - sum(counts.values())) / n_sampled
    dominant = max(counts, key=counts.get) if any(counts.values()) else None
    metrics = DataTypeMetrics.model_validate(
        {
            "n_sampled": n_sampled,
            "fractions": {
                **{cls.value: f for cls, f in fractions.items()},
                "unclassified": unclassified,
            },
            "dominant_class": dominant,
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
        metrics=metrics.model_dump(mode="json"),
    )
    out = workspace / QC_CHECKS_FILENAME
    out.write_bytes(TypeAdapter(list[QcCheckResult]).dump_json([check]))
    return {"qc_checks": out}
