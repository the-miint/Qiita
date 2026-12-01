"""Repository reads and writes for qiita.prep_sample_qc_check and the qiita.qc_verdict view."""

from typing import Any

import asyncpg
from qiita_common.models import QcCheck, QcCheckResult
from qiita_common.qc_metrics import DataTypeMetrics, MarkerClass

from . import require_transaction

_CHECK_COLUMNS = (
    "check",
    "severity",
    "reason",
    "mask_idx",
    "alignment_idx",
    "measured_value",
    "threshold",
    "work_ticket_idx",
    "created_at",
    "state",
    "invalidated_at",
    "invalidation_reason",
)
_METRIC_COLUMNS = (
    "n_sampled",
    *(f"{c}_fraction" for c in MarkerClass),
    "unclassified_fraction",
    "dominant_class",
    "rfam_release",
    "model_sha256",
)


def _data_type_metric(row: asyncpg.Record) -> dict[str, Any] | None:
    if row["n_sampled"] is None:
        return None
    return {
        "n_sampled": row["n_sampled"],
        "fractions": {
            **{c.value: row[f"{c}_fraction"] for c in MarkerClass},
            "unclassified": row["unclassified_fraction"],
        },
        "dominant_class": row["dominant_class"],
        "rfam_release": row["rfam_release"],
        "model_sha256": row["model_sha256"],
    }


async def fetch_qc_checks_by_prep_sample_idx(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, prep_sample_idx: int
) -> list[dict[str, Any]]:
    """Return every check row for the prep_sample, invalidated ones included; a `data_type`
    row carries its metrics as `data_type_metric`, the rest None."""
    rows = await pool_or_conn.fetch(
        f"SELECT {', '.join(f'c."{col}"' for col in _CHECK_COLUMNS)},"
        f"       {', '.join(f'm.{col}' for col in _METRIC_COLUMNS)}"
        "  FROM qiita.prep_sample_qc_check c"
        "  LEFT JOIN qiita.prep_sample_data_type_metric m ON m.qc_check_idx = c.idx"
        ' WHERE c.prep_sample_idx = $1 ORDER BY c."check", c.idx',
        prep_sample_idx,
    )
    return [
        {**{col: r[col] for col in _CHECK_COLUMNS}, "data_type_metric": _data_type_metric(r)}
        for r in rows
    ]


async def fetch_qc_verdict_by_prep_sample_idx(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, prep_sample_idx: int
) -> asyncpg.Record | None:
    """Return the prep_sample's `qc_verdict` row, or None when no row counts."""
    return await pool_or_conn.fetchrow(
        'SELECT severity, "check" FROM qiita.qc_verdict WHERE prep_sample_idx = $1',
        prep_sample_idx,
    )


async def upsert_qc_checks(
    conn: asyncpg.Connection,
    *,
    work_ticket_idx: int,
    mask_idx: int | None,
    alignment_idx: int | None,
    checks: list[QcCheckResult],
) -> int:
    """Upsert one row per check under the producer; a re-run resets its row to `current`
    and replaces the `data_type` check's metric row. Raises, writing nothing, when a
    `data_type` check has no metrics or another check has some."""
    require_transaction(conn)
    for c in checks:
        if c.check is QcCheck.DATA_TYPE and c.metrics is None:
            raise ValueError(f"{c.check}: metrics are required")
        if c.check is not QcCheck.DATA_TYPE and c.metrics is not None:
            raise ValueError(f"{c.check}: metrics are not accepted for this check")
    rows = await conn.fetch(
        "INSERT INTO qiita.prep_sample_qc_check"
        ' (prep_sample_idx, "check", severity, reason, measured_value, threshold,'
        "  mask_idx, alignment_idx, work_ticket_idx)"
        " SELECT p, c, s, r, m, t, $7, $8, $9"
        "   FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[],"
        "               $5::float8[], $6::float8[]) AS u(p, c, s, r, m, t)"
        ' ON CONFLICT (prep_sample_idx, "check", mask_idx, alignment_idx) DO UPDATE SET'
        "  severity = EXCLUDED.severity, reason = EXCLUDED.reason,"
        "  measured_value = EXCLUDED.measured_value, threshold = EXCLUDED.threshold,"
        "  work_ticket_idx = EXCLUDED.work_ticket_idx, created_at = now(),"
        "  state = DEFAULT, invalidated_at = NULL, invalidated_by_idx = NULL,"
        "  invalidation_reason = NULL"
        ' RETURNING "check", idx',
        [c.prep_sample_idx for c in checks],
        [str(c.check) for c in checks],
        [str(c.severity) for c in checks],
        [c.reason for c in checks],
        [c.measured_value for c in checks],
        [c.threshold for c in checks],
        mask_idx,
        alignment_idx,
        work_ticket_idx,
    )
    idx_by_check = {r["check"]: r["idx"] for r in rows}
    for c in checks:
        if c.metrics is not None:
            await _upsert_data_type_metric(conn, idx_by_check[c.check], c.metrics)
    return len(checks)


async def _upsert_data_type_metric(
    conn: asyncpg.Connection, qc_check_idx: int, metrics: DataTypeMetrics
) -> None:
    columns = {
        "n_sampled": metrics.n_sampled,
        **{f"{c}_fraction": getattr(metrics.fractions, c) for c in MarkerClass},
        "unclassified_fraction": metrics.fractions.unclassified,
        "dominant_class": metrics.dominant_class,
        "rfam_release": metrics.rfam_release,
        "model_sha256": metrics.model_sha256,
    }
    names = ", ".join(columns)
    placeholders = ", ".join(f"${i}" for i in range(2, len(columns) + 2))
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns)
    await conn.execute(
        f"INSERT INTO qiita.prep_sample_data_type_metric (qc_check_idx, {names})"
        f" VALUES ($1, {placeholders})"
        f" ON CONFLICT (qc_check_idx) DO UPDATE SET {updates}",
        qc_check_idx,
        *columns.values(),
    )
