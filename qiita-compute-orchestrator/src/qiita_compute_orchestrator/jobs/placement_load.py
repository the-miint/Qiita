"""Native job: stage one placement run's six lake tables
(`qiita_common.placement_constants`) from the placement steps' outputs, for
register-files.

Every table is staged, an empty one included (`qiita_common.placement_constants`
says why). The status tables come from the steps that give every subject contig and
every subject an outcome:

- `contig_placement_status` is `contig_place`'s `contig_status`, one row per subject
  contig;
- `genome_placement_status` has one row per subject: a MAG's from `njoin_place`'s
  `njoin_status`, a one-contig subject's (LCG, UNBINNED) from its contig's status;
- `genome_placement` is the MAG's joined placement, or the one-contig subject's
  contig placement.

The step refuses a run with a MAG that `njoin_place` gave no outcome.
"""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.assembly_constants import KIND_MAG
from qiita_common.parquet import validate_parquet_path
from qiita_common.placement_constants import (
    CAP_COMPARISON,
    CAP_DENOMINATOR,
    CAP_FRACTION,
    CONTIG_PLACEMENT_STATUS_TABLE,
    CONTIG_PLACEMENT_TABLE,
    GENOME_PLACEMENT_FILTER_TABLE,
    GENOME_PLACEMENT_STATUS_TABLE,
    GENOME_PLACEMENT_TABLE,
    JEST_FILTER_FILE,
    JEST_POST_ALPHA,
    JEST_PRE_ALPHA,
    JEST_VERSION,
    NJOIN_GAP_BASES,
    PLACEMENT_RUN_TABLE,
    PLACEMENT_TABLES,
)

from ..miint import PARQUET_OPTS_AT_REST
from ._placement import CANDIDATE_COLUMNS

YAML_STEP_NAME = "placement_load"

STAGING_DIR = "placement_staging"


class Inputs(BaseModel):
    """The placement steps' outputs; `placement_reference_idx` is the reference the
    build belongs to, recorded on every row."""

    prep_sample_idx: int
    work_ticket_idx: int
    assembly_processing_idx: int
    placement_reference_idx: int
    placements: Path
    contig_status: Path
    jest_result: Path
    njoin_placements: Path
    njoin_status: Path
    njoin_info: Path


def _stage(conn: duckdb.DuckDBPyConnection, table: str, select: str, out: Path) -> int:
    """COPY `select`'s rows to `<out>/<table>.parquet` with the table's columns in DDL
    order and type, and return the row count."""
    columns = ", ".join(
        f"CAST({name} AS {sqltype}) AS {name}" for name, sqltype in PLACEMENT_TABLES[table]
    )
    conn.execute(f"CREATE OR REPLACE TEMP TABLE staged AS SELECT {columns} FROM ({select})")
    path = validate_parquet_path(out / f"{table}.parquet")
    conn.execute(f"COPY staged TO '{path}' ({PARQUET_OPTS_AT_REST})")
    return conn.execute("SELECT count(*) FROM staged").fetchone()[0]


def _refuse_missing_outcomes(conn: duckdb.DuckDBPyConnection) -> None:
    missing_mag = conn.execute(
        "SELECT DISTINCT s.genome_idx FROM status s"
        " ANTI JOIN njoin_status n USING (genome_idx)"
        f" WHERE s.kind = '{KIND_MAG}' ORDER BY 1 LIMIT 5"
    ).fetchall()
    if missing_mag:
        raise RuntimeError(f"MAGs {[r[0] for r in missing_mag]} have no njoin_place outcome")


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    info = json.loads(inputs.njoin_info.read_text())
    out = workspace / STAGING_DIR
    # A retry stages every table again.
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir()
    # The run's key and reference, one row; every SELECT below cross joins it as `k`.
    run = "k.*"
    candidates = ", ".join(CANDIDATE_COLUMNS)
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE TEMP TABLE run_key AS SELECT ? AS prep_sample_idx, ? AS processing_idx,"
            " ? AS reference_index_idx, ? AS placer_krepp_version, ? AS reference_idx",
            [
                inputs.prep_sample_idx,
                inputs.assembly_processing_idx,
                int(info["reference_index_idx"]),
                info["placer_krepp_version"],
                inputs.placement_reference_idx,
            ],
        )
        for name, path in (
            ("status", inputs.contig_status),
            ("placements", inputs.placements),
            ("jest_filter", inputs.jest_result / JEST_FILTER_FILE),
            ("njoin_placements", inputs.njoin_placements),
            ("njoin_status", inputs.njoin_status),
        ):
            conn.execute(f"CREATE TEMP TABLE {name} AS SELECT * FROM read_parquet(?)", [str(path)])
        _refuse_missing_outcomes(conn)

        _stage(
            conn,
            CONTIG_PLACEMENT_STATUS_TABLE,
            f"SELECT {run}, feature_idx, genome_idx, kind, bp, placed, n_candidates"
            " FROM status CROSS JOIN run_key k",
            out,
        )
        _stage(
            conn,
            CONTIG_PLACEMENT_TABLE,
            f"SELECT {run}, feature_idx, {candidates} FROM placements CROSS JOIN run_key k",
            out,
        )
        _stage(
            conn,
            GENOME_PLACEMENT_FILTER_TABLE,
            f"SELECT {run}, genome_idx, feature_idx, pre_p, post_p, jest_pass"
            " FROM jest_filter CROSS JOIN run_key k",
            out,
        )
        _stage(
            conn,
            GENOME_PLACEMENT_STATUS_TABLE,
            f"""
            SELECT {run}, n.genome_idx, '{KIND_MAG}' AS kind, n.placed, n.n_contigs,
                   n.query_bp, n.cap_applied, n.jest_consensus_edge
            FROM njoin_status n CROSS JOIN run_key k
            UNION ALL
            SELECT {run}, s.genome_idx, s.kind, s.placed, 1 AS n_contigs, s.bp AS query_bp,
                   NULL AS cap_applied, NULL AS jest_consensus_edge
            FROM status s CROSS JOIN run_key k WHERE s.kind <> '{KIND_MAG}'
            """,
            out,
        )
        _stage(
            conn,
            GENOME_PLACEMENT_TABLE,
            f"""
            SELECT {run}, genome_idx, {candidates} FROM njoin_placements CROSS JOIN run_key k
            UNION ALL
            SELECT {run}, s.genome_idx, {", ".join("p." + c for c in CANDIDATE_COLUMNS)}
            FROM placements p JOIN status s USING (feature_idx) CROSS JOIN run_key k
            WHERE s.kind <> '{KIND_MAG}'
            """,
            out,
        )
        counts = conn.execute(
            "SELECT count(*), count(*) FILTER (placed), count(DISTINCT genome_idx) FROM status"
        ).fetchone()
        subjects_placed = conn.execute(
            "SELECT (SELECT count(*) FROM njoin_status WHERE placed)"
            f" + (SELECT count(*) FROM status WHERE kind <> '{KIND_MAG}' AND placed)"
        ).fetchone()[0]
        settings = {**info["place_krepp_settings"]}
        settings.update({f"njoin_{k}": v for k, v in info["njoin_place_krepp_settings"].items()})
        conn.execute(
            "CREATE TEMP TABLE run_row AS SELECT"
            f" {run}, ? AS build_label, ? AS build_krepp_version,"
            " map(?::VARCHAR[], ?::VARCHAR[]) AS place_krepp_settings, ? AS jest_version,"
            " ? AS jest_null_sha256, ? AS pre_alpha, ? AS post_alpha, ? AS cap_fraction,"
            " ? AS cap_comparison, ? AS cap_denominator, ? AS njoin_gap_bases,"
            " ? AS membership_fingerprint, ? AS work_ticket_idx, ? AS placed_at,"
            " ? AS n_subject_contigs, ? AS n_contigs_placed, ? AS n_subjects,"
            " ? AS n_subjects_placed FROM run_key k",
            [
                info["build_label"],
                info["build_krepp_version"],
                list(settings),
                list(settings.values()),
                JEST_VERSION,
                info["jest_null_sha256"],
                JEST_PRE_ALPHA,
                JEST_POST_ALPHA,
                CAP_FRACTION,
                CAP_COMPARISON,
                CAP_DENOMINATOR,
                NJOIN_GAP_BASES,
                info["membership_fingerprint"],
                inputs.work_ticket_idx,
                datetime.now(UTC),
                counts[0],
                counts[1],
                counts[2],
                subjects_placed,
            ],
        )
        _stage(conn, PLACEMENT_RUN_TABLE, "SELECT * FROM run_row", out)
    return {"placement_staging": out}
