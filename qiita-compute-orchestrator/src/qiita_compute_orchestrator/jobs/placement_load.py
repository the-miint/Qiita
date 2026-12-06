"""Native job: stage one placement run's six lake tables
(`qiita_common.placement_constants`) from the placement steps' outputs, for
register-files.

Every row is keyed by the prep_sample and the placement's own processing_idx
(`placement_processing_idx`, minted by the control plane). Every table is staged, an
empty one included (`qiita_common.placement_constants` says why). The status tables
come from the steps that give every subject contig and every subject an outcome:

- `placement_contig_status` is `contig_place`'s `contig_status`, one row per subject
  contig;
- `placement_genome_status` has one row per subject: a MAG's from `njoin_place`'s
  `njoin_status`, a one-contig subject's (LCG, UNBINNED) from its contig's status;
- `placement_genome` is the MAG's joined placement, or the one-contig subject's
  contig placement.

The step refuses a run with a MAG that `njoin_place` gave no outcome, and one whose
steps recorded other settings than the placement was minted for
(`_placement.require_recorded_as_minted`).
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
    JEST_FILTER_FILE,
    PLACEMENT_CONTIG_STATUS_TABLE,
    PLACEMENT_CONTIG_TABLE,
    PLACEMENT_GENOME_FILTER_TABLE,
    PLACEMENT_GENOME_STATUS_TABLE,
    PLACEMENT_GENOME_TABLE,
    PLACEMENT_RUN_TABLE,
    PLACEMENT_TABLES,
)

from ..miint import PARQUET_OPTS_AT_REST
from ._placement import CANDIDATE_COLUMNS, NJOIN_PLACE_SETTINGS, require_recorded_as_minted

YAML_STEP_NAME = "placement_load"

STAGING_DIR = "placement_staging"


class Inputs(BaseModel):
    """The placement steps' outputs; `placement_processing_idx` and the settings
    (`_placement.NJOIN_PLACE_SETTINGS`) are the control plane's mint;
    `placement_reference_idx` is the reference the build belongs to, recorded on
    `placement_run`."""

    prep_sample_idx: int
    work_ticket_idx: int
    assembly_processing_idx: int
    placement_processing_idx: int
    placer_version: str
    jest_version: str
    jest_pre_alpha: float
    jest_post_alpha: float
    njoin_gap_bases: int
    placement_reference_idx: int
    placements: Path
    contig_status: Path
    jest_result: Path
    njoin_placements: Path
    njoin_status: Path
    njoin_info: Path


def _stage(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    select: str,
    out: Path,
    params: list | None = None,
) -> int:
    """COPY `select`'s rows (`params` bound) to `<out>/<table>.parquet` with the table's
    columns in DDL order and type, and return the row count."""
    columns = ", ".join(
        f"CAST({name} AS {sqltype}) AS {name}" for name, sqltype in PLACEMENT_TABLES[table]
    )
    conn.execute(f"CREATE OR REPLACE TEMP TABLE staged AS SELECT {columns} FROM ({select})", params)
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
    require_recorded_as_minted(info, inputs, NJOIN_PLACE_SETTINGS, by="the placement steps")
    out = workspace / STAGING_DIR
    # A retry stages every table again.
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir()
    # The run's key, one row; every SELECT below cross joins it as `k`.
    run = "k.*"
    candidates = ", ".join(CANDIDATE_COLUMNS)
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE TEMP TABLE run_key AS SELECT ? AS prep_sample_idx, ? AS processing_idx",
            [inputs.prep_sample_idx, inputs.placement_processing_idx],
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
            PLACEMENT_CONTIG_STATUS_TABLE,
            f"SELECT {run}, feature_idx, genome_idx, kind, placed, n_candidates"
            " FROM status CROSS JOIN run_key k",
            out,
        )
        _stage(
            conn,
            PLACEMENT_CONTIG_TABLE,
            f"SELECT {run}, feature_idx, {candidates} FROM placements CROSS JOIN run_key k",
            out,
        )
        _stage(
            conn,
            PLACEMENT_GENOME_FILTER_TABLE,
            f"SELECT {run}, genome_idx, feature_idx, pre_p, post_p, jest_pass"
            " FROM jest_filter CROSS JOIN run_key k",
            out,
        )
        _stage(
            conn,
            PLACEMENT_GENOME_STATUS_TABLE,
            f"""
            SELECT {run}, n.genome_idx, n.placed, n.cap_applied, n.jest_consensus_edge
            FROM njoin_status n CROSS JOIN run_key k
            UNION ALL BY NAME
            SELECT {run}, s.genome_idx, s.placed, NULL AS cap_applied,
                   NULL AS jest_consensus_edge
            FROM status s CROSS JOIN run_key k WHERE s.kind <> '{KIND_MAG}'
            """,
            out,
        )
        _stage(
            conn,
            PLACEMENT_GENOME_TABLE,
            f"""
            SELECT {run}, genome_idx, {candidates} FROM njoin_placements CROSS JOIN run_key k
            UNION ALL BY NAME
            SELECT {run}, s.genome_idx, {", ".join("p." + c for c in CANDIDATE_COLUMNS)}
            FROM placements p JOIN status s USING (feature_idx) CROSS JOIN run_key k
            WHERE s.kind <> '{KIND_MAG}'
            """,
            out,
        )
        batch_settings = {**info["placer_batch_settings"]}
        batch_settings.update(
            {f"njoin_{k}": v for k, v in info["njoin_placer_batch_settings"].items()}
        )
        _stage(
            conn,
            PLACEMENT_RUN_TABLE,
            f"SELECT {run}, ? AS assembly_processing_idx, ? AS reference_idx,"
            " map(?::VARCHAR[], ?::VARCHAR[]) AS placer_batch_settings,"
            " ? AS membership_fingerprint, ? AS work_ticket_idx, ? AS placed_at"
            " FROM run_key k",
            out,
            [
                inputs.assembly_processing_idx,
                inputs.placement_reference_idx,
                list(batch_settings),
                list(batch_settings.values()),
                info["membership_fingerprint"],
                inputs.work_ticket_idx,
                datetime.now(UTC),
            ],
        )
    return {"placement_staging": out}
