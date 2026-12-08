"""The derivation roster the derive jobs read: every member of the source reference,
as derive-host-membership wrote it from the derivation's snapshot
(`qiita_control_plane.repositories.reference_derivation.DERIVATION_ROSTER_SQL` names
the columns).

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

from ._sql_anomaly import anomaly


def load_derivation_roster(conn: duckdb.DuckDBPyConnection, path: Path) -> None:
    """Load the roster as `roster` (`feature_idx, excluded`), `kept` (the members
    copied unchanged) and `masked` (the excluded members whose flag masks regions of
    them: `feature_idx, contig_name, oriented_sequence_hash, sequence_length_bp,
    mask_start_bps, mask_stop_bps`). Refuses a roster that cannot describe a
    derivation: empty, NULL, a feature listed twice, nothing excluded, nothing kept
    or masked, or a masked row missing what the masking needs. The file crosses a
    process boundary, so it is checked here rather than trusted to its producer."""
    conn.execute("CREATE TEMP TABLE roster_file AS SELECT * FROM read_parquet(?)", [str(path)])
    conn.execute("CREATE TEMP TABLE roster AS SELECT feature_idx, excluded FROM roster_file")
    conn.execute(
        "CREATE TEMP TABLE masked AS SELECT feature_idx, contig_name, oriented_sequence_hash,"
        " sequence_length_bp, mask_start_bps, mask_stop_bps FROM roster_file"
        " WHERE mask_start_bps IS NOT NULL OR mask_stop_bps IS NOT NULL"
    )
    total, nulls, distinct, excluded = conn.execute(
        "SELECT count(*), count(*) FILTER (WHERE feature_idx IS NULL OR excluded IS NULL),"
        " count(DISTINCT feature_idx), count(*) FILTER (WHERE excluded) FROM roster"
    ).fetchone()
    if total == 0:
        raise ValueError(f"derivation roster {path} is empty")
    if nulls:
        raise ValueError(f"derivation roster {path} has NULL feature_idx or excluded values")
    if distinct != total:
        raise ValueError(f"derivation roster {path} lists a feature more than once")
    if excluded == 0:
        raise ValueError(f"derivation roster {path} excludes nothing")
    n, first = anomaly(
        conn,
        "SELECT m.feature_idx FROM masked m JOIN roster r USING (feature_idx)"
        " WHERE NOT r.excluded OR m.contig_name IS NULL OR m.oriented_sequence_hash IS NULL"
        "   OR m.sequence_length_bp IS NULL OR m.mask_start_bps IS NULL"
        "   OR m.mask_stop_bps IS NULL OR len(m.mask_start_bps) = 0"
        "   OR len(m.mask_start_bps) <> len(m.mask_stop_bps)"
        " ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"derivation roster {path} has {n} masked row(s) that are kept, or lack a name,"
            f" orientation hash, length or matching interval arrays, e.g. feature {first}"
        )
    conn.execute("CREATE TEMP TABLE kept AS SELECT feature_idx FROM roster WHERE NOT excluded")
    if excluded == total and not conn.execute("SELECT EXISTS (FROM masked)").fetchone()[0]:
        raise ValueError(f"derivation roster {path} keeps nothing")
