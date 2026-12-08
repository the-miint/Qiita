"""What the host-reference-derive jobs read: the derivation roster, every member of the
source reference as derive-host-membership wrote it from the derivation's snapshot
(`qiita_control_plane.repositories.reference_derivation.DERIVATION_ROSTER_SQL` names
the columns), and the derived reference's features once its masked copies are minted.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

from ._feature_load import build_feature_id_map
from ._sql_anomaly import anomaly


def require_inputs(**paths: Path) -> None:
    """Raise FileNotFoundError naming the first input that does not exist."""
    for label, path in paths.items():
        if not path.exists():
            raise FileNotFoundError(f"{label} not found: {path}")


def load_derivation_roster(conn: duckdb.DuckDBPyConnection, path: Path) -> None:
    """Load the roster as `roster` (`feature_idx, excluded`), `kept` (the members
    copied unchanged) and `masked` (the excluded members whose flag masks regions of
    them: `feature_idx, accession, oriented_sequence_hash, sequence_length_bp,
    mask_intervals`). Refuses a roster that cannot describe a derivation: empty,
    NULL, a feature listed twice, nothing excluded, nothing kept or masked, or a
    masked row missing what the masking needs or with intervals that overlap or leave
    the contig. The file crosses a process boundary, so it is checked here rather
    than trusted to its producer."""
    conn.execute("CREATE TEMP TABLE roster_file AS SELECT * FROM read_parquet(?)", [str(path)])
    conn.execute("CREATE TEMP TABLE roster AS SELECT feature_idx, excluded FROM roster_file")
    conn.execute(
        "CREATE TEMP TABLE masked AS SELECT feature_idx, accession, oriented_sequence_hash,"
        " sequence_length_bp, mask_intervals FROM roster_file"
        " WHERE mask_intervals IS NOT NULL"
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
        " WHERE NOT r.excluded OR m.accession IS NULL OR m.oriented_sequence_hash IS NULL"
        "   OR m.sequence_length_bp IS NULL OR len(m.mask_intervals) = 0"
        " ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"derivation roster {path} has {n} masked row(s) that are kept, or lack an"
            f" accession, orientation hash, length or intervals, e.g. feature {first}"
        )
    # The masking cuts each contig into the stretches between its intervals, so they
    # must lie inside it and not overlap.
    n, first = anomaly(
        conn,
        "SELECT DISTINCT feature_idx FROM ("
        "  SELECT feature_idx, sequence_length_bp, iv.start_bp, iv.stop_bp,"
        "    lag(iv.stop_bp) OVER (PARTITION BY feature_idx ORDER BY iv.start_bp) AS prior_stop"
        "  FROM (SELECT feature_idx, sequence_length_bp, unnest(mask_intervals) AS iv"
        "        FROM masked))"
        " WHERE start_bp IS NULL OR stop_bp IS NULL OR start_bp < 0 OR stop_bp <= start_bp"
        "   OR stop_bp > sequence_length_bp OR start_bp < prior_stop"
        " ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"derivation roster {path} has {n} masked row(s) whose intervals overlap or"
            f" leave the contig, e.g. feature {first}"
        )
    conn.execute("CREATE TEMP TABLE kept AS SELECT feature_idx FROM roster WHERE NOT excluded")
    if excluded == total and not conn.execute("SELECT EXISTS (FROM masked)").fetchone()[0]:
        raise ValueError(f"derivation roster {path} keeps nothing")


def load_derived_features(
    conn: duckdb.DuckDBPyConnection, manifest: Path, feature_map: Path
) -> None:
    """`derived`: each feature of the derived reference, `(feature_idx,
    source_feature_idx)` — a kept feature is its own source, a masked copy names the
    contig it was made from — plus `id_map` and `feature_map` for the masked copies
    (`reference_mask`'s manifest and mint-features' map). Needs the roster loaded.
    Refuses copies that do not mask exactly the roster's masked contigs, and a copy
    minted as a feature the source already holds: a kept member, which the derived
    reference would then list twice, or an excluded one, which it would bring back."""
    conn.execute(
        "CREATE TEMP TABLE feature_map AS SELECT * FROM read_parquet(?)", [str(feature_map)]
    )
    build_feature_id_map(conn, manifest)
    conn.execute(
        "CREATE TEMP TABLE derived AS"
        " SELECT feature_idx, feature_idx AS source_feature_idx FROM kept"
        " UNION ALL"
        " SELECT i.feature_idx, m.source_feature_idx FROM id_map i"
        " JOIN read_parquet(?) m USING (sequence_hash)",
        [str(manifest)],
    )
    n, first = anomaly(
        conn,
        "WITH copies AS (SELECT * FROM derived WHERE feature_idx <> source_feature_idx)"
        " SELECT feature_idx FROM masked"
        " ANTI JOIN copies c ON c.source_feature_idx = masked.feature_idx"
        " UNION ALL"
        " SELECT source_feature_idx FROM copies"
        " ANTI JOIN masked ON masked.feature_idx = copies.source_feature_idx",
    )
    if n:
        raise ValueError(
            f"the masked copies do not match the roster's masked contigs: {n} contig(s)"
            f" masked by one and not the other, e.g. feature {first}"
        )
    n, first = anomaly(
        conn,
        "SELECT i.feature_idx FROM id_map i SEMI JOIN roster r USING (feature_idx) ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"{n} masked cop(ies) are the same sequence, on either strand, as a member of the"
            f" source, e.g. feature {first}"
        )
