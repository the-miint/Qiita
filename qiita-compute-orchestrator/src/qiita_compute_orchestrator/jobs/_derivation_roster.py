"""The derivation roster both derive jobs read: every member of the source reference,
`(feature_idx, excluded)`, as derive-host-membership wrote it from the derivation's
snapshot.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

from pathlib import Path

import duckdb


def load_derivation_roster(conn: duckdb.DuckDBPyConnection, path: Path) -> None:
    """Load the roster as `roster` and `kept`, refusing one that cannot describe a
    derivation: empty, NULL, a feature listed twice, or nothing kept or excluded. The
    file crosses a process boundary, so it is checked here rather than trusted to
    its producer."""
    conn.execute(
        "CREATE TEMP TABLE roster AS SELECT feature_idx, excluded FROM read_parquet(?)",
        [str(path)],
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
    if excluded == total:
        raise ValueError(f"derivation roster {path} keeps nothing")
    conn.execute("CREATE TEMP TABLE kept AS SELECT feature_idx FROM roster WHERE NOT excluded")
