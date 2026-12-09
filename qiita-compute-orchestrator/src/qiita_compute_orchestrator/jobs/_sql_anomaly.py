"""Reporting rows that break a job's expectation: how many a check query returns, and
which, for a refusal or a warning that names both.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

import logging

import duckdb


def anomaly(
    conn: duckdb.DuckDBPyConnection, sql: str, params: list | None = None
) -> tuple[int, list]:
    """How many rows `sql` returns, and its first five (each row's first column), for a
    refusal or warning that says both how many and which."""
    params = params or []
    # fetchall drains the result; `qiita_common.duckdb_relation` says why a later
    # stream open on the connection needs that.
    ((n,),) = conn.execute(f"SELECT count(*) FROM ({sql})", params).fetchall()
    if not n:
        return 0, []
    return n, [r[0] for r in conn.execute(f"{sql} LIMIT 5", params).fetchall()]


def warn_anomaly(
    log: logging.Logger,
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    describe: str,
    params: list | None = None,
) -> None:
    """Emit a loud WARNING (never a raise) on the calling job's `log` with the count and
    first five rows of `sql`, when it returns any.

    For anomalies that real corpora carry and that the load must survive. The
    WARNING goes through the launcher's step-log handler to the step's stderr
    narrative (the SLURM job log), the loudest channel this architecture offers
    today."""
    n, first = anomaly(conn, sql, params)
    if n:
        log.warning("%d %s (e.g. %s)", n, describe, first)
