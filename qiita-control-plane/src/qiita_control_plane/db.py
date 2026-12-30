"""Postgres connection pool for the control plane."""

import asyncpg

# The smallest max_size main.py's lifespan builds `app.state.pool` with;
# `dispatch.production_pool_max_size` grows it with the dispatch cap. Named so a
# caller sizing a bound against the pool reads this constant instead of a default
# argument that happens to match today.
PRODUCTION_POOL_FLOOR = 25

# The request pool's other process-wide bounds, each the most connections its holders
# take at once; `dispatch.dispatch_cap_fits_pool` leaves room for them. What each
# permit covers is said where its semaphore is built.
# Concurrent ENA resolve+register (`ena_import.batch.build_ena_import_study_semaphore`).
ENA_IMPORT_STUDY_CONCURRENCY = 4
# Page reference lookups (`pages.reference_name.build_reference_lookup_semaphore`).
REFERENCE_LOOKUP_CONCURRENCY = 4

# How long a request waits for each lock under `bound_lock_waits`, and for all of the
# studies it holds (`routes._helpers.hold_studies_or_503`), where it is the timeout of
# the one statement that locks them. Below `get_pool`'s command_timeout,
# which would end the request in a 500 where the wait has no handler of its own: a
# first ENA import holds its submitter's lock, and the study it creates, until it has
# registered (`ena_import.batch._process_one_study`).
LOCK_WAIT_TIMEOUT_MS = 3_000


async def bound_lock_waits(conn: asyncpg.Connection) -> None:
    """Bound every lock wait for the rest of the caller's transaction by
    LOCK_WAIT_TIMEOUT_MS; a wait that runs out raises asyncpg.LockNotAvailableError.
    The bound is on each wait: a statement that waits for several locks in turn can
    still reach the pool's command_timeout, which raises TimeoutError."""
    await conn.execute(f"SET LOCAL lock_timeout = '{LOCK_WAIT_TIMEOUT_MS}ms'")


async def get_pool(
    database_url: str,
    *,
    min_size: int = 2,
    max_size: int = PRODUCTION_POOL_FLOOR,
    command_timeout: float = 10.0,
    connect_timeout: float = 5.0,
) -> asyncpg.Pool:
    """Create a fresh asyncpg connection pool.

    Lifecycle: call this once at app startup (typically inside FastAPI's
    `lifespan`) and store the result on `app.state.pool`. Routes do NOT
    call this — they retrieve the already-created pool via
    `qiita_control_plane.deps.get_db_pool`, which is the request-scoped
    FastAPI dependency accessor. Pair with `close_pool` at shutdown.

    Raises on connection failure — fail fast, fail loud.
    """
    return await asyncpg.create_pool(
        database_url,
        min_size=min_size,
        max_size=max_size,
        command_timeout=command_timeout,
        timeout=connect_timeout,
    )


async def close_pool(pool: asyncpg.Pool) -> None:
    """Gracefully close the connection pool."""
    await pool.close()
