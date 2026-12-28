"""The miint ENA (Webin V2) submission catalog — this package's one I/O boundary to ENA.

Opens a DuckDB session with a Webin secret registered and the fixed-schema `ena`
catalog attached, and tears both down again. Every statement sent to ENA lives
here. `deposit.submit_project` and `deposit.submit_samples` check, map and submit
through `EnaSubmissionCatalog._submitting`, the catalog's one way to its inserts.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import TracebackType
from typing import NamedTuple

import duckdb
from pydantic import BaseModel
from qiita_common.sql import sql_string_literal

from qiita_control_plane.miint import connect_with_miint_staged, run_on_connection

from .mapping import EnaProjectRow, EnaSampleRow

# Fixed names, never caller input, so they interpolate into SQL unescaped.
_SECRET_NAME = "qiita_ena_submission"
_CATALOG_ALIAS = "ena"

ENA_ENDPOINTS = frozenset({"test", "production"})

# DuckDB's defaults take every core and ~80% of RAM; these size a session for
# metadata, inside the process that also serves the REST API.
_SESSION_THREADS = 2
_SESSION_MEMORY_LIMIT = "1GB"


_ALIAS_COLUMN = "alias"


class EnaSubmissionError(RuntimeError):
    """This package's base error: a submission session could not be configured
    or opened, or an insert was rejected for a reason not distinguished below."""


class EnaObjectKind(StrEnum):
    """The ENA objects this package submits.

    Backed by no Postgres type: these values never reach Qiita's database. They
    are the nouns that appear in this package's error messages.
    """

    PROJECT = "project"
    SAMPLE = "sample"


class EnaExistingAccession(NamedTuple):
    """An accession ENA's receipt reports against an alias already deposited.

    `alias` is None where the receipt names an accession without the alias it
    belongs to, which leaves the accession unattributable rather than absent.
    """

    alias: str | None
    accession: str


# same-pattern-ok: one of three sibling failure types, each carrying a different
# payload a caller acts on differently; parameterizing erases that distinction.
class EnaAlreadySubmittedError(EnaSubmissionError):
    """ENA's receipt rejected the insert because an alias is already deposited
    under this submission account.

    Carries every accession the receipt names, since one envelope can collide on
    several of its rows.
    """

    def __init__(
        self, object_kind: EnaObjectKind, existing: tuple[EnaExistingAccession, ...]
    ) -> None:
        self.object_kind = object_kind
        self.existing = existing
        named = ", ".join(
            accession if alias is None else f"{alias}={accession}" for alias, accession in existing
        )
        super().__init__(f"ENA {object_kind} already submitted; existing accession {named}")


# same-pattern-ok: sibling of the above, carrying the colliding aliases.
class EnaAliasCheckBlockedError(EnaSubmissionError):
    """miint's own alias check refused the insert before any envelope reached
    ENA.

    Carries the colliding aliases, which is all this path reports.
    """

    def __init__(self, object_kind: EnaObjectKind, aliases: tuple[str, ...]) -> None:
        self.object_kind = object_kind
        self.aliases = aliases
        super().__init__(
            f"ENA {object_kind} submission blocked: {', '.join(aliases)} already registered"
            " under this submission account. This check reports no accession, so none can be"
            " recovered from the failure."
        )


# same-pattern-ok: sibling of the above, carrying the validator's detail.
class EnaChecklistValidationError(EnaSubmissionError):
    """miint's checklist validator refused the insert before any envelope
    reached ENA.

    Carries the validator's per-attribute detail, aggregated across the whole
    insert: one row missing a mandatory attribute, or carrying one its checklist
    does not define, fails the envelope.
    """

    def __init__(self, object_kind: EnaObjectKind, detail: str) -> None:
        self.object_kind = object_kind
        self.detail = detail
        super().__init__(f"ENA {object_kind} checklist validation failed: {detail}")


# Told apart by message text because miint reports failures only as text
# (duckdb-miint#291); its alias pre-check never fires (duckdb-miint#290, duckdb-miint#305).
_ALREADY_SUBMITTED_RE = re.compile(
    r'(?:alias:\s*"([^"]*)",\s*accession:\s*"[^"]*"\.\s*The object being added\s+)?'
    r'already exists in the submission account with accession:\s*"([^"]+)"'
)
_ALIAS_CHECK_BLOCKED_RE = re.compile(r"alias(?:es)? already exists? in submission account:\s*(.+)")
_QUOTED_ALIAS_RE = re.compile(r"'([^']*)'")
_CHECKLIST_VALIDATION_RE = re.compile(r"checklist validation failed:\s*(.*)", re.DOTALL)


@dataclass(frozen=True)
class EnaObjectSpec:
    """One ENA object's insert surface: where its rows go, what a submission
    carries, and what ENA assigns back.

    `columns` is the statement of what a submission carries — a column absent
    from it is a column never sent, not a column sent as NULL.
    """

    object_kind: EnaObjectKind
    table: str
    columns: tuple[str, ...]
    returning: tuple[str, ...]

    @property
    def returning_batch(self) -> tuple[str, ...]:
        """`returning` led by the alias, for a multi-row insert."""
        return (_ALIAS_COLUMN, *self.returning)


_PROJECT_SPEC = EnaObjectSpec(
    object_kind=EnaObjectKind.PROJECT,
    table=f"{_CATALOG_ALIAS}.projects",
    columns=(_ALIAS_COLUMN, "title", "description", "project_type"),
    returning=("prjeb_accession", "erp_accession"),
)

# `scientific_name` is never sent: ENA fills it in from the taxon id.
_SAMPLE_SPEC = EnaObjectSpec(
    object_kind=EnaObjectKind.SAMPLE,
    table=f"{_CATALOG_ALIAS}.samples",
    columns=(_ALIAS_COLUMN, "taxon_id", "checklist", "attributes", "attribute_units"),
    returning=("ers_accession", "samea_accession"),
)


def _require_ena_endpoint(endpoint: str) -> None:
    """Raise unless `endpoint` names one of ENA's two environments."""
    if endpoint not in ENA_ENDPOINTS:
        raise EnaSubmissionError(
            f"endpoint must be one of {sorted(ENA_ENDPOINTS)}; got {endpoint!r}"
        )


def _open_ena_submission_session(
    *,
    webin_user: str,
    webin_password_file: Path,
    endpoint: str,
    dry_run: bool,
    endpoint_url: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Open a session with the Webin secret registered and the catalog attached.

    Under `dry_run` every insert on the returned session is validated against
    ENA instead of submitted. `endpoint_url` sends the session's submissions to
    a stand-in server instead of ENA's. The caller owns the connection and must
    close it.
    """
    _require_ena_endpoint(endpoint)
    url_option = (
        "" if endpoint_url is None else f", ENDPOINT_URL {sql_string_literal(endpoint_url)}"
    )
    con = connect_with_miint_staged()
    try:
        con.execute(f"SET threads = {_SESSION_THREADS}")
        con.execute(f"SET memory_limit = {sql_string_literal(_SESSION_MEMORY_LIMIT)}")
        con.execute(
            f"CREATE SECRET {_SECRET_NAME} ("
            " TYPE ENA,"
            f" USER {sql_string_literal(webin_user)},"
            f" PASSWORD_FILE {sql_string_literal(webin_password_file)},"
            f" ENDPOINT {sql_string_literal(endpoint)})"
        )
        con.execute(
            f"ATTACH {sql_string_literal(endpoint)} AS {_CATALOG_ALIAS}"
            f" (TYPE ENA, SECRET {_SECRET_NAME}{url_option})"
        )
        if dry_run:
            con.execute("SET miint_ena_validate_only = true")
    except Exception:
        con.close()
        raise
    return con


def _bind_values(spec: EnaObjectSpec, row: BaseModel) -> tuple[object, ...]:
    """The bind values for one row, ordered to the spec's columns.

    Field names equal column names, so selecting the spec's columns out of the
    dumped model is the whole mapping, with no second ordering to drift from it.
    """
    dumped = row.model_dump()
    values = tuple(dumped[column] for column in spec.columns)
    return values


def _classify_submission_failure(spec: EnaObjectSpec, message: str) -> EnaSubmissionError | None:
    """The error the failure text names, or None when it matches none of the
    three distinguishable shapes.

    One message can name several already-deposited aliases, so that shape is
    collected rather than taken from the first match.
    """
    existing = tuple(
        EnaExistingAccession(match.group(1), match.group(2))
        for match in _ALREADY_SUBMITTED_RE.finditer(message)
    )
    if existing:
        return EnaAlreadySubmittedError(spec.object_kind, existing)
    alias_check = _ALIAS_CHECK_BLOCKED_RE.search(message)
    if alias_check is not None:
        reported = alias_check.group(1).strip()
        aliases = tuple(_QUOTED_ALIAS_RE.findall(reported))
        # The sentence matched but named nothing extractable, so the payload
        # this type exists to carry is absent; say that rather than raise it empty.
        if not aliases:
            return EnaSubmissionError(
                f"ENA {spec.object_kind} submission blocked, but no alias could be read"
                f" from the report: {reported}"
            )
        return EnaAliasCheckBlockedError(spec.object_kind, aliases)
    checklist = _CHECKLIST_VALIDATION_RE.search(message)
    if checklist is not None:
        return EnaChecklistValidationError(spec.object_kind, checklist.group(1).strip())
    return None


def _insert_returning_rows(
    con: duckdb.DuckDBPyConnection,
    spec: EnaObjectSpec,
    rows_values: list[tuple[object, ...]],
    returning: tuple[str, ...],
) -> list[tuple]:
    """Insert every row in one statement and return its RETURNING tuples.

    Empty when none come back, which is what a validate-only session yields. A
    multi-row insert is one ENA submission: the envelope is accepted or rejected
    whole, so chunking a long list and recovering from a rejection are both the
    caller's to do.
    """
    # The table and column names are the spec's own closed literals and the
    # caller's `returning` is one of its tuples; only row values bind.
    row_placeholder = "(" + ", ".join("?" for _ in spec.columns) + ")"
    values_clause = ", ".join(row_placeholder for _ in rows_values)
    sql = (
        f"INSERT INTO {spec.table} ({', '.join(spec.columns)})"
        f" VALUES {values_clause}"
        f" RETURNING {', '.join(returning)}"
    )
    params = [value for row_values in rows_values for value in row_values]
    try:
        cursor = con.execute(sql, params)
        returned_rows = cursor.fetchall()
        return returned_rows
    except duckdb.Error as exc:
        classified = _classify_submission_failure(spec, str(exc))
        if classified is not None:
            raise classified from exc
        raise EnaSubmissionError(f"ENA {spec.object_kind} submission failed: {exc}") from exc


def _insert_one_returning(
    con: duckdb.DuckDBPyConnection,
    spec: EnaObjectSpec,
    values: tuple[object, ...],
    returning: tuple[str, ...],
) -> tuple | None:
    """Insert a single row and return its RETURNING tuple, or None when none
    comes back."""
    returned_rows = _insert_returning_rows(con, spec, [values], returning)
    return returned_rows[0] if returned_rows else None


def _close_session(con: duckdb.DuckDBPyConnection, error_leaving: bool) -> None:
    """Detach the catalog and close `con`.

    Closes even if the detach fails, or a failed teardown leaks the connection. A
    failed detach is raised only when `error_leaving` is False, so it does not
    replace an error already leaving the block.
    """
    try:
        con.execute(f"DETACH {_CATALOG_ALIAS}")
    except duckdb.Error:
        if not error_leaving:
            raise
    finally:
        con.close()


def _close_abandoned_session(opening: asyncio.Future[duckdb.DuckDBPyConnection]) -> None:
    """Close, on a worker thread, the session an abandoned open went on to open.

    Retrieving the failure of an open that raised keeps asyncio from logging it;
    the caller already left with its CancelledError.
    """
    if opening.cancelled() or opening.exception() is not None:
        return
    asyncio.get_running_loop().run_in_executor(None, opening.result().close)


class _SubmissionSession:
    """The open session's two inserts, for the life of the `_submitting` block that
    made it. Each insert is a round trip to ENA and runs on a worker thread
    (`run_on_connection`)."""

    def __init__(self, con: duckdb.DuckDBPyConnection, *, dry_run: bool) -> None:
        self._con: duckdb.DuckDBPyConnection | None = con
        self._dry_run = dry_run

    def _end(self) -> None:
        self._con = None

    def _require_open(self) -> duckdb.DuckDBPyConnection:
        if self._con is None:
            raise EnaSubmissionError(
                "submission session has ended; inserts run only inside the block that yielded it"
            )
        return self._con

    async def insert_project(self, row: EnaProjectRow) -> tuple[str, str] | None:
        """Insert one `ena.projects` row and return its (prjeb_accession,
        erp_accession), or None under dry-run."""
        con = self._require_open()
        dry_run = self._dry_run

        def insert() -> tuple[str, str] | None:
            values = _bind_values(_PROJECT_SPEC, row)
            assigned = _insert_one_returning(con, _PROJECT_SPEC, values, _PROJECT_SPEC.returning)
            if assigned is None and not dry_run:
                raise EnaSubmissionError(f"ENA returned no accessions for project {row.alias!r}")
            return assigned

        assigned = await run_on_connection(con, insert)
        return assigned

    async def insert_samples(self, rows: list[EnaSampleRow]) -> list[tuple[str, str] | None]:
        """Insert every row as one submission and return each row's
        (ers_accession, samea_accession) in input order, or None per row under
        dry-run. Every alias must be distinct. `_insert_returning_rows` carries the
        envelope's all-or-nothing contract.
        """
        con = self._require_open()
        # An INSERT with no VALUES group is not valid SQL, so an empty list is
        # a no-op rather than a statement.
        if not rows:
            return []
        # Two rows sharing an alias collapse into one keyed result, which would
        # hand both the same accessions instead of failing.
        aliases = [row.alias for row in rows]
        if len(set(aliases)) != len(aliases):
            raise EnaSubmissionError(
                "ENA sample submission needs a distinct alias per row; the list repeats one"
            )

        def insert() -> list[tuple]:
            rows_values = [_bind_values(_SAMPLE_SPEC, row) for row in rows]
            returned = _insert_returning_rows(
                con, _SAMPLE_SPEC, rows_values, _SAMPLE_SPEC.returning_batch
            )
            return returned

        returned_rows = await run_on_connection(con, insert)
        # Key by the alias each row came back with: the return order is not promised
        by_alias = {returned[0]: tuple(returned[1:]) for returned in returned_rows}
        missing = [alias for alias in aliases if alias not in by_alias]
        if missing and not self._dry_run:
            raise EnaSubmissionError(f"ENA returned no accessions for samples {missing!r}")
        assigned = [by_alias.get(row.alias) for row in rows]
        return assigned


class EnaSubmissionCatalog:
    """One prepared ENA submission session, held for the life of an `async with`
    block.

    Opening it (the extension LOAD, the secret, the ATTACH) and tearing it down run
    on a worker thread. `deposit.submit_project` and `deposit.submit_samples` reach
    ENA through `_submitting`, its one way to the inserts. Instances share no state
    and may be opened concurrently. Parameters are validated before any connection
    is opened.
    """

    def __init__(
        self,
        *,
        webin_user: str,
        webin_password_file: Path,
        endpoint: str,
        dry_run: bool = False,
    ) -> None:
        if not webin_user.strip():
            raise EnaSubmissionError("webin_user is blank; cannot register a Webin secret")
        _require_ena_endpoint(endpoint)
        if not webin_password_file.is_file():
            raise EnaSubmissionError(f"webin password file not found: {webin_password_file}")
        self._webin_user = webin_user
        self._webin_password_file = webin_password_file
        self._endpoint = endpoint
        self._dry_run = dry_run
        self._con: duckdb.DuckDBPyConnection | None = None
        self._lock = asyncio.Lock()

    async def __aenter__(self) -> EnaSubmissionCatalog:
        if self._con is not None:
            raise EnaSubmissionError("submission catalog is already open")
        # Shielded so that a cancellation leaves the open's result readable: the
        # thread runs on regardless, and the session it opens is then closed.
        opening = asyncio.ensure_future(
            asyncio.to_thread(
                _open_ena_submission_session,
                webin_user=self._webin_user,
                webin_password_file=self._webin_password_file,
                endpoint=self._endpoint,
                dry_run=self._dry_run,
            )
        )
        try:
            self._con = await asyncio.shield(opening)
        except asyncio.CancelledError:
            opening.add_done_callback(_close_abandoned_session)
            raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        con = self._con
        self._con = None
        if con is None:
            return
        try:
            await run_on_connection(con, _close_session, con, exc is not None)
        except asyncio.CancelledError:
            # A teardown cancelled before its thread started never ran; after one
            # that ran, closing again does nothing.
            con.close()
            raise

    def _require_connection(self) -> duckdb.DuckDBPyConnection:
        """The open session. Submitting outside the `async with` block is a caller
        error, not a reason to open a second session."""
        if self._con is None:
            raise EnaSubmissionError(
                "submission catalog is not open; enter it with `async with` before submitting"
            )
        return self._con

    @asynccontextmanager
    async def _submitting(self) -> AsyncIterator[_SubmissionSession]:
        """Hold the catalog for one submit and yield its session's inserts, which
        end with the block.

        The catalog has one DuckDB connection. Two statements run on it at once
        lose one result: on DuckDB 2.0.0 the second either raises
        `ResourceInUseException`, or runs while the first's result is unread, and the
        first then reads no rows. So a submit holds this lock across its check, map
        and insert, and a second submit on the catalog waits for it.
        """
        async with self._lock:
            con = self._require_connection()
            session = _SubmissionSession(con, dry_run=self._dry_run)
            try:
                yield session
            finally:
                session._end()
