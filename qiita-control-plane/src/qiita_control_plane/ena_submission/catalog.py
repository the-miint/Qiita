"""The miint ENA (Webin V2) submission catalog — this package's one I/O boundary to ENA.

Opens a DuckDB session with a Webin secret registered and the fixed-schema `ena`
catalog attached, inserts, and closes it again. Every statement sent to ENA
lives here. The inserts are `EnaSubmissionCatalog._submit_project_row` and
`_submit_sample_rows`, which open one session per call.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import NamedTuple

import duckdb
from pydantic import BaseModel
from qiita_common.sql import sql_string_literal

from qiita_control_plane.miint import connect_with_miint_staged

from .mapping import EnaProjectRow, EnaSampleRow

_log = logging.getLogger(__name__)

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
    are the nouns that appear in this package's error messages and log lines.
    """

    PROJECT = "project"
    SAMPLE = "sample"


def _describe_value(value: object) -> str:
    """One returned value as the log and error text print it: `NULL` for None."""
    return "NULL" if value is None else str(value)


def _describe_returned(returned_rows: Sequence[tuple]) -> str:
    """Each row, `alias: acc1/acc2`, in the order given and joined by commas, or
    `nothing` when there is no row. A None alias or accession prints as `NULL`."""
    described = ", ".join(
        f"{_describe_value(alias)}: {'/'.join(_describe_value(a) for a in accessions)}"
        for alias, *accessions in returned_rows
    )
    return described or "nothing"


def _has_null_accession(returned_row: tuple) -> bool:
    """Whether a row led by its alias carries a None accession."""
    return any(accession is None for accession in returned_row[1:])


def _refuse_dry_run_rows(submission: str, returned_rows: Sequence[tuple]) -> None:
    """Fail a dry-run submit if ENA returned any row, naming every row it returned.

    A validate-only session yields no rows (`_insert_returning_rows`), so a row in
    a dry-run answer is outside that contract, accessioned or not. `submission`
    names the submission as the error text prints it.
    """
    if returned_rows:
        raise EnaSubmissionError(
            f"ENA's answer to the dry-run {submission} has rows, where a validate-only"
            f" session returns none; it returned: {_describe_returned(returned_rows)}"
        )


def _log_returned(
    object_kind: EnaObjectKind,
    aliases: Sequence[str],
    returned_rows: Sequence[tuple],
    *,
    dry_run: bool,
) -> None:
    """Log at INFO, in one line (`_describe_returned`), every row ENA returned for
    one submission, in the order returned, or, under dry-run when none came back,
    each submitted alias with `none assigned (dry-run)`.

    Each row in `returned_rows` is led by an alias. Aliases and accessions are
    public ENA handles, and this line logs no other value. What a failed
    submission logs is `deposit._run_to_completion`'s.
    """
    if dry_run and not returned_rows:
        described = ", ".join(f"{alias}: none assigned (dry-run)" for alias in aliases)
    else:
        described = _describe_returned(returned_rows)
    _log.info("ENA %s submission returned: %s", object_kind, described)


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
    except BaseException:
        _close_session(con)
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


def _close_session(con: duckdb.DuckDBPyConnection) -> None:
    """Close `con`, logging a DuckDB error from the close instead of raising it.

    No DETACH first: the session is its own in-memory database, so closing it
    discards the attached catalog and the secret
    (https://the-miint.github.io/duckdb-miint/insdc_ena/#alias-lookup says what a
    DETACH would empty, the catalog's `submission_log`, which nothing here reads).

    A raised close error would replace whatever came before it: the accessions ENA
    assigned to a deposit it accepted, the insert's own error, or a failed setup's.
    The log carries the error's type and text; the Webin password is never in this
    module's SQL, since miint reads it from `PASSWORD_FILE`.
    """
    try:
        con.close()
    except duckdb.Error as exc:
        _log.warning("ENA submission session failed to close: %s: %s", type(exc).__name__, exc)


class EnaSubmissionCatalog:
    """What an ENA submission session needs: the Webin account, the endpoint, and
    whether inserts are validated only.

    Holds no connection. `_submit_project_row` and `_submit_sample_rows` each open a
    session of their own (`_run_session`), insert, and close it before returning, so
    no two inserts share a connection. Both block; call them off the event loop.
    Parameters are validated here, before any session is opened.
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

    def _run_session[T](self, insert: Callable[[duckdb.DuckDBPyConnection], T]) -> T:
        """Open a session, run `insert` on it, then close it, all in the calling
        thread.

        The close runs in a `finally`, so a session is closed once on every path out
        of `insert`, and `insert`'s result or error is the one that leaves.
        """
        con = _open_ena_submission_session(
            webin_user=self._webin_user,
            webin_password_file=self._webin_password_file,
            endpoint=self._endpoint,
            dry_run=self._dry_run,
        )
        try:
            result = insert(con)
        finally:
            _close_session(con)
        return result

    def _submit_project_row(self, row: EnaProjectRow) -> tuple[str, str] | None:
        """Insert one `ena.projects` row in a session of its own and return its
        (prjeb_accession, erp_accession), or None under dry-run.

        Every row ENA returned is logged (`_log_returned`) as soon as the insert
        returns, before it is checked, so the accessions of an answer that fails
        the submit stay in the log. Under dry-run any row fails it
        (`_refuse_dry_run_rows`). Otherwise no row, rows with different accessions,
        or a NULL accession fails it, and identical repeated rows are one answer.
        """

        def insert(con: duckdb.DuckDBPyConnection) -> list[tuple]:
            values = _bind_values(_PROJECT_SPEC, row)
            returned = _insert_returning_rows(con, _PROJECT_SPEC, [values], _PROJECT_SPEC.returning)
            # A project's RETURNING carries no alias, so each returned accession
            # pair is led by the submitted alias.
            returned_rows = [(row.alias, *accessions) for accessions in returned]
            _log_returned(EnaObjectKind.PROJECT, [row.alias], returned_rows, dry_run=self._dry_run)
            return returned_rows

        returned_rows = self._run_session(insert)
        if self._dry_run:
            _refuse_dry_run_rows(f"submission of project {row.alias!r}", returned_rows)
            return None
        if not returned_rows:
            raise EnaSubmissionError(f"ENA returned no accessions for project {row.alias!r}")
        problems = []
        if len(set(returned_rows)) > 1:
            problems.append("rows with different accessions")
        if any(_has_null_accession(r) for r in returned_rows):
            problems.append("a NULL accession")
        if problems:
            raise EnaSubmissionError(
                f"ENA's answer to the submission of project {row.alias!r} has"
                f" {'; '.join(problems)}; it returned: {_describe_returned(returned_rows)}"
            )
        _, prjeb_accession, erp_accession = returned_rows[0]
        return prjeb_accession, erp_accession

    def _submit_sample_rows(self, rows: list[EnaSampleRow]) -> list[tuple[str, str] | None]:
        """Insert every row as one submission, in a session of its own, and return
        each row's (ers_accession, samea_accession) in input order, or None per row
        under dry-run. Every alias must be distinct. `_insert_returning_rows` carries
        the envelope's all-or-nothing contract.

        Every row ENA returned is logged (`_log_returned`) as soon as the insert
        returns, before the answer is checked against the aliases sent, so the
        accessions of an answer that fails the submit stay in the log. Under dry-run
        any row fails it (`_refuse_dry_run_rows`). Otherwise a submitted alias with
        no row, an alias whose rows carry different accessions, an alias not
        submitted, or a row with a NULL accession fails it, and rows that repeat an
        alias with the same accessions are one answer for it.
        """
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

        def insert(con: duckdb.DuckDBPyConnection) -> list[tuple]:
            rows_values = [_bind_values(_SAMPLE_SPEC, row) for row in rows]
            returned = _insert_returning_rows(
                con, _SAMPLE_SPEC, rows_values, _SAMPLE_SPEC.returning_batch
            )
            _log_returned(EnaObjectKind.SAMPLE, aliases, returned, dry_run=self._dry_run)
            return returned

        returned_rows = self._run_session(insert)
        if self._dry_run:
            _refuse_dry_run_rows("sample submission", returned_rows)
            return [None] * len(rows)
        # Matched by the alias each row came back with: the return order is not
        # promised.
        accessions_by_alias: dict[str, set[tuple]] = {}
        for returned in returned_rows:
            accessions_by_alias.setdefault(returned[0], set()).add(tuple(returned[1:]))
        submitted = set(aliases)
        problems = []
        missing = [alias for alias in aliases if alias not in accessions_by_alias]
        if missing:
            problems.append(f"no row for ENA samples {missing!r}")
        disagreeing = [
            alias for alias, accessions in accessions_by_alias.items() if len(accessions) > 1
        ]
        if disagreeing:
            problems.append(f"rows with different accessions for ENA samples {disagreeing!r}")
        stray = [alias for alias in accessions_by_alias if alias not in submitted]
        if stray:
            problems.append(f"rows for ENA sample aliases not submitted {stray!r}")
        with_null = list(dict.fromkeys(r[0] for r in returned_rows if _has_null_accession(r)))
        if with_null:
            problems.append(f"a NULL accession for ENA samples {with_null!r}")
        if problems:
            raise EnaSubmissionError(
                f"ENA's answer to the sample submission has {'; '.join(problems)};"
                f" it returned: {_describe_returned(returned_rows)}"
            )
        by_alias = {returned[0]: tuple(returned[1:]) for returned in returned_rows}
        assigned = [by_alias[alias] for alias in aliases]
        return assigned
