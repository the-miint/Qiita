"""The audited edit of a mask's, alignment's or processing's locked settings.

The settings are locked after the mint by triggers (`qiita.definition_settings_columns`
lists the columns); this module is the one path that changes them. In the caller's
READ COMMITTED transaction, holding the group lock exclusive (an edit changes what the
groups are computed from):

  1. the definition exists (`DefinitionNotFound`);
  2. no live joining output equivalence names it (`EquivalenceRefused`,
     `joining_equivalences`): the groups it joins were decided over the old settings, so
     it is revoked first, as for a deprecation or a delete;
  2a. no unfinished work ticket runs under it (`live_work`): its output would be
     recorded under settings it did not run with. The definition row is held
     `FOR UPDATE`; a ticket's write of the definition column waits on it (the
     column's FK takes a key-share lock on the row, and the writers also hold it
     `FOR SHARE`), and the edit then sees the ticket. How a mint holds its row
     through the ticket write, and the block-mask plan's exception, are stated in
     `repositories.definition_hold`. A later dispatch of a ticket recording a definition edited
     after the ticket was created fails it when it keeps step rows from an earlier
     attempt (`runner._workflow`), and a minted definition's resume fails at its mint
     (`runner._record`), so no run mixes work done under two settings. The
     deprecation lookups (`refuse_deprecating_*_with_live_work`) are not reused:
     they skip a deprecated definition, and a deprecated one's settings are locked too;
  2b. no public handle that is not retired cites it (`published`): an
     `exported_processing` row naming it or an `exported_identifier` minted under it.
     A published manifest cites the settings it was built under. Masks and alignments
     are cited by both; a processing (amplicon) is cited by `exported_identifier`
     alone — it has no `exported_processing` row;
  2c. every reference the edit adds to the params exists (`reference_missing`); one
     already under the same key in the stored params is not added. Each
     one the new params name is held as a mint holds it (`hold_named_references`),
     before the group lock, so an edit waiting out a reference delete does not hold
     the group lock meanwhile;
  3. the edit changes something, and no other definition of the kind has the new
     params (`SettingsEditRefused`, `no_change` / `params_taken`; a concurrent mint
     of the same params that the check misses hits the `params_hash` UNIQUE
     constraint, which is refused the same way);
  4. each live output equivalence naming it that does not join (pending, or a
     `NON_JOINING_VERDICTS` verdict) gets its `change` and `derived_only` recomputed from
     the new params, by the rule an output equivalence is opened with (`check_open`),
     which refuses an edit that would leave one across comparison scopes or with no
     difference. Their verdicts stay: a non-joining decision joins nothing, so a stale
     one cannot merge groups;
  5. `qiita.edit_definition_settings` records the edit (actor, old and new values,
     reason) and makes it.

The database itself enforces only that a locked change is audited and that no live
joining output equivalence names the row (the lock trigger); steps 2a, 2b, 2c, 3 and 4 are
checks of this path, as deprecation's live-work check is of its route.

Before any of these, the request itself is checked (`SettingsEditInvalid`): an
alignment has no workflow or version column, and a mask's or processing's workflow and
version columns must equal the same-named keys in `params` when `params` carries them,
as the mint writes both. An edit that would set a processing's workflow column to
`PLACEMENT_PROCESSING_WORKFLOW` is refused: placements are not grouped by output
equivalence. params_hash is recomputed from `params` with
`canonical_params_hash`, as the mint does, after checking the params survive jsonb
storage unchanged.
"""

import json
from dataclasses import dataclass
from typing import Any

import asyncpg
from qiita_common.hashing import canonical_params_hash
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    DefinitionKind,
    DefinitionSettingsRefusal,
    OutputEquivalenceRefusal,
)
from qiita_common.placement_constants import PLACEMENT_PROCESSING_WORKFLOW

from .actions.reference import (
    MalformedReferenceSetting,
    NamedReferenceMissing,
    hold_named_references,
    named_reference_settings,
)
from .definition_similarity import (
    DefinitionNotFound,
    EquivalenceRefused,
    check_open,
    is_derived_only,
)
from .repositories import require_transaction
from .repositories.output_equivalence import (
    DEFINITION_TABLES,
    DefinitionRow,
    DefinitionTable,
    fetch_definition,
    fetch_joining_equivalences_naming,
    lock_groups_exclusive,
)
from .repositories.params_storage import assert_params_survive_storage

__all__ = [
    "SettingsEditInvalid",
    "SettingsEditRefused",
    "SettingsEditResult",
    "edit_definition_settings",
]


class SettingsEditInvalid(Exception):
    """A request that cannot describe the definition: a workflow or version for an
    alignment, a workflow / version column that disagrees with `params`, a reference
    named by a value that is not a reference_idx, or an edit that would set a
    processing's workflow to `PLACEMENT_PROCESSING_WORKFLOW`."""


class SettingsEditRefused(Exception):
    """An edit refused by a rule of this module, not an equivalence rule."""

    def __init__(self, reason: DefinitionSettingsRefusal, message: str) -> None:
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class SettingsEditResult:
    edit: asyncpg.Record
    repaired_output_equivalence_idx: list[int]


async def edit_definition_settings(
    conn: asyncpg.Connection,
    *,
    kind: DefinitionKind,
    idx: int,
    params: dict[str, Any],
    workflow: str | None,
    version: str | None,
    reason: str,
    principal_idx: int,
) -> SettingsEditResult:
    """Edit `kind` `idx`'s settings by the steps in the module docstring. Raises
    DefinitionNotFound, SettingsEditInvalid, EquivalenceRefused, SettingsEditRefused,
    GroupLockBusy or ParamsDoNotSurviveStorageError."""
    require_transaction(conn)
    t = DEFINITION_TABLES[kind]
    if t.workflow_column is None and (workflow is not None or version is not None):
        raise SettingsEditInvalid(
            f"an {kind.value} has no workflow or version column; edit its params"
        )
    # Step 2c, taken before the group lock (module docstring).
    before = await fetch_definition(conn, kind, idx)
    if before is None:
        raise DefinitionNotFound(kind, idx)
    held_against = before.params
    await _hold_added_references(conn, kind, idx, params, held_against)
    await lock_groups_exclusive(conn)
    current = await fetch_definition(conn, kind, idx)
    if current is None:
        raise DefinitionNotFound(kind, idx)
    columns = await _columns_after_edit(conn, t, idx, workflow=workflow, version=version)
    disagree = {
        col: (value, params[col])
        for col, value in columns.items()
        if col in params and params[col] != value
    }
    if disagree:
        raise SettingsEditInvalid(
            f"{kind.value} {idx}: "
            + "; ".join(
                f"{col} would be {value!r} but params[{col!r}] is {in_params!r}"
                for col, (value, in_params) in sorted(disagree.items())
            )
            + ". The column and the params key are written together at the mint; give"
            " both the same value"
        )
    if (
        kind is DefinitionKind.PROCESSING
        and columns[t.workflow_column] == PLACEMENT_PROCESSING_WORKFLOW
    ):
        raise SettingsEditInvalid(
            f"processing {idx}: the edit would make its workflow"
            f" {PLACEMENT_PROCESSING_WORKFLOW!r}; placements are not grouped by output"
            " equivalence"
        )
    joined = await fetch_joining_equivalences_naming(conn, kind, idx)
    if joined:
        raise EquivalenceRefused(
            OutputEquivalenceRefusal.JOINING_EQUIVALENCES,
            f"{kind.value} {idx} is a side of joining output equivalence(s) {joined};"
            " revoke them first",
            output_equivalence_idx=joined,
        )
    await _refuse_live_work(conn, t, kind, idx)
    await _refuse_published(conn, t, kind, idx)
    if named_reference_settings(current.params) != named_reference_settings(held_against):
        # Another edit changed them between the hold and the group lock.
        await _hold_added_references(conn, kind, idx, params, current.params)

    params_hash = canonical_params_hash(params)
    await assert_params_survive_storage(conn, params, params_hash)
    patch: dict[str, Any] = {"params": params, "params_hash": "\\x" + params_hash.hex()}
    if workflow is not None:
        patch[t.workflow_column] = workflow
    if version is not None:
        patch[t.version_column] = version
    taken = await _params_taken_by(conn, t, params_hash, idx)
    if taken is not None:
        raise _params_taken(kind, idx, f"{kind.value} {taken}")

    edited = DefinitionRow(
        kind=kind,
        idx=idx,
        params=params,
        deprecated=current.deprecated,
        workflow=workflow if workflow is not None else current.workflow,
    )
    repaired = await _recompute_equivalences(conn, edited)

    try:
        edit_idx = await conn.fetchval(
            "SELECT qiita.edit_definition_settings($1, $2, $3::jsonb, $4, $5)",
            kind.value,
            idx,
            json.dumps(patch),
            principal_idx,
            reason,
        )
    except asyncpg.UniqueViolationError as exc:
        if exc.constraint_name != f"{t.table.removeprefix('qiita.')}_params_hash_key":
            raise
        raise _params_taken(kind, idx, f"another {kind.value}") from exc
    except asyncpg.CheckViolationError as exc:
        if exc.constraint_name != "definition_settings_edit_changes":
            raise
        raise SettingsEditRefused(
            DefinitionSettingsRefusal.NO_CHANGE,
            f"{kind.value} {idx} already has these settings",
        ) from exc
    edit = await conn.fetchrow(
        "SELECT * FROM qiita.definition_settings_edit WHERE definition_settings_edit_idx = $1",
        edit_idx,
    )
    return SettingsEditResult(edit=edit, repaired_output_equivalence_idx=repaired)


async def _hold_added_references(
    conn: asyncpg.Connection,
    kind: DefinitionKind,
    idx: int,
    params: dict[str, Any],
    current: dict[str, Any],
) -> None:
    try:
        await hold_named_references(conn, params, already_named=current)
    except MalformedReferenceSetting as exc:
        raise SettingsEditInvalid(f"{kind.value} {idx}: {exc}") from exc
    except NamedReferenceMissing as exc:
        raise SettingsEditRefused(
            DefinitionSettingsRefusal.REFERENCE_MISSING, f"{kind.value} {idx}: {exc}"
        ) from exc


# The tables whose live rows cite a definition by the kind's id column.
_HANDLE_TABLES = {
    DefinitionKind.MASK: ("exported_processing", "exported_identifier"),
    DefinitionKind.ALIGNMENT: ("exported_processing", "exported_identifier"),
    DefinitionKind.PROCESSING: ("exported_identifier",),
}


async def _refuse_live_work(
    conn: asyncpg.Connection, t: DefinitionTable, kind: DefinitionKind, idx: int
) -> None:
    """Step 2a of the module docstring."""
    await conn.execute(f"SELECT 1 FROM {t.table} WHERE {t.id_column} = $1 FOR UPDATE", idx)
    live = [
        r["work_ticket_idx"]
        for r in await conn.fetch(
            "SELECT work_ticket_idx FROM qiita.work_ticket"
            f" WHERE {t.id_column} = $1 AND state::text = ANY($2::text[])"
            " ORDER BY work_ticket_idx",
            idx,
            list(NON_TERMINAL_WORK_TICKET_STATES),
        )
    ]
    if live:
        raise SettingsEditRefused(
            DefinitionSettingsRefusal.LIVE_WORK,
            f"{kind.value} {idx} has {len(live)} unfinished work ticket(s): {live}. Wait"
            " for them to finish, or cancel them, then edit its settings",
        )


async def _refuse_published(
    conn: asyncpg.Connection, t: DefinitionTable, kind: DefinitionKind, idx: int
) -> None:
    """Step 2b of the module docstring."""
    cited: list[str] = []
    for table in _HANDLE_TABLES[kind]:
        n = await conn.fetchval(
            f"SELECT count(*) FROM qiita.{table} WHERE {t.id_column} = $1 AND NOT retired",
            idx,
        )
        if n:
            cited.append(f"{n} {table} row(s)")
    if cited:
        raise SettingsEditRefused(
            DefinitionSettingsRefusal.PUBLISHED,
            f"{kind.value} {idx} is cited by public handles that are not retired"
            f" ({', '.join(cited)}); a published output names the settings it was built"
            " under, so they are not edited",
        )


async def _columns_after_edit(
    conn: asyncpg.Connection,
    t: DefinitionTable,
    idx: int,
    *,
    workflow: str | None,
    version: str | None,
) -> dict[str, str]:
    """The workflow and version columns as the edit would leave them: the value given,
    else the stored one. Empty for an alignment."""
    if t.workflow_column is None or t.version_column is None:
        return {}
    row = await conn.fetchrow(
        f"SELECT {t.workflow_column} AS workflow, {t.version_column} AS version"
        f" FROM {t.table} WHERE {t.id_column} = $1",
        idx,
    )
    return {
        t.workflow_column: workflow if workflow is not None else row["workflow"],
        t.version_column: version if version is not None else row["version"],
    }


async def _params_taken_by(
    conn: asyncpg.Connection, t: DefinitionTable, params_hash: bytes, idx: int
) -> int | None:
    """Another definition of the table whose params_hash is `params_hash`, or None."""
    return await conn.fetchval(
        f"SELECT {t.id_column} FROM {t.table} WHERE params_hash = $1 AND {t.id_column} <> $2",
        params_hash,
        idx,
    )


def _params_taken(kind: DefinitionKind, idx: int, holder: str) -> SettingsEditRefused:
    return SettingsEditRefused(
        DefinitionSettingsRefusal.PARAMS_TAKEN,
        f"{holder} already has these params; {kind.value} {idx} cannot take them",
    )


async def _recompute_equivalences(conn: asyncpg.Connection, edited: DefinitionRow) -> list[int]:
    """Recompute `change` and `derived_only` of every live output equivalence naming
    `edited` that does not join, from its new params. Returns their idxs, ascending."""
    rows = await conn.fetch(
        "SELECT output_equivalence_idx, low_definition_ref, high_definition_ref"
        "  FROM qiita.output_equivalence"
        " WHERE definition_kind = $1 AND detached_at IS NULL"
        "   AND NOT qiita.output_equivalence_verdict_joins(verdict)"
        "   AND $2 IN (low_definition_ref, high_definition_ref)"
        " ORDER BY output_equivalence_idx",
        edited.kind.value,
        edited.idx,
    )
    repaired = []
    for row in rows:
        other_idx = (
            row["high_definition_ref"]
            if row["low_definition_ref"] == edited.idx
            else row["low_definition_ref"]
        )
        other = await fetch_definition(conn, edited.kind, other_idx)
        if other is None:
            raise RuntimeError(
                f"output_equivalence {row['output_equivalence_idx']} is live but"
                f" {edited.kind.value} {other_idx} is gone"
            )
        low, high = (edited, other) if edited.idx < other_idx else (other, edited)
        try:
            change = check_open(low, high)
        except EquivalenceRefused as exc:
            raise EquivalenceRefused(
                exc.reason,
                f"the edit would leave output_equivalence {row['output_equivalence_idx']}"
                f" invalid: {exc}",
                output_equivalence_idx=[row["output_equivalence_idx"]],
            ) from exc
        await conn.execute(
            "UPDATE qiita.output_equivalence SET change = $2::jsonb, derived_only = $3"
            " WHERE output_equivalence_idx = $1",
            row["output_equivalence_idx"],
            json.dumps(change),
            is_derived_only(edited.kind, low.params, high.params, change),
        )
        repaired.append(row["output_equivalence_idx"])
    return repaired
