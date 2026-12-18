"""Submit one `assembly-placement` ticket per completed long-read-assembly run whose
placement is not current on a reference's active krepp build.

A run's placement is **current** when a run of the placement processing minted for
it with that build, the krepp that the control plane links, the backfill's cap
fraction and the JEST and N-join settings the control plane holds
(`runner.placement_settings_params`) was placed over the membership the lake holds now
(`GET /reference/{idx}/placement-run/current`, which asks the data plane). Every
other completed run is a candidate: never placed, placed on another build, by
another krepp, at another cap fraction or with other JEST or N-join settings, or
placed before a re-assembly changed its membership. Each placement's rows are keyed
by its own processing_idx (`placement_load`), so placements made with other settings
stay in the lake beside the new one.

Candidates are the runs whose `qiita.assembly_sample` gate reads `completed`, of any
long-read-assembly version and any assembly processing that is not deprecated. A run
whose prep_sample has an unfinished ticket that places it is in flight. A run has
deprecated placement settings when the placement processing that today's settings
mint for it is deprecated: `qiita.mint_processing` refuses it, so it is not submitted.
A run is residue when the placement would refuse it: a membership row without a genome (1.0.0
and 1.0.1 runs until `backfill/assembly_genome.py` fills them), or a contig in two
subjects. At most one ticket per prep_sample per pass; the runs are read in
`processing_idx` order, so the oldest run of a prep_sample goes first.

It writes nothing itself: the placement runs as a work ticket.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum

import asyncpg
import httpx
from qiita_common.actions import ASSEMBLY_SAMPLE_TABLE, LONG_READ_ASSEMBLY_ACTION_ID
from qiita_common.hashing import canonical_params_hash
from qiita_common.krepp import PLACEMENT_REFERENCE_IDX_BINDING
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    CurrentPlacementRuns,
    ProcessingStatus,
    ScopeTargetKind,
)
from qiita_common.placement_constants import CAP_FRACTION_BINDING

from ..repositories.assembly import ASSEMBLY_SAMPLE_COMPLETED
from ..runner import ASSEMBLY_PROCESSING_IDX_BINDING, placement_processing_params

PLACEMENT_ACTION_ID = "assembly-placement"
PLACEMENT_ACTION_VERSION = "1.0.0"

# Every completed run of the long-read-assembly workflow with its Postgres membership
# counts, and an unfinished ticket of its prep_sample that is fixed to a krepp build, or
# not yet dispatched with a placement context, if any.
_RUNS_SQL = f"""
SELECT s.prep_sample_idx, s.processing_idx,
       m.total AS membership_rows, m.missing AS membership_without_genome,
       m.doubled AS membership_doubled,
       f.work_ticket_idx AS in_flight_ticket
  FROM {ASSEMBLY_SAMPLE_TABLE} s
  JOIN qiita.processing p USING (processing_idx)
  CROSS JOIN LATERAL (
        SELECT count(*) AS total, count(*) FILTER (WHERE am.genome_idx IS NULL) AS missing,
               count(*) - count(DISTINCT am.feature_idx) AS doubled
          FROM qiita.assembly_membership am
         WHERE am.prep_sample_idx = s.prep_sample_idx
           AND am.processing_idx = s.processing_idx
       ) m
  LEFT JOIN LATERAL (
        SELECT wt.work_ticket_idx
          FROM qiita.work_ticket wt
         WHERE wt.prep_sample_idx = s.prep_sample_idx
           AND wt.state = ANY($4::qiita.work_ticket_state[])
           AND (wt.reference_index_idx IS NOT NULL OR wt.action_context ? $5)
         ORDER BY wt.work_ticket_idx
         LIMIT 1
       ) f ON true
 WHERE p.workflow = $1
   AND p.status <> $2
   AND s.state = $3
 ORDER BY s.prep_sample_idx, s.processing_idx
"""


class RunStatus(StrEnum):
    WRITABLE = "writable"
    CURRENT = "current"
    IN_FLIGHT = "in flight"
    DEPRECATED_SETTINGS = "deprecated placement settings"
    RESIDUE = "residue"


@dataclass(frozen=True, slots=True)
class Run:
    prep_sample_idx: int
    processing_idx: int
    status: RunStatus
    reason: str = ""

    def submit_body(self, reference_idx: int, cap_fraction: float) -> dict:
        """The `POST /work-ticket` body placing this run on `reference_idx`'s active
        build at `cap_fraction`."""
        return {
            "action_id": PLACEMENT_ACTION_ID,
            "action_version": PLACEMENT_ACTION_VERSION,
            "scope_target": {
                "kind": ScopeTargetKind.PREP_SAMPLE.value,
                "prep_sample_idx": self.prep_sample_idx,
            },
            "action_context": {
                ASSEMBLY_PROCESSING_IDX_BINDING: self.processing_idx,
                PLACEMENT_REFERENCE_IDX_BINDING: reference_idx,
                CAP_FRACTION_BINDING: cap_fraction,
            },
        }


@dataclass(frozen=True, slots=True)
class BackfillPlan:
    current: CurrentPlacementRuns
    runs: list[Run]

    def by_status(self, status: RunStatus) -> list[Run]:
        return [r for r in self.runs if r.status == status]


def _classify(
    row: asyncpg.Record, current: set[tuple[int, int]], deprecated: dict[int, int]
) -> Run:
    key = {"prep_sample_idx": row["prep_sample_idx"], "processing_idx": row["processing_idx"]}
    if (row["prep_sample_idx"], row["processing_idx"]) in current:
        return Run(**key, status=RunStatus.CURRENT)
    if row["in_flight_ticket"] is not None:
        return Run(
            **key,
            status=RunStatus.IN_FLIGHT,
            reason=f"ticket {row['in_flight_ticket']} places the prep_sample",
        )
    if row["processing_idx"] in deprecated:
        return Run(
            **key,
            status=RunStatus.DEPRECATED_SETTINGS,
            reason=f"placement processing {deprecated[row['processing_idx']]} is deprecated",
        )
    if row["membership_rows"] == 0:
        return Run(**key, status=RunStatus.RESIDUE, reason="no assembly_membership rows")
    if row["membership_doubled"]:
        return Run(
            **key,
            status=RunStatus.RESIDUE,
            reason=f"{row['membership_doubled']} assembly_membership rows put a contig in a"
            " second subject",
        )
    if row["membership_without_genome"]:
        return Run(
            **key,
            status=RunStatus.RESIDUE,
            reason=f"{row['membership_without_genome']} of {row['membership_rows']}"
            " assembly_membership rows without a genome",
        )
    return Run(**key, status=RunStatus.WRITABLE)


async def _deprecated_placements(
    pool: asyncpg.Pool, current: CurrentPlacementRuns, assembly_processing_idxs: set[int]
) -> dict[int, int]:
    """Assembly processing_idx -> the deprecated placement processing that `current`'s
    settings mint for it, found by the params hash that the runner's mint looks up
    (`runner.placement_processing_params`)."""
    by_hash = {
        canonical_params_hash(
            placement_processing_params(
                assembly_processing_idx=q,
                reference_index_idx=current.reference_index_idx,
                placer_version=current.placer_version,
                cap_fraction=current.cap_fraction,
            )
        ): q
        for q in assembly_processing_idxs
    }
    rows = await pool.fetch(
        "SELECT processing_idx, params_hash FROM qiita.processing"
        " WHERE params_hash = ANY($1::bytea[]) AND status = $2",
        list(by_hash),
        ProcessingStatus.DEPRECATED.value,
    )
    return {by_hash[bytes(r["params_hash"])]: r["processing_idx"] for r in rows}


async def plan_backfill(pool: asyncpg.Pool, current: CurrentPlacementRuns) -> BackfillPlan:
    """Read-only: every completed long-read-assembly run, classified against
    `current`."""
    rows = await pool.fetch(
        _RUNS_SQL,
        LONG_READ_ASSEMBLY_ACTION_ID,
        ProcessingStatus.DEPRECATED.value,
        ASSEMBLY_SAMPLE_COMPLETED,
        list(NON_TERMINAL_WORK_TICKET_STATES),
        PLACEMENT_REFERENCE_IDX_BINDING,
    )
    keys = {(r.prep_sample_idx, r.assembly_processing_idx) for r in current.runs}
    deprecated = await _deprecated_placements(pool, current, {r["processing_idx"] for r in rows})
    return BackfillPlan(current=current, runs=[_classify(r, keys, deprecated) for r in rows])


@dataclass(slots=True)
class SubmitReport:
    submitted: list[tuple[Run, int]] = field(default_factory=list)
    deferred: list[Run] = field(default_factory=list)
    failed: list[tuple[Run, str]] = field(default_factory=list)
    not_attempted: list[Run] = field(default_factory=list)


def submit_runs(
    plan: BackfillPlan,
    *,
    submit: Callable[[dict], dict],
    limit: int | None = None,
    rate_seconds: float = 0.0,
    sleep: Callable[[float], None] = time.sleep,
) -> SubmitReport:
    """Submit a placement ticket for each writable run through `submit` (a
    `POST /work-ticket` returning the response body), at most one per prep_sample:
    the runner refuses a placement while an older one of the same prep_sample is
    unfinished (`runner._placement`). A refused submission is recorded and the loop
    carries on; `limit` caps the attempts, refused ones included."""
    if limit is not None and limit <= 0:
        raise ValueError(f"limit must be positive, got {limit}")
    busy = {r.prep_sample_idx for r in plan.by_status(RunStatus.IN_FLIGHT)}
    report = SubmitReport()
    attempts = 0
    for run in plan.by_status(RunStatus.WRITABLE):
        if run.prep_sample_idx in busy:
            report.deferred.append(run)
            continue
        if limit is not None and attempts >= limit:
            report.not_attempted.append(run)
            continue
        if attempts and rate_seconds > 0:
            sleep(rate_seconds)
        attempts += 1
        busy.add(run.prep_sample_idx)
        try:
            body = submit(run.submit_body(plan.current.reference_idx, plan.current.cap_fraction))
        except httpx.HTTPStatusError as exc:
            report.failed.append((run, f"{exc.response.status_code}: {exc.response.text}"))
            continue
        except httpx.HTTPError as exc:
            report.failed.append((run, f"{type(exc).__name__}: {exc}"))
            continue
        report.submitted.append((run, body["work_ticket_idx"]))
    return report
