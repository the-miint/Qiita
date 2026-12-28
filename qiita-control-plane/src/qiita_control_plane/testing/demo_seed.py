"""Fake data for looking at the web pages: `make demo` and the browser tier.

`seed_demo` fills an empty, migrated database with each case the pages show: users
of each system role and one who has not accepted the terms; studies the user owns,
studies shared with them, other users' private studies and public ones
(`PUBLIC_STUDY_COUNT` public in all); references; actions the user may run; and
work tickets in every state, including a FAILED retriable ticket (listed under
"needs your attention"), a dismissed one, and a COMPLETED ticket whose follow-on
was refused.

`seed_public_studies` inserts public studies in one statement, for a caller that
needs only the volume (a benchmark of the study list).

The seed writes rows directly, not through the API, so it runs before the control
plane starts. Each study gets its public handle from the database's own trigger
(`qiita.exported_entity`), as a study created through the API does.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import timedelta

import asyncpg
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, SystemRole
from qiita_common.backend_failure import FailureKind
from qiita_common.models import (
    ComputeTarget,
    FailureType,
    ReferenceStatus,
    ScopeTargetKind,
    StepProgressState,
    Tier,
    WorkTicketFailureStage,
    WorkTicketState,
)

from .db_seeds import record_terms_acceptance

# The number of public studies `seed_demo` leaves in the database, the volume the
# study list is designed for.
PUBLIC_STUDY_COUNT = 4000

# Words the public studies' titles and abstracts are built from, so the study list's
# search finds some and not others.
_HABITATS = (
    "soil",
    "marine sediment",
    "human gut",
    "built environment",
    "freshwater",
    "plant root",
)
_PLACES = ("San Diego", "Oaxaca", "Svalbard", "Lake Malawi", "the Atacama", "Borneo")


@dataclass(frozen=True)
class DemoUser:
    principal_idx: int
    display_name: str
    email: str
    system_role: SystemRole
    accepted_terms: bool


@dataclass(frozen=True)
class DemoStudy:
    study_idx: int
    handle: str
    title: str


@dataclass
class DemoSeed:
    """What `seed_demo` created. `users` is keyed by `DEMO_ROLES`' names plus
    `"other"` (the owner of the studies shared with `user`) and `"no_terms"`."""

    users: dict[str, DemoUser]
    own_study: DemoStudy
    shared_study: DemoStudy
    private_study: DemoStudy
    public_study: DemoStudy
    reference_idxs: list[int]
    # work_ticket_idx by case name (`_TICKET_CASES`).
    tickets: dict[str, int] = field(default_factory=dict)


# The viewing roles of a signed-in user, by name. The name is what the demo's
# switcher and the browser tier call each one.
DEMO_ROLES: dict[str, SystemRole] = {
    "user": SystemRole.USER,
    "wet_lab_admin": SystemRole.WET_LAB_ADMIN,
    "admin": SystemRole.SYSTEM_ADMIN,
}

_DEMO_ACTIONS = (
    ("reference-index-build", "2026.1", "Build the search indexes of a reference."),
    ("reference-load", "2026.1", "Load a reference's sequences into the lake."),
)
_STEPS = ("resolve inputs", "build index", "register files")


async def _insert_user(
    conn: asyncpg.Connection,
    *,
    display_name: str,
    system_role: SystemRole,
    accept_terms: bool,
) -> DemoUser:
    idx = await conn.fetchval(
        "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
        " VALUES ($1, $2, $3) RETURNING idx",
        display_name,
        system_role,
        SYSTEM_PRINCIPAL_IDX,
    )
    email = f"{display_name}@example.com"
    await conn.execute(
        "INSERT INTO qiita.user (principal_idx, email, affiliation, address, phone)"
        " VALUES ($1, $2, 'UC San Diego', '9500 Gilman Dr, La Jolla, CA', '+1 858 555 0100')",
        idx,
        email,
    )
    if accept_terms:
        await record_terms_acceptance(conn, idx)
    return DemoUser(idx, display_name, email, system_role, accept_terms)


async def _insert_study(
    conn: asyncpg.Connection,
    *,
    owner_idx: int,
    title: str,
    default_tier: Tier,
    abstract: str | None = None,
    alias: str | None = None,
) -> DemoStudy:
    row = await conn.fetchrow(
        "INSERT INTO qiita.study (owner_idx, created_by_idx, title, alias, abstract, default_tier)"
        " VALUES ($1, $1, $2, $3, $4, $5::qiita.tier) RETURNING idx",
        owner_idx,
        title,
        alias,
        abstract,
        default_tier,
    )
    await conn.execute(
        "INSERT INTO qiita.study_access (study_idx, principal_idx, access_tier, granted_by_idx)"
        " VALUES ($1, $2, $3::qiita.tier, $2)",
        row["idx"],
        owner_idx,
        Tier.ADMIN,
    )
    handle = await _study_handle(conn, row["idx"])
    return DemoStudy(row["idx"], handle, title)


async def _study_handle(conn: asyncpg.Connection, study_idx: int) -> str:
    return await conn.fetchval(
        "SELECT export_entity_id FROM qiita.exported_entity WHERE study_idx = $1", study_idx
    )


async def seed_public_studies(conn: asyncpg.Connection, *, owner_idx: int, count: int) -> int:
    """Insert `count` public studies owned by `owner_idx`, each with the owner's ADMIN
    access row, in two statements; return how many were inserted. Titles and
    abstracts vary over a few habitats and places."""
    habitats = list(_HABITATS)
    places = list(_PLACES)
    inserted = await conn.fetch(
        "INSERT INTO qiita.study (owner_idx, created_by_idx, title, alias, abstract, default_tier)"
        " SELECT $1, $1,"
        "   initcap(($2::text[])[1 + n % cardinality($2::text[])]) || ' microbiome survey '"
        "     || n || ', ' || ($3::text[])[1 + n % cardinality($3::text[])],"
        "   'survey-' || n,"
        "   'Samples of ' || ($2::text[])[1 + n % cardinality($2::text[])]"
        "     || ' collected in ' || ($3::text[])[1 + (n / 7) % cardinality($3::text[])]"
        "     || ', sequenced by shotgun metagenomics.',"
        "   $5::qiita.tier"
        " FROM generate_series(1, $4::int) AS n"
        " RETURNING idx",
        owner_idx,
        habitats,
        places,
        count,
        Tier.PUBLIC,
    )
    await conn.execute(
        "INSERT INTO qiita.study_access (study_idx, principal_idx, access_tier, granted_by_idx)"
        " SELECT idx, $1, $3::qiita.tier, $1 FROM unnest($2::bigint[]) AS idx",
        owner_idx,
        [row["idx"] for row in inserted],
        Tier.ADMIN,
    )
    return len(inserted)


async def _insert_action(conn: asyncpg.Connection, action_id: str, version: str, text: str) -> None:
    await conn.execute(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, description, scopes, audience, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling)"
        " VALUES ($1, $2, $5::qiita.scope_target_kind, $3, '{}'::text[], $4::jsonb,"
        "         '[]'::jsonb, 4, 16, '4 hours')",
        action_id,
        version,
        text,
        json.dumps({"service": False, "human_roles": [str(role) for role in DEMO_ROLES.values()]}),
        ScopeTargetKind.REFERENCE,
    )


# Each ticket case: (state, failure type, follow-on error, dismissed, extra columns).
# The ages are how long before the seed each ticket was created.
_TICKET_CASES: dict[str, dict[str, object]] = {
    "pending_held": {
        "state": WorkTicketState.PENDING,
        "dispatch_held": True,
        "age": timedelta(minutes=3),
    },
    "queued": {"state": WorkTicketState.QUEUED, "age": timedelta(minutes=8)},
    "processing": {
        "state": WorkTicketState.PROCESSING,
        "started": True,
        "age": timedelta(minutes=1),
    },
    "completed": {"state": WorkTicketState.COMPLETED, "age": timedelta(days=2)},
    "completed_follow_on_error": {
        "state": WorkTicketState.COMPLETED,
        "follow_on_error": "the follow-on action reference-load 2026.1 is not enabled",
        "age": timedelta(days=1),
    },
    "failed_retriable": {
        "state": WorkTicketState.FAILED,
        "failure_type": FailureType.RETRIABLE,
        "failure_reason": "the compute node ran out of memory",
        "age": timedelta(hours=5),
    },
    "failed_retriable_dismissed": {
        "state": WorkTicketState.FAILED,
        "failure_type": FailureType.RETRIABLE,
        "failure_reason": "the SLURM job was preempted",
        "dismissed": True,
        "age": timedelta(days=3),
    },
    "failed_permanent": {
        "state": WorkTicketState.FAILED,
        "failure_type": FailureType.PERMANENT,
        "failure_reason": "the reference has no sequences",
        "age": timedelta(days=4),
    },
    "no_data": {"state": WorkTicketState.NO_DATA, "age": timedelta(days=6)},
    "cancelled": {"state": WorkTicketState.CANCELLED, "age": timedelta(days=7)},
}
# The states a ticket has not started running in: it has no step rows and no start.
_NOT_STARTED = frozenset({WorkTicketState.PENDING, WorkTicketState.QUEUED})


async def _insert_ticket(
    conn: asyncpg.Connection, *, originator_idx: int, reference_idx: int, case: dict[str, object]
) -> int:
    action_id, version, _ = _DEMO_ACTIONS[0]
    state = case["state"]
    failed = state is WorkTicketState.FAILED
    on_success = None
    if case.get("follow_on_error"):
        follow_on_id, follow_on_version, _ = _DEMO_ACTIONS[1]
        on_success = f'{{"action_id": "{follow_on_id}", "action_version": "{follow_on_version}"}}'
    idx = await conn.fetchval(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  reference_idx, state, failure_type, failure_stage, failure_step_name,"
        "  failure_reason, dispatch_held, on_success, follow_on_error, created_at,"
        "  started_at)"
        " VALUES ($1, $2, $3, $15::qiita.scope_target_kind, $4, $5::qiita.work_ticket_state,"
        "         $6::qiita.failure_type, $7::qiita.work_ticket_failure_stage, $8, $9,"
        "         $10, $11::jsonb, $12, now() - $13::interval,"
        "         CASE WHEN $14 THEN now() - $13::interval END)"
        " RETURNING work_ticket_idx",
        action_id,
        version,
        originator_idx,
        reference_idx,
        state,
        case.get("failure_type"),
        WorkTicketFailureStage.STEP_RUN if failed else None,
        _STEPS[1] if failed else None,
        case.get("failure_reason"),
        bool(case.get("dispatch_held", False)),
        on_success,
        case.get("follow_on_error"),
        case["age"],
        bool(case.get("started", False)) or state not in _NOT_STARTED,
        ScopeTargetKind.REFERENCE,
    )
    await _insert_steps(conn, idx, state)
    if case.get("dismissed"):
        await conn.execute(
            "INSERT INTO qiita.work_ticket_dismissal"
            " (work_ticket_idx, dismissed_state, dismissed_by_idx) VALUES ($1, $2, $3)",
            idx,
            state,
            originator_idx,
        )
    return idx


async def _insert_steps(
    conn: asyncpg.Connection, work_ticket_idx: int, state: WorkTicketState
) -> None:
    """The step rows a ticket in `state` has: none before it runs (or when it was
    cancelled before); every step completed once it completed; the first done and
    the second running or failed otherwise."""
    if state in _NOT_STARTED or state is WorkTicketState.CANCELLED:
        return
    if state in (WorkTicketState.COMPLETED, WorkTicketState.NO_DATA):
        rows = [(i, StepProgressState.COMPLETED) for i in range(len(_STEPS))]
    elif state is WorkTicketState.FAILED:
        rows = [(0, StepProgressState.COMPLETED), (1, StepProgressState.FAILED)]
    else:
        rows = [(0, StepProgressState.COMPLETED), (1, StepProgressState.RUNNING)]
    for index, step_state in rows:
        failed = step_state is StepProgressState.FAILED
        await conn.execute(
            "INSERT INTO qiita.work_ticket_step"
            " (work_ticket_idx, step_index, step_name, compute_target, state,"
            "  slurm_job_id, job_name, failure_kind, failure_reason)"
            " VALUES ($1, $2, $3, $9, $4, $5, $6, $7, $8)",
            work_ticket_idx,
            index,
            _STEPS[index],
            step_state,
            900000 + work_ticket_idx * 10 + index,
            f"qiita-{work_ticket_idx}-{index}",
            FailureKind.OOM_KILLED if failed else None,
            "the compute node ran out of memory" if failed else None,
            ComputeTarget.SLURM,
        )


async def seed_demo(pool: asyncpg.Pool) -> DemoSeed:
    """Fill a migrated database that holds no users yet with the demo's data, in one
    transaction; return what it created."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            users: dict[str, DemoUser] = {}
            for name, role in DEMO_ROLES.items():
                users[name] = await _insert_user(
                    conn, display_name=f"demo-{name}", system_role=role, accept_terms=True
                )
            users["other"] = await _insert_user(
                conn, display_name="demo-colleague", system_role=SystemRole.USER, accept_terms=True
            )
            users["no_terms"] = await _insert_user(
                conn,
                display_name="demo-new-user",
                system_role=SystemRole.USER,
                accept_terms=False,
            )
            me = users["user"].principal_idx
            other = users["other"].principal_idx

            own = await _insert_study(
                conn,
                owner_idx=me,
                title="Soil microbiome of coastal sage scrub",
                alias="sage-scrub",
                abstract="Shotgun metagenomes of soil cores from three coastal sage sites.",
                default_tier=Tier.MEMBER,
            )
            shared = await _insert_study(
                conn,
                owner_idx=other,
                title="Infant gut microbiome, first year of life",
                alias="infant-gut",
                abstract="Monthly stool samples from a birth cohort.",
                default_tier=Tier.MEMBER,
            )
            await conn.execute(
                "INSERT INTO qiita.study_access"
                " (study_idx, principal_idx, access_tier, granted_by_idx)"
                " VALUES ($1, $2, $4::qiita.tier, $3)",
                shared.study_idx,
                me,
                other,
                Tier.VIEWER,
            )
            private = await _insert_study(
                conn,
                owner_idx=other,
                title="Unpublished hot spring mats",
                default_tier=Tier.MEMBER,
            )
            public = await _insert_study(
                conn,
                owner_idx=me,
                title="Marine sediment cores from the Salton Sea",
                alias="salton-sediment",
                abstract="Sediment cores sampled every 10 cm, sequenced by shotgun metagenomics.",
                default_tier=Tier.PUBLIC,
            )
            await seed_public_studies(conn, owner_idx=other, count=PUBLIC_STUDY_COUNT - 1)

            reference_idxs = []
            for name, version, kind, status in (
                ("GTDB", "r220", "sequence_reference", ReferenceStatus.ACTIVE),
                ("WoL", "3", "sequence_reference", ReferenceStatus.ACTIVE),
                ("human-host", "GRCh38", "sequence_reference", ReferenceStatus.LOADING),
                ("NCBI taxonomy", "2026-12", "taxonomy_authority", ReferenceStatus.ACTIVE),
            ):
                reference_idxs.append(
                    await conn.fetchval(
                        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
                        " VALUES ($1, $2, $3, $4, $5) RETURNING reference_idx",
                        name,
                        version,
                        kind,
                        status,
                        users["admin"].principal_idx,
                    )
                )

            for action_id, version, text in _DEMO_ACTIONS:
                await _insert_action(conn, action_id, version, text)

            seed = DemoSeed(
                users=users,
                own_study=own,
                shared_study=shared,
                private_study=private,
                public_study=public,
                reference_idxs=reference_idxs,
            )
            # A reference holds one in-flight ticket per action
            # (`work_ticket_one_in_flight_per_reference`), so the tickets take turns.
            for number, (name, case) in enumerate(_TICKET_CASES.items()):
                seed.tickets[name] = await _insert_ticket(
                    conn,
                    originator_idx=me,
                    reference_idx=reference_idxs[number % len(reference_idxs)],
                    case=case,
                )
    return seed
