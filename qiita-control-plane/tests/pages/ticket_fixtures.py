"""API answers for the ticket page tests: ticket, summary, step and log bodies in
the shapes the work-ticket routes answer (each is validated by the model the page
reads it with)."""

from typing import Any

from qiita_common.models import WorkTicketState

from .conftest import stub_session

# The principal `conftest.stub_session` signs in as.
ORIGINATOR = stub_session().session.principal_idx  # type: ignore[union-attr]
ACTION = ("read-mask", "2026.1")
_TIME = "2026-12-26T10:00:00+00:00"


def ticket_body(idx: int = 81234, **overrides: Any) -> dict[str, Any]:
    """A `WorkTicket` body; with `current_step_*` overrides, a `WorkTicketSummary`."""
    body: dict[str, Any] = {
        "work_ticket_idx": idx,
        "action_id": ACTION[0],
        "action_version": ACTION[1],
        "originator_principal_idx": ORIGINATOR,
        "scope_target": {"kind": "prep_sample", "prep_sample_idx": 42},
        "action_context": {},
        "state": WorkTicketState.PROCESSING.value,
        "created_at": _TIME,
        "updated_at": _TIME,
    }
    body.update(overrides)
    return body


def summary_body(
    *,
    counts: dict[str, int] | None = None,
    running: list[dict[str, Any]] | None = None,
    attention: list[dict[str, Any]] | None = None,
    running_total: int | None = None,
    attention_total: int | None = None,
) -> dict[str, Any]:
    running = running or []
    attention = attention or []
    all_counts = {state.value: 0 for state in WorkTicketState}
    all_counts.update(counts or {})

    def group(rows: list[dict[str, Any]], total: int | None) -> dict[str, Any]:
        total = len(rows) if total is None else total
        return {"tickets": rows, "total": total, "truncated": total > len(rows)}

    return {
        "counts_by_state": all_counts,
        "running_now": group(running, running_total),
        "needs_attention": group(attention, attention_total),
    }


def step_row(index: int, name: str, attempt: int = 0, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "step_index": index,
        "step_name": name,
        "attempt": attempt,
        "state": "completed",
        "compute_target": "slurm",
        "slurm_job_id": 1000 + index,
        "created_at": _TIME,
        "updated_at": _TIME,
    }
    row.update(overrides)
    return row


def steps_body(idx: int, rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {"work_ticket_idx": idx, "steps": rows}


def logs_body(idx: int, index: int, name: str, **overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "work_ticket_idx": idx,
        "step_index": index,
        "attempt": 0,
        "step_name": name,
        "stdout": "line one\nline two",
        "stderr": "warning: <careful>",
        "stdout_truncated": False,
        "stderr_truncated": True,
    }
    body.update(overrides)
    return body


def action_list(*pairs: tuple[str, str]) -> dict[str, Any]:
    return {
        "actions": [
            {
                "action_id": action_id,
                "action_version": version,
                "target_kind": "prep_sample",
                "description": None,
                "human_roles": ["user"],
                "service": False,
            }
            for action_id, version in pairs
        ]
    }
