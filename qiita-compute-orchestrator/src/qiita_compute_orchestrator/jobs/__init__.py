"""Native-step jobs package.

Every Python module under this package (except `__init__` and `__main__`)
is a native job: it exports an `Inputs` Pydantic model declaring its
input contract and an `async def execute(inputs, workspace) -> dict[str, Path]`
function doing the work. The framework dispatcher `run_native_job`
below imports a module by name, validates raw inputs against the
module's `Inputs` schema, and invokes `execute()`. The dispatcher is
the single source of error classification — both `LocalBackend`
(in-process dispatch) and the shared SLURM launcher (`__main__.py`)
funnel through here so failures map to typed `BackendFailure` values
the same way regardless of runtime.

Location decision: native jobs live nested inside
`qiita-compute-orchestrator` rather than as a top-level `qiita-jobs/`
package because (a) they share the orchestrator's runtime environment,
(b) co-locating with the dispatcher avoids cross-package import
gymnastics, and (c) the set of native jobs is too small today to
justify its own `pyproject.toml`. If `jobs/` grows into a real domain
with its own evolution cadence, extract to a top-level `qiita-jobs/`
package and update the orchestrator to depend on it.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
import types
from datetime import timedelta
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ValidationError
from qiita_common.actions import NATIVE_MODULE_PREFIX
from qiita_common.backend_failure import BackendFailure, FailureKind, StepNoData
from qiita_common.data_plane_errors import is_data_plane_transient
from qiita_common.models import ScopeTargetKind, WorkTicketFailureStage


class JobResourcePlan(BaseModel):
    """Optional per-axis resource hint returned inside a `JobPlan`.

    Any field left None means "no opinion — use the workflow baseline" for that
    axis. The control plane composes a non-None value by LOWERING the step
    below its YAML baseline (down-sizing a small input); escalation remains the
    only up-sizing path, so a value ABOVE baseline is a no-op. There is
    deliberately no `gpu` axis: GPU need is a property of the algorithm, not the
    input size, and the down-only `min()` composition would be a footgun for it
    (it could zero out a GPU a job requires) — add it, with its own composition
    rule, only when a GPU job needs input-driven GPU sizing.

    Caveat on `cpu`: unlike `mem_gb` (grown after OOM) and `walltime` (grown
    after TIMEOUT), `cpu` has NO escalation backstop — a down-sized `cpu` is
    never raised back on retry. A too-low `cpu` recovers only indirectly: the
    resulting slowness pushes the step toward TIMEOUT, and walltime escalation
    grows the wall clock to absorb it, up to the walltime ceiling (past which it
    fails as walltime-exhaustion, not a cpu recovery). Latent today — qc sizes
    only `walltime`; size `cpu` from `plan()` only for a job that can tolerate
    that one-way floor."""

    cpu: int | None = None
    mem_gb: int | None = None
    walltime: timedelta | None = None


class JobPlan(BaseModel):
    """What a native job's optional `plan(inputs)` returns — an advisory sizing
    hint the control plane reads before submit. Empty (`resources=None`) is the
    valid no-op a job with no opinion returns; the CP then uses the baseline
    unchanged. Wrapped (not a bare `JobResourcePlan`) so future planning facets
    (e.g. output-schema declaration, work partitioning) can be added without a
    breaking change to the `plan()` contract."""

    resources: JobResourcePlan | None = None


def _contract_violation(*, step_name: str, reason: str) -> BackendFailure:
    return BackendFailure(
        kind=FailureKind.CONTRACT_VIOLATION,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name=step_name,
        reason=reason,
    )


# Per-scope idx scalars merged into raw_inputs before `Inputs.model_validate`.
# A SCOPE_SCALARS_BY_KIND[kind] entry lists which scope_target keys the
# framework flows through to native jobs under that kind. Job `Inputs`
# models declare which they expect (e.g. fastq_to_parquet's Inputs has
# `prep_sample_idx: int`); a mismatch surfaces as BAD_INPUT via the
# Pydantic validator.
SCOPE_SCALARS_BY_KIND: dict[str, frozenset[str]] = {
    ScopeTargetKind.REFERENCE.value: frozenset({"reference_idx"}),
    ScopeTargetKind.STUDY_PREP.value: frozenset({"study_idx", "prep_idx"}),
    ScopeTargetKind.PREP_SAMPLE.value: frozenset({"prep_sample_idx"}),
    ScopeTargetKind.SEQUENCED_POOL.value: frozenset({"sequenced_pool_idx", "sequencing_run_idx"}),
    # A block spans MANY prep_samples, so there is no single prep_sample_idx to
    # flow — the block's native jobs (qc, host_filter) read prep_sample_idx
    # per-row from the reads parquet instead. The block↔sample cover-map and the
    # mask identity live on the control-plane side (block_member, work_ticket.
    # mask_idx), which the reconcile primitive reads directly; the kernels need
    # no block scalar. So the block arm is deliberately empty — present only so
    # flatten_native_inputs doesn't reject a block-scoped ticket as an unknown
    # kind.
    ScopeTargetKind.BLOCK.value: frozenset(),
}

# Framework scalars that get merged into raw_inputs before
# `Inputs.model_validate`. A step `inputs:` entry sharing one of these
# names would silently shadow the work-ticket value; `flatten_native_inputs`
# rejects the collision so LocalBackend and the SLURM launcher behave
# the same way. Public-ish — tests parameterize over it so adding a
# new reserved name doesn't need a sweep of hardcoded string assertions.
# Union of every scope's idx scalars plus the always-on work_ticket_idx,
# so the collision check stays scope-agnostic (an inputs map cannot use
# a name reserved under ANY scope, even if the current ticket is on a
# different scope — keeps job modules portable across scopes).
RESERVED_INPUT_KEYS: frozenset[str] = frozenset(
    {"work_ticket_idx"} | {key for scalars in SCOPE_SCALARS_BY_KIND.values() for key in scalars}
)


def flatten_native_inputs(
    inputs: dict[str, Any],
    *,
    step_name: str,
    scope_target: dict[str, Any],
    work_ticket_idx: int,
) -> dict[str, Any]:
    """Build the `raw_inputs` dict `Inputs.model_validate` consumes.

    Both LocalBackend and the SLURM launcher route through this helper
    so the reserved-key check fires symmetrically. Raises a typed
    BackendFailure(CONTRACT_VIOLATION) on collision — the runner sees
    the same shape regardless of which backend produced the violation.

    `scope_target` is the work ticket's discriminated-union scope
    (matching `qiita_common.models.ScopeTarget`); the kind discriminator
    selects which idx scalars get merged (e.g. `reference_idx` for a
    REFERENCE-scoped ticket, `prep_sample_idx` for a
    PREP_SAMPLE-scoped one). An unknown kind surfaces as a
    CONTRACT_VIOLATION — this is the dispatcher boundary, the only
    place where scope-target shape mismatches can land.

    `step_name` is the YAML step name (e.g. "fastq"); failures carry it
    on BackendFailure.step_name to match the work_ticket failure-attribution
    contract.
    """
    overlap = sorted(RESERVED_INPUT_KEYS & inputs.keys())
    if overlap:
        raise _contract_violation(
            step_name=step_name,
            reason=f"step `inputs:` cannot use framework-reserved names: {overlap}",
        )
    kind = scope_target.get("kind")
    scalar_keys = SCOPE_SCALARS_BY_KIND.get(kind) if isinstance(kind, str) else None
    if scalar_keys is None:
        raise _contract_violation(
            step_name=step_name,
            reason=f"scope_target has unknown kind: {kind!r}",
        )
    scope_scalars = {key: scope_target[key] for key in scalar_keys}
    return {**inputs, **scope_scalars, "work_ticket_idx": work_ticket_idx}


async def run_native_job(
    module_name: str,
    raw_inputs: dict[str, Any],
    workspace: Path,
    *,
    step_name: str,
) -> dict[str, Path]:
    """Dispatch a native job. Returns the job's output map.

    `step_name` is the YAML step name (e.g. "fastq") — the same value
    `qiita.work_ticket.failure_step_name` records on failure. All
    `BackendFailure` raises below carry it; the `module_name` stays in
    the reason text for operator-side debugging.

    Maps known internal failures to typed `BackendFailure`:
    - Module path outside `NATIVE_MODULE_PREFIX`, or module missing the
      `Inputs` / `execute` exports → CONTRACT_VIOLATION (permanent;
      the job tree is broken).
    - `Inputs.model_validate` rejects `raw_inputs`, or `execute` raises
      `FileNotFoundError` / a `ValueError` that is not a pyarrow one →
      BAD_INPUT (permanent; same inputs would fail the same way on retry).
    - `execute` raises one of the data plane's recoverable conditions
      (`qiita_common.data_plane_errors.is_data_plane_transient`) →
      DATA_PLANE_TRANSIENT (the runner re-dispatches the step).
    - `execute` raises `cp_retry.ControlPlaneUnreachable` (a CO→CP call that failed
      on a transient condition on every in-job attempt) → CONTROL_PLANE_UNREACHABLE
      (the runner re-dispatches the step).
    - `execute` raises a `NotImplementedError` that is not a pyarrow one →
      UNKNOWN_PERMANENT (the job module is a skeleton; auto-retry would not
      help).

    `StepNoData` raised by `execute` propagates UNCHANGED — it is a
    terminal no-data outcome (an empty FASTQ well), NOT a failure, so it
    must not be reclassified into a BackendFailure. Its `except` arm sits
    ABOVE the generic `except ValueError` so empty input no longer becomes
    BAD_INPUT; the backend hands it to the runner, which transitions the
    ticket to NO_DATA.

    Other exception types from `execute` propagate rather than being
    mapped to a `BackendFailure` here: the launcher (`jobs.__main__`)
    catches them, writes a failure receipt carrying the exception (the
    traceback goes to the stderr narrative), and leaves the final kind to
    the backend's state-based classification.
    Every pyarrow and Flight exception that
    `is_data_plane_transient` does not recognize propagates for the same reason, which is
    what the pyarrow arm's placement above the builtin arms buys: an
    `ArrowInvalid` is a `ValueError` and an `ArrowNotImplementedError` is a
    `NotImplementedError`, and neither is the thing those arms describe.
    """
    # Deferred: only the `except` arm below needs these, and importing both measured
    # ~50 ms with a warm file cache and +28 MiB maxrss (pyarrow 25.0.0, orchestrator
    # venv, an M1 Max) on every import of this package — the boot scan and the SLURM
    # launcher included.
    import pyarrow  # noqa: PLC0415
    import pyarrow.flight  # noqa: PLC0415

    # Deferred so that importing this package does not load httpx (`cp_retry`
    # imports it); nothing else on this package's import path does.
    from ..cp_retry import ControlPlaneUnreachable  # noqa: PLC0415

    if not module_name.startswith(NATIVE_MODULE_PREFIX):
        raise _contract_violation(
            step_name=step_name,
            reason=(
                f"native module path must start with {NATIVE_MODULE_PREFIX!r}; got {module_name!r}"
            ),
        )

    try:
        mod = importlib.import_module(module_name)
    except Exception as exc:
        # Anything raised during import (SyntaxError, NameError,
        # Pydantic model-construction failure, ...) is a job-tree
        # contract violation. Catch broadly here; the scope is the
        # import call only so dispatcher bugs below still surface.
        raise _contract_violation(
            step_name=step_name,
            reason=(
                f"failed to import native job module {module_name!r}: {type(exc).__name__}: {exc}"
            ),
        ) from exc

    mod_errors = validate_native_job_module(mod)
    if mod_errors:
        # Delegate to the same validator the boot scan uses so the
        # dispatcher and the lifespan scan disagree on nothing — the
        # operator sees the exact same message no matter which layer
        # surfaces the violation.
        raise _contract_violation(
            step_name=step_name,
            reason=f"native job {module_name!r}: {'; '.join(mod_errors)}",
        )
    # Validator guarantees both exports exist with the right shapes.
    Inputs = mod.Inputs
    execute = mod.execute

    try:
        inputs = Inputs.model_validate(raw_inputs)
    except ValidationError as exc:
        raise BackendFailure(
            kind=FailureKind.BAD_INPUT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=f"native job {module_name!r} input validation failed: {exc}",
        ) from exc

    try:
        return await execute(inputs, workspace)
    except StepNoData:
        # Terminal no-data outcome (an empty FASTQ well) — NOT a failure.
        # Re-raise unchanged so the backend round-trips it to the runner's
        # NO_DATA transition. Must sit ABOVE the generic `except ValueError`
        # below so empty input is never reclassified as BAD_INPUT.
        raise
    except ControlPlaneUnreachable as exc:
        raise BackendFailure(
            kind=FailureKind.CONTROL_PLANE_UNREACHABLE,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=f"native job {module_name!r}: {exc}",
        ) from exc
    except (pyarrow.ArrowException, pyarrow.flight.FlightError) as exc:
        # A pyarrow or Flight failure. Only the conditions the data plane is known
        # to recover from are classified — the same set the control plane's pre-loop
        # resolvers use, from one shared module so a reword in the data plane cannot
        # leave the two disagreeing. Everything else re-raises and propagates with
        # its traceback, which is what a job's own Arrow or Parquet failure should
        # do.
        #
        # This arm catches by type and sits ABOVE the `NotImplementedError` and
        # `ValueError` arms, because pyarrow's classes inherit from builtins that
        # those arms would otherwise claim first: the refusal arrives as
        # `ArrowInvalid`, which IS a ValueError, and an unsupported cast arrives as
        # `ArrowNotImplementedError`, which IS a NotImplementedError and would
        # otherwise be reported as a job module that ships without an `execute()`.
        # Both bases are listed because the two hierarchies overlap only in the
        # concrete classes: `FlightUnavailableError` is a `(FlightError,
        # ArrowException)`, while `FlightError` itself derives from `Exception`
        # alone (measured on pyarrow 23.0.1 and 25.0.0).
        if not is_data_plane_transient(exc):
            raise
        raise BackendFailure(
            kind=FailureKind.DATA_PLANE_TRANSIENT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=f"native job {module_name!r}: {exc}",
        ) from exc
    except NotImplementedError as exc:
        # Skeleton path: a job module that ships before its execute() is
        # written. Permanent — retry produces the same NotImplementedError.
        raise BackendFailure(
            kind=FailureKind.UNKNOWN_PERMANENT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=f"native job {module_name!r} not implemented: {exc}",
        ) from exc
    except FileNotFoundError as exc:
        raise BackendFailure(
            kind=FailureKind.BAD_INPUT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=str(exc),
        ) from exc
    except ValueError as exc:
        # Data-quality issues raised from inside execute() (malformed
        # FASTA, unmapped hashes, etc.). Permanent because the same
        # input always fails the same way. A data-plane failure cannot
        # land here: pyarrow's are caught by type above, so job text that
        # happens to quote a data-plane message is not reclassified.
        raise BackendFailure(
            kind=FailureKind.BAD_INPUT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=str(exc),
        ) from exc


def run_native_job_plan(
    module_name: str,
    raw_inputs: dict[str, Any],
    *,
    step_name: str,
) -> JobPlan:
    """Run a native job's optional `plan(inputs)` and return its `JobPlan`.

    Called at submit time (in the orchestrator process, never on a compute
    node) by the `/step/plan` route, ONCE per native step before its retry
    loop. Mirrors `run_native_job`'s import + `Inputs` validation so `plan()`
    sees the SAME validated `Inputs` `execute()` will, then invokes `plan()`.

    Returns an EMPTY `JobPlan()` (no hint) when the module defines no `plan` —
    that is the common case and not an error. A module outside
    `NATIVE_MODULE_PREFIX`, a failed import, or a malformed module raises the
    same CONTRACT_VIOLATION `run_native_job` would (these are boot-scanned
    bugs). `Inputs` validation failure raises BAD_INPUT.

    This helper does NOT swallow exceptions raised inside `plan()` itself — it
    lets them propagate. The `/step/plan` route is the single place that
    applies the ADVISORY degrade (log + empty response), so a buggy `plan()`
    never fails a ticket, while the cause is still logged rather than silently
    lost."""
    if not module_name.startswith(NATIVE_MODULE_PREFIX):
        raise _contract_violation(
            step_name=step_name,
            reason=(
                f"native module path must start with {NATIVE_MODULE_PREFIX!r}; got {module_name!r}"
            ),
        )
    try:
        mod = importlib.import_module(module_name)
    except Exception as exc:
        raise _contract_violation(
            step_name=step_name,
            reason=(
                f"failed to import native job module {module_name!r}: {type(exc).__name__}: {exc}"
            ),
        ) from exc

    mod_errors = validate_native_job_module(mod)
    if mod_errors:
        raise _contract_violation(
            step_name=step_name,
            reason=f"native job {module_name!r}: {'; '.join(mod_errors)}",
        )

    plan = getattr(mod, "plan", None)
    if plan is None:
        return JobPlan()

    try:
        inputs = mod.Inputs.model_validate(raw_inputs)
    except ValidationError as exc:
        raise BackendFailure(
            kind=FailureKind.BAD_INPUT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=f"native job {module_name!r} input validation failed: {exc}",
        ) from exc

    result = plan(inputs)
    if not isinstance(result, JobPlan):
        raise _contract_violation(
            step_name=step_name,
            reason=(
                f"native job {module_name!r} plan() must return a JobPlan; "
                f"got {type(result).__name__}"
            ),
        )
    return result


# =============================================================================
# Boot-time discovery scan
# =============================================================================


def validate_native_job_module(mod: types.ModuleType) -> list[str]:
    """Return a list of contract violations for one candidate job module.
    Empty list means the module is a valid native job. Pure function:
    no importing, no filesystem access — the scan does that and hands a
    module object here.
    """
    errors: list[str] = []
    Inputs = getattr(mod, "Inputs", None)
    execute = getattr(mod, "execute", None)
    if Inputs is None:
        errors.append("missing `Inputs`")
    if execute is None:
        errors.append("missing `execute`")
    if errors:
        # Don't drill deeper — the missing-export errors are the
        # primary signal; type-checks on a missing attribute would be
        # noise.
        return errors
    if not (isinstance(Inputs, type) and issubclass(Inputs, BaseModel)):
        errors.append("`Inputs` must be a BaseModel subclass")
    if not inspect.iscoroutinefunction(execute):
        errors.append("`execute` must be an async function")
    # `plan` is OPTIONAL — a job without one uses its YAML baseline verbatim.
    # If present it must be a plain (sync) callable: it runs at submit time in
    # the orchestrator process (a lightweight footer/metadata read), never on a
    # compute node, so an async plan() would be a contract error.
    plan = getattr(mod, "plan", None)
    if plan is not None:
        if inspect.iscoroutinefunction(plan):
            errors.append("`plan` must be a sync function (it runs at submit time, not on a node)")
        elif not callable(plan):
            errors.append("`plan` must be callable")
    return errors


def scan_native_jobs(
    *,
    package_path: list[str] | None = None,
    prefix: str = NATIVE_MODULE_PREFIX,
) -> list[str]:
    """Walk the jobs package and validate every non-dunder submodule.
    Returns the list of validated module names.

    `package_path` and `prefix` default to the real jobs package; tests
    override them to scan a synthetic tree without touching the real
    `jobs/` directory.

    Raises RuntimeError on any contract violation, naming each offending
    module and what's wrong. Boot scan is the orchestrator's earliest
    opportunity to catch broken job code; failing fast prevents a job
    that imports cleanly but is malformed from surprising the runner
    at submit time.

    Leading-underscore modules are skipped: a `_name.py` under jobs/ is a
    PRIVATE shared helper (e.g. `_feature_load.py`), not a dispatchable
    job, so it is exempt from the Inputs+execute contract. Dispatch is by
    explicit module name from YAML and never targets a private module.
    Every OTHER (non-dunder, non-underscore) file under jobs/ must be a
    valid native job.
    """
    if package_path is None:
        package_path = __path__
    validated: list[str] = []
    errors: list[str] = []
    for _finder, modname, _ispkg in pkgutil.walk_packages(package_path, prefix=prefix):
        leaf = modname.rsplit(".", 1)[-1]
        # Dunder scaffolding (`__init__`/`__main__`) and any leading-underscore
        # private helper are not native jobs — skip them before validation.
        if leaf.startswith("_"):
            continue
        try:
            mod = importlib.import_module(modname)
        except Exception as exc:
            # Same widening rationale as run_native_job's import catch:
            # any exception during a job-module import is a contract
            # violation, not just ImportError.
            errors.append(f"  {modname}: failed to import — {type(exc).__name__}: {exc}")
            continue
        mod_errors = validate_native_job_module(mod)
        if mod_errors:
            errors.append(f"  {modname}: {'; '.join(mod_errors)}")
            continue
        validated.append(modname)

    if errors:
        raise RuntimeError(
            "native job tree is malformed; refusing to start orchestrator:\n"
            + "\n".join(errors)
            + "\n\nShared helpers go in a leading-underscore private module "
            "inside `jobs/` (e.g. `jobs/_feature_load.py`, skipped by this scan) "
            "or a sibling module outside `jobs/`; every non-underscore, "
            "non-dunder file in `jobs/` must export `Inputs` (BaseModel) "
            "and `execute` (async)."
        )
    return validated
