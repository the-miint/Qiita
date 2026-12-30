"""Shared base types and checks that the model submodules import.

They live here so that a submodule can import them without forming an import
cycle; no submodule imports back from `models/__init__`.
"""

import re
from collections import Counter
from collections.abc import Iterable
from enum import StrEnum
from typing import Annotated, Any, ClassVar, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    computed_field,
    model_validator,
)

from qiita_common.auth_constants import MAX_ACCESSION_LENGTH, MAX_NAME_LENGTH

# A `derived_inputs` key becomes an env var forwarded into the container, so it
# must look like one. Anchored: a stray `=` or space would corrupt the
# `--env K=V` apptainer argument it is interpolated into.
_ENV_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")

# Upper bound on a prep_sample cohort a HUMAN assembles and names in a request
# body — the alignment ticket mint and the sample-label map. Shared rather than
# duplicated because the two bound the same thing for the same two reasons:
# request-payload size, and the width of a refusal's disclosure (both routes
# report which of the caller's chosen identifiers they could not authorize, so
# the cohort length is the width of that answer).
#
# Deliberately an order of magnitude tighter than the machine-driven roster caps
# in models/step.py, which only have to keep a ticket payload and its `IN (...)`
# sane and disclose nothing.
#
# **10k bounds one REQUEST, not one analysis, and analyses larger than this are
# expected.** It is a per-request ceiling chosen for the two costs above, and a
# caller who needs more issues more requests. Raising it is a deliberate
# decision about payload size and disclosure width, not a formality — so do not
# read a cohort that hits the cap as evidence the number is wrong.
MAX_COHORT_PREP_SAMPLE_IDX = 10_000

# The whole cohort contract, not just its cap: positive idxs, non-empty, bounded.
# All three parts are load-bearing — an empty cohort would sign an unscoped ticket
# on one route and have no answer to give on the other — so they travel together
# rather than being re-spelled per request model.
PrepSampleCohort = Annotated[
    list[Annotated[int, Field(gt=0)]],
    Field(min_length=1, max_length=MAX_COHORT_PREP_SAMPLE_IDX),
]

# Upper bound on the values one natural-key lookup request may resolve, and on the
# studies one ownership transfer may list, which the CLI resolves in one lookup.
MAX_NATURAL_KEY_LOOKUP_VALUES = 10_000

# The identifier that a lookup returns for each resolved value. The route fixes the
# entity, so this names only the kind of identifier.
LookupReturnKey = Literal["export_entity_id", "idx"]
# The name of the export_entity_id identifier kind, for code that names it outside a
# Literal type.
EXPORT_ENTITY_ID = "export_entity_id"
# The name of a lookup by an entity's idx, as a key or return_key, outside a Literal type.
IDX_KEY = "idx"


def _strip_text(value: Any) -> Any:
    """Strip outer whitespace from text, passing anything else through so the
    type check still owns the type error.
    """
    return value.strip() if isinstance(value, str) else value


def names_colliding_on_strip(names: Iterable[str]) -> list[str]:
    """Return, sorted, the stripped forms shared by two or more of `names`."""
    names_by_stripped: dict[str, list[str]] = {}
    for name in names:
        names_by_stripped.setdefault(name.strip(), []).append(name)
    collisions = sorted(stripped for stripped, raw in names_by_stripped.items() if len(raw) > 1)
    return collisions


def _reject_nul(value: str) -> str:
    """Refuse text carrying a NUL.

    A zero byte is legal in JSON and in a Python str but cannot be stored in a
    Postgres text column, so text carrying one validates cleanly and then fails
    at the driver with an error no route maps. Refusing it here makes it the
    422 it always was.
    """
    if "\x00" in value:
        raise ValueError("must not contain a NUL character")
    return value


# Inbound text that has to carry content. Stripping runs ahead of the length
# bounds, so whitespace-only text fails min_length instead of reaching storage
# as '', and one identifier written with stray padding resolves to the same row
# as the unpadded spelling. Declining to give a value should be expressed with a
# missing-value marker, not with empty text. A NUL is refused outright, for the
# reason given at _reject_nul. Read models built from stored rows must NOT use
# this: they could refuse rows already in the database.
NonBlankText = Annotated[
    str, BeforeValidator(_strip_text), Field(min_length=1), AfterValidator(_reject_nul)
]
NonBlankName = Annotated[NonBlankText, Field(max_length=MAX_NAME_LENGTH)]

# An externally-assigned accession (ENA, BioSample, BioProject). Every accession
# column is UNIQUE, and Postgres admits many NULLs there but only one '', so the
# first caller sending empty text would take that single slot and every later one
# would collide. Absent means NULL, never empty text.
AccessionText = Annotated[NonBlankText, Field(max_length=MAX_ACCESSION_LENGTH)]

# The public handles that a caller names Qiita's entities by (CLAUDE.md, opaque
# identifiers): a study's and a biosample's `exported_entity.export_entity_id`, a
# prep_sample's `exported_prep_sample.export_prep_sample_id`, a processed sample's
# `exported_identifier.export_id`, and a processing's
# `exported_processing.export_processing_id`. Each is a letters-only prefix
# then the minting table's idx, as those tables' migrations define it.
STUDY_EXPORT_PREFIX = "QS"
BIOSAMPLE_EXPORT_PREFIX = "QB"
PREP_SAMPLE_EXPORT_PREFIX = "QL"
EXPORT_ID_PREFIX = "QM"
EXPORT_PROCESSING_PREFIX = "QP"


def handle_pattern(prefix: str) -> str:
    """The unanchored regular expression of a public handle with `prefix`."""
    return rf"{prefix}[0-9]+"


_STUDY_HANDLE_RE = re.compile(handle_pattern(STUDY_EXPORT_PREFIX))
_CLASSIC_STUDY_ID_RE = re.compile(r"[0-9]+")
# The longest value either form of a study reference can take. A study handle is the
# prefix and the `qiita.exported_entity.idx` BIGINT identity, at most 19 digits; a
# classic id is below `LEGACY_IDX_RESERVED_CEILING` and shorter.
STUDY_HANDLE_MAX_LENGTH = len(STUDY_EXPORT_PREFIX) + len(str(2**63 - 1))


def names_a_study_form(handle: str) -> bool:
    """Whether `handle` has the form of a study handle (`QS<digits>`) or a classic
    study id (digits), the two forms a caller may name a study by. Only the form:
    whether a study answers to it, and whether a classic id is below the ceiling, is
    the lookup's to say."""
    return len(handle) <= STUDY_HANDLE_MAX_LENGTH and bool(
        _STUDY_HANDLE_RE.fullmatch(handle) or _CLASSIC_STUDY_ID_RE.fullmatch(handle)
    )


def _handle(prefix: str) -> StringConstraints:
    return StringConstraints(pattern=rf"^{handle_pattern(prefix)}$")


StudyExportEntityId = Annotated[str, _handle(STUDY_EXPORT_PREFIX)]
BiosampleExportEntityId = Annotated[str, _handle(BIOSAMPLE_EXPORT_PREFIX)]
ExportPrepSampleId = Annotated[str, _handle(PREP_SAMPLE_EXPORT_PREFIX)]
ExportId = Annotated[str, _handle(EXPORT_ID_PREFIX)]
ExportProcessingId = Annotated[str, _handle(EXPORT_PROCESSING_PREFIX)]

# An email naming an existing qiita.user, which is only looked up, never stored,
# so it is checked for shape alone: `EmailStr` would refuse addresses an account
# can already carry (it rejects special-use domains such as `.local`). Control
# characters are excluded because Postgres refuses a NUL in text with an error,
# not a non-match.
LookupEmail = Annotated[
    str,
    Field(max_length=320, pattern=r"^[^@\s\x00-\x1f\x7f]+@[^@\s\x00-\x1f\x7f]+$"),
]


def _fraction_passing_quality_filter(
    raw_read_count_r1r2: int | None, quality_filtered_read_count_r1r2: int | None
) -> float | None:
    """quality_filtered / raw — the share of raw reads surviving the full QC +
    host-filter pipeline. Computed on read so it can never drift from the counts.
    None when either bound is absent or raw is 0 (no division). Lives here (the
    dependency-free base module) so every read-metric surface shares ONE
    definition without an import cycle. A pool passes its SUMMED counts here, so
    its fraction is recomputed from the sums, never a mean of per-sample
    fractions."""
    if raw_read_count_r1r2 is None or quality_filtered_read_count_r1r2 is None:
        return None
    if raw_read_count_r1r2 == 0:
        return None
    return quality_filtered_read_count_r1r2 / raw_read_count_r1r2


class ReadCounts(BaseModel):
    """The four per-stage read counts plus the fraction derived from them —
    one definition of the column names, their invariants, and the fraction, for
    every surface that reports read outcome. Each subclass documents what its
    own four counts cover (one sample, one ticket's sample, a pool's sums).

    Both-mates (R1+R2) totals. Per sample they stay NULL until the sample is
    processed by fastq-to-parquet/1.2.0 (the persist-read-metrics action writes
    them). By the DB CHECK: quality_filtered <= biological and biological +
    spikein <= raw. `spikein` (SynDNA) is DISJOINT from biological — a spike-in
    is added in the lab, not a molecule from the sample — and is 0 for protocols
    that carry none. `qc_*` and `twist_no_adaptor` reads count toward raw only.
    """

    raw_read_count_r1r2: int | None
    biological_read_count_r1r2: int | None
    quality_filtered_read_count_r1r2: int | None
    spikein_read_count_r1r2: int | None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def fraction_passing_quality_filter(self) -> float | None:
        """quality_filtered / raw for whatever this instance counts — see
        `_fraction_passing_quality_filter`. Computed on read, never stored, so it
        can't drift from the counts."""
        return _fraction_passing_quality_filter(
            self.raw_read_count_r1r2, self.quality_filtered_read_count_r1r2
        )


def check_exactly_one_runtime(
    *,
    container: str | None,
    module: str | None,
    entrypoint: str | None,
    owner: str,
) -> None:
    """Shared runtime-selection check for WorkflowStep (YAML side) and
    StepSubmitRequest (wire side). Raises ValueError when the shape is wrong.
    Kept in one place so the rule can't drift between the two layers."""
    if (container is None) == (module is None):
        raise ValueError(f"{owner} must declare exactly one of 'container' or 'module'")
    if entrypoint is not None and container is None:
        raise ValueError("'entrypoint' requires 'container'")
    # ...and the symmetric rule: a container step is launched as
    # `apptainer exec <image> <entrypoint>`; exec has NO command without an
    # entrypoint (it does not fall back to the image's runscript/ENTRYPOINT), so
    # apptainer rejects it with "exec requires at least 2 arg(s)". Enforce it at
    # BOTH model layers here — the gap that let the read-mask `lima` step ship
    # without an entrypoint and fail only at SLURM runtime. slurm/payload.py
    # re-checks at command assembly for direct (non-model) callers.
    # `not entrypoint` (not `is None`) so an empty string is rejected here too,
    # matching `_build_script`'s own `if not entrypoint` guard — the two layers
    # agree on what "no entrypoint" means.
    if container is not None and not entrypoint:
        raise ValueError(
            f"{owner} declares 'container' without 'entrypoint'; every container step "
            "is run as `apptainer exec <image> <entrypoint>` and needs the in-container "
            "launcher path (e.g. /opt/qiita/<step>.sh)"
        )


def check_withdrawal_reason(
    *,
    withdrawing: bool,
    reason: str | None,
    field: str,
    value: str,
) -> None:
    """Shared reason-gating check for the lifecycle PATCH bodies — the two config
    deprecations and the two per-run invalidations. Raises ValueError when the
    shape is wrong.

    A reason is MANDATORY on the withdrawing transition and REFUSED on its
    reverse. Mandatory because it is what a reader who finds a withdrawn row
    behind published data has to go on; refused on the reverse because the
    repository clears the provenance columns there, so a reason supplied with a
    restore would be accepted and silently dropped.

    `field` / `value` name the discriminator in the message ("status",
    "deprecated"), so one implementation produces each body's own wording.
    """
    if withdrawing:
        if reason is None or not reason.strip():
            raise ValueError(f"reason is required when {field} is {value!r}")
    elif reason is not None:
        raise ValueError(f"reason is only accepted when {field} is {value!r}")


def check_no_repeats(values: Iterable[str], *, field: str) -> None:
    """Refuse a list whose entries repeat: raise ValueError naming each value that
    appears more than once, once each, in the order of its first appearance.
    `field` names the list in the message."""
    counts = Counter(values)
    repeated = [value for value, count in counts.items() if count > 1]
    if repeated:
        raise ValueError(f"{field} must not repeat: {repeated}")


def check_derived_inputs(
    derived_inputs: dict[str, str],
    *,
    container: str | None,
    owner: str,
) -> None:
    """Shared `derived_inputs` shape check for WorkflowStep (YAML side) and
    StepSubmitRequest (wire side). Raises ValueError when the shape is wrong.
    Kept beside check_exactly_one_runtime so the rule can't drift between the
    two layers.

    Each value is a path RELATIVE to the orchestrator's PATH_DERIVED. It is
    rejected here if absolute or if it escapes upward, so the joined path can
    never land outside the derived root — the control plane must not be able to
    name an arbitrary host path for the orchestrator to bind into a container.
    """
    if not derived_inputs:
        return
    if container is None:
        raise ValueError(
            f"{owner} declares 'derived_inputs' on a native step; native jobs read"
            " PATH_DERIVED from their own settings and need no bind"
        )
    for name, rel in derived_inputs.items():
        if not _ENV_NAME_RE.match(name):
            raise ValueError(
                f"{owner} derived_inputs key {name!r} is not a valid env var name"
                " (^[A-Z][A-Z0-9_]*$)"
            )
        if not rel:
            raise ValueError(f"{owner} derived_inputs[{name!r}] is empty")
        if rel.startswith("/"):
            raise ValueError(
                f"{owner} derived_inputs[{name!r}]={rel!r} must be relative to"
                " PATH_DERIVED, not an absolute host path"
            )
        if ".." in rel.split("/"):
            raise ValueError(
                f"{owner} derived_inputs[{name!r}]={rel!r} must not traverse above PATH_DERIVED"
            )


def _normalize_scope_target(v: dict[str, Any]) -> dict[str, Any]:
    """Validate a wire-side `scope_target` against the ScopeTarget
    discriminated union and normalize it to JSON shape (enum `kind` →
    plain string). Used by StepSubmitRequest's scope_target validator.
    ScopeTarget is defined later in this module; it resolves at call time,
    not definition time."""
    from pydantic import TypeAdapter

    return TypeAdapter(ScopeTarget).validate_python(v).model_dump(mode="json")


class ScopeTargetKind(StrEnum):
    """Closed set of work-ticket scope-target kinds. Mirrored DB-side by
    the qiita.scope_target_kind ENUM; both work_ticket.scope_target_kind
    and action.target_kind reference it."""

    STUDY_PREP = "study_prep"
    REFERENCE = "reference"
    PREP_SAMPLE = "prep_sample"
    SEQUENCED_POOL = "sequenced_pool"
    BLOCK = "block"


class StudyPrepScopeTarget(BaseModel):
    """Work ticket targets a (study, prep) tuple — used for sample-processing
    actions (e.g. deblur, woltka)."""

    kind: Literal[ScopeTargetKind.STUDY_PREP]
    study_idx: Annotated[int, Field(gt=0)]
    prep_idx: Annotated[int, Field(gt=0)]


class ReferenceScopeTarget(BaseModel):
    """Work ticket targets a single reference — used for reference-add and
    any future reference-mutation action."""

    kind: Literal[ScopeTargetKind.REFERENCE]
    reference_idx: Annotated[int, Field(gt=0)]


class PrepSampleScopeTarget(BaseModel):
    """Work ticket targets one prep_sample (the supertype) — used for
    actions that naturally operate on a single sample at a time (e.g.
    fastq-to-parquet, one FASTQ → one Parquet). Distinct
    from a study_prep-scoped ticket that fans out per sample inside a
    map step: this form is the singleton path, one ticket per sample.

    Kind-specific actions (e.g., fastq-to-parquet only makes sense for
    processing_kind='sequenced') express their constraint through
    `qiita.action.target_processing_kinds`, checked at submission. The
    scope target itself stays kind-agnostic so cross-kind actions
    (future admin/audit operations) can use the same shape."""

    kind: Literal[ScopeTargetKind.PREP_SAMPLE]
    prep_sample_idx: Annotated[int, Field(gt=0)]


class SequencedPoolScopeTarget(BaseModel):
    """Work ticket targets one sequenced_pool (one (run, lane) pair) —
    used for the bcl-convert workflow that demultiplexes the pool's BCL
    run folder into per-biosample FASTQs.

    Carries both the pool idx and its parent run idx. The denormalization
    lets the SA-only preflight read route stay nested under sequencing-run
    and lets the orchestrator's `SCOPE_SCALARS_BY_KIND` flow both scalars
    into the prep step's `Inputs` without an extra DB lookup."""

    kind: Literal[ScopeTargetKind.SEQUENCED_POOL]
    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]


class BlockScopeTarget(BaseModel):
    """Work ticket targets one block — a fixed ~10M-read compute slice drawn
    from prep_samples that share one filtering identity (mask_idx), used by the
    bulk-block read-mask workflow.

    Carries only the block idx; the filtering identity (mask_idx) rides on the
    work_ticket's own mask_idx column, and the block↔sample cover-map lives in
    qiita.block_member. The block is minted before the ticket (the ticket's
    scope target references block_idx), so this arm never needs a companion idx
    the way SequencedPoolScopeTarget does."""

    kind: Literal[ScopeTargetKind.BLOCK]
    block_idx: Annotated[int, Field(gt=0)]


# Discriminated union — Pydantic and OpenAPI dispatch on the `kind` field.
# DB-side, the same shape is encoded as a tagged union of typed columns
# (`scope_target_kind` plus the subset-relevant `study_idx` / `prep_idx` /
# `reference_idx` / `prep_sample_idx` / `sequenced_pool_idx` / `block_idx`)
# guarded by a CHECK constraint; the `kind` here is the discriminator that
# maps to that column.
ScopeTarget = Annotated[
    StudyPrepScopeTarget
    | ReferenceScopeTarget
    | PrepSampleScopeTarget
    | SequencedPoolScopeTarget
    | BlockScopeTarget,
    Field(discriminator="kind"),
]


class ComputeTarget(StrEnum):
    """Where one workflow step entry actually executes.

    `slurm` — a real SLURM job (carries a `slurm_job_id`). `local` — a
    native module run in-process on the orchestrator (LocalBackend; dev /
    test). `control_plane` — an `action:` entry run in-process on the
    control plane (no backend hop, no job id). Only `slurm` is "on
    compute"; the other two are in-process. Mirrored DB-side by the
    `compute_target` TEXT+CHECK column on `qiita.work_ticket_step` — a
    plain TEXT/CHECK, not a Postgres ENUM (see CLAUDE.md "Enum parity");
    keep both sides in sync by hand.
    """

    SLURM = "slurm"
    LOCAL = "local"
    CONTROL_PLANE = "control_plane"


class StepStatus(StrEnum):
    """Live status of a submitted step, as reported by a backend's
    `status_step`. Coarser than SLURM's own state vocabulary — the runner
    and the ticket-summary read only care about queued-vs-running-vs-done.

    `pending` = accepted/queued but not yet on a node; `running` = actively
    executing; `completed` / `failed` are terminal. `completed` means the
    job exited cleanly — the caller still runs `result_step` to verify the
    output contract, which can itself fail.
    """

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class MetadataRequestModel(BaseModel):
    """Base class for every request body carrying a `metadata` dict keyed on a
    sample field's name.

    Keys are stripped on the way in, so one field name written with stray
    padding resolves to the same field as its unpadded spelling. Two keys
    differing only in that padding would collapse onto one another and silently
    drop a value, so they are refused here rather than resolved arbitrarily.
    """

    @model_validator(mode="before")
    @classmethod
    def reject_colliding_metadata_keys(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        metadata = data.get("metadata")
        if not isinstance(metadata, dict):
            return data
        # A stripped form claimed by more than one raw key is ambiguous.
        collisions = names_colliding_on_strip(key for key in metadata if isinstance(key, str))
        if collisions:
            raise ValueError(
                "metadata keys differing only in surrounding whitespace:"
                f" {collisions}; supply each field once"
            )
        return data


class PatchRequestModel(BaseModel):
    """Base class for every PATCH-body Pydantic model in the API.

    Pins extra="forbid" so requests that name immutable or retirement-
    managed columns trip the model-level rejection rather than reaching
    the repo, enforces the "at least one editable field" rule that
    every PATCH surface shares, and enforces "explicit null is not
    valid input on a NOT NULL column" via the NOT_NULL_FIELDS hook.
    Derived classes inherit both validators automatically; each subtype
    declares its own column-typed Optional fields, and the ones whose
    column is NOT NULL list those field names in NOT_NULL_FIELDS. The
    route layer distinguishes "absent" (do not write) from "explicit
    null" (set the column to NULL) by inspecting `model_fields_set`.
    """

    model_config = ConfigDict(extra="forbid")

    # Field names whose backing column is NOT NULL. Subclasses override
    # to declare their own; the empty default means "every field is
    # nullable" (no validator-side rejection).
    NOT_NULL_FIELDS: ClassVar[frozenset[str]] = frozenset()

    @model_validator(mode="after")
    def at_least_one_field(self):
        # Empty bodies are rejected here so every PATCH route gets the
        # 422 shape for free without per-route special-casing.
        if not self.model_fields_set:
            raise ValueError("at least one editable field is required")
        return self

    @model_validator(mode="after")
    def reject_explicit_null_on_not_null_fields(self):
        # Every field in NOT_NULL_FIELDS maps to a NOT NULL column;
        # explicit null is invalid input even though the field is
        # typed Optional for the "absent vs null" distinguishing
        # pattern shared with the nullable fields.
        for field_name in self.NOT_NULL_FIELDS:
            if field_name in self.model_fields_set and getattr(self, field_name) is None:
                raise ValueError(f"{field_name} may not be null")
        return self


class NaturalKeyLookupRequest(BaseModel):
    """A lookup of many values in one round trip; each subclass adds the `key`
    naming what the values are.

    `return_key` names the identifier that each resolved value maps to: the entity's
    `export_entity_id` by default, or its idx.
    """

    model_config = ConfigDict(extra="forbid")

    values: list[NonBlankText] = Field(min_length=1, max_length=MAX_NATURAL_KEY_LOOKUP_VALUES)
    return_key: LookupReturnKey = EXPORT_ENTITY_ID


class NaturalKeyLookupResponse(BaseModel):
    """`resolved` maps each found natural-key value, once, to the identifier
    that the route returns for it: an `export_entity_id` (a string) or an idx
    (an int). The order of `resolved` is not defined.
    `missing` lists the values that did not resolve, once each, in input order.
    """

    model_config = ConfigDict(extra="forbid")

    resolved: dict[str, Annotated[int, Field(gt=0)] | str]
    missing: list[str]


class RequestItemMessage(BaseModel):
    """One message about one item of a request, for the caller. `item_id` is
    the caller's own identifier for the item."""

    model_config = ConfigDict(extra="forbid")

    item_id: str
    message: str


class RequestItemProblem(RequestItemMessage):
    """One problem with one item of a request."""


class RequestItemWarning(RequestItemMessage):
    """One warning about one item of a request."""


class AllOrNothingFailure(BaseModel):
    """Every problem across a request that is refused whole when any item has a
    problem, so one round trip names them all."""

    model_config = ConfigDict(extra="forbid")

    message: str
    problems: list[RequestItemProblem] = Field(min_length=1)
