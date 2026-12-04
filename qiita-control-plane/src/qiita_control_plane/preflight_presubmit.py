"""Presubmit a preflight: name a biosample for every usable input sample.

Decides, from what the database knows about the preflight's identifiers, which
study links, control biosamples and export-id write-backs presubmitting needs,
and applies them.
"""

import sqlite3
from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from functools import partial
from typing import NamedTuple

import asyncpg
from qiita_common.control_types import (
    PreflightControlTemplate,
    load_preflight_control_templates,
)
from qiita_common.models import (
    MATRIX_TUBE_ID_KEY,
    BiosampleLookupKey,
    BiosampleRef,
    RequestItemProblem,
    RequestItemWarning,
    StudyLookupKey,
    StudyRef,
)
from run_preflight import (
    InputSampleIdentity,
    ProjectIdentity,
    SchemaVersionTooNewError,
    dump_db_bytes,
    get_input_sample_identities,
    get_project_identities,
    set_input_sample_identifier,
)
from run_preflight.constants import SAMPLE_TYPE_STANDARD

from qiita_control_plane.preflight import open_blob, ref_from_record
from qiita_control_plane.repositories import require_transaction
from qiita_control_plane.repositories._sample_helpers import (
    insert_entity_to_study,
    resolve_unique_field_values,
)
from qiita_control_plane.repositories.biosample import (
    fetch_biosample_idxs_by_natural_key,
    fetch_biosamples_by_idxs,
    fetch_study_idxs_by_biosample_idx,
)
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.exported_entity import (
    EntityKind,
    fetch_export_entity_ids_by_idx,
)
from qiita_control_plane.repositories.study_access import CallerMetadataTiers
from qiita_control_plane.roster_resolution import (
    BIOSAMPLE_REF_SPEC,
    STUDY_REF_SPEC,
    ResolvedRef,
    fetch_by_key,
    lookup_ref,
    resolve_ref,
)

_BIOSAMPLE_REF_SPEC_WITH_RETIRED = replace(
    BIOSAMPLE_REF_SPEC, fetch=partial(fetch_biosample_idxs_by_natural_key, include_retired=True)
)
LEGACY_SAMPLE_NAME_DISPLAY_NAME = "sample_name"


@dataclass(frozen=True)
class PreflightPresubmitFacts:
    """What the database knows about a preflight's identifiers.

    `biosample_by_key` and `study_by_key` map each identifier kind to {stored
    value: idx} for the preflight's values that name a biosample or a study,
    retired biosamples included. Every identifier kind is a key, and a value
    that names nothing is absent. For example, a biosample_by_key of

        {"biosample_accession": {"SAMN167152356": 92},
         "ena_sample_accession": {}, "export_entity_id": {},
         "matrix_tube_id": {"0250279146": 93}}

    says that one accession names biosample 92 and one tube names biosample 93.
    `legacy_sample_name_matches` maps a study_idx to {sample_name:
    biosample_idx}. `links_of_retired_biosamples` maps each retired biosample
    among the matches to every study that it has a link row with, active or
    retired.
    """

    biosample_by_key: dict[BiosampleLookupKey, dict[str, int]]
    study_by_key: dict[StudyLookupKey, dict[str, int]]
    legacy_sample_name_matches: dict[int, dict[str, int]] = field(default_factory=dict)
    links_of_retired_biosamples: dict[int, frozenset[int]] = field(default_factory=dict)


@dataclass(frozen=True)
class ControlBiosampleToCreate:
    """A new control biosample for one input sample, linked to its studies."""

    identity: InputSampleIdentity
    primary_study_idx: int
    secondary_study_idxs: tuple[int, ...]
    template: PreflightControlTemplate


@dataclass(frozen=True)
class PreflightPresubmitPlan:
    """What presubmitting a preflight would change, or why it cannot be done.

    `study_links_to_add` holds (biosample_idx, study_idx) pairs.
    `export_ids_to_write_back` maps an input_sample_idx to the biosample whose
    export id is written back to it. When `problems` is non-empty, the other
    fields may be incomplete and must not be applied.
    """

    study_links_to_add: list[tuple[int, int]] = field(default_factory=list)
    control_biosamples_to_create: list[ControlBiosampleToCreate] = field(default_factory=list)
    export_ids_to_write_back: dict[int, int] = field(default_factory=dict)
    problems: list[RequestItemProblem] = field(default_factory=list)
    warnings: list[RequestItemWarning] = field(default_factory=list)


@dataclass(frozen=True)
class PreflightPresubmitResult:
    """The presubmitted preflight, or the problems that stopped presubmit,
    together with presubmit's warnings.

    On success, `presubmitted_preflight` holds the uploaded preflight's bytes
    with a biosample_export_entity_id written into each input sample whose
    biosample presubmit found by legacy sample_name or created as a control,
    and `problems` is empty. When `problems` is non-empty,
    `presubmitted_preflight` is None and nothing was written to the database.
    `warnings` is filled either way: each sample flagged do-not-use, and each
    study that a retired control biosample was not linked to. `item_count` is
    the number of input samples plus the number of projects checked.
    """

    presubmitted_preflight: bytes | None
    problems: list[RequestItemProblem]
    warnings: list[RequestItemWarning]
    item_count: int


class MalformedPreflightError(Exception):
    """Raised when uploaded preflight bytes cannot be read as a preflight, or
    hold content that a well-formed preflight cannot."""


def classify_preflight(
    input_sample_identities: list[InputSampleIdentity],
    project_identities: dict[int, ProjectIdentity],
    templates: dict[str, PreflightControlTemplate],
    facts: PreflightPresubmitFacts,
    *,
    check_legacy_sample_name: bool,
) -> PreflightPresubmitPlan:
    """Apply the presubmit rules to every input sample and project.

    A sample flagged do-not-use is left out with a warning. A standard sample
    must resolve, by its identifiers or, when it has none and
    `check_legacy_sample_name` is set, by its sample_name in its primary study;
    that lookup is a legacy fallback whose use is discouraged. A control
    resolves by its identifiers only and is linked to its project studies,
    unless its biosample is retired; a control named by nothing but an
    unmatched tube id, or by nothing at all, gets a new biosample from the
    template for its sample_type.
    """
    plan = PreflightPresubmitPlan()

    # Resolve each project to its study; a project that does not resolve is a problem
    study_by_project_idx: dict[int, ResolvedRef] = {}
    for project_idx, project_identity in project_identities.items():
        study = _resolve_project(project_identity, facts.study_by_key, plan.problems)
        if study is not None:
            study_by_project_idx[project_idx] = study

    for input_sample_identity in input_sample_identities:
        # A do-not-use sample is left out
        if input_sample_identity.effective_do_not_use:
            plan.warnings.append(
                _item(
                    RequestItemWarning,
                    input_sample_identity,
                    "is flagged do-not-use, so presubmit leaves it out",
                )
            )
            continue

        # Every control needs a template, in case it is necessary to create a biosample for it
        is_control = input_sample_identity.sample_type != SAMPLE_TYPE_STANDARD
        template = templates.get(input_sample_identity.sample_type)
        if is_control and template is None:
            plan.problems.append(
                _item(
                    RequestItemProblem,
                    input_sample_identity,
                    f"control sample_type {input_sample_identity.sample_type!r} has no template;"
                    " every control sample_type needs one",
                )
            )
            continue

        # Find the sample's studies; a sample whose project did not resolve gets no
        # study links or new biosample in the plan; the plan already holds the
        # project's problem
        project_idxs = (
            input_sample_identity.primary_project_idx,
            *input_sample_identity.secondary_project_idxs,
        )
        missing_project_idxs = [p for p in project_idxs if p not in project_identities]
        if missing_project_idxs:
            raise MalformedPreflightError(
                f"input sample {input_sample_identity.locator} names project_idx"
                f" {', '.join(map(str, missing_project_idxs))}, which the run's projects lack"
            )
        studies = [study_by_project_idx.get(p) for p in project_idxs]
        studies_resolved = all(study is not None for study in studies)

        if is_control:
            _classify_control(
                input_sample_identity, template, studies, studies_resolved, facts, plan
            )
        else:
            _classify_standard(
                input_sample_identity, studies[0], facts, plan, check_legacy_sample_name
            )
    return plan


def _resolve_project(
    project_identity: ProjectIdentity,
    study_by_key: Mapping[str, dict[str, int]],
    problems: list[RequestItemProblem],
) -> ResolvedRef | None:
    """Resolve `project_identity` to the study it names; when it names none,
    append why to `problems` and return None."""
    project_problems: list[str] = []
    study = None
    if all(value is None for value in project_identity.identifiers):
        project_problems.append("has no study identifier")
    else:
        try:
            ref = ref_from_record(project_identity.identifiers, StudyRef, entity="project")
        except ValueError as exc:
            project_problems.append(str(exc))
        else:
            study = resolve_ref(ref, STUDY_REF_SPEC, study_by_key, project_problems)
    problems.extend(
        RequestItemProblem(item_id=project_identity.project_name, message=m)
        for m in project_problems
    )
    return study


def _classify_standard(
    identity: InputSampleIdentity,
    primary_study: ResolvedRef | None,
    facts: PreflightPresubmitFacts,
    plan: PreflightPresubmitPlan,
    check_legacy_sample_name: bool,
) -> None:
    """Add a standard sample's problem or write-back to `plan`, if it has one."""
    # A sample with identifiers must resolve by them, every one agreeing
    if _has_identifier(identity):
        _resolve_sample(identity, facts, plan)
        return

    # With no biosample identifiers, find the sample by its sample_name in its
    # primary study, if the legacy sample_name lookup is on
    if not check_legacy_sample_name:
        plan.problems.append(
            _item(
                RequestItemProblem,
                identity,
                "has no biosample identifier, and the legacy sample_name lookup is off",
            )
        )
        return
    if primary_study is None:
        return
    matches = facts.legacy_sample_name_matches.get(primary_study.idx, {})
    biosample_idx = matches.get(identity.sample_name)
    if biosample_idx is None:
        plan.problems.append(
            _item(
                RequestItemProblem,
                identity,
                f"no biosample in {primary_study.description} has sample_name"
                f" {identity.sample_name!r}",
            )
        )
        return
    plan.export_ids_to_write_back[identity.input_sample_idx] = biosample_idx


def _classify_control(
    identity: InputSampleIdentity,
    template: PreflightControlTemplate,
    studies: list[ResolvedRef | None],
    studies_resolved: bool,
    facts: PreflightPresubmitFacts,
    plan: PreflightPresubmitPlan,
) -> None:
    """Add a control's links, new biosample, warnings or problems to `plan`."""
    # A control named by nothing, or only by a tube id no biosample has, is created
    if not _has_identifier(identity) or _only_tube_missed(identity, facts):
        if studies_resolved:
            primary, *secondaries = (study.idx for study in studies)
            secondary_idxs = tuple(dict.fromkeys(s for s in secondaries if s != primary))
            plan.control_biosamples_to_create.append(
                ControlBiosampleToCreate(identity, primary, secondary_idxs, template)
            )
        return

    # Otherwise it must resolve by its identifiers, as a standard sample does
    biosample = _resolve_sample(identity, facts, plan)
    if biosample is None or not studies_resolved:
        return

    # A retired biosample is left alone, with a warning for each link it lacks
    retired_biosample_linked_study_idxs = facts.links_of_retired_biosamples.get(biosample.idx)
    if retired_biosample_linked_study_idxs is not None:
        # Warn once per study, naming it as the first project that names it does
        first_study_by_idx: dict[int, ResolvedRef] = {}
        for study in studies:
            first_study_by_idx.setdefault(study.idx, study)
        for study in first_study_by_idx.values():
            if study.idx not in retired_biosample_linked_study_idxs:
                plan.warnings.append(
                    _item(
                        RequestItemWarning,
                        identity,
                        f"{biosample.description} is retired, so it is not linked to"
                        f" {study.description}",
                    )
                )
        return
    for study_idx in dict.fromkeys(study.idx for study in studies):
        plan.study_links_to_add.append((biosample.idx, study_idx))


def _resolve_sample(
    identity: InputSampleIdentity, facts: PreflightPresubmitFacts, plan: PreflightPresubmitPlan
) -> ResolvedRef | None:
    """Resolve `identity` to the biosample that every one of its identifiers
    names; when they name none, or disagree, add why to `plan`'s problems and
    return None."""
    sample_problems: list[str] = []
    biosample = None
    try:
        ref = _biosample_ref(identity)
    except ValueError as exc:
        sample_problems.append(str(exc))
    else:
        biosample = resolve_ref(ref, BIOSAMPLE_REF_SPEC, facts.biosample_by_key, sample_problems)
    plan.problems.extend(_item(RequestItemProblem, identity, m) for m in sample_problems)
    return biosample


def _only_tube_missed(identity: InputSampleIdentity, facts: PreflightPresubmitFacts) -> bool:
    """Return whether `identity`'s only biosample identifier is a well-formed
    tube id that no biosample has."""
    try:
        ref = _biosample_ref(identity)
    except ValueError:
        return False
    lookup = lookup_ref(ref, BIOSAMPLE_REF_SPEC, facts.biosample_by_key)
    missed_keys = [key for key, _label in lookup.misses]
    only_tube_missed = not lookup.hits and not lookup.errors and missed_keys == [MATRIX_TUBE_ID_KEY]
    return only_tube_missed


def _biosample_ref(identity: InputSampleIdentity) -> BiosampleRef:
    ref = ref_from_record(identity.biosample, BiosampleRef, entity="biosample")
    return ref


def _has_identifier(identity: InputSampleIdentity) -> bool:
    return any(value is not None for value in identity.biosample)


def _item[ItemT: (RequestItemProblem, RequestItemWarning)](
    item_type: type[ItemT], identity: InputSampleIdentity, detail: str
) -> ItemT:
    """Build a problem or warning about `identity`, using its locator as the
    item_id and putting its sample_name, when it has one, ahead of `detail`."""
    named = "" if identity.sample_name is None else f"sample_name {identity.sample_name!r}: "
    item = item_type(item_id=identity.locator, message=f"{named}{detail}")
    return item


async def presubmit_preflight(
    conn: asyncpg.Connection,
    preflight_bytes: bytes,
    *,
    caller_idx: int,
    tiers: CallerMetadataTiers,
    check_legacy_sample_name: bool,
) -> PreflightPresubmitResult:
    """Link each control's existing, unretired biosample to every study of the
    control's projects that it has no link row with, and, for each input sample
    found by the legacy sample_name lookup, write into the preflight
    the export id of the biosample found for it. All writes are in `conn`'s
    transaction.

    When classification finds problems, return them with nothing written.
    Raises MalformedPreflightError when the bytes are not a readable preflight.
    """
    require_transaction(conn)
    with ExitStack() as stack:
        # Open the preflight and read its samples and projects; an error here
        # means the uploaded file is not a readable preflight
        try:
            sqlite_conn = stack.enter_context(open_blob(preflight_bytes))
            input_sample_identities = get_input_sample_identities(
                sqlite_conn, include_do_not_use=True
            )
            project_identities = get_project_identities(sqlite_conn)
        except SchemaVersionTooNewError as exc:
            raise MalformedPreflightError(
                f"the preflight was written by a newer kl-run-preflight than this"
                f" deployment has: {exc}"
            ) from exc
        except (ValueError, sqlite3.DatabaseError) as exc:
            raise MalformedPreflightError(str(exc)) from exc

        # Decide what presubmitting would change; with problems, change nothing
        facts = await fetch_presubmit_facts(
            conn,
            input_sample_identities,
            project_identities,
            check_legacy_sample_name=check_legacy_sample_name,
            tiers=tiers,
        )
        plan = classify_preflight(
            input_sample_identities,
            project_identities,
            load_preflight_control_templates(),
            facts,
            check_legacy_sample_name=check_legacy_sample_name,
        )
        item_count = len(input_sample_identities) + len(project_identities)
        if plan.problems:
            result = PreflightPresubmitResult(
                presubmitted_preflight=None,
                problems=plan.problems,
                warnings=plan.warnings,
                item_count=item_count,
            )
            return result
        if plan.control_biosamples_to_create:
            raise NotImplementedError("control biosample creation")

        # No row lock is taken. If a biosample is retired after the facts were read
        # but before this link is made, the danger of any info being exposed is
        # still minimal since downstream processes ignore retired biosamples.

        # No row lock is taken, so a biosample retired after the facts were read
        # could still be linked here, but downstream processes do not find
        # retired biosamples, so that link would never be used
        for biosample_idx, study_idx in plan.study_links_to_add:
            await insert_entity_to_study(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=biosample_idx,
                study_idx=study_idx,
                created_by_idx=caller_idx,
                on_conflict="ignore",
            )

        # Write each legacy sample_name match's export id into the preflight and serialize it
        await _write_back_export_ids(sqlite_conn, conn, plan.export_ids_to_write_back)
        presubmitted_preflight = dump_db_bytes(sqlite_conn)

    result = PreflightPresubmitResult(
        presubmitted_preflight=presubmitted_preflight,
        problems=[],
        warnings=plan.warnings,
        item_count=item_count,
    )
    return result


async def _write_back_export_ids(
    sqlite_conn: sqlite3.Connection,
    conn: asyncpg.Connection,
    biosample_idx_by_input_sample_idx: Mapping[int, int],
) -> None:
    """Set each input sample's biosample_export_entity_id in the preflight to
    the export id of the biosample it maps to."""
    export_id_by_biosample_idx = await fetch_export_entity_ids_by_idx(
        conn,
        kind=EntityKind.BIOSAMPLE,
        idxs=list(biosample_idx_by_input_sample_idx.values()),
    )
    for input_sample_idx, biosample_idx in biosample_idx_by_input_sample_idx.items():
        set_input_sample_identifier(
            sqlite_conn,
            "biosample_export_entity_id",
            export_id_by_biosample_idx[biosample_idx],
            input_sample_idx=input_sample_idx,
        )


async def fetch_presubmit_facts(
    conn: asyncpg.Connection,
    input_sample_identities: list[InputSampleIdentity],
    project_identities: dict[int, ProjectIdentity],
    *,
    check_legacy_sample_name: bool,
    tiers: CallerMetadataTiers,
) -> PreflightPresubmitFacts:
    """Read the biosamples and studies that the usable input samples' and the
    projects' identifiers name, retired biosamples included, and every study
    link of each retired biosample among them. With `check_legacy_sample_name`
    set, also read the legacy sample_name matches; a primary study with no
    unique sample_name field raises MetadataUnknownFieldsError or
    StudyFieldNotUniqueInStudyError.
    """
    usable_input_sample_identities = [
        input_sample_identity
        for input_sample_identity in input_sample_identities
        if not input_sample_identity.effective_do_not_use
    ]

    # Look up every identifier of each kind on each record that passes the ref's validation
    biosample_refs = [
        ref
        for input_sample_identity in usable_input_sample_identities
        if (ref := _ref_or_none(input_sample_identity.biosample, BiosampleRef, entity="biosample"))
    ]
    study_refs = [
        ref
        for project_identity in project_identities.values()
        if (ref := _ref_or_none(project_identity.identifiers, StudyRef, entity="project"))
    ]

    # Map each identifier kind to {stored value: idx} for the values that name a
    # biosample or a study
    biosample_by_key = await fetch_by_key(conn, _BIOSAMPLE_REF_SPEC_WITH_RETIRED, biosample_refs)
    study_by_key = await fetch_by_key(conn, STUDY_REF_SPEC, study_refs)

    legacy_sample_name_matches: dict[int, dict[str, int]] = {}
    if check_legacy_sample_name:
        legacy_sample_name_matches = await _fetch_legacy_sample_name_matches(
            conn, usable_input_sample_identities, project_identities, study_by_key, tiers
        )
    links_of_retired_biosamples = await _fetch_links_for_retired_biosamples(conn, biosample_by_key)
    facts = PreflightPresubmitFacts(
        biosample_by_key=biosample_by_key,
        study_by_key=study_by_key,
        legacy_sample_name_matches=legacy_sample_name_matches,
        links_of_retired_biosamples=links_of_retired_biosamples,
    )
    return facts


async def _fetch_legacy_sample_name_matches(
    conn: asyncpg.Connection,
    usable_input_sample_identities: list[InputSampleIdentity],
    project_identities: dict[int, ProjectIdentity],
    study_by_key: Mapping[str, dict[str, int]],
    tiers: CallerMetadataTiers,
) -> dict[int, dict[str, int]]:
    """Find, for each standard sample with no biosample identifier, the
    biosample whose sample_name field in the sample's primary study holds the
    sample's sample_name, as {study_idx: {sample_name: biosample_idx}}.

    A fallback for samples identified only by sample_name, which is being
    phased out: new samples carry an external identifier instead, and this
    lookup runs only when the caller explicitly opts in to legacy behavior.
    """
    # Group the sample_names by primary study, leaving out a sample whose
    # primary project is not among project_identities or names no study
    names_by_study_idx: dict[int, set[str]] = {}
    for input_sample_identity in usable_input_sample_identities:
        is_standard = input_sample_identity.sample_type == SAMPLE_TYPE_STANDARD
        if not is_standard or _has_identifier(input_sample_identity):
            continue
        if input_sample_identity.sample_name is None:
            raise MalformedPreflightError(
                f"input sample {input_sample_identity.locator} has neither a biosample"
                " identifier nor a sample_name"
            )
        project_identity = project_identities.get(input_sample_identity.primary_project_idx)
        if project_identity is None:
            continue
        study = _resolve_project(project_identity, study_by_key, [])
        if study is not None:
            names_by_study_idx.setdefault(study.idx, set()).add(input_sample_identity.sample_name)

    # One batched lookup per study
    matches: dict[int, dict[str, int]] = {}
    for study_idx, names in names_by_study_idx.items():
        matches[study_idx] = await resolve_unique_field_values(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            display_name=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            values=sorted(names),
            tiers=tiers,
        )
    return matches


async def _fetch_links_for_retired_biosamples(
    conn: asyncpg.Connection,
    biosample_by_key: Mapping[str, dict[str, int]],
) -> dict[int, frozenset[int]]:
    """Return, for each retired biosample among the inputs, every study it has
    a link row with, active or retired."""
    # get every biosample idx out of the {stored value: idx} entries in biosample_by_key
    # and build a (unique) set of them
    matched_idxs = sorted({idx for hits in biosample_by_key.values() for idx in hits.values()})
    rows_by_idx = await fetch_biosamples_by_idxs(conn, matched_idxs)
    retired_idxs = [idx for idx, row in rows_by_idx.items() if row["retired"]]
    links = await fetch_study_idxs_by_biosample_idx(conn, retired_idxs, include_retired=True)
    retired_biosample_linked_study_idxs = {
        idx: frozenset(links.get(idx, [])) for idx in retired_idxs
    }
    return retired_biosample_linked_study_idxs


def _ref_or_none[RefT: (BiosampleRef, StudyRef)](
    record: NamedTuple, ref_model: type[RefT], *, entity: str
) -> RefT | None:
    """Build a ref from `record`, or return None when the record fails the
    ref's validation."""
    try:
        ref = ref_from_record(record, ref_model, entity=entity)
    except ValueError:
        return None
    return ref
