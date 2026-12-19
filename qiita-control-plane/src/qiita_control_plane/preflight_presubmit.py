"""Presubmit a preflight: name a biosample for every usable input sample.

Decides, from what the database knows about the preflight's identifiers, which
study links, control biosamples and export-id write-backs presubmitting needs,
and applies them. Presubmit records identifiers for what was actually prepped,
whether or not submit can later process it, so it does not repeat the checks
submit applies.
"""

import hashlib
import sqlite3
from collections.abc import Collection, Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from functools import partial
from typing import NamedTuple
from uuid import UUID, uuid5

import asyncpg
from qiita_common.control_types import (
    PreflightControlTemplate,
    load_preflight_control_templates,
)
from qiita_common.models import (
    BIOSAMPLE_FIELD_CONTROL_SOURCE,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    MATRIX_TUBE_ID_KEY,
    BiosampleLookupKey,
    BiosampleRef,
    RequestItemProblem,
    RequestItemWarning,
    StudyLookupKey,
    StudyRef,
    normalize_matrix_tube_id,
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

from qiita_control_plane.natural_key_resolution import (
    BIOSAMPLE_REF_SPEC,
    STUDY_REF_SPEC,
    ResolvedRef,
    fetch_by_key,
    lookup_ref,
    resolve_ref,
)
from qiita_control_plane.preflight import open_blob, ref_from_record
from qiita_control_plane.repositories import require_transaction
from qiita_control_plane.repositories._sample_helpers import (
    MetadataUnknownFieldsError,
    StudyFieldNotUniqueInStudyError,
    fetch_metadata_checklist_idx_by_name,
    insert_entity_to_study,
    resolve_unique_field_values,
)
from qiita_control_plane.repositories.biosample import (
    fetch_active_study_idxs_by_biosample_idx,
    fetch_biosample_idxs_by_natural_key,
    fetch_biosamples_by_idxs,
    fetch_study_idxs_by_biosample_idx,
    import_biosample_from_owner_biosample_id,
)
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.exported_entity import (
    EntityKind,
    fetch_export_entity_ids_by_idx,
)
from qiita_control_plane.repositories.study_access import CallerMetadataTiers

_BIOSAMPLE_REF_SPEC_WITH_RETIRED = replace(
    BIOSAMPLE_REF_SPEC, fetch=partial(fetch_biosample_idxs_by_natural_key, include_retired=True)
)
LEGACY_SAMPLE_NAME_DISPLAY_NAME = "sample_name"
CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD = "constructed_sample_name"
CONSTRUCTED_OWNER_BIOSAMPLE_ID_NAMESPACE = UUID("d5379093-7c81-480c-b98b-a66d028090e7")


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
    `legacy_sample_name_matches` maps the input_sample_idx of each standard input
    sample found by its sample_name to the biosample found. `previously_created_controls`
    maps the input_sample_idx of each control with no identifier to the biosample
    that a presubmit of the same bytes created for it. `links_of_retired_biosamples`
    maps each retired biosample among all these to every study that it has a
    link row with, active or retired. `retired_links_of_live_biosamples` maps
    each of them that is not retired to every study whose link row with it is
    retired.
    """

    biosample_by_key: dict[BiosampleLookupKey, dict[str, int]]
    study_by_key: dict[StudyLookupKey, dict[str, int]]
    legacy_sample_name_matches: dict[int, int] = field(default_factory=dict)
    links_of_retired_biosamples: dict[int, frozenset[int]] = field(default_factory=dict)
    retired_links_of_live_biosamples: dict[int, frozenset[int]] = field(default_factory=dict)
    previously_created_controls: dict[int, int] = field(default_factory=dict)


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
    with presubmit's export ids written in, and `problems` is empty. When
    `problems` is non-empty, `presubmitted_preflight` is None and nothing was
    written to the database. `warnings` is filled either way. `item_count` is the
    number of input samples plus the number of projects checked.
    """

    presubmitted_preflight: bytes | None
    problems: list[RequestItemProblem]
    warnings: list[RequestItemWarning]
    item_count: int


class MalformedPreflightError(Exception):
    """Raised when uploaded preflight bytes cannot be read as a preflight, or
    hold content that a well-formed preflight cannot."""


class _UnusableLookupFieldError(Exception):
    """A study's field cannot be looked up by value. `study_description` names
    the study, and `field_missing` is True when the study has no such field and
    False when the field is not unique within the study."""

    def __init__(self, study_description: str, *, field_missing: bool) -> None:
        self.study_description = study_description
        self.field_missing = field_missing
        super().__init__(study_description)


class LegacySampleNameFieldError(Exception):
    """Raised when the legacy sample_name lookup cannot run on a study: the
    study has no biosample field named sample_name, or one that is not unique
    within the study."""


def classify_preflight(
    input_sample_identities: list[InputSampleIdentity],
    project_identities: dict[int, ProjectIdentity],
    templates: dict[str, PreflightControlTemplate],
    facts: PreflightPresubmitFacts,
    *,
    check_legacy_sample_name: bool,
) -> PreflightPresubmitPlan:
    """Apply the presubmit rules to every input sample and project.

    An input sample flagged do-not-use is left out with a warning. A standard
    input sample must resolve, by its identifiers or, when it has none and
    `check_legacy_sample_name` is set, by its sample_name in its primary study.
    A control resolves by its identifiers only and is linked to its project
    studies, unless its biosample is retired or its link to a study is. A control
    named by nothing, for which a presubmit of the same bytes created a biosample,
    is treated as that existing control, and that biosample's export id is
    written back. Any other control named by nothing but an unmatched tube id, or
    by nothing at all, gets a new biosample from the template for its
    sample_type, unless another such control has the same tube id (after
    normalization), which is treated as a problem for each of them.
    """
    plan = PreflightPresubmitPlan()

    # Resolve each project to its study; a project that does not resolve is a problem
    study_by_project_idx: dict[int, ResolvedRef] = {}
    for project_idx, project_identity in project_identities.items():
        study = _resolve_project(project_identity, facts.study_by_key, plan.problems)
        if study is not None:
            study_by_project_idx[project_idx] = study

    for input_sample_identity in input_sample_identities:
        # A do-not-use input sample is left out
        if input_sample_identity.effective_do_not_use:
            plan.warnings.append(
                _item(
                    RequestItemWarning,
                    input_sample_identity,
                    "is flagged do-not-use, so presubmit leaves it out",
                )
            )
            continue

        # Every control needs a template, in case it is necessary to create a biosample for it;
        # any non-standard sample_type is a control, and one with no template fails here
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

        # Find the input sample's studies; an input sample whose project did not
        # resolve gets no study links or new biosample in the plan; the plan
        # already holds the project's problem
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

    # Controls to create that share a tube are problems; creating one biosample
    # for them is not supported
    _report_shared_tubes(plan)
    return plan


def _report_shared_tubes(plan: PreflightPresubmitPlan) -> None:
    """Add to `plan`'s problems each control to create whose normalized tube id
    another control to create also has."""
    # Group the controls to create by normalized tube
    identities_by_tube: dict[str, list[InputSampleIdentity]] = {}
    for control_biosample_to_create in plan.control_biosamples_to_create:
        identity = control_biosample_to_create.identity
        tube = identity.biosample.matrix_tube_id
        if tube is not None:
            normalized_tube = normalize_matrix_tube_id(tube)
            identities_by_tube.setdefault(normalized_tube, []).append(identity)

    # Each control in a group of two or more is a problem naming the others
    for normalized_tube, identities in identities_by_tube.items():
        if len(identities) < 2:
            continue
        for identity in identities:
            others = ", ".join(o.locator for o in identities if o is not identity)
            plan.problems.append(
                _item(
                    RequestItemProblem,
                    identity,
                    f"shares matrix_tube_id {normalized_tube!r} with {others}, and presubmit"
                    " cannot create a biosample for a tube that several controls share",
                )
            )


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
    """Add a standard input sample's problem or write-back to `plan`, if it has
    one."""
    # An input sample with identifiers must resolve by them, every one agreeing
    if _has_identifier(identity):
        _resolve_sample(identity, facts, plan)
        return

    # With no biosample identifiers, find the input sample by its sample_name in
    # its primary study, if the legacy sample_name lookup is on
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
    biosample_idx = facts.legacy_sample_name_matches.get(identity.input_sample_idx)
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
    """Add a control's links, new biosample, write-back, warnings or problems to
    `plan`."""
    # A control named by nothing, for which a presubmit of the same bytes created
    # a biosample, is that existing control, so its export id is written back
    previously_created_idx = facts.previously_created_controls.get(identity.input_sample_idx)
    if previously_created_idx is not None:
        plan.export_ids_to_write_back[identity.input_sample_idx] = previously_created_idx
        if studies_resolved:
            biosample = ResolvedRef(
                previously_created_idx,
                "the biosample that an earlier presubmit of this file created",
            )
            _plan_existing_control(identity, biosample, studies, facts, plan)
        return

    # A control named by nothing, or only by a tube id no biosample has, is created
    if not _has_identifier(identity) or _only_tube_missed(identity, facts):
        if studies_resolved:
            primary, *secondaries = (study.idx for study in studies)
            secondary_idxs = tuple(dict.fromkeys(s for s in secondaries if s != primary))
            plan.control_biosamples_to_create.append(
                ControlBiosampleToCreate(identity, primary, secondary_idxs, template)
            )
        return

    # Otherwise it must resolve by its identifiers, as a standard input sample does
    biosample = _resolve_sample(identity, facts, plan)
    if biosample is None or not studies_resolved:
        return
    _plan_existing_control(identity, biosample, studies, facts, plan)


def _plan_existing_control(
    identity: InputSampleIdentity,
    biosample: ResolvedRef,
    studies: list[ResolvedRef],
    facts: PreflightPresubmitFacts,
    plan: PreflightPresubmitPlan,
) -> None:
    """Add to `plan` the links that the existing control `biosample` lacks to
    `studies`, or, where its link to a study is retired, a warning naming that
    study instead of the link. A retired `biosample` gets no links and one warning,
    whether or not it is linked to every study."""
    # Each study once, as the first project naming it describes it
    first_study_by_idx: dict[int, ResolvedRef] = {}
    for study in studies:
        first_study_by_idx.setdefault(study.idx, study)

    # A retired biosample is left alone. The warning names the studies it is not
    # linked to and what follows: insert_prep_sample refuses its sequenced sample
    retired_biosample_linked_study_idxs = facts.links_of_retired_biosamples.get(biosample.idx)
    if retired_biosample_linked_study_idxs is not None:
        unlinked = [
            study.description
            for study in first_study_by_idx.values()
            if study.idx not in retired_biosample_linked_study_idxs
        ]
        not_linked = f", so it is not linked to {' or '.join(unlinked)}," if unlinked else ""
        plan.warnings.append(
            _item(
                RequestItemWarning,
                identity,
                f"{biosample.description} is retired{not_linked} and the sequenced sample"
                " for this well will be refused until the biosample is un-retired",
            )
        )
        return

    # A live biosample is linked to each study, except one whose link to it is
    # retired, which is left alone with a warning
    retired_link_study_idxs = facts.retired_links_of_live_biosamples.get(biosample.idx, frozenset())
    for study in first_study_by_idx.values():
        if study.idx in retired_link_study_idxs:
            plan.warnings.append(
                _item(
                    RequestItemWarning,
                    identity,
                    f"the link between {biosample.description} and {study.description} is"
                    " retired, so presubmit does not relink them",
                )
            )
        else:
            plan.study_links_to_add.append((biosample.idx, study.idx))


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
    """Read the preflight in `preflight_bytes`, decide what presubmitting it
    changes, and, when that finds no problems, make those changes in `conn`'s
    transaction: link existing control biosamples to studies, create control
    biosamples, and write export ids into the preflight, which is returned. When
    it finds problems, return them with nothing written.

    `tiers` must hold admin on the primary study of every control whose
    biosample is created; RuntimeError otherwise.
    Raises MalformedPreflightError when the bytes are not a readable preflight,
    and LegacySampleNameFieldError when `check_legacy_sample_name` is set and a
    primary study has no unique sample_name field.
    """
    require_transaction(conn)
    preflight_sha256 = hashlib.sha256(preflight_bytes).hexdigest()
    with ExitStack() as stack:
        # Open the preflight and read its input samples and projects; an error
        # here means the uploaded file is not a readable preflight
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
            preflight_sha256=preflight_sha256,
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

        # No row lock is taken, so a biosample retired after the facts were read
        # could still be linked here. Creating the sequenced sample for its well
        # then answers 409 until the biosample is un-retired (insert_prep_sample)
        for biosample_idx, study_idx in plan.study_links_to_add:
            await insert_entity_to_study(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=biosample_idx,
                study_idx=study_idx,
                created_by_idx=caller_idx,
                on_conflict="ignore",
            )

        # Create each control's biosample, looking up each template checklist's idx once
        checklist_names = {c.template.metadata_checklist for c in plan.control_biosamples_to_create}
        checklist_idx_by_name = {
            name: await fetch_metadata_checklist_idx_by_name(conn, name) for name in checklist_names
        }
        created_biosample_idxs: dict[int, int] = {}
        for control_biosample_to_create in plan.control_biosamples_to_create:
            template = control_biosample_to_create.template
            biosample_idx = await _create_control_biosample(
                conn,
                control_biosample_to_create,
                caller_idx=caller_idx,
                tiers=tiers,
                preflight_sha256=preflight_sha256,
                metadata_checklist_idx=checklist_idx_by_name[template.metadata_checklist],
            )
            input_sample_idx = control_biosample_to_create.identity.input_sample_idx
            created_biosample_idxs[input_sample_idx] = biosample_idx

        # Write the export id of each legacy sample_name match and each created
        # control into the preflight, and serialize it
        export_ids_to_write_back = {**plan.export_ids_to_write_back, **created_biosample_idxs}
        await _write_back_export_ids(sqlite_conn, conn, export_ids_to_write_back)
        presubmitted_preflight = dump_db_bytes(sqlite_conn)

    result = PreflightPresubmitResult(
        presubmitted_preflight=presubmitted_preflight,
        problems=[],
        warnings=plan.warnings,
        item_count=item_count,
    )
    return result


async def _create_control_biosample(
    conn: asyncpg.Connection,
    control_biosample_to_create: ControlBiosampleToCreate,
    *,
    caller_idx: int,
    tiers: CallerMetadataTiers,
    preflight_sha256: str,
    metadata_checklist_idx: int,
) -> int:
    """Create the control biosample that `control_biosample_to_create`
    describes, from its template, owned by the caller and linked to its primary
    and secondary studies; return its idx."""
    template = control_biosample_to_create.template
    identity = control_biosample_to_create.identity

    control_source = _control_source(preflight_sha256, identity)
    metadata = {
        **template.fixed_metadata,
        BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE: template.qiita_sample_type_term_id,
        BIOSAMPLE_FIELD_CONTROL_SOURCE: control_source,
    }

    # Store the tube, if any, in its normalized form
    tube = identity.biosample.matrix_tube_id
    matrix_tube_id = None if tube is None else normalize_matrix_tube_id(tube)

    result = await import_biosample_from_owner_biosample_id(
        conn,
        primary_study_idx=control_biosample_to_create.primary_study_idx,
        secondary_study_idxs=control_biosample_to_create.secondary_study_idxs,
        owner_idx=caller_idx,
        owner_biosample_id_field_name=CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD,
        owner_biosample_id_value=_constructed_owner_biosample_id(control_source),
        caller_idx=caller_idx,
        metadata=metadata,
        tiers=tiers,
        metadata_checklist_idx=metadata_checklist_idx,
        matrix_tube_id=matrix_tube_id,
        global_internal_names=True,
    )
    return result.biosample_idx


def _control_source(preflight_sha256: str, identity: InputSampleIdentity) -> str:
    """Return the control_source value of the biosample created for the control
    `identity` in the preflight whose uploaded bytes hash to `preflight_sha256`."""
    # Why control_source exists: see migration 20261211000000_control_source_field.sql.
    # A caller that never received the result holds only the uploaded file, so the
    # hash is of the bytes as uploaded, and the locator names the control within it.
    control_source = f"preflight_sha256={preflight_sha256};{identity.locator}"
    return control_source


def _constructed_owner_biosample_id(control_source: str) -> str:
    """Return the owner biosample id of the biosample created for the control
    whose control_source is `control_source`; the same control_source always
    gives the same id."""
    # Derived, not random, so that the owner biosample id field's uniqueness in the
    # study stops a second presubmit of the same bytes creating this control again
    owner_biosample_id = uuid5(CONSTRUCTED_OWNER_BIOSAMPLE_ID_NAMESPACE, control_source)
    return str(owner_biosample_id)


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
    preflight_sha256: str,
    check_legacy_sample_name: bool,
    tiers: CallerMetadataTiers,
) -> PreflightPresubmitFacts:
    """Read the biosamples and studies that the usable input samples' and the
    projects' identifiers name, retired biosamples included; the biosample that a
    presubmit of the bytes hashing to `preflight_sha256` created for each control
    with no identifier, if any; every study link of each retired biosample among
    all these; and every retired study link of each live one. With
    `check_legacy_sample_name` set, also read the legacy sample_name matches; a
    primary study with no unique sample_name field raises
    LegacySampleNameFieldError.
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

    legacy_sample_name_matches: dict[int, int] = {}
    if check_legacy_sample_name:
        legacy_sample_name_matches = await _fetch_legacy_sample_name_matches(
            conn, usable_input_sample_identities, project_identities, study_by_key, tiers
        )
    previously_created_controls = await _fetch_previously_created_controls(
        conn,
        usable_input_sample_identities,
        project_identities,
        study_by_key,
        preflight_sha256,
        tiers,
    )

    # Read retirement and links for every biosample found, by identifier or as
    # one an earlier presubmit of these bytes created
    found_biosample_idxs = {
        idx for hits in biosample_by_key.values() for idx in hits.values()
    } | set(previously_created_controls.values())
    links_of_retired_biosamples, retired_links_of_live_biosamples = await _fetch_study_links(
        conn, found_biosample_idxs
    )
    facts = PreflightPresubmitFacts(
        biosample_by_key=biosample_by_key,
        study_by_key=study_by_key,
        legacy_sample_name_matches=legacy_sample_name_matches,
        links_of_retired_biosamples=links_of_retired_biosamples,
        retired_links_of_live_biosamples=retired_links_of_live_biosamples,
        previously_created_controls=previously_created_controls,
    )
    return facts


async def _fetch_legacy_sample_name_matches(
    conn: asyncpg.Connection,
    usable_input_sample_identities: list[InputSampleIdentity],
    project_identities: dict[int, ProjectIdentity],
    study_by_key: Mapping[str, dict[str, int]],
    tiers: CallerMetadataTiers,
) -> dict[int, int]:
    """Find, for each standard input sample with no biosample identifier, the
    biosample whose sample_name field in the input sample's primary study holds
    the input sample's sample_name, as {input_sample_idx: biosample_idx}.

    A fallback for samples identified only by sample_name; new samples carry an
    external identifier instead. An input sample with neither a biosample
    identifier nor a sample_name raises MalformedPreflightError, and a primary
    study whose sample_name field is missing or not unique within the study
    raises LegacySampleNameFieldError naming the study.
    """
    # Pair each standard input sample that has no identifier with its sample_name
    sample_names: list[tuple[InputSampleIdentity, str]] = []
    for input_sample_identity in usable_input_sample_identities:
        is_standard = input_sample_identity.sample_type == SAMPLE_TYPE_STANDARD
        if not is_standard or _has_identifier(input_sample_identity):
            continue
        if input_sample_identity.sample_name is None:
            raise MalformedPreflightError(
                f"input sample {input_sample_identity.locator} has neither a biosample"
                " identifier nor a sample_name"
            )
        sample_names.append((input_sample_identity, input_sample_identity.sample_name))

    # A study whose sample_name field is missing or not unique stops the lookup,
    # named as the preflight's project names it
    try:
        matches = await _fetch_unique_field_matches(
            conn,
            sample_names,
            project_identities,
            study_by_key,
            display_name=LEGACY_SAMPLE_NAME_DISPLAY_NAME,
            tiers=tiers,
            unusable_field_matches_nothing=False,
        )
    except _UnusableLookupFieldError as exc:
        if exc.field_missing:
            raise LegacySampleNameFieldError(
                f"{exc.study_description} has no biosample field"
                f" {LEGACY_SAMPLE_NAME_DISPLAY_NAME!r}, so the legacy sample_name lookup"
                " cannot run there"
            ) from exc.__cause__
        raise LegacySampleNameFieldError(
            f"{exc.study_description}'s biosample field {LEGACY_SAMPLE_NAME_DISPLAY_NAME!r}"
            " is not unique within the study, so the legacy sample_name lookup cannot"
            " run there"
        ) from exc.__cause__
    return matches


async def _fetch_previously_created_controls(
    conn: asyncpg.Connection,
    usable_input_sample_identities: list[InputSampleIdentity],
    project_identities: dict[int, ProjectIdentity],
    study_by_key: Mapping[str, dict[str, int]],
    preflight_sha256: str,
    tiers: CallerMetadataTiers,
) -> dict[int, int]:
    """Find, for each control with no biosample identifier, the biosample that a
    presubmit of the bytes hashing to `preflight_sha256` created for it: the one
    whose owner biosample id, in the control's primary study, is the id derived
    from that hash and the control's locator. Return {input_sample_idx:
    biosample_idx}; a control with no such biosample is absent.
    """
    # Pair each control that has no identifier with the owner biosample id its
    # biosample would carry if it already existed
    owner_biosample_ids: list[tuple[InputSampleIdentity, str]] = []
    for input_sample_identity in usable_input_sample_identities:
        is_control = input_sample_identity.sample_type != SAMPLE_TYPE_STANDARD
        if not is_control or _has_identifier(input_sample_identity):
            continue
        control_source = _control_source(preflight_sha256, input_sample_identity)
        owner_biosample_id = _constructed_owner_biosample_id(control_source)
        owner_biosample_ids.append((input_sample_identity, owner_biosample_id))

    # Look up matches to those owner biosample ids. A study without a unique
    # constructed_sample_name field cannot identify any pre-existing control
    # that presubmit created, so it just gives no matches (not an error)
    matches = await _fetch_unique_field_matches(
        conn,
        owner_biosample_ids,
        project_identities,
        study_by_key,
        display_name=CONSTRUCTED_OWNER_BIOSAMPLE_ID_FIELD,
        tiers=tiers,
        unusable_field_matches_nothing=True,
    )
    return matches


async def _fetch_unique_field_matches(
    conn: asyncpg.Connection,
    values: list[tuple[InputSampleIdentity, str]],
    project_identities: dict[int, ProjectIdentity],
    study_by_key: Mapping[str, dict[str, int]],
    *,
    display_name: str,
    tiers: CallerMetadataTiers,
    unusable_field_matches_nothing: bool,
) -> dict[int, int]:
    """Find, for each (input sample, value) pair in `values`, the biosample whose
    field `display_name` in the input sample's primary study holds the value, as
    {input_sample_idx: biosample_idx}.

    An input sample whose primary project is not among `project_identities` or
    names no study is absent, as is one whose value no biosample holds. A primary
    study whose field is missing, or not unique within the study, matches
    nothing when `unusable_field_matches_nothing` is set; otherwise it raises
    _UnusableLookupFieldError naming the study and saying which of the two it
    is.
    """
    # Group the values by primary study
    study_by_input_sample_idx: dict[int, ResolvedRef] = {}
    values_by_study_idx: dict[int, set[str]] = {}
    description_by_study_idx: dict[int, str] = {}
    for input_sample_identity, value in values:
        project_identity = project_identities.get(input_sample_identity.primary_project_idx)
        if project_identity is None:
            continue
        study = _resolve_project(project_identity, study_by_key, [])
        if study is None:
            continue
        study_by_input_sample_idx[input_sample_identity.input_sample_idx] = study
        values_by_study_idx.setdefault(study.idx, set()).add(value)
        description_by_study_idx.setdefault(study.idx, study.description)

    # One batched lookup per study
    matches_by_study_idx: dict[int, dict[str, int]] = {}
    for study_idx, study_values in values_by_study_idx.items():
        try:
            matches_by_study_idx[study_idx] = await resolve_unique_field_values(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                study_idx=study_idx,
                display_name=display_name,
                values=sorted(study_values),
                tiers=tiers,
            )
        except (MetadataUnknownFieldsError, StudyFieldNotUniqueInStudyError) as exc:
            if not unusable_field_matches_nothing:
                field_missing = isinstance(exc, MetadataUnknownFieldsError)
                raise _UnusableLookupFieldError(
                    description_by_study_idx[study_idx], field_missing=field_missing
                ) from exc
            matches_by_study_idx[study_idx] = {}

    # Map each input sample to the biosample its value names, if any
    biosample_by_input_sample_idx: dict[int, int] = {}
    for input_sample_identity, value in values:
        study = study_by_input_sample_idx.get(input_sample_identity.input_sample_idx)
        if study is None:
            continue
        biosample_idx = matches_by_study_idx[study.idx].get(value)
        if biosample_idx is not None:
            biosample_by_input_sample_idx[input_sample_identity.input_sample_idx] = biosample_idx
    return biosample_by_input_sample_idx


async def _fetch_study_links(
    conn: asyncpg.Connection,
    biosample_idxs: Collection[int],
) -> tuple[dict[int, frozenset[int]], dict[int, frozenset[int]]]:
    """Return, for each retired biosample among `biosample_idxs`, every study it
    has a link row with, active or retired; and, for each live biosample among
    them, every study whose link row with it is retired."""
    matched_idxs = sorted(biosample_idxs)
    rows_by_idx = await fetch_biosamples_by_idxs(conn, matched_idxs)
    all_links = await fetch_study_idxs_by_biosample_idx(conn, matched_idxs, include_retired=True)

    retired_idxs = [idx for idx, row in rows_by_idx.items() if row["retired"]]
    links_of_retired_biosamples = {idx: frozenset(all_links.get(idx, [])) for idx in retired_idxs}

    live_idxs = [idx for idx, row in rows_by_idx.items() if not row["retired"]]
    active_links = await fetch_active_study_idxs_by_biosample_idx(conn, live_idxs)
    # A live biosample's retired links are its link rows less its active ones
    retired_links_of_live_biosamples = {
        idx: frozenset(all_links.get(idx, [])) - frozenset(active_links.get(idx, []))
        for idx in live_idxs
    }

    return links_of_retired_biosamples, retired_links_of_live_biosamples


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
