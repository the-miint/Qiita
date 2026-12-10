"""Resolve biosample and study references, and pool rosters made of them, to
records by their external identifiers.

Every identifier on a reference must name the same record. Each miss,
unnormalizable value or disagreement becomes a collected problem rather than an
exception, so one pass reports them all.
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

import asyncpg
from qiita_common.models import (
    MATRIX_TUBE_ID_KEY,
    BiosampleLookupKey,
    BiosampleRef,
    RequestItemProblem,
    RosterResolvedRow,
    RosterResolveRow,
    StudyLookupKey,
    StudyRef,
    normalize_matrix_tube_id,
)

from qiita_control_plane.repositories.biosample import (
    fetch_active_study_idxs_by_biosample_idx,
    fetch_biosample_idxs_by_natural_key,
)
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.repositories.study import fetch_study_idxs_by_natural_key


@dataclass(frozen=True)
class RefSpec:
    """How one kind of entity is resolved from a ref whose fields are lookup keys."""

    noun: EntityKind
    ref_model: type[BiosampleRef] | type[StudyRef]
    fetch: Callable[..., Awaitable[dict[str, int]]]
    normalizers: Mapping[str, Callable[[str], str]] = field(default_factory=dict)
    miss_messages: Mapping[str, str] = field(default_factory=dict)


BIOSAMPLE_REF_SPEC = RefSpec(
    noun=EntityKind.BIOSAMPLE,
    ref_model=BiosampleRef,
    fetch=fetch_biosample_idxs_by_natural_key,
    normalizers={MATRIX_TUBE_ID_KEY: normalize_matrix_tube_id},
    miss_messages={MATRIX_TUBE_ID_KEY: "no {noun} has {label}; register it before submitting"},
)
STUDY_REF_SPEC = RefSpec(
    noun=EntityKind.STUDY, ref_model=StudyRef, fetch=fetch_study_idxs_by_natural_key
)


@dataclass(frozen=True)
class RosterFacts:
    """What the database knows about a roster's identifiers.

    Each `*_by_key` maps a lookup key to {normalized value: idx}; `study_links`
    maps a biosample_idx to its active study_idxs, ascending. Only non-retired
    biosamples appear.
    """

    biosample_by_key: dict[BiosampleLookupKey, dict[str, int]]
    study_by_key: dict[StudyLookupKey, dict[str, int]]
    study_links: dict[int, list[int]]


@dataclass(frozen=True)
class ResolvedRef:
    idx: int
    description: str


@dataclass(frozen=True)
class RefLookup:
    """What looking up every identifier on one ref found, unjudged.

    `hits` maps each identifier's label ("<key> '<value>'") to the idx it names;
    `misses` holds (key, label) for each identifier that names nothing; `errors`
    holds (key, message) for each identifier whose value could not be normalized.
    """

    hits: dict[str, int]
    misses: list[tuple[str, str]]
    errors: list[tuple[str, str]]


def lookup_ref(
    ref: BiosampleRef | StudyRef, spec: RefSpec, by_key: Mapping[str, dict[str, int]]
) -> RefLookup:
    """Look up every identifier on `ref` in `by_key`, without judging the result."""
    hits: dict[str, int] = {}
    misses: list[tuple[str, str]] = []
    errors: list[tuple[str, str]] = []

    # Visit each identifier kind in field order, skipping those that the ref leaves unset
    for key in spec.ref_model.model_fields:
        raw = getattr(ref, key)
        if raw is None:
            continue

        # Normalize the value to its stored form; record a malformed one as an error
        try:
            value = _normalize(spec, key, raw)
        except ValueError as exc:
            errors.append((key, str(exc)))
            continue

        # Look the value up among this kind's known values, recording a hit or a miss
        label = f"{key} {value!r}"
        idx = by_key.get(key, {}).get(value)
        if idx is None:
            misses.append((key, label))
        else:
            hits[label] = idx
    lookup = RefLookup(hits=hits, misses=misses, errors=errors)
    return lookup


def _normalize(spec: RefSpec, key: str, raw: str) -> str:
    normalizer = spec.normalizers.get(key)
    return raw if normalizer is None else normalizer(raw)


def miss_message(spec: RefSpec, key: str, label: str) -> str:
    """The problem message for an identifier `label`, of kind `key`, that names nothing."""
    template = spec.miss_messages.get(key, "no {noun} has {label}")
    message = template.format(noun=spec.noun, label=label)
    return message


def resolve_ref(
    ref: BiosampleRef | StudyRef,
    spec: RefSpec,
    by_key: Mapping[str, dict[str, int]],
    problems: list[str],
) -> ResolvedRef | None:
    """Resolve `ref` to the entity that every one of its identifiers names. When
    an identifier cannot be normalized or names nothing, or the identifiers name
    different entities, append why to `problems` and return None."""
    lookup = lookup_ref(ref, spec, by_key)

    # Report each failed identifier in field order, as the ref lists them
    error_by_key = dict(lookup.errors)
    label_by_missed_key = dict(lookup.misses)
    found: list[str] = []
    for key in spec.ref_model.model_fields:
        if key in error_by_key:
            found.append(error_by_key[key])
        elif key in label_by_missed_key:
            found.append(miss_message(spec, key, label_by_missed_key[key]))
    if len(set(lookup.hits.values())) > 1:
        found.append(f"the identifiers name more than one {spec.noun}: {', '.join(lookup.hits)}")
    problems.extend(found)
    if found:
        return None
    (idx,) = set(lookup.hits.values())
    resolved = ResolvedRef(idx=idx, description=f"the {spec.noun} with {' and '.join(lookup.hits)}")
    return resolved


def classify_roster(
    rows: list[RosterResolveRow], facts: RosterFacts
) -> tuple[list[RosterResolvedRow], list[RequestItemProblem]]:
    """Apply the resolution rules to every row.

    Returns (resolved, problems): `resolved` in request order for the rows
    that resolved cleanly, `problems` in request order for the rest. A caller
    refuses the roster when `problems` is non-empty.
    """
    resolved: list[RosterResolvedRow] = []
    problems: list[RequestItemProblem] = []
    for row in rows:
        row_problems: list[str] = []
        biosample = resolve_ref(
            row.biosample, BIOSAMPLE_REF_SPEC, facts.biosample_by_key, row_problems
        )
        studies = [
            resolve_ref(project, STUDY_REF_SPEC, facts.study_by_key, row_problems)
            for project in (row.primary_project, *row.secondary_projects)
        ]
        if biosample is not None:
            links = facts.study_links.get(biosample.idx, [])
            for study in studies:
                if study is not None and study.idx not in links:
                    row_problems.append(f"{biosample.description} is not in {study.description}")

        # A secondary named by other identifiers can still be the primary's study
        primary_study, *secondary_studies = studies
        if primary_study is not None:
            for study in secondary_studies:
                if study is not None and study.idx == primary_study.idx:
                    row_problems.append(f"{study.description} is also the primary project")

        if row_problems:
            problems.extend(
                RequestItemProblem(item_id=row.item_id, message=m) for m in row_problems
            )
            continue
        assert biosample is not None and primary_study is not None
        assert None not in secondary_studies
        resolved.append(
            RosterResolvedRow(
                item_id=row.item_id,
                biosample_idx=biosample.idx,
                primary_study_idx=primary_study.idx,
                secondary_study_idxs=[s.idx for s in secondary_studies],
            )
        )
    return resolved, problems


async def fetch_by_key(
    conn: asyncpg.Pool | asyncpg.Connection,
    spec: RefSpec,
    refs: list[BiosampleRef] | list[StudyRef],
) -> dict[str, dict[str, int]]:
    """Look up every identifier on `refs`, one query per identifier kind, and
    return {identifier kind: {stored value: idx}}.

    Every identifier kind of `spec`'s ref model is a key, and a value that names
    nothing is absent. A value is first normalized by its kind's normalizer in
    `spec`, if it has one; a value that its normalizer raises on, such as a tube
    id that is not in the valid digit range, is left out of the query.
    """
    by_key: dict[str, dict[str, int]] = {}
    for key in spec.ref_model.model_fields:
        values: set[str] = set()
        for ref in refs:
            raw = getattr(ref, key)
            if raw is None:
                continue
            try:
                values.add(_normalize(spec, key, raw))
            except ValueError:
                continue
        by_key[key] = await spec.fetch(conn, key=key, values=sorted(values))
    return by_key


async def fetch_roster_facts(
    conn: asyncpg.Pool | asyncpg.Connection, rows: list[RosterResolveRow]
) -> RosterFacts:
    """Gather every fact `classify_roster` needs: one query per lookup key
    present, then one for the study links of every biosample found."""
    biosample_by_key = await fetch_by_key(conn, BIOSAMPLE_REF_SPEC, [r.biosample for r in rows])
    study_refs = [p for r in rows for p in (r.primary_project, *r.secondary_projects)]
    study_by_key = await fetch_by_key(conn, STUDY_REF_SPEC, study_refs)
    biosample_idxs = sorted({idx for hits in biosample_by_key.values() for idx in hits.values()})
    study_links = await fetch_active_study_idxs_by_biosample_idx(conn, biosample_idxs)
    facts = RosterFacts(
        biosample_by_key=biosample_by_key,
        study_by_key=study_by_key,
        study_links=study_links,
    )
    return facts
