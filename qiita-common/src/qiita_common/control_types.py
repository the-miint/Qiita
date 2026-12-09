"""Control classification of `Qiita Sample Type` terms, and the preflight control
templates filed under them, loaded from `data/control_types.yml`."""

from dataclasses import dataclass
from enum import StrEnum
from functools import cache
from importlib import resources

import yaml

from qiita_common.models import BIOSAMPLE_FIELD_CONTROL_SOURCE, BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE

_PRESUBMIT_OWNED_FIELDS = frozenset(
    {BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE, BIOSAMPLE_FIELD_CONTROL_SOURCE}
)
_PREFLIGHT_SAMPLE_TYPES_KEY = "preflight_sample_types"
_METADATA_CHECKLIST_KEY = "metadata_checklist"
_METADATA_KEY = "metadata"
_FIXED_KEY = "fixed"
_TERM_ENTRY_KEYS = frozenset({_PREFLIGHT_SAMPLE_TYPES_KEY})
_TEMPLATE_KEYS = frozenset({_METADATA_CHECKLIST_KEY, _METADATA_KEY})
_TEMPLATE_METADATA_KEYS = frozenset({_FIXED_KEY})


class ControlKind(StrEnum):
    NEGATIVE = "negative"
    POSITIVE = "positive"
    NOT_CONTROL = "not_control"


@dataclass(frozen=True)
class PreflightControlTemplate:
    """What each new biosample created for an input sample of one preflight
    sample_type is given: its `qiita_sample_type` term, its metadata checklist's
    name, and the fixed metadata values keyed by global field internal_name."""

    qiita_sample_type_term_id: str
    metadata_checklist: str
    fixed_metadata: dict[str, str]


class _UniqueKeyLoader(yaml.SafeLoader):
    """A safe loader that refuses a mapping key given twice instead of keeping the last."""


def _construct_unique_mapping(loader: _UniqueKeyLoader, node: yaml.MappingNode, deep=False):
    # Refuse a repeated key before building the mapping, which would drop all but one
    seen = set()
    for key_node, _value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in seen:
            raise ValueError(f"key {key!r} appears twice in one mapping")
        seen.add(key)
    mapping = loader.construct_mapping(node, deep=deep)
    return mapping


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping
)


@cache
def load_control_types() -> dict[str, ControlKind]:
    """Return the `term_id -> ControlKind` map; a term the file does not list is absent."""
    return parse_control_types(_read_packaged_file())


@cache
def load_preflight_control_templates() -> dict[str, PreflightControlTemplate]:
    """Return the `preflight sample_type -> PreflightControlTemplate` map; a
    sample_type with no template in the file is absent."""
    _kinds, templates = _parse_control_types_file(_read_packaged_file())
    return templates


def parse_control_types(text: str) -> dict[str, ControlKind]:
    """Parse `control_types.yml` text into its term classification.

    Any malformed term or template raises, so the file is refused as a whole.
    """
    kinds, _templates = _parse_control_types_file(text)
    return kinds


def _read_packaged_file() -> str:
    text = (
        resources.files("qiita_common.data")
        .joinpath("control_types.yml")
        .read_text(encoding="utf-8")
    )
    return text


def _parse_control_types_file(
    text: str,
) -> tuple[dict[str, ControlKind], dict[str, PreflightControlTemplate]]:
    """Parse the whole file into the term classification and the templates."""
    loaded = yaml.load(text, Loader=_UniqueKeyLoader)
    raw = _require_keys(loaded, frozenset(kind.value for kind in ControlKind), "control_types")

    kinds: dict[str, ControlKind] = {}
    templates: dict[str, PreflightControlTemplate] = {}
    for key, entries in raw.items():
        kind = ControlKind(key)

        # not_control is a flat list; a control kind maps each term to its entry
        if kind is ControlKind.NOT_CONTROL:
            if not isinstance(entries, list):
                raise ValueError(f"{key!r} must be a list, got {entries!r}")
            term_entries = [(term_id, {}) for term_id in entries]
        else:
            term_entries = list(_require_mapping(entries, repr(key)).items())

        for term_id, entry in term_entries:
            # Each term is text, classified exactly once across the file
            if not isinstance(term_id, str):
                raise ValueError(f"term {term_id!r} under {key!r} must be text")
            if term_id in kinds:
                first = kinds[term_id].value
                raise ValueError(f"term {term_id!r} listed under {first!r} and {key!r}")
            kinds[term_id] = kind

            # Collect the term's templates; each preflight sample_type has one term
            for preflight_sample_type, template in _term_templates(term_id, entry).items():
                if preflight_sample_type in templates:
                    first_term = templates[preflight_sample_type].qiita_sample_type_term_id
                    raise ValueError(
                        f"preflight sample_type {preflight_sample_type!r} listed under"
                        f" {first_term!r} and {term_id!r}"
                    )
                templates[preflight_sample_type] = template
    return kinds, templates


def _term_templates(term_id: str, entry: object) -> dict[str, PreflightControlTemplate]:
    """Parse one control term's entry into its templates, keyed by preflight sample_type."""
    label = f"term {term_id!r}"
    checked_entry = _require_keys(entry, _TERM_ENTRY_KEYS, label, all_required=False)
    raw_templates = _require_mapping(
        checked_entry.get(_PREFLIGHT_SAMPLE_TYPES_KEY, {}),
        f"{label} {_PREFLIGHT_SAMPLE_TYPES_KEY}",
    )
    templates = {
        preflight_sample_type: _parse_template(term_id, preflight_sample_type, raw)
        for preflight_sample_type, raw in raw_templates.items()
    }
    return templates


def _parse_template(
    term_id: str, preflight_sample_type: str, raw: object
) -> PreflightControlTemplate:
    """Parse and check one preflight sample_type's template under `term_id`."""
    label = f"preflight sample_type {preflight_sample_type!r}"
    if not isinstance(preflight_sample_type, str):
        raise ValueError(f"{label} under term {term_id!r} must be text")

    # The template and its metadata each have exactly the expected keys
    template_raw = _require_keys(raw, _TEMPLATE_KEYS, f"{label} template")
    metadata = _require_keys(
        template_raw[_METADATA_KEY], _TEMPLATE_METADATA_KEYS, f"{label} metadata"
    )

    # Fixed values are text, keyed by internal_name
    fixed = _require_mapping(metadata[_FIXED_KEY], f"{label} {_FIXED_KEY}")
    presubmit_owned_fields = sorted(_PRESUBMIT_OWNED_FIELDS.intersection(fixed))
    if presubmit_owned_fields:
        raise ValueError(
            f"{label} under term {term_id!r} sets {', '.join(presubmit_owned_fields)},"
            " which presubmit sets itself"
        )
    for field_name, value in fixed.items():
        if not isinstance(field_name, str) or not isinstance(value, str):
            raise ValueError(f"{label} fixed value of {field_name!r} must be text, got {value!r}")

    checklist = template_raw[_METADATA_CHECKLIST_KEY]
    if not isinstance(checklist, str):
        raise ValueError(f"{label} {_METADATA_CHECKLIST_KEY} must be text, got {checklist!r}")
    template = PreflightControlTemplate(
        qiita_sample_type_term_id=term_id,
        metadata_checklist=checklist,
        fixed_metadata=dict(fixed),
    )
    return template


def _require_mapping(value: object, label: str) -> dict:
    """Return `value` if it is a mapping; otherwise raise naming `label`."""
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be a mapping, got {value!r}")
    return value


def _require_keys(
    value: object, expected: frozenset[str], label: str, *, all_required: bool = True
) -> dict:
    """Return `value` if it is a mapping whose keys are exactly `expected`, or with
    `all_required=False` a subset of it; otherwise raise naming `label`."""
    mapping = _require_mapping(value, label)
    keys = set(mapping)
    keys_fit = keys == expected if all_required else keys <= expected
    if not keys_fit:
        qualifier = "" if all_required else "among "
        raise ValueError(f"{label} keys must be {qualifier}{sorted(expected)}, got {sorted(keys)}")
    return mapping
