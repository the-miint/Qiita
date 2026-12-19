"""Helpers for tests that edit and read kl-run-preflight preflight files, and the
amplicon fixture's input samples that those tests use."""

from qiita_common.models import RequestItemWarning
from run_preflight import (
    InputSampleIdentity,
    ProjectIdentity,
    dump_db_bytes,
    get_input_sample_identities,
    get_project_identities,
    load_db_bytes,
    set_input_sample_do_not_use,
    set_input_sample_identifier,
)
from run_preflight.constants import InputSampleIdentifierKind

# A standard input sample and two extraction_blank controls in the amplicon
# fixture; the first control's 9-digit tube is stored zero-padded
AMPLICON_STANDARD_SAMPLE = "sample.00001"
AMPLICON_CONTROL_SAMPLE = "BLANK.S4.4.D2"
AMPLICON_SECOND_CONTROL_SAMPLE = "BLANK.S4.4.D9"
AMPLICON_CONTROL_SAMPLE_STORED_TUBE = "0363343011"


def edit_preflight(
    preflight_bytes: bytes,
    *,
    keep: set[int],
    clear: dict[int, tuple[InputSampleIdentifierKind, ...]],
    sample_type: dict[int, str] | None = None,
) -> bytes:
    """Return `preflight_bytes` with every input sample outside `keep` flagged
    do-not-use, for each input_sample_idx in `clear` those identifier kinds
    cleared, and for each in `sample_type` that sample_type set."""
    sqlite_conn = load_db_bytes(preflight_bytes)
    try:
        for input_sample_identity in get_input_sample_identities(
            sqlite_conn, include_do_not_use=True
        ):
            if input_sample_identity.input_sample_idx not in keep:
                set_input_sample_do_not_use(sqlite_conn, input_sample_identity.input_sample_idx)
        for input_sample_idx, identifier_kinds in clear.items():
            for identifier_kind in identifier_kinds:
                set_input_sample_identifier(
                    sqlite_conn, identifier_kind, None, input_sample_idx=input_sample_idx
                )
        # run_preflight has no setter for a sample_type, so it is written directly
        for input_sample_idx, name in (sample_type or {}).items():
            sqlite_conn.execute(
                "UPDATE input_sample SET sample_type_idx ="
                " (SELECT sample_type_idx FROM sample_type WHERE name = ?)"
                " WHERE input_sample_idx = ?",
                (name, input_sample_idx),
            )
        sqlite_conn.commit()
        edited = dump_db_bytes(sqlite_conn)
    finally:
        sqlite_conn.close()
    return edited


def read_preflight(
    preflight_bytes: bytes,
) -> tuple[list[InputSampleIdentity], dict[int, ProjectIdentity]]:
    """Return every input sample's identity, do-not-use ones included, and the
    project identities of `preflight_bytes`."""
    sqlite_conn = load_db_bytes(preflight_bytes)
    try:
        input_sample_identities = get_input_sample_identities(sqlite_conn, include_do_not_use=True)
        project_identities = get_project_identities(sqlite_conn)
    finally:
        sqlite_conn.close()
    return input_sample_identities, project_identities


def by_sample_name(
    input_sample_identities: list[InputSampleIdentity], sample_name: str
) -> InputSampleIdentity:
    """Return the input sample whose sample_name is `sample_name`."""
    (named,) = (
        input_sample_identity
        for input_sample_identity in input_sample_identities
        if input_sample_identity.sample_name == sample_name
    )
    return named


def do_not_use_warnings(
    input_sample_identities: list[InputSampleIdentity],
) -> list[RequestItemWarning]:
    """Return the warning presubmit gives each do-not-use input sample, in order."""
    warnings = [
        RequestItemWarning(
            item_id=input_sample_identity.locator,
            message=f"sample_name {input_sample_identity.sample_name!r}: is flagged"
            " do-not-use, so presubmit leaves it out",
        )
        for input_sample_identity in input_sample_identities
        if input_sample_identity.effective_do_not_use
    ]
    return warnings
