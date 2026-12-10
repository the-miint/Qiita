"""Terminology models: the contract a staged release describes itself by, and
the closed value sets a terminology row and its terms are constrained to."""

from enum import StrEnum
from pathlib import PurePosixPath
from typing import Annotated

from pydantic import AfterValidator, AwareDatetime, BaseModel, Field

from qiita_common.auth_constants import MAX_NAME_LENGTH
from qiita_common.models.upload import SHA256_HEX_PATTERN

# Mirrors qiita.terminology.version VARCHAR(50); note that column's own
# comment mistakenly offers an ontology version IRI as an example, which
# does not fit in 50, but seems not worth a db migration to correct.
MAX_TERMINOLOGY_VERSION_LENGTH = 50

# The two strings identifying a release, named so one set of bounds governs
# every point accepting a name or version, not just the manifest.
TerminologyName = Annotated[str, Field(min_length=1, max_length=MAX_NAME_LENGTH)]
TerminologyVersion = Annotated[str, Field(min_length=1, max_length=MAX_TERMINOLOGY_VERSION_LENGTH)]


# The two relative-directory spellings, which name a directory rather than a
# file in it and so are not filenames despite carrying no separator.
_DIRECTORY_SPELLINGS = frozenset({".", ".."})


def _check_bare_filename(value: str) -> str:
    """Return `value` if it names a file with no directory part, else raise."""
    # PurePosixPath, not Path: a manifest is portable JSON, so the reading host
    # must not decide what counts as a directory separator.
    if value in _DIRECTORY_SPELLINGS or PurePosixPath(value).name != value:
        raise ValueError(
            f"{value!r} is not a bare filename; a release is read from a single flat directory"
        )
    return value


# How a release names one of its files. Bare because the name both locates the
# file and names its staged copy, so one carrying a directory or a `..` would
# reach outside the directory holding the manifest.
TerminologyFilename = Annotated[str, Field(min_length=1), AfterValidator(_check_bare_filename)]


class TerminologyStatus(StrEnum):
    """Lifecycle states of a terminology row.

    Mirrors the Postgres `qiita.terminology_status` enum. `loading` while a
    load is in flight; `active` when the load is complete and the row
    reflects a consistent terminology version; `failed` when a load aborted
    and the row's contents may be inconsistent with the source.

    A load currently applies as a single transaction, so only `active` is
    ever observable outside it: `loading` is rolled back or superseded
    before commit, and an aborted load restores the prior contents rather
    than committing `failed`. Both values are kept against a load design
    that can commit a partial state. The Postgres column comment describes
    the broader contract; reconciling it needs a migration, deferred until
    that design settles.
    """

    LOADING = "loading"
    ACTIVE = "active"
    FAILED = "failed"


class TerminologyTermObsoletionKind(StrEnum):
    """Reason a terminology_term row was marked obsolete on the most
    recent load.

    Mirrors the Postgres `qiita.terminology_term_obsoletion_kind` enum.
    `source_deprecated` when the source vocabulary deprecates or deletes the
    term; `source_merged` when the source merges this term into another;
    `silently_dropped` when the term disappears from a reload without a
    recorded replacement.
    """

    SOURCE_DEPRECATED = "source_deprecated"
    SOURCE_MERGED = "source_merged"
    SILENTLY_DROPPED = "silently_dropped"


class TerminologyManifestFile(BaseModel):
    """One file declared by a terminology manifest.

    `path` is the file's bare name within the staging directory holding the
    manifest; `sha256` is the lowercase hex digest of the file's bytes,
    carrying no `sha256:` prefix.
    """

    path: TerminologyFilename
    sha256: str = Field(pattern=SHA256_HEX_PATTERN)


class TerminologyManifest(BaseModel):
    """Description of one terminology release staged for load, read from
    `<staging_dir>/manifest.json`.

    Carries the (name, version) pair the load applies and the two release
    tables it reads, each with the checksum that must verify before the
    tables are parsed. Nothing describing how the tables were produced is
    recorded here — the manifest declares only what the load consumes.
    """

    name: TerminologyName
    version: TerminologyVersion
    terms: TerminologyManifestFile
    closure: TerminologyManifestFile


class TerminologyResponse(BaseModel):
    terminology_idx: Annotated[int, Field(gt=0)]
    name: str
    version: str
    status: TerminologyStatus
    loaded_at: AwareDatetime


class TerminologyTermResponse(BaseModel):
    """One term in the terminology bound to a terminology-typed global field.

    `term_id` is the value as written in a metadata file. It is the same string
    that `TerminologyTermRef.term_id` holds when a stored value is read.
    `label` is the term's display name. Neither is constrained beyond what
    qiita.terminology_term holds (NOT NULL, possibly empty), so a stored row
    never fails the response. `is_obsolete` marks a term that its source has retired.
    """

    term_id: str
    label: str
    alternate_label: str | None
    is_obsolete: bool


class MissingValueReasonResponse(BaseModel):
    """One qiita.missing_value_reason row: a reason that a metadata file may
    give in place of a field's value. `name` is the reason as written in a metadata
    file (such as `not provided`); `description` says when it applies.
    `is_obsolete` marks a reason retired from the curated set.
    """

    name: Annotated[str, Field(min_length=1)]
    description: str | None
    is_obsolete: bool


# A terminology's `active` state is not terminal: reloading the same
# terminology drops the row back to `loading` for the duration of the new load,
# and `failed` -> `loading` retries a failed load in place without deleting term
# rows something may already reference. Nothing reaches the `failed` edges while
# a load is one transaction — see TerminologyStatus.
VALID_TERMINOLOGY_STATUS_TRANSITIONS: dict[TerminologyStatus, set[TerminologyStatus]] = {
    TerminologyStatus.LOADING: {TerminologyStatus.ACTIVE, TerminologyStatus.FAILED},
    TerminologyStatus.ACTIVE: {TerminologyStatus.LOADING},
    TerminologyStatus.FAILED: {TerminologyStatus.LOADING},
}
