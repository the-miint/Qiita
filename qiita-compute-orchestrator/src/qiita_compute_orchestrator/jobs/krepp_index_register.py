"""The last step of `reference-index-register`: put JEST's nulls into a krepp build
and seal it.

The build is a folder at ``PATH_DERIVED/references/{reference_idx}/krepp/{build_label}/``
(``derived_store.krepp_build_relpath``) that ``krepp_index_check`` checked. This step
copies the `jest_nulls` step's two nulls into its ``jest/`` and writes Qiita's files into
it (``write_build_files``: every file hashed once, manifest.json and SHA256SUMS
written); the ``register-index`` action that follows records it `registered`. Nothing
serves a registered build: the ``reference-index-activate`` workflow makes it the
reference's active build.

A null already in the folder is left as it is when it is byte for byte the one this
registration made (a retry, or a redrive that made them again: JEST makes the same null
from the same tree, trial count and seed), and refused otherwise.
"""

from __future__ import annotations

import filecmp
import json
import os
import shutil
from pathlib import Path

from pydantic import BaseModel
from qiita_common.krepp import SHA256SUMS_SHA256_PARAM
from qiita_common.models import INDEX_TYPE_KREPP, ReferenceIndexState

from ..config import get_settings
from ..derived_store import krepp_build_relpath, relative_path_under
from ..krepp_build import (
    JEST_NULL_FORMATS,
    KREPP_VERSION_KEY,
    MANIFEST_JEST_NULL_TRIALS_KEY,
    MANIFEST_SETTINGS_KEY,
    KreppBuildInvalid,
    write_build_files,
)
from ..node_cache import default_threads


class Inputs(BaseModel):
    """`reference_idx` and `work_ticket_idx` are injected scope scalars;
    `build_label` names the folder (one path segment); `jest_nulls` is the
    `jest_nulls` step's directory of the two nulls."""

    reference_idx: int
    work_ticket_idx: int
    build_label: str
    jest_nulls: Path


# The name a null is copied to before it is renamed into place, so a copy cut short (a
# walltime kill, a lost node) leaves no truncated null for a retry to refuse; a retry
# deletes a leftover one first, since the sealing step refuses a file not in a build.
PARTIAL_SUFFIX = ".partial"


def place_nulls(made: Path, folder: Path) -> None:
    """Copy the two nulls in `made` into the build `folder`. Raises KreppBuildInvalid
    (`jest_null`) when `made` lacks one, or the folder holds one that differs."""
    for rel in JEST_NULL_FORMATS:
        src, dst = made / Path(rel).name, folder / rel
        partial = dst.with_name(dst.name + PARTIAL_SUFFIX)
        partial.unlink(missing_ok=True)
        if not src.is_file():
            raise KreppBuildInvalid("jest_null", f"the jest_nulls step wrote no {src.name}")
        if dst.exists():
            if not filecmp.cmp(src, dst, shallow=False):
                raise KreppBuildInvalid(
                    "jest_null",
                    f"{rel} is in the folder and differs from the one this registration made;"
                    " the nulls are Qiita's to write: remove it and register again",
                )
            continue
        shutil.copyfile(src, partial)
        os.replace(partial, dst)


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    relpath = krepp_build_relpath(inputs.reference_idx, inputs.build_label)
    folder = relative_path_under(get_settings().path_derived, relpath)
    place_nulls(inputs.jest_nulls, folder)
    sums_sha256, manifest = write_build_files(
        folder,
        reference_idx=inputs.reference_idx,
        build_label=inputs.build_label,
        threads=default_threads(),
    )
    settings = manifest[MANIFEST_SETTINGS_KEY]
    meta = {
        "index_type": INDEX_TYPE_KREPP,
        "fs_path": relpath,
        "state": ReferenceIndexState.REGISTERED.value,
        "params": {
            SHA256SUMS_SHA256_PARAM: sums_sha256,
            "build_label": inputs.build_label,
            "krepp_version": settings[KREPP_VERSION_KEY],
            "k": int(settings["k"]),
            "w": int(settings["w"]),
            "h": int(settings["h"]),
            "m": int(settings["m"]),
            MANIFEST_JEST_NULL_TRIALS_KEY: manifest[MANIFEST_JEST_NULL_TRIALS_KEY],
            "file_count": len(manifest["files"]),
            "bytes": sum(manifest["files"].values()),
        },
    }
    meta_path = workspace / "krepp_index_meta.json"
    meta_path.write_text(json.dumps(meta, sort_keys=True))
    return {"krepp_index_meta": meta_path}
