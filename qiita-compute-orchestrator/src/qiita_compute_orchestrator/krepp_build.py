"""A krepp build folder: what is in it, what registration writes into it, and its checks.

A build is made outside Qiita and placed, by hand, at its master path under
PATH_DERIVED (``derived_store.krepp_build_relpath``), or made by registration from an
existing build (``link_build``). Registration
(``jobs.krepp_index_check``, the ``jest_nulls`` step, ``jobs.krepp_index_register``)
checks it, makes JEST's nulls and puts them in ``jest/``, inventories it and seals it
(``node_cache.seal``),
so a job can read it through ``node_cache.materialize``, which copies it to the
node's PATH_NODE_LOCAL on first use when that is set.

Layout::

    SHA256SUMS      `sha256sum -c` format, every file but itself
    manifest.json   the recorded index settings, the tree file, every file's size
    index/          the krepp files as krepp wrote them (`place_krepp`'s index directory)
    jest/           labelled.nwk (the backbone tree with JEST's clade labels), placed
                    with the index, and JEST's two filter nulls for that tree,
                    pre_null.json and post_null.json, which registration makes

Of krepp's files Qiita reads two kinds: the ``metadata-*.txt`` texts (``key: value``
lines carrying RECORDED_METADATA_KEYS) and the ``tree-*`` files; a test pins both
against an index built by the staged miint.
"""

from __future__ import annotations

import filecmp
import json
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path

import duckdb

from .derived_store import KREPP_INDEX_SUBDIR
from .node_cache import MANIFEST, SHA256SUMS, SealedFolderInvalid, all_files, seal
from .publish import published
from .slurm.contract import EXPECTED_FILE_MODE

JEST_SUBDIR = "jest"
JEST_LABELLED_TREE = f"{JEST_SUBDIR}/labelled.nwk"
# JEST's nulls, which registration's `jest_nulls` step makes from the build's tree
# (`JEST random-placement-uncertainty` for the pre-consensus filter,
# `JEST random-placement-dispersion` for the post-consensus one;
# workflows/assembly-placement/jest_nulls.sh). At each placement JEST refuses a null
# whose tree geometry, trial count, random placements per trial or seed differ from the
# run's; registration checks the two agree on their trial count and records it.
JEST_PRE_NULL = f"{JEST_SUBDIR}/pre_null.json"
JEST_POST_NULL = f"{JEST_SUBDIR}/post_null.json"
JEST_FILES = (JEST_LABELLED_TREE, JEST_PRE_NULL, JEST_POST_NULL)
# Each null file's `format`, as JEST writes it.
JEST_NULL_FORMATS = {
    JEST_PRE_NULL: "jest_preconsensus_null",
    JEST_POST_NULL: "jest_postconsensus_null",
}
MANIFEST_FORMAT = 1

# The metadata keys Qiita reads from every `metadata-*.txt` in `index/`: all are
# recorded in the manifest, and all but `frac` in reference_index.params.
# The metadata key holding the krepp version that wrote the build.
KREPP_VERSION_KEY = "krepp version"
RECORDED_METADATA_KEYS = (KREPP_VERSION_KEY, "k", "w", "h", "m", "frac")
# The manifest field holding the recorded metadata.
MANIFEST_SETTINGS_KEY = "settings"
# The manifest field naming the index's tree file (relative to the build folder),
# which registration compares with the reference's tree.
MANIFEST_TREE_FILE_KEY = "tree_file"
# The manifest field holding the trial count of JEST's two nulls, which JEST must be
# told (`--trials`; JEST_PRE_NULL's comment).
MANIFEST_JEST_NULL_TRIALS_KEY = "jest_null_trials"
# The manifest field holding the version of the JEST that made the nulls. The nulls do
# not carry it, so the jest_nulls step writes `JEST --version` beside them, in
# JEST_VERSION_FILE.
MANIFEST_JEST_VERSION_KEY = "jest_version"
JEST_VERSION_FILE = "jest_version.txt"
_JEST_VERSION_LINE = re.compile(r"JEST (\S+)\n?")


class KreppBuildInvalid(SealedFolderInvalid):
    """The folder is not the build it should be. `check` names the check that failed
    (stable, for logs); `detail` says what was found."""

    def __init__(self, check: str, detail: str):
        super().__init__(check, detail)
        self.args = (f"krepp build check {check!r} failed: {detail}",)


@dataclass(frozen=True)
class Inventory:
    """What registration needs from `index/`: the recorded settings, every file, and
    the index's tree file, which it compares with the reference's tree."""

    settings: dict[str, str]
    files: tuple[str, ...]
    tree_file: str


def _recorded_settings(index_dir: Path) -> dict[str, str]:
    """RECORDED_METADATA_KEYS from the index's metadata texts, read with DuckDB's
    read_text as miint's krepp docs show. Each key must be present with one value
    across the texts, since Qiita records one."""
    with duckdb.connect() as conn:
        rows = conn.execute(
            "SELECT key, regexp_extract(content, '(?m)^' || key || ': ([^\\r\\n]*)', 1),"
            " parse_filename(filename)"
            " FROM read_text(?) CROSS JOIN unnest(?::VARCHAR[]) AS t(key)",
            [str(index_dir / "metadata-*.txt"), list(RECORDED_METADATA_KEYS)],
        ).fetchall()
    if not rows:
        raise KreppBuildInvalid("metadata", f"{index_dir} holds no metadata-*.txt")
    by_key: dict[str, dict[str, list[str]]] = {}
    for key, value, name in rows:
        by_key.setdefault(key, {}).setdefault(value, []).append(name)
    settings: dict[str, str] = {}
    for key in RECORDED_METADATA_KEYS:
        found = by_key[key]
        if "" in found:
            raise KreppBuildInvalid("metadata", f"{sorted(found[''])} lack {key!r}")
        if len(found) != 1:
            detail = "; ".join(f"{v!r} in {sorted(n)}" for v, n in sorted(found.items()))
            raise KreppBuildInvalid("metadata", f"the metadata texts disagree on {key!r}: {detail}")
        (settings[key],) = found
    return settings


def inventory_index(index_dir: Path) -> Inventory:
    """Read `index/` for what registration records. Whether the files make a complete
    krepp index is krepp's to say; Qiita reads the settings it records and picks the
    tree it compares with the reference's, and refuses `tree-*` files that differ,
    since it compares only one. Raises KreppBuildInvalid, or SealedFolderInvalid
    (`link`, `unreadable`) from listing the files."""
    if not index_dir.is_dir():
        raise KreppBuildInvalid("inventory", f"{index_dir} is not a directory")
    names = all_files(index_dir)
    if not names:
        raise KreppBuildInvalid("inventory", f"{index_dir} is empty")
    settings = _recorded_settings(index_dir)
    trees = [n for n in names if "/" not in n and n.startswith("tree-")]
    if not trees:
        raise KreppBuildInvalid("tree", f"{index_dir} holds no tree-* file")
    first = (index_dir / trees[0]).read_bytes()
    for name in trees[1:]:
        if (index_dir / name).read_bytes() != first:
            raise KreppBuildInvalid("tree", f"{name} differs from {trees[0]}")
    return Inventory(
        settings=settings,
        files=tuple(f"{KREPP_INDEX_SUBDIR}/{n}" for n in names),
        tree_file=f"{KREPP_INDEX_SUBDIR}/{trees[0]}",
    )


def jest_null_trials(folder: Path) -> int:
    """The trial count JEST's two nulls in `folder` share. Raises KreppBuildInvalid
    (`jest_null`) when a null is not the JSON JEST writes for its filter or the two
    counts differ. The rest is JEST's check (JEST_PRE_NULL's comment)."""
    trials: dict[str, int] = {}
    for rel, fmt in JEST_NULL_FORMATS.items():
        try:
            null = json.loads((folder / rel).read_text())
        except (OSError, ValueError) as exc:
            raise KreppBuildInvalid("jest_null", f"{rel} is not readable JSON: {exc}") from exc
        if not isinstance(null, dict) or null.get("format") != fmt:
            found = null.get("format") if isinstance(null, dict) else type(null).__name__
            raise KreppBuildInvalid("jest_null", f"{rel} has format {found!r}, not {fmt!r}")
        n = null.get("trials")
        if isinstance(n, bool) or not isinstance(n, int) or n < 1:
            raise KreppBuildInvalid("jest_null", f"{rel} has trials {n!r}")
        trials[rel] = n
    if len(set(trials.values())) != 1:
        raise KreppBuildInvalid("jest_null", f"the nulls' trial counts differ: {trials}")
    return trials[JEST_PRE_NULL]


def stray_files(folder: Path, inventory: Inventory) -> list[str]:
    """The files in build `folder` that are not part of a build: not in its index
    (`inventory`), not JEST_FILES, and not the two files sealing writes."""
    content = [rel for rel in all_files(folder) if rel not in (SHA256SUMS, MANIFEST)]
    return sorted(set(content) - {*inventory.files, *JEST_FILES})


def copy_unless_present(src: Path, dst: Path, *, check: str, differs: str) -> None:
    """Copy `src` to `dst` by way of a partial (``publish.published``), or keep `dst`
    when it already holds the same bytes (a retry). Raises KreppBuildInvalid(`check`,
    `differs`) when it holds others. A partial left in a build would fail its sealing
    as a file that is not part of a build."""
    if dst.exists():
        if not filecmp.cmp(src, dst, shallow=False):
            raise KreppBuildInvalid(check, differs)
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    with published(dst) as (partial,):
        shutil.copyfile(src, partial)


def read_jest_version(made: Path) -> str:
    """The JEST version the jest_nulls step wrote in `made` (JEST_VERSION_FILE). Raises
    KreppBuildInvalid (`jest_null`) when the file is missing or not `JEST <version>`."""
    path = made / JEST_VERSION_FILE
    try:
        text = path.read_text()
    except OSError as exc:
        raise KreppBuildInvalid(
            "jest_null", f"the jest_nulls step wrote no {path.name}: {exc}"
        ) from exc
    match = _JEST_VERSION_LINE.fullmatch(text)
    if match is None:
        raise KreppBuildInvalid("jest_null", f"{path.name} holds {text!r}, not 'JEST <version>'")
    return match.group(1)


def link_build(source: Path, folder: Path) -> None:
    """Make build folder `folder` from the build at `source`, so new nulls can be made
    for the same index: every file of `source`'s index/ hard-linked into `folder`'s, and
    its labelled.nwk copied. A sealed folder refuses symlinks, and hard links keep the
    index from being stored twice; ``os.link`` needs both folders on one filesystem and
    the job's account allowed to link `source`'s files.

    A file already in `folder` is kept when it is `source`'s (a retry). Raises
    KreppBuildInvalid (`from_build`) when `folder` is `source`, when `source` has no
    labelled.nwk, when `folder`'s index/ holds a file that is not `source`'s, when its
    labelled.nwk differs, or when a link fails; from `inventory_index` when `source`
    holds no build index. Nothing is linked when `source` has no labelled.nwk."""
    if folder.resolve() == source.resolve():
        raise KreppBuildInvalid("from_build", f"{folder} is the build it would be made from")
    files = inventory_index(source / KREPP_INDEX_SUBDIR).files
    tree_src, tree_dst = source / JEST_LABELLED_TREE, folder / JEST_LABELLED_TREE
    if not tree_src.is_file():
        raise KreppBuildInvalid("from_build", f"{source.name} has no {JEST_LABELLED_TREE}")
    if (folder / KREPP_INDEX_SUBDIR).is_dir():
        held = {f"{KREPP_INDEX_SUBDIR}/{n}" for n in all_files(folder / KREPP_INDEX_SUBDIR)}
        other = sorted(held - set(files))
        if other:
            raise KreppBuildInvalid(
                "from_build", f"{folder} holds index files {source.name} does not: {other[:5]}"
            )
    for rel in files:
        src, dst = source / rel, folder / rel
        if dst.exists():
            if not os.path.samefile(src, dst):
                raise KreppBuildInvalid(
                    "from_build", f"{dst} is in the folder and is not {source.name}'s {rel}"
                )
            continue
        dst.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(src, dst)
        except OSError as exc:
            raise KreppBuildInvalid("from_build", f"cannot hard-link {src}: {exc}") from exc
    copy_unless_present(
        tree_src,
        tree_dst,
        check="from_build",
        differs=f"{tree_dst} is in the folder and differs from {source.name}'s",
    )


def write_build_files(
    folder: Path, *, reference_idx: int, build_label: str, jest_version: str, threads: int = 1
) -> tuple[str, dict]:
    """Inventory the folder and seal it (``node_cache.seal``) with `jest_version`, the
    JEST that made its nulls, and make every file in it read-only; return (sha256 of
    SHA256SUMS, manifest). Refuses a file
    that is not part of a build, and a folder sealed earlier with other content, which
    means it was edited after an earlier registration."""
    inventory = inventory_index(folder / KREPP_INDEX_SUBDIR)
    for rel in JEST_FILES:
        if not (folder / rel).is_file():
            raise KreppBuildInvalid("inventory", f"{rel} is missing")
    stray = stray_files(folder, inventory)
    if stray:
        raise KreppBuildInvalid("inventory", f"files that are not part of a build: {stray}")
    fields = {
        "format": MANIFEST_FORMAT,
        "reference_idx": reference_idx,
        "build_label": build_label,
        MANIFEST_SETTINGS_KEY: inventory.settings,
        MANIFEST_TREE_FILE_KEY: inventory.tree_file,
        MANIFEST_JEST_NULL_TRIALS_KEY: jest_null_trials(folder),
        MANIFEST_JEST_VERSION_KEY: jest_version,
    }
    sealed = seal(folder, fields, threads=threads)
    # Every file read-only, at the mode a native step's outputs get (EXPECTED_FILE_MODE):
    # contig_place hard-links the JEST files into its outputs, and the launcher sets
    # those to that mode, so a placement leaves the build's modes as they are.
    for rel in all_files(folder):
        (folder / rel).chmod(EXPECTED_FILE_MODE)
    return sealed
