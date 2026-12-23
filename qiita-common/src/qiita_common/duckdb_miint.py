"""Shared helpers for components that load the miint DuckDB extension.

Pure Python — imports **no** duckdb, so qiita-common stays a lightweight
contract layer. It produces the connection-config dict, the INSTALL statement,
and the empty-input pre-check that both the orchestrator
(`qiita_compute_orchestrator.miint`, async) and the CLI
(`qiita_control_plane.miint`, sync) need, so the `MIINT_EXTENSION_REPO` /
`MIINT_EXTENSION_DIRECTORY` env contract is single-sourced rather than copied
into each.

miint installs from the team mirror (default `MIINT_MIRROR_URL`;
`MIINT_EXTENSION_REPO` overrides for a local/dev build) so every Qiita
component runs the **same** build — the mirror is the single source of truth for
the miint version, and pulling everyone from it avoids the community-vs-mirror
patchwork where hosts drift to different builds. Installing from the mirror
implies `allow_unsigned_extensions=true` (its signing chain is the team's own,
not DuckDB's). `MIINT_EXTENSION_DIRECTORY` selects the install directory; in
production it points at a shared directory that the deploy stages **once**
(`scripts/stage-miint-extension.sh`).

Install vs. load — the two halves of the contract:

- On the **cluster** (CO service, native SLURM jobs, the compute-readiness
  probe) miint is pre-staged into `MIINT_EXTENSION_DIRECTORY` at deploy, and
  runtime only ever `LOAD`s it (`miint_load_sql`). No compute node downloads the
  extension, needs the mirror reachable, or needs a writable `$HOME` — the
  per-job `FORCE INSTALL` that did all three was a footgun and is gone.
- The **client** `qiita reference load` CLI can't reach a deploy-staged dir
  (it runs from arbitrary hosts), so it `INSTALL`s into its own cache — but
  plain `INSTALL`, which is a no-op on a warm cache, not `FORCE`.

Cross-language note: the Rust data plane can't import this module, so it honors
the same env contract (`MIINT_EXTENSION_REPO` / `MIINT_EXTENSION_DIRECTORY`)
independently — keep the sides in sync (see `qiita-data-plane/src/main.rs`).

There is a THIRD copy for the same reason: `workflows/long-read-assembly/`'s
`miint_connect.py` runs inside the assemble and checkm SIFs, which install
`python-duckdb` but not `qiita-common` (a path dep of the two Python services only).
It reaches the deploy-staged extension through each step's `derived_inputs` bind and
mirrors `miint_connect_config()` inline; both splitters in that workflow import it
rather than carrying their own. A change to the connect config or the
LOAD-vs-INSTALL rule has to reach all three — the container one fails at LOAD on
the cluster, after the tool has already done its work.
"""

from __future__ import annotations

import gzip
import json
import os
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import duckdb

MIINT_MIRROR_URL = "https://ftp.microbio.me/pub/miint"


def linked_library_version(conn: duckdb.DuckDBPyConnection, library: str) -> str:
    """The version of `library` linked into the miint loaded on `conn`, as its
    `miint_versions()` row names it.

    Reads the result to the end, so it leaves no part-read result on `conn`
    (`qiita_common.duckdb_relation`). Raises unless there is exactly one row."""
    rows = conn.execute(
        "SELECT version FROM miint_versions() WHERE library = ?", [library]
    ).fetchall()
    if len(rows) != 1:
        raise RuntimeError(
            f"the loaded miint reports {len(rows)} {library} row(s) in miint_versions(), expected 1"
        )
    return rows[0][0]


def miint_repo() -> str:
    """The miint extension repo. Defaults to the team mirror so every Qiita
    component installs the SAME, current build — no community-vs-mirror
    patchwork where hosts drift to different builds. `MIINT_EXTENSION_REPO`
    overrides for a local/dev extension build.

    Public because the deploy-time staging gate
    (`qiita_compute_orchestrator.miint_staging`) builds the mirror URL it HEADs
    from this same value `miint_install_sql()` installs from."""
    return os.environ.get("MIINT_EXTENSION_REPO") or MIINT_MIRROR_URL


# The env var naming the deploy-staged extension directory. Public because the
# orchestrator reads it directly too (its staging gate and the resolved-dir
# report), so the literal is spelled once across both packages rather than in
# each of the five places that reach for it.
MIINT_EXTENSION_DIRECTORY_VAR = "MIINT_EXTENSION_DIRECTORY"

# miint reads ENA's Portal from this base instead of ENA's when it is set: a local
# stand-in, in tests and the e2e harness.
MIINT_ENA_PORTAL_URL_BASE_VAR = "MIINT_ENA_PORTAL_URL_BASE"


def miint_connect_config() -> dict[str, str]:
    """DuckDB `connect()` config for loading miint. miint always installs from
    a mirror (the team's signing chain, not DuckDB's), so unsigned extensions
    are always allowed; the extension directory is isolated when configured."""
    config: dict[str, str] = {"allow_unsigned_extensions": "true"}
    ext_dir = os.environ.get(MIINT_EXTENSION_DIRECTORY_VAR)
    if ext_dir:
        config["extension_directory"] = ext_dir
    return config


def miint_install_sql(*, force: bool = False) -> str:
    """The INSTALL statement for miint, from the mirror (`MIINT_EXTENSION_REPO`
    override, else `MIINT_MIRROR_URL`).

    Plain `INSTALL` by default — it is a no-op when the build is already present
    in the active `extension_directory`, so it never re-downloads on a warm
    cache. This is the form the client-side `qiita reference load` CLI uses (fill
    the local cache once, then reuse it).

    `force=True` is for **deploy-time staging only** (`stage_miint_extension`):
    it re-installs even when present, so a deploy refreshes the shared
    `extension_directory` to the mirror's current build. Cluster runtime never
    INSTALLs at all — it `LOAD`s from that pre-staged directory (`miint_load_sql`).

    Installs `httpfs` alongside, because `miint_load_sql` LOADs it: miint reaches
    the network through DuckDB's filesystem layer, so httpfs is part of a working
    miint, not a per-caller extra. Plain `INSTALL` even under `force` — httpfs is
    DuckDB's own signed extension, not the team mirror, so there is no mirror bump
    to chase and FORCE would only re-download it.
    """
    verb = "FORCE INSTALL" if force else "INSTALL"
    return f"{verb} miint FROM '{miint_repo()}'; INSTALL httpfs;"


def miint_load_sql() -> str:
    """The LOAD statements for miint. Cluster runtime paths (CO service, native
    jobs, the compute-readiness probe) only LOAD: the extensions are pre-staged
    into `MIINT_EXTENSION_DIRECTORY` at deploy, so no node downloads them, depends
    on mirror reachability, or needs a writable `$HOME`.

    Includes `httpfs`: miint opens remote URLs through DuckDB's own filesystem
    layer, which dispatches `https://` to httpfs, so anything reaching the network
    (`read_ena*`, `read_ena_sequences`) needs it loaded. Kept here rather than in
    each caller so no path can forget it — httpfs is regrettably not transiently
    loaded by miint itself."""
    return "LOAD miint; LOAD httpfs;"


# miint is a CORE, non-optional dependency (see CLAUDE.md "miint is a core
# dependency"). Every native SLURM job needs BOTH of these to function:
#   * MIINT_EXTENSION_DIRECTORY — the deploy-staged extension the job LOADs;
#   * MIINT_GPL_BOUNDARY_PATH   — the GPL-boundary host binary (bowtie2, FastTree
#                                 and Prodigal run inside it; miint streams
#                                 sequences to it as Arrow over shm).
# The compute node receives ONLY what we explicitly forward (the slurmrestd
# `environment` is an allowlist, not an inherited copy — see SlurmBackend and
# payload.build_job_submit_payload), so an unforwarded var is simply absent at
# job runtime.
MIINT_REQUIRED_JOB_VARS = (MIINT_EXTENSION_DIRECTORY_VAR, "MIINT_GPL_BOUNDARY_PATH")


def require_staged_extension_directory(*, service: str) -> str:
    """Raise unless `MIINT_EXTENSION_DIRECTORY` is set and is a readable
    directory; return it for callers that want the value.

    Used by LOAD-only paths that have NO usable `$HOME` to fall back on — today
    that is the control plane's `connect_with_miint_staged()` (the `qiita-api`
    service account's home is `/dev/null`). It is deliberately NOT called by the
    orchestrator's `open_miint_conn()`: a slurm CO already requires the var at
    boot, its native jobs get a writable per-ticket HOME, and a local-backend dev
    run legitimately has neither. Adding callers is a judgement about whether
    that caller can EVER run without the var, not a blanket rule.

    `service` names the caller in the message ("control-plane service",
    "compute orchestrator") so an operator learns which env file to edit.

    Why this exists as a guard rather than letting DuckDB fail: with the
    variable unset DuckDB resolves extensions under `$HOME/.duckdb/extensions`,
    and the service accounts' home is `/dev/null`, so the raw failure is
    `IO Error: Can't find the home directory at '/dev/null'` — which names
    neither the variable nor the service. LOAD-only paths cannot fall back to
    INSTALL (that is what needs the writable `$HOME` in the first place), so an
    unset directory is always a misconfiguration, never a soft default.

    Scoped to LOAD-only callers on purpose: the client `qiita reference load`
    CLI legitimately runs with this unset and INSTALLs into its own cache, so it
    uses `miint_connect_config()` directly — same carve-out `miint_job_env()`
    documents."""
    ext_dir = os.environ.get(MIINT_EXTENSION_DIRECTORY_VAR)
    if not ext_dir:
        raise RuntimeError(
            f"{MIINT_EXTENSION_DIRECTORY_VAR} is not set for the {service}. "
            "Service-side miint is LOAD-only from the deploy-staged extension "
            "directory (the service account has no writable $HOME, so INSTALL "
            "cannot resolve one). Set it in that service's env file to the same "
            "path the other components use."
        )
    if not Path(ext_dir).is_dir():
        # is_dir() is also False when the path exists but this account cannot
        # traverse it — the likeliest failure on a fresh deploy, where the staged
        # dir is owned by another service account. Say so rather than insisting
        # it is not a directory.
        raise RuntimeError(
            f"{MIINT_EXTENSION_DIRECTORY_VAR}={ext_dir!r} (read by the {service}) "
            "is not a readable directory — it does not exist, is not a directory, "
            "or this account cannot traverse it. It must point at the "
            "deploy-staged miint extension directory, byte-identical across "
            "components, readable by this service account."
        )
    return ext_dir


# The oldest gpl-boundary the miint functions Qiita calls accept
# (https://the-miint.github.io/duckdb-miint/gene_prediction/). The test setups use
# it to replace a cached binary that is older; on the cluster, compute-readiness's
# `miint-gpl-boundary` probe calls `predict_genes`, which refuses one.
GPL_BOUNDARY_MIN_VERSION = (0, 5, 0)


def gpl_boundary_is_outdated(version_report: str) -> bool:
    """Whether the binary `install_gpl_boundary()` reports (its `version` field, the
    binary's `--version` JSON) is older than `GPL_BOUNDARY_MIN_VERSION`."""
    version = json.loads(version_report)["gpl_boundary"]
    return tuple(int(part) for part in version.split(".")) < GPL_BOUNDARY_MIN_VERSION


def miint_job_env() -> dict[str, str]:
    """The miint env vars a remote (SLURM) job MUST carry to LOAD the
    deploy-staged extension AND reach the GPL-boundary host. Both the
    orchestrator's SlurmBackend (real jobs) and the compute-readiness probe
    inject exactly this into the job's slurmrestd `environment` — single-sourced
    here so the two can't drift.

    miint is a CORE dependency, not optional: this RAISES if either
    `MIINT_EXTENSION_DIRECTORY` or `MIINT_GPL_BOUNDARY_PATH` is unset. A silent
    empty dict was the bug — it let a job submit that then died at `LOAD miint`
    or the first GPL-boundary call (the bowtie2-shard `gpl-boundary not
    installed` incident), and it hid a broken boundary through a green deploy.
    Fail loud instead. `MIINT_EXTENSION_REPO` is deliberately NOT propagated: the
    cluster path is LOAD-only, so the install repo is irrelevant on a node.

    This is the CLUSTER/JOB path. The client-side `qiita reference load` CLI
    legitimately runs with these unset (it INSTALLs into its own cache) and uses
    `miint_connect_config()`, which stays optional — this requirement is scoped
    to job submission on purpose."""
    missing = [v for v in MIINT_REQUIRED_JOB_VARS if not os.environ.get(v)]
    if missing:
        raise RuntimeError(
            "miint is a core dependency; these required env var(s) are unset and "
            "must be set in compute-orchestrator.env for any SLURM job: "
            f"{', '.join(missing)}. See CLAUDE.md 'miint is a core dependency'."
        )
    return {v: os.environ[v] for v in MIINT_REQUIRED_JOB_VARS}


def is_empty_sequence_file(path: Path) -> bool:
    """True iff `path` decompresses to zero bytes — i.e., it holds no
    FASTQ/FASTA content. Callers pre-check with this before handing the path to
    miint's `read_fastx`, which throws `std::runtime_error("Empty file: " +
    path)` on zero-record inputs (see duckdb-miint/src/SequenceReader.cpp).
    Pre-checking routes empty inputs through an explicit code path instead of
    catching the exception and matching its wording. An upstream fix that let
    miint return a 0-row relation here would make this pre-check unnecessary.

    Why a decompressed-stream peek and not `os.path.getsize == 0`: the realistic
    empty case is a `.fastq.gz` from a sequencing run that produced no reads —
    still ~20 bytes of gzip framing on disk, but `gzip.open(...).read(1)`
    returns `b""`.

    Files with bytes but no parseable records (stray whitespace, comment lines)
    report False here and surface as a duckdb.Error from `read_fastx`
    downstream. That's a real data error and should fail loudly, not be
    silently treated as empty."""
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rb") as f:
        return f.read(1) == b""


def setup_miint_test_env(component: str) -> None:
    """Test-harness helper: point miint installs at the team mirror and a
    private extension directory, via `setdefault` (a no-op when the env is
    already set). Call at conftest top. `component` names the private dir
    (`qiita-<component>-duckdb-ext` under the system temp), kept distinct per
    component so a mirror build in one suite doesn't collide with another's
    cached extension.

    Under xdist the worker id joins the name (`qiita-<component>-gw0-duckdb-ext`),
    so no two processes share a directory. A worker is a separate process and each
    one installs: a cold INSTALL downloads its own copy into a `tmp-<uuid>` file
    and renames that over the final `miint.duckdb_extension` and its `.info`, so
    one directory across N workers is N concurrent writers to those two paths. The
    split costs no extra downloads on a cold cache — the download already happens
    once per worker, the rename target is all that changes — and each directory
    caches for later runs the same way. It also puts the owning worker in the path,
    so a file-level DuckDB error naming that directory says which process owns it.

    A worker inherits its environment from the xdist controller, which ran this
    same helper first and so already exported the plain per-component directory —
    `setdefault` alone leaves every worker pointing back at that one shared path.
    So a worker also REPLACES that value, and only that value: a directory pinned
    from outside is a different string and survives untouched, which is the
    `setdefault` contract this keeps.

    The conftest fixtures INSTALL (not FORCE INSTALL) into that dir, so it caches
    across runs and NEVER refreshes. After the mirror rebuilds — e.g. a new miint
    function lands — a warm cache still holds the old build, and the symptom is a
    bare `Catalog Error: ... does not exist` from the new function, which points at
    the code rather than at the cache. Clear it — the glob matches the per-worker
    directories too:

        rm -rf "$TMPDIR"/qiita-*-duckdb-ext        # NOT /tmp on macOS

    CI is unaffected (it always starts cold), and the deploy is covered by
    compute-readiness's miint probes."""
    os.environ.setdefault("MIINT_EXTENSION_REPO", MIINT_MIRROR_URL)
    # xdist sets this in each worker's environment before the worker imports
    # conftest; it is unset in the controller and in a plain single-process run.
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    shared_dir = os.path.join(tempfile.gettempdir(), f"qiita-{component}-duckdb-ext")
    if worker:
        ext_dir = os.path.join(tempfile.gettempdir(), f"qiita-{component}-{worker}-duckdb-ext")
        if os.environ.get(MIINT_EXTENSION_DIRECTORY_VAR) == shared_dir:
            del os.environ[MIINT_EXTENSION_DIRECTORY_VAR]
    else:
        ext_dir = shared_dir
    os.environ.setdefault(MIINT_EXTENSION_DIRECTORY_VAR, ext_dir)
    os.makedirs(os.environ[MIINT_EXTENSION_DIRECTORY_VAR], exist_ok=True)
