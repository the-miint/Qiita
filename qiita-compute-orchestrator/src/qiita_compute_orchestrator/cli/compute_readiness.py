"""qiita compute-readiness — operator-facing diagnostic.

Exercises the path qiita-job needs end-to-end and reports per-check
status so operators can diagnose cluster-side misconfig without
submitting a real workflow and reading SLURM job logs. The classes of
problem this surfaces: native-step launcher's Python not visible from
a compute node, shared filesystem mount missing on the cluster, HOME
unset breaking job-side scratch writes, /etc/qiita/*.token unreadable
from a compute node, JWT whose `sun` no longer matches
`SLURMRESTD_USER_NAME`, control plane unreachable through nginx with
the configured CO→CP token.

Two phases:

1. **Local checks** (always run on the orchestrator host):
   - JWT readable, well-shaped, `sun` matches `SLURMRESTD_USER_NAME`,
     not expired (`exp` claim in the future).
   - SLURM_NATIVE_PYTHON path exists and is executable from the
     orchestrator host. Visibility from a compute node is verified
     by the probe phase.
   - QIITA_CP_URL/healthz reachable with the CO→CP token. Catches
     misconfigured URL, dead nginx, wrong token before any SLURM job
     burns walltime.

2. **SLURM probe** (skippable with --no-slurm-probe):
   Submit a 1-cpu, 1-min bash job through the configured slurmrestd
   that emits structured `key=value` lines to stdout covering:
     - hostname / running user (so the operator sees who the job
       actually ran as — surfaces a JWT sun-vs-actual-user mismatch
       that doesn't show up in the local JWT check)
     - SLURM_NATIVE_PYTHON exists on the compute node + can import
       `qiita_compute_orchestrator.jobs` (the launcher's entry point)
     - PATH_SCRATCH/ticket visible + writable
     - QIITA_CP_URL reachable *from the compute node* with the
       CO→CP token (catches network partitions between cluster and
       deploy host that don't show up in the local CP check)
   Polls until terminal (default 5 min cap), reads the probe job's
   stdout, parses, reports.

Output is human-readable by default (✓ pass / ✗ fail / · skip) with
an aggregate exit code (0 if all-pass, 1 if any fail). `--json`
switches to machine-readable JSON for scripted consumption.

Invoked by `qiita-admin compute-readiness` on the control plane side
via subprocess into the orchestrator's venv — see
`qiita_control_plane.cli.admin.compute_readiness._handle_compute_readiness`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import secrets
import shlex
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import httpx
from qiita_common.duckdb_miint import miint_job_env
from qiita_common.workspace import WORK_TICKET_SUBDIR

from ..config import (
    CORRECT_COMPUTE_READINESS_INVOCATION,
    ORCHESTRATOR_ENV_PATH,
    Settings,
    node_local_job_env,
)
from ..egress_reachability_check import HOSTS_BY_ROW
from ..native_import_check import MAX_DETAIL
from ..node_cache import PROBE_OK, PROBE_SKIP
from ..slurm.client import (
    SlurmrestdClient,
    SlurmrestdError,
    TerminalSlurmState,
    decode_jwt_payload,
)
from ..slurm.payload import number_envelope

# Probe job constants. Conservative: the probe is purely diagnostic,
# no need to fight for big allocations.
_PROBE_JOB_NAME = "qiita-compute-readiness-probe"
_PROBE_CPU = 1
_PROBE_MEM_MB = 256
_PROBE_TIME_LIMIT_MINUTES = 5
# The poll interval is intentionally tight (tighter than a background
# poll loop would use). Compute-readiness is an interactive operator
# command (someone is
# watching the terminal); faster feedback beats slurmrestd-load
# concerns, especially because the probe job's wall-time is capped at
# 5 minutes so there are ~60 polls maximum.
_DEFAULT_POLL_INTERVAL_SECONDS = 5
_DEFAULT_PROBE_TIMEOUT_SECONDS = 5 * 60

# The probe script's structured-output marker. Lines on stdout that
# start with this prefix are parsed back into CheckResults by the
# parent; everything else is echoed as context. Same idea as
# `slurm/launcher_failure.py` uses for the launcher-failure line.
_PROBE_LINE_PREFIX = "compute-readiness:"


@dataclass(frozen=True)
class CheckResult:
    """One row in the report. `status` is "pass" | "fail" | "skip"; the
    aggregate exit code is 1 iff any row is "fail" (skip is non-fatal —
    a skipped CP check on a host with no CP_URL is informational, not
    broken)."""

    name: str
    status: str
    detail: str

    def render(self) -> str:
        glyph = {"pass": "✓", "fail": "✗", "skip": "·"}[self.status]
        return f"  {glyph} {self.name}: {self.detail}"


# ---------------------------------------------------------------------------
# Local checks
# ---------------------------------------------------------------------------


def check_jwt(jwt_path: Path, expected_user: str) -> list[CheckResult]:
    """Read SLURM JWT, decode, validate `sun` matches the configured
    user and `exp` is in the future. Each subclaim is its own check
    row so the operator sees which specific claim is wrong rather
    than a single opaque "JWT bad"."""
    results: list[CheckResult] = []
    try:
        token = jwt_path.read_text().strip()
    except OSError as exc:
        results.append(CheckResult("jwt-readable", "fail", f"{jwt_path}: {exc}"))
        return results
    if not token:
        results.append(CheckResult("jwt-readable", "fail", f"{jwt_path} is empty"))
        return results
    results.append(CheckResult("jwt-readable", "pass", str(jwt_path)))

    try:
        payload = decode_jwt_payload(token, jwt_path)
    except SlurmrestdError as exc:
        results.append(CheckResult("jwt-shape", "fail", str(exc)))
        return results
    results.append(
        CheckResult("jwt-shape", "pass", "header.payload.signature, payload JSON-decoded")
    )

    sun = payload.get("sun")
    if sun == expected_user:
        results.append(CheckResult("jwt-sun-match", "pass", f"sun={sun!r}"))
    else:
        results.append(
            CheckResult(
                "jwt-sun-match",
                "fail",
                f"sun={sun!r} != SLURMRESTD_USER_NAME={expected_user!r}"
                " (was this JWT minted by the wrong user, or has the refresh"
                " timer paged a stale token into the orchestrator?)",
            )
        )

    exp = payload.get("exp")
    if not isinstance(exp, (int, float)):
        results.append(CheckResult("jwt-exp", "fail", f"`exp` missing or non-numeric: {exp!r}"))
    else:
        now = time.time()
        if exp < now:
            results.append(
                CheckResult("jwt-exp", "fail", f"expired {int(now - exp)}s ago (exp={int(exp)})")
            )
        else:
            results.append(CheckResult("jwt-exp", "pass", f"valid for {int(exp - now)}s"))
    return results


def check_native_python_on_host(native_python: str) -> CheckResult:
    """The SLURM_NATIVE_PYTHON path must exist on the orchestrator host
    (it's on a shared filesystem in production, so host-side absence is
    diagnostic for "this won't work on compute nodes either"). The
    probe phase verifies compute-node visibility separately."""
    if native_python == "python":
        return CheckResult(
            "native-python-on-host",
            "skip",
            "SLURM_NATIVE_PYTHON=python (assumes compute-node PATH; visibility is probe-only)",
        )
    p = Path(native_python)
    if not p.exists():
        return CheckResult(
            "native-python-on-host",
            "fail",
            f"{native_python} does not exist on the orchestrator host",
        )
    if not os.access(p, os.X_OK):
        return CheckResult("native-python-on-host", "fail", f"{native_python} is not executable")
    return CheckResult("native-python-on-host", "pass", native_python)


async def check_cp_healthz(cp_url: str, co_to_cp_token: str) -> CheckResult:
    """GET {cp_url}/healthz with the CO→CP bearer. Catches a wrong
    URL, a misnamed env, an expired PAT, or a CP that's down before
    we burn a SLURM submission on it."""
    if not cp_url:
        return CheckResult("cp-healthz", "skip", "QIITA_CP_URL not set")
    if not co_to_cp_token:
        return CheckResult("cp-healthz", "skip", "CO_TO_CP_TOKEN not resolvable on the host")
    url = f"{cp_url.rstrip('/')}/healthz"
    headers = {"Authorization": f"Bearer {co_to_cp_token}"}
    try:
        async with httpx.AsyncClient(timeout=10) as http:
            resp = await http.get(url, headers=headers)
    except httpx.HTTPError as exc:
        return CheckResult("cp-healthz", "fail", f"{url}: {type(exc).__name__}: {exc}")
    if resp.status_code == 200:
        return CheckResult("cp-healthz", "pass", f"GET {url} → 200")
    return CheckResult("cp-healthz", "fail", f"GET {url} → {resp.status_code}")


# ---------------------------------------------------------------------------
# SLURM probe
# ---------------------------------------------------------------------------


def _miint_probe(var: str, row: str, check: str) -> str:
    """Bash for a probe row that loads the staged miint into `conn` and runs `check`:
    Python lines indented four spaces, inside the `try`, that report a failure by
    printing it and exiting 1. An exception fails the row with its message."""
    return f"""{var}="$(mktemp)"
cat > "${var}" <<'PYEOF'
import sys
try:
    import duckdb
    from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql
    conn = duckdb.connect(":memory:", config=miint_connect_config())
    conn.execute(miint_load_sql())
{check}
except Exception as exc:
    msg = (type(exc).__name__ + ": " + str(exc)).replace(chr(10), " ").replace(chr(13), " ")
    print(msg[:{MAX_DETAIL}])
    sys.exit(1)
PYEOF
if MIINT_ERR="$("$PYTHON" -P "${var}" 2>/dev/null)"; then
    echo "{_PROBE_LINE_PREFIX} {row}=ok"
else
    echo "{_PROBE_LINE_PREFIX} {row}=fail err=$MIINT_ERR"
fi
rm -f "${var}"
"""


def _registration_probe(var: str, row: str, functions: list[str]) -> str:
    """Bash for a probe row that passes when every name in `functions` is registered
    in the staged miint's `duckdb_functions()`, and otherwise reports the missing
    ones. Existence only: for functions that cannot be invoked cheaply at deploy."""
    names = ", ".join(f"'{f}'" for f in functions)
    return _miint_probe(
        var,
        row,
        f"""    want = [{names}]
    rows = conn.execute(
        "SELECT DISTINCT function_name FROM duckdb_functions() "
        "WHERE function_name IN ({names})"
    ).fetchall()
    have = [r[0] for r in rows]
    missing = [f for f in want if f not in have]
    if missing:
        print("missing miint functions: " + ", ".join(missing))
        sys.exit(1)""",
    )


def _parameter_probe(var: str, row: str, function: str, parameters: list[str]) -> str:
    """Bash for a probe row that passes when the staged miint's `function` takes every
    named parameter in `parameters`, as its `duckdb_functions()` row lists them, and
    otherwise reports the missing ones. For a capability that came in as a new
    parameter of a function that was already registered."""
    names = ", ".join(f"'{p}'" for p in parameters)
    return _miint_probe(
        var,
        row,
        f"""    want = [{names}]
    rows = conn.execute(
        "SELECT parameters FROM duckdb_functions() WHERE function_name = '{function}'"
    ).fetchall()
    if not rows:
        print("missing miint function: {function}")
        sys.exit(1)
    have = {{p for r in rows for p in r[0]}}
    missing = [p for p in want if p not in have]
    if missing:
        print("missing {function} parameters: " + ", ".join(missing))
        sys.exit(1)""",
    )


def build_probe_script(*, path_scratch: str) -> str:
    """Bash script the probe SLURM job runs on a compute node. Every
    informational line is prefixed with `compute-readiness:` so the
    parent CLI can pick it out of arbitrary stdout/stderr noise; the
    suffix is `key=value` so parsing stays one-line-per-check.

    Script always exits 0 so we can distinguish "probe ran and
    reported failures" from "probe didn't run at all" (SLURM-side
    timeout or transport failure → no probe lines arrive).
    """
    # `${VAR:-default}` shape handles env vars the orchestrator may or
    # may not have set. Defaults match the Settings field defaults.
    # `set -u` is intentionally off so a missing env var isn't a hard
    # script error — we want the report line, not a non-zero exit.
    sf_default = shlex.quote(path_scratch)
    # The probe reads `QIITA_NATIVE_PYTHON` (not `SLURM_NATIVE_PYTHON`)
    # to dodge the `SLURM_*` namespace — slurmd/slurmctld populate
    # many `SLURM_*` vars on the compute node and on some sites reset
    # user-set vars in that namespace, which would silently defeat
    # the override. The orchestrator-host env var the operator sets
    # in /etc/qiita/compute-orchestrator.env stays
    # `SLURM_NATIVE_PYTHON`; only the probe job's per-job env uses
    # the renamed key.
    hostfilter_probe = _registration_probe(
        "MIINT_HOSTFILTER_PROBE",
        "miint-host-filter-fns",
        ["save_minimap2_index", "align_minimap2"],
    )
    amplicon_probe = _registration_probe(
        "MIINT_AMPLICON_PROBE",
        "miint-amplicon-fns",
        [
            "align_sortmerna_rrna",
            "detect_chimera_uchime_denovo",
            "align_mafft",
            "deblur",
            "sequence_dna_as_regexp",
        ],
    )
    sra_probe = _registration_probe(
        "MIINT_SRA_PROBE", "miint-sra-reader-fn", ["read_ncbi_sra_sequences"]
    )
    ena_md5_probe = _registration_probe(
        "MIINT_ENA_MD5_PROBE", "miint-ena-md5-skip-warning", ["insdc_accession_kind"]
    )
    egress_probes = "".join(
        f"""if run_module_probe qiita_compute_orchestrator.egress_reachability_check {row}; then
    echo "{_PROBE_LINE_PREFIX} {row}=ok"
else
    echo "{_PROBE_LINE_PREFIX} {row}=fail err=$MODULE_PROBE_ERR"
fi

"""
        for row in HOSTS_BY_ROW
    )
    sylph_probe = _registration_probe(
        "MIINT_SYLPH_PROBE", "miint-sylph-build-fn", ["sylph_index_create"]
    )
    sylph_profile_probe = _registration_probe(
        "MIINT_SYLPH_PROFILE_PROBE", "miint-sylph-profile-fn", ["sylph_profile"]
    )
    interleaved_probe = _parameter_probe(
        "MIINT_READ_FASTX_INTERLEAVED_PROBE",
        "miint-read-fastx-interleaved",
        "read_fastx",
        ["interleaved_shuffled"],
    )
    return f"""#!/bin/bash
# Stay forgiving: a missing env var should produce a `*=fail` line,
# not abort the probe and lose all subsequent diagnostics.
set +u
echo "{_PROBE_LINE_PREFIX} hostname=$(hostname)"
echo "{_PROBE_LINE_PREFIX} uid=$(id -u)"
echo "{_PROBE_LINE_PREFIX} user=$(id -un)"

PYTHON="${{QIITA_NATIVE_PYTHON:-python}}"
if [ -x "$PYTHON" ]; then
    echo "{_PROBE_LINE_PREFIX} native-python-on-compute=ok path=$PYTHON"
else
    echo "{_PROBE_LINE_PREFIX} native-python-on-compute=fail path=$PYTHON"
fi

# Run one check module under $PYTHON; on failure leave its one-line diagnosis in
# MODULE_PROBE_ERR for the caller's `err=` field. Every module-form probe below
# goes through this, so none of them can drift into its own idea of what reaches
# the operator.
#
# -P keeps the cwd off sys.path so a probe launched from inside a source tree
# cannot shadow the installed package it is there to check.
#
# 2>&1, because a failure BEFORE the module's own try block writes to stderr and
# leaves stdout empty: `No module named ...` on a venv that predates the module is
# the case the deploy checklist says to expect first. That captured line is the
# operator's whole diagnosis — a bare `=fail` leaves nothing to act on, and
# _parse_probe_log keeps only prefixed lines. The collapse runs after the capture
# rather than in a pipeline, because a pipeline's status is the LAST command's —
# `if VAR="$(python ... | tr ...)"` reads tr's 0 and reports ok on every failure.
#
# Each row name appears literally in the generated script: the script-vs-parser
# parity test reads `<key>=<value>` out of its text.
#
# MODULE_PROBE_RC keeps the module's exit code for a probe whose codes mean more than
# ok/fail (node-cache), and MODULE_PROBE_ERR keeps its output on success too.
run_module_probe() {{
    MODULE_PROBE_ERR="$("$PYTHON" -P -m "$@" 2>&1)"
    MODULE_PROBE_RC=$?
    MODULE_PROBE_ERR="$(printf '%s' "$MODULE_PROBE_ERR" | tr -s '[:space:]' ' ')"
    [ "$MODULE_PROBE_RC" -eq 0 ]
}}

# The SAME check redeploy.sh runs on the head node after `uv sync`, invoked as a
# module so neither side can drift into its own idea of "imports cleanly" — see
# qiita_compute_orchestrator.native_import_check for what it covers and why it is
# anchored on the job modules rather than on qiita_common.
if run_module_probe qiita_compute_orchestrator.native_import_check; then
    echo "{_PROBE_LINE_PREFIX} native-import=ok"
else
    echo "{_PROBE_LINE_PREFIX} native-import=fail err=$MODULE_PROBE_ERR"
fi

# miint must LOAD on the compute node from the deploy-staged
# MIINT_EXTENSION_DIRECTORY (no per-job install/download), and the core ingest
# call the jobs issue (read_fastx) must run. A forgotten/failed deploy stage, a
# wrong DuckDB version in the staged dir, or an otherwise-broken build fails the
# real job — catch it here, at deploy, not at the first reference-load job.
# LOAD-only mirrors exactly what the native jobs do (see open_miint_conn), and
# exercises read_fastx in the shape stage_local_fasta / reference_load use; the
# goal is "this node LOADs a current, usable staged miint". chr(10) builds the
# FASTA's newlines because writing a backslash-n escape in this comment would
# itself be expanded by THIS f-string into a real newline in the generated
# script (which previously split this comment and left an unmatched backtick,
# aborting bash at parse time), so chr(10) sidesteps it. A bash -n regression
# test now guards the whole script.
MIINT_PROBE="$(mktemp)"
cat > "$MIINT_PROBE" <<'PYEOF'
import sys
try:
    import os, tempfile, duckdb
    from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql
    fa = os.path.join(tempfile.gettempdir(), "qiita-readiness-probe.fasta")
    with open(fa, "w") as fh:
        fh.write(">r" + chr(10) + "ACGT" + chr(10))
    conn = duckdb.connect(":memory:", config=miint_connect_config())
    conn.execute(miint_load_sql())
    conn.execute("SELECT read_id FROM read_fastx(?, max_batch_bytes:='64MB')", [fa]).fetchall()
except Exception as exc:
    # Collapse to one line (the parent parses one check per line) and cap length;
    # the message is what turns an opaque `=fail` into the actual reason —
    # ImportError, a DuckDB catalog/IO error, an unreachable mirror, etc.
    # chr(10)/chr(13) (not a backslash escape) keeps this clear of the enclosing
    # f-string's newline expansion.
    msg = (type(exc).__name__ + ": " + str(exc)).replace(chr(10), " ").replace(chr(13), " ")
    print(msg[:{MAX_DETAIL}])
    sys.exit(1)
PYEOF
# Capture the probe's stdout (the one-line error above on failure); drop stderr
# noise. The previous `>/dev/null 2>&1` discarded the reason entirely, which is
# why a broken deploy reported a bare `=fail` with nothing to act on.
if MIINT_ERR="$("$PYTHON" -P "$MIINT_PROBE" 2>/dev/null)"; then
    echo "{_PROBE_LINE_PREFIX} miint-read-fastx=ok"
else
    echo "{_PROBE_LINE_PREFIX} miint-read-fastx=fail err=$MIINT_ERR"
fi
rm -f "$MIINT_PROBE"

# `sequence_split` is the native chunker stage_local_fasta / reference_load rely
# on (it replaced the O(L^2) list_transform/substring SQL macro; DuckDB #23229).
# It is NEWER than read_fastx, so a staged build that
# predates it passes the read_fastx probe above but FAILS here — exactly the
# stale-stage case this probe exists to catch at deploy, not at the first
# reference-load job. Separate load so this stands alone if the read probe's
# tempfile was already cleaned.
MIINT_SPLIT_PROBE="$(mktemp)"
cat > "$MIINT_SPLIT_PROBE" <<'PYEOF'
import sys
try:
    import duckdb
    from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql
    conn = duckdb.connect(":memory:", config=miint_connect_config())
    conn.execute(miint_load_sql())
    rows = conn.execute("SELECT UNNEST(sequence_split('ACGTACGT', 4))").fetchall()
    if len(rows) != 2:
        raise RuntimeError("sequence_split contract drift: " + str(rows))
except Exception as exc:
    msg = (type(exc).__name__ + ": " + str(exc)).replace(chr(10), " ").replace(chr(13), " ")
    print(msg[:{MAX_DETAIL}])
    sys.exit(1)
PYEOF
if MIINT_ERR="$("$PYTHON" -P "$MIINT_SPLIT_PROBE" 2>/dev/null)"; then
    echo "{_PROBE_LINE_PREFIX} miint-sequence-split=ok"
else
    echo "{_PROBE_LINE_PREFIX} miint-sequence-split=fail err=$MIINT_ERR"
fi
rm -f "$MIINT_SPLIT_PROBE"

# The host-filter functions `save_minimap2_index` (the build_minimap2_index step)
# and `align_minimap2` (the host_filter step) are registered in the staged build,
# so a build missing either fails here, at deploy, not at the first host-reference
# build. Existence only: invoking them needs a real index / alignment.
{hostfilter_probe}

# `infer_trim` (the read-mask lima chain's trim reconciler) is a table MACRO, not a
# scalar, so registration alone proves little — INVOKE it. It is cheap: two
# two-row relations. It is also the newest miint dependency, and the failure mode
# it guards is nasty: a stale extension_directory (a plain INSTALL never refreshes
# a warm cache) yields a build with every OTHER function present, so the lima_mask
# step fails at the first real submit with a bare catalog error. Check the whole
# contract here, at deploy: one row per ORIGINAL read, NULL/NULL for a read the
# tool omitted.
MIINT_INFERTRIM_PROBE="$(mktemp)"
cat > "$MIINT_INFERTRIM_PROBE" <<'PYEOF'
import sys
try:
    import duckdb
    from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql
    conn = duckdb.connect(":memory:", config=miint_connect_config())
    conn.execute(miint_load_sql())
    conn.execute(
        "CREATE TABLE orig AS SELECT 1::BIGINT AS sequence_index, 'AAACCCGGGTTT' AS sequence "
        "UNION ALL SELECT 2::BIGINT, 'TTTTGGGGCCCC'"
    )
    conn.execute("CREATE TABLE qcd AS SELECT 1::BIGINT AS sequence_index, 'CCCGGG' AS sequence")
    rows = conn.execute(
        "SELECT sequence_index, trimmed_5p, trimmed_3p FROM infer_trim(orig, qcd) "
        "ORDER BY sequence_index"
    ).fetchall()
    if rows != [(1, 3, 3), (2, None, None)]:
        raise RuntimeError("infer_trim contract drift: " + str(rows))
except Exception as exc:
    msg = (type(exc).__name__ + ": " + str(exc)).replace(chr(10), " ").replace(chr(13), " ")
    print(msg[:{MAX_DETAIL}])
    sys.exit(1)
PYEOF
if MIINT_ERR="$("$PYTHON" -P "$MIINT_INFERTRIM_PROBE" 2>/dev/null)"; then
    echo "{_PROBE_LINE_PREFIX} miint-infer-trim=ok"
else
    echo "{_PROBE_LINE_PREFIX} miint-infer-trim=fail err=$MIINT_ERR"
fi
rm -f "$MIINT_INFERTRIM_PROBE"

# GPL boundary. bowtie2, FastTree and Prodigal run in the gpl-boundary binary, a
# separate process miint starts, so checking that the functions are registered says
# nothing about whether the binary runs. The probe runs two of them:
# `save_bowtie2_index` builds a tiny index, and `predict_genes` predicts genes on a
# short sequence; it refuses a gpl-boundary older than it needs and names the
# version it found. The probe then runs `prodigal_proteins` on that output; the
# gene_call job writes CheckM's protein FASTA with it. The probe runs in the job
# env: native jobs get an ephemeral HOME, so the boundary is reachable only through
# MIINT_GPL_BOUNDARY_PATH as miint_job_env forwards it, and an unset or wrong path
# fails here, at deploy.
MIINT_BOUNDARY_PROBE="$(mktemp)"
cat > "$MIINT_BOUNDARY_PROBE" <<'PYEOF'
import sys
try:
    import os, tempfile, duckdb
    from qiita_common.duckdb_miint import miint_connect_config, miint_load_sql
    conn = duckdb.connect(":memory:", config=miint_connect_config())
    conn.execute(miint_load_sql())
    conn.execute(
        "CREATE TABLE bt2_subject AS SELECT 1::BIGINT AS read_id, "
        "'ACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGT' AS sequence1"
    )
    with tempfile.TemporaryDirectory() as d:
        out = os.path.join(d, "index")
        row = conn.execute(
            "SELECT success FROM save_bowtie2_index('bt2_subject', ?)", [out]
        ).fetchone()
        if row is None or not row[0]:
            raise RuntimeError("save_bowtie2_index did not report success")
    conn.execute(
        "CREATE TABLE pg_subject AS SELECT 'g' AS genome_id, 'c' AS read_id, "
        "0::BIGINT AS sequence_index, "
        "'ACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGT' AS sequence1"
    )
    conn.execute(
        "CREATE TABLE pg_genes AS SELECT * FROM predict_genes('pg_subject', "
        "genome_id := 'genome_id', meta_mode := true)"
    )
    rows = conn.execute("SELECT count(*) FROM pg_genes").fetchone()
    if rows is None or not rows[0]:
        raise RuntimeError("predict_genes returned no rows")
    conn.execute("SELECT count(*) FROM prodigal_proteins('pg_genes')").fetchall()
except Exception as exc:
    msg = (type(exc).__name__ + ": " + str(exc)).replace(chr(10), " ").replace(chr(13), " ")
    print(msg[:{MAX_DETAIL}])
    sys.exit(1)
PYEOF
if MIINT_ERR="$("$PYTHON" -P "$MIINT_BOUNDARY_PROBE" 2>/dev/null)"; then
    echo "{_PROBE_LINE_PREFIX} miint-gpl-boundary=ok"
else
    echo "{_PROBE_LINE_PREFIX} miint-gpl-boundary=fail err=$MIINT_ERR"
fi
rm -f "$MIINT_BOUNDARY_PROBE"

# The amplicon deblur pipeline (align_sortmerna_rrna → detect_chimera_uchime_denovo
# → align_mafft → deblur, plus the sequence_dna_as_regexp orient step) runs on
# miint functions that are all statically linked in-process (NOT behind the GPL
# boundary, unlike bowtie2/FastTree/Prodigal), so a registration check is the
# right level: assert every amplicon FUNCTION is REGISTERED in the staged
# build, so a stale build missing one fails at deploy, not at the first amplicon
# submit. Existence-only: invoking deblur needs real 16S input.
{amplicon_probe}

# `download-ena-study` reads each SRA run with `read_ncbi_sra_sequences`. A staged
# build without it raises a catalog error at the first run, which the import does
# not treat as SRA being unable to supply the run, so the step fails rather than
# falling back to ENA. Registration only: invoking it fetches a run from NCBI.
{sra_probe}

# `ingest_ena_reads` records an ENA run whose FASTQ miint read without an md5 check
# from a `miint_warnings()` row that duckdb-miint#536 added (what an older build records
# instead is on `IntegrityCheck`). A warning can't be checked by registration, so
# this checks `insdc_accession_kind`, which came in the same change.
{ena_md5_probe}

# `build-sylph-index` builds its database with `sylph_index_create`. Registration only:
# invoking it writes a database file.
{sylph_probe}

# `sylph-profile` profiles a prep_sample's reads with `sylph_profile`. Registration only:
# invoking it needs a database.
{sylph_profile_probe}

# fastq-to-parquet's `interleaved` reads one file holding both mates with
# `read_fastx(interleaved_shuffled := true)`, which duckdb-miint#602 added. On a staged
# build without that parameter, such a ticket fails at its `fastq` step.
{interleaved_probe}

# The per-ticket workspace that SLURM jobs run in (qiita_common.workspace).
SF="${{PATH_SCRATCH:-{sf_default}}}/{WORK_TICKET_SUBDIR}"
if [ -d "$SF" ]; then
    echo "{_PROBE_LINE_PREFIX} shared-fs-visible=ok path=$SF"
    PROBE_DIR="$SF/.compute-readiness.$$"
    if mkdir "$PROBE_DIR" 2>/dev/null && rmdir "$PROBE_DIR"; then
        echo "{_PROBE_LINE_PREFIX} shared-fs-writable=ok"
    else
        echo "{_PROBE_LINE_PREFIX} shared-fs-writable=fail"
    fi
else
    echo "{_PROBE_LINE_PREFIX} shared-fs-visible=fail path=$SF"
fi

CP_URL="${{QIITA_CP_URL:-}}"
TOK="${{CO_TO_CP_TOKEN:-}}"
if [ -n "$CP_URL" ] && [ -n "$TOK" ]; then
    if curl -fsS -m 10 -H "Authorization: Bearer $TOK" "$CP_URL/healthz" >/dev/null 2>&1; then
        echo "{_PROBE_LINE_PREFIX} cp-from-compute=ok cp_url=$CP_URL"
    else
        echo "{_PROBE_LINE_PREFIX} cp-from-compute=fail cp_url=$CP_URL"
    fi
else
    CPSET=$([ -n "$CP_URL" ] && echo ok || echo fail)
    TOKSET=$([ -n "$TOK" ] && echo ok || echo fail)
    echo "{_PROBE_LINE_PREFIX} cp-from-compute=skip cp_url_set=$CPSET token_set=$TOKSET"
fi

# The node cache root on this node; the exit code is the row's status
# (qiita_compute_orchestrator.node_cache.probe).
run_module_probe qiita_compute_orchestrator.node_cache
case "$MODULE_PROBE_RC" in
    {PROBE_OK}) echo "{_PROBE_LINE_PREFIX} node-cache=ok detail=$MODULE_PROBE_ERR" ;;
    {PROBE_SKIP}) echo "{_PROBE_LINE_PREFIX} node-cache=skip detail=$MODULE_PROBE_ERR" ;;
    *) echo "{_PROBE_LINE_PREFIX} node-cache=fail err=$MODULE_PROBE_ERR" ;;
esac

# Outbound HTTPS from this compute node, one row per host set: why the deploy checks
# it, why ENA and SRA are separate rows, and what a green row does and does not
# prove, are on `egress_reachability_check` itself.
{egress_probes}exit 0
"""


def build_probe_submit_payload(
    *,
    script: str,
    settings: Settings,
    log_path: Path,
) -> dict[str, Any]:
    """Minimal slurmrestd `POST /job/submit` body for the probe. Does
    NOT route through `build_job_submit_payload` because that helper
    encodes qiita-step contract (params.json, mounts, native vs
    container dispatch) the probe doesn't need."""
    assert settings.slurm is not None, "build_probe_submit_payload requires slurm settings"
    # `QIITA_NATIVE_PYTHON` (not `SLURM_NATIVE_PYTHON`) so the value
    # survives slurmd's `SLURM_*` namespace handling on the compute
    # node. See `build_probe_script` for the corresponding read.
    env: dict[str, str] = {
        "QIITA_NATIVE_PYTHON": settings.slurm.native_python,
        "PATH_SCRATCH": settings.path_scratch,
    }
    # miint is pre-staged into MIINT_EXTENSION_DIRECTORY at deploy; the probe
    # LOADs from there exactly like the native jobs do. `miint_job_env()` is the
    # single source for which miint vars a remote job needs — SlurmBackend feeds
    # its real jobs from the same helper, so probe and jobs can't drift.
    env.update(miint_job_env())
    env.update(node_local_job_env(settings.path_node_local))
    if settings.cp_url:
        env["QIITA_CP_URL"] = settings.cp_url
    if settings.co_to_cp_token:
        env["CO_TO_CP_TOKEN"] = settings.co_to_cp_token
    job: dict[str, Any] = {
        "name": _PROBE_JOB_NAME,
        "account": settings.slurm.account,
        "partition": settings.slurm.partition,
        # Stay out of the per-ticket workspace tree — this is a one-off
        # probe; /tmp is fine for cwd. The bash script doesn't write
        # there anyway.
        "current_working_directory": "/tmp",
        "environment": [f"{k}={v}" for k, v in sorted(env.items())],
        "memory_per_node": number_envelope(_PROBE_MEM_MB),
        "tasks": 1,
        "cpus_per_task": _PROBE_CPU,
        "time_limit": number_envelope(_PROBE_TIME_LIMIT_MINUTES),
        "standard_output": str(log_path),
        "standard_error": str(log_path),
    }
    if settings.slurm.qos:
        job["qos"] = settings.slurm.qos
    return {"script": script, "job": job}


# Derived from TerminalSlurmState so a new state added there is
# automatically picked up by the probe poll loop — otherwise the
# probe would hang until probe_timeout_seconds for any future
# terminal state we forget to mirror.
_TERMINAL_STATES = frozenset(s.value for s in TerminalSlurmState)


def _default_probe_log_dir(settings: Settings) -> Path:
    """Directory the probe job's stdout/stderr log defaults into when the caller
    doesn't inject one. PATH_SCRATCH/ticket lives on the shared filesystem (the
    same group-writable, deploy-provisioned dir the probe's own
    shared-fs-writable check targets), so the head node can read the log back and
    surface the compute-node native-import / miint-read-fastx results. The
    previous default — node-local /tmp — was written on the compute node and
    unreadable from the head node, so slurm-probe-log always failed to open it
    and those results never surfaced."""
    return Path(settings.path_scratch) / WORK_TICKET_SUBDIR


async def submit_probe_and_collect(
    settings: Settings,
    *,
    poll_interval_seconds: float = _DEFAULT_POLL_INTERVAL_SECONDS,
    probe_timeout_seconds: float = _DEFAULT_PROBE_TIMEOUT_SECONDS,
    log_dir: Path | None = None,
    log_path: Path | None = None,
) -> list[CheckResult]:
    """End-to-end probe: build script + payload, submit via the
    configured slurmrestd, poll until terminal or timeout, read the
    log file, parse `compute-readiness:` lines into CheckResults.

    `log_path` is injectable for tests (which pre-stage a log file at
    a known path). Production omits it and a path is computed from
    `log_dir` + pid + random suffix."""
    assert settings.slurm is not None, "compute-readiness probe requires COMPUTE_BACKEND=slurm"
    if log_path is None:
        log_dir = log_dir or _default_probe_log_dir(settings)
        # `pid + random suffix` rather than pid alone: pids reuse on
        # long-running hosts, and two concurrent operators / retries
        # would otherwise collide on the log path (and a stale log from
        # a previous run might be read by the next).
        log_path = log_dir / f"qiita-compute-readiness.{os.getpid()}.{secrets.token_hex(4)}.log"
    script = build_probe_script(path_scratch=settings.path_scratch)
    payload = build_probe_submit_payload(script=script, settings=settings, log_path=log_path)

    async with SlurmrestdClient(
        base_url=settings.slurm.base_url,
        jwt_path=settings.slurm.jwt_path,
        user_name=settings.slurm.user_name,
        api_version=settings.slurm.api_version,
    ) as client:
        try:
            job_id = await client.submit_job(payload)
        except Exception as exc:  # noqa: BLE001 — surface any transport / 5xx as one fail row
            return [CheckResult("slurm-submit", "fail", f"{type(exc).__name__}: {exc}")]

        results: list[CheckResult] = [
            CheckResult("slurm-submit", "pass", f"job_id={job_id}, polling for terminal state"),
        ]
        deadline = time.monotonic() + probe_timeout_seconds
        terminal_state: str | None = None
        while time.monotonic() < deadline:
            try:
                info = await client.get_job(job_id)
            except Exception as exc:  # noqa: BLE001
                results.append(CheckResult("slurm-poll", "fail", f"{type(exc).__name__}: {exc}"))
                return results
            if info.state in _TERMINAL_STATES:
                terminal_state = info.state
                break
            await asyncio.sleep(poll_interval_seconds)
        if terminal_state is None:
            results.append(
                CheckResult(
                    "slurm-probe-timeout",
                    "fail",
                    (
                        f"job_id={job_id} did not reach terminal state within"
                        f" {probe_timeout_seconds:.0f}s"
                    ),
                )
            )
            return results
        if terminal_state == "COMPLETED":
            results.append(CheckResult("slurm-probe-completed", "pass", f"state={terminal_state}"))
        else:
            results.append(
                CheckResult(
                    "slurm-probe-completed",
                    "fail",
                    f"state={terminal_state} (probe script exit was non-zero or SLURM killed it)",
                )
            )

    try:
        log_text = log_path.read_text()
    except OSError as exc:
        results.append(
            CheckResult(
                "slurm-probe-log",
                "fail",
                f"could not read probe log at {log_path}: {exc} (job may have run on a"
                " compute node without shared-FS visibility to this path)",
            )
        )
        return results
    results.extend(_parse_probe_log(log_text))
    # Best-effort cleanup of the shared-FS probe log; a leftover is harmless
    # (uniquely named per pid+suffix) and won't be re-read by a later run.
    try:
        log_path.unlink()
    except OSError:
        pass
    return results


def _parse_probe_log(log_text: str) -> list[CheckResult]:
    """Pick `compute-readiness: <key>=<value> [...]` lines out of the
    probe job's stdout and turn each into a CheckResult.

    The probe script's contract: exactly one key=value pair per line
    determines the check's name + status; any trailing key=value pairs
    on the same line become the detail string.

    Status mapping:
      - native-python-on-compute=ok        → pass
      - native-python-on-compute=missing   → fail
      - native-import=ok                   → pass
      - native-import=fail                 → fail
      - shared-fs-visible=yes/no           → pass / fail
      - shared-fs-writable=yes/no          → pass / fail
      - cp-from-compute=ok/fail/skip       → pass / fail / skip
      - node-cache=ok/fail/skip            → pass / fail / skip
      - hostname / uid / user              → informational (pass with detail)
    """
    results: list[CheckResult] = []
    for raw_line in log_text.splitlines():
        line = raw_line.strip()
        if not line.startswith(_PROBE_LINE_PREFIX):
            continue
        payload = line[len(_PROBE_LINE_PREFIX) :].strip()
        if not payload:
            continue
        # Split into the primary key=value and the rest.
        primary, _, extra = payload.partition(" ")
        if "=" not in primary:
            continue
        key, _, value = primary.partition("=")
        detail = value
        if extra:
            detail = f"{value} ({extra})"
        status = _classify_probe_pair(key, value)
        results.append(CheckResult(name=f"probe/{key}", status=status, detail=detail))
    return results


# Probe-script value alphabet. The bash script in `build_probe_script`
# emits exactly these literals. Kept as module constants so the
# parity test `test_probe_script_emits_only_known_values` enforces
# that the two sides stay in sync — adding a new state on one side
# without the other is the contract-drift the strict default-to-fail
# rule below is designed to surface.
_PROBE_PASS_VALUES = {"ok"}
_PROBE_FAIL_VALUES = {"fail"}
_PROBE_SKIP_VALUES = {"skip"}
# `hostname`, `uid`, `user` are informational — never a fail condition;
# the operator reads the actual value to confirm the job ran as the
# expected SLURM user.
_INFORMATIONAL_KEYS = {"hostname", "uid", "user"}


def _classify_probe_pair(key: str, value: str) -> str:
    """Map one parsed `<key>=<value>` line to a check status.

    The function operates in two layers:

    1. **Informational keys** (`hostname`, `uid`, `user`) carry
       runtime-substituted values rather than a status alphabet, so
       there's nothing to validate — they're always `pass` and the
       operator reads `detail` for the substance.
    2. **Status keys** must use the parser's known alphabet
       (`_PROBE_PASS_VALUES` / `_PROBE_FAIL_VALUES` /
       `_PROBE_SKIP_VALUES`), which the parity test pins against the
       bash script's emitted literals. Anything off the alphabet falls
       through to `fail` so a script-vs-parser version skew (or a
       future script revision read by an older parser) surfaces as a
       visible failure rather than silently passing.
    """
    if key in _INFORMATIONAL_KEYS:
        return "pass"
    if value in _PROBE_PASS_VALUES:
        return "pass"
    if value in _PROBE_SKIP_VALUES:
        return "skip"
    # `_PROBE_FAIL_VALUES` and any unknown value collapse here: an
    # unrecognized probe line is contract drift and the operator
    # should see the row as a failure.
    return "fail"


# ---------------------------------------------------------------------------
# Top-level runner
# ---------------------------------------------------------------------------


async def _run_all_checks(
    *,
    skip_slurm_probe: bool,
    poll_interval_seconds: float,
    probe_timeout_seconds: float,
) -> list[CheckResult]:
    results: list[CheckResult] = []
    # Use require_cp_to_co_token=False because the diagnostic doesn't
    # serve /step/*; we don't want a partial install (missing inbound
    # bearer) to abort all checks before reporting anything actionable.
    try:
        settings = Settings.from_env(require_cp_to_co_token=False)
    except RuntimeError as exc:
        results.append(CheckResult("settings-resolvable", "fail", str(exc)))
        return results
    results.append(CheckResult("settings-resolvable", "pass", f"backend={settings.backend_type}"))

    if settings.backend_type != "slurm":
        # On a real orchestrator host a non-slurm backend almost always means
        # the command was MISINVOKED: run as qiita-api sourcing control-plane.env
        # (instead of qiita-orch sourcing compute-orchestrator.env), so
        # COMPUTE_BACKEND was never set and defaulted to "local". That used to
        # produce a benign `skip` + exit 0, which reads as a pass and is exactly
        # the recurring redeploy defect. Make it a loud failure that
        # names the correct invocation. The "real host" signal is the
        # orchestrator env file existing — a dev box / CI runner has no
        # /etc/qiita/compute-orchestrator.env, so a genuine local backend there
        # still skips (exit 0). See config.ORCHESTRATOR_ENV_PATH for why the
        # heuristic is file-existence only, not env-var presence.
        if Path(ORCHESTRATOR_ENV_PATH).is_file():
            results.append(
                CheckResult(
                    "backend-is-slurm",
                    "fail",
                    f"COMPUTE_BACKEND={settings.backend_type!r} but {ORCHESTRATOR_ENV_PATH}"
                    " exists — you likely ran this as the wrong user or sourced"
                    " control-plane.env instead of compute-orchestrator.env. Re-run:\n      "
                    + CORRECT_COMPUTE_READINESS_INVOCATION,
                )
            )
        else:
            results.append(
                CheckResult(
                    "backend-is-slurm",
                    "skip",
                    f"COMPUTE_BACKEND={settings.backend_type!r} —"
                    " compute-readiness is SLURM-specific",
                )
            )
        return results
    assert settings.slurm is not None  # narrowed by backend_type check

    results.extend(check_jwt(settings.slurm.jwt_path, settings.slurm.user_name))
    results.append(check_native_python_on_host(settings.slurm.native_python))
    results.append(await check_cp_healthz(settings.cp_url, settings.co_to_cp_token))

    if skip_slurm_probe:
        results.append(CheckResult("slurm-probe", "skip", "--no-slurm-probe set"))
        return results

    results.extend(
        await submit_probe_and_collect(
            settings,
            poll_interval_seconds=poll_interval_seconds,
            probe_timeout_seconds=probe_timeout_seconds,
        )
    )
    return results


def _render_human(results: list[CheckResult]) -> str:
    lines = ["compute-readiness report:"]
    for r in results:
        lines.append(r.render())
    n_fail = sum(1 for r in results if r.status == "fail")
    n_pass = sum(1 for r in results if r.status == "pass")
    n_skip = sum(1 for r in results if r.status == "skip")
    lines.append(f"summary: {n_pass} pass, {n_fail} fail, {n_skip} skip")
    return "\n".join(lines)


def _render_json(results: list[CheckResult]) -> str:
    return json.dumps(
        {
            "results": [asdict(r) for r in results],
            "summary": {
                "pass": sum(1 for r in results if r.status == "pass"),
                "fail": sum(1 for r in results if r.status == "fail"),
                "skip": sum(1 for r in results if r.status == "skip"),
            },
        },
        indent=2,
    )


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m qiita_compute_orchestrator.cli.compute_readiness",
        description="Exercise the path qiita-job needs and report per-check status.",
    )
    p.add_argument(
        "--no-slurm-probe",
        dest="skip_slurm_probe",
        action="store_true",
        help=(
            "Skip the SLURM submit phase. Local checks (JWT, CP /healthz) still"
            " run. Useful when the cluster is known-unreachable and you want"
            " to triage host-side state."
        ),
    )
    p.add_argument(
        "--json",
        dest="emit_json",
        action="store_true",
        help="Emit machine-readable JSON instead of the human-readable report.",
    )
    p.add_argument(
        "--poll-interval-seconds",
        type=float,
        default=_DEFAULT_POLL_INTERVAL_SECONDS,
        help=f"Seconds between probe-job polls (default {_DEFAULT_POLL_INTERVAL_SECONDS}).",
    )
    p.add_argument(
        "--probe-timeout-seconds",
        type=float,
        default=_DEFAULT_PROBE_TIMEOUT_SECONDS,
        help=(
            f"Cap on probe-job wait (default {_DEFAULT_PROBE_TIMEOUT_SECONDS}s)."
            " The probe itself has a SLURM time_limit; this is the orchestrator-"
            "side wait before declaring a timeout."
        ),
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    results = asyncio.run(
        _run_all_checks(
            skip_slurm_probe=args.skip_slurm_probe,
            poll_interval_seconds=args.poll_interval_seconds,
            probe_timeout_seconds=args.probe_timeout_seconds,
        )
    )
    output = _render_json(results) if args.emit_json else _render_human(results)
    print(output)
    return 1 if any(r.status == "fail" for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
