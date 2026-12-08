"""Does this host have outbound HTTPS to the hosts one probe row names?

Run as a module, from the interpreter under test, with a row name from `HOSTS_BY_ROW`:

    <SLURM_NATIVE_PYTHON> -P -m qiita_compute_orchestrator.egress_reachability_check <row>

Exit 0, `ok (N hosts)` on stdout. Exit 1, a single line naming each host that
could not be reached and why. The caller prints the row (`ena-from-compute=fail
err=...`), as it does for the miint probes, so this prints the payload only.

**Why this exists.** ENA import resolves study/sample metadata from
`www.ebi.ac.uk` on the control plane and downloads reads on the compute nodes. A
firewall, NAT or proxy that blocks outbound HTTPS passes every other deploy check
and then fails at runtime, so the deploy probes egress: `deploy/verify.sh`
(`ena-reachability`) for the control-plane host, and the `compute-readiness` probe
job for a compute node, one row per entry of `HOSTS_BY_ROW`.

**Why the rows are separate.** `ingest_ena_reads` reads each run from NCBI's SRA
bucket first (miint's `read_ncbi_sra_sequences`) and falls back to ENA when it
cannot, so a red `sra-from-compute` does not fail imports: every run then comes
from ENA, after httpfs's retries on each one. A red `ena-from-compute` does mean
every import fails.

**What a green row proves, and what it does not.** stdlib `urllib` answers "does
this host have outbound HTTPS to these hosts", not "can miint fetch from them". The
real work goes through DuckDB httpfs (`qiita_common.duckdb_miint`), whose own TLS,
CA and proxy configuration neither this module nor `curl` can see, so a green row
rules out the blocked-egress case and nothing more. A problem confined to httpfs
still surfaces first at resolve or download.

**Why a module and not `curl`.** Not availability — the same probe script runs
`curl` on the compute node for `cp-from-compute`. It is that the host lists, the
reachable/unreachable verdict and the one-line detail are then one unit with unit
tests (`tests/test_egress_reachability_check.py`); the same loop inlined in the
generated bash script would be covered by `bash -n` and nothing else. The module
form also shares `native_import_check`'s `err=` contract, so the caller captures
both the same way. Deliberately no miint LOAD: a red row then means egress, never a
broken extension.
"""

import sys
import urllib.request

from qiita_common.models.ena_import import SRA_BUCKET_URL

from .native_import_check import MAX_DETAIL

ENA_HOSTS = ("https://www.ebi.ac.uk", "https://ftp.sra.ebi.ac.uk")

SRA_HOSTS = (SRA_BUCKET_URL,)

# The compute-readiness rows this module backs, and the hosts each one asks about.
HOSTS_BY_ROW: dict[str, tuple[str, ...]] = {
    "ena-from-compute": ENA_HOSTS,
    "sra-from-compute": SRA_HOSTS,
}

_TIMEOUT_S = 10


def main(hosts: tuple[str, ...]) -> int:
    """HEAD each host; return 0 when every one answered 2xx, 1 otherwise.

    A non-2xx status is unreachable, not reachable: a blocking gateway answers
    on the socket, and its 403 block page is exactly the failure this check is
    for. `urlopen` follows redirects, so a 3xx is judged on where it lands.
    Every host above answers a HEAD with 200 and no redirect.
    """
    unreachable = []
    for host in hosts:
        try:
            urllib.request.urlopen(  # noqa: S310 — fixed https:// constants
                urllib.request.Request(host, method="HEAD"), timeout=_TIMEOUT_S
            ).close()
        except Exception as exc:
            # `.split()` folds the newlines, carriage returns and tabs that
            # would break the caller's one-check-per-line log; MAX_DETAIL keeps
            # a long chained error from swamping it.
            unreachable.append(f"{host} ({type(exc).__name__}: {exc})")
    if unreachable:
        print(" ".join("; ".join(unreachable).split())[:MAX_DETAIL])
        return 1
    print(f"ok ({len(hosts)} hosts)")
    return 0


def main_for_row(argv: list[str]) -> int:
    """`main` over the hosts of the one row `argv` names. Anything else exits 1 naming
    the known rows, so a typo in the probe script turns its row red."""
    if len(argv) != 1 or argv[0] not in HOSTS_BY_ROW:
        print(f"expected one row name, one of {', '.join(HOSTS_BY_ROW)}; got {argv!r}")
        return 1
    return main(HOSTS_BY_ROW[argv[0]])


if __name__ == "__main__":
    sys.exit(main_for_row(sys.argv[1:]))
