"""Does this host have outbound HTTPS to NCBI's SRA bucket?

Run as a module, from the interpreter under test:

    <SLURM_NATIVE_PYTHON> -P -m qiita_compute_orchestrator.sra_reachability_check

The compute-readiness probe job reports it as `sra-from-compute`. The verdict, the
output and why it is a module are `ena_reachability_check`'s; this names the host.

**What a red row means.** `ingest_ena_reads` reads each run from this bucket first
(`read_ncbi_sra_sequences`, at miint's default `miint_sra_run_url`) and falls back to
ENA when it cannot, so a blocked bucket does not fail imports: every run then comes
from ENA, after httpfs's retries on each one.
That is why it is a row of its own rather than a host of `ena-from-compute`, whose
red does mean every import fails.
"""

import sys

from qiita_common.models.ena_import import SRA_BUCKET_URL

from . import ena_reachability_check

SRA_HOSTS = (SRA_BUCKET_URL,)


def main() -> int:
    """`ena_reachability_check.main` over `SRA_HOSTS`. The bucket root answers a HEAD
    with 200."""
    return ena_reachability_check.main(SRA_HOSTS)


if __name__ == "__main__":
    sys.exit(main())
