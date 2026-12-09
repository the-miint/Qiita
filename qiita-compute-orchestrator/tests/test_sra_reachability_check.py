"""The SRA egress check the compute-readiness probe job runs. The verdict and its
one-line detail are `ena_reachability_check`'s, pinned in its own tests; what is
pinned here is the host this check asks about. Never touches the network."""

from __future__ import annotations

import urllib.error
import urllib.request

from qiita_compute_orchestrator import ena_reachability_check as erc
from qiita_compute_orchestrator import sra_reachability_check as src
from qiita_compute_orchestrator.miint import open_miint_conn


def test_checks_the_host_ingest_ena_reads_reads_sra_runs_from():
    """The host of miint's `miint_sra_run_url` default, which `read_ncbi_sra_sequences`
    reads each run from, so a change upstream fails here rather than leaving the deploy
    probing a host downloads no longer use."""
    with open_miint_conn() as conn:
        (run_url,) = conn.execute("SELECT current_setting('miint_sra_run_url')").fetchone()
    (host,) = src.SRA_HOSTS
    assert run_url.startswith(f"{host}/")


def test_runs_ena_reachability_checks_verdict_on_the_sra_host(monkeypatch, capsys):
    asked = []

    def fake(request, timeout=None):
        asked.append(request.full_url)
        raise urllib.error.URLError("no route to host")

    monkeypatch.setattr(urllib.request, "urlopen", fake)

    assert src.main() == 1
    assert asked == list(src.SRA_HOSTS)
    out = capsys.readouterr().out
    assert src.SRA_HOSTS[0] in out and "URLError" in out
    assert not set(erc.ENA_HOSTS) & set(asked)
