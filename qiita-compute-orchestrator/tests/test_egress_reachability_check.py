"""The egress check behind the compute-readiness probe job's reachability rows.

Never touches the network: `urlopen` is replaced per case, and the SRA URL is read from
the loaded miint's `miint_sra_run_url` setting. What is pinned is the host lists that
the deploy asks about, the row each belongs to, and the verdict for each shape a
blocked host produces — including an HTTP status, which a blocking gateway serves and
which therefore must not read as reachable.
"""

from __future__ import annotations

import urllib.error
import urllib.request

import pytest

from qiita_compute_orchestrator import egress_reachability_check as erc
from qiita_compute_orchestrator.miint import open_miint_conn


def _urlopen(verdicts: dict[str, Exception | None]):
    def fake(request, timeout=None):
        exc = verdicts[request.full_url]
        if exc is not None:
            raise exc

        class _Response:
            def close(self):
                return None

        return _Response()

    return fake


def test_ena_row_checks_both_ena_archives():
    """The two hosts that an ENA import reaches: metadata resolve on the control
    plane, read download on the compute nodes (docs/runbooks/ena-import.md).
    Dropping one here would silently shrink what the deploy proves, so the
    cases below drive `main()` through this list rather than their own.
    """
    assert erc.ENA_HOSTS == ("https://www.ebi.ac.uk", "https://ftp.sra.ebi.ac.uk")


def test_every_host_reachable_exits_zero(monkeypatch, capsys):
    monkeypatch.setattr(urllib.request, "urlopen", _urlopen(dict.fromkeys(erc.ENA_HOSTS)))

    assert erc.main(erc.ENA_HOSTS) == 0
    assert capsys.readouterr().out.strip() == "ok (2 hosts)"


def test_http_error_status_is_unreachable(monkeypatch, capsys):
    """A gateway that blocks egress still answers on the socket — its 403 block
    page is the failure this check exists for, not evidence of reachability."""
    blocked = urllib.error.HTTPError(erc.ENA_HOSTS[1], 403, "Forbidden", {}, None)
    monkeypatch.setattr(
        urllib.request,
        "urlopen",
        _urlopen({erc.ENA_HOSTS[0]: None, erc.ENA_HOSTS[1]: blocked}),
    )

    assert erc.main(erc.ENA_HOSTS) == 1
    out = capsys.readouterr().out
    assert erc.ENA_HOSTS[1] in out
    assert "403" in out


def test_blocked_host_exits_one_and_names_it(monkeypatch, capsys):
    monkeypatch.setattr(
        urllib.request,
        "urlopen",
        _urlopen(
            {
                erc.ENA_HOSTS[0]: None,
                erc.ENA_HOSTS[1]: urllib.error.URLError("no route to host"),
            }
        ),
    )

    assert erc.main(erc.ENA_HOSTS) == 1
    out = capsys.readouterr().out.strip()
    assert erc.ENA_HOSTS[1] in out
    assert "URLError" in out
    assert erc.ENA_HOSTS[0] not in out


def test_failure_detail_is_one_truncated_line(monkeypatch, capsys):
    """One check per line is the probe log's contract (`_parse_probe_log`), and
    the line is bounded so a chained error can't swamp the log. Both hosts fail
    with a message long enough that the pair exceeds MAX_DETAIL."""
    long_error = urllib.error.URLError("dns\nfailed\ttwice " + "x" * erc.MAX_DETAIL)
    monkeypatch.setattr(
        urllib.request, "urlopen", _urlopen(dict.fromkeys(erc.ENA_HOSTS, long_error))
    )

    assert erc.main(erc.ENA_HOSTS) == 1
    out = capsys.readouterr().out
    assert out.count("\n") == 1
    assert len(out.strip()) == erc.MAX_DETAIL


def test_checks_the_host_miint_reads_sra_runs_from():
    """The bucket of miint's default run URL, so a miint build that moves it fails here
    rather than leaving the deploy probing a host that downloads no longer use."""
    (host,) = erc.SRA_HOSTS
    with open_miint_conn() as conn:
        (url,) = conn.execute("SELECT current_setting('miint_sra_run_url')").fetchone()
    assert url.startswith(f"{host}/")


def test_each_row_asks_only_its_own_hosts(monkeypatch, capsys):
    """ENA and SRA are separate rows: a blocked SRA bucket must not turn the ENA row
    red, nor the other way round."""
    for row, hosts in (("ena-from-compute", erc.ENA_HOSTS), ("sra-from-compute", erc.SRA_HOSTS)):
        asked = []

        def fake(request, timeout=None, asked=asked):
            asked.append(request.full_url)
            raise urllib.error.URLError("no route to host")

        monkeypatch.setattr(urllib.request, "urlopen", fake)

        assert erc.main_for_row([row]) == 1
        assert asked == list(hosts)
        assert hosts[0] in capsys.readouterr().out


@pytest.mark.parametrize("argv", [[], ["ena"], ["ena-from-compute", "sra-from-compute"]])
def test_anything_but_one_known_row_is_refused(argv, monkeypatch, capsys):
    """A typo in the probe script turns its row red rather than probing nothing."""
    monkeypatch.setattr(urllib.request, "urlopen", _urlopen({}))

    assert erc.main_for_row(argv) == 1
    out = capsys.readouterr().out
    assert "ena-from-compute, sra-from-compute" in out
