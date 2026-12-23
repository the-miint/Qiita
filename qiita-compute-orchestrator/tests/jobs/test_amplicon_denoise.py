"""Tests for the amplicon 1.2.0 denoise step (`amplicon_denoise`): its Inputs contract,
which SortMeRNA index it loads, and dereplication by canonical sequence_hash.

The whole chain (SortMeRNA, UCHIME, pairwise deblur) runs in
`tests/integration/test_amplicon_e2e.py`.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.sortmerna_constants import (
    SORTMERNA_INDEX_SUBDIR,
    SORTMERNA_SEED_WIN_LEN,
    SORTMERNA_SEED_WIN_LEN_PARAM,
    SORTMERNA_VERSION_PARAM,
)
from qiita_common.step_log import listed

from qiita_compute_orchestrator import node_cache
from qiita_compute_orchestrator.jobs import (
    _amplicon,
    _sortmerna_index,
    amplicon_denoise,
    run_native_job,
)
from qiita_compute_orchestrator.jobs.amplicon_denoise import Inputs
from qiita_compute_orchestrator.miint import open_miint_conn

_WORKFLOWS = Path(__file__).resolve().parents[3] / "workflows" / "amplicon"
_SCOPE = {"sequenced_pool_idx": 1, "sequencing_run_idx": 1, "work_ticket_idx": 1}
_INDEX = {
    "sortmerna_index_path": "references/7/sortmerna/42",
    "sortmerna_index_sums_sha256": "a",
    "sortmerna_reference_label": "gg 13_5",
}


def test_inputs_take_the_index():
    inp = Inputs(trim="150", **_INDEX, **_SCOPE)
    assert inp.reads is None and inp.trim == 150


@pytest.mark.parametrize("missing", sorted(_INDEX))
def test_inputs_require_the_index(missing):
    with pytest.raises(ValidationError, match=missing):
        Inputs(trim=150, **{k: v for k, v in _INDEX.items() if k != missing}, **_SCOPE)


def test_trim_takes_the_workflows_minimum_and_nothing_below():
    Inputs(trim=_amplicon.TRIM_MIN, **_INDEX, **_SCOPE)
    with pytest.raises(ValidationError, match="greater than or equal"):
        Inputs(trim=_amplicon.TRIM_MIN - 1, **_INDEX, **_SCOPE)


@pytest.mark.parametrize("version", ["1.0.0", "1.1.0", "1.2.0"])
def test_every_amplicon_workflow_bounds_trim_at_the_steps_minimum(version):
    spec = yaml.safe_load((_WORKFLOWS / f"{version}.yaml").read_text())
    assert spec["context_schema"]["properties"]["trim"]["minimum"] == _amplicon.TRIM_MIN


# --- which index the step loads ------------------------------------------------


@pytest.fixture
def sealed_index(tmp_path, monkeypatch):
    """Seals a `sortmerna` folder under PATH_DERIVED, built by SortMeRNA 4.3.7 at the
    step's seed length unless told otherwise; the loaded miint links 4.3.7."""
    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    monkeypatch.delenv("PATH_NODE_LOCAL", raising=False)
    monkeypatch.setattr(_sortmerna_index, "linked_library_version", lambda conn, library: "4.3.7")

    def make(build: int, *, version="4.3.7", seed=SORTMERNA_SEED_WIN_LEN) -> tuple[str, str]:
        relpath = f"references/7/sortmerna/{build}"
        folder = tmp_path / "derived" / relpath
        (folder / SORTMERNA_INDEX_SUBDIR).mkdir(parents=True)
        (folder / SORTMERNA_INDEX_SUBDIR / "1234.stats").write_text("x")
        sums, _ = node_cache.seal(
            folder, {SORTMERNA_SEED_WIN_LEN_PARAM: seed, SORTMERNA_VERSION_PARAM: version}
        )
        return relpath, sums

    return make


def _load(relpath, sums):
    return _sortmerna_index.loadable_index(
        None, index_path=relpath, index_sums_sha256=sums, reference="gg 13_5"
    )


def test_an_index_built_by_this_sortmerna_is_loaded(sealed_index, tmp_path):
    relpath, sums = sealed_index(42)
    assert _load(relpath, sums) == tmp_path / "derived" / relpath / SORTMERNA_INDEX_SUBDIR


@pytest.mark.parametrize(
    "built", [{"version": "4.3.6"}, {"seed": SORTMERNA_SEED_WIN_LEN + 2}], ids=["version", "seed"]
)
def test_an_index_another_sortmerna_built_is_refused(sealed_index, built):
    """The refusal names the reference by name and version and says how to rebuild."""
    relpath, sums = sealed_index(42, **built)
    with pytest.raises(ValueError, match="Ask a system_admin to run build-sortmerna-index") as ei:
        _load(relpath, sums)
    assert "reference gg 13_5" in str(ei.value)
    assert relpath not in str(ei.value)


def test_an_index_whose_folder_changed_is_refused(sealed_index, tmp_path):
    """The refusal names the reference, not the folder's path or the reference_idx."""
    relpath, sums = sealed_index(42)
    stats = tmp_path / "derived" / relpath / SORTMERNA_INDEX_SUBDIR / "1234.stats"
    stats.write_text("changed")
    with pytest.raises(ValueError, match="the SortMeRNA index of reference gg 13_5") as ei:
        _load(relpath, sums)
    assert isinstance(ei.value.__cause__, node_cache.SealedFolderInvalid)
    for leaked in (relpath, str(tmp_path), "references/7"):
        assert leaked not in str(ei.value)


# --- dereplication -------------------------------------------------------------


def _derep(rows: list[tuple[int, str]], trim: int = 4):
    """Run the dereplication over `rows` (prep_sample_idx, sequence1) on a real miint
    connection, which holds derep and uniq."""
    conn = open_miint_conn()
    conn.execute("CREATE TABLE _inputs (prep_sample_idx BIGINT, sequence1 VARCHAR)")
    conn.executemany("INSERT INTO _inputs VALUES (?, ?)", rows)
    conn.execute(f"SET VARIABLE trim = {trim}")
    conn.execute(amplicon_denoise._DEREPLICATE_SQL)
    return conn


def test_dereplication_counts_trimmed_sequences_seen_twice_per_prep_sample():
    conn = _derep(
        [(1, "ACGTA"), (1, "ACGTC"), (1, "GGGG"), (1, "CCA"), (1, "CCA"), (2, "ACGT"), (2, "TTTT")]
    )
    rows = conn.execute("SELECT prep_sample_idx, sequence1, abundance FROM derep").fetchall()
    # ACGTA and ACGTC trim to ACGT; CCA is shorter than trim; singletons drop.
    assert rows == [(1, "ACGT", 2)]
    (uniq,) = conn.execute("SELECT count(*) FROM uniq").fetchone()
    assert uniq == 1
    amplicon_denoise._require_one_strand(conn)


def test_a_sequence_hash_names_one_sequence_however_many_prep_samples_hold_it():
    conn = _derep([(s, "ACGG") for s in (1, 1, 2, 2, 3, 3)])
    hashes = conn.execute("SELECT DISTINCT sequence_hash FROM derep").fetchall()
    uniq = conn.execute("SELECT read_id, sequence1 FROM uniq").fetchall()
    assert len(hashes) == 1 and uniq == [(hashes[0][0], "ACGG")]


def _both_strands():
    """ACGG and CCGT, reverse complements, share one canonical hash; prep_sample 1 holds
    both, so it would count one feature twice."""
    return _derep([(1, "ACGG"), (1, "ACGG"), (1, "CCGT"), (1, "CCGT"), (2, "ACGG"), (2, "ACGG")])


def test_a_prep_sample_holding_a_sequence_and_its_reverse_complement_is_refused():
    with pytest.raises(
        ValueError,
        match=r"1 trimmed sequences appear in one prep sample alongside their reverse"
        r" complement, in 1 prep samples \(prep_sample 1\)",
    ):
        amplicon_denoise._require_one_strand(_both_strands())


def test_the_both_strands_refusal_caps_the_prep_samples_it_names():
    pairs = [(s, seq) for s in range(1, 26) for seq in ("ACGG", "CCGT") for _ in (0, 1)]
    with pytest.raises(ValueError) as ei:
        amplicon_denoise._require_one_strand(_derep(pairs))
    assert "25 trimmed sequences" in str(ei.value)
    assert f"(prep_sample {listed(list(range(1, 26)))})" in str(ei.value)
    assert "(5 more)" in str(ei.value)


async def test_the_dispatcher_reports_both_strands_as_bad_input(monkeypatch, tmp_path):
    conn = _both_strands()

    async def execute(inputs, workspace):
        amplicon_denoise._require_one_strand(conn)

    monkeypatch.setattr(amplicon_denoise, "execute", execute)
    with pytest.raises(BackendFailure) as ei:
        await run_native_job(
            amplicon_denoise.__name__,
            {"trim": 150, **_INDEX, **_SCOPE},
            tmp_path,
            step_name=amplicon_denoise.YAML_STEP_NAME,
        )
    assert ei.value.kind is FailureKind.BAD_INPUT
    assert "reverse complement" in ei.value.reason


def test_the_two_strands_in_two_prep_samples_align_once():
    """uniq holds one row per sequence_hash: the strands share one, so SortMeRNA aligns
    the hash once, as the lex-smaller strand."""
    conn = _derep([(1, "ACGG"), (1, "ACGG"), (2, "CCGT"), (2, "CCGT")])
    amplicon_denoise._require_one_strand(conn)
    assert conn.execute("SELECT sequence1 FROM uniq").fetchall() == [("ACGG",)]
