"""marker_gene_check: the data-type verdict table and the hit rule over nhmmer tblout files."""

from __future__ import annotations

import asyncio
import gzip
import json
from pathlib import Path

import pytest
from pydantic import TypeAdapter
from qiita_common.models import QcCheck, QcCheckResult, QcSeverity
from qiita_common.qc_metrics import (
    DATA_TYPE_THRESHOLD_KINDS,
    DataTypeMetrics,
    DataTypeThresholdKind,
    MarkerClass,
)

from qiita_compute_orchestrator.jobs import marker_gene_check
from qiita_compute_orchestrator.jobs.marker_gene_check import _verdict
from qiita_compute_orchestrator.miint import open_miint_conn

_EXCERPT = Path(__file__).parent / "data" / "nhmmer_rfam151_excerpt.tbl.gz"
_NO_HIT = Path(__file__).parent / "data" / "nhmmer_rfam151_nohit.tbl.gz"
_HEADER = (
    "# Option settings: nhmmer -o /dev/null --tblout hits.tbl -E 1e-3 -Z 1.5 --cpu 2 "
    "rfam-15.1-rrna.hmm sample.fa"
)
_MODEL = {
    "model_sha256": marker_gene_check.MODEL_SHA256,
    "hmmer_version": "HMMER 3.4 (Aug 2023)",
}
_BACTERIA_SSU = ("SSU_rRNA_bacteria", "RF00177")
_ARCHAEA_SSU = ("SSU_rRNA_archaea", "RF01959")
_EUKARYA_SSU = ("SSU_rRNA_eukarya", "RF01960")
_BACTERIA_LSU = ("LSU_rRNA_bacteria", "RF02541")
_READ_LEN = 150


def _hit(
    read: int,
    family: tuple[str, str],
    lo: int,
    hi: int,
    *,
    evalue: str = "1e-30",
    score: float = 100.0,
) -> str:
    """One plus-strand tblout line in nhmmer's fixed-width column layout."""
    name, acc = family
    return (
        f"{read:<20} - {name:<20} {acc:<10} {1:>7} {100:>7} {lo:>7} {hi:>7} {1:>7} {_READ_LEN:>7}"
        f" {_READ_LEN:>7}    + {evalue:>9} {score:>6} {0.0:>5}  -"
    )


def _inputs(
    tmp_path: Path,
    hits: list[str],
    reads: dict[int, int],
    *,
    header: str | None = _HEADER,
    model: dict | None = None,
    protocol: str = "short_read_amplicon",
) -> marker_gene_check.Inputs:
    sample = tmp_path / "marker_sample.fasta"
    rows = ", ".join(f"({read}::BIGINT, repeat('A', {n}))" for read, n in reads.items())
    with open_miint_conn() as conn:
        conn.execute(
            f"COPY (SELECT * FROM (VALUES {rows}) t(read_id, sequence1))"
            f" TO '{sample}' (FORMAT FASTA)"
        )
    tblout = tmp_path / "marker_hits.tbl"
    tblout.write_text("\n".join(([] if header is None else [header]) + hits) + "\n")
    marker_model = tmp_path / "marker_model.json"
    marker_model.write_text(json.dumps(_MODEL if model is None else model))
    return marker_gene_check.Inputs(
        marker_sample_fasta=sample,
        marker_hits=tblout,
        marker_model=marker_model,
        prep_protocol=protocol,
        prep_sample_idx=5,
        work_ticket_idx=9,
    )


def _run(inputs: marker_gene_check.Inputs, workspace: Path) -> Path:
    out = asyncio.run(marker_gene_check.execute(inputs, workspace))
    assert set(out) == {"qc_checks"}
    return out["qc_checks"]


def _entry(path: Path) -> QcCheckResult:
    (entry,) = TypeAdapter(list[QcCheckResult]).validate_json(path.read_bytes())
    return entry


def _classify(tmp_path: Path, hits: list[str], reads: dict[int, int] | None = None) -> dict:
    inputs = _inputs(tmp_path, hits, reads or {1: _READ_LEN})
    return _entry(_run(inputs, tmp_path / "out")).metrics.model_dump(mode="json")


def _class_of(metrics: dict) -> MarkerClass | None:
    """The class the one sampled read was counted in; None when it is unclassified."""
    (name,) = [name for name, n in metrics["counts"].items() if n]
    return None if name == "unclassified" else MarkerClass(name)


def _excerpt_lines(*reads: int) -> list[str]:
    lines = gzip.decompress(_EXCERPT.read_bytes()).decode().splitlines()
    return [ln for ln in lines if not ln.startswith("#") and int(ln.split()[0]) in reads]


_N = 5000


def _counts(by_class: dict[MarkerClass, int]) -> dict[MarkerClass, int]:
    return {cls: by_class.get(cls, 0) for cls in MarkerClass}


@pytest.mark.parametrize("protocol", ["short_read_amplicon", "long_read_amplicon"])
@pytest.mark.parametrize(
    ("by_class", "severity", "reason", "measured", "threshold"),
    [
        ({MarkerClass.MARKER_16S: 5000}, QcSeverity.INFO, None, 1.0, 0.90),
        ({MarkerClass.MARKER_16S: 4500}, QcSeverity.INFO, None, 1.0, 0.90),
        (
            {MarkerClass.MARKER_16S: 2250, MarkerClass.MARKER_18S: 250},
            QcSeverity.INFO,
            None,
            0.9,
            0.90,
        ),
        (
            {MarkerClass.MARKER_16S: 2200, MarkerClass.MARKER_18S: 300},
            QcSeverity.FAIL,
            "data_type_mismatch",
            0.88,
            0.90,
        ),
        (
            {MarkerClass.MARKER_16S: 1250, MarkerClass.MARKER_18S: 1250},
            QcSeverity.FAIL,
            "data_type_mismatch",
            0.5,
            0.90,
        ),
        (
            {c: 1000 for c in MarkerClass},
            QcSeverity.FAIL,
            "data_type_mismatch",
            0.25,
            0.90,
        ),
        ({MarkerClass.MARKER_16S: 2500}, QcSeverity.INFO, None, 1.0, 0.90),
        ({MarkerClass.MARKER_16S: 2499}, QcSeverity.INFO, "no_rrna_marker", 0.4998, 0.5),
        ({MarkerClass.MARKER_16S: 500}, QcSeverity.INFO, "no_rrna_marker", 0.1, 0.5),
        ({}, QcSeverity.INFO, "no_rrna_marker", 0.0, 0.5),
    ],
)
def test_amplicon_verdict_table(protocol, by_class, severity, reason, measured, threshold):
    verdict = _verdict(protocol, _N, _counts(by_class))
    assert (verdict.severity, verdict.reason) == (severity, reason)
    assert (verdict.measured_value, verdict.threshold) == (pytest.approx(measured), threshold)


def test_amplicon_top_class_at_exactly_ninety_percent_is_not_a_fail():
    """477/530 is exactly 0.9 and grades info; 476/530 is below it and fails."""
    counts = _counts({MarkerClass.MARKER_16S: 477, MarkerClass.MARKER_18S: 53})
    verdict = _verdict("long_read_amplicon", 1000, counts)
    assert (verdict.severity, verdict.reason) == (QcSeverity.INFO, None)
    counts = _counts({MarkerClass.MARKER_16S: 476, MarkerClass.MARKER_18S: 54})
    assert _verdict("long_read_amplicon", 1000, counts).severity == QcSeverity.FAIL


def test_amplicon_exactly_half_classified_is_graded_not_no_rrna_marker():
    assert (
        _verdict("short_read_amplicon", 1000, _counts({MarkerClass.MARKER_16S: 500})).reason is None
    )
    assert (
        _verdict("short_read_amplicon", 1000, _counts({MarkerClass.MARKER_16S: 499})).reason
        == "no_rrna_marker"
    )


@pytest.mark.parametrize("protocol", ["short_read_metagenomics", "long_read_metagenomics"])
@pytest.mark.parametrize(
    ("rrna_n", "severity", "reason"),
    [
        (245, QcSeverity.INFO, None),
        (250, QcSeverity.FAIL, "data_type_mismatch"),
        (0, QcSeverity.INFO, None),
    ],
)
def test_metagenomics_fails_at_five_percent_rrna(protocol, rrna_n, severity, reason):
    counts = _counts(
        {MarkerClass.MARKER_16S: rrna_n // 2, MarkerClass.MARKER_23S_28S: rrna_n - rrna_n // 2}
    )
    verdict = _verdict(protocol, _N, counts)
    assert (verdict.severity, verdict.reason) == (severity, reason)
    assert (verdict.measured_value, verdict.threshold) == (pytest.approx(rrna_n / _N), 0.05)


def test_metagenomics_at_exactly_five_percent_of_a_non_round_sample_fails():
    verdict = _verdict("short_read_metagenomics", 1020, _counts({MarkerClass.MARKER_16S: 51}))
    assert verdict.severity == QcSeverity.FAIL
    assert _verdict(
        "short_read_metagenomics", 1020, _counts({MarkerClass.MARKER_16S: 50})
    ).severity == (QcSeverity.INFO)


def test_transcriptomics_is_informational_whatever_the_counts():
    verdict = _verdict("short_read_transcriptomics", _N, _counts({MarkerClass.MARKER_16S: 50}))
    assert (verdict.severity, verdict.reason) == (QcSeverity.INFO, None)
    assert (verdict.measured_value, verdict.threshold) == (None, None)


@pytest.mark.parametrize("protocol", ["short_read_amplicon", "short_read_metagenomics"])
def test_fewer_than_a_thousand_reads_is_insufficient_not_a_fail(protocol):
    verdict = _verdict(protocol, 999, _counts({MarkerClass.MARKER_16S: 999}))
    assert (verdict.severity, verdict.reason) == (QcSeverity.INFO, "insufficient_reads")
    assert (verdict.measured_value, verdict.threshold) == (None, None)
    assert (
        _verdict(protocol, 1000, _counts({MarkerClass.MARKER_16S: 1000})).reason
        != "insufficient_reads"
    )


@pytest.mark.parametrize("n_sampled", [10, _N])
def test_a_threshold_kind_the_verdict_does_not_grade_raises(monkeypatch, n_sampled):
    """A new kind must get its own rule, not fall through to another kind's verdict or to
    insufficient_reads."""
    monkeypatch.setitem(marker_gene_check.DATA_TYPE_THRESHOLD_KINDS, "new_protocol", "new_kind")
    with pytest.raises(ValueError, match="new_kind"):
        _verdict("new_protocol", n_sampled, _counts({MarkerClass.MARKER_16S: 50}))


def test_every_threshold_kind_has_a_verdict_rule():
    assert set(marker_gene_check._VERDICT_RULES) == set(DataTypeThresholdKind)
    assert set(DATA_TYPE_THRESHOLD_KINDS.values()) <= set(DataTypeThresholdKind)


def test_an_unregistered_protocol_raises_even_with_few_reads():
    with pytest.raises(ValueError, match="made_up_protocol"):
        _verdict("made_up_protocol", 10, _counts({}))


def _excerpt_text() -> str:
    return gzip.decompress(_EXCERPT.read_bytes()).decode()


def _no_hit_text() -> str:
    return gzip.decompress(_NO_HIT.read_bytes()).decode()


def test_excerpt_carries_the_pinned_option_line():
    (option,) = [ln for ln in _excerpt_text().splitlines() if ln.startswith("# Option settings")]
    assert option.rstrip() == _HEADER


def test_the_complete_excerpt_file_classifies_its_reads(tmp_path):
    """Column header, hit lines and footer as nhmmer wrote them, not just the hit lines."""
    text = _excerpt_text()
    assert text.startswith("# target name") and text.rstrip().endswith("# [ok]")
    reads = {5228: 150, 8037: 150, 1542: 150, 986: 150, 39: 1500}
    inputs = _inputs(tmp_path, [], reads, header=None)
    inputs.marker_hits.write_text(text)
    counts = _entry(_run(inputs, tmp_path / "out")).metrics.model_dump(mode="json")["counts"]
    assert counts == dict.fromkeys(counts, 1)


def test_a_scan_that_hit_nothing_grades_every_read_unclassified(tmp_path):
    """nhmmer's tblout for a read with no hit is all `#` lines; the grader must not raise."""
    text = _no_hit_text()
    lines = text.splitlines()
    assert lines and all(ln.startswith("#") for ln in lines)
    inputs = _inputs(tmp_path, [], {1: _READ_LEN}, header=None)
    inputs.marker_hits.write_text(text)
    metrics = _entry(_run(inputs, tmp_path / "out")).metrics.model_dump(mode="json")
    assert _class_of(metrics) is None


def test_the_no_hit_file_plus_one_hit_line_classifies_that_read(tmp_path):
    lines = _no_hit_text().splitlines()
    text = "\n".join(lines[:2] + [_hit(1, _BACTERIA_SSU, 1, 150)] + lines[2:]) + "\n"
    inputs = _inputs(tmp_path, [], {1: _READ_LEN}, header=None)
    inputs.marker_hits.write_text(text)
    metrics = _entry(_run(inputs, tmp_path / "out")).metrics.model_dump(mode="json")
    assert _class_of(metrics) == MarkerClass.MARKER_16S


@pytest.mark.parametrize(
    ("read", "length", "winner"),
    [
        (5228, 150, MarkerClass.MARKER_16S),
        (8037, 150, MarkerClass.MARKER_5S_5_8S),
        (1542, 150, MarkerClass.MARKER_18S),
        (39, 1500, MarkerClass.MARKER_23S_28S),
    ],
)
def test_real_hits_classify_a_read_to_its_family(tmp_path, read, length, winner):
    metrics = _classify(tmp_path, _excerpt_lines(read), {read: length})
    assert _class_of(metrics) == winner


def test_an_its_read_with_a_short_18s_hit_is_unclassified(tmp_path):
    metrics = _classify(tmp_path, _excerpt_lines(986), {986: 150})
    assert _class_of(metrics) is None


_EUKARYA_LSU_SPLIT_READ = 39


def _split_read_pieces() -> list[str]:
    return [ln for ln in _excerpt_lines(_EUKARYA_LSU_SPLIT_READ) if "LSU_rRNA_eukarya" in ln]


def test_a_split_read_is_classified_on_the_union_of_its_pieces(tmp_path):
    """Read 39 is 1,500 nt and its eukaryotic pieces cover 662 and 133 nt, each under half."""
    reads = {_EUKARYA_LSU_SPLIT_READ: 1500}
    pieces = _split_read_pieces()
    assert len(pieces) == 2
    assert _class_of(_classify(tmp_path, pieces, reads)) == MarkerClass.MARKER_23S_28S
    for i, piece in enumerate(pieces):
        (tmp_path / str(i)).mkdir()
        assert _class_of(_classify(tmp_path / str(i), [piece], reads)) is None


def test_same_class_sibling_models_union_into_a_classification(tmp_path):
    hits = [_hit(1, _BACTERIA_SSU, 1, 60, score=90), _hit(1, _ARCHAEA_SSU, 61, 150, score=80)]
    assert _class_of(_classify(tmp_path, hits)) == MarkerClass.MARKER_16S


def test_a_nested_hit_does_not_hide_the_hit_after_it(tmp_path):
    """[1,100] and [10,20] and [30,80] cover 100 of 250 nt, under half; counting each hit
    past only the one before it would give 151 and classify the read."""
    hits = [_hit(1, _BACTERIA_SSU, lo, hi) for lo, hi in [(1, 100), (10, 20), (30, 80)]]
    assert _class_of(_classify(tmp_path, hits, {1: 250})) is None


def test_sibling_models_over_the_same_region_are_not_counted_twice(tmp_path):
    hits = [_hit(1, _BACTERIA_SSU, 1, 60, score=90), _hit(1, _ARCHAEA_SSU, 1, 60, score=80)]
    assert _class_of(_classify(tmp_path, hits)) is None


@pytest.mark.parametrize(("hi", "classified"), [(75, True), (74, False)])
def test_a_read_needs_half_its_length_covered(tmp_path, hi, classified):
    metrics = _classify(tmp_path, [_hit(1, _BACTERIA_SSU, 1, hi)])
    assert (_class_of(metrics) == MarkerClass.MARKER_16S) is classified


def test_a_minus_strand_hit_covers_the_same_interval(tmp_path):
    """Read 5228's bacterial hit lists its coordinates 149 then 3."""
    (row,) = [ln for ln in _excerpt_lines(5228) if "SSU_rRNA_bacteria" in ln]
    assert row.split()[11] == "-"
    metrics = _classify(tmp_path, [row], {5228: 150})
    assert _class_of(metrics) == MarkerClass.MARKER_16S


@pytest.mark.parametrize(("evalue", "classified"), [("1e-05", True), ("1.1e-05", False)])
def test_hits_above_the_e_value_cutoff_are_dropped(tmp_path, evalue, classified):
    metrics = _classify(tmp_path, [_hit(1, _BACTERIA_SSU, 1, 150, evalue=evalue)])
    assert (_class_of(metrics) == MarkerClass.MARKER_16S) is classified


def test_the_best_scoring_class_wins_even_when_another_covers_more(tmp_path):
    hits = [
        _hit(1, _BACTERIA_SSU, 1, 150, score=90),
        _hit(1, _EUKARYA_SSU, 1, 100, score=120),
    ]
    assert _class_of(_classify(tmp_path, hits)) == MarkerClass.MARKER_18S


@pytest.mark.parametrize("order", [1, -1])
def test_equal_scores_go_to_the_class_earlier_in_the_class_order(tmp_path, order):
    hits = [_hit(1, _EUKARYA_SSU, 1, 150), _hit(1, _BACTERIA_SSU, 1, 150)][::order]
    assert _class_of(_classify(tmp_path, hits)) == MarkerClass.MARKER_16S


def test_the_class_winning_on_score_must_itself_cover_half_the_read(tmp_path):
    hits = [
        _hit(1, _EUKARYA_SSU, 1, 40, score=120),
        _hit(1, _BACTERIA_SSU, 1, 150, score=90),
    ]
    assert _class_of(_classify(tmp_path, hits)) is None


def test_counts_over_several_reads(tmp_path):
    hits = [
        _hit(1, _BACTERIA_SSU, 1, 150),
        _hit(2, _BACTERIA_SSU, 1, 150),
        _hit(3, _EUKARYA_SSU, 1, 150),
    ]
    metrics = _classify(tmp_path, hits, dict.fromkeys(range(1, 6), _READ_LEN))
    assert metrics["n_sampled"] == 5
    assert metrics["counts"] == {
        MarkerClass.MARKER_16S: 2,
        MarkerClass.MARKER_18S: 1,
        MarkerClass.MARKER_23S_28S: 0,
        MarkerClass.MARKER_5S_5_8S: 0,
        "unclassified": 2,
    }


def test_a_description_with_spaces_does_not_shift_the_fields(tmp_path):
    line = _hit(1, _BACTERIA_SSU, 1, 150).removesuffix(" -") + " a free text description 1 2 3"
    assert _class_of(_classify(tmp_path, [line])) == MarkerClass.MARKER_16S


def test_a_scan_with_no_hits_leaves_every_read_unclassified(tmp_path):
    metrics = _classify(tmp_path, [], {1: _READ_LEN, 2: _READ_LEN})
    assert metrics["counts"]["unclassified"] == metrics["n_sampled"] == 2


def test_the_metrics_carry_the_model_provenance(tmp_path):
    metrics = _classify(tmp_path, [])
    assert metrics["rfam_release"] == marker_gene_check.RFAM_RELEASE
    assert metrics["model_sha256"] == marker_gene_check.MODEL_SHA256
    assert DataTypeMetrics.model_validate(metrics)


def test_the_output_is_a_single_json_list_for_the_prep_sample(tmp_path):
    path = _run(_inputs(tmp_path, [], {1: _READ_LEN}), tmp_path / "out")
    (entry,) = json.loads(path.read_text())
    assert (entry["prep_sample_idx"], entry["check"]) == (5, QcCheck.DATA_TYPE)


def test_a_sample_under_the_minimum_is_graded_insufficient_not_failed(tmp_path):
    inputs = _inputs(tmp_path, [_hit(1, _BACTERIA_SSU, 1, 150)], {1: _READ_LEN})
    entry = _entry(_run(inputs, tmp_path / "out"))
    assert (entry.severity, entry.reason) == (QcSeverity.INFO, "insufficient_reads")


def test_an_accession_outside_the_class_map_raises(tmp_path):
    hits = [_hit(1, ("SomeOtherRNA", "RF99999"), 1, 150)]
    with pytest.raises(ValueError, match="RF99999"):
        _classify(tmp_path, hits)


def test_a_hit_for_a_read_not_in_the_sample_raises(tmp_path):
    """A table scanned from another subsample than the FASTA must not lose its hits silently."""
    hits = [_hit(1, _BACTERIA_SSU, 1, 150), _hit(7, _BACTERIA_SSU, 1, 150)]
    with pytest.raises(ValueError, match="read 7"):
        _classify(tmp_path, hits, {1: _READ_LEN, 2: _READ_LEN})


@pytest.mark.parametrize(
    "header",
    [
        None,
        "# Option settings: nhmmer -o /dev/null --tblout hits.tbl -E 1e-3 --cpu 2 m.hmm s.fa",
        "# Option settings: nhmmer -o /dev/null --tblout hits.tbl -E 1e-3 -Z 3 --cpu 2 m.hmm s.fa",
        "# Option settings: nhmmer -o /dev/null --tblout hits.tbl -E 1e-3 -Z 1.55 m.hmm s.fa",
    ],
)
def test_a_scan_not_run_with_the_pinned_z_raises(tmp_path, header):
    inputs = _inputs(tmp_path, [_hit(1, _BACTERIA_SSU, 1, 150)], {1: _READ_LEN}, header=header)
    with pytest.raises(ValueError, match="-Z 1.5"):
        _run(inputs, tmp_path / "out")


@pytest.mark.parametrize("evalue", ["1e-6", "9.9e-6", "0.000001"])
def test_a_scan_reporting_below_the_job_cutoff_raises(tmp_path, evalue):
    """A scan whose `-E` is below `_MAX_EVALUE` never reported the hits between the two, so
    the job would undercount rRNA reads without knowing it."""
    header = f"# Option settings: nhmmer -o /dev/null --tblout h.tbl -E {evalue} -Z 1.5 m.hmm s.fa"
    inputs = _inputs(tmp_path, [_hit(1, _BACTERIA_SSU, 1, 150)], {1: _READ_LEN}, header=header)
    with pytest.raises(ValueError, match=f"-E {evalue}"):
        _run(inputs, tmp_path / "out")


@pytest.mark.parametrize("option", ["-E 1e-5", "-E 1e-3", "-E 10"])
def test_a_scan_reporting_at_or_above_the_job_cutoff_is_graded(tmp_path, option):
    header = f"# Option settings: nhmmer -o /dev/null --tblout h.tbl {option} -Z 1.5 m.hmm s.fa"
    inputs = _inputs(tmp_path, [_hit(1, _BACTERIA_SSU, 1, 150)], {1: _READ_LEN}, header=header)
    assert _entry(_run(inputs, tmp_path / "out")).severity is QcSeverity.INFO


@pytest.mark.parametrize(
    ("options", "match"),
    [
        ("-Z 1.5", "explicit `-E`"),
        ("-E 1e-3 -Z 1.5 -T 30", "-T"),
        ("-E 1e-3 -Z 1.5 --cut_ga", "--cut_ga"),
        ("-E 1e-3 -Z 1.5 --max", "--max"),
        ("-E 1e-3 -Z 1.5 --watson", "--watson"),
    ],
)
def test_a_scan_run_with_options_the_entrypoint_does_not_pass_raises(tmp_path, options, match):
    """The counts assume the scan ran with the entrypoint's options; a table from any other
    option set, or without `-E`, is refused rather than reasoned about."""
    header = f"# Option settings: nhmmer -o /dev/null --tblout h.tbl {options} m.hmm s.fa"
    inputs = _inputs(tmp_path, [_hit(1, _BACTERIA_SSU, 1, 150)], {1: _READ_LEN}, header=header)
    with pytest.raises(ValueError, match=match):
        _run(inputs, tmp_path / "out")


def test_a_scan_with_another_model_raises(tmp_path):
    model = _MODEL | {"model_sha256": "0" * 64}
    inputs = _inputs(tmp_path, [], {1: _READ_LEN}, model=model)
    with pytest.raises(ValueError, match="model sha256"):
        _run(inputs, tmp_path / "out")


@pytest.mark.parametrize("version", ["HMMER 3.3.2 (Nov 2020)", "HMMER 3.40 (Aug 2030)", ""])
def test_a_scan_with_another_hmmer_version_raises(tmp_path, version):
    inputs = _inputs(tmp_path, [], {1: _READ_LEN}, model=_MODEL | {"hmmer_version": version})
    with pytest.raises(ValueError, match="HMMER 3.4"):
        _run(inputs, tmp_path / "out")


def test_an_unregistered_protocol_fails_before_any_input_is_read(tmp_path):
    inputs = _inputs(tmp_path, [], {1: _READ_LEN}, protocol="made_up_protocol")
    inputs.marker_hits.unlink()
    with pytest.raises(ValueError, match="made_up_protocol"):
        _run(inputs, tmp_path / "out")
