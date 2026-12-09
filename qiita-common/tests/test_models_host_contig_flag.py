"""Request models for flagging host contigs, repointing a host-filter profile, and
minting a mask's successor."""

import uuid

import pytest
from pydantic import ValidationError

from qiita_common.auth_constants import MAX_REASON_LENGTH
from qiita_common.models import (
    MAX_HOST_CONTIG_FLAG_TARGETS,
    MAX_HOST_CONTIG_MASK_INTERVALS,
    HostContigFlagCreateRequest,
    HostContigTargets,
    HostFilterProfileRepointRequest,
    MaskDefinitionSuccessorRequest,
)


def test_flag_request_accepts_accessions_with_pangenome_separators():
    req = HostContigFlagCreateRequest(
        accessions=["chrEBV", "HG02738#2#JBJXQK010000057.1"], reason="EBV contamination"
    )
    assert req.accessions == ["chrEBV", "HG02738#2#JBJXQK010000057.1"]
    assert req.feature_idxs is None


def test_flag_request_accepts_feature_idxs():
    req = HostContigFlagCreateRequest(feature_idxs=[7, 9], reason="EBV contamination")
    assert req.feature_idxs == [7, 9]


@pytest.mark.parametrize(
    "targets",
    [
        {},
        {"accessions": ["chrEBV"], "feature_idxs": [7]},
    ],
)
def test_flag_request_needs_exactly_one_target_kind(targets):
    with pytest.raises(ValidationError, match="exactly one of"):
        HostContigFlagCreateRequest(**targets, reason="x")


@pytest.mark.parametrize(
    "targets",
    [
        {"accessions": []},
        {"feature_idxs": []},
        {"accessions": ["   "]},
        {"accessions": ["chr EBV"]},
        {"feature_idxs": [0]},
        {"accessions": ["chrEBV", "chrEBV"]},
        {"feature_idxs": [7, 7]},
        {"feature_idxs": list(range(1, MAX_HOST_CONTIG_FLAG_TARGETS + 2))},
    ],
)
def test_flag_request_rejects_bad_targets(targets):
    with pytest.raises(ValidationError):
        HostContigFlagCreateRequest(**targets, reason="x")


@pytest.mark.parametrize(
    "reason", ["", "   ", "x" * (MAX_REASON_LENGTH + 1)], ids=["empty", "blank", "too-long"]
)
def test_flag_request_bounds_reason(reason):
    with pytest.raises(ValidationError):
        HostContigFlagCreateRequest(accessions=["chrEBV"], reason=reason)


def test_flag_request_forbids_unknown_fields():
    with pytest.raises(ValidationError):
        HostContigFlagCreateRequest(accessions=["chrEBV"], reason="x", reference_idx=1)


def test_repoint_request_tells_an_omitted_minimap2_from_a_null_one():
    """Omitted keeps stage 2, null drops it: the route reads which from
    `model_fields_set`, so the two must stay distinguishable."""
    kept = HostFilterProfileRepointRequest(rype_reference_idx=5, reason="EBV-clean rebuild")
    assert "minimap2_reference_idx" not in kept.model_fields_set

    cleared = HostFilterProfileRepointRequest(
        rype_reference_idx=5, minimap2_reference_idx=None, reason="EBV-clean rebuild"
    )
    assert "minimap2_reference_idx" in cleared.model_fields_set
    assert cleared.minimap2_reference_idx is None

    named = HostFilterProfileRepointRequest(
        rype_reference_idx=5, minimap2_reference_idx=6, reason="EBV-clean rebuild"
    )
    assert named.minimap2_reference_idx == 6


@pytest.mark.parametrize(
    "body",
    [
        {"rype_reference_idx": 5, "minimap2_reference_idx": None},
        {"rype_reference_idx": 5, "minimap2_reference_idx": None, "reason": "  "},
        {"rype_reference_idx": 0, "minimap2_reference_idx": None, "reason": "x"},
        {"minimap2_reference_idx": None, "reason": "x"},
        {"rype_reference_idx": 5, "reason": "x", "host_term_idx": 1},
        {"rype_reference_idx": None, "reason": "x"},
        {"rype_reference_idx": 5, "reason": None},
        {"rype_reference_idx": 5, "minimap2_reference_idx": 0, "reason": "x"},
        {"rype_reference_idx": 5, "reason": "x" * (MAX_REASON_LENGTH + 1)},
    ],
)
def test_repoint_request_rejects_bad_bodies(body):
    with pytest.raises(ValidationError):
        HostFilterProfileRepointRequest(**body)


def test_flag_request_accepts_targets_at_the_cap():
    req = HostContigFlagCreateRequest(
        feature_idxs=list(range(1, MAX_HOST_CONTIG_FLAG_TARGETS + 1)), reason="x"
    )
    assert len(req.feature_idxs) == MAX_HOST_CONTIG_FLAG_TARGETS


def test_flag_request_bounds_accession_length():
    HostContigFlagCreateRequest(accessions=["a" * 1000], reason="x")
    with pytest.raises(ValidationError):
        HostContigFlagCreateRequest(accessions=["a" * 1001], reason="x")


def test_unflag_targets_take_no_reason():
    """An unflag records who and when; the flag row already says why."""
    assert HostContigTargets(accessions=["chrEBV"]).accessions == ["chrEBV"]
    with pytest.raises(ValidationError):
        HostContigTargets(accessions=["chrEBV"], reason="x")


def test_derive_request_names_the_new_reference():
    from qiita_common.models import ReferenceDeriveRequest

    req = ReferenceDeriveRequest(name="  HPRCr2-hg38  ", version="1.1")
    assert req.name == "HPRCr2-hg38"
    for bad in ({"name": "", "version": "1.1"}, {"name": "x", "version": " "}, {"name": "x"}):
        with pytest.raises(ValidationError):
            ReferenceDeriveRequest(**bad)
    with pytest.raises(ValidationError):
        ReferenceDeriveRequest(name="x", version="1", is_host=False)


@pytest.mark.parametrize(
    "body",
    [
        {"host_filter_profile_idx": 3},
        {"host_rype_reference_idx": 5, "host_minimap2_reference_idx": 6},
        {"host_rype_reference_idx": 5, "host_minimap2_reference_idx": None},
    ],
)
def test_successor_request_takes_a_profile_or_both_references(body):
    assert (
        MaskDefinitionSuccessorRequest.model_validate(body).model_dump(exclude_unset=True) == body
    )


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({}, id="neither"),
        pytest.param({"host_rype_reference_idx": 5}, id="second-stage-left-implied"),
        pytest.param(
            {"host_rype_reference_idx": None, "host_minimap2_reference_idx": 6}, id="no-rype"
        ),
        pytest.param(
            {"host_filter_profile_idx": 3, "host_minimap2_reference_idx": None},
            id="profile-and-reference",
        ),
    ],
)
def test_successor_request_refuses_anything_else(body):
    with pytest.raises(ValidationError):
        MaskDefinitionSuccessorRequest.model_validate(body)


def _sequence(name: str = "HG02738#2#JBJXQK010000057.1", length: int = 1_167_810, **extra) -> dict:
    """One contig named by its sequence, with fresh hashes."""
    return {
        "contig_name": name,
        "sequence_hash": str(uuid.uuid4()),
        "oriented_sequence_hash": str(uuid.uuid4()),
        "sequence_length_bp": length,
        **extra,
    }


def test_flag_request_takes_contigs_by_sequence_whole_or_masked():
    req = HostContigFlagCreateRequest(
        sequences=[
            _sequence("GRCh38#0#chrEBV", 171_823),
            _sequence(mask_intervals=[{"start_bp": 292, "stop_bp": 23_647}]),
        ],
        reason="EBV",
    )
    whole, masked = req.sequences
    assert whole.mask_intervals is None
    assert [(i.start_bp, i.stop_bp) for i in masked.mask_intervals] == [(292, 23_647)]


def test_flag_request_sorts_a_contigs_mask_intervals():
    req = HostContigFlagCreateRequest(
        sequences=[
            _sequence(
                length=100,
                mask_intervals=[{"start_bp": 50, "stop_bp": 60}, {"start_bp": 0, "stop_bp": 50}],
            )
        ],
        reason="EBV",
    )
    assert [(i.start_bp, i.stop_bp) for i in req.sequences[0].mask_intervals] == [
        (0, 50),
        (50, 60),
    ]


def test_flag_request_takes_one_target_kind_with_sequences():
    with pytest.raises(ValidationError, match="exactly one of"):
        HostContigFlagCreateRequest(feature_idxs=[7], sequences=[_sequence()], reason="x")


@pytest.mark.parametrize(
    ("intervals", "match"),
    [
        ([{"start_bp": 20, "stop_bp": 20}], "is empty"),
        ([{"start_bp": -1, "stop_bp": 20}], "greater than or equal"),
        ([{"start_bp": 0, "stop_bp": 30}, {"start_bp": 20, "stop_bp": 40}], "overlap"),
        ([{"start_bp": 90, "stop_bp": 101}], "passes its end"),
        ([{"start_bp": 0, "stop_bp": 60}, {"start_bp": 60, "stop_bp": 100}], "whole contig"),
        ([], "at least 1"),
    ],
    ids=["empty", "negative", "overlap", "past-the-end", "whole", "none"],
)
def test_flag_request_refuses_intervals_that_do_not_fit(intervals, match):
    length = 100
    with pytest.raises(ValidationError, match=match):
        HostContigFlagCreateRequest(
            sequences=[_sequence(length=length, mask_intervals=intervals)], reason="x"
        )


@pytest.mark.parametrize(
    "sequences",
    [
        [_sequence("chrEBV"), _sequence("chrEBV")],
        [
            _sequence("a", sequence_hash="00000000-0000-0000-0000-000000000001"),
            _sequence("b", sequence_hash="00000000-0000-0000-0000-000000000001"),
        ],
        [_sequence(sequence_length_bp=0)],
        [_sequence(name="chr EBV")],
    ],
    ids=["repeated-name", "repeated-hash", "zero-length", "whitespace-name"],
)
def test_flag_request_refuses_bad_sequences(sequences):
    with pytest.raises(ValidationError):
        HostContigFlagCreateRequest(sequences=sequences, reason="x")


def test_flag_request_bounds_the_intervals_it_carries_in_all():
    """The cap is on the request, not one contig, so many contigs cannot multiply it."""

    def _many(n: int) -> list[dict]:
        return [{"start_bp": 2 * i, "stop_bp": 2 * i + 1} for i in range(n)]

    half = MAX_HOST_CONTIG_MASK_INTERVALS // 2
    length = 4 * MAX_HOST_CONTIG_MASK_INTERVALS
    at_cap = [
        _sequence("a", length, mask_intervals=_many(half)),
        _sequence("b", length, mask_intervals=_many(MAX_HOST_CONTIG_MASK_INTERVALS - half)),
    ]
    HostContigFlagCreateRequest(sequences=at_cap, reason="x")
    over = [*at_cap, _sequence("c", length, mask_intervals=_many(1))]
    with pytest.raises(ValidationError, match="mask intervals in one request"):
        HostContigFlagCreateRequest(sequences=over, reason="x")
