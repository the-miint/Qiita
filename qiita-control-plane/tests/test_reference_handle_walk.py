"""The shared reference walk, split into collect and substitute. The CLI's use of
it, with its lookups, is tested in tests/cli/test__reference_handle.py."""

import pytest

from qiita_control_plane.reference_handle_walk import (
    collect_reference_idxs,
    names_a_reference,
    substitute_reference_handles,
)

_BODY = {
    "work_ticket_idx": 9,
    "scope_target": {"kind": "reference", "reference_idx": 5},
    "action_context": {
        "host_rype_reference_idx": 5,
        "host_minimap2_reference_idx": None,
        "source_reference_idx": 6,
        "mask_idx": 3,
        "label_reference_idx": "not an id",
    },
    "rows": [{"reference_idx": 7, "name": "wol", "version": "3"}, {"other_reference_idx": 8}],
}


def test_collect_finds_every_id_once_and_skips_a_reference_rows_own():
    assert collect_reference_idxs(_BODY) == {5, 6, 8}


def test_collect_of_a_body_without_references_is_empty():
    assert collect_reference_idxs({"preference_idx": 3, "items": [1, "x", None]}) == set()


def test_substitute_writes_each_handle_and_drops_a_reference_rows_idx():
    handles = {5: {"name": "GRCh38", "version": "p14"}, 6: None, 8: "(lookup failed)"}
    assert substitute_reference_handles(_BODY, handles) == {
        "work_ticket_idx": 9,
        "scope_target": {"kind": "reference", "reference": {"name": "GRCh38", "version": "p14"}},
        "action_context": {
            "host_rype_reference": {"name": "GRCh38", "version": "p14"},
            "host_minimap2_reference": None,
            "source_reference": None,
            "mask_idx": 3,
            "label_reference_idx": "not an id",
        },
        "rows": [{"name": "wol", "version": "3"}, {"other_reference": "(lookup failed)"}],
    }


def test_substitute_raises_for_an_id_the_caller_did_not_resolve():
    with pytest.raises(KeyError):
        substitute_reference_handles({"reference_idx": 5}, {})


def test_collect_then_substitute_covers_every_id():
    """What collect returns is exactly what substitute looks up."""
    looked_up: list[int] = []

    class Recording(dict):
        def __getitem__(self, key):
            looked_up.append(key)
            return {"name": f"r{key}", "version": "1"}

    idxs = collect_reference_idxs(_BODY)
    substitute_reference_handles(_BODY, Recording({idx: None for idx in idxs}))
    assert set(looked_up) == idxs


@pytest.mark.parametrize(
    ("key", "expected"),
    [("reference", True), ("host_reference", True), ("preference", False), ("referenced", False)],
)
def test_names_a_reference(key, expected):
    assert names_a_reference(key) is expected
