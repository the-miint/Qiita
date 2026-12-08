"""The live data plane's refusals of the DoActions whose routes map a refusal to 502
carry the server-status marker that `data_plane_refusal` keys on
(`qiita_common.data_plane_errors.is_data_plane_status`), so they reach the route as
`DataPlaneRefused` rather than as a raw Arrow error, a 500.

`sync_feature_genome` is refused on a `dest` outside the scratch root. Neither
`current_placement_runs` nor `mint_phylogeny_edge_id` refuses a well-formed payload;
each is refused here on a token minted for another action, the check every DoAction
shares (`verify_action_payload`). The lake-genome fill's refusal is asserted where its
backfill runs against the live data plane.
"""

import pyarrow.flight as flight
import pytest
from qiita_common.api_paths import LOOPBACK_HOST
from qiita_common.data_plane_errors import is_data_plane_status
from qiita_control_plane.actions.library import (
    CURRENT_PLACEMENT_RUNS_ACTION,
    MINT_PHYLOGENY_EDGE_ID_ACTION,
    SYNC_FEATURE_GENOME_ACTION,
    DataPlaneRefused,
    _do_action,
    data_plane_refusal,
)
from qiita_control_plane.auth.tickets import sign_action

# (the header's action, the action the token is minted for, the payload)
_REFUSED = {
    "sync_feature_genome-dest": (
        SYNC_FEATURE_GENOME_ACTION,
        SYNC_FEATURE_GENOME_ACTION,
        {"dest": "/not/under/the/scratch/root.parquet"},
    ),
    "current_placement_runs-mismatch": (
        CURRENT_PLACEMENT_RUNS_ACTION,
        MINT_PHYLOGENY_EDGE_ID_ACTION,
        {"processing_idxs": [1]},
    ),
    "mint_phylogeny_edge_id-mismatch": (
        MINT_PHYLOGENY_EDGE_ID_ACTION,
        CURRENT_PLACEMENT_RUNS_ACTION,
        {"reference_idx": 1},
    ),
}


@pytest.mark.parametrize("case", sorted(_REFUSED))
def test_a_refusal_carries_the_server_status_marker(data_plane, signing_key, case):
    header, minted_for, payload = _REFUSED[case]
    url = f"grpc://{LOOPBACK_HOST}:{data_plane['port']}"
    token = sign_action(action=minted_for, payload=payload, secret=signing_key)

    with pytest.raises(DataPlaneRefused) as refused:
        with data_plane_refusal(header):
            _do_action(header, url, token)

    cause = refused.value.__cause__
    assert not isinstance(cause, flight.FlightError), repr(cause)
    assert is_data_plane_status(cause), str(cause)
