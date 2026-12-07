"""Test support for the control plane's data-plane Flight calls: how a busy refusal
reaches pyarrow, and a Flight client stand-in that raises it."""

# How a busy data plane reaches this layer. The data plane refuses a request it has
# no free DuckLake connection for with gRPC RESOURCE_EXHAUSTED; this string is what
# a pyarrow client raised for that status in a probe (pyarrow 23.0.1, grpcio 1.80.0,
# a generic gRPC server answering RESOURCE_EXHAUSTED, with gRPC UNAVAILABLE as the
# control). pyarrow surfaces this status as `ArrowInvalid`, a ValueError rather than
# a FlightError.
REAL_BUSY_REFUSAL = (
    "gRPC returned resource exhausted error, with message: data plane busy: all 8 "
    "DuckLake connections are in use; retry. gRPC client debug context: "
    "UNKNOWN:Error received from peer ipv4:127.0.0.1:50051 {grpc_status:8, "
    'grpc_message:"data plane busy: all 8 DuckLake connections are in use; retry"}. '
    "Client context: IOError: Server never sent a data message."
)


def flight_client_raising(exc: BaseException) -> type:
    """A `pyarrow.flight.FlightClient` stand-in whose `do_action` raises `exc`, for
    patching below the action library so its own error handling runs."""

    class _Client:
        def __init__(self, url):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def do_action(self, action, options=None):
            raise exc

    return _Client


def fake_bin_quality(monkeypatch, *, data_plane_url: str | None = None) -> dict:
    """Replace `denovo_genome_quality`'s `bin_quality` DoGet with rows from the
    returned state, and record each signed ticket's table and filter.

    The join reads three stream columns (`genome_idx`, `completeness`,
    `contamination`); the rows also carry `prep_sample_idx`, `kind`, `bin_id`,
    `marker_lineage` and `strain_heterogeneity`, so the stand-in is not narrower than
    the real stream: the join projects to the score columns, and a stand-in carrying
    only those would pass whether or not it did.

    Set `state["rows"]` to `(prep_sample_idx, genome_idx, completeness,
    contamination)` tuples (`genome_idx` None for a row loaded before the column
    existed), or `state["error"]` to an exception the DoGet raises.
    `state["filters"]` collects `(table, filter)` per `sign_ticket` call. With
    `data_plane_url`, a DoGet at any other URL fails the test.
    """
    import pyarrow as pa

    from .. import denovo_genome_quality

    state: dict = {"rows": [], "filters": [], "error": None}

    def _fake_do_get(url, ticket_bytes):
        if data_plane_url is not None:
            assert url == data_plane_url
        if state["error"] is not None:
            raise state["error"]
        rows = state["rows"]
        return pa.table(
            {
                "prep_sample_idx": pa.array([r[0] for r in rows], pa.int64()),
                "kind": pa.array(["MAG"] * len(rows), pa.string()),
                "bin_id": pa.array(["bin.1"] * len(rows), pa.string()),
                "completeness": pa.array([r[2] for r in rows], pa.float64()),
                "contamination": pa.array([r[3] for r in rows], pa.float64()),
                "marker_lineage": pa.array([None] * len(rows), pa.string()),
                "strain_heterogeneity": pa.array([None] * len(rows), pa.float64()),
                "genome_idx": pa.array([r[1] for r in rows], pa.int64()),
            }
        )

    real_sign = denovo_genome_quality.sign_ticket

    def _recording_sign(**kwargs):
        state["filters"].append((kwargs["table"], kwargs["filter"]))
        return real_sign(**kwargs)

    monkeypatch.setattr(denovo_genome_quality, "do_get_bin_quality", _fake_do_get)
    monkeypatch.setattr(denovo_genome_quality, "sign_ticket", _recording_sign)
    return state


def fake_placement(monkeypatch) -> dict:
    """Replace `denovo_placement`'s data-plane reads with the returned state.

    `state["build"]` is the active krepp build's `reference_index_idx` (None: the
    reference has none). `state["stale"]` is `(prep_sample_idx, processing_idx)` runs
    the DoAction reports stale. `state["rows"]` is `(prep_sample_idx, processing_idx,
    genome_idx, edge_num, like_weight_ratio, distal_length, pendant_length)` tuples the
    selected-placement DoGet streams, in `PLACEMENT_GENOME_SELECTED_COLUMNS` order;
    `state["error"]` an exception the DoGet raises. `state["filters"]` collects
    `(table, filter)` per `sign_ticket` call, `state["runs_asked"]` the placements each
    DoAction call named, and `state["calls"]` the two reads in order (`rows`, `runs`).
    """
    import json

    import pyarrow as pa
    from qiita_common.models import PlacementRunKey
    from qiita_common.placement_constants import PLACEMENT_GENOME_SELECTED_COLUMNS

    from .. import denovo_placement

    state: dict = {
        "build": None,
        "stale": [],
        "rows": [],
        "error": None,
        "filters": [],
        "runs_asked": [],
        "calls": [],
    }

    async def _fake_build(pool, reference_idx):
        if state["build"] is None:
            return None
        return {"reference_index_idx": state["build"], "reference_idx": reference_idx}

    async def _fake_runs(*, processing_idxs, signing_key, data_plane_url):
        state["runs_asked"].append(list(processing_idxs))
        state["calls"].append("runs")
        stale = [
            PlacementRunKey(prep_sample_idx=ps, processing_idx=p, assembly_processing_idx=0)
            for ps, p in state["stale"]
        ]
        return json.dumps({"runs": [], "stale_runs": [r.model_dump() for r in stale]}).encode()

    def _fake_do_get(url, ticket_bytes):
        state["calls"].append("rows")
        if state["error"] is not None:
            raise state["error"]
        types = [pa.int64()] * 4 + [pa.float64()] * 3
        return pa.table(
            {
                name: pa.array([r[i] for r in state["rows"]], types[i])
                for i, name in enumerate(PLACEMENT_GENOME_SELECTED_COLUMNS)
            }
        )

    real_sign = denovo_placement.sign_ticket

    def _recording_sign(**kwargs):
        state["filters"].append((kwargs["table"], kwargs["filter"]))
        return real_sign(**kwargs)

    monkeypatch.setattr(denovo_placement, "active_krepp_build", _fake_build)
    monkeypatch.setattr(denovo_placement, "placement_runs_answer", _fake_runs)
    monkeypatch.setattr(denovo_placement, "do_get_placement", _fake_do_get)
    monkeypatch.setattr(denovo_placement, "sign_ticket", _recording_sign)
    return state
