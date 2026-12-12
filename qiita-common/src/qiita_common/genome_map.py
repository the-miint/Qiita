"""The check a streamed reference genome map is held to.

`POST /reference/{reference_idx}/genome-map/doget` answers a ticket for the data
plane's `reference_genome_map` surface with the pair count and checksum Postgres holds
(`ReferenceGenomeMapTicketResponse`). The surface reads the lake's `feature_genome`
mirror, so a reader compares what it streamed against those two: a map short by a pair
would leave that feature in no genome. The count alone passes a relink of a feature to
another genome; the checksum, `sum(feature_idx * genome_idx)`, moves with it.
"""

from __future__ import annotations

from qiita_common.models.reference import ReferenceGenomeMapTicketResponse

# The DuckLake surface the genome-map ticket route signs; the data plane's
# `ALLOWED_TABLES` names it too.
REFERENCE_GENOME_MAP_TABLE = "reference_genome_map"


def fingerprint_sql(relation: str, *, feature: str, genome: str) -> str:
    """`(pair count, checksum)` of `relation`'s `(feature, genome)` columns, in the form
    the ticket route answers them. HUGEINT, because the sum passes 2**63 on a large
    reference."""
    return f"SELECT count(*), coalesce(sum({feature}::HUGEINT * {genome}), 0) FROM {relation}"


def mismatch(minted: ReferenceGenomeMapTicketResponse, rows: int, checksum: int) -> str | None:
    """None when a streamed map of `rows` pairs with `checksum` is the one the route
    answered for; else what differs, as a clause ("listed 3 … where the reference has
    4")."""
    if rows != minted.pair_count:
        return (
            f"listed {rows} feature-to-genome link(s) where the reference has {minted.pair_count}"
        )
    if checksum != int(minted.pair_checksum):
        return f"differs from the reference's {rows} feature-to-genome link(s)"
    return None
