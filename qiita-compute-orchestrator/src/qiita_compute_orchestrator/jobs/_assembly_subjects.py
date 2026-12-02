"""Which contigs of an assembly run are subjects: the rule gene calling and placement
share.

A subject is a refined bin (MAG), a circular contig (LCG), or an unbinned contig at or
above `MIN_RESIDUE_LENGTH_BP` that no refined bin claims. These are the subjects CheckM
scores (`checkm.sh`). An unbinned contig a bin claims is a contig of that MAG, not a
subject of its own.

`assembly_membership` (Postgres and lake) already holds the unbinned rows reduced to
the contigs no bin claims (`assembly_hash`), so over membership the rule is
`subject_contig_predicate`. A job that reads the step FASTAs instead (gene_call) still
has to drop the claimed contigs itself.
"""

from __future__ import annotations

from qiita_common.assembly_constants import KIND_LCG, KIND_MAG, KIND_UNBINNED

# The shortest unbinned contig CheckM scores. `residue_split.py` owns the value and why
# (it runs in the CheckM container and cannot import this package); a test pins the two
# equal, since a contig scored by one and not called or placed by the others is a
# subject CheckM sees and they do not.
MIN_RESIDUE_LENGTH_BP = 300_000


def subject_contig_predicate(kind: str, length: str) -> str:
    """A SQL boolean over a membership row's `kind` column and its contig's length
    column (both SQL expressions): whether the contig belongs to a subject. Assumes
    the unbinned rows hold only contigs no bin claims, as membership does."""
    return (
        f"({kind} IN ('{KIND_MAG}', '{KIND_LCG}')"
        f" OR ({kind} = '{KIND_UNBINNED}' AND {length} >= {MIN_RESIDUE_LENGTH_BP}))"
    )
