"""The de novo arm's per-genome CheckM scores, matched to the genomes of one assembly
run's genome map: the SQL that matches them and the refusal for a genome left
unscored. Shared by the server-side resolver
(`qiita_control_plane.denovo_genome_quality`) and the client build
(`qiita feature-table build`), so both gate on the same rows and refuse with the
same words.
"""

from .assembly_constants import BIN_QUALITY_GENOME_KEY, BIN_QUALITY_SCORE_COLUMNS


def genome_quality_join_sql(genomes: str, quality: str) -> str:
    """`genomes` (`prep_sample_idx, genome_idx`) LEFT JOIN `quality` (`bin_quality`
    rows) on `BIN_QUALITY_GENOME_KEY`, projecting `prep_sample_idx, genome_idx` and
    `BIN_QUALITY_SCORE_COLUMNS`. LEFT from the genome side, so an unscored genome is a
    row with NULL scores rather than a missing row (`genome_quality_unscored_sql`
    counts them)."""
    key = BIN_QUALITY_GENOME_KEY
    scores = ", ".join(f"q.{c}" for c in BIN_QUALITY_SCORE_COLUMNS)
    return (
        f"SELECT g.prep_sample_idx, g.{key}, {scores} "
        f"FROM {genomes} g LEFT JOIN {quality} q ON q.{key} = g.{key}"
    )


def genome_quality_unscored_sql(joined: str) -> str:
    """Per prep_sample, how many rows of `joined` (`genome_quality_join_sql`'s shape)
    lack a score."""
    missing = " OR ".join(f"{c} IS NULL" for c in BIN_QUALITY_SCORE_COLUMNS)
    return (
        f"SELECT prep_sample_idx, count(*) FROM {joined} WHERE {missing} GROUP BY prep_sample_idx"
    )


def genome_quality_keyless_sql(quality: str) -> str:
    """How many `quality` rows carry no `BIN_QUALITY_GENOME_KEY`, and so match no
    genome."""
    return f"SELECT count(*) FROM {quality} WHERE {BIN_QUALITY_GENOME_KEY} IS NULL"


def unscored_genome_detail(
    unscored: dict[int, int], keyless_rows: int, *, processing_idx: int, max_reported: int
) -> str:
    """The refusal for a run whose MAG/LCG genomes lack a CheckM score.

    Refused rather than served: the gate's predicate is the positive form, so a
    genome with no usable score is excluded at every bound including the most
    permissive one, and the omission shows up as a class missing from the table
    rather than as an error.

    Two causes, which one run can carry together, so the message names the
    backfill whenever the rows show keyless ones and the rerun always:

    * **Rows with no `genome_idx`.** `bin_quality` gained the column after runs had
      been loaded; `qiita-admin backfill assembly-gene-call`, which an operator runs on
      the host, rewrites such a run's rows with it. It skips a deprecated run and
      lists as residue one whose step outputs are gone, and either keeps its keyless
      rows. The keyless rows cannot say which genome each scored, so the message does
      not split the count.
    * **No row at all.** `checkm.sh` scored only the refined bins until circular
      genomes were added on 2026-09-01, while membership wrote every class, so a run
      at a version predating that carries MAG/LCG genomes with no `bin_quality` row.
      Every enabled version now scores all three classes.
    """
    listed = sorted(unscored.items())[:max_reported]
    message = (
        f"{len(unscored)} prep_sample(s) of assembly run {processing_idx} have "
        f"MAG/LCG genomes with no usable CheckM score, so a "
        f"completeness/contamination gate would drop those genomes without "
        f"reporting them: {listed}."
    )
    if keyless_rows:
        message += (
            f" {keyless_rows} of the run's CheckM rows were loaded before each "
            f"row recorded its genome. An operator can rewrite them by running the "
            f"assembly-gene-call backfill on the host (`qiita-admin` is host-side, so "
            f"it is not something this caller can run); a deprecated run, or one whose "
            f"step outputs are gone, keeps them. A genome still unscored after the "
            f"backfill was not scored by CheckM."
        )
    return message + (
        " CheckM runs only as a step of the assembly workflow, so nothing scores an "
        "existing run's bins: use the superseding run if there is one, or assemble "
        "again at the enabled version."
    )
