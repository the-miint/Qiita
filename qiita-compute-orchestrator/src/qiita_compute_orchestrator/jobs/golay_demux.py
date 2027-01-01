"""Golay-barcode demux of a pool's multiplexed 16S run into the DuckLake `read`
table — the amplicon analog of ingest_reads. It reads the pool's multiplexed
I1/R1/R2 FASTQs from one of two sources: a bcl_convert output directory whose dummy
sheet sent every decodable read to Undetermined and emitted the Golay I1 index, or
three FASTQ paths named in the inputs.

Two halves: demux (build the Golay cloud, pair I1 against R1/R2 by record order with
I1 reverse-complemented unless `index_reads_are_rc` is false, assign each read to its
prep_sample, and write each prep_sample's reads to its own intermediate file) and ingest
(mint a sequence_idx range per prep_sample, write its reads as sorted parts). The I1
index keys the record, so R1 and R2 land under the same prep_sample; R2 is persisted as
sequence2/qual2 in `read` (deblur is R1-only, matching the GG2 V4 catalog).

The per-prep_sample mint + sorted write is the shared `read_staging` core `ingest_reads`
and `ingest_ena_reads` use. golay passes `numbered_across_prep_samples=True`: a
prep_sample's intermediate keeps the lane-wide record numbers, so its rows are
renumbered (see `write_read_parts`).
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
import math
import os
import shutil
import stat
from pathlib import Path

from pydantic import BaseModel, model_validator
from qiita_common.actions import (
    GOLAY_INDEX_READS_ARE_RC_DEFAULT,
    GOLAY_INDEX_READS_ARE_RC_KEY,
    GOLAY_INDEX_READS_NOT_RC_FLAG,
)
from qiita_common.api_paths import compute_reads_staging_path
from qiita_common.backend_failure import StepNoData
from qiita_common.illumina import GOLAY_BARCODE_LENGTH
from qiita_common.parquet import validate_parquet_path

from ..cp_client import make_cp_client
from ..key_split import split_by_key
from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    fastq_refusal_is_bad_input,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..read_staging import check_durable_start, link_read_parts, write_read_parts
from ..sequence_range_retry import mint_or_reuse_sequence_range

YAML_STEP_NAME = "golay_demux"

_LOG = logging.getLogger(__name__)

# per-prep_sample writes run one at a time, so each gets the full budget. 8 threads, the
# step's whole cpu allocation, for the writes' at-rest compression (see the option-set
# comment in `qiita_common.parquet`; the measurement is on fastq_to_parquet's
# _DUCKDB_THREADS).
_DUCKDB_THREADS = 8
_DUCKDB_FALLBACK_MEMORY_GB = 8

# The demux writes each prep_sample's reads to its own file (`key_split.split_by_key`),
# not one file under `ORDER BY prep_sample_idx`, which ran out of memory at 32M pairs on
# macOS and on Linux; the split finished at 32M on both (one run each). Peak RSS of
# `_run_demux` alone, on DuckDB 2.0.0 at `memory_limit` 2 GB and 8 threads, over
# synthetic lanes of 150-nt read pairs with 12-nt Golay index reads and 476
# prep_samples (2026-12-22), one run each:
#
#   pairs                     platform  ORDER BY prep_sample_idx  this split
#   16M                       macOS     6.1 GiB peak RSS          5.5 GiB
#   32M                       macOS     out of memory             5.8 GiB
#   16M, 90% one prep_sample  macOS     -                         5.5 GiB
#   16M                       Linux     5.2 GiB                   3.9 GiB
#   32M                       Linux     out of memory             4.4 GiB
#   64M                       Linux     -                         6.6 GiB
#   16M, 90% one prep_sample  Linux     -                         4.2 GiB
#
# The split's peak is not below the sort's at every size. A second set of runs (macOS,
# `_run_demux` alone, `memory_limit` 2 GB, 8 threads; the 8M lane had 476 prep_samples
# and 30% of its reads in one; the other lanes' make-up was not recorded) measured
# 4.24 / 5.78 / 6.34 GiB for the split and 5.68 / 6.02 / 5.69 GiB for the sort at
# 2M / 8M / 16M pairs. The split's peak also grows with the lane. Neither was measured
# above 32M pairs on macOS, above 64M on Linux, at the live step's 46 GB DuckDB limit,
# or on the live lane.
#
# The ORDER BY alone (no I1 join, rows read from Parquet) ran out of memory on Linux at
# 48M pairs. DuckDB's `COPY … (PARTITION_BY (prep_sample_idx))` of the
# 90%-one-prep_sample lane ran out of memory on macOS and on Linux went past 7.7 GB
# resident and was killed.
# A `COPY` of the joins into one unsorted Parquet (no ORDER BY) ran out of memory on
# Linux at 64M pairs. What still grows with the lane is the join on
# `sequence_index`, whose build side (EXPLAIN) is the index reads that matched a
# barcode, one row per read; the split does not change it.
#
# `_SPLIT_RESERVE_GB` is held back from DuckDB's limit during the demux for the split.
# With `_SPLIT_BUFFER_BYTES` of 0.5 GB the pyarrow pool (`pa.total_allocated_bytes()`,
# sampled) peaked at 1.9-2.4 GiB in the split's runs in the table, one each; with 2 GB,
# at 6.3 GiB (16M pairs, macOS), so its peak is not the buffer alone. In the second set,
# `pa.default_memory_pool().max_memory()` was 1.31 GiB in two runs at 2M pairs (476
# prep_samples, 60% in one); the pool was not recorded in its other runs.
_SPLIT_RESERVE_GB = 4
_SPLIT_BUFFER_BYTES = 500_000_000
# Rows per record batch read from the demux join (about 170 MB of the pairs above). A
# batch holds reads of every prep_sample, in no fixed order (`preserve_insertion_order`
# is off); the split writes one slice per prep_sample in it, and `write_read_parts`
# renumbers each prep_sample's reads by `sequence_index`.
_SPLIT_BATCH_ROWS = 262_144

# extended binary Golay [24,12,8], the EMP 16S barcode code. a 12-nt barcode is
# 24 bits at 2 bits/nt (A=11 C=00 T=10 G=01), so one base substitution is 1 or 2
# bit-errors (A<->C and G<->T flip both bits); the 4096 codewords are the valid
# barcodes. `errors` is bit-distance to the nearest codeword; the code's minimum
# distance of 8 makes <=3 correctable and >=4 ambiguous (Hamady & Knight 2009,
# Genome Research 19:1141). generated in-job from the systematic generator below,
# so no vendored table or fixed operator path.
#
# systematic generator: codeword(m) = (m<<12) | parity(m); the parity basis was
# extracted from the code itself.
_GOLAY_PARITY = (
    0b011111111111,
    0b111011100010,
    0b110111000101,
    0b101110001011,
    0b111100010110,
    0b111000101101,
    0b110001011011,
    0b100010110111,
    0b100101101110,
    0b101011011100,
    0b110110111000,
    0b101101110001,
)
_BITS_TO_NT = ("C", "G", "T", "A")  # 2-bit value: 00->C 01->G 10->T 11->A
_MAX_CORRECTABLE = 3  # errors>=4 are ambiguous, never joined

# Index reads the orientation check counts (`_check_index_orientation`), a bound on
# its cost, not a measured optimum. On the first 200,000 index reads of two legacy AGP
# runs, one in each orientation, exact matches to the run's roster were 139,763 against
# 1 and 77,792 against 3 (2026-12-16). On the first 3,000,000 I1 records of one of them
# (distinct reads; this job's `apply_duckdb_settings`, so `preserve_insertion_order`
# off, at 8 threads and `memory_limit` 2 GB; DuckDB 2.0.0, macOS, 2026-12-22), exact
# matches with a roster in the wrong orientation were 3 against 685,350 in each of five
# runs, taking 0.31-0.34 s; with the head ordered by `sequence_index` the same counts
# took 1.02-1.09 s, so the head is unordered. Counted through `golay_codes` at the
# default threshold, as the check does (2026-12-23), the same reads gave 728,728 in
# codeword orientation against 25,529, in each of three runs, in 0.27-0.29 s.
_ORIENTATION_CHECK_READS = 1_000_000
# Index reads decoding to a roster barcode in the other orientation below which the
# check does not refuse, so a few stray reads cannot fail a small pool; a choice, not a
# measured threshold.
_ORIENTATION_REFUSAL_MIN_MATCHES = 100


def _golay_codeword(message: int) -> int:
    """the 24-bit codeword for a 12-bit message (systematic)."""
    parity = 0
    for i in range(12):
        if message & (1 << (11 - i)):
            parity ^= _GOLAY_PARITY[i]
    return (message << 12) | parity


def _bits_to_dna(word: int) -> str:
    """a 24-bit word to its 12-nt barcode (2 bits/nt)."""
    return "".join(_BITS_TO_NT[(word >> (2 * (11 - p))) & 0b11] for p in range(12))


# A 12-bit half-word to its 6 nt, so the cloud below encodes a word with two
# lookups instead of twelve.
_HALF_TO_DNA = tuple(_bits_to_dna(half)[6:] for half in range(1 << 12))


def _golay_cloud_rows(max_errors: int) -> list[tuple[str, str, int]]:
    """(raw, corrected, errors) for every codeword and its neighbors within
    `max_errors` flips. neighbors are unique for max_errors<=3, so no dedup.
    radius 1 is 102,400 rows; radius 3 is 9,523,200."""
    flips = [
        (k, sum(1 << bit for bit in combo))
        for k in range(max_errors + 1)
        for combo in itertools.combinations(range(24), k)
    ]
    rows: list[tuple[str, str, int]] = []
    for message in range(4096):
        codeword = _golay_codeword(message)
        corrected = _HALF_TO_DNA[codeword >> 12] + _HALF_TO_DNA[codeword & 0xFFF]
        rows.extend(
            (_HALF_TO_DNA[word >> 12] + _HALF_TO_DNA[word & 0xFFF], corrected, k)
            for k, word in ((k, codeword ^ mask) for k, mask in flips)
        )
    return rows


def _correctable_radius(threshold: float) -> int:
    """largest error count below `threshold`, capped at _MAX_CORRECTABLE."""
    below = math.ceil(threshold) - 1 if float(threshold).is_integer() else math.floor(threshold)
    return max(0, min(_MAX_CORRECTABLE, below))


def _build_golay_cloud(conn, max_errors: int) -> None:
    """build the `golay_cloud(raw, corrected, errors)` table the demux joins."""
    import pyarrow as pa  # noqa: PLC0415

    rows = _golay_cloud_rows(max_errors)
    src = pa.table(
        {
            "raw": pa.array([r[0] for r in rows], pa.string()),
            "corrected": pa.array([r[1] for r in rows], pa.string()),
            "errors": pa.array([r[2] for r in rows], pa.int32()),
        }
    )
    conn.register("_golay_cloud_src", src)
    conn.execute("CREATE OR REPLACE TABLE golay_cloud AS SELECT * FROM _golay_cloud_src")
    conn.unregister("_golay_cloud_src")


class Inputs(BaseModel):
    """input contract for golay_demux.

    The pool's multiplexed reads come one of two ways, exactly one per ticket:
    convert_dir: the bcl_convert step's output dir, holding the pool's Undetermined
        I1/R1/R2 FASTQs (no per-prep_sample demux happened upstream — the dummy sheet
        sent every decodable read to Undetermined and emitted the Golay I1 index).
    index_reads_path / forward_reads_path / reverse_reads_path: the same three
        files named directly, for a run whose multiplexed FASTQs already exist and
        have no BCL folder (a run carried over from legacy Qiita). reverse is
        optional, as R2 is in convert_dir.
    barcode_map: runner-staged roster (prep_sample_idx, barcode, barcodes_are_rc);
        the RC flag is per-prep_sample provenance.
    index_reads_are_rc: whether the run's I1 reads are the reverse complement of the
        Golay codeword. True (the default) reverse-complements each I1 read before it
        is matched; False matches it as read, for a run whose I1 reads are the
        codeword itself (some legacy Qiita runs). A property of the run, so one value
        per ticket; the roster's `barcodes_are_rc` cannot express it, because it
        changes only the barcode side and the barcode side must be a codeword.
    golay_error_threshold: a read is assigned when its index read's barcode is
        fewer Golay bit-errors than this from a roster barcode (the `golay_codes`
        filter in `_run_demux`); it also bounds the decode cloud's radius. the
        default reaches `_MAX_CORRECTABLE`. it is the value a ticket that
        omits the threshold runs with: the runner passes the threshold only when
        the ticket sets it.
    reads_staging_root: scratch root for the durable per-prep_sample copies.
    """

    convert_dir: Path | None = None
    index_reads_path: Path | None = None
    forward_reads_path: Path | None = None
    reverse_reads_path: Path | None = None
    barcode_map: Path
    golay_error_threshold: float = 3.5
    index_reads_are_rc: bool = GOLAY_INDEX_READS_ARE_RC_DEFAULT
    reads_staging_root: Path
    sequenced_pool_idx: int
    sequencing_run_idx: int
    work_ticket_idx: int

    @model_validator(mode="after")
    def one_read_source(self) -> Inputs:
        named = (
            self.index_reads_path is not None
            or self.forward_reads_path is not None
            or self.reverse_reads_path is not None
        )
        if self.convert_dir is not None and named:
            raise ValueError("give convert_dir or the read paths, not both")
        if self.convert_dir is None:
            if self.index_reads_path is None or self.forward_reads_path is None:
                raise ValueError(
                    "without convert_dir, index_reads_path and forward_reads_path are required"
                )
        return self


class _MultiplexedReads(BaseModel):
    """The pool's multiplexed I1/R1/R2 FASTQs: bcl_convert's Undetermined output, or
    the paths named in the inputs."""

    index_reads_path: Path
    forward_reads_path: Path
    reverse_reads_path: Path | None = None


def _find_undetermined(convert_dir: Path) -> _MultiplexedReads:
    """Locate the Undetermined I1/R1/R2 FASTQs in a bcl_convert output dir.

    Requires exactly one I1 and one R1 (single-lane MiSeq Rapid 16S); a multi-lane
    run would need per-lane concatenation, which is not supported here, so it fails
    loud rather than silently reading one lane. R2 is optional but, if present,
    must also be single.
    """

    def one(tag: str, *, required: bool) -> Path | None:
        hits = sorted(convert_dir.glob(f"Undetermined_S*_{tag}_*.fastq.gz"))
        if len(hits) == 1:
            return hits[0]
        if not hits and not required:
            return None
        raise ValueError(
            f"expected exactly one Undetermined {tag} FASTQ in {convert_dir}, found {len(hits)}"
        )

    return _MultiplexedReads(
        index_reads_path=one("I1", required=True),
        forward_reads_path=one("R1", required=True),
        reverse_reads_path=one("R2", required=False),
    )


def _run_demux(
    inputs: Inputs,
    reads: _MultiplexedReads,
    demuxed_dir: Path,
    duckdb_tmp: Path,
    *,
    memory_gb: int,
) -> list[tuple[int, int]]:
    """demux the FASTQ into `demuxed_dir`, one Parquet file per prep_sample
    (`_prep_sample_file`) holding its reads with their lane-wide `sequence_index`, and
    return (prep_sample_idx, read_count) per prep_sample, ascending; empty if no read
    matched a barcode. A read that matches none is dropped.
    paths are inlined (sanitized); DuckDB rejects bound params in CREATE VIEW/SET."""
    i1 = validate_parquet_path(reads.index_reads_path)
    r1 = validate_parquet_path(reads.forward_reads_path)
    bc = validate_parquet_path(inputs.barcode_map)
    threshold = float(inputs.golay_error_threshold)
    fr_clause = f"read_fastx('{r1}')"
    if reads.reverse_reads_path is not None:
        r2 = validate_parquet_path(reads.reverse_reads_path.resolve())
        fr_clause = f"read_fastx('{r1}', sequence2 := '{r2}')"

    with open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=_DUCKDB_THREADS)
        # build the decode cloud in-job, bounded by the threshold.
        _build_golay_cloud(conn, _correctable_radius(threshold))
        # prep barcodes, upper-cased then RC'd per their flag; expand against the cloud.
        conn.execute(
            "CREATE OR REPLACE VIEW prep_bc AS SELECT prep_sample_idx, "
            "IF(barcodes_are_rc, sequence_dna_reverse_complement(upper(barcode)), upper(barcode)) "
            f"AS barcode FROM read_parquet('{bc}')"
        )
        conn.execute(
            "CREATE OR REPLACE TABLE golay_codes AS "
            "SELECT p.prep_sample_idx, g.raw FROM prep_bc p "
            "JOIN golay_cloud g ON p.barcode = g.corrected "
            f"WHERE g.errors < {threshold}"
        )
        conn.execute("CREATE UNIQUE INDEX gc_idx ON golay_codes(raw)")
        # fail loud on any barcode that decodes to no codeword (a typo, the wrong
        # barcodes_are_rc, or a non-Golay barcode) — else that prep_sample silently drops.
        bad = conn.execute(
            "SELECT prep_sample_idx, barcode FROM prep_bc "
            "WHERE prep_sample_idx NOT IN (SELECT prep_sample_idx FROM golay_codes) "
            "ORDER BY prep_sample_idx"
        ).fetchall()
        if bad:
            named = ", ".join(f"{r[0]}:{r[1]}" for r in bad)
            raise ValueError(f"barcodes decode to no Golay codeword: {named}")
        # The ticket names these FASTQs only without convert_dir; bcl_convert's
        # Undetermined output in convert_dir is not the submitter's input.
        submitted = [
            path
            for path in (reads.index_reads_path, reads.forward_reads_path, reads.reverse_reads_path)
            if path is not None
        ]
        refusal = (
            fastq_refusal_is_bad_input(submitted)
            if inputs.convert_dir is None
            else contextlib.nullcontext()
        )
        with refusal:
            # per-record barcode-length index read, RC'd unless the run's I1 reads are
            # the codeword itself, keyed by record order. The prefix is correct at any
            # length (a shorter I1 just won't match a codeword).
            index_read = f"upper(sequence1[:{GOLAY_BARCODE_LENGTH}])"
            if inputs.index_reads_are_rc:
                index_read = f"sequence_dna_reverse_complement({index_read})"
            conn.execute(
                f"CREATE OR REPLACE VIEW idx_reads AS SELECT sequence_index, {index_read} "
                f"AS index_read FROM read_fastx('{i1}')"
            )
            _check_index_orientation(conn, index_reads_are_rc=inputs.index_reads_are_rc)
            # per-record R1(+R2), keyed by record order (matches I1's order).
            conn.execute(
                "CREATE OR REPLACE VIEW fr_reads AS "
                "SELECT sequence_index, read_id, sequence1, qual1, sequence2, qual2 "
                f"FROM {fr_clause}"
            )
            # I1 and R1 pair positionally; a record-count mismatch means one was filtered
            # independently, which would mis-assign every read past the divergence.
            n_i1, n_fr = conn.execute(
                f"SELECT (SELECT count(*) FROM read_fastx('{i1}')),"
                f" (SELECT count(*) FROM {fr_clause})"
            ).fetchone()
            if n_i1 != n_fr:
                raise ValueError(f"I1 and R1 record counts differ ({n_i1} vs {n_fr})")
            [(n_prep_samples,)] = conn.execute("SELECT count(*) FROM prep_bc").fetchall()
            # assign prep_sample_idx by the Golay match; non-matching reads drop. Each
            # prep_sample's reads go to its own file, so its write reads only them.
            demuxed_dir.mkdir()
            with conn.sql(
                "SELECT gc.prep_sample_idx, fr.sequence_index, fr.read_id, "
                "       fr.sequence1, fr.qual1, fr.sequence2, fr.qual2 "
                "FROM idx_reads ir JOIN golay_codes gc ON gc.raw = ir.index_read "
                "JOIN fr_reads fr USING (sequence_index)"
            ).to_arrow_reader(_SPLIT_BATCH_ROWS) as reader:
                split = split_by_key(
                    reader,
                    "prep_sample_idx",
                    lambda idx: _prep_sample_file(demuxed_dir, idx),
                    max_keys=n_prep_samples,
                    buffer_bytes=_SPLIT_BUFFER_BYTES,
                    keep_key=True,
                )
    return sorted((idx, rows) for idx, (_, rows) in split.items())


def _check_index_orientation(conn, *, index_reads_are_rc: bool) -> None:
    """Refuse a run whose index reads match the roster's barcodes more often in the
    other orientation.

    Counts, over up to `_ORIENTATION_CHECK_READS` index reads, those the demux would
    assign as it matches them (`idx_reads.index_read` in `golay_codes`, the roster's
    barcodes within the error threshold) and those it would assign if each index read
    were reverse-complemented once more, and refuses when the other orientation has more
    and at least `_ORIENTATION_REFUSAL_MIN_MATCHES`. Counting through the same cloud the
    assignment uses keeps a lane whose correctly oriented reads carry correctable errors
    from being judged on its exact matches alone. A wrong orientation does not otherwise
    fail: most reads decode to no barcode, and the few within the correctable distance
    of another prep_sample's barcode are assigned to it. A run that is not refused ends
    `no_data` if nothing is assigned. The refusal names the `qiita submit-golay-demux`
    flag to resubmit with or without."""
    chosen, opposite = conn.execute(
        f"WITH head AS (SELECT index_read FROM idx_reads LIMIT {_ORIENTATION_CHECK_READS}) "
        "SELECT count(a.raw), count(b.raw) FROM head "
        "LEFT JOIN golay_codes a ON a.raw = head.index_read "
        "LEFT JOIN golay_codes b ON b.raw = sequence_dna_reverse_complement(head.index_read)"
    ).fetchone()
    if opposite <= chosen or opposite < _ORIENTATION_REFUSAL_MIN_MATCHES:
        return
    counts = (
        f"index reads match the roster's barcodes in the other orientation: of up to"
        f" {_ORIENTATION_CHECK_READS:,} index reads, {opposite:,} decode to a roster barcode when"
        f" {'not ' if index_reads_are_rc else ''}reverse-complemented and {chosen:,} as"
        " this ticket matches them"
    )
    if index_reads_are_rc:
        fix = (
            f"resubmit with {GOLAY_INDEX_READS_NOT_RC_FLAG} ({GOLAY_INDEX_READS_ARE_RC_KEY} false)"
        )
    else:
        fix = (
            f"resubmit without {GOLAY_INDEX_READS_NOT_RC_FLAG}"
            f" ({GOLAY_INDEX_READS_ARE_RC_KEY} true)"
        )
    raise ValueError(f"{counts}; {fix}")


def _log_cleanup_failure(_function, path, exc: BaseException) -> None:
    """`shutil.rmtree`'s `onexc` for the demux intermediate on a failed step: log what
    could not be removed rather than raise, so the step's own error is not replaced.
    An intermediate that is already gone, or was never made, is not a failure."""
    if isinstance(exc, FileNotFoundError):
        return
    _LOG.warning("could not remove the demux intermediate at %s: %s", path, exc)


def _prep_sample_file(demuxed_dir: Path, prep_sample_idx: int) -> Path:
    """The file `_run_demux` writes a prep_sample's reads to."""
    return demuxed_dir / f"{prep_sample_idx}.parquet"


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """demux the pool's FASTQ and ingest per-prep_sample reads. returns
    {"read_staging_dir": workspace}; StepNoData when no read matches a barcode."""
    workspace = workspace.resolve()
    inputs.barcode_map = inputs.barcode_map.resolve()
    if inputs.convert_dir is not None:
        inputs.convert_dir = inputs.convert_dir.resolve()
        # stat, not is_dir(): see the input check below.
        try:
            mode = inputs.convert_dir.stat().st_mode
        except FileNotFoundError:
            raise FileNotFoundError(
                f"golay_demux convert_dir not found: {inputs.convert_dir}"
            ) from None
        if not stat.S_ISDIR(mode):
            raise ValueError(f"golay_demux convert_dir is not a directory: {inputs.convert_dir}")
        reads = _find_undetermined(inputs.convert_dir)
    else:
        assert inputs.index_reads_path is not None and inputs.forward_reads_path is not None
        reads = _MultiplexedReads(
            index_reads_path=inputs.index_reads_path,
            forward_reads_path=inputs.forward_reads_path,
            reverse_reads_path=inputs.reverse_reads_path,
        )
    reads.index_reads_path = reads.index_reads_path.resolve()
    reads.forward_reads_path = reads.forward_reads_path.resolve()
    required = [reads.index_reads_path, reads.forward_reads_path, inputs.barcode_map]
    if reads.reverse_reads_path is not None:
        reads.reverse_reads_path = reads.reverse_reads_path.resolve()
        required.append(reads.reverse_reads_path)
    for p in required:
        # stat, not exists(): exists() is False when a parent directory may not be
        # searched, which would report a permission problem as a missing file.
        try:
            p.stat()
        except FileNotFoundError:
            raise FileNotFoundError(f"golay_demux input not found: {p}") from None
        # miint raises the same plain `duckdb.Error` when it cannot open a file as when
        # it refuses the input (duckdb-miint#604), so `fastq_refusal_is_bad_input` would
        # report an unreadable file as bad input; it is a permission problem.
        if not os.access(p, os.R_OK):
            raise PermissionError(f"golay_demux input not readable: {p}")

    workspace.mkdir(parents=True, exist_ok=True)
    register_dir = workspace / "read"
    register_dir.mkdir(parents=True, exist_ok=True)
    memory_gb = resolve_duckdb_memory_gb(_DUCKDB_FALLBACK_MEMORY_GB, threads=_DUCKDB_THREADS)
    demux_memory_gb = resolve_duckdb_memory_gb(
        _DUCKDB_FALLBACK_MEMORY_GB, threads=_DUCKDB_THREADS, reserve_gb=_SPLIT_RESERVE_GB
    )

    with duckdb_tmp_dir(workspace) as duckdb_tmp:
        # the demux intermediate is a full read copy; always remove it, including on
        # StepNoData and any mid-loop failure, so failed attempts don't strand it. On
        # a failed step a removal that fails is logged (`_log_cleanup_failure`).
        demuxed = workspace / "_demuxed"
        try:
            counts = _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=demux_memory_gb)
            if not counts:
                raise StepNoData(
                    step_name=YAML_STEP_NAME,
                    reason=f"pool {inputs.sequenced_pool_idx}: no read matched a barcode",
                )
            _LOG.info(
                "demultiplexed %d reads to %d prep_samples",
                sum(count for _, count in counts),
                len(counts),
            )

            async with make_cp_client() as http:
                for n, (prep_sample_idx, count) in enumerate(counts, start=1):
                    durable = compute_reads_staging_path(inputs.reads_staging_root, prep_sample_idx)
                    durable.parent.mkdir(parents=True, exist_ok=True)
                    start = await mint_or_reuse_sequence_range(
                        http,
                        prep_sample_idx,
                        count,
                        work_ticket_idx=inputs.work_ticket_idx,
                        step_name=YAML_STEP_NAME,
                    )
                    # A retry of this ticket reuses its own range, so a copy that an
                    # earlier attempt wrote holds these same reads; a mask may be reading
                    # it. The mint stays first: another ticket's range is still refused.
                    if durable.exists():
                        await asyncio.to_thread(check_durable_start, durable, start)
                    else:
                        _LOG.info(
                            "writing prep_sample %d (%d of %d): %d reads",
                            prep_sample_idx,
                            n,
                            len(counts),
                            count,
                        )
                        await asyncio.to_thread(
                            write_read_parts,
                            _prep_sample_file(demuxed, prep_sample_idx),
                            prep_sample_idx=prep_sample_idx,
                            sequence_idx_start=start,
                            out_dir=durable,
                            duckdb_tmp=duckdb_tmp,
                            memory_gb=memory_gb,
                            threads=_DUCKDB_THREADS,
                            minted_count=count,
                            numbered_across_prep_samples=True,
                        )
                    link_read_parts(durable, register_dir, prep_sample_idx)
        except BaseException:
            shutil.rmtree(demuxed, onexc=_log_cleanup_failure)
            raise
        # On success the removal raises: register-files registers each top-level
        # directory of Parquet files in this workspace as a table, so a step that left
        # the intermediate behind would register a full read copy as `_demuxed`.
        shutil.rmtree(demuxed)

    return {"read_staging_dir": workspace}
