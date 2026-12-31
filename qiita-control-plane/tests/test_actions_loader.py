"""Unit tests for the action-YAML loader (no DB)."""

import pytest
import yaml
from pydantic import ValidationError
from qiita_common.actions import HOST_PATH_KEY_SUFFIXES

_REFERENCE_ADD_YAML = """
action_id: reference-add
version: 1.0.0
target_kind: reference
description: Hash, mint features, write membership, load reference data.

scopes:
  - feature:mint
  - reference:write

audience:
  service: false
  human_roles: [wet_lab_admin, system_admin]

steps:
  - step: hash
    step_type: singleton
    container: qiita/reference-hash:1.0.0
    entrypoint: /opt/qiita/entrypoint.sh
    baseline_resources: {cpu: 4, mem_gb: 8, walltime: PT1H}
  - action: mint-features
    inputs: [hash.manifest]
  - action: write-membership

action_ceiling: {cpu: 16, mem_gb: 64, walltime: PT4H, gpu: 0}
"""

_DEBLUR_YAML = """
action_id: deblur
version: 0.1.0
target_kind: study_prep
scopes: [feature:mint]
audience: {service: false, human_roles: [user, wet_lab_admin]}
steps:
  - step: denoise
    step_type: map
    container: qiita/deblur:0.1.0
    entrypoint: /opt/qiita/entrypoint.sh
    baseline_resources: {cpu: 8, mem_gb: 16, walltime: PT2H}
action_ceiling: {cpu: 32, mem_gb: 128, walltime: PT8H}
"""

# A YAML without a top-level `action_id` (workflow scaffolding, container
# build manifest, anything else). The loader must skip these silently so
# they don't block sync.
_NON_ACTION_YAML = """
name: amplicon
version: 2026.3.0
steps:
  - name: quality_filter
    type: map
"""


def _write(dir_path, rel_path: str, content: str) -> None:
    p = dir_path / rel_path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)


def test_load_actions_returns_each_yaml(tmp_path):
    """A directory with two valid action YAMLs returns both, sorted."""
    from qiita_control_plane.actions import load_actions

    _write(tmp_path, "reference-add/1.0.0.yaml", _REFERENCE_ADD_YAML)
    _write(tmp_path, "deblur/0.1.0.yaml", _DEBLUR_YAML)

    actions = load_actions(tmp_path)
    assert [(a.action_id, a.version) for a in actions] == [
        ("deblur", "0.1.0"),
        ("reference-add", "1.0.0"),
    ]


def test_load_actions_skips_non_action_yaml(tmp_path):
    """A YAML without a top-level `action_id` key (scaffolding, container
    build manifest, anything else) is skipped without error."""
    from qiita_control_plane.actions import load_actions

    _write(tmp_path, "reference-add/1.0.0.yaml", _REFERENCE_ADD_YAML)
    _write(tmp_path, "amplicon/workflow.yaml", _NON_ACTION_YAML)

    actions = load_actions(tmp_path)
    assert [a.action_id for a in actions] == ["reference-add"]


def test_load_actions_propagates_validation_errors(tmp_path):
    """Malformed action YAML (e.g., unknown scope) bubbles ValidationError —
    loader does not silently swallow validation failures."""
    from qiita_control_plane.actions import load_actions

    bad = yaml.safe_load(_REFERENCE_ADD_YAML)
    bad["scopes"] = ["features:mint"]  # plural — convention is singular
    _write(tmp_path, "reference-add/1.0.0.yaml", yaml.safe_dump(bad))

    with pytest.raises(ValidationError) as exc_info:
        load_actions(tmp_path)
    assert "unknown scope" in str(exc_info.value)


def test_load_actions_rejects_duplicate_action_id_version(tmp_path):
    """Two YAMLs declaring the same (action_id, version) is a hard error."""
    from qiita_control_plane.actions import DuplicateActionError, load_actions

    _write(tmp_path, "first/1.0.0.yaml", _REFERENCE_ADD_YAML)
    _write(tmp_path, "second/1.0.0.yaml", _REFERENCE_ADD_YAML)

    with pytest.raises(DuplicateActionError) as exc_info:
        load_actions(tmp_path)
    msg = str(exc_info.value)
    assert "reference-add" in msg
    assert "1.0.0" in msg


def test_load_actions_empty_dir_returns_empty_list(tmp_path):
    """A workflows directory with no YAMLs yields zero actions, no error."""
    from qiita_control_plane.actions import load_actions

    actions = load_actions(tmp_path)
    assert actions == []


def test_load_actions_missing_dir_raises(tmp_path):
    """A non-existent workflows directory is a fast failure — typo'd path
    shouldn't be silently treated as 'no actions to sync'."""
    from qiita_control_plane.actions import load_actions

    with pytest.raises(FileNotFoundError):
        load_actions(tmp_path / "does-not-exist")


def test_load_actions_loads_on_disk_reference_add_yaml():
    """The actual on-disk `workflows/reference-add/1.0.0.yaml` (not a
    synthetic inline copy) loads as a valid ActionDefinition: the legacy
    container `hash` step is gone, replaced by `hash_sequences` (module);
    `load` is a module step pointing at `reference_load`; the
    `context_schema` requires `fasta_upload_idx` rather than `fasta_path`.
    Locks the on-disk YAML so an accidental revert to the legacy container
    shape surfaces here."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_id = {a.action_id: a for a in actions}
    ref_add = by_id["reference-add"]

    step_names = [s.name for s in ref_add.steps]
    assert "hash" not in step_names, "legacy `hash` container step must be gone"
    assert "hash_sequences" in step_names

    hash_step = next(s for s in ref_add.steps if s.name == "hash_sequences")
    assert hash_step.module == "qiita_compute_orchestrator.jobs.hash_sequences"
    assert hash_step.container is None

    load_step = next(s for s in ref_add.steps if s.name == "load")
    assert load_step.module == "qiita_compute_orchestrator.jobs.reference_load"
    assert load_step.container is None

    # context_schema must require `fasta_upload_idx`, not `fasta_path`.
    assert ref_add.context_schema["required"] == ["fasta_upload_idx"]

    # Pin the CLI's hardcoded action_id/version against the YAML the deploy
    # syncs into qiita.action. `qiita reference load` submits these literals;
    # a YAML id/version bump without the CLI following would 404 at submit.
    # Fail here at build time instead (mirrors the bcl-convert pin below).
    from qiita_control_plane.cli.reference_load import (
        _REFERENCE_ADD_ACTION_ID,
        _REFERENCE_ADD_ACTION_VERSION,
    )

    assert _REFERENCE_ADD_ACTION_ID == ref_add.action_id == "reference-add"
    assert _REFERENCE_ADD_ACTION_VERSION == ref_add.version == "1.0.0"


@pytest.mark.parametrize("version", ["1.0.0", "1.0.1", "1.0.2"])
def test_load_actions_loads_on_disk_long_read_assembly_yaml(version):
    """Each on-disk `workflows/long-read-assembly/<version>.yaml` loads as a valid
    ActionDefinition with the per-prep_sample assembly→MAG shape:

      * target_kind prep_sample; context_schema REQUIRES mask_idx (the selector
        for the masked read_masked pass-set to assemble);
      * the step chain is assembly_run_config (module) → assemble →
        assembly_coverage (module; the miint minimap2 pre-map whose BAM lets
        metaWRAP skip its own bwa self-alignment) → binning →
        bin_refine → checkm (four container steps) → assembly_hash (module) →
        mint-features → write-assembly-membership → assembly_load (module) →
        register-files, in that order — the storage tail reuses the reference-add
        primitives;
      * each of the four heavy tools has its OWN per-tool SIF + entrypoint — the
        packaging the multi-SIF-per-workflow-dir build tooling supports;
      * assembly_run_config threads the `assembler` scalar and assembly_load
        threads `processing_idx` via params (a container step can't take a scalar
        param — the runner treats it as a bind path).

    Keyed on `(action_id, version)`, as `qiita.action` is: keying on action_id alone
    collapses the two versions onto whichever sorts last. The two differ only in the
    checkm image — 1.0.1 scores the unbinned residue and 1.0.0 does not — so the step
    chain, the modules and the params asserted here hold for both, and the container
    set is the one thing parametrized.
    """
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_key = {(a.action_id, a.version): a for a in actions}
    key = ("long-read-assembly", version)
    assert key in by_key, f"workflows/long-read-assembly/{version}.yaml must load"
    assembly = by_key[key]

    assert assembly.target_kind == ScopeTargetKind.PREP_SAMPLE
    assert assembly.version == version
    assert assembly.context_schema["required"] == ["mask_idx"]

    # 1.0.2 adds the gene calls: the gene_call step, the gene mint, and the subject
    # genome map assembly_load names each subject's genome by.
    gene_call = version == "1.0.2"
    assert [s.name for s in assembly.steps] == [
        "assembly_run_config",
        "assemble",
        "assembly_coverage",
        "binning",
        "bin_refine",
        *(["gene_call"] if gene_call else []),
        "checkm",
        "assembly_hash",
        "mint-features",
        "write-assembly-membership",
        *(["mint-gene-features", "export-subject-genome-map"] if gene_call else []),
        "assembly_load",
        "register-files",
        "finalize-assembly-sample",
    ]

    export_step = next(s for s in assembly.steps if s.name == "assembly_run_config")
    assert export_step.module == "qiita_compute_orchestrator.jobs.assembly_run_config"
    assert export_step.params == {"assembler": "assembler"}
    hash_step = next(s for s in assembly.steps if s.name == "assembly_hash")
    assert hash_step.module == "qiita_compute_orchestrator.jobs.assembly_hash"
    load_step = next(s for s in assembly.steps if s.name == "assembly_load")
    assert load_step.module == "qiita_compute_orchestrator.jobs.assembly_load"
    # The coverage pre-map must sit BEFORE binning and feed it: binning stages
    # `coverage_bam` into metaWRAP's work_files/ so it skips its own bwa mem.
    # Reversed or unwired, metaWRAP silently self-aligns HiFi reads with a
    # short-read aligner instead of failing.
    coverage_step = next(s for s in assembly.steps if s.name == "assembly_coverage")
    assert coverage_step.module == "qiita_compute_orchestrator.jobs.assembly_coverage"
    assert "coverage_bam" in coverage_step.outputs
    binning_step = next(s for s in assembly.steps if s.name == "binning")
    assert "coverage_bam" in binning_step.inputs
    # assembly_load threads processing_idx via params so the runner mints the run
    # identity before the step loop; write-assembly-membership then reads it.
    assert load_step.params == {"processing_idx": "processing_idx"}

    # One per-tool image per container step (assemble / binning / bin_refine /
    # checkm), each with its own SIF + entrypoint — the multi-SIF packaging.
    container_steps = [s for s in assembly.steps if getattr(s, "container", None)]
    assert len(container_steps) == 4
    # A SIF name names the image, so it moves only with the version that changed the
    # image: checkm with each version (1.0.1 the unbinned residue, 1.0.2 the gene_call
    # step's genes), assemble with 1.0.2 (the myloasm provenance dump). binning and
    # dastool are one image for all three.
    checkm_sif = f"long-read-assembly-checkm-{version}.sif"
    assemble_sif = f"long-read-assembly-assemble-{'1.0.2' if version == '1.0.2' else '1.0.0'}.sif"
    assert {s.container for s in container_steps} == {
        assemble_sif,
        "long-read-assembly-binning-1.0.0.sif",
        "long-read-assembly-dastool-1.0.0.sif",
        checkm_sif,
    }
    assert len({s.entrypoint for s in container_steps}) == 4


def test_load_actions_loads_on_disk_amplicon_yaml():
    """`workflows/amplicon/1.0.0.yaml` loads with the reference-agnostic Rapid 16S
    shape: sequenced_pool-scoped; context REQUIRES sortmerna_reference_idx + trim;
    the step chain is denoise (module; STREAMS the pool's reads — declares no reads
    input) → mint-features → amplicon_load (module; threads processing_idx) →
    register-files."""
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    by_version = {(a.action_id, a.version): a for a in actions}
    assert ("amplicon", "1.0.0") in by_version, "workflows/amplicon/1.0.0.yaml must load"
    amplicon = by_version[("amplicon", "1.0.0")]

    # sequenced_pool scope subjects a re-submit to the pool COMPLETED gate; a
    # --force re-run is safe because amplicon_membership is replace-keyed on
    # (prep_sample_idx, processing_idx), so it replaces rather than doubling.
    assert amplicon.target_kind == ScopeTargetKind.SEQUENCED_POOL
    assert amplicon.version == "1.0.0"
    assert amplicon.context_schema["required"] == ["sortmerna_reference_idx", "trim"]

    assert [s.name for s in amplicon.steps] == [
        "denoise",
        "mint-features",
        "amplicon_load",
        "register-files",
    ]

    denoise = next(s for s in amplicon.steps if s.name == "denoise")
    assert denoise.module == "qiita_compute_orchestrator.jobs.amplicon_deblur"
    # No reads input — the pool's reads STREAM at runtime (the absence is the signal).
    assert "pool_reads" not in denoise.inputs and "reads" not in denoise.inputs
    assert denoise.inputs == ["sortmerna_ref"]
    assert denoise.params == {"primer": "primer", "trim": "trim", "orient_primer": "orient_primer"}
    # asv_sequences carries the ASV bytes inline so amplicon_load can store the sequences.
    assert denoise.outputs == ["asv_counts", "manifest", "asv_sequences"]

    # mint-features binds the manifest by the literal name the dispatcher pins.
    mint = next(s for s in amplicon.steps if s.name == "mint-features")
    assert mint.inputs == ["manifest"]

    load_step = next(s for s in amplicon.steps if s.name == "amplicon_load")
    assert load_step.module == "qiita_compute_orchestrator.jobs.amplicon_load"
    # manifest + asv_sequences feed the ASV sequence tables alongside the counts.
    assert load_step.inputs == ["asv_counts", "feature_map", "manifest", "asv_sequences"]
    # processing_idx via params -> runner mints the run identity before the loop.
    assert load_step.params == {"processing_idx": "processing_idx"}
    # Pure native + library primitives; no container steps.
    assert not [s for s in amplicon.steps if getattr(s, "container", None)]


def test_amplicon_1_1_0_drops_the_primer_knobs():
    """1.1.0 is 1.0.0 without primer / orient_primer: the denoise step binds only
    trim, and a context naming either old knob is refused."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    by_version = {(a.action_id, a.version): a for a in actions}
    old, new = by_version[("amplicon", "1.0.0")], by_version[("amplicon", "1.1.0")]

    assert set(new.context_schema["properties"]) == {"sortmerna_reference_idx", "trim"}
    assert new.context_schema["required"] == ["sortmerna_reference_idx", "trim"]
    assert new.context_schema["additionalProperties"] is False
    denoise = next(s for s in new.steps if s.name == "denoise")
    assert denoise.params == {"trim": "trim"}
    # Every other 1.0.0 step is unchanged (the tail 1.1.0 adds is pinned below).
    assert [s.name for s in new.steps][: len(old.steps)] == [s.name for s in old.steps]


def test_every_mint_features_entry_binds_manifest():
    """The dispatcher pins mint-features to `inputs == ["manifest"]`
    (_reconstruct.py); a workflow naming the binding anything else fails at submit,
    not load. Pin it here so a mismatch is caught in the unit tier."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    for a in actions:
        for s in a.steps:
            if getattr(s, "name", None) == "mint-features":
                assert s.inputs == ["manifest"], f"{a.action_id}: mint-features got {s.inputs!r}"


def test_ingest_registry_matches_the_on_disk_workflows():
    """Every INGEST_ACTIONS row names an on-disk action of its scope's target_kind,
    and each roster key is a required array of `{prep_sample_idx, ...}` entries in
    every version's context_schema: the empty-ingest proof reads the roster there."""
    from pathlib import Path

    from qiita_common.actions import INGEST_ACTIONS, IngestScope
    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    target_kind = {
        IngestScope.PER_SAMPLE: ScopeTargetKind.PREP_SAMPLE,
        IngestScope.POOL: ScopeTargetKind.SEQUENCED_POOL,
    }
    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    for ingest in INGEST_ACTIONS:
        versions = [a for a in actions if a.action_id == ingest.action_id]
        assert versions, f"{ingest.action_id} has no workflow on disk"
        for action in versions:
            label = f"{action.action_id} {action.version}"
            assert action.target_kind == target_kind[ingest.scope], label
            if ingest.roster_key is None:
                continue
            schema = action.context_schema
            assert ingest.roster_key in schema["required"], label
            roster = schema["properties"][ingest.roster_key]
            assert roster["type"] == "array", label
            assert "prep_sample_idx" in roster["items"]["required"], label


def test_load_actions_loads_on_disk_golay_demux_yaml():
    """`workflows/golay-demux/1.0.0.yaml` loads with the ingest shape:
    sequenced_pool-scoped; context REQUIRES bcl_input_dir + amplicon + barcode_map
    (no golay_table_path — the decode cloud is generated in-job); the step chain is
    bcl_convert_prep → bcl_convert → golay_demux → register-files."""
    from pathlib import Path

    from qiita_common.actions import GOLAY_DEMUX_ACTION_ID
    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.cli.user.amplicon import _GOLAY_DEMUX_ACTION_VERSION

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    by_id = {a.action_id: a for a in actions}
    assert GOLAY_DEMUX_ACTION_ID in by_id, "workflows/golay-demux/1.0.0.yaml must load"
    golay = by_id[GOLAY_DEMUX_ACTION_ID]

    assert golay.target_kind == ScopeTargetKind.SEQUENCED_POOL
    assert golay.version == "1.0.0"
    # `qiita submit-golay-demux` submits against this pinned version.
    assert _GOLAY_DEMUX_ACTION_VERSION == golay.version
    assert golay.context_schema["required"] == [
        "bcl_input_dir",
        "amplicon",
        "barcode_map",
    ]
    # The vendored golay table is gone — the cloud is generated in-job.
    assert "golay_table_path" not in golay.context_schema["properties"]

    # bcl-convert (dummy sheet) is now in-workflow, then the demux.
    assert [s.name for s in golay.steps] == [
        "bcl_convert_prep",
        "bcl_convert",
        "golay_demux",
        "register-files",
    ]

    demux = next(s for s in golay.steps if s.name == "golay_demux")
    assert demux.module == "qiita_compute_orchestrator.jobs.golay_demux"
    assert "golay_table_path" not in demux.inputs
    assert "convert_dir" in demux.inputs


def test_load_actions_loads_on_disk_golay_demux_fastq_yaml():
    """`workflows/golay-demux-fastq/1.0.0.yaml` loads as golay-demux minus the two
    bcl-convert steps: sequenced_pool-scoped, the three FASTQ paths in context (R2
    optional), and the chain golay_demux -> register-files."""
    from pathlib import Path

    from qiita_common.actions import GOLAY_DEMUX_FASTQ_ACTION_ID
    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.cli.user.amplicon import _GOLAY_DEMUX_FASTQ_ACTION_VERSION

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    by_id = {a.action_id: a for a in actions}
    assert GOLAY_DEMUX_FASTQ_ACTION_ID in by_id, "workflows/golay-demux-fastq/1.0.0.yaml must load"
    action = by_id[GOLAY_DEMUX_FASTQ_ACTION_ID]

    assert action.target_kind == ScopeTargetKind.SEQUENCED_POOL
    # `qiita submit-golay-demux --index-reads ...` submits against this pinned version.
    assert _GOLAY_DEMUX_FASTQ_ACTION_VERSION == action.version
    assert action.context_schema["required"] == [
        "index_reads_path",
        "forward_reads_path",
        "barcode_map",
    ]
    assert [s.name for s in action.steps] == ["golay_demux", "register-files"]
    demux = action.steps[0]
    assert demux.module == "qiita_compute_orchestrator.jobs.golay_demux"
    assert demux.inputs == [
        "index_reads_path",
        "forward_reads_path",
        "barcode_map",
        "reads_staging_root",
    ]
    assert demux.optional_inputs == ["reverse_reads_path"]


def test_load_actions_loads_on_disk_host_reference_add_yaml():
    """The actual on-disk `workflows/host-reference-add/1.0.0.yaml` loads as a
    valid ActionDefinition with the host-indexing shape:

      * target_kind reference, success_status active;
      * context_schema REQUIRES both fasta_upload_idx and taxonomy_upload_idx
        (taxonomy is mandatory for a host reference — it's the rype mapping
        authority's source);
      * the trailing steps are build_rype_index (module, target_status
        indexing) → register-files → register-index, in that order;
      * build_rype_index runs BEFORE register-files. register-files MOVES the
        feature-keyed reference_sequence_chunks part files into permanent
        DuckLake storage (data-plane move_file), so the index build must read
        them from staging first — an ordering regression would leave the index
        step with nothing to read. Locking the order here guards that.
    """
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_id = {a.action_id: a for a in actions}
    assert "host-reference-add" in by_id, "workflows/host-reference-add/1.0.0.yaml must load"
    host = by_id["host-reference-add"]

    assert host.target_kind == ScopeTargetKind.REFERENCE
    assert host.success_status == "active"
    assert host.failure_status == "failed"

    # Taxonomy is required (unlike reference-add, where it's optional).
    assert set(host.context_schema["required"]) == {"fasta_upload_idx", "taxonomy_upload_idx"}

    step_names = [s.name for s in host.steps]
    # Shares the reference-add prefix, then adds the host-indexing tail: two
    # index builders (rype + minimap2) and a register-index per build. The
    # post-load `sync-reference-exclusion` and `sync-feature-genome` steps are
    # DEAD LAST — after both register-index — so a transient sync FlightError can't strand an
    # already-built index unregistered (a host reference writes the
    # reference_taxonomy anti-join surface, so the sync must still fire here).
    assert step_names == [
        "hash_sequences",
        "mint-features",
        "mint-annotation-features",
        "write-membership",
        "load",
        "build_rype_index",
        "build_minimap2_index",
        "register-files",
        "register-index",
        "register-index",
        "sync-reference-exclusion",
        "sync-feature-genome",
    ]
    # build_rype_index must precede register-files (move-on-register); the
    # minimap2 builder reads the RAW upload fasta, so it has no such ordering dep
    # — but it's grouped with build_rype_index here, still before register-files.
    assert step_names.index("build_rype_index") < step_names.index("register-files")

    build = next(s for s in host.steps if s.name == "build_rype_index")
    assert build.module == "qiita_compute_orchestrator.jobs.build_rype_index"
    assert build.container is None
    assert build.target_status == "indexing"
    # Consumes the feature-keyed chunks the load step re-exposes as a binding.
    assert build.inputs == ["reference_sequence_chunks"]
    # Only the in-tree meta JSON is a declared output — the persistent .ryxdi
    # lives outside $QIITA_OUTPUT_PATH and would fail the launcher manifest +
    # verifier if declared; register-index reads its location from meta fs_path.
    assert build.outputs == ["rype_index_meta"]
    # Per-submission index selection + tunable build params: build_rype_index is
    # gated on the build_rype action_context flag and surfaces rype_w -> w.
    assert build.when == "build_rype"
    assert build.params == {"rype_w": "w"}

    # The minimap2 builder consumes the SAME feature-keyed chunks as the rype
    # builder (reassembled into whole contigs), not a raw-FASTA side channel.
    mm2 = next(s for s in host.steps if s.name == "build_minimap2_index")
    assert mm2.module == "qiita_compute_orchestrator.jobs.build_minimap2_index"
    assert mm2.container is None
    assert mm2.inputs == ["reference_sequence_chunks"]
    assert mm2.outputs == ["minimap2_index_meta"]
    # The minimap2 builder ALSO carries target_status: indexing (not only
    # build_rype_index) — build_rype_index may be skipped (build_rype: false, a
    # minimap2-only reference), so this step must be able to make the
    # loading -> indexing transition itself.
    assert mm2.target_status == "indexing"
    assert mm2.when == "build_minimap2"
    assert mm2.params == {"minimap2_preset": "preset"}

    # Index selection knobs declared in the context_schema, with a `not`
    # backstop that rejects building neither index (both flags explicitly false).
    props = host.context_schema["properties"]
    assert props["build_rype"]["type"] == "boolean"
    assert props["build_minimap2"]["type"] == "boolean"
    assert props["rype_w"]["type"] == "integer"
    assert set(props["minimap2_preset"]["enum"]) >= {"sr", "map-ont", "map-hifi"}
    assert host.context_schema["not"]["properties"] == {
        "build_rype": {"const": False},
        "build_minimap2": {"const": False},
    }

    # The load step re-exposes the feature-keyed chunks under its own binding so
    # build_rype_index can consume them; reference-add declares only staging_dir.
    load = next(s for s in host.steps if s.name == "load")
    assert "reference_sequence_chunks" in load.outputs

    # Two register-index steps, each consuming its own builder's meta JSON
    # (native-step outputs are path strings, so the params ride a file). The
    # runner reads entry.inputs[0], so the order pins which meta each registers.
    register_index_steps = [s for s in host.steps if s.name == "register-index"]
    assert [s.inputs for s in register_index_steps] == [
        ["rype_index_meta"],
        ["minimap2_index_meta"],
    ]
    # Each register-index carries the SAME `when:` as its builder so a skipped
    # index also skips its registration (and never reads a never-produced
    # *_index_meta binding).
    assert [s.when for s in register_index_steps] == ["build_rype", "build_minimap2"]

    # Pin the CLI's hardcoded action_id/version against the YAML — `qiita
    # reference load --host` submits these literals; an id/version drift would
    # 404 at submit. (Version constant is shared with reference-add.)
    from qiita_control_plane.cli.reference_load import (
        _HOST_REFERENCE_ADD_ACTION_ID,
        _REFERENCE_ADD_ACTION_VERSION,
    )

    assert _HOST_REFERENCE_ADD_ACTION_ID == host.action_id == "host-reference-add"
    assert _REFERENCE_ADD_ACTION_VERSION == host.version == "1.0.0"


def _on_disk_actions_by_id() -> dict:
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    return {a.action_id: a for a in actions}


_HOST_INDEX_KNOBS = ("build_rype", "build_minimap2", "rype_w", "minimap2_preset")


def test_load_actions_loads_on_disk_host_reference_derive_yaml():
    """`workflows/host-reference-derive/1.1.0.yaml` builds a host reference out of
    another one's lake rows: the membership copy, the masked copies (made, minted and
    added to the membership as a load adds sequences), the two staging jobs, then
    host-reference-add's index tail. The tail and its knobs are compared to
    host-reference-add's whole, so the two workflows cannot build an index
    differently."""
    from qiita_common.api_paths import LibraryPrimitive
    from qiita_common.models import MINIMAP2_HOST_PRESETS, ReferenceStatus, ScopeTargetKind

    by_id = _on_disk_actions_by_id()
    derive = by_id["host-reference-derive"]
    host = by_id["host-reference-add"]

    assert derive.version == "1.1.0"
    assert derive.target_kind == ScopeTargetKind.REFERENCE
    assert (derive.success_status, derive.failure_status) == (
        ReferenceStatus.ACTIVE,
        ReferenceStatus.FAILED,
    )
    assert derive.scopes == host.scopes
    assert derive.audience == host.audience

    assert [s.name for s in derive.steps] == [
        "derive-host-membership",
        "reference_mask",
        "mint-features",
        "write-membership",
        "reference_derive",
        "reference_derive_chunks",
        "build_rype_index",
        "build_minimap2_index",
        "register-files",
        "register-index",
        "register-index",
    ]
    # The comment at the end of the YAML says why.
    assert LibraryPrimitive.SYNC_REFERENCE_EXCLUSION not in {s.name for s in derive.steps}

    membership = derive.steps[0]
    # The membership is written in `loading`: the runner applies a step's status
    # before running it, and pending -> loading is the edge a derived reference takes.
    assert (membership.target_status, membership.inputs, membership.outputs) == (
        ReferenceStatus.LOADING,
        [],
        ["derivation_roster"],
    )
    mask, mint, write, stage, chunks = derive.steps[1:6]
    # The same bindings host-reference-add mints and links a loaded sequence by.
    host_steps = {s.name: s for s in host.steps}
    for step in (mint, write):
        assert (step.inputs, step.outputs) == (
            host_steps[step.name].inputs,
            host_steps[step.name].outputs,
        )
    masked = ["derivation_roster", "manifest", "feature_map", "masked_sequence_chunks"]
    for step, inputs, outputs in (
        (mask, ["derivation_roster"], ["manifest", "masked_sequence_chunks"]),
        (stage, masked, ["staging_dir"]),
        (chunks, masked, ["reference_sequence_chunks"]),
    ):
        assert step.module == f"qiita_compute_orchestrator.jobs.{step.name}"
        assert (step.inputs, step.outputs) == (inputs, outputs)
        assert step.params == {"source_reference_idx": "source_reference_idx"}

    # Compared without `baseline_resources`: host-reference-derive 1.1.0 sizes these
    # steps for a pangenome source, and its comments say where the sizes come from.
    def tail(action):
        return [
            s.model_dump(exclude={"baseline_resources"})
            for s in action.steps
            if s.name in {"build_rype_index", "build_minimap2_index", "register-index"}
        ]

    assert tail(derive) == tail(host)
    register_files = next(s for s in derive.steps if s.name == "register-files")
    assert register_files.inputs == ["staging_dir"]

    schema = derive.context_schema
    assert schema["required"] == ["source_reference_idx"]
    assert schema["additionalProperties"] is False
    for key in _HOST_INDEX_KNOBS:
        assert schema["properties"][key] == host.context_schema["properties"][key], key
    assert schema["not"] == host.context_schema["not"]
    # The CLIs offer exactly the presets every host workflow accepts.
    for action_id in ("host-reference-add", "local-host-reference-add", "host-reference-derive"):
        enum = by_id[action_id].context_schema["properties"]["minimap2_preset"]["enum"]
        assert enum == list(MINIMAP2_HOST_PRESETS), action_id

    from qiita_control_plane.cli._reference_derivation import (
        HOST_REFERENCE_DERIVE_ACTION_ID,
        HOST_REFERENCE_DERIVE_ACTION_VERSION,
    )

    assert (HOST_REFERENCE_DERIVE_ACTION_ID, HOST_REFERENCE_DERIVE_ACTION_VERSION) == (
        derive.action_id,
        derive.version,
    )


@pytest.mark.parametrize(
    ("context", "accepted"),
    [
        pytest.param({"source_reference_idx": 4}, True, id="source-only"),
        pytest.param(
            {"source_reference_idx": 4, "build_minimap2": False, "rype_w": 25},
            True,
            id="rype-only",
        ),
        pytest.param({}, False, id="no-source"),
        pytest.param({"source_reference_idx": 0}, False, id="source-not-positive"),
        pytest.param({"source_reference_idx": "4"}, False, id="source-not-integer"),
        pytest.param(
            {"source_reference_idx": 4, "build_rype": False, "build_minimap2": False},
            False,
            id="builds-nothing",
        ),
        pytest.param({"source_reference_idx": 4, "rype-w": 25}, False, id="undeclared-key"),
    ],
)
def test_host_reference_derive_context_is_validated(context, accepted):
    from qiita_control_plane.actions.context_validator import validate_context

    schema = _on_disk_actions_by_id()["host-reference-derive"].context_schema
    assert (not validate_context(schema, context)) is accepted


def test_load_actions_loads_on_disk_local_reference_add_yaml():
    """The actual on-disk `workflows/local-reference-add/1.0.0.yaml` loads as a
    valid ActionDefinition with the local-ingest shape:

      * target_kind reference, success_status active;
      * the local stager `stage_local_fasta` (module) is PREPENDED to the full
        reference-add step list — it produces the `fasta_path` that the
        unchanged hash_sequences step then consumes, so the local step list is
        reference-add's with `stage_local_fasta` in front (one more step, not a
        swap);
      * stage_local_fasta declares inputs:[fasta_manifest_path] /
        outputs:[fasta_path] so the runner threads its staged Parquet into
        hash_sequences (whose inputs stay [fasta_path]);
      * context_schema REQUIRES `fasta_manifest_path` (a raw path, NOT a DoPut
        `*_upload_idx`), with `pattern:"^/"` on every path key so a CWD-relative
        path can't slip past the wire to a compute node.
    """
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_id = {a.action_id: a for a in actions}
    assert "local-reference-add" in by_id, "workflows/local-reference-add/1.0.0.yaml must load"
    local = by_id["local-reference-add"]

    assert local.target_kind == ScopeTargetKind.REFERENCE
    assert local.success_status == "active"
    assert local.failure_status == "failed"

    # The step list is reference-add's with the local stager prepended; the
    # rest of the pipeline is reused verbatim (hash_sequences and on).
    ref_add = by_id["reference-add"]
    local_names = [s.name for s in local.steps]
    remote_names = [s.name for s in ref_add.steps]
    assert local_names[0] == "stage_local_fasta"
    assert local_names == ["stage_local_fasta"] + remote_names

    stage = next(s for s in local.steps if s.name == "stage_local_fasta")
    assert stage.module == "qiita_compute_orchestrator.jobs.stage_local_fasta"
    assert stage.container is None
    # The stager consumes the manifest path and produces the fasta_path that
    # hash_sequences reads — this wiring is the whole point of the local front-end.
    assert stage.inputs == ["fasta_manifest_path"]
    assert stage.outputs == ["fasta_path"]
    hash_step = next(s for s in local.steps if s.name == "hash_sequences")
    assert hash_step.inputs == ["fasta_path"]

    # context_schema requires the manifest path (raw path, not an upload idx);
    # every declared path key is an absolute-path string.
    assert local.context_schema["required"] == ["fasta_manifest_path"]
    props = local.context_schema["properties"]
    for key in (
        "fasta_manifest_path",
        "taxonomy_path",
        "tree_path",
        "jplace_path",
        "genome_map_path",
    ):
        assert props[key] == {"type": "string", "pattern": "^/"}, key

    # Pin the CLI's hardcoded action_id/version against the YAML the deploy
    # syncs into qiita.action. `qiita reference load --local` submits these
    # literals; an id/version drift would 404 at submit. Fail here at build time.
    from qiita_control_plane.cli.reference_load import (
        _LOCAL_REFERENCE_ADD_ACTION_ID,
        _REFERENCE_ADD_ACTION_VERSION,
    )

    assert _LOCAL_REFERENCE_ADD_ACTION_ID == local.action_id == "local-reference-add"
    assert _REFERENCE_ADD_ACTION_VERSION == local.version == "1.0.0"


def test_load_actions_loads_on_disk_local_host_reference_add_yaml():
    """The actual on-disk `workflows/local-host-reference-add/1.0.0.yaml` loads
    as a valid ActionDefinition: the local-ingest stager prepended to the host
    pipeline.

      * first step stage_local_fasta (module) → fasta_path;
      * the remaining steps match host-reference-add (hash → mint → membership →
        load → build_rype_index → register-files → register-index);
      * context_schema REQUIRES both fasta_manifest_path and taxonomy_path
        (taxonomy is the rype mapping authority for a host reference), every
        path key `pattern:"^/"`.
    """
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_id = {a.action_id: a for a in actions}
    assert "local-host-reference-add" in by_id, (
        "workflows/local-host-reference-add/1.0.0.yaml must load"
    )
    local_host = by_id["local-host-reference-add"]
    host = by_id["host-reference-add"]

    assert local_host.target_kind == ScopeTargetKind.REFERENCE
    assert local_host.success_status == "active"
    assert local_host.failure_status == "failed"

    # The step list is host-reference-add's with the local stager prepended.
    local_names = [s.name for s in local_host.steps]
    remote_names = [s.name for s in host.steps]
    assert local_names[0] == "stage_local_fasta"
    assert local_names == ["stage_local_fasta"] + remote_names
    assert local_names == [
        "stage_local_fasta",
        "hash_sequences",
        "mint-features",
        "mint-annotation-features",
        "write-membership",
        "load",
        "build_rype_index",
        "build_minimap2_index",
        "register-files",
        "register-index",
        "register-index",
        "sync-reference-exclusion",
        "sync-feature-genome",
    ]

    stage = next(s for s in local_host.steps if s.name == "stage_local_fasta")
    assert stage.module == "qiita_compute_orchestrator.jobs.stage_local_fasta"
    assert stage.inputs == ["fasta_manifest_path"]
    # Emits only the combined chunked parquet; the index builders consume the
    # feature-keyed chunks the load step re-emits (no minimap2-specific subset).
    assert stage.outputs == ["fasta_path"]

    # The local minimap2 builder consumes the same feature-keyed chunks as the
    # rype builder, identical to the upload path.
    mm2 = next(s for s in local_host.steps if s.name == "build_minimap2_index")
    assert mm2.module == "qiita_compute_orchestrator.jobs.build_minimap2_index"
    assert mm2.inputs == ["reference_sequence_chunks"]
    assert mm2.outputs == ["minimap2_index_meta"]

    # Same per-submission index selection + params as host-reference-add: both
    # builders gated + the minimap2 builder carries target_status: indexing so a
    # minimap2-only build still transitions out of `loading`. Each register-index
    # carries its builder's `when:`.
    rype = next(s for s in local_host.steps if s.name == "build_rype_index")
    assert (rype.when, rype.params, rype.target_status) == (
        "build_rype",
        {"rype_w": "w"},
        "indexing",
    )
    assert (mm2.when, mm2.params, mm2.target_status) == (
        "build_minimap2",
        {"minimap2_preset": "preset"},
        "indexing",
    )
    register_index_steps = [s for s in local_host.steps if s.name == "register-index"]
    assert [s.when for s in register_index_steps] == ["build_rype", "build_minimap2"]
    assert local_host.context_schema["not"]["properties"] == {
        "build_rype": {"const": False},
        "build_minimap2": {"const": False},
    }

    # Taxonomy required (the rype mapping authority), same as host-reference-add.
    assert set(local_host.context_schema["required"]) == {
        "fasta_manifest_path",
        "taxonomy_path",
    }
    props = local_host.context_schema["properties"]
    for key in (
        "fasta_manifest_path",
        "taxonomy_path",
        "tree_path",
        "jplace_path",
        "genome_map_path",
    ):
        assert props[key] == {"type": "string", "pattern": "^/"}, key

    from qiita_control_plane.cli.reference_load import (
        _LOCAL_HOST_REFERENCE_ADD_ACTION_ID,
        _REFERENCE_ADD_ACTION_VERSION,
    )

    assert _LOCAL_HOST_REFERENCE_ADD_ACTION_ID == local_host.action_id == "local-host-reference-add"
    assert _REFERENCE_ADD_ACTION_VERSION == local_host.version == "1.0.0"


@pytest.mark.parametrize(
    ("primitive", "required"),
    [
        ("WRITE_MEMBERSHIP", {"manifest", "feature_map"}),
        (
            "WRITE_ASSEMBLY_MEMBERSHIP",
            {"bin_map", "manifest", "feature_map", "genomes_dir"},
        ),
        ("DERIVE_HOST_MEMBERSHIP", set()),
        ("DERIVE_GENOME_SUBSET_MEMBERSHIP", set()),
    ],
    ids=[
        "write-membership",
        "write-assembly-membership",
        "derive-host-membership",
        "derive-genome-subset-membership",
    ],
)
def test_every_library_primitive_step_declares_the_runner_contract_inputs(primitive, required):
    """Every on-disk step for these primitives must declare `inputs:` exactly the
    set the runner's `_run_action_primitive` dispatch arm hard-asserts, which
    raises and fails the whole ticket on any other shape.

    This catches the drift a per-workflow-shape unit test cannot see: when
    `write-membership` gained its second input (`manifest`, for the persisted
    accession), a workflow left on the old single-input form crashed at runtime
    rather than at load. `write-assembly-membership` gaining `genomes_dir` is the
    same change, so both are enumerated here against the real YAML.
    """
    from pathlib import Path

    from qiita_common.api_paths import LibraryPrimitive

    from qiita_control_plane.actions import load_actions

    name = getattr(LibraryPrimitive, primitive)
    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    steps = [(a, s) for a in actions for s in a.steps if s.name == name]
    # Without this the filter below is vacuous: a renamed primitive, or a workflow
    # that stopped loading, leaves `offenders` empty and greens the guard.
    assert steps, f"no on-disk step declares {name}; this guard would pass unchecked"
    offenders = {f"{a.action_id}:{s.name}": s.inputs for a, s in steps if set(s.inputs) != required}
    assert not offenders, (
        f"these {name} steps don't match the runner's required {sorted(required)} "
        f"contract and will crash at dispatch: {offenders}"
    )


# Steps pinned at their ceiling on an escalating axis, keyed `action_id:version`
# → {step label: pinned axes}. Being listed either way means the FIRST OOM (or
# TIMEOUT) of that step fails its ticket permanently at retry_count=0.
#
# TWO dicts, not one with a comment, because the difference is intent and a
# future author has to make that choice deliberately: an entry is either a
# decision we stand behind or a defect we owe a fix. The checker unions them, so
# they behave identically — the split exists to keep the two from being confused
# for one another, and to let the pending one empty to `{}` mechanically.
#
# Neither covers a baseline that EXCEEDS its ceiling. That is a different and
# worse defect, rejected unconditionally by the second test below, and nothing
# here can absolve it.

# Deliberate: an entry belongs here only when the step's YAML carries the
# reasoning at `baseline_resources`.
_ESCALATION_ACCEPTS: dict[str, dict[str, tuple[str, ...]]] = {}

# NOT accepts — a defect being tracked rather than fixed right now, listed so the
# guard can land ahead of the re-sizing (which needs measured peak-RSS data per
# workflow rather than a blanket multiplier). Empty today: the six entries this
# started with, across four workflow directories, were re-sized and so deleted.
#
# Raising a ceiling above its step baseline DELETES that entry from here — the
# exact-equality check below then fails until it is gone, so a re-size cannot
# silently leave its suppression behind. Nothing is added here except alongside
# the work to remove it.
_ESCALATION_PENDING_RESIZE: dict[str, dict[str, tuple[str, ...]]] = {}


# (action_id, version, action_context, accepted?) — the exactly-one rule the
# read-ingest workflows use to admit reads by either route.
_READ_INGEST_ROUTE_CASES = [
    ("fastq-to-parquet", "1.3.0", {"fastq_path": "/seq/a_R1.fastq"}, True),
    ("fastq-to-parquet", "1.3.0", {"fastq_upload_idx": 4}, True),
    (
        "fastq-to-parquet",
        "1.3.0",
        {"fastq_path": "/seq/a_R1.fastq", "reverse_fastq_path": "/seq/a_R2.fastq"},
        True,
    ),
    ("fastq-to-parquet", "1.3.0", {"fastq_upload_idx": 4, "reverse_fastq_upload_idx": 5}, True),
    # Both routes for the forward read: ambiguous, and `oneOf` catches it
    # because BOTH branches match.
    ("fastq-to-parquet", "1.3.0", {"fastq_path": "/seq/a_R1.fastq", "fastq_upload_idx": 4}, False),
    # Neither route: no reads to load.
    ("fastq-to-parquet", "1.3.0", {}, False),
    # Both routes for the reverse read.
    (
        "fastq-to-parquet",
        "1.3.0",
        {
            "fastq_upload_idx": 4,
            "reverse_fastq_path": "/seq/a_R2.fastq",
            "reverse_fastq_upload_idx": 5,
        },
        False,
    ),
    # A CROSSED pair: the mates arrive by different routes. Both spellings
    # resolve to the same step inputs, so this would run — it is refused
    # because one prep_sample's R1 and R2 having two provenances is a submit slip,
    # and a mis-paired mate is silent in the output.
    (
        "fastq-to-parquet",
        "1.3.0",
        {"fastq_upload_idx": 4, "reverse_fastq_path": "/seq/a_R2.fastq"},
        False,
    ),
    (
        "fastq-to-parquet",
        "1.3.0",
        {"fastq_path": "/seq/a_R1.fastq", "reverse_fastq_upload_idx": 5},
        False,
    ),
    # `interleaved`: the forward file holds both mates, so a reverse file is
    # refused by either route; off, a reverse file is ordinary paired-end. The
    # `"interleaved": "yes"` case is refused by the key's boolean type, and the
    # misspelled `interleave` because the schema does not declare it; neither by a
    # route rule.
    ("fastq-to-parquet", "1.3.0", {"fastq_path": "/seq/a.fastq", "interleaved": True}, True),
    ("fastq-to-parquet", "1.3.0", {"fastq_upload_idx": 4, "interleaved": True}, True),
    (
        "fastq-to-parquet",
        "1.3.0",
        {
            "fastq_path": "/seq/a_R1.fastq",
            "reverse_fastq_path": "/seq/a_R2.fastq",
            "interleaved": True,
        },
        False,
    ),
    (
        "fastq-to-parquet",
        "1.3.0",
        {"fastq_upload_idx": 4, "reverse_fastq_upload_idx": 5, "interleaved": True},
        False,
    ),
    (
        "fastq-to-parquet",
        "1.3.0",
        {
            "fastq_path": "/seq/a_R1.fastq",
            "reverse_fastq_path": "/seq/a_R2.fastq",
            "interleaved": False,
        },
        True,
    ),
    ("fastq-to-parquet", "1.3.0", {"fastq_path": "/seq/a.fastq", "interleaved": "yes"}, False),
    ("fastq-to-parquet", "1.3.0", {"fastq_path": "/seq/a.fastq", "interleave": True}, False),
    ("bam-to-parquet", "1.0.0", {"bam_path": "/seq/a.bam"}, True),
    ("bam-to-parquet", "1.0.0", {"bam_upload_idx": 2}, True),
    ("bam-to-parquet", "1.0.0", {"bam_path": "/seq/a.bam", "bam_upload_idx": 2}, False),
    ("bam-to-parquet", "1.0.0", {}, False),
]


@pytest.mark.parametrize(("action_id", "version", "context", "accepted"), _READ_INGEST_ROUTE_CASES)
def test_read_ingest_accepts_exactly_one_route(action_id, version, context, accepted):
    """A prep_sample's reads reach the ingest workflows by a host path or by an
    upload handle, never both and never neither — and for paired-end, both
    mates take the same route, and with fastq-to-parquet's `interleaved` there
    is no reverse file at all.

    Both spellings resolve to the same step input — the runner rewrites
    `{prefix}_upload_idx` into the `{prefix}_path` binding — so a context
    carrying both would leave which file the step reads decided by resolution
    order rather than by the submitter.
    """
    from pathlib import Path

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.actions.context_validator import validate_context

    actions = {
        (a.action_id, a.version): a
        for a in load_actions(Path(__file__).resolve().parents[2] / "workflows")
    }
    schema = actions[(action_id, version)].context_schema
    errors = validate_context(schema, context)
    assert (not errors) is accepted, errors


def test_fastq_to_parquet_v130_binds_interleaved_into_the_fastq_step():
    """`interleaved` reaches the job only through the `fastq` step's `params:`;
    without it a ticket that sets the key would pass submit and read the file
    single-end."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    ftp_130 = next(
        a
        for a in load_actions(repo_root / "workflows")
        if a.action_id == "fastq-to-parquet" and a.version == "1.3.0"
    )
    fastq = next(s for s in ftp_130.steps if s.name == "fastq")
    assert fastq.params == {"interleaved": "interleaved"}


def test_every_shipped_host_path_property_is_pinned_absolute():
    """A `*_path` / `*_dir` / `*_folder` string property in a shipped workflow's
    `context_schema` must declare `pattern: "^/"`.

    Two things read that pattern. `SlurmBackend._resolve_input_binds` turns the
    value into an apptainer `--bind`, and a relative path there resolves against
    whatever CWD the launcher started in. The work_ticket submit gate reads it
    to decide which context keys to bound against `PATH_INGEST_ROOTS`
    (`ingest_path.host_path_keys`); a property that omits the pattern is still
    caught by the gate's naming rule, but the YAML then no longer says what the
    field is, and a reader has to know the route's conventions to find out.
    """
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    unpinned = {
        f"{action.action_id}:{action.version}:{name}"
        for action in actions
        for name, spec in (action.context_schema.get("properties") or {}).items()
        if name.endswith(HOST_PATH_KEY_SUFFIXES)
        and isinstance(spec, dict)
        and spec.get("type") == "string"
        and spec.get("pattern") != "^/"
    }
    assert not unpinned, (
        'context_schema host-path properties missing `pattern: "^/"` — add it,'
        " or rename the property if it does not name a host path: "
        f"{sorted(unpinned)}"
    )


def test_every_shipped_step_can_escalate_on_both_retry_axes():
    """No shipped workflow may pin a step's `mem_gb`/`walltime` at its
    `action_ceiling` unless it is listed above.

    A pinned axis silently disables retry: the runner grows the escalation floor
    by a fixed factor and clamps it to the ceiling, so an equal pair leaves the
    grown value unchanged, which the retry loop reads as saturation and fails the
    ticket PERMANENTLY on attempt 0. The mechanism is in `runner/_dispatch.py`
    (`_escalated_mem_floor_after_oom` and the saturation check beside it). That is
    invisible at author time, in the per-workflow unit tests above, and at
    `qiita-admin actions sync` — it
    surfaces only in production, as a work ticket dead at retry_count=0 with
    RESOURCE_CEILING_EXHAUSTED.

    Compared for EXACT equality against the union of the two lists, in both
    directions: a newly-pinned step fails as an unexpected offender, and a listed
    step whose workflow has since been re-sized fails as stale. The second half
    is the point — a suppression that outlives its reason is how this defect
    would quietly come back.
    """
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    expected = _ESCALATION_ACCEPTS | _ESCALATION_PENDING_RESIZE
    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    observed = {
        f"{a.action_id}:{a.version}": pinned
        for a in actions
        if (pinned := a.steps_without_escalation_headroom())
    }

    # Bucketed by which fix each drift needs, so a partial mismatch (a listed
    # action that gained a SECOND pinned axis) is reported once, as the
    # disagreement it is, rather than in two buckets with opposite advice.
    newly_pinned = {k: v for k, v in observed.items() if k not in expected}
    stale = {k: v for k, v in expected.items() if k not in observed}
    changed = {
        k: f"listed as {expected[k]}, YAML now declares {v}"
        for k, v in observed.items()
        if k in expected and v != expected[k]
    }
    assert observed == expected, (
        "escalation headroom drift.\n"
        f"  pinned at the ceiling and listed nowhere — raise the action's "
        f"mem_gb/walltime ceiling above the step baseline, leaving the baseline "
        f"alone so ordinary tickets schedule unchanged. If instead this is a "
        f"defect you are tracking rather than fixing now, it goes in "
        f"_ESCALATION_PENDING_RESIZE, not _ESCALATION_ACCEPTS: {newly_pinned}\n"
        f"  listed but no longer pinned — delete the stale entry from whichever "
        f"list holds it: {stale}\n"
        f"  listed with different axes — re-decide the entry: {changed}"
    )


def test_no_shipped_step_declares_a_baseline_above_its_ceiling():
    """No shipped workflow may declare a `baseline_resources` axis ABOVE its
    `action_ceiling`. Unconditional — there is no accept list, because there is
    no version of this that is ever intended.

    The runner rejects an over-ceiling baseline per ticket, which makes such a
    workflow one that cannot run at all: every ticket it accepts fails. Nothing
    catches it when the YAML is loaded, so it ships.

    Deliberately separate from the escalation-headroom guard above. That one
    reports an over-ceiling axis too (it is `not (baseline < ceiling)`), but its
    accept list would absolve it — an accept written to mean "this step knowingly
    forgoes retry" would silently also cover "this step can never run" if the
    accepted baseline later drifted past the ceiling.
    """
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    over = {
        f"{a.action_id}:{a.version}": exceeded
        for a in actions
        if (exceeded := a.steps_over_ceiling())
    }
    assert not over, (
        "these steps declare a baseline above their action_ceiling; the runner "
        f"fails every such ticket at dispatch, so the workflow cannot run: {over}"
    )


def test_load_actions_loads_on_disk_fastq_to_parquet_yamls():
    """All three fastq-to-parquet versions load and coexist: 1.0.0 (fastq only),
    1.1.0 (fastq + an OPTIONAL host_filter step), and 1.2.0 (fastq + ALWAYS-ON qc
    + OPTIONAL host_filter). 1.1.0/1.2.0 gate host filtering on the context_schema
    and bind the host indexes via host_filter's optional_inputs, so the step is a
    pass-through when those aren't resolved."""
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_key = {(a.action_id, a.version): a for a in actions}

    # All versions present (coexistence — the submit route picks the version).
    assert ("fastq-to-parquet", "1.0.0") in by_key
    assert ("fastq-to-parquet", "1.1.0") in by_key
    assert ("fastq-to-parquet", "1.2.0") in by_key

    v10 = by_key[("fastq-to-parquet", "1.0.0")]
    assert [s.name for s in v10.steps] == ["fastq"]

    v11 = by_key[("fastq-to-parquet", "1.1.0")]
    assert v11.target_kind == ScopeTargetKind.PREP_SAMPLE
    assert v11.target_processing_kinds == ["sequenced"]
    assert [s.name for s in v11.steps] == ["fastq", "host_filter"]

    fastq = next(s for s in v11.steps if s.name == "fastq")
    assert fastq.module == "qiita_compute_orchestrator.jobs.fastq_to_parquet"
    assert fastq.outputs == ["reads"]

    host_filter = next(s for s in v11.steps if s.name == "host_filter")
    assert host_filter.module == "qiita_compute_orchestrator.jobs.host_filter"
    assert host_filter.inputs == ["reads"]
    # The host indexes are OPTIONAL — bound only when host filtering is enabled,
    # so the step degrades to a pass-through copy when they're absent.
    assert host_filter.optional_inputs == ["host_rype_path", "host_minimap2_path"]
    assert host_filter.outputs == ["filtered_reads"]

    # Gate keys live in the context_schema; host_reference_idx is a plain idx
    # (NOT a `*_upload_idx`), so the runner's upload-handle walker ignores it.
    props = v11.context_schema["properties"]
    assert props["host_filter_enabled"]["type"] == "boolean"
    assert props["host_reference_idx"]["type"] == "integer"
    assert "fastq_path" in v11.context_schema["required"]

    # 1.2.0: fastq -> qc (always-on) -> host_filter. Each stage re-emits the
    # `reads`/`filtered_reads` binding it consumes (a transform in place) AND a
    # per-stage read-count sidecar: raw / biological / quality-filtered.
    v12 = by_key[("fastq-to-parquet", "1.2.0")]
    assert v12.target_kind == ScopeTargetKind.PREP_SAMPLE
    assert v12.target_processing_kinds == ["sequenced"]
    # qc_report_raw reports on the raw fastq output (before qc re-emits `reads`);
    # qc_report_filtered reports on the host-filtered output. The trailing
    # persist-read-metrics is an in-process `action:` consuming the three count
    # sidecars. All appear in the unified steps list in execution order.
    assert [s.name for s in v12.steps] == [
        "fastq",
        "qc_report_raw",
        "qc",
        "host_filter",
        "qc_report_filtered",
        "persist-read-metrics",
        "persist-qc-report",
    ]
    # Writing the prep_sample's sequenced_sample row requires prep_sample:write.
    assert v12.scopes == ["prep_sample:write"]

    persist = next(s for s in v12.steps if s.name == "persist-read-metrics")
    assert persist.inputs == [
        "raw_read_count",
        "biological_read_count",
        "quality_filtered_read_count",
    ]
    assert persist.outputs == []

    # persist-qc-report consumes the two qc_report.json sidecars (raw + filtered)
    # and writes them onto the sequenced_sample as JSONB; no bound output.
    persist_qc = next(s for s in v12.steps if s.name == "persist-qc-report")
    assert persist_qc.inputs == ["raw_qc_report", "filtered_qc_report"]
    assert persist_qc.outputs == []

    # Both qc_report steps share one module, disambiguated by input/output binding:
    # raw consumes `reads` + emits `raw_qc_report`; filtered consumes
    # `filtered_reads` + emits `filtered_qc_report`.
    qc_report_raw = next(s for s in v12.steps if s.name == "qc_report_raw")
    qc_report_filtered = next(s for s in v12.steps if s.name == "qc_report_filtered")
    assert qc_report_raw.module == "qiita_compute_orchestrator.jobs.qc_report"
    assert qc_report_filtered.module == "qiita_compute_orchestrator.jobs.qc_report"
    assert qc_report_raw.inputs == ["reads"]
    assert qc_report_raw.outputs == ["raw_qc_report"]
    assert qc_report_filtered.inputs == ["filtered_reads"]
    assert qc_report_filtered.outputs == ["filtered_qc_report"]

    v12_fastq = next(s for s in v12.steps if s.name == "fastq")
    # 1.2.0's fastq also emits the raw read count sidecar, unlike 1.0.0/1.1.0.
    assert v12_fastq.outputs == ["reads", "raw_read_count"]

    qc = next(s for s in v12.steps if s.name == "qc")
    assert qc.module == "qiita_compute_orchestrator.jobs.qc"
    # `adapter_parquet` in inputs triggers the runner's adapter materialization;
    # `reads` is fastq's output, re-emitted as `reads` so host_filter consumes it.
    assert qc.inputs == ["reads", "adapter_parquet"]
    assert qc.outputs == ["reads", "biological_read_count"]
    # instrument_model rides through `params` (action_context key -> Inputs field),
    # NOT inputs (it's a scalar, not a host path).
    assert qc.params == {"instrument_model": "instrument_model"}

    v12_host_filter = next(s for s in v12.steps if s.name == "host_filter")
    assert v12_host_filter.module == "qiita_compute_orchestrator.jobs.host_filter"
    assert v12_host_filter.inputs == ["reads"]
    assert v12_host_filter.optional_inputs == ["host_rype_path", "host_minimap2_path"]
    assert v12_host_filter.outputs == ["filtered_reads", "quality_filtered_read_count"]

    # 1.2.0 uses the two-reference host-filter layout + instrument_model.
    props12 = v12.context_schema["properties"]
    assert props12["host_filter_enabled"]["type"] == "boolean"
    assert props12["host_rype_reference_idx"]["type"] == "integer"
    assert props12["host_minimap2_reference_idx"]["type"] == "integer"
    assert props12["instrument_model"]["type"] == "string"
    assert "fastq_path" in v12.context_schema["required"]


def test_load_actions_loads_on_disk_bcl_convert_yaml():
    """The actual on-disk `workflows/bcl-convert/1.0.0.yaml` loads as a
    valid ActionDefinition: target_kind is sequenced_pool; the
    bcl_convert_prep step is a module pointing at
    qiita_compute_orchestrator.jobs.bcl_convert_prep; the bcl_convert
    step is a container with the SIF filename Settings.path_derived_images
    resolves against; baseline_resources for bcl_convert uses the lookup
    population (from_step_output + profiles with the three supported
    Illumina families); and action_ceiling leaves escalation headroom
    above the largest profile.

    Locks the YAML shape so the runner's lookup-population resolution (the
    lookup vs flat split in qiita_control_plane.runner._dispatch_step)
    is exercised end-to-end the first time sync drops bcl-convert into
    qiita.action.
    """
    from datetime import timedelta
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_id = {a.action_id: a for a in actions}
    assert "bcl-convert" in by_id, "workflows/bcl-convert/1.0.0.yaml must load"
    bcl = by_id["bcl-convert"]

    assert bcl.target_kind == ScopeTargetKind.SEQUENCED_POOL
    assert bcl.audience.service is False

    # Pin the CLI's hardcoded action_id/version against the YAML the
    # operator's deploy syncs into qiita.action. `qiita submit-bcl-convert`
    # submits its work_ticket against these two literals; if the YAML bumps
    # its action_id or version without the CLI following, the bundled flow
    # would 404 against a non-existent action at submit time. Fail here at
    # build time instead.
    from qiita_common.actions import BCL_CONVERT_ACTION_ID

    from qiita_control_plane.cli.user.pool import _BCL_CONVERT_ACTION_VERSION

    assert BCL_CONVERT_ACTION_ID == bcl.action_id == "bcl-convert"
    assert _BCL_CONVERT_ACTION_VERSION == bcl.version == "1.0.0"

    step_names = [s.name for s in bcl.steps]
    # Demux (prep + bcl_convert) then store the pool's reads once
    # (ingest_reads → register the per-prep_sample read parts into `read`).
    assert step_names == ["bcl_convert_prep", "bcl_convert", "ingest_reads", "register-files"]

    prep = next(s for s in bcl.steps if s.name == "bcl_convert_prep")
    assert prep.module == "qiita_compute_orchestrator.jobs.bcl_convert_prep"
    assert prep.container is None

    convert = next(s for s in bcl.steps if s.name == "bcl_convert")
    assert convert.container == "bcl-convert-4.5.4.sif"
    assert convert.module is None
    # Lookup-population baseline_resources: from_step_output names the
    # upstream output file that carries the instrument key, and profiles
    # covers exactly the three supported Illumina families.
    br = convert.baseline_resources
    assert br.from_step_output == "instrument_model"
    assert br.profiles is not None
    assert set(br.profiles) == {
        "Illumina NovaSeq 6000",
        "Illumina NovaSeq X",
        "Illumina iSeq",
    }
    # Flat-side fields are unset when the lookup population is used.
    assert br.cpu is None and br.mem_gb is None and br.walltime is None

    # The largest profile (NovaSeq X) sits UNDER action_ceiling on both
    # escalating axes. Equality here — which is what this asserted before —
    # is the dead-ladder shape: escalation clamps to the ceiling, so an
    # OOM/TIMEOUT on the NovaSeq X profile failed the ticket permanently at
    # retry_count=0 instead of retrying larger. cpu is exempt (nothing
    # escalates it) and stays equal. A future profile bump that exceeds the
    # ceiling must raise it in the same PR, because the runner enforces
    # resolved <= ceiling at dispatch; the escalating axes must clear it.
    novaseqx = br.profiles["Illumina NovaSeq X"]
    assert novaseqx.cpu == 16
    assert novaseqx.mem_gb == 480
    assert novaseqx.walltime == timedelta(hours=12)
    assert bcl.action_ceiling.cpu == novaseqx.cpu
    assert bcl.action_ceiling.mem_gb > novaseqx.mem_gb
    assert bcl.action_ceiling.walltime > novaseqx.walltime

    # context_schema gates on the operator-supplied BCL folder path; the
    # absolute-path pattern keeps the launcher from resolving against a
    # surprise CWD on the compute node.
    assert bcl.context_schema["required"] == ["bcl_input_dir", "sample_map"]
    assert bcl.context_schema["properties"]["bcl_input_dir"]["pattern"] == "^/"
    # The pool roster the ingest_reads step keys off (prep_sample_idx ↔
    # pool_item_id), embedded by submit-bcl-convert.
    assert bcl.context_schema["properties"]["sample_map"]["type"] == "array"


def test_load_actions_loads_on_disk_download_ena_study_yaml():
    """The actual on-disk `workflows/download-ena-study/1.0.0.yaml` loads as a
    valid ActionDefinition — the ENA-fetch analog of bcl-convert:

      * target_kind sequenced_pool (there is no `study` ScopeTargetKind);
      * admin-only audience (not end-user-submittable), mirroring bcl-convert;
      * context_schema REQUIRES `ena_study_accession`; `download_method` is
        OPTIONAL and pinned to the single-value enum `["http"]` (no Aspera
        key-staging in this compute env);
      * steps `ingest_ena_reads` (module) -> `register-files`, in that order;
      * the inert placeholder `workflows/download-ena-study/workflow.yaml`
        (no top-level `action_id`, so the loader skipped it) is GONE now
        that the real workflow has landed — this test's own `by_id` lookup
        would otherwise still pass with a stale placeholder alongside, so
        the placeholder's absence is asserted directly.
    """
    from pathlib import Path

    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.runner._workflow import FINAL_ATTEMPT_BINDING

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    by_id = {a.action_id: a for a in actions}
    assert "download-ena-study" in by_id, "workflows/download-ena-study/1.0.0.yaml must load"
    dl = by_id["download-ena-study"]

    assert dl.target_kind == ScopeTargetKind.SEQUENCED_POOL
    assert dl.audience.service is False

    from qiita_common.auth_constants import SystemRole

    assert set(dl.audience.human_roles) == {SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN}

    # Pin the submit helper's hardcoded action_id/version against the YAML the
    # operator's deploy syncs into qiita.action — mirrors the bcl-convert pin
    # above. A drift here would submit tickets against a non-existent action.
    from qiita_common.actions import DOWNLOAD_ENA_STUDY_ACTION_ID

    from qiita_control_plane.ena_import import DOWNLOAD_ENA_STUDY_ACTION_VERSION

    assert DOWNLOAD_ENA_STUDY_ACTION_ID == dl.action_id == "download-ena-study"
    assert DOWNLOAD_ENA_STUDY_ACTION_VERSION == dl.version == "1.0.0"

    step_names = [s.name for s in dl.steps]
    assert step_names == ["ingest_ena_reads", "register-files", "persist-ena-run-outcomes"]

    ingest = next(s for s in dl.steps if s.name == "ingest_ena_reads")
    assert ingest.module == "qiita_compute_orchestrator.jobs.ingest_ena_reads"
    assert ingest.container is None
    assert ingest.inputs == ["ena_run_map", "reads_staging_root"]
    assert ingest.params == {
        "download_method": "download_method",
        "download_source": "download_source",
        "run_concurrency": "run_concurrency",
        FINAL_ATTEMPT_BINDING: "final_attempt",
    }
    assert ingest.outputs == ["read_staging_dir", "run_outcomes"]

    # download_method is OPTIONAL (not in `required`) and pinned to 'http'.
    assert dl.context_schema["required"] == ["ena_study_accession"]
    props = dl.context_schema["properties"]
    assert props["ena_study_accession"]["type"] == "string"
    assert props["download_method"]["enum"] == ["http"]
    assert props["run_concurrency"] == {"type": "integer", "minimum": 1, "maximum": 8}

    # The inert placeholder must be gone now that the real workflow has landed.
    assert not (repo_root / "workflows" / "download-ena-study" / "workflow.yaml").exists()


@pytest.mark.parametrize(
    ("key", "value", "accepted"),
    [
        ("run_concurrency", 1, True),
        ("run_concurrency", 8, True),
        ("run_concurrency", 0, False),
        ("run_concurrency", 9, False),
        ("run_concurrency", "8", False),
        ("ena_run_accessions", ["ERR1", "ERR2"], True),
        ("ena_run_accessions", [], False),
        ("ena_run_accessions", ["ERR1", "ERR1"], False),
        ("ena_run_accessions", [""], False),
        ("ena_run_accessions", [1], False),
        ("download_source", "sra,ena", True),
        ("download_source", "ena,sra", True),
        ("download_source", "ena", True),
        ("download_source", "sra", True),
        ("download_source", "sra,sra", False),
        ("download_source", "ncbi", False),
        ("download_source", "sra,ena,", False),
        ("download_source", "", False),
        ("download_source", ["sra", "ena"], False),
    ],
)
def test_download_ena_study_optional_context_keys_are_validated(key, value, accepted):
    from pathlib import Path

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.actions.context_validator import validate_context

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    schema = next(a for a in actions if a.action_id == "download-ena-study").context_schema
    context = {"ena_study_accession": "PRJEB1", key: value}
    assert (not validate_context(schema, context)) is accepted


def test_download_ena_study_accepts_every_order_of_every_download_source():
    """The YAML spells the allowed orders out as a pattern; this ties them to
    `DownloadSource`, so a source added to the enum and not to the pattern (or the
    reverse) fails here rather than at submit."""
    from itertools import permutations
    from pathlib import Path

    from qiita_common.models.ena_import import DownloadSource

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.actions.context_validator import validate_context

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    schema = next(a for a in actions if a.action_id == "download-ena-study").context_schema
    orders = {
        ",".join(order)
        for n in range(1, len(DownloadSource) + 1)
        for order in permutations([s.value for s in DownloadSource], n)
    }
    pattern = schema["properties"]["download_source"]["pattern"]
    assert pattern.startswith("^(") and pattern.endswith(")$")
    assert set(pattern[2:-2].split("|")) == orders
    for order in orders:
        context = {"ena_study_accession": "PRJEB1", "download_source": order}
        assert not validate_context(schema, context), order


def test_download_ena_study_yaml_declares_ena_run_map_binding():
    """Checks the YAML against the constant, not a second copy of the string:
    input wiring matches by name, so a half-done rename only surfaces at
    dispatch."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.runner import ENA_RUN_MAP_BINDING

    repo_root = Path(__file__).resolve().parents[2]
    actions = load_actions(repo_root / "workflows")
    dl = next(a for a in actions if a.action_id == "download-ena-study")
    ingest = next(s for s in dl.steps if s.name == "ingest_ena_reads")

    assert ENA_RUN_MAP_BINDING in ingest.inputs


def test_load_actions_loads_on_disk_read_mask_block_yaml():
    """The on-disk `workflows/read-mask-block/1.0.0.yaml` loads as a valid
    ActionDefinition with the block-compute shape:

      * target_kind block, and NO target_processing_kinds (the loader/DB CHECK
        reject that field for a non-prep_sample target_kind);
      * steps qc → host_filter → delete-block-mask → register-files →
        reconcile-block — delete-block-mask clears this block's read_mask
        footprint before register-files re-writes it (idempotent block replace),
        and reconcile runs AFTER register-files (it reads the PERSISTED DuckLake
        aggregate across all of a prep_sample's blocks, unlike read-mask's
        persist-read-metrics which reads the local parquet BEFORE register-files);
      * host_filter threads mask_idx via params (signals the runner to bind the
        ticket's plan-time mask_idx); delete-block-mask and reconcile-block have
        no file inputs/outputs;
      * admin-only audience + prep_sample:write, same as read-mask;
      * the action_id/version match the planner's BLOCK_MASK_ACTION_* constants
        (the planner mints block tickets against these literals — a drift would
        submit tickets against a non-existent action)."""
    from pathlib import Path

    from qiita_common.auth_constants import SystemRole
    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.block_planner import (
        BLOCK_MASK_ACTION_ID,
        BLOCK_MASK_ACTION_VERSION,
    )

    repo_root = Path(__file__).resolve().parents[2]
    by_id = {a.action_id: a for a in load_actions(repo_root / "workflows")}
    assert "read-mask-block" in by_id, "workflows/read-mask-block/1.0.0.yaml must load"
    rmb = by_id["read-mask-block"]

    assert rmb.target_kind == ScopeTargetKind.BLOCK
    assert rmb.target_processing_kinds == []
    assert rmb.scopes == ["prep_sample:write"]
    assert rmb.audience.service is False
    assert set(rmb.audience.human_roles) == {SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN}

    assert [s.name for s in rmb.steps] == [
        "qc",
        "host_filter",
        "delete-block-mask",
        "register-files",
        "reconcile-block",
    ]
    step_names = [s.name for s in rmb.steps]
    # delete-block-mask (idempotent block replace) must run BEFORE register-files,
    # so a re-run clears the prior footprint before the fresh rows land.
    assert step_names.index("delete-block-mask") < step_names.index("register-files")
    # reconcile-block must run AFTER register-files (reads DuckLake, not the local
    # parquet) — the inverse of read-mask's persist-read-metrics ordering.
    assert step_names.index("register-files") < step_names.index("reconcile-block")

    host_filter = next(s for s in rmb.steps if s.name == "host_filter")
    assert host_filter.module == "qiita_compute_orchestrator.jobs.host_filter"
    # No `reads` input: a block's steps STREAM their reads from the data plane at
    # runtime, so the control plane stages nothing at submit time. qc likewise
    # declares only its optional adapter_parquet.
    assert host_filter.inputs == ["qc_mask"]
    qc_step = next(s for s in rmb.steps if s.name == "qc")
    assert qc_step.inputs == []
    assert qc_step.optional_inputs == ["adapter_parquet"]
    assert host_filter.optional_inputs == ["host_rype_path", "host_minimap2_path"]
    assert host_filter.params == {"mask_idx": "mask_idx"}

    delete_block = next(s for s in rmb.steps if s.name == "delete-block-mask")
    assert delete_block.inputs == []
    assert delete_block.outputs == []

    reconcile = next(s for s in rmb.steps if s.name == "reconcile-block")
    assert reconcile.inputs == []
    assert reconcile.outputs == []

    # The planner mints block tickets against these literals; a YAML id/version
    # drift without the planner following would submit against a missing action.
    assert BLOCK_MASK_ACTION_ID == rmb.action_id == "read-mask-block"
    assert BLOCK_MASK_ACTION_VERSION == rmb.version == "1.0.0"


def test_load_actions_loads_on_disk_estimate_feature_table_yaml():
    """The on-disk `workflows/estimate-feature-table/1.0.0.yaml` loads as a valid
    ActionDefinition with the compute-on-demand OGU shape:

      * target_kind reference (so the framework injects `reference_idx` as a scope
        scalar), NO target_processing_kinds;
      * a single native step `estimate_feature_table`, `inputs: [genome_map_path]`
        (the resolver-staged map — this is also the input the runner's resolver
        gate keys on), `params: {coverage_threshold: coverage_threshold}`,
        `outputs: [ogu_table]`;
      * `reference_idx` is NOT in `params` — it is the framework-injected scope
        scalar, and binding it via params would collide at flatten_native_inputs;
      * no success_status / failure_status (compute-on-demand mints no identity and
        flips no reference/prep_sample state), so no register/status step;
      * admin-only audience + `reference:read` (read-only reference/alignment
        compute — both audience roles already hold it);
      * context_schema requires the three action_context scalars the mint route +
        resolver read (alignment_idx, prep_sample_idx, coverage_threshold)."""
    from pathlib import Path

    from qiita_common.auth_constants import SystemRole
    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    by_id = {a.action_id: a for a in load_actions(repo_root / "workflows")}
    assert "estimate-feature-table" in by_id, (
        "workflows/estimate-feature-table/1.0.0.yaml must load"
    )
    eft = by_id["estimate-feature-table"]

    assert eft.version == "1.0.0"
    assert eft.target_kind == ScopeTargetKind.REFERENCE
    assert eft.target_processing_kinds == []
    assert eft.scopes == ["reference:read"]
    assert eft.audience.service is False
    assert set(eft.audience.human_roles) == {SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN}
    # No identity/state to flip — the table is computed on demand.
    assert eft.success_status is None
    assert eft.failure_status is None

    assert [s.name for s in eft.steps] == ["estimate_feature_table"]
    step = eft.steps[0]
    assert step.module == "qiita_compute_orchestrator.jobs.estimate_feature_table"
    assert step.inputs == ["genome_map_path"]
    # The de novo arm's three bindings, all resolver-produced and all absent for a
    # reference-only ticket — the map and the per-genome quality as OPTIONAL inputs
    # (paths), the assembly run as a params scalar (a scalar cannot ride `inputs:`).
    # Declared required either way, the step would be undispatchable without a de
    # novo arm.
    assert step.optional_inputs == ["denovo_genome_map_path", "denovo_genome_quality_path"]
    assert step.params == {
        "coverage_threshold": "coverage_threshold",
        "denovo_processing_idx": "denovo_processing_idx",
        "min_completeness": "min_completeness",
        "max_contamination": "max_contamination",
    }
    assert step.outputs == ["ogu_table"]
    # reference_idx is framework-injected (REFERENCE scope scalar); binding it via
    # params would collide with that injection at flatten_native_inputs.
    assert "reference_idx" not in step.params

    required = set(eft.context_schema.get("required", []))
    assert {"alignment_idx", "prep_sample_idx", "coverage_threshold"} <= required
    # The de novo arm is opt-in: a reference-only ticket names no assembly.
    assert "denovo_alignment_idx" not in required
    assert "denovo_alignment_idx" in eft.context_schema["properties"]

    # The quality gate is optional and carries NO schema `default:` — the literal lives
    # at the job's `Inputs` (the `rype_w` shape), and a second copy here is what
    # `runner._processing._mint_processing_idx` describes drifting. An omitted key is
    # skipped by the params binding, which is how the job's default is reached.
    properties = eft.context_schema["properties"]
    for knob in ("min_completeness", "max_contamination"):
        assert knob not in required, knob
        assert knob in properties, knob
        assert "default" not in properties[knob], knob
    assert properties["min_completeness"]["maximum"] == 100
    # No upper bound on contamination: `analytic.reconcile.validate_quality_gate` says why.
    assert "maximum" not in properties["max_contamination"]


def test_load_actions_handles_two_versions_of_same_action(tmp_path):
    """Different versions of the same action_id are distinct rows, not
    duplicates."""
    from qiita_control_plane.actions import load_actions

    _write(tmp_path, "reference-add/1.0.0.yaml", _REFERENCE_ADD_YAML)
    v2 = yaml.safe_load(_REFERENCE_ADD_YAML)
    v2["version"] = "1.1.0"
    _write(tmp_path, "reference-add/1.1.0.yaml", yaml.safe_dump(v2))

    actions = load_actions(tmp_path)
    assert [(a.action_id, a.version) for a in actions] == [
        ("reference-add", "1.0.0"),
        ("reference-add", "1.1.0"),
    ]


def test_load_actions_read_mask_audience_is_admin_only():
    """The on-disk `workflows/read-mask/1.0.0.yaml` audience excludes plain
    `user`: submitting a read mask (host filter / QC reprocessing) now triggers
    the data plane to re-materialize the prep_sample's RAW reads (human-containing)
    via the `export_read` DoAction, so it is an admin operation. Locks the
    audience so a revert that re-admits `user` surfaces here."""
    from pathlib import Path

    from qiita_common.auth_constants import SystemRole

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    by_id = {a.action_id: a for a in load_actions(repo_root / "workflows")}
    read_mask = by_id["read-mask"]

    assert read_mask.audience.service is False
    assert SystemRole.USER not in read_mask.audience.human_roles
    assert set(read_mask.audience.human_roles) == {
        SystemRole.WET_LAB_ADMIN,
        SystemRole.SYSTEM_ADMIN,
    }


def test_load_actions_read_mask_finalizes_gate_after_register_files():
    """`finalize-mask-sample` (the per-prep_sample mask_sample completion writer) must run
    strictly AFTER `register-files`: the gate must not read 'completed' until the
    masked reads are durable in DuckLake. Pins that ordering so a reorder that flips
    the gate before register-files surfaces here."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    by_id = {a.action_id: a for a in load_actions(repo_root / "workflows")}
    names = [s.name for s in by_id["read-mask"].steps]

    assert names.index("register-files") < names.index("finalize-mask-sample")
    # persist-read-metrics still reads the local parquet before register-files moves it.
    assert names.index("persist-read-metrics") < names.index("register-files")


def test_load_actions_read_mask_persists_syndna_counts_after_the_gate():
    """`persist-syndna-read-count` consumes the `syndna` step's `alignment`, is gated
    on the same `when:` as that step, and is the last entry: appended rather than
    inserted, so no earlier entry's position moved for a ticket resumed across the
    deploy (resume matches completed steps by position)."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    steps = {a.action_id: a for a in load_actions(repo_root / "workflows")}["read-mask"].steps
    names = [s.name for s in steps]
    persist = steps[names.index("persist-syndna-read-count")]
    syndna = steps[names.index("syndna")]

    assert persist.inputs == ["alignment"]
    assert "alignment" in syndna.outputs
    assert persist.when == syndna.when == "syndna_enabled"
    assert names.index("syndna") < names.index("persist-syndna-read-count")
    assert names[-2:] == ["finalize-mask-sample", "persist-syndna-read-count"]


def test_load_actions_fastq_to_parquet_v130_persists_raw_qc_report_last():
    """1.3.0 owes read-mask's completion gate (`finalize-mask-sample` right after the
    read_mask `register-files`), then persists the raw QC report alone."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    ftp_130 = next(
        a
        for a in load_actions(repo_root / "workflows")
        if a.action_id == "fastq-to-parquet" and a.version == "1.3.0"
    )
    names = [s.name for s in ftp_130.steps]
    assert names == [
        "fastq",
        "qc_report_raw",
        "qc",
        "host_filter",
        "register-files",
        "persist-read-metrics",
        "register-files",
        "finalize-mask-sample",
        "persist-qc-report",
    ]
    persist = ftp_130.steps[-1]
    assert persist.inputs == ["raw_qc_report"]
    assert persist.outputs == []


def test_load_actions_fastq_to_parquet_v130_registers_reads_after_their_readers():
    """The `fastq` step's `reads` is the `read/` directory inside its `read_staging_dir`,
    and register-files moves the staged parts into the lake. An entry that reads
    `reads` after that register-files finds the directory empty, which is how every
    1.3.0 ticket failed at qc_report_raw. So each reader of `reads` runs first, and
    finalize-mask-sample runs after the reads are registered."""
    from pathlib import Path

    from qiita_common.actions import WorkflowStep

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    ftp_130 = next(
        a
        for a in load_actions(repo_root / "workflows")
        if a.action_id == "fastq-to-parquet" and a.version == "1.3.0"
    )
    steps = ftp_130.steps
    fastq = next(s for s in steps if s.name == "fastq")
    assert {"reads", "read_staging_dir"} <= set(fastq.outputs)

    (register_reads,) = (
        i
        for i, s in enumerate(steps)
        if s.name == "register-files" and s.inputs == ["read_staging_dir"]
    )
    # Only a `step:` entry has optional_inputs; an `action:` entry has inputs alone.
    readers = [
        i
        for i, s in enumerate(steps)
        if "reads" in [*s.inputs, *(s.optional_inputs if isinstance(s, WorkflowStep) else [])]
    ]
    assert [steps[i].name for i in readers] == ["qc_report_raw", "qc", "host_filter"]
    assert max(readers) < register_reads
    names = [s.name for s in steps]
    assert register_reads < names.index("finalize-mask-sample")


def test_load_actions_long_read_assembly_finalizes_gate_after_register_files():
    """`finalize-assembly-sample` (the assembly_sample completion writer) must be the
    LAST entry and run strictly AFTER `register-files`: the gate must not read
    'completed' until the contigs are durable in DuckLake. Pins the terminal
    ordering so a reorder that flips the gate first surfaces here."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    # Keyed with the version, like `qiita.action`: `{a.action_id: a}` would resolve
    # to whichever of the two long-read-assembly versions is yielded last, and pass
    # on the collapsed key rather than on the version this names.
    by_key = {(a.action_id, a.version): a for a in load_actions(repo_root / "workflows")}
    names = [s.name for s in by_key[("long-read-assembly", "1.0.0")].steps]

    assert names[-1] == "finalize-assembly-sample"
    assert names[-2] == "register-files"


def test_the_version_sync_leaves_enabled_is_the_highest_of_each_action():
    """`load_actions` must yield each action_id's versions newest-last.

    `sync_actions` walks this list in order, re-enabling each version it syncs and
    auto-deprecating every other version of that action_id, so whichever version the
    loader yields LAST for an action_id is the one a deploy leaves submittable. That
    makes the ordering the thing that decides it, and this the test that pins it.

    `loader._version_sort_key` is what produces that order, comparing each dotted
    component numerically. Checked here against a semver sort written independently
    of it, over the versions actually on disk: reusing the loader's own key would
    make this compare the implementation with itself and pass whatever it did.
    `test_load_actions_orders_a_two_digit_minor_after_a_one_digit_one` covers the
    case no on-disk version reaches yet.
    """
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    repo_root = Path(__file__).resolve().parents[2]
    by_action: dict[str, list[str]] = {}
    for action in load_actions(repo_root / "workflows"):
        by_action.setdefault(action.action_id, []).append(action.version)

    for action_id, versions in by_action.items():
        # Dotted integers only. The loader orders a non-numeric component too, but
        # the oracle below does not, so such a version is refused with a message
        # rather than raising ValueError out of this comparator, where it would
        # surface as an error in whatever PR happened to add the version.
        for version in versions:
            assert all(part.isdecimal() for part in version.split(".")), (
                f"{action_id} {version!r} is not dotted integers; this test orders "
                "versions numerically and needs extending before such a version lands."
            )
        semver = sorted(versions, key=lambda v: tuple(int(p) for p in v.split(".")))
        assert versions == semver, (
            f"{action_id} versions load as {versions} but sort semantically as "
            f"{semver}; sync enables the LAST one, so the newest must come last."
        )

    # Named rather than left to the sweep: 1.0.3 exists to be submitted against, and
    # it only reaches an operator if it is the version sync leaves enabled.
    assert by_action["long-read-assembly"][-1] == "1.0.3", by_action["long-read-assembly"]


def test_load_actions_orders_a_two_digit_minor_after_a_one_digit_one(tmp_path):
    """1.10.0 loads after 1.9.0, so a tenth minor bump stays the enabled version.

    The case the on-disk sweep above cannot reach — no action has a two-digit
    component yet — and the one a string compare gets wrong, since `"1.10.0"` sorts
    before `"1.9.0"`. Sync enables whichever version comes last, so under a string
    compare the tenth minor bump of any action would deploy disabled while 1.9.0
    stayed live, and every submission naming the new version would be refused.
    """
    from qiita_control_plane.actions import load_actions

    for version in ("1.9.0", "1.10.0"):
        doc = yaml.safe_load(_REFERENCE_ADD_YAML)
        doc["version"] = version
        _write(tmp_path, f"reference-add/{version}.yaml", yaml.safe_dump(doc))

    versions = [a.version for a in load_actions(tmp_path)]

    assert versions == ["1.9.0", "1.10.0"], versions


def test_load_actions_loads_amplicon_1_1_0_with_the_identifier_and_gate_tail():
    """amplicon 1.1.0 ends with `finalize-amplicon-sample` then
    `mint-amplicon-identifiers` after register-files, both reading denoise's
    asv_counts (register-files has moved the staged membership into the lake by
    then). Finalize precedes the mint so a handle is never minted for a prep_sample the
    gate still holds 'pending'. Its context is pinned by
    test_amplicon_1_1_0_drops_the_primer_knobs."""
    from pathlib import Path

    from qiita_control_plane.actions import load_actions

    actions = load_actions(Path(__file__).resolve().parents[2] / "workflows")
    by_key = {(a.action_id, a.version): a for a in actions}
    old, new = by_key[("amplicon", "1.0.0")], by_key[("amplicon", "1.1.0")]
    assert [s.name for s in new.steps] == [
        *(s.name for s in old.steps),
        "finalize-amplicon-sample",
        "mint-amplicon-identifiers",
    ]
    assert new.steps[-2].inputs == new.steps[-1].inputs == ["asv_counts"]


def test_load_actions_verify_data_type_is_a_prep_sample_producer_of_qc_checks():
    """`verify-data-type` samples a prep_sample's raw reads, so it is admin-only, takes no
    action context, scans with a container step, and ends in `persist-qc-checks` with no
    gate to count the row under."""
    from pathlib import Path

    from qiita_common.auth_constants import SystemRole
    from qiita_common.models import ScopeTargetKind

    from qiita_control_plane.actions import load_actions
    from qiita_control_plane.actions.library import QcProducer
    from qiita_control_plane.runner._reconstruct import _workflow_qc_producer

    repo_root = Path(__file__).resolve().parents[2]
    action = {a.action_id: a for a in load_actions(repo_root / "workflows")}["verify-data-type"]

    assert action.target_kind == ScopeTargetKind.PREP_SAMPLE
    assert [str(k) for k in action.target_processing_kinds] == ["sequenced"]
    assert set(action.audience.human_roles) == {SystemRole.WET_LAB_ADMIN, SystemRole.SYSTEM_ADMIN}
    assert not action.context_schema.get("required")
    assert [s.name for s in action.steps] == [
        "marker_sample",
        "marker_scan",
        "verify_data_type",
        "persist-qc-checks",
    ]
    scan = {s.name: s for s in action.steps}["marker_scan"]
    assert (scan.container, scan.entrypoint) == (
        "hmmer-3.4-rfam-15.1-rrna.sif",
        "/opt/qiita/entrypoint.sh",
    )
    assert _workflow_qc_producer(action.steps) == QcProducer.NONE
