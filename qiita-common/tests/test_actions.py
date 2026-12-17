"""Tests for ActionDefinition and the action-registry Pydantic shape.

`walltime` values are ISO 8601 duration strings (`PT1H` = 1 hour,
`PT1M` = 1 minute, `PT4H` = 4 hours). Pydantic parses these into
`datetime.timedelta` automatically.
"""

from datetime import timedelta

import pytest
from pydantic import ValidationError

from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import ScopeTargetKind, StepType
from qiita_common.testing.containers import REFERENCE_HASH_CONTAINER
from qiita_common.testing.native_steps import FASTQ_TO_PARQUET_MODULE


def _minimal_action_kwargs() -> dict:
    """Smallest valid kwargs for ActionDefinition — used as the base for
    targeted negative tests so each test only varies the field under
    scrutiny."""
    return dict(
        action_id="reference-add",
        version="1.0.0",
        target_kind=ScopeTargetKind.REFERENCE,
        scopes=[Scope.FEATURE_MINT, Scope.REFERENCE_WRITE],
        audience={"service": False, "human_roles": [SystemRole.WET_LAB_ADMIN]},
        steps=[
            {
                "step": "hash",
                "step_type": StepType.SINGLETON,
                "container": REFERENCE_HASH_CONTAINER,
                "entrypoint": "/opt/qiita/entrypoint.sh",
                "baseline_resources": {
                    "cpu": 4,
                    "mem_gb": 8,
                    "walltime": "PT1H",
                },
            }
        ],
        action_ceiling={
            "cpu": 16,
            "mem_gb": 64,
            "walltime": "PT4H",
            "gpu": 0,
        },
    )


def test_minimal_action_definition_loads():
    """The smallest valid YAML-shape dict must validate cleanly."""
    from qiita_common.actions import ActionDefinition, StepType, WorkflowStep

    a = ActionDefinition(**_minimal_action_kwargs())
    assert a.action_id == "reference-add"
    assert a.version == "1.0.0"
    assert a.target_kind == ScopeTargetKind.REFERENCE
    assert a.scopes == [Scope.FEATURE_MINT, Scope.REFERENCE_WRITE]
    assert len(a.steps) == 1
    assert isinstance(a.steps[0], WorkflowStep)
    assert a.steps[0].name == "hash"
    assert a.steps[0].step_type == StepType.SINGLETON
    assert a.steps[0].baseline_resources.walltime == timedelta(hours=1)
    assert a.action_ceiling.walltime == timedelta(hours=4)


def test_step_and_action_shorthand_normalize():
    """Both `step: <name>` and `action: <name>` shorthand must rewrite into
    the discriminator form."""
    from qiita_common.actions import ActionDefinition, WorkflowAction, WorkflowStep

    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = [
        {
            "step": "hash",
            "step_type": StepType.SINGLETON,
            "container": "img:1",
            "entrypoint": "/opt/qiita/x.sh",
            "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
        },
        {"action": "mint-features", "inputs": ["hash.manifest"]},
    ]
    a = ActionDefinition(**kwargs)
    assert isinstance(a.steps[0], WorkflowStep)
    assert a.steps[0].name == "hash"
    assert isinstance(a.steps[1], WorkflowAction)
    assert a.steps[1].name == "mint-features"
    assert a.steps[1].inputs == ["hash.manifest"]


def test_step_entry_rejects_both_keys():
    """An entry with both `step:` and `action:` keys must be rejected."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = [{"step": "x", "action": "y"}]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "exactly one of" in str(exc_info.value)


def test_duplicate_step_names_rejected():
    """Two `step:` entries sharing a name must be rejected — SLURM keys
    job_name / job adoption on the entry name, so a collision would silently
    adopt the wrong job."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    step = {
        "step_type": StepType.SINGLETON,
        "container": "img:1",
        "entrypoint": "/opt/qiita/x.sh",
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
    kwargs["steps"] = [
        {"step": "build", **step},
        {"step": "build", **step},
    ]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "duplicate step name" in str(exc_info.value)


def test_two_per_sample_processing_gates_rejected():
    """A run's prep_samples are read from the one gate its workflow declares, so a
    workflow declaring two would have each counted twice. Control: one gate, with the
    same threading, is accepted."""
    from qiita_common.actions import ActionDefinition

    step = {
        "step_type": StepType.SINGLETON,
        "container": "img:1",
        "entrypoint": "/opt/qiita/x.sh",
        "params": {"processing_idx": "processing_idx"},
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = [
        {"step": "run", **step},
        {"action": "finalize-assembly-sample"},
        {"action": "finalize-sylph-sample"},
    ]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "one per-sample processing gate" in str(exc_info.value)

    kwargs["steps"] = [{"step": "run", **step}, {"action": "finalize-assembly-sample"}]
    assert ActionDefinition(**kwargs).steps[-1].name == "finalize-assembly-sample"


@pytest.mark.parametrize("gate", ["finalize-assembly-sample", "finalize-sylph-sample"])
def test_processing_keyed_gate_without_a_threaded_processing_idx_rejected(gate):
    """An action declaring a gate keyed on `processing_idx` must thread it
    through some step's `params:`; without it the runner mints no run identity and
    the gate row has no key. Rejected at construction, which covers both the YAML
    load and the qiita.action reconstruction."""
    from qiita_common.actions import ActionDefinition

    step = {
        "step_type": StepType.SINGLETON,
        "container": "img:1",
        "entrypoint": "/opt/qiita/x.sh",
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = [
        {"step": "assemble", **step},
        {"action": gate},
    ]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "processing_idx" in str(exc_info.value)

    kwargs["steps"] = [
        {"step": "assemble", "params": {"processing_idx": "processing_idx"}, **step},
        {"action": gate},
    ]
    threaded = ActionDefinition(**kwargs)
    assert threaded.steps[-1].name == gate

    # The requirement rides on the gate entry, not on the workflow: an action with
    # neither is untouched.
    kwargs["steps"] = [{"step": "assemble", **step}]
    assert ActionDefinition(**kwargs).steps[0].name == "assemble"


def test_alignment_gate_without_a_threaded_alignment_idx_rejected():
    """An action declaring `finalize-alignment-sample` must thread `alignment_idx`
    through some step's `params:`. Unlike the assembly twin above, what is missing
    without it is not the KEY — the runner mints that off the gate entry itself — but
    the stamp: nothing would carry the identity onto the rows, so the gate would
    report a sample aligned under an identity none of its rows claim."""
    from qiita_common.actions import ActionDefinition

    step = {
        "step_type": StepType.SINGLETON,
        "container": "img:1",
        "entrypoint": "/opt/qiita/x.sh",
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = [
        {"step": "align", **step},
        {"action": "finalize-alignment-sample"},
    ]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "alignment_idx" in str(exc_info.value)

    kwargs["steps"] = [
        {"step": "align", "params": {"alignment_idx": "alignment_idx"}, **step},
        {"action": "finalize-alignment-sample"},
    ]
    threaded = ActionDefinition(**kwargs)
    assert threaded.steps[-1].name == "finalize-alignment-sample"

    # The `align` block workflow threads the same binding without declaring this gate
    # (it reconciles per block instead), so the requirement must not fire on it.
    kwargs["steps"] = [
        {"step": "align", "params": {"alignment_idx": "alignment_idx"}, **step},
        {"action": "reconcile-alignment-block"},
    ]
    assert ActionDefinition(**kwargs).steps[-1].name == "reconcile-alignment-block"


def _qc_workflow(*names: str) -> list[dict]:
    """`align`/`assemble` become steps threading their gate's identity; the rest are actions."""
    binding = {"align": "alignment_idx", "assemble": "processing_idx"}
    step = {
        "step_type": StepType.SINGLETON,
        "container": "img:1",
        "entrypoint": "/opt/qiita/x.sh",
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
    return [
        {"step": n, "params": {binding[n]: binding[n]}, **step} if n in binding else {"action": n}
        for n in names
    ]


@pytest.mark.parametrize(
    ("names", "match"),
    [
        (("assemble", "finalize-assembly-sample", "persist-qc-checks"), "assembly"),
        (
            ("assemble", "finalize-mask-sample", "finalize-assembly-sample", "persist-qc-checks"),
            "assembly",
        ),
        (
            ("align", "persist-qc-checks", "finalize-alignment-sample"),
            "finalize-alignment-sample",
        ),
        (("persist-qc-checks", "finalize-mask-sample"), "finalize-mask-sample"),
        (
            ("align", "finalize-mask-sample", "persist-qc-checks", "finalize-alignment-sample"),
            "finalize-alignment-sample",
        ),
    ],
)
def test_misplaced_persist_qc_checks_rejected(names, match):
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = _qc_workflow(*names)
    with pytest.raises(ValidationError, match=match):
        ActionDefinition(**kwargs)


@pytest.mark.parametrize(
    "names",
    [
        ("persist-qc-checks",),
        ("finalize-mask-sample", "persist-qc-checks"),
        ("align", "finalize-alignment-sample", "persist-qc-checks"),
        (
            "align",
            "assemble",
            "finalize-assembly-sample",
            "finalize-alignment-sample",
            "persist-qc-checks",
        ),
        ("align", "finalize-alignment-sample", "persist-qc-checks", "finalize-mask-sample"),
    ],
)
def test_persist_qc_checks_after_its_gate_accepted(names):
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = _qc_workflow(*names)
    assert [e.name for e in ActionDefinition(**kwargs).steps] == list(names)


def test_duplicate_action_names_allowed():
    """Two `action:` entries may share a name — they run in-process keyed on the
    step index, not the name (e.g. two `register-index` actions in the
    host-reference workflows)."""
    from qiita_common.actions import ActionDefinition, WorkflowAction

    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = [
        {
            "step": "build",
            "step_type": StepType.SINGLETON,
            "container": "img:1",
            "entrypoint": "/opt/qiita/x.sh",
            "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
        },
        {"action": "register-index", "inputs": ["rype_index_meta"]},
        {"action": "register-index", "inputs": ["minimap2_index_meta"]},
    ]
    a = ActionDefinition(**kwargs)
    register = [s for s in a.steps if isinstance(s, WorkflowAction)]
    assert [s.name for s in register] == ["register-index", "register-index"]
    assert [s.inputs for s in register] == [["rype_index_meta"], ["minimap2_index_meta"]]


def test_step_entry_rejects_neither_key():
    """An entry with neither `step:` nor `action:` falls through to the
    discriminator and fails with a missing-discriminator error."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = [{"name": "orphan"}]
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs)


def test_unknown_scope_rejected():
    """A scope string outside the Scope enum must be rejected at load time —
    YAML typos become deploy errors instead of runtime auth bypasses."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    # First entry is a real scope; second is the deliberate typo this test
    # exercises — keep the typo as a bare string so it doesn't have to
    # exist in the enum.
    kwargs["scopes"] = [Scope.FEATURE_MINT, "references:write"]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "unknown scope" in str(exc_info.value)
    assert "references:write" in str(exc_info.value)


def test_duplicate_scopes_rejected():
    """Duplicate scopes are meaningless and rejected."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["scopes"] = [Scope.FEATURE_MINT, Scope.FEATURE_MINT]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "duplicate" in str(exc_info.value)


def test_empty_scopes_allowed():
    """An action with no scopes is unusual but legal — audience and
    resource-ACL gates still apply."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["scopes"] = []
    a = ActionDefinition(**kwargs)
    assert a.scopes == []


def test_baseline_resources_walltime_must_be_positive():
    """walltime=PT0S is rejected by the field validator."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["walltime"] = "PT0S"
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "walltime must be positive" in str(exc_info.value)


def test_baseline_resources_rejects_zero_cpu_or_mem():
    """cpu and mem_gb are gt=0."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["cpu"] = 0
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs)

    kwargs2 = _minimal_action_kwargs()
    kwargs2["steps"][0]["baseline_resources"]["mem_gb"] = 0
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs2)


def test_baseline_resources_gpu_defaults_zero_and_rejects_negative():
    """gpu defaults to 0 and rejects negatives."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    # gpu omitted from baseline_resources
    a = ActionDefinition(**kwargs)
    assert a.steps[0].baseline_resources.gpu == 0

    kwargs2 = _minimal_action_kwargs()
    kwargs2["steps"][0]["baseline_resources"]["gpu"] = -1
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs2)


def test_target_kind_must_be_locked_value():
    """target_kind ∈ {study_prep, reference}."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["target_kind"] = "bogus"
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs)


def test_steps_required_non_empty():
    """At least one step entry is required."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"] = []
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs)


def test_audience_human_roles_must_be_known_values():
    """human_roles values must be SystemRole members."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["audience"] = {"service": False, "human_roles": ["super_admin"]}
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs)


def test_action_ceiling_uses_iso8601_walltime():
    """ActionCeiling shares BaselineResources's walltime parsing."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["action_ceiling"] = {
        "cpu": 8,
        "mem_gb": 32,
        "walltime": "PT2H30M",
        "gpu": 1,
    }
    a = ActionDefinition(**kwargs)
    assert a.action_ceiling.walltime == timedelta(hours=2, minutes=30)
    assert a.action_ceiling.gpu == 1


def test_baseline_resources_flat_shape_validates():
    """The flat population — cpu/mem_gb/walltime/gpu — that every existing
    workflow uses must keep validating cleanly."""
    from qiita_common.actions import BaselineResources

    br = BaselineResources(cpu=4, mem_gb=8, walltime=timedelta(hours=1))
    assert br.cpu == 4
    assert br.mem_gb == 8
    assert br.walltime == timedelta(hours=1)
    assert br.from_step_output is None
    assert br.profiles is None


def test_baseline_resources_lookup_shape_validates():
    """The lookup population — from_step_output + profiles — used by the
    bcl-convert workflow."""
    from qiita_common.actions import BaselineResources, FlatBaselineResources

    br = BaselineResources(
        from_step_output="instrument_model",
        profiles={
            "Illumina NovaSeq 6000": FlatBaselineResources(
                cpu=16, mem_gb=240, walltime=timedelta(hours=3)
            ),
            "Illumina iSeq": FlatBaselineResources(cpu=16, mem_gb=16, walltime=timedelta(hours=3)),
        },
    )
    assert br.from_step_output == "instrument_model"
    assert set(br.profiles) == {"Illumina NovaSeq 6000", "Illumina iSeq"}
    assert br.cpu is None
    assert br.mem_gb is None


def test_baseline_resources_rejects_neither_population():
    """An empty `baseline_resources: {}` block must fail fast."""
    from qiita_common.actions import BaselineResources

    with pytest.raises(ValidationError) as exc:
        BaselineResources()
    assert "must populate either flat fields" in str(exc.value)


def test_baseline_resources_rejects_mixed_populations():
    """A YAML that sets both flat and lookup fields is ambiguous."""
    from qiita_common.actions import BaselineResources, FlatBaselineResources

    with pytest.raises(ValidationError) as exc:
        BaselineResources(
            cpu=4,
            mem_gb=8,
            walltime=timedelta(hours=1),
            from_step_output="instrument_model",
            profiles={"X": FlatBaselineResources(cpu=2, mem_gb=4, walltime=timedelta(minutes=10))},
        )
    assert "cannot mix flat fields" in str(exc.value)


def test_baseline_resources_flat_requires_all_three_required_fields():
    """Setting just one or two flat fields is a partial population and rejects."""
    from qiita_common.actions import BaselineResources

    with pytest.raises(ValidationError) as exc:
        BaselineResources(cpu=4)
    assert "requires cpu, mem_gb, and walltime" in str(exc.value)


def test_baseline_resources_lookup_requires_both_fields():
    """from_step_output without profiles (or vice versa) is an incomplete lookup."""
    from qiita_common.actions import BaselineResources

    with pytest.raises(ValidationError) as exc:
        BaselineResources(from_step_output="instrument_model")
    assert "requires both from_step_output and profiles" in str(exc.value)


def test_baseline_resources_lookup_rejects_empty_profiles():
    """An empty profiles dict is a footgun — no key can possibly match."""
    from qiita_common.actions import BaselineResources

    with pytest.raises(ValidationError) as exc:
        BaselineResources(from_step_output="instrument_model", profiles={})
    assert "profiles must be non-empty" in str(exc.value)


def test_baseline_resources_walltime_zero_rejected_via_direct_construction():
    """Zero walltime is rejected by the field validator at the BaselineResources
    level (the older test goes through ActionDefinition; this one exercises
    the model directly to confirm the field-level guard fires before the
    structural exactly-one-population check)."""
    from qiita_common.actions import BaselineResources

    with pytest.raises(ValidationError) as exc:
        BaselineResources(cpu=4, mem_gb=8, walltime=timedelta(0))
    assert "walltime must be positive" in str(exc.value)


def test_action_ceiling_does_not_accept_lookup_fields():
    """Ceilings are always flat — a single upper bound. Accepting lookup
    fields on ActionCeiling would be semantically meaningless."""
    from qiita_common.actions import ActionCeiling

    with pytest.raises(ValidationError):
        ActionCeiling(  # type: ignore[call-arg]
            from_step_output="instrument_model",
            profiles={},
        )


def test_status_fields_default_to_none():
    """success_status / failure_status / target_status are all optional —
    a workflow that doesn't track a resource lifecycle leaves them unset
    and the runner skips status PATCHes."""
    from qiita_common.actions import ActionDefinition

    a = ActionDefinition(**_minimal_action_kwargs())
    assert a.success_status is None
    assert a.failure_status is None
    assert a.steps[0].target_status is None


def test_workflow_status_round_trip():
    """ActionDefinition round-trips success_status / failure_status and
    per-entry target_status through model_dump / model_validate."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["success_status"] = "active"
    kwargs["failure_status"] = "failed"
    kwargs["steps"][0]["target_status"] = "hashing"
    kwargs["steps"].append(
        {
            "action": "mint-features",
            "target_status": "minting",
            "inputs": ["manifest"],
            "outputs": ["feature_map"],
        }
    )

    a = ActionDefinition(**kwargs)
    assert a.success_status == "active"
    assert a.failure_status == "failed"
    assert a.steps[0].target_status == "hashing"
    assert a.steps[1].target_status == "minting"

    rehydrated = ActionDefinition.model_validate(a.model_dump(mode="json"))
    assert rehydrated.success_status == "active"
    assert rehydrated.failure_status == "failed"
    assert rehydrated.steps[0].target_status == "hashing"
    assert rehydrated.steps[1].target_status == "minting"


def test_when_and_params_default_empty():
    """`when` defaults to None (entry always runs) and `params` to an empty
    dict (no scalar build params) — an entry that declares neither behaves
    exactly as before."""
    from qiita_common.actions import ActionDefinition

    a = ActionDefinition(**_minimal_action_kwargs())
    assert a.steps[0].when is None
    assert a.steps[0].params == {}


def test_when_and_params_round_trip():
    """A WorkflowStep's `when` (conditional gate) and `params` (action_context
    key -> Inputs field) and a WorkflowAction's `when` survive
    model_dump / model_validate — the path each takes into the DB (sync stores
    `model_dump(mode="json")`; runtime reconstructs `ActionDefinition`)."""
    from qiita_common.actions import ActionDefinition, WorkflowAction, WorkflowStep

    kwargs = _minimal_action_kwargs()
    # Turn the lone container step into a native build step carrying when/params.
    kwargs["steps"][0] = {
        "step": "build_rype_index",
        "step_type": StepType.SINGLETON,
        "module": "qiita_compute_orchestrator.jobs.build_rype_index",
        "inputs": ["reference_sequence_chunks"],
        "params": {"rype_w": "w"},
        "when": "build_rype",
        "outputs": ["rype_index_meta"],
        "baseline_resources": {"cpu": 4, "mem_gb": 32, "walltime": "PT2H"},
    }
    kwargs["steps"].append(
        {
            "action": "register-index",
            "inputs": ["rype_index_meta"],
            "when": "build_rype",
            "outputs": [],
        }
    )

    a = ActionDefinition(**kwargs)
    assert isinstance(a.steps[0], WorkflowStep)
    assert a.steps[0].when == "build_rype"
    assert a.steps[0].params == {"rype_w": "w"}
    assert isinstance(a.steps[1], WorkflowAction)
    assert a.steps[1].when == "build_rype"

    rehydrated = ActionDefinition.model_validate(a.model_dump(mode="json"))
    assert rehydrated.steps[0].when == "build_rype"
    assert rehydrated.steps[0].params == {"rype_w": "w"}
    assert rehydrated.steps[1].when == "build_rype"


def test_status_fields_reject_blank_strings():
    """min_length=1 — passing an empty string for any status field is a
    sentinel-versus-empty smell, rejected so YAML authors notice."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["success_status"] = ""
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs)

    kwargs2 = _minimal_action_kwargs()
    kwargs2["steps"][0]["target_status"] = ""
    with pytest.raises(ValidationError):
        ActionDefinition(**kwargs2)


# --- WorkflowStep runtime-selection validator -----------------------------
# Shape-only: every step must declare exactly one of `container:` or
# `module:`. Prefix validation on `module` is enforced separately (not
# in this validator).


def test_workflow_step_native_module_form_validates():
    """A step with `module` set (and no container) validates cleanly."""
    from qiita_common.actions import ActionDefinition, WorkflowStep

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0] = {
        "step": "fastq",
        "step_type": StepType.SINGLETON,
        "module": FASTQ_TO_PARQUET_MODULE,
        "baseline_resources": {"cpu": 4, "mem_gb": 8, "walltime": "PT1H"},
    }
    a = ActionDefinition(**kwargs)
    assert isinstance(a.steps[0], WorkflowStep)
    assert a.steps[0].container is None
    assert a.steps[0].module == FASTQ_TO_PARQUET_MODULE


def test_workflow_step_rejects_both_container_and_module():
    """A step with both `container` and `module` is rejected — runtime
    must be unambiguous."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["module"] = "qiita_compute_orchestrator.jobs.x"
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "exactly one" in str(exc_info.value)


def test_workflow_step_rejects_neither_container_nor_module():
    """A step with neither runtime field is rejected."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    del kwargs["steps"][0]["container"]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "exactly one" in str(exc_info.value)


def test_workflow_step_container_requires_entrypoint():
    """A `container:` step with no `entrypoint:` is rejected at YAML-author /
    actions-sync time. Every container step is run as `apptainer exec <image>
    <entrypoint>`, and exec has no command without one (it does NOT fall back to
    the image's runscript), so apptainer would fail the SLURM job with "exec
    requires at least 2 arg(s)". Rejecting it here surfaces the mistake before any
    ticket runs — the gap that let the read-mask `lima` step ship without an
    entrypoint."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    del kwargs["steps"][0]["entrypoint"]
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    msg = str(exc_info.value)
    assert "'container' without 'entrypoint'" in msg
    assert "apptainer exec" in msg


def test_workflow_step_rejects_entrypoint_without_container():
    """`entrypoint` overrides a container's ENTRYPOINT — it's meaningless
    for native steps, which dispatch via `python -m`."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0] = {
        "step": "fastq",
        "step_type": StepType.SINGLETON,
        "module": FASTQ_TO_PARQUET_MODULE,
        "entrypoint": "/usr/local/bin/run",
        "baseline_resources": {"cpu": 4, "mem_gb": 8, "walltime": "PT1H"},
    }
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "entrypoint" in str(exc_info.value).lower()


def test_workflow_step_entrypoint_with_container_ok():
    """Container steps may set `entrypoint` to override the image's
    default ENTRYPOINT."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["entrypoint"] = "/usr/local/bin/qiita-hash"
    a = ActionDefinition(**kwargs)
    assert a.steps[0].entrypoint == "/usr/local/bin/qiita-hash"


def test_native_module_prefix_constant_value():
    """NATIVE_MODULE_PREFIX is the single source of truth for the allowed
    module path; CP sync, CO boot scan, and the wire validator all import it."""
    from qiita_common.actions import NATIVE_MODULE_PREFIX

    assert NATIVE_MODULE_PREFIX == "qiita_compute_orchestrator.jobs."


# ---------------------------------------------------------------------------
# derived_inputs (container-only PATH_DERIVED artifacts)
# ---------------------------------------------------------------------------


def test_workflow_step_derived_inputs_on_container_ok():
    """The happy path: a container step names an operator-provisioned artifact
    under PATH_DERIVED, keyed by the env var its entrypoint reads."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["derived_inputs"] = {"QIITA_CHECKM_DB": "checkm_data"}
    a = ActionDefinition(**kwargs)
    assert a.steps[0].derived_inputs == {"QIITA_CHECKM_DB": "checkm_data"}


def test_workflow_step_rejects_derived_inputs_on_native_step():
    """`derived_inputs` is a bind + env-forward into a container. A native step
    runs in the orchestrator's own env and reads PATH_DERIVED from its settings,
    so declaring it there is a contract error, not a no-op."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0] = {
        "step": "fastq",
        "step_type": StepType.SINGLETON,
        "module": FASTQ_TO_PARQUET_MODULE,
        "derived_inputs": {"QIITA_CHECKM_DB": "checkm_data"},
        "baseline_resources": {"cpu": 4, "mem_gb": 8, "walltime": "PT1H"},
    }
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "derived_inputs" in str(exc_info.value)


def test_workflow_step_rejects_absolute_derived_input():
    """Values are relative to the orchestrator's PATH_DERIVED. An absolute path
    would let a workflow name any host directory for the orchestrator to bind
    into a container."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["derived_inputs"] = {"QIITA_CHECKM_DB": "/etc"}
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "relative" in str(exc_info.value)


def test_workflow_step_rejects_traversing_derived_input():
    """Same containment rule, via `..` rather than a leading slash."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["derived_inputs"] = {"QIITA_CHECKM_DB": "../../etc"}
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "traverse" in str(exc_info.value)


def test_workflow_step_rejects_non_env_name_derived_input_key():
    """The key is interpolated into an `--env K=V` apptainer argument, so a
    stray `=` or space would corrupt the argument rather than fail."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["derived_inputs"] = {"not a var": "checkm_data"}
    with pytest.raises(ValidationError) as exc_info:
        ActionDefinition(**kwargs)
    assert "env var name" in str(exc_info.value)


def test_escalating_axes_are_exactly_mem_and_walltime():
    """Pins the axis list to the two the runner actually grows. `cpu`/`gpu` must
    stay out: nothing escalates them, so a step at the cpu ceiling forgoes
    nothing (long-read-assembly pins `cpu: 32` deliberately). A third axis added
    here without its escalation helper would make the guard flag workflows for a
    retry path that does not exist."""
    from qiita_common.actions import ESCALATING_RESOURCE_AXES

    assert ESCALATING_RESOURCE_AXES == ("mem_gb", "walltime")


def test_ceiling_axes_are_derived_from_the_model_and_contain_the_escalating_ones():
    """`CEILING_RESOURCE_AXES` must stay derived from `FlatBaselineResources`, so
    a resource field added to the model is covered by the over-ceiling check
    without anyone remembering to widen a list. The escalating axes must be a
    subset: an axis that escalates but that no ceiling bounds would make the
    headroom comparison read a ceiling attribute that does not exist."""
    from qiita_common.actions import (
        CEILING_RESOURCE_AXES,
        ESCALATING_RESOURCE_AXES,
        FlatBaselineResources,
    )

    assert CEILING_RESOURCE_AXES == tuple(FlatBaselineResources.model_fields)
    assert set(ESCALATING_RESOURCE_AXES) <= set(CEILING_RESOURCE_AXES)


def test_headroom_empty_when_every_axis_is_below_the_ceiling():
    """The baseline case: 8 GB / PT1H under a 64 GB / PT4H ceiling escalates on
    both axes, so nothing is reported."""
    from qiita_common.actions import ActionDefinition

    assert ActionDefinition(**_minimal_action_kwargs()).steps_without_escalation_headroom() == {}


def test_headroom_flags_a_step_pinned_at_the_memory_ceiling():
    """`mem_gb` equal to the ceiling is the long-read-assembly defect: the OOM
    escalator's grown value never exceeds the resolved one, so the first OOM is
    permanent. Walltime keeps its headroom here and must not be reported."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["mem_gb"] = 64  # == action_ceiling.mem_gb
    assert ActionDefinition(**kwargs).steps_without_escalation_headroom() == {"hash": ("mem_gb",)}


def test_headroom_flags_a_step_pinned_at_the_walltime_ceiling():
    """The TIMEOUT arm has the identical shape, and is reported on its own."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["walltime"] = "PT4H"  # == ceiling
    assert ActionDefinition(**kwargs).steps_without_escalation_headroom() == {"hash": ("walltime",)}


def test_headroom_flags_both_axes_and_reports_them_in_axis_order():
    """A step dead on both axes reports both, ordered as
    ESCALATING_RESOURCE_AXES declares them, so the message is stable."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["mem_gb"] = 64
    kwargs["steps"][0]["baseline_resources"]["walltime"] = "PT4H"
    assert ActionDefinition(**kwargs).steps_without_escalation_headroom() == {
        "hash": ("mem_gb", "walltime")
    }


def test_headroom_ignores_cpu_pinned_at_the_ceiling():
    """`cpu` at the ceiling is legal and deliberate — nothing escalates it. This
    is the false positive the guard must never produce, since long-read-assembly
    ships exactly this shape."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["cpu"] = 16  # == action_ceiling.cpu
    assert ActionDefinition(**kwargs).steps_without_escalation_headroom() == {}


def test_headroom_flags_a_baseline_above_the_ceiling():
    """`baseline > ceiling` is folded into the same report. The runner rejects it
    at dispatch, but nothing catches it at load — so without this it would ship
    as a workflow that cannot run at all. `steps_over_ceiling` is what reports it
    as the distinct, worse defect it is."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["mem_gb"] = 128  # > ceiling's 64
    assert ActionDefinition(**kwargs).steps_without_escalation_headroom() == {"hash": ("mem_gb",)}


def test_headroom_checks_every_lookup_profile_independently():
    """bcl-convert's shape: one step, one profile per instrument. A profile at
    the ceiling is dead even when its siblings have headroom, so each is
    reported under its own `name[profile]` label."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"] = {
        "from_step_output": "instrument_model",
        "profiles": {
            # Pinned on both axes — the NovaSeq X case.
            "big": {"cpu": 16, "mem_gb": 64, "walltime": "PT4H"},
            # Comfortably under the ceiling on both.
            "small": {"cpu": 16, "mem_gb": 16, "walltime": "PT1H"},
        },
    }
    assert ActionDefinition(**kwargs).steps_without_escalation_headroom() == {
        "hash[big]": ("mem_gb", "walltime")
    }


def test_headroom_ignores_action_entries():
    """`action:` entries run in-process in the control plane and declare no
    resources at all — they must not trip the guard or raise looking for a
    `baseline_resources` they do not have."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"].append({"action": "mint-features", "inputs": [], "outputs": []})
    assert ActionDefinition(**kwargs).steps_without_escalation_headroom() == {}


def test_over_ceiling_empty_when_every_axis_fits():
    """The two queries are independent: a step pinned exactly AT the ceiling has
    no escalation headroom but does not exceed it, so only the headroom query
    reports it. This is the distinction the shipped-workflow accept list depends
    on — an accept covers forgone escalation, never an unrunnable workflow."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"]["mem_gb"] = 64  # == ceiling
    action = ActionDefinition(**kwargs)
    assert action.steps_without_escalation_headroom() == {"hash": ("mem_gb",)}
    assert action.steps_over_ceiling() == {}


def test_over_ceiling_reports_each_exceeded_axis():
    """Unlike the headroom query, this one covers all four axes — it mirrors what
    the runner rejects at dispatch, and the runner rejects cpu and gpu too."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"].update(
        {"cpu": 32, "mem_gb": 128, "walltime": "PT8H", "gpu": 1}
    )  # ceiling is 16 / 64 / PT4H / 0
    assert ActionDefinition(**kwargs).steps_over_ceiling() == {
        "hash": ("cpu", "mem_gb", "walltime", "gpu")
    }


def test_over_ceiling_checks_lookup_profiles_too():
    """A lookup step is only ever as safe as its worst profile, and the runner
    resolves one profile per run — so an over-ceiling profile is reported under
    its own label even when its siblings fit."""
    from qiita_common.actions import ActionDefinition

    kwargs = _minimal_action_kwargs()
    kwargs["steps"][0]["baseline_resources"] = {
        "from_step_output": "instrument_model",
        "profiles": {
            "over": {"cpu": 16, "mem_gb": 128, "walltime": "PT1H"},
            "fits": {"cpu": 16, "mem_gb": 16, "walltime": "PT1H"},
        },
    }
    assert ActionDefinition(**kwargs).steps_over_ceiling() == {"hash[over]": ("mem_gb",)}


def test_as_flat_returns_the_declared_flat_values():
    """`as_flat` is the single narrowing of the Optional flat fields the
    exactly-one-population validator has already guaranteed; the runner's
    dispatch path and the headroom queries both resolve through it, so a drift
    here would desync what runs from what the guard checks."""
    from qiita_common.actions import BaselineResources

    br = BaselineResources(cpu=4, mem_gb=8, walltime=timedelta(hours=1), gpu=2)
    flat = br.as_flat()
    assert (flat.cpu, flat.mem_gb, flat.walltime, flat.gpu) == (4, 8, timedelta(hours=1), 2)


def test_as_flat_defaults_gpu_to_zero():
    """Every shipped YAML omits `gpu:`, so the default must survive the round
    trip rather than becoming None and tripping the ceiling comparison."""
    from qiita_common.actions import BaselineResources

    assert BaselineResources(cpu=4, mem_gb=8, walltime=timedelta(hours=1)).as_flat().gpu == 0


def test_as_flat_rejects_the_lookup_population():
    """The lookup population resolves to a different profile per run, so there is
    no single flat answer — asking for one is a caller bug, not a value to
    invent."""
    from qiita_common.actions import BaselineResources, FlatBaselineResources

    br = BaselineResources(
        from_step_output="instrument_model",
        profiles={"x": FlatBaselineResources(cpu=1, mem_gb=1, walltime=timedelta(hours=1))},
    )
    with pytest.raises(AssertionError, match="lookup population"):
        br.as_flat()


def test_ingest_registry_derives_its_id_sets():
    """The per-sample ids and the demux ids are read off INGEST_ACTIONS, and the
    ENA download, which reads live pool membership, is neither."""
    from qiita_common.actions import (
        BAM_TO_PARQUET_ACTION_ID,
        BCL_CONVERT_ACTION_ID,
        DOWNLOAD_ENA_STUDY_ACTION_ID,
        FASTQ_TO_PARQUET_ACTION_ID,
        GOLAY_DEMUX_ACTION_ID,
        GOLAY_DEMUX_FASTQ_ACTION_ID,
        INGEST_ACTIONS,
        PER_SAMPLE_INGEST_ACTION_IDS,
        POOL_DEMUX_ACTION_IDS,
    )

    per_sample = {FASTQ_TO_PARQUET_ACTION_ID, BAM_TO_PARQUET_ACTION_ID}
    assert set(PER_SAMPLE_INGEST_ACTION_IDS) == per_sample
    assert set(POOL_DEMUX_ACTION_IDS) == {
        BCL_CONVERT_ACTION_ID,
        GOLAY_DEMUX_ACTION_ID,
        GOLAY_DEMUX_FASTQ_ACTION_ID,
    }
    by_id = {a.action_id: a for a in INGEST_ACTIONS}
    assert len(by_id) == len(INGEST_ACTIONS)
    assert by_id[DOWNLOAD_ENA_STUDY_ACTION_ID].proves_empty is False


@pytest.mark.parametrize(
    ("scope", "roster_key", "proves_empty", "match"),
    [
        ("per_sample", "sample_map", True, "per-sample ingest has no roster"),
        ("pool", None, True, "without a roster cannot prove empty"),
    ],
)
def test_ingest_action_refuses_an_inconsistent_row(scope, roster_key, proves_empty, match):
    from qiita_common.actions import IngestAction, IngestScope

    with pytest.raises(ValueError, match=match):
        IngestAction("x", IngestScope(scope), roster_key, proves_empty=proves_empty)
