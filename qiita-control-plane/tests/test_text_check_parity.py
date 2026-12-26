"""Each column in TEXT_CHECK_TWINS: its CHECK allows exactly its StrEnum's values.

The CHECK is read back through `pg_get_constraintdef`, which renders an
`IN (...)` list as `CHECK ((col = ANY (ARRAY['a'::text, 'b'::text])))`. These
twins are TEXT/CHECK rather than Postgres ENUMs, so `test_enum_parity` does not
cover them (CLAUDE.md, "Enum parity").
"""

import re
from enum import StrEnum

import pytest
from qiita_common.auth_constants import TokenOrigin
from qiita_common.models import (
    TraditionalKnowledgeAnswer,
    UiColorScheme,
    UiDensity,
    UiLanguage,
)
from qiita_common.models._base import ComputeTarget
from qiita_common.models.ena_import import DownloadSource, IntegrityCheck
from qiita_common.models.output_equivalence import (
    DefinitionKind,
    DefinitionSettingsEditKind,
    OutputEquivalenceEventType,
    OutputEquivalenceVerdict,
)
from qiita_common.models.prep_sample_qc_check import QcCheck, QcCheckState, QcSeverity
from qiita_common.models.processing import ProcessingStatus
from qiita_common.models.reference import GenomeSource, ReferenceIndexState, ReferenceStatus
from qiita_common.models.sequencing import AlignmentDefinitionStatus, MaskDefinitionStatus
from qiita_common.models.upload import EmailReceiptStatus, UploadStatus
from qiita_common.models.work_ticket import StepProgressState

pytestmark = pytest.mark.db

# (table in the qiita schema, CHECK constraint, its StrEnum twin). Left out:
# `reference.kind`, whose twin `ReferenceKind` is a Literal, not a StrEnum;
# `auth_event.event_type`, which has no CHECK; and `ena_import_batch_item.state`,
# whose `BatchItemState` also holds `done` and `completed_partial`, states the batch
# status rolls up for display and the CHECK does not allow.
TEXT_CHECK_TWINS: list[tuple[str, str, type[StrEnum]]] = [
    ("alignment_definition", "alignment_definition_status_check", AlignmentDefinitionStatus),
    ("api_token", "api_token_origin_check", TokenOrigin),
    ("definition_settings_edit", "definition_settings_edit_definition_kind_check", DefinitionKind),
    (
        "definition_settings_edit",
        "definition_settings_edit_edit_kind_check",
        DefinitionSettingsEditKind,
    ),
    ("email_receipt", "email_receipt_status_check", EmailReceiptStatus),
    ("genome", "genome_source_check", GenomeSource),
    ("mask_definition", "mask_definition_status_check", MaskDefinitionStatus),
    ("output_equivalence", "output_equivalence_definition_kind_check", DefinitionKind),
    ("output_equivalence", "output_equivalence_verdict_check", OutputEquivalenceVerdict),
    (
        "output_equivalence_event",
        "output_equivalence_event_event_check",
        OutputEquivalenceEventType,
    ),
    (
        "output_equivalence_event",
        "output_equivalence_event_verdict_check",
        OutputEquivalenceVerdict,
    ),
    ("prep_sample_qc_check", "prep_sample_qc_check_check_values", QcCheck),
    ("prep_sample_qc_check", "prep_sample_qc_check_severity_values", QcSeverity),
    ("prep_sample_qc_check", "prep_sample_qc_check_state_values", QcCheckState),
    ("processing", "processing_status_check", ProcessingStatus),
    ("reference", "reference_status_check", ReferenceStatus),
    ("reference_index", "reference_index_state_check", ReferenceIndexState),
    ("sequenced_sample", "sequenced_sample_download_integrity_check_check", IntegrityCheck),
    ("sequenced_sample", "sequenced_sample_reads_source_check", DownloadSource),
    ("study", "study_traditional_knowledge_check", TraditionalKnowledgeAnswer),
    ("upload", "upload_status_check", UploadStatus),
    ("user", "user_ui_language_check", UiLanguage),
    ("user", "user_ui_color_scheme_check", UiColorScheme),
    ("user", "user_ui_density_check", UiDensity),
    ("work_ticket_step", "work_ticket_step_compute_target_check", ComputeTarget),
    ("work_ticket_step", "work_ticket_step_state_check", StepProgressState),
]


@pytest.mark.parametrize(
    ("table", "constraint", "enum_cls"),
    TEXT_CHECK_TWINS,
    ids=[constraint for _, constraint, _ in TEXT_CHECK_TWINS],
)
async def test_text_check_allows_exactly_its_strenum(postgres_pool, table, constraint, enum_cls):
    check_def = await postgres_pool.fetchval(
        "SELECT pg_get_constraintdef(c.oid)"
        "  FROM pg_constraint c"
        "  JOIN pg_class ct ON ct.oid = c.conrelid"
        "  JOIN pg_namespace cn ON cn.oid = ct.relnamespace"
        " WHERE c.contype = 'c' AND cn.nspname = 'qiita' AND ct.relname = $1"
        "   AND c.conname = $2",
        table,
        constraint,
    )
    assert check_def is not None, f"qiita.{table} has no CHECK {constraint}"
    assert set(re.findall(r"'([^']*)'::text", check_def)) == {v.value for v in enum_cls}, check_def
