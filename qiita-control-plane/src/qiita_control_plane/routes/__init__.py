"""Control plane API routes."""

from fastapi import APIRouter
from qiita_common.auth_constants import API_PREFIX

from ..route_class import DeclaredMethodsRoute
from .action import router as action_router
from .admin import router as admin_router
from .alignment import alignment_definition_router, alignment_router
from .assembly import assembly_router
from .auth import router as auth_router
from .biosample import biosample_router as biosample_top_level_router
from .biosample import global_field_router as biosample_global_field_router
from .biosample import router as biosample_router
from .definition_group import router as definition_group_router
from .definition_settings import router as definition_settings_router
from .ena_import import router as ena_import_batch_router
from .exported_feature import router as exported_feature_router
from .exported_identifier import router as exported_identifier_router
from .exported_processing import router as exported_processing_router
from .feature_table import router as feature_table_router
from .host_contig_flag import router as host_contig_flag_router
from .host_filter_profile import router as host_filter_profile_router
from .missing_value_reason import router as missing_value_reason_router
from .output_equivalence import router as output_equivalence_router
from .prep_protocol import router as prep_protocol_router
from .prep_sample import global_field_router as prep_sample_global_field_router
from .prep_sample import router as prep_sample_router
from .prep_sample import study_scoped_router as prep_sample_study_router
from .prep_sample_qc_check import router as prep_sample_qc_check_router
from .processing import processing_router
from .read import read_router
from .read_masked import mask_definition_router, read_masked_router
from .read_masked_export import read_masked_export_router
from .reference import router as reference_router
from .reference_derivation import router as reference_derivation_router
from .run_folder import router as run_folder_router
from .sequence_range import router as sequence_range_router
from .sequenced_sample import router as sequenced_sample_run_router
from .sequenced_sample import (
    sequenced_sample_router as sequenced_sample_top_level_router,
)
from .sequenced_sample import (
    study_scoped_router as sequenced_sample_study_router,
)
from .sequencing_run import router as sequencing_router
from .study import router as study_router
from .study_access import router as study_access_router
from .terms import router as terms_router
from .translation import router as translation_router
from .upload import router as upload_router
from .user import router as user_router
from .work_ticket import router as work_ticket_router

api_router = APIRouter(prefix=API_PREFIX, route_class=DeclaredMethodsRoute)
api_router.include_router(reference_router)
api_router.include_router(host_contig_flag_router)
api_router.include_router(reference_derivation_router)
api_router.include_router(host_filter_profile_router)
api_router.include_router(biosample_router)
api_router.include_router(biosample_top_level_router)
api_router.include_router(biosample_global_field_router)
api_router.include_router(sequencing_router)
api_router.include_router(sequenced_sample_run_router)
api_router.include_router(sequenced_sample_study_router)
api_router.include_router(sequenced_sample_top_level_router)
api_router.include_router(sequence_range_router)
api_router.include_router(prep_sample_qc_check_router)
api_router.include_router(mask_definition_router)
api_router.include_router(read_masked_router)
api_router.include_router(read_masked_export_router)
api_router.include_router(read_router)
api_router.include_router(alignment_definition_router)
api_router.include_router(alignment_router)
api_router.include_router(assembly_router)
api_router.include_router(processing_router)
api_router.include_router(prep_protocol_router)
api_router.include_router(missing_value_reason_router)
api_router.include_router(prep_sample_router)
api_router.include_router(prep_sample_study_router)
api_router.include_router(prep_sample_global_field_router)
api_router.include_router(exported_feature_router)
api_router.include_router(exported_processing_router)
api_router.include_router(exported_identifier_router)
api_router.include_router(study_router)
api_router.include_router(study_access_router)
api_router.include_router(feature_table_router)
api_router.include_router(run_folder_router)
api_router.include_router(upload_router)
api_router.include_router(user_router)
api_router.include_router(auth_router)
api_router.include_router(terms_router)
api_router.include_router(admin_router)
api_router.include_router(output_equivalence_router)
api_router.include_router(translation_router)
api_router.include_router(definition_group_router)
api_router.include_router(definition_settings_router)
api_router.include_router(work_ticket_router)
api_router.include_router(action_router)
api_router.include_router(ena_import_batch_router)
