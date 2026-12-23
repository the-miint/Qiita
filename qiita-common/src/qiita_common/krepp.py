"""Names the control plane and the krepp jobs share."""

from __future__ import annotations

# The workflow context key naming the build (`qiita.reference_index.reference_index_idx`).
REFERENCE_INDEX_IDX_BINDING = "reference_index_idx"

# krepp's row in miint's `miint_versions()`
# (https://the-miint.github.io/duckdb-miint/phylogeny/,
# `duckdb_miint.linked_library_version`), whose version is the placer version of a krepp
# placement (`qiita_common.placement_constants.PLACER_VERSION_BINDING`).
KREPP_LIBRARY = "krepp-version"


# The workflow context key naming the reference whose active krepp build a placement
# uses (`qiita.reference.reference_idx`).
PLACEMENT_REFERENCE_IDX_BINDING = "placement_reference_idx"

# What the control plane binds before the step loop for a placement step: the build
# the ticket is fixed to (`qiita.work_ticket.reference_index_idx`), its folder relative
# to PATH_DERIVED, and the sha256 of its SHA256SUMS, as strings (`params:` values are).
PLACEMENT_BUILD_IDX_BINDING = "placement_build_idx"
PLACEMENT_BUILD_PATH_BINDING = "placement_build_path"
PLACEMENT_BUILD_SUMS_SHA256_BINDING = "placement_build_sums_sha256"
