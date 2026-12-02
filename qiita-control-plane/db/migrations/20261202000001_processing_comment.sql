-- The table comment on qiita.processing names the three kinds of row it holds
-- (assembly runs, amplicon runs and placements) and where each kind's params are built.

-- migrate:up

COMMENT ON TABLE qiita.processing IS
    'CP-minted processing-run identity: one row per distinct workflow + version + '
    'result-affecting params, deduplicated on params_hash (SHA-256 of the canonical '
    'params JSON) so the same params resolve to the same processing_idx fleet-wide. '
    'Three kinds of row: an assembly run (gated per sample by qiita.assembly_sample) '
    'and an amplicon run (gated by qiita.amplicon_sample), whose canonical params '
    'the control plane''s runner builds in _build_processing_params; and a placement '
    'of an assembly run on a reference build (workflow ''placement'', no per-sample '
    'gate), whose params it builds in placement_processing_params. Mint via '
    'qiita.mint_processing (idempotent upsert on params_hash, EXCEPT that a '
    'status=''deprecated'' row is refused rather than returned).';

-- migrate:down

COMMENT ON TABLE qiita.processing IS
    'CP-minted processing-run identity. One row per distinct assembly run — the '
    'workflow + version + result-affecting params (mask_idx, assembler); '
    'deduplicated on params_hash (SHA-256 of the canonical params JSON) so the '
    'same params resolve to the same processing_idx fleet-wide. Mint via '
    'qiita.mint_processing (idempotent upsert on params_hash, EXCEPT that a '
    'status=''deprecated'' row is refused rather than returned); the canonical '
    'params are built CP-side in the runner _build_processing_params.';
