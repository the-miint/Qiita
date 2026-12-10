-- Comment only; no schema change. The function's COMMENT names the per-value
-- exception by the term that the tables, routes and docs use: a field exception.

-- migrate:up

COMMENT ON FUNCTION qiita.metadata_field_tier(qiita.tier, qiita.tier, qiita.tier) IS
    'The tier a metadata field requires, before any field exception. '
    'Definition: docs/architecture/data-model.md, "Metadata visibility tiers".';

-- migrate:down

COMMENT ON FUNCTION qiita.metadata_field_tier(qiita.tier, qiita.tier, qiita.tier) IS
    'The tier a metadata field requires, before any per-value exception. '
    'Definition: docs/architecture/data-model.md, "Metadata visibility tiers".';
