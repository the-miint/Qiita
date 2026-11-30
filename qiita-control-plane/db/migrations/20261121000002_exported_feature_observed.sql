-- Add the `observed_feature` kind to qiita.exported_feature: a feature Qiita
-- observed itself (an amplicon sequence variant), with no reference to pair with.
-- It is `feature_idx` alone and never carries an accession, so its handle is always
-- the GENERATED 'QF' || idx, and the published-namespace index needs no change.

-- migrate:up

ALTER TABLE qiita.exported_feature
    DROP CONSTRAINT exported_feature_entity_kind_known;
ALTER TABLE qiita.exported_feature
    ADD CONSTRAINT exported_feature_entity_kind_known
    CHECK (entity_kind IN ('genome', 'feature', 'observed_feature'));

-- A reference_idx is present exactly when the row is a reference feature: a `genome`
-- has neither, a `feature` has both, an `observed_feature` has feature_idx alone. A
-- retired row is exempt, as every other shape CHECK here is, because a detach NULLs
-- the columns these test.
ALTER TABLE qiita.exported_feature
    DROP CONSTRAINT exported_feature_reference_pairs_with_feature;
ALTER TABLE qiita.exported_feature
    ADD CONSTRAINT exported_feature_reference_iff_feature_kind
    CHECK (retired OR (reference_idx IS NOT NULL) = (entity_kind = 'feature'));

-- One live identifier per observed feature, so the mint is an idempotent upsert. Its
-- own index because the reference-feature one keys on (reference_idx, feature_idx),
-- and a NULL reference_idx is distinct to a unique index.
CREATE UNIQUE INDEX exported_feature_live_observed_feature
    ON qiita.exported_feature (feature_idx)
    WHERE NOT retired AND entity_kind = 'observed_feature';

-- The detach trigger names the entity it severed; an observed feature has no reference,
-- so its reason names the feature alone rather than "of reference " with nothing after.
-- 20260813000000_exported_feature.sql explains the rest of the function, unchanged here.
CREATE OR REPLACE FUNCTION qiita.retire_detached_exported_feature()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    severed TEXT;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF NEW.entity_kind IS DISTINCT FROM OLD.entity_kind THEN
            RAISE EXCEPTION
                'exported_feature.entity_kind is immutable (idx %): it decides whether '
                'this row still reserves its accession after retirement', OLD.idx;
        END IF;
        IF NEW.accession IS DISTINCT FROM OLD.accession
           OR NEW.accession_published IS DISTINCT FROM OLD.accession_published THEN
            RAISE EXCEPTION
                'exported_feature.accession/accession_published are immutable (idx %): '
                'export_feature_id is generated from them, and a published handle '
                'must not change under a later edit', OLD.idx;
        END IF;
    END IF;
    IF NEW.retired THEN
        RETURN NEW;
    END IF;
    IF NEW.genome_idx IS NULL AND OLD.genome_idx IS NOT NULL THEN
        severed := format('genome %s', OLD.genome_idx);
    ELSIF NEW.feature_idx IS NULL AND OLD.feature_idx IS NOT NULL THEN
        -- An observed feature has no reference to name.
        severed := CASE OLD.entity_kind
            WHEN 'observed_feature' THEN format('observed feature %s', OLD.feature_idx)
            ELSE format('feature %s of reference %s', OLD.feature_idx, OLD.reference_idx)
        END;
    ELSIF NEW.reference_idx IS NULL AND OLD.reference_idx IS NOT NULL THEN
        severed := format('reference %s', OLD.reference_idx);
    ELSE
        RETURN NEW;
    END IF;
    NEW.retired := true;
    NEW.retired_at := now();
    NEW.retire_reason := format(
        '%s was deleted; the entity this identifier named no longer exists', severed
    );
    RETURN NEW;
END;
$$;

-- migrate:down

-- The detach trigger as 20260813000000_exported_feature.sql wrote it.
CREATE OR REPLACE FUNCTION qiita.retire_detached_exported_feature()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    severed TEXT;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF NEW.entity_kind IS DISTINCT FROM OLD.entity_kind THEN
            RAISE EXCEPTION
                'exported_feature.entity_kind is immutable (idx %): it decides whether '
                'this row still reserves its accession after retirement', OLD.idx;
        END IF;
        IF NEW.accession IS DISTINCT FROM OLD.accession
           OR NEW.accession_published IS DISTINCT FROM OLD.accession_published THEN
            RAISE EXCEPTION
                'exported_feature.accession/accession_published are immutable (idx %): '
                'export_feature_id is generated from them, and a published handle '
                'must not change under a later edit', OLD.idx;
        END IF;
    END IF;
    IF NEW.retired THEN
        RETURN NEW;
    END IF;
    IF NEW.genome_idx IS NULL AND OLD.genome_idx IS NOT NULL THEN
        severed := format('genome %s', OLD.genome_idx);
    ELSIF NEW.feature_idx IS NULL AND OLD.feature_idx IS NOT NULL THEN
        severed := format('feature %s of reference %s', OLD.feature_idx, OLD.reference_idx);
    ELSIF NEW.reference_idx IS NULL AND OLD.reference_idx IS NOT NULL THEN
        severed := format('reference %s', OLD.reference_idx);
    ELSE
        RETURN NEW;
    END IF;
    NEW.retired := true;
    NEW.retired_at := now();
    NEW.retire_reason := format(
        '%s was deleted; the entity this identifier named no longer exists', severed
    );
    RETURN NEW;
END;
$$;

-- The restored checks admit no observed_feature row, retired or not.
DELETE FROM qiita.exported_feature WHERE entity_kind = 'observed_feature';

DROP INDEX qiita.exported_feature_live_observed_feature;

ALTER TABLE qiita.exported_feature
    DROP CONSTRAINT exported_feature_reference_iff_feature_kind;
ALTER TABLE qiita.exported_feature
    ADD CONSTRAINT exported_feature_reference_pairs_with_feature
    CHECK (retired OR (feature_idx IS NULL) = (reference_idx IS NULL));

ALTER TABLE qiita.exported_feature
    DROP CONSTRAINT exported_feature_entity_kind_known;
ALTER TABLE qiita.exported_feature
    ADD CONSTRAINT exported_feature_entity_kind_known
    CHECK (entity_kind IN ('genome', 'feature'));
