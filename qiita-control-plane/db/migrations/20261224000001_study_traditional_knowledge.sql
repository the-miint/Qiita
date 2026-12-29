-- migrate:up

-- The ALTER TABLE below waits for an ACCESS EXCLUSIVE lock on qiita.study, and
-- its foreign key for a SHARE ROW EXCLUSIVE lock on qiita.principal. The
-- running API's reads and writes on qiita.study queue behind the first wait,
-- and its writes to qiita.principal behind the second. SET LOCAL bounds both
-- for this file's transaction; when it runs out, rerun `make migrate`. The
-- value and the reason for it are those of the migration that adds
-- api_token.origin.
SET LOCAL lock_timeout = '3s';

-- The study owner's traditional-knowledge answer
-- (qiita_common.models.TraditionalKnowledgeAnswer says what is asked). ENA has no
-- field for it, so it is stored here only. Set by
-- PUT /api/v1/study/{study_idx}/traditional-knowledge, which records who answered
-- and when on every change; `unanswered` is the default.
ALTER TABLE qiita.study
    -- Mirrored by qiita_common.models.TraditionalKnowledgeAnswer. Stored as
    -- TEXT/CHECK, not a Postgres ENUM — see CLAUDE.md "Enum parity". Keep both
    -- sides in sync by hand.
    ADD COLUMN traditional_knowledge TEXT NOT NULL DEFAULT 'unanswered'
        CONSTRAINT study_traditional_knowledge_check
        CHECK (traditional_knowledge IN ('unanswered', 'used', 'not_used')),
    ADD COLUMN traditional_knowledge_answered_by_idx BIGINT
        REFERENCES qiita.principal(idx) ON DELETE RESTRICT,
    ADD COLUMN traditional_knowledge_answered_at TIMESTAMPTZ,
    -- Who answered and when are set exactly when there is an answer.
    ADD CONSTRAINT study_traditional_knowledge_answered_check CHECK (
        (traditional_knowledge = 'unanswered'
            AND traditional_knowledge_answered_by_idx IS NULL
            AND traditional_knowledge_answered_at IS NULL)
        OR (traditional_knowledge <> 'unanswered'
            AND traditional_knowledge_answered_by_idx IS NOT NULL
            AND traditional_knowledge_answered_at IS NOT NULL)
    );

-- Once answered, a study stays answered: the owner may change the answer between
-- `used` and `not_used`, and no write sets it back to `unanswered`. This trigger
-- holds the rule for every writer; the PUT route's body model does not offer
-- `unanswered` either.
CREATE FUNCTION qiita.tg_study_traditional_knowledge_no_reset() RETURNS trigger AS $$
BEGIN
    IF OLD.traditional_knowledge <> 'unanswered'
            AND NEW.traditional_knowledge = 'unanswered' THEN
        RAISE EXCEPTION 'traditional_knowledge is answered (%); it cannot be set back to unanswered',
            OLD.traditional_knowledge
            USING ERRCODE = 'check_violation', SCHEMA = TG_TABLE_SCHEMA,
                TABLE = TG_TABLE_NAME, COLUMN = 'traditional_knowledge';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER study_traditional_knowledge_no_reset
    BEFORE UPDATE OF traditional_knowledge ON qiita.study
    FOR EACH ROW EXECUTE FUNCTION qiita.tg_study_traditional_knowledge_no_reset();

-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

DROP TRIGGER study_traditional_knowledge_no_reset ON qiita.study;
DROP FUNCTION qiita.tg_study_traditional_knowledge_no_reset();

ALTER TABLE qiita.study
    DROP CONSTRAINT study_traditional_knowledge_answered_check,
    DROP COLUMN traditional_knowledge_answered_at,
    DROP COLUMN traditional_knowledge_answered_by_idx,
    DROP COLUMN traditional_knowledge;
