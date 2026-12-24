-- migrate:up

-- The study owner's answer to whether traditional knowledge associated with the
-- study's genetic resources was used (CBD Decision 16/2, paragraph 10(c)). ENA
-- has no field for it, so it is stored here only. Set by
-- PUT /api/v1/study/{study_idx}/traditional-knowledge, which records who answered
-- and when on every change; `unanswered` is the default and is never set back.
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

-- migrate:down

ALTER TABLE qiita.study
    DROP CONSTRAINT study_traditional_knowledge_answered_check,
    DROP COLUMN traditional_knowledge_answered_at,
    DROP COLUMN traditional_knowledge_answered_by_idx,
    DROP COLUMN traditional_knowledge;
