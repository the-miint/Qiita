-- migrate:up

-- The foreign key to qiita.user takes a SHARE ROW EXCLUSIVE lock on that table,
-- and the running API's writes to it queue behind the wait. SET LOCAL bounds it
-- for this file's transaction; when it runs out, rerun `make migrate`. The
-- value and the reason for it are those of the migration that adds
-- api_token.origin.
SET LOCAL lock_timeout = '3s';

-- One row per (user, terms version) the user accepted. Accepting the terms also
-- confirms ENA's access-and-benefit-sharing statement, which is a section of the
-- same file, so one row records both. The version is the terms file's version
-- line (`qiita_control_plane.terms`); a user who has no row for the current
-- version is refused by the API until they accept it (`auth.terms_gate`).
-- The matching `terms_accept` auth_event is written in the same transaction.
CREATE TABLE qiita.terms_acceptance (
    principal_idx  BIGINT NOT NULL
                   REFERENCES qiita.user(principal_idx) ON DELETE CASCADE,
    version        TEXT NOT NULL CONSTRAINT terms_acceptance_version_nonempty
                   CHECK (version <> ''),
    accepted_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (principal_idx, version)
);

COMMENT ON TABLE qiita.terms_acceptance IS
    'Which terms-of-use versions each user accepted, and when. Written by'
    ' POST /api/v1/terms/acceptance; read by the terms gate when a human calls a'
    ' route that resolves a principal and does not answer them as the caller.';

-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

DROP TABLE qiita.terms_acceptance;
