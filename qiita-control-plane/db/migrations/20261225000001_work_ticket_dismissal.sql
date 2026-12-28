-- migrate:up

-- The foreign keys take SHARE ROW EXCLUSIVE locks on qiita.work_ticket and
-- qiita.principal, and the running API's writes to them queue behind the wait.
-- SET LOCAL bounds it for this file's transaction; when it runs out, rerun
-- `make migrate`. The value and the reason for it are those of the migration
-- that adds api_token.origin.
SET LOCAL lock_timeout = '3s';

-- The originator's dismissals of a ticket from "needs your attention", one row per
-- state dismissed. Which tickets may be dismissed, when a ticket counts as
-- dismissed, and which rows a rerun deletes: `qiita_control_plane.ticket_dismissal`.
CREATE TABLE qiita.work_ticket_dismissal (
    -- CASCADE: a dismissal is a note on its ticket and goes with it, as the
    -- ticket's progress rows do (`work_ticket_step`).
    work_ticket_idx   BIGINT NOT NULL
        REFERENCES qiita.work_ticket(work_ticket_idx) ON DELETE CASCADE,
    dismissed_state   qiita.work_ticket_state NOT NULL
        CONSTRAINT work_ticket_dismissal_state_dismissable
        CHECK (dismissed_state IN ('failed', 'completed')),
    dismissed_by_idx  BIGINT NOT NULL REFERENCES qiita.principal(idx) ON DELETE RESTRICT,
    dismissed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (work_ticket_idx, dismissed_state)
);

COMMENT ON TABLE qiita.work_ticket_dismissal IS
    'A ticket that its originator took off "needs your attention", one row per'
    ' state dismissed. The rules are in the qiita_control_plane.ticket_dismissal'
    ' module.';


-- migrate:down

-- Bounds this half's lock waits as the migrate:up half's are, for the reason given
-- there.
SET LOCAL lock_timeout = '3s';

DROP TABLE qiita.work_ticket_dismissal;
