-- migrate:up

-- The originator's dismissal of a ticket from "needs your attention": a FAILED
-- ticket with failure_type retriable, or a COMPLETED ticket with a follow_on_error.
-- Written by `ticket_dismissal.dismiss_work_ticket` (POST
-- /api/v1/work-ticket/{idx}/dismiss), which refuses every other ticket and caller.
-- The ticket is hidden only while its state equals `dismissed_state`, so a
-- dismissed follow-on error does not hide a later failure of the same ticket.
-- `ticket_redrive.reset_ticket_to_pending` deletes the row when it resets a FAILED
-- or CANCELLED ticket, so a rerun's new failure is listed again; a reset from
-- COMPLETED keeps it, as follow_on_error survives that reset.
CREATE TABLE qiita.work_ticket_dismissal (
    -- CASCADE: a dismissal is a note on its ticket and goes with it, as the
    -- ticket's progress rows do (`work_ticket_step`).
    work_ticket_idx   BIGINT PRIMARY KEY
        REFERENCES qiita.work_ticket(work_ticket_idx) ON DELETE CASCADE,
    dismissed_state   qiita.work_ticket_state NOT NULL
        CONSTRAINT work_ticket_dismissal_state_dismissable
        CHECK (dismissed_state IN ('failed', 'completed')),
    dismissed_by_idx  BIGINT NOT NULL REFERENCES qiita.principal(idx) ON DELETE RESTRICT,
    dismissed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE qiita.work_ticket_dismissal IS
    'A ticket its originator took off "needs your attention". It counts as dismissed'
    ' only while its state equals dismissed_state. A rerun from failed or cancelled'
    ' deletes the row.';


-- migrate:down

DROP TABLE qiita.work_ticket_dismissal;
