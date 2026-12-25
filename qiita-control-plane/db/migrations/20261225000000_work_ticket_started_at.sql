-- migrate:up

-- When the ticket's current run started: the runner's fresh claim
-- (`runner._db._claim_for_dispatch` with no `resume_from`) sets it as it moves the
-- ticket from PENDING to PROCESSING. A startup resume's claim leaves it as it was,
-- so a restart does not restart the clock of a ticket that was already running, and
-- `ticket_redrive.reset_ticket_to_pending` clears it, so a rerun starts a new one.
-- NULL on a ticket no claim has run since the column was added.
ALTER TABLE qiita.work_ticket
    ADD COLUMN started_at TIMESTAMPTZ;

COMMENT ON COLUMN qiita.work_ticket.started_at IS
    'When the runner''s fresh claim moved the ticket from pending to processing. A'
    ' startup resume leaves it; a rerun''s reset to pending clears it. NULL before'
    ' the first claim.';


-- migrate:down

ALTER TABLE qiita.work_ticket
    DROP COLUMN IF EXISTS started_at;
