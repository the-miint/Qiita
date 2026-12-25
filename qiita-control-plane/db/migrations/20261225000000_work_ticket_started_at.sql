-- migrate:up

ALTER TABLE qiita.work_ticket
    ADD COLUMN started_at TIMESTAMPTZ;

COMMENT ON COLUMN qiita.work_ticket.started_at IS
    'When the ticket''s current run started: set when the runner claims a pending'
    ' ticket and moves it to processing, whether the claim starts the ticket or'
    ' resumes it at startup. A startup resume of a ticket past pending (queued or'
    ' processing) leaves it, so a restart does not restart the clock of a run'
    ' already under way; a rerun''s'
    ' reset to pending clears it. NULL until a claim, and NULL on a ticket that was'
    ' claimed before this column was added and has not been reset since.';


-- migrate:down

ALTER TABLE qiita.work_ticket
    DROP COLUMN IF EXISTS started_at;
