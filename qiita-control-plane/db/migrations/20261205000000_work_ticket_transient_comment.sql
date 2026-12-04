-- Comment only; no schema change. The transient_* column comments name both writers:
-- the runner's in-place retry, and a pending ticket's dispatch waiting on the data
-- plane gate.

-- migrate:up

COMMENT ON COLUMN qiita.work_ticket.transient_reason IS
    'Human-readable reason the ticket is waiting: set while the runner retries a '
    'step in place (an unreachable orchestrator or slurmrestd, e.g. '
    '"submit: slurmrestd_unreachable", or a busy data plane''s refusal), and while '
    'a pending ticket''s dispatch waits for the data plane to report SERVING after '
    'a control-plane start; NULL otherwise. Advisory only — distinct from the '
    'failure_* surface, which is set only on a FAILED ticket.';
COMMENT ON COLUMN qiita.work_ticket.transient_since IS
    'When the current wait that transient_reason describes began; NULL whenever '
    'transient_reason is NULL. Pairs with transient_reason for the "waiting since '
    'T" status view.';

-- migrate:down

COMMENT ON COLUMN qiita.work_ticket.transient_reason IS
    'Human-readable reason the runner is currently retrying in place (e.g. '
    '"submit: slurmrestd_unreachable"); NULL when not stuck. Advisory only — '
    'distinct from the failure_* surface, which is set only on a FAILED ticket.';
COMMENT ON COLUMN qiita.work_ticket.transient_since IS
    'When the current in-place-retry episode began (first infra-unreachable '
    'failure of the stuck step); NULL when not stuck. Pairs with '
    'transient_reason for the "stuck since T" status view.';
