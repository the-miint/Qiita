### Fixed

- **The runner retries its own control-plane DB writes in place around a dispatched
  step (#N).** The step's write-ahead row, the SLURM job id after a successful submit,
  the step running and completed, the in-place retry marker, and marking the ticket
  FAILED now go through the bounded retry the poll loop's force-fail check already had
  (3 attempts, 1 s and 2 s apart). Previously a connect or command timeout on the
  job-id write left the ticket in `processing` with no job id until the next
  control-plane restart, and one on the other writes failed the ticket while its SLURM
  job kept running. So a repeat after a lost reply is harmless, recording the same job
  id twice, or marking a ticket FAILED with the failure it already carries, is now a
  no-op; a different job id or a different failure is still refused.
