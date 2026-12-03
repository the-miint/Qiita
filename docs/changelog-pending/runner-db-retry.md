### Fixed

- **The runner retries its own control-plane DB writes in place around a step, so a
  brief DB error no longer strands or fails a ticket (#N).** Recording the SLURM job
  id after a successful submit, recording the step running, setting and clearing the
  in-place retry marker, and marking the ticket FAILED now go through the same bounded
  retry the poll loop's force-fail check already had (3 attempts, 1 s and 2 s apart).
  Previously a connect or command timeout on the job-id write left the ticket in
  `processing` with no job id until the next control-plane restart, and one on the
  running or marker writes failed the ticket while its SLURM job kept running.
  Recording the same job id twice is now accepted, so a write whose reply was lost
  can be repeated; a different job id is still refused.
