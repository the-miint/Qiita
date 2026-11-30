### Fixed

- **A step refused by a busy data plane waits for a connection instead of failing the
  ticket (#956).** When every DuckLake connection is in use, the data plane refuses the
  request, and the runner used to retry the step at once, spending the ticket's
  `max_retries` in about 30 s. The runner now retries a busy refusal without spending a
  retry, after a wait that grows from 15–30 s to 5–10 min, for up to 6 h after the step's
  first refusal (a control-plane restart starts that window again); past that it is
  retried and fails like any other transient failure. While it waits, the ticket stays
  `processing` and its `transient_reason` reads `<step>: data plane busy, refusal <n>`.
  This covers a native step (an `align-denovo` alignment opening its read stream) and a
  workflow `action:` entry (`register-files`) alike.
- **An operator force-fail or cancel that lands while the runner waits to retry in place
  stops it before its next attempt (#956).** This covers the busy-data-plane wait above and
  the wait for an unreachable orchestrator or slurmrestd, which could make one more
  submit or poll for a ticket that had already failed.
