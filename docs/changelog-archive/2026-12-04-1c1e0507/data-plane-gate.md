### Fixed

- **Every dispatch waits for the data plane after a control-plane start (#1000).** Only
  the startup resume of in-flight tickets waited for the data plane to report SERVING.
  A follow-on or ENA import batch re-driven at startup, or a ticket submitted through
  the API, was dispatched at once. If the data plane was not up yet, the ticket failed
  at submission and was not retried. Every dispatch now waits, before it takes a
  dispatch slot, until the data plane has reported SERVING once since the start. A
  waiting ticket stays `pending`, and its `transient_reason` says it is waiting for
  the data plane; a database error writing that reason is logged and the dispatch
  goes on. The `transient_reason` and `transient_since` column comments now name this
  wait beside the runner's in-place retry. Once the data plane has been seen up, no
  dispatch waits on it again.
