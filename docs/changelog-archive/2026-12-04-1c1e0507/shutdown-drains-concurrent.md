### Fixed

- **Control-plane shutdown drains its dispatch and ENA import tasks concurrently
  (#1000).** Shutdown waited up to 60 s for in-flight dispatches, then up to 60 s for ENA
  import batches. Together that could pass the unit's 90 s `TimeoutStopSec`, and
  systemd would SIGKILL the process before it closed its pools. Both now drain under
  one 60 s bound, and a test keeps the bound under the unit's `TimeoutStopSec`. A
  shutdown before the data plane was ever seen up cancels the waiting dispatches at
  once instead of waiting out the bound.
