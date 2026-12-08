### Fixed

- **A transient control-plane error while minting a DoGet ticket no longer fails the step permanently (#1005).** A native step that streams from the data plane first asks the control plane for a signed ticket. A 5xx, 408 or 429 there, or a transport error (a proxy 502 during a control-plane restart, for one), is now retried in the job, and one that persists ends the step as `control_plane_unreachable`, which the runner retries. A 4xx is not retried and stays permanent: a 401/403 now ends the step as `contract_violation` with a pointer to the compute service-account runbook, as the sequence-range callbacks already did, and any other 4xx as `unknown_permanent`. Closes #993.

### Changed

- **The control plane and the placement steps read the linked krepp version through one helper (#1005).** `qiita_common.krepp.linked_krepp_version` reads the result to the end and raises unless there is exactly one row.

### Removed

- **The placement steps no longer check each candidate edge against the build's tree (#1005).** The check guarded against duckdb-miint#522 (krepp wraps an edge number outside its unsigned 32-bit range). Qiita does not build krepp indexes. With the check gone, a registered build whose reference tree carries an edge number outside that range places on the wrapped number with no error. Registration still compares the build's tree with the reference's, edge for edge.
