### Fixed

- **`host-reference-derive` copies a large reference's membership (#1026).** The
  `derive-host-membership` step copied the source's membership in one INSERT, which for
  a pangenome of 555,777 members ran past the control plane's 10 s statement timeout
  and failed the ticket. It now copies in batches of 10,000 members, in one transaction.
