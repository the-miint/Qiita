### Added

- **`qiita-admin principal delete --email X --reason R` deletes a user's account
  (#1138).** It calls `POST /api/v1/admin/principal/{idx}/delete` (system_admin,
  `admin:user`), which removes the user's profile, login identity, tokens, terms
  acceptance and study access, whatever their system role. References, runs, work
  tickets and audit events stay linked to the principal, which is kept retired under
  the name `deleted user`; sent-email receipts and past audit events keep the addresses
  they recorded. Their uploads stay too, and a wet_lab_admin or above can still
  rerun their failed or cancelled tickets.
  The delete is refused with a 409 that lists the records
  while the user owns a study or has `admin` on one, is a study's principal
  investigator, owns a biosample, or has an unfinished work ticket or ENA import. An
  admin cannot delete themselves. The same person can log in again and gets a new,
  empty account; `PATCH /api/v1/admin/principal/{idx}/retired` is what refuses a login.

### Changed

- **A request whose account is disabled, retired or deleted while it runs no longer
  mints a token, submits a ticket, starts an ENA import or accepts the terms
  (#1138).** Minting a token (`POST /api/v1/auth/pat`, the
  browser and CLI sign-in), submitting a work ticket, planning a block mask or an
  alignment, starting an ENA import and `POST /api/v1/terms/acceptance` re-check the
  caller in the transaction that writes, and answer 401. An ENA import already running
  for that account fails its item at the next ticket it submits.
- **A system admin can no longer disable their own account (#1138).**
  `PATCH /api/v1/admin/principal/{idx}/disabled` with `disabled: true` answers 403 for
  the caller's own principal, as `/retired` and `/system-role` do.

### Fixed

- **Two system admins can no longer disable, retire or demote each other at the same
  moment and leave none (#1138).** `PATCH /api/v1/admin/principal/{idx}/disabled`,
  `/retired` and `/system-role` re-check the acting admin in their transaction: 401 when
  the admin was disabled, retired or deleted meanwhile, 403 when demoted, and 503 with
  `Retry-After` when two such changes cross.
