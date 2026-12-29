### Added

- **`qiita-admin principal delete --email X --reason R` deletes a user's account
  (#TBD).** It calls `POST /api/v1/admin/principal/{idx}/delete` (system_admin,
  `admin:user`), which removes the user's profile, login identity, tokens, terms
  acceptance and study access, whatever their system role. References, runs, work
  tickets and audit events stay linked to the principal, which is kept retired under
  the name `deleted user`; sent-email receipts and past audit events keep the addresses
  they recorded. The delete is refused with a 409 that lists the records
  while the user owns a study or has `admin` on one, is a study's principal
  investigator, owns a biosample, or has an unfinished work ticket or ENA import. An
  admin cannot delete themselves. The same person can log in again and gets a new,
  empty account; `PATCH /api/v1/admin/principal/{idx}/retired` is what refuses a login.

### Changed

- **A request whose account is disabled, retired or deleted while it runs no longer
  writes under that account (#TBD).** Minting a token (`POST /api/v1/auth/pat`, the
  browser and CLI sign-in), submitting a work ticket, planning a block mask or an
  alignment, and starting an ENA import re-check the caller in the transaction that
  writes, and answer 401.
