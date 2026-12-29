### Added

- **`qiita-admin principal delete --email X --reason R` deletes a user's account
  (#TBD).** It calls `POST /api/v1/admin/principal/{idx}/delete` (system_admin,
  `admin:user`), which removes the user's profile, login identity, tokens, terms
  acceptance and study access, whatever their system role. References, runs, work
  tickets and audit events stay linked to the principal, which is kept retired under
  the name `deleted user`. The delete is refused with a 409 that lists the records
  while the user owns a study or has `admin` on one, is a study's principal
  investigator, owns a biosample, or has an unfinished work ticket or ENA import. An
  admin cannot delete themselves. The same person can log in again and gets a new,
  empty account; `PATCH /api/v1/admin/principal/{idx}/retired` is what refuses a login.
