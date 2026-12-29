### Added

- **`qiita-admin principal transfer-ownership --from X --to Y --studies (all | QS<n> …)
  --reason R` moves a user's studies and biosamples to another user (#TBD).** It calls
  `POST /api/v1/admin/principal/{idx}/transfer-ownership` (system_admin, `admin:user`).
  The studies the user owns change owner, their `admin` right on studies others own
  moves, and the user keeps no access to a study moved. With a list, the biosamples that
  move are the ones linked to those studies; with `all`, every biosample the user owns.
  `--studies` has no default. A listed study that the user neither owns nor is `admin` on
  refuses the whole transfer (422), as does a new owner whose profile is incomplete or who
  is disabled or retired. A study's principal investigator does not change. The answer
  lists what moved and what still refuses `principal delete` for the user, and an
  `ownership_transfer` audit event records the studies and biosamples moved.
