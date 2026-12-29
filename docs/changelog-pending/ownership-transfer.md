### Added

- **`qiita-admin principal transfer-ownership --from X --to Y --studies (all | QS<n> …)
  --reason R` moves a user's studies and biosamples to another user (#TBD).** It calls
  `POST /api/v1/admin/principal/{idx}/transfer-ownership` (system_admin, `admin:user`).
  The studies the user owns change owner, and their `admin` right on studies others own
  moves; the user keeps no access row on a study moved. With a list, the biosamples that
  move are the user's that are linked to those studies; with `all`, every one the user
  owns. `--studies` has no default. A listed study that the user neither owns nor is
  `admin` on refuses the whole transfer (422), as does a recipient whose profile is
  incomplete or who is disabled or retired. A study's principal investigator does not
  change, and neither does what the user created: the creator of a sequencing run or pool
  keeps what that allows. The answer lists the studies moved, counts the biosamples, and
  says what still refuses `principal delete` for the user; an `ownership_transfer` audit event records the
  studies and biosamples moved.
