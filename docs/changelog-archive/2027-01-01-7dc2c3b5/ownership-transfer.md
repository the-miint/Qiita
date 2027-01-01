### Added

- **`qiita-admin principal transfer-ownership --from X --to Y --studies (all | QS<n> …)
  --reason R` moves a user's studies and biosamples to another user (#1139).** It calls
  `POST /api/v1/admin/principal/{idx}/transfer-ownership` (system_admin, `admin:user`).
  The studies the user owns change owner, and their `admin` right on studies others own
  moves; the user keeps no access row on a study moved. With a list, the biosamples that
  move are the user's that are linked to those studies; with `all`, every one the user
  owns. `--studies` has no default. A listed study that the user neither owns nor is
  `admin` on refuses the whole transfer (422), as does a recipient whose profile is
  incomplete or who is disabled or retired. A study's principal investigator does not
  change, and neither does what the user created: the creator of a sequencing run or pool
  keeps what that allows. The answer lists the studies moved, counts the biosamples, and
  says what still refuses `principal delete` for the user; an `ownership_transfer` audit
  event records the studies and biosamples moved. When a failed call does not
  say whether the transfer was committed, the command says that it may have been, or may
  still be running, and prints the audit query to look for its event with.

### Changed

- **A biosample import or link takes the study before it writes, and checks the caller's
  access again (#1139).** `POST /api/v1/study/{study_idx}/biosample`, its `/bulk` form,
  `/biosample/{biosample_idx}/link` and `/biosample/bulk-link` answer 403 when the caller
  lost their access since the first check, where an import answered 500 and a link was
  written, and 404 when the study was deleted meanwhile. The sequenced_sample create and
  the study access routes (`POST`, `PATCH` and `DELETE` under
  `/api/v1/study/{study_idx}/access`) also take the study before they check the caller's
  access, and answer 403 when a transfer has moved it. Once they hold the study, the
  imports and the create read that access once: a revoke, or a change to a tier below
  `admin`, that lands before the read is a 403, where it could be a 500, and one that
  lands after the read lets the request complete. All of them answer 503 with
  `Retry-After`, and write nothing, when another request holds the study for more than a
  few seconds.
- **Disabling, retiring or deleting a principal, or changing their role, answers 503 with
  `Retry-After` when it waits too long for another request (#1139).** A wait that reached
  the 10 s limit of a database statement was a 500.

### Fixed

- **A sequenced_sample create whose `primary_study_idx` names no study answers 422
  (#1139).** For a caller below wet_lab_admin it was a 500.
