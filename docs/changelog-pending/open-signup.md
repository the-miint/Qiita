### Changed

- **Anyone can create a qiita-miint account (#1109).** The landing page says sign-up is
  open and drops the invitation request; the account is created from the sign-in page
  that `qiita login` opens, once self-signup is enabled on the AuthRocket realm. A new
  account gets the `user` role, as an invited one did, and reads its own studies, public
  studies, and studies shared with it.
- **A job on a sequenced pool needs its creator, or `admin` on its studies (#1109).**
  Submitting a pool-scoped work ticket (`amplicon` is the one a `user` may submit)
  admitted any caller in the action's audience, whoever's pool it named. It now admits
  the pool's creator, or a caller with `admin` on every study that the pool's
  prep_samples in use (not retired, not flagged unavailable at ENA: the ones that a pool
  job reads) are linked to; `wet_lab_admin` and above, as before, submit on any pool. A
  pool with no prep_sample in use, or with one that is linked to no study, admits only
  its creator (and `wet_lab_admin` and above), and a `public` study admits reads of its
  data, not jobs on it. Others get a `403`, and an unknown pool a `404`. A redrive of a
  pool ticket (`POST /api/v1/work-ticket/{idx}/run`) runs the same check against the
  caller who redrives it.
