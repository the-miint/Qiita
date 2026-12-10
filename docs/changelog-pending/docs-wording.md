### Changed

- **Docs, docstrings and workflow comments name prep_sample where they mean it (#1018)**,
  in `docs/auth.md`, the architecture docs, the sample-scope, planner and plan-route
  docstrings, and long-read-assembly 1.0.0 and 1.0.1. The planner and plan-route
  docstrings also say their block tickets are held for the fan-out pump.
- **The architecture docs describe the fan-out throttle (#1018).** `processing.md` states
  once how the shard, read-mask block and align block planners insert their children
  held and release them up to `FANOUT_MAX_INFLIGHT`; the sharded-index and align fan-out
  bullets point at it instead of saying each ticket is dispatched at once.
- **`docs/auth.md` lists the `/sequence-range` routes (#1018)**, and `auth/guards.py`'s
  notes name the gate-roster reads, not the mask routes alone, as the users of
  `_sample_scope`'s visibility predicate.
- **Module docstrings under `cli/` say what each module does (#1018)**, not where it was
  split from. `checkm.env` states in place why the retired checkm images stay on the
  deploy host, and long-read-assembly 1.0.1's description no longer names
  `CHANGELOG.md` as where its changelog entry is. The next `actions sync` rewrites the
  stored descriptions of 1.0.0 and 1.0.1.
- **A small fix the reviewer loop finds outside a PR's subject is made in that PR
  (#1018).** The `qiita-review` skill defers it to an issue only when it needs a design
  choice, a probe, or a change too large to review with the PR, and never declines it as
  outside the PR's subject; `CLAUDE.md`'s "Reviewing a branch" points to the rule.
