---
name: qiita-review
description: Run the qiita-reviewer agent to convergence on the current branch — review, fix, re-review — with a disposition ledger and a stop rule. Use whenever a review of pending changes is asked for: "qiita-reviewer", "qiita-style review", "review this branch", "review my changes", "review before I open the PR". Owns the loop only; the rules live in the agent.
---

# Reviewing a branch to convergence

One review pass is not a review. The first pass finds what reading the diff finds;
the fixes then change the diff, and the next pass reads what the fixes wrote. This
skill owns that loop. The rules, the trigger map, and the report format live in
`.claude/agents/qiita-reviewer.md` — do not restate them here or in your prompts.

**You are the caller.** The reviewer is read-only by design: its instructions rule
out running tests, running probes and editing files. Everything it hands back that requires
*doing* — applying a fix, the verification pass below, building a conda env for a
`[needs-probe]` — is yours.

## Every round gets its own reviewer

**Spawn a fresh `qiita-reviewer` for each round.** A round is a verdict on the code as
it stands now, and a reviewer that already concluded something about a span does not
re-derive it — it remembers. Remembering is the failure mode: it clears code it
cleared before the fix rewrote it, and it defends its earlier findings instead of
re-testing them against what is there. The check that a fix worked has to come from a
reader that did not watch it being made.

Independence is the default; you steer through the **prompt**, not through the agent's
memory. What you carry across rounds is the ledger, not the reviewer.

**`SendMessage` is for steering a reviewer within its own round**, where its context is
the point — it continues the same agent, which still holds the diff it read and the
spans it opened. Use it to:

- hand back probe results it asked for, so it re-tags `[needs-probe]` → `[verified]`
  or drops the finding;
- ask what a finding means, or which of two readings of a rule it applied;
- narrow it mid-flight ("skip R2 on the vendored file, it isn't ours").

Never use it to start a new round. If the code changed, that is a new reviewer.

## The loop

**Round 1.**

```
Agent(subagent_type: "qiita-reviewer",
      prompt: "Review the current branch against <base>. <anything repo-specific>")
```

**Between rounds — disposition, then fix.**

Give every finding exactly one disposition, and write it into the ledger. That covers
the findings of a human or outside review of the branch too: each one enters the
ledger like the reviewer's, and none leaves it without a disposition:

| Disposition | Means | Next |
|---|---|---|
| `fixed` | You changed the code | Name the commit or `path:line`. An `[outside-subject]` fix (the reviewer's Scope discipline) is a commit of its own, whose message says why it is outside the subject; one that would warrant a changelog entry on its own (`CHANGELOG.md`, "Adding an entry") also gets a bullet in the PR's changelog file. The PR-body block lists each |
| `declined` | Correct rule, wrong here. "Not this PR's subject" is not a reason to decline an `[outside-subject]` fix | Record the **rule** it sets aside (its id, the bullet's short name, and `[strong]` or `[soft]` as the agent file tags that bullet, not as the finding was worded) and the **reason** — both go into the next prompt. See "A decline answers the rule" below |
| `deferred` | Real, but wider than this PR (the reviewer's Scope discipline). An `[outside-subject]` fix is taken, not deferred, unless taking it needs a design choice, a probe, or a change too large to review alongside the PR's subject; the ledger names which of the three. "Not this PR's subject" is not one of them | Record the issue's number, or its draft title and body until it is opened (see the PR-body block), then drop it from the loop |
| `probed` | Was `[needs-probe]`; you ran it | Record the result — confirmed or refuted |

Then apply the fixes and run the verification pass below on the result. A round that
ships unfixed test failures into the next review wastes it.

**A decline answers the rule.** A decline of a `[strong]` bullet names which of the
bullet's conditions does not hold here, except one made under the stop rule "Only
style in code-only text is left", whose reason is that rule's. Every decline, a
`[soft]` or `outside the rule set` one included, answers the consequence the finding
names (a token overwritten, a 500 returned), not only where the code or the step sits.
These reasons do not:

- "predates this PR", for a line the PR adds or moves;
- "documented", for a side effect that cannot be undone;
- "small", "low value" or "no observable effect" with no measurement behind them.

A reason resting on a fact ("the lists are short", "the service only returns these two
values") is a premise: check it (a query, a probe, a `grep`) before it enters the
ledger, and cite what you ran.

## The verification pass

The reviewer reads; it never executes. A green CI run does not show that a new test
can fail, and reading does not show what a route answers. So after every round's
fixes, and on the head you are about to stop at, run these locally, at that sha:

1. **The tests the diff touches.** That is every test
   file the diff adds or changes, and the test files of every module it changes
   (find them with `grep` for the module's imports under `tests/`), each run in the
   tier its markers need: a `-m db` test against the DB tier's Postgres, an
   integration test under `tests/integration/` (`CLAUDE.md`, "Test layout and
   tiers"; "Running a single test" shows how to run one file). The pass needs a
   full tier only when the diff changes something every test in it goes through (a
   fixture, `conftest.py`, a migration, a shared helper, the build). CI runs the
   unit, DB, integration and workflow tiers on Linux for the PR's head
   (`.github/workflows/ci.yml`; macOS with the `ci-macos` label), so a local full
   run of those adds nothing the pass needs, and refreshing a claim about an
   earlier commit is no reason for one: `Verified at` names the commit each run was
   at. CI does not run `make test-system`, so a touched `-m system` test runs
   locally, one file at a time (`cd tests/integration && uv run pytest -m system
   <file>`). It skips when its data or network is absent, and that skip is "not
   run", with its reason, not a pass.
   Record each command as run and the counts it printed: passed, failed, skipped.
2. **A mutation check of each new or changed test, and of each guard, filter or
   lock the diff adds.** Revert or invert the production line the test is said to
   pin, run that test file, and confirm a test fails; then restore the line. A
   mutation of `qiita-common`, data files included, reaches another component's
   tests only after `uv sync --reinstall-package qiita-common` there (`CLAUDE.md`,
   "Cross-package staleness"); without it the mutation looks as if it survived. A test
   that still passes pins nothing: fix the test. If the line it reverts guards a
   state no path reaches, remove the line instead (the reviewer's R4 "Mirror — don't
   over-guard"); a surviving mutation is not declined. The reviewer's **Mutation
   handoff** lists the pairs; add any it missed.
3. **A behavior diff against the base** for every changed route, refusal, state,
   rollup or gate: the same fixture through the base and the branch, with a control.
   For a route, refusal or gate, the fixture covers each kind of caller that it
   tells apart (each role it names, and an owner or creator, a reader or a caller
   with no access where it treats them differently), and each of those callers
   also asks for an id that does not exist. Every answer that changes is either in
   the changelog entry or a bug, and every answer that the changelog, the checklist
   or a comment states is the one measured, for every caller the sentence
   covers (the reviewer's R4 "behavior that the changelog, the deploy checklist or
   a code comment states is pinned by a test").
4. **Every `[needs-probe]` a local environment can settle** (Postgres, DuckDB or
   DuckLake, miint, a tool in conda or Docker). Only a question that needs the
   deploy host, its data or an account you lack may stay under `Not probed`. A
   `git merge-tree` the reviewer's overlapping-open-PRs check asks for is one of
   these.

Write what ran into the ledger: the sha, each command as it was run and the counts
it printed,
each mutation and the test that failed for it, each behavior diff and what changed,
each probe and its result. A finding a step turns
up is a finding of this round, with the same dispositions as the reviewer's.

**Round N+1 — a new agent, carrying the ledger in its prompt.** Three things, and
nothing else:

1. **Scope** — the paths that changed since the last round, and any rule family
   already settled for the code that the fixes left alone (a fix is new code, so the
   Trigger map runs over it in every family). This is what keeps a fresh spawn from
   costing a full-branch read.
   Name the commits of `[outside-subject]` fixes, and any later commit that corrects
   one, so the reviewer can tell which lines they wrote.
2. **The standing ledger** — every `declined` finding with its rule and reason, and every `deferred` finding with its reason.
   This is what stops round 3 from re-raising what round 2 settled, and it is a token
   cut as much as a convergence one.
3. **The ask** — review the diff since the last round as a new diff: run the Trigger
   map over it, as round 1 did over the branch, rather than only checking each `fixed`
   finding off. Code written to answer a finding is new code, and new tests in it
   are new tests. Then confirm each `fixed` finding is actually fixed.

State in the prompt that the ledger is the *caller's* disposition, not a finding the
reviewer made — it did not make these calls and should not treat them as its own.

## When to stop

**There is no round cap. Stopping is your judgment, and you make the call.** Two
things come first, at the sha you stop at:

- **The verification pass has run there**: every touched test that ran passed (one
  not run carries its reason), and every mutation failed a test. A stop rule describes what the reviewer read; it says
  nothing about what was run.
- **One fresh reviewer has read the whole branch**, unscoped, after the last fix,
  before the PR is opened. Scoped rounds read what changed; this one reads how the
  changes fit together. A fix of its findings, and a commit pushed after the PR is
  open, get a scoped round and the verification pass, not another unscoped one.

Then stop when any of these holds, and say which one in your summary:

- **Nothing new.** Every finding in this round is one already in the ledger.
- **Nothing actionable.** The new findings are all ones you decline, on reasons already
  in the ledger — the reviewer is re-litigating a class you have settled.
- **Churn.** The round's findings are mostly about code the previous round's fixes
  wrote, and the fixes were right. Two passes disagreeing about a rewrite is a signal
  to stop and let a human read it, not to write a third version.
- **What's left isn't a fix.** Everything open is `deferred` (an issue) or a
  `needs-probe` that needs the deploy host, its data or an account you lack. A probe
  a local environment can run is run, not left open.
- **Diminishing returns.** The findings are real but minor, and each round is
  returning less than the last. Say so plainly and stop; you do not need a rule's
  permission.
- **Only style in code-only text is left.** Every open finding asks for clearer
  wording of text that only a reader of the code sees: a code comment, a test name, or
  a docstring that no `--help`, API schema or error message is built from. None of
  them says the text is false about the code, and none sets aside a reviewer standing
  policy (no editorializing, unmeasured claims) or a `CLAUDE.md` policy (American
  spelling, no issue numbers or plan vocabulary in code, a rationale stated once).
  Record each as `declined`, with "style only, in text only a reader of the code sees;
  accurate as written" as the reason, and stop. Text that a user or an operator reads
  (a doc, a runbook, the changelog, the checklist, help text, an error detail, a
  failure reason, a workflow `description:`, a migration's `COMMENT ON`, a test's
  assertion on one of these) is never covered, and neither is a false sentence
  anywhere.

A stop is not a pass. End with what remains open and why, so the human reviewer
inherits the ledger rather than re-deriving it.

## Cost discipline

The reviewer has its own, in the agent file. Yours:

- **Scope the prompt — this is the lever.** A fresh reviewer is only expensive if you
  let it re-read the branch. Round 2+ names the changed paths and the rules still in
  play, so it reads a slice. Independence costs one load of the agent file. The one
  unscoped round before the stop is the only other full-branch pass.
- **The ledger is a token cut, not just bookkeeping.** A decline the reviewer can see
  is a decline it does not re-derive.
- **Keep each reviewer short-lived.** A reviewer carried across rounds accumulates every
  diff and span it has read. Per-round spawns keep each one's context to a single round.
- **Don't fan out from here.** The reviewer decides its own fan-out. A second layer of
  subagents on top duplicates its work.

## Report each round

Keep it to a table plus the stop decision. The user is watching convergence, not
re-reading findings:

```
Round 2 — 7 findings: 3 fixed, 2 declined (carve-out, scope), 1 deferred (#N), 1 probed (refuted)
          ran at 1a2b3c4d: 4 touched test files, 2 of them -m db (all passed); 3 mutations, each failed a test
Round 3 — 2 findings: both repeats of declined. Full-branch round: nothing new.
          ran at 5e6f7a8b: 5 touched test files (all passed); 1 mutation, failed a test.
          Stopping: nothing actionable.
Open: 1 deferred (#N), 0 needs-probe.
```

## Always end with the deferred list, in prose

**When you stop, the last thing you write is a plain-language list of everything left
open** — every `deferred` finding, every unrun `needs-probe`, every finding declined
as style in code-only text, and anything else you declined that a human might
reasonably re-decide. This is not optional and it is not the per-round table above:
the table tracks convergence, this hands over the work.

The reader is deciding what to do next, so write it for someone who has not read the
diff:

- **Group by what the reader would do about it** — cleanups that are somebody's next
  PR, probes that need an environment you lacked, and things only they can settle (an
  assay call, a product decision, filing an issue you have no access to file).
- **One line each: what it is, where, and why it is still open.** Name the file, not
  the finding number — `R9-3` means nothing tomorrow. (A rule named by id *and* the
  bullet's short name, as the `Declined:` entries below do, is not a finding number.)
  "Wider than this PR" and "needs the deploy host" are reasons; "deferred" is not.
- **Say what a probe would settle**, not just that it is unrun.
- **Separate what is pre-existing from what this branch introduced.** A reviewer
  inheriting the list needs to know which items the PR is answerable for.

The reviewer owes you the raw material — a reason, pre-existing-or-not, and
a deferred finding's issue title and closing condition are on its **Scope discipline**, a
refutation target on its **Verification handoff**. What is yours is the shape:
grouping, brevity, and writing it for someone who has not read the diff.

Keep it short — a few grouped lines, not a report. If nothing is open, say that in one
sentence rather than omitting the section, so the reader can tell the difference
between a clean stop and a forgotten one.

## Then write the PR-body block

A PR records that this loop ran and what it left open. `review-loop-check` in CI fails
a PR whose description lacks the block (the `no-agent-review` label opts out; see
`CLAUDE.md`, "Reviewing a branch"). After the prose list, print the block filled in from
the ledger (or, while a deferred finding has no issue number, what the last rule below
says instead). It replaces the template's whole `## Reviewer loop` section, heading
included:

```markdown
## Reviewer loop

- Reviewed at: <short sha of the last commit a round read> · rounds: <N> · stopped: <which stop rule>
- Verified at: <short sha> · <each test command as run, with passed/failed/skipped> · mutations: <N, each failed a test> · behavior diffs: <N> · probes: <N>
- Fixed: <count>
  - <what, `path`> — outside the PR's subject, <its commit shas>
- Declined:
  - [strong] <rule id> <bullet's short name>: <what, `path`> — <why>
  - [soft] <rule id> <bullet's short name>: <what, `path`> — <why>
- Deferred:
  - <what, `path`> — #<issue>
- Not probed:
  - <the question> — <why it was not run>
```

- `Reviewed at` is a commit on the branch. A later commit that changes anything but
  Markdown files, one made for a human review included, gets a round scoped to it
  and the verification pass before it is pushed; then move both shas. Naming a later
  commit on that line ("plus 1 later commit: 1a2b3c4d typo in a runbook") instead of
  moving the sha is for one that changes only Markdown files, a merge included for
  what it brings in and what its conflict resolution changes (`review-loop-check`
  refuses any other), and the line is updated for every later push. A commit that only writes the PR number into the changelog and
  checklist tags needs no naming; `CLAUDE.md`, "Reviewing a branch", says which
  commits `review-loop-check` requires there.
- `Verified at` names the sha the verification pass last ran at and what it ran; it
  is on the branch, at or after `Reviewed at` (`CLAUDE.md`, "Reviewing a branch", says
  what `review-loop-check` requires). A
  touched test not run says why (`tests/integration/test_x.py: not run, no Docker`);
  a stated reason is the only form of "not run".
- Under `Fixed:`, list only the `[outside-subject]` fixes; the count includes them.
  With none, the line is the count alone.
- Under `Declined:`, each entry starts with the heading the reviewer reported its
  finding under, with the strength the agent file gives that bullet
  (`[strong] R9 copy-pasted parallel handler`), so a reader sees which
  rule was set aside, and how strongly, without opening the reviewer file. List the
  `[strong]` entries first: they set aside a rule meant to be applied without asking.
  A finding from outside the rule set starts with `outside the rule set` and no
  strength. A finding from a human or outside review that a bullet covers starts
  with that bullet's heading and the strength the agent file gives it.
- Write `none` under any other heading with no entries; do not drop the heading.
- A deferred item names its issue by number. Every deferred issue is opened before
  the PR is, so the description carries `#N` from its first version; `issue to file`
  is not an entry. Open them yourself only when the author has asked you to. Otherwise,
  or when you lack access, put each issue's title and body after the prose list in
  place of the block, and print the block once the author gives you the numbers.
- Do not edit the PR description yourself unless asked; hand the block to the author.
