## Summary

<!-- What changes and why. -->

## Test plan

<!-- What you ran, and what you did not. -->

## Reviewer loop

<!--
Run the `qiita-review` skill on the branch and replace this section, heading included,
with the block it prints.
`review-loop-check` reads this section. A commit pushed after the reviewed one that
changes anything but Markdown files, a merge included for what it brings in and what
its conflict resolution changes, gets a
round and moves the sha (the skill says how);
name a later commit that changes only Markdown on the "Reviewed at" line by sha, except
one that only writes this PR's number into the changelog and checklist tags. A PR that cannot run the loop carries the
`no-agent-review` label and says why in this section.
Open the issue for each deferred finding before opening the PR, and name it here as #N.
"Verified at" names the sha the skill's verification pass last ran at and what it ran.
Start each declined entry with the strength and the rule it sets aside, [strong] first:
"[strong] R9 copy-pasted parallel handler: <what, path> — <why>".
-->

- Reviewed at: <sha> · rounds: <N> · stopped: <stop rule>
- Verified at: <sha> · <tests run, with counts> · mutations: <N> · behavior diffs: <N> · probes: <N>
- Fixed: <count>
- Declined:
  - none
- Deferred:
  - none
- Not probed:
  - none
