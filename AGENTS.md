# AGENTS.md: grpc-lol-html

## Pull requests, reviews and merges

- Pull requests go into `develop`, which is based on master. A draft is work in
  progress. It gets a compile check and nothing more.
- A pull request that is ready is merged into `develop`. Whoever merges it
  closes its issues, with what proves them done. What is found on the way is
  fixed in the same pull request, not put into a follow-up issue.
- The long CI runs are on `develop` only. `scripts/ci-plan.sh` lists what runs
  when. Run the tests on your own machine before you call a pull request ready.
- The merged version on `develop` gets two to three review passes, by how
  complex it is, from different reviewers who did not write it. They are posted
  on the pull request from `develop` to master. It is merged with two `PASS`
  verdicts at its head, no unresolved `BLOCK`, and green checks. If main has
  something that `develop` lacks, it is merged into `develop` first. Afterwards
  `develop` is brought up to master.
- Dependency bumps keep the rule that gRParse's `AGENTS.md` gives for them.
- A pull request that breaks `develop` is reverted there, and the rest goes on
  without it.
- Only an urgent fix goes straight into master, as a pull request of its own and
  never as a push. It gets the whole CI and the same reviews, and master is
  merged back into `develop` afterwards.
- A reviewer may fix a draft, and says so in a comment on it before starting.
- A `BLOCK` means a problem in the code, and the reviewer names it: the file
  and the behaviour that is wrong. CI that has not finished, a reviewer
  standing aside or recusing, and a conflict are not a `BLOCK`.
- A new commit alone does not resolve a `BLOCK`. Its reviewer withdraws it
  with a later `PASS`, or a reviewer of the new head says in the `PASS` that
  the finding is fixed.
- No test is removed or weakened to make any of this pass.
- No script checks these rules in this repository yet. They come before any
  other line in it about pushing to `master` or merging it, here or on Forgejo.
