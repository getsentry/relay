---
name: upgrade-dependencies
description: Safely upgrade dependencies without introducing regressions.
---

# Upgrading dependencies

## Workflow

1. Upgrade the lockfiles as described in "Upgrading Lockfiles".
2. Open a separate draft PR for each lockfile that changed.
3. Read the changelog and source code of each updated dependency, and add a PR comment explaining what changed. If an upgrade looks risky, highlight that in the comment.

If a lockfile did not change, open no PR for it. Before opening a PR, check for an open lockfile-upgrade PR for the same file from a previous run; if one exists, update that PR's branch instead of opening a second one.

For each draft PR, wait for its CI checks to finish (watch the PR for check results). If checks fail because of the upgrade, fix them on the same PR branch without asking first: adapt code to deprecations or API changes in upgraded crates or packages, and update test expectations and snapshots that changed only because of upgraded dependencies. Run the affected lints and tests locally before pushing. Keep the fixes small and limited to what the upgrade broke, and do not skip, disable, or weaken any check. Update the PR description to list each fix and why it was needed. When all required checks pass, mark the PR ready for review.

If CI cannot be made green with a reasonable amount of changes, for example when an upgrade needs a larger migration or a behavior decision, leave the PR as a draft and post a short comment that says what is failing and why.

## Upgrading Lockfiles

1. Python: from the repo root, run `uv lock --upgrade`.
2. Rust: from the repo root, run `cargo update`.
