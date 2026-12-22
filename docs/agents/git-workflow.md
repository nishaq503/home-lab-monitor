# Git workflow: clean linear history

The repo maintains a clean linear history across all branches: merge commits are never created anywhere.

## Integration branches

Large features are built on an integration branch cut from `main`:

- One `integration/<issue>` branch per feature issue. Current: `integration/issue-13` (desktop app v1, issue #13).
- An integration branch reaches `main` only fast-forwarded, so `main` stays linear too.

## Ticket flow

Every ticket of a feature:

1. Branch off the head of the integration branch: `git checkout -b ticket/<slug> integration/issue-13`.
2. Commit freely on the ticket branch.
3. When done, rebase onto the integration branch's current head: `git rebase integration/issue-13`.
4. Squash-merge into the integration branch as a single commit: `git checkout integration/issue-13 && git merge --squash ticket/<slug> && git commit` (message: ticket title + summary).
5. Delete the ticket branch: `git branch -D ticket/<slug>`.

Result: the integration branch's history is one linear commit per ticket.

## Rules

- Never create a merge commit: ticket branches are always rebase + squash-merged, never plain-merged.
- Never merge onto a stale head: always rebase onto the target branch's _current_ head first.
- `pull.rebase = true` is set in this repo so `git pull` never creates a merge commit.
- Always run `prek run --all-files` before a commit, including squash-merge commits (gates itemized under Definition of Done in `AGENTS.md`).
