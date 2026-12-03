---
page_id: con-pr
summary: Keep pull requests bounded, explain the contract changed, and attach reproducible evidence.
content_type: task-guide
owner: engineering
applicability: current
lifecycle: active
---

# Prepare and review a pull request

A pull request should state:

- reader, user, operator, or developer outcome;
- source of truth and contract changed;
- scope and explicit non-goals;
- security, tenant, data, compatibility, accessibility, and rollback risk;
- tests and manual evidence;
- migration, deployment, documentation, and follow-up effects.

Separate unrelated IA, content, framework, hosting, and operational changes. Request human reviewers for the decision domain even when automation is green.

The PR title is `<type>(<area>): CHAOS-<n> <description>` with exactly one id. The `pr-title` check enforces it.

## Publish a branch the secret scan can read

The Gitleaks step in `.github/workflows/security-scan.yml` scans only the new commits of the event, as `git rev-list --no-merges --first-parent <base>..<head>`. If that range holds no commit, the step fails before Gitleaks runs with `the scan range <range> holds no commit to scan`. A push whose last commit is a merge fails the same way. This is a refusal of the publication history, not a secret finding, and the guard stays fail-closed.

A branch that reaches its head only through merge parents has source commits, but none on the first-parent line, so the range is empty. To publish such work:

- Put the owned change on the first-parent line as at least one real, non-merge source commit.
- Keep reviewed history by an ordinary merge, not by a rebase or a force push.
- Check that the final source tree is identical and that `git rev-list --count --no-merges --first-parent <base>..<head>` is at least 1.

Do not add an empty commit, weaken the guard, or bypass the scan.
