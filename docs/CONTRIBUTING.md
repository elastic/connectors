# How to contribute connectors

The `connectors` repository is a free and open project, and we love to receive contributions from our community — you!
There are many ways to contribute, from writing tutorials or blog posts, improving the documentation, submitting bug reports and feature requests or writing code which can be incorporated into `connectors` itself.

If you want to be rewarded for your contributions, sign up for the [Elastic Contributor Program](https://www.elastic.co/community/contributor).
Each time you make a valid contribution, you’ll earn points that increase your chances of winning prizes and being recognized as a top contributor.

- [Reporting issues](#reporting-issues)
- [Getting help](#getting-help)
- [Types of contribution](#types-of-contribution)
  - [Add new connector](#add-new-connector)
  - [Enhancements](#enhancements)
- [Contribution Checklist](#contribution-checklist)
  - [Acceptance criteria](#acceptance-criteria)
  - [Correct code organization](#correct-codefile-organization)
  - [Proper async usage](#proper-async-usage)
  - [Log verbosity](#log-verbosity)
  - [Linting](#linting)
  - [Testing](#testing)
  - [Backport labels](#backport-labels)
- [Pull request etiquette](#pull-request-etiquette)
  - [Why do we use a pull request workflow?](#why-do-we-use-a-pull-request-workflow)
  - [What constitutes a good PR?](#what-constitutes-a-good-pr)
    - [Ensure there is a solid title and summary](#ensure-there-is-a-solid-title-and-summary)
    - [Be explicit about the PR status](#be-explicit-about-the-pr-status)
    - [Keep your branch up-to-date](#keep-your-branch-up-to-date)
    - [Keep it small](#keep-it-small)
- [Reviewing Pull Requests](#reviewing-pull-requests)
  - [Keep the flow going](#keep-the-flow-going)
  - [We are all reviewers](#we-are-all-reviewers)
  - [Don't add to the PR as a reviewer](#dont-add-to-the-pr-as-a-reviewer)

## Reporting issues

If something is not working as expected, please open an [issue](https://github.com/elastic/connectors/issues/new).

## Getting help

The Ingestion team at Elastic maintains this repository and is happy to help.
Try posting your question to the [Elastic discuss forums](https://discuss.elastic.co/c/search/84).
Be sure to mention that you're using Connectors and also let us know what service type you're trying to use, and any errors/issues you are encountering.
You can also find us in the `#search-connectors` channel of the [Elastic Community Slack](http://elasticstack.slack.com).

## Types of contribution

### Add new connector

👩🏻‍🤝‍👨🏿 Before investing time in developing a connector, [create an issue](https://github.com/elastic/connectors/issues/new/choose) and reach out to our team for initial feedback on the connector and the libraries it uses!

To add a new connector see our [developing guide](./DEVELOPING.md#implementing-a-new-source).

### Enhancements

Enhancements that can be done after your initial contribution:

1. Ensure the backend meets performance requirements we might request (memory usage, how fast it syncs 10k docs, etc.)
2. Update the README for the connector client
3. Small functional improvements for connector clients

> ℹ️ Use-case specific customizations (as opposed to generic enhancements) will not be accepted as contributions.

## Contribution Checklist

### Acceptance criteria

To make sure we're building great connectors, we will be pretty strict on this checklist, and we will not allow connectors to change the framework code itself.

Any patch with changes outside [connectors/sources](../connectors/sources) or [config.yml.example](../config.yml.example) and [requirements.txt](../requirements.txt) will be rejected.

If you need changes in the framework, or you are not sure about how to do something, reach out to the [Ingestion team](https://github.com/orgs/elastic/teams/search-extract-and-transform/members) and/or file an issue.

### Correct code/file organization

Any contribution should follow established patterns of code organization within the repository.
For example, a new concrete extension of `BaseDataSource` should live in [connectors/sources](../connectors/sources), and its tests should live in [tests/sources](../tests/sources).
If that new data source is named `FooDataSource` the files should be `foo.py` and `test_foo.py`, respectively.
Clients should live in the same module as the data sources that they support.

If you are unsure of where a file/class should go - ask.

### Proper async usage
You should familiarize yourself with [Developing with asyncio](https://docs.python.org/3/library/asyncio-dev.html).
Asynchronous programming in Python is very concise and produces nice looking code once you understand how it works, but it requires a bit of practice.


### Log verbosity

Logging is important to get insights on what's happening in the service. However, we should be careful not
to pile up logs that are not adding value in our systems.

A few tips per log level:

- CRITICAL (50) -- anything that stops the service, if you want to add more details on why.
- ERROR (40) -- all Python exceptions will use that level, but you can call it specifically to add details
- WARNING (30) -- any unexpected behavior that the system knows how to handle, but that should be notified (network retries, deprecation)
- INFO (20) -- normal operations feedback. These should not be verbose so we don't pile logs overtime for nothing.
- DEBUG (10) -- like info but with as many details as possible
- NOTSET (0) -- never used


When running on cloud, the service is running at the `INFO` level. You can activate
the `DEBUG` level locally with `--debug`

### Linting

Code style is important in shared codebases, as it helps ensure that everyone can read and understand code that they didn't write.
In order to enforce code style, our CI jobs apply a linter, and will fail to build (and block merging of) non-compliant changes.

You can run the linter locally with `make lint` to ensure that your changes do not introduce any issues.

### Testing

Tests not only verify and demonstrate that a new feature does what it is supposed to, but they also protect the codebase from unintentional future regressions.
For this reason, it is important to both add tests when contributing new code, and to ensure that all tests (old and new) are passing.

Our goal is to maintain 92% test coverage for each connector.

You can run the tests locally with `make test`.

Be sure to read about our [unit tests](./DEVELOPING.md#unit-tests) and [integration tests](./DEVELOPING.md#integration-tests).

### Backport labels

Make sure to include the appropriate backport labels, if your PR needs to be backported to a past version.

Labels name a release line (`vX.Y`, for example `v9.6`), never a patch release. Which patch a change lands in is decided by the commit, not a label: it ships in whichever build candidate or image contains its SHA.

New pull requests to `main` automatically receive `auto-backport`, `v<main minor>`, and `vX.Y` for each branch listed in `maintenanceBranches` in [`.backportrc.json`](../.backportrc.json). On release rotation, update `maintenanceBranches`, `targetBranchChoices` and the `main` rule of `branchLabelMapping` in [`.backportrc.json`](../.backportrc.json). Renovate PRs get the same labels from this workflow, so `renovate.json` only sets `renovate`. Legacy `vX.Y.Z` labels on older PRs still work and route to the same branch. Remove labels on a PR if a fix should not be backported to a given branch.

Backport PRs created by the backport bot are approved automatically. Auto-merge is not enabled automatically: merge them manually (or enable auto-merge yourself) once the required checks pass. Branches with a merge queue (see below) never need "Update branch": the queue rebuilds the merge on top of the current branch tip.

For manual backports to any maintenance branch (`X.Y`, e.g. `9.5`, `9.4`, `8.19`), open a PR from a branch on this repository (not a fork) with title `[X.Y] …`, label `backport`, and a body line `Backported from #<main-pr>` (the main PR must be merged and carry the `vX.Y` label for that same branch; legacy `vX.Y.z` is accepted). The PR author must be an active member of one of the teams in the `BACKPORT_APPROVER_TEAMS` repository variable (default: `search-extract-and-transform`). Such PRs are approved automatically; everyone else needs a human review. Validation checks PR metadata only (not a diff against the cited main PR).

`approve-manual-backport.yml` is triggered from the default branch, and the validator it uses is always read from it, so a change on `main` applies to every maintenance branch. The files are also kept on each branch for consistency.

### Mechanical PR auto-approval

`auto-approve-mechanical.yml` lets `entsearchmachine` approve three kinds of mechanical PRs. Only `release-version-bump` is also accepted on maintenance branches (`X.Y`), where the version must be higher and belong to the branch (`9.5.7` on `9.5`). `NOTICE.txt` may carry any version swap. Everything else needs a human. The checks live in `.github/workflows/scripts/validate_mechanical_pr.py` and always run from the default branch, never from the PR.

| Category | Opened by | Only this may change |
| --- | --- | --- |
| `renovate-wolfi` | Renovate | The Wolfi digest in `Dockerfile.wolfi` and versions in `NOTICE.txt` |
| `dependency-bump` | A member of `BACKPORT_APPROVER_TEAMS` (default `search-extract-and-transform`) | `==` pins in `pyproject.toml`, plus `NOTICE.txt` versions. The package is named in the title, with a CVE or GHSA id in the title or body. A package may get a new version, a loose spec may become a pin, or an installed but unlisted package (named in `NOTICE.txt` on `main`) may be pinned, without extras. Extras, markers and other settings must not change. |
| `release-version-bump` | The version-bump bot | The `VERSION` files and the project's own version in `NOTICE.txt` |

Every PR must also be from a branch in this repository, not a draft, modify existing files only, and have the `CLA` and `buildkite/connectors` statuses green. The approval is tied to the checked commit. If a new commit makes the PR match no category, the approval is withdrawn. Red or flaky CI never withdraws it. Merging stays manual. Turn the workflow off with a PR that removes it. List what it approved with `gh pr list --search "reviewed-by:entsearchmachine base:main" --state merged`.

Not covered on purpose: post-feature-freeze config and the DRA branch list (about one PR per release), and anything that touches code.


### Merge queue

`main` and the maintenance branches (`9.6`, `9.5`, `8.19`) merge through a GitHub merge queue. Click "Merge when ready" (or enable auto-merge) instead of "Merge". GitHub builds a temporary `gh-readonly-queue/<base>/pr-<n>-<sha>` branch with the current tip of `<base>` plus the PRs ahead of yours, and fast-forwards `<base>` to it only if `buildkite/connectors` and `CLA` pass on that exact commit. A failing entry is ejected and the entries behind it are rebuilt.

- Rulesets: `Merge Queue` (`main`) and `Merge Queue (release)` (maintenance branches). Squash only, no bypass actors, merge group size 1. Build concurrency is 15 on `main` and 5 on the maintenance branches.
- On a branch whose name is listed in the `(no-queue-branches)` regex of `.buildkite/pipeline.yml` (the placeholder matches nothing, so by default no branch), the PR build is an instant pass (`release_pr_gate`) and the full CI runs once, on the queue branch. Everywhere else the full CI runs on the PR. The `ci:packaging` label always runs it on the PR.
- Buildkite builds queue branches because `catalog-info.yaml` allows `gh-readonly-queue/*` and the repository webhook for the pipeline lists `merge_group` (`webhook_events` in `catalog-info.yaml`). If an entry sits in "awaiting checks" with no Buildkite build, check that webhook first.
- New release branch: add its ref to `Merge Queue (release)`, together with `maintenanceBranches` in `.backportrc.json` and the `# Add new maintenance branches here` anchor in `.buildkite/pipeline.yml`. Enable the queue ruleset first, then list the branch in both regexes (`full_ci_if`, `release_pr_gate_if`) on that branch.
- Break-glass: first revert the branch's regex edit (restores full PR CI), then an admin disables the ruleset. Disabling the ruleset alone leaves queue-enabled branches without any CI.

## Pull Request Etiquette

*this is copied and adapted from https://gist.github.com/mikepea/863f63d6e37281e329f8*

### Why do we use a Pull Request workflow?

PRs are a great way of sharing information, and can help us be aware of the
changes that are occurring in our codebase. They are also an excellent way of
getting peer review on the work that we do, without the cost of working in
direct pairs.

**Ultimately though, the primary reason we use PRs is to encourage quality in
the commits that are made to our code repositories**

Done well, the commits (and their attached messages) contained within tell a
story to people examining the code at a later date. If we are not careful to
ensure the quality of these commits, we silently lose this ability.

**Poor quality code can be refactored. A terrible commit lasts forever.**


### What constitutes a good PR?

A good quality PR will have the following characteristics:

* It will be a complete piece of work that adds value in some way.
* It will have a title that reflects the work within, and a summary that helps to understand the context of the change.
* There will be well written commit messages, with well crafted commits that tell the story of the development of this work.
* Ideally it will be small and easy to understand. Single commit PRs are usually easy to submit, review, and merge.
* The code contained within will meet the best practises set by the team wherever possible.

A PR does not end at submission though. A code change is not made until it is merged and used in production.

A good PR should be able to flow through a peer review system easily and quickly.

#### Ensure there is a solid title and summary

PRs are a Github workflow tool, so it's important to understand that the PR
title, summary and eventual discussion are not as trackable as the the commit
history. If we ever move away from Github, we'll likely lose this information.

That said however, they are a very useful aid in ensuring that PRs are handled
quickly and effectively.

Ensure that your PR title is scannable. People will read through the list of
PRs attached to a repo, and must be able to distinguish between them based on
title. Include a story/issue reference if possible, so the reviewer can get any
extra context. Include a reference to the subsystem affected, if this is a
large codebase.


#### Be explicit about the PR status

If your PR is not fully ready yet for reviews, convert it to a `draft` so people
don't waste time reviewing unfinished code, and don't assign anyone as a reviewer.

Use the proper labels to help people understand your intention with the PR and 
its scope.


#### Keep your branch up-to-date

Unless there is a good reason not to rebase - typically because more than one
person has been working on the branch - it is often a good idea to rebase your
branch with the latest `main` to make reviews easier.

#### Keep it small

Try to only fix one issue or add one feature within the pull request. The
larger it is, the more complex it is to review and the more likely it will be
delayed. Remember that reviewing PRs is taking time from someone else's day.

If you must submit a large PR, try to at least make someone else aware of this
fact, and arrange for their time to review and get the PR merged. It's not fair
to the team to dump large pieces of work on their laps without warning.

If you can rebase up a large PR into multiple smaller PRs, then do so.


## Reviewing Pull Requests

It's a reviewers responsibility to ensure:

* Commit history is excellent
* Good changes are propagated quickly
* Code review is performed
* They understand what is being changed, from the perspective of someone examining the code in the future.

### Keep the flow going

Pull Requests are the fundamental unit of how we progress change. If PRs are
getting clogged up in the system, either unreviewed or unmanaged, they are
preventing a piece of work from being completed.

As PRs clog up in the system, merges become more difficult, as other features
and fixes are applied to the same codebase. This in turn slows them down
further, and often completely blocks progress on a given codebase.

There is a balance between flow and ensuring the quality of our PRs. As a
reviewer you should make a call as to whether a code quality issue is
sufficient enough to block the PR whilst the code is improved. Possibly it is
more prudent to simply flag that the code needs rework, and raise an issue.

Any quality issue that will obviously result in a bug should be fixed.

### We are all reviewers

To make sure PRs flow through the system speedily, we must scale the PR review
process. It is not sufficient (or fair!) to expect one or two people to review
all PRs to our code. For starters, it creates a blocker every time those people
are busy.

Hopefully with the above guidelines, we can all start sharing the responsibility of being a reviewer.

NB: With this in mind - if you are the first to comment on a PR, you are that
PRs reviewer. If you feel that you can no longer be responsible for the
subsequent merge or closure of the PR, then flag this up in the PR
conversation, so someone else can take up the role.

There's no reason why multiple people cannot comment on a PR and review it, and
this is to be encouraged.


### Don't add to the PR as a reviewer

It's sometimes tempting to fix a bug in a PR yourself, or to rework a section
to meet coding standards, or just to make a feature better fit your needs.

If you do this, you are no longer the reviewer of the PR. You are a
collaborator, and so should not merge the PR.

It is of course possible to find a new reviewer, but generally change will be
speedier if you require the original submitter to fix the code themselves.
Alternatively, if the original PR is 'good enough', raise the changes you'd
like to see as separate stories/issues, and rework in your own PR.
