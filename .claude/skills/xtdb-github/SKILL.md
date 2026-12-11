---
name: xtdb-github
description: XTDB-specific conventions for issues, PRs, the 2.x project board and the client project board — what goes on each board, sub-issue parenting, the two tests a milestone has to pass, what to read and which edits to make when picking up a card, the checklist to run over a card once its work has landed, the cached project and field IDs, and driving all of it through chalk. Read this before opening an issue or PR, adding a card, setting a milestone or label, or picking up a card in this repo — invoke it whenever you pick a card up, and whenever its work lands or you're told it has, alongside `a-star:a-star`, whose plan takes its tracker edits from here.
---

# GitHub issues, PRs and the project board in XTDB

Read this before you open an issue or PR, add a card to the board, set a milestone or a label, pick a card up, or land its work or hear that it has landed.
The chalk skills are generic — they come from the `juxt/claude-plugins` marketplace — so everything XTDB-specific they need lives here, and it is the caller's job to pass it on.

Interpret MUST, MUST NOT, SHOULD, SHOULD NOT, MAY per RFC 2119.

XTDB 2.x work is tracked on the [xtdb org "2.x" project board](https://github.com/orgs/xtdb/projects/13), with each release cut against a milestone named for its version (see [Milestones](#milestones)).

The 2.x board is not the org's only project, and some work is deliberately tracked on another one.
"Not on the 2.x board" therefore does not mean "untracked".
Before adding a card on the grounds that an issue looks orphaned, you MUST check which projects already claim it:

```bash
gh api graphql -f query='query { repository(owner:"xtdb",name:"xtdb"){
  issue(number:NNNN){ projectItems(first:10, includeArchived:true){
    nodes{ isArchived project{ number title } } } } } }'
```

Not all of those projects are public, so beyond the [client project board](#the-client-project-board) this file names none of them, and you MUST NOT record their names, numbers or contents here.
You MUST treat a hit from any other project as "already tracked, leave it alone".

## What goes where

When you open an issue *or* PR, you MUST work out whether it's standalone or part of a surrounding issue:

- **There's a surrounding issue** (the PR closes, advances, or is otherwise scoped by an open issue): the **issue** carries the board card, and the milestone if it passes both tests in [Milestones](#milestones) below.
  - **A PR that resolves the issue** does not go on the board and does not get a milestone — it inherits them through the issue.
  - **An interim PR, one step towards the issue**, gets its own board card, but never a milestone — the issue's entry covers it in the release notes.
- **It's a standalone PR** (no surrounding issue, e.g. a small fix, cleanup, or dependency bump worth noting in release notes): the **PR** goes on the board directly, and takes the milestone on the same two tests.

This mirrors how the release notes are written — one entry per issue-or-standalone-PR, never both.
Applies to docs-only and meta/repo-admin work too (1.x work is the only category that doesn't go on the 2.x board, and there's very little of that these days).

Two board fields, once the card exists:

- **`Status` is set automatically on item creation**, so you don't set it when you file — but you MUST set it when you pick the card up, per [Starting work on a card](#starting-work-on-a-card).
- **An issue's 2.x `Status` and its own issue status are one value.**
  GitHub syncs a project option with the issue status of the same name, in both directions, so setting either moves the other.
  - **The sync matches on the option's name**, so you MUST NOT rename `Backlog`, `Todo`, `In progress` or `In review`.
  - **`✅ Awaiting demo` has no issue status.**
    Closing an issue sets its status to `Done`, which moves nothing on the board.
  - **PRs have no issue status**, so a PR's card moves only on the board.
  - **GitHub's own automations move the card too.**
    Assigning someone sets `Todo`, linking a draft PR sets `In progress`, and linking a ready or open PR sets `In review`.
- **You MUST NOT back-date a closed card into `✅ Awaiting demo`.**
  It asserts the work still needs demoing when it has most likely already been through one.
- **You SHOULD set `Stream` where the right category is obvious, and MUST NOT invent one.**
  Otherwise ask, or leave it blank and let a human classify it.
  A sub-issue does NOT inherit its parent's stream — the parent's category says nothing about a child whose subject is something else — so "obvious from the parent" is not obvious, and where that's the only candidate you'd have, ask.

## The client project board

Some work is for a client, and their issues also go on the [client project board](https://github.com/orgs/xtdb/projects/42), which tracks what has reached their deployments.
The board's title is the client's name.
You MUST NOT write that name here, nor in any issue, PR or commit message; where you need to refer to the board, call it the client project board.

The recipes under [Using chalk](#using-chalk) are written against the 2.x board.
On this one, you MUST swap in project `42` and its IDs from [Cached IDs](#cached-ids), and with chalk in use its moves go through the `github` agent like any other board edit.

- **A card goes on it for anything end-user-visible that will reach the client in a deploy** — not only work they raised, hit, or are waiting on.
  Apply the same end-user-visible test [Milestones](#milestones) uses: internal refactors, SPI tightening, and test/build/dev-infra changes stay off both boards; everything else that closes on `main` gets a card here too.
  It's on top of the 2.x board, not instead of it, and what goes on as the card is the same: the issue, or the standalone PR.
  Where you can't tell whether a change is end-user-visible, you MUST ask; a parent on the client board makes a sub-issue a candidate, not a given.
- **`Status` tracks the client's deployments, not our development.**
  - While the work is open, the card's status follows its 2.x `Status`: `Backlog` there is `Backlog` here, and anything from `Todo` onwards is `Selected`.
    When you change the 2.x `Status`, you MUST make the matching move here.
  - When the card closes on `main`, you MUST move it to `Awaiting test-env deploy`.
  - You can't see the client's deployments, so a card moves past that only when you're told what they've deployed, per [A deployment moves every card it contains](#a-deployment-moves-every-card-it-contains).

### A deployment moves every card it contains

When you're told the client has deployed a version to an environment — "they've deployed nightly-20261028 to the test env" — you MUST move every card that version contains, and no others:

1. **Resolve the version to a commit.**
   A release is its git tag, e.g. `v2.2.0`.
   A nightly is a Docker image tag with no git tag behind it, so read the commit off the image:

   ```bash
   docker buildx imagetools inspect ghcr.io/xtdb/xtdb:nightly-YYYYMMDD --format '{{json .Image}}' \
     | jq -r '(.["linux/amd64"] // .).config.Labels["org.opencontainers.image.revision"]'
   ```

2. **Take the candidates from the board.**
   For the test environment, they're the cards in `Awaiting test-env deploy`; for prod, the cards in either `Awaiting` column.

3. **Find the commit that closed each candidate.**
   For a PR that's its merge commit, and for an issue, the closer on its last `ClosedEvent`:

   ```bash
   gh api graphql -f query='query($n:Int!){repository(owner:"xtdb",name:"xtdb"){issueOrPullRequest(number:$n){
     ... on Issue{timelineItems(itemTypes:CLOSED_EVENT,last:1){nodes{... on ClosedEvent{closer{
       ... on Commit{oid} ... on PullRequest{mergeCommit{oid}}}}}}}
     ... on PullRequest{mergeCommit{oid}}}}}' -F n=N --jq '[.. | .oid? // empty] | first // "none"'
   ```

   An issue closed by hand has no closer, so you MUST ask about that card rather than guess.

4. **Keep the candidates whose closer the version contains.**
   `gh api repos/xtdb/xtdb/compare/<closer>...<version-commit> --jq .status` is `ahead` or `identical` when it does.
   `behind` means the fix landed after the version, so the card stays put.
   `diverged` means the closer isn't on `main`, so you MUST ask about that card.

5. **Move them.**
   A test-environment deploy moves each to `Awaiting prod deploy`.
   A prod deploy archives each off the board, with `item-archive` and never `item-delete`, per [Using chalk](#using-chalk).

## Sub-issues

A sub-issue's parent SHOULD be its natural surrounding issue — the prerequisite, or the closest piece of work that explains why this matters — not automatically the top-level umbrella.
Before filing one, ask which open issue creates the conditions for this work; that's the parent.

Nesting two or three deep is fine and often right: umbrella → migration → split-out.
Flattening everything onto the umbrella out of habit loses the dependency structure, which is the thing that makes "open and un-blocked" a usable queue.

## Milestones

A milestone means two different things depending on the card's state, and both readings have to keep working:

- **Open on the milestone** means *the release is waiting for this* — the open list is the "what's left before we can ship?" queue.
- **Closed on the milestone** means *this shipped in the release* — the closed list is the release-notes scope.

So a milestone set **when you create a card** MUST pass two tests, not one:

- **End-user-visible.**
  Internal refactors, module-author-facing SPI tightening, test-infra and infrastructure cleanup go on the board with an appropriate `Stream` but MUST NOT go on a milestone, however large they are — not at creation, and not at close either.
  End users don't read about interface tightening; putting it on the milestone clutters the release notes with internal noise.
- **Blocking the next release** — would we hold the release for this?
  If not, leave the milestone off at creation and set it when you close the card.
  By then it has definitely landed in the release, so it earns its release-notes entry without ever having claimed to be a blocker.
  Every card on the open list asserts the release is waiting, so a non-blocker dilutes exactly the signal the list exists to carry, and "is this milestone still accurate?" stops being answerable at a glance.

You MAY add the milestone to an open card mid-flight, once it's decided the work is going into this release after all.
That is the same move as setting it at close, just earlier, and it is the only reason an open card SHOULD gain one.

**A bug is not automatically a blocker**, and MUST clear the same two tests.
Reaching for the milestone by reflex is how the open list fills up with work nobody intends to hold the release for.

- **A pre-existing bug is presumptively not a blocker**: if the last release shipped with it, this one can too.
  What overrides that is a change in the bug's *situation* rather than its existence — it got worse, it became reachable on a path this release adds, or something else shipping this release makes it materially more likely to be hit.
- **Severity is the test, not the issue type.**
  A `Bug` type and a `fix:` prefix say nothing about whether the release waits for it.
  Silent data loss or corruption usually does qualify, as does wedging a node or a database with no operator route out; a wrong error message on a narrow edge case usually doesn't.
- **Wrong observability can be load-bearing for something else on the milestone.**
  A metric that reads healthy when it knows nothing is ordinarily its own card, and becomes a blocker when a change already in the release makes that metric the signal an operator is told to rely on.

**Where you can't tell, you MUST ask rather than default.**
Defaulting *on* is the more expensive mistake: an absent milestone is caught when the card closes, whereas a wrong one quietly misrepresents the release scope until someone audits it.

There is exactly one open milestone, named for the release it's cut against (e.g. `2.2.1`).
You MUST look it up rather than caching its title or number:

```bash
gh api '/repos/xtdb/xtdb/milestones?state=open' --jq '.[] | "\(.number)\t\(.title)"'
```

- **More than one open** → you MUST ask the user which one is meant, not pick.
- **None open** → you MUST ask the user, not create one.

Set it on an issue or PR with `gh issue edit N --milestone <title>` / `gh pr edit N --milestone <title>`, and take it off with `gh issue edit N --remove-milestone` / `gh pr edit N --remove-milestone`.
Removing a milestone leaves the board card and its fields untouched, so it is the right move for a card that turned out not to be blocking — it drops out of the release scope and stays tracked.

## Labels

We don't make heavy use of labels, but these conventions matter:

- **`breaking change`** (note: space, not hyphen): you MUST apply this to any issue/PR that's a user-impacting breaking change.
  Same scope as the commit-message `!` rule documented in `AGENTS.md` — SQL syntax, pgwire protocol, config YAML, public Java/Kotlin API.
  Internal refactors don't count.
- **Component labels**: long-tailed set of area tags (`sql`, `pgwire`, `kafka`, `compactor`, `indexing`, `logical-plan`, `expression engine`, `xtql`, `docker`, `docs`, `dev-experience`, `performance`, etc.).
  You MAY apply one where a single area is obviously the subject.
  You MUST fetch the current list with `gh api '/repos/xtdb/xtdb/labels?per_page=100' --jq '.[].name'` rather than guessing at a name.
- **Blocked is a blocked-by edge where there's an issue to block on, and the `blocked` label only where there isn't.**
  Where a card waits on another issue, you MUST mark it with a blocked-by edge on the waiting card, pointing at that issue (the chalk `github` agent's `addBlockedBy`), rather than the label.
  The edge names the blocker, and the card shows as unblocked once the blocker closes; the label does neither.
  Where nothing the card waits on has a natural issue, it takes the `blocked` label, with a comment saying what it waits on.
- **`tokens-reqd` marks a card an AI agent can pick up and land unsupervised.**
  Like the other `-reqd` labels (`thought-reqd`, `spec-reqd`, `repro-reqd`), it names what the card is waiting on: here, only someone to spend tokens on it.
  You MAY apply it only where the card's goal and invariants are on the issue, nothing it asks has a design choice left open, and its tests would show the change is right.
  You MUST NOT apply it alongside `thought-reqd` or any other `-reqd` label, and SHOULD take it off a card whose discussion reopens a decision.
- **`unshaved-yak` marks a card an agent filed from a finding outside its own work, waiting for a human to confirm it and place it.**
  Fixing one thing routinely turns up several more, and a finding left in a session's journal or a PR comment is lost once the branch lands.
  - **You SHOULD file one, without asking, for a finding that meets all three:**
    - it isn't strictly related to the branch you're on;
    - it applied on `main` before the branch;
    - the branch isn't the best place to fix it.
  - **Search for an existing card first**, and comment on a match rather than filing a second.
  - **The rest of this file still applies** — the issue type, the 2.x board, a component label where one area is obviously the subject, and no milestone, since an unconfirmed card can't pass the blocking test.
  - **It needs no red-green before filing.**
    Tag what you haven't confirmed `assumption:` in the body — reachability above all — so triage knows what it is confirming.
  - **Triage replaces it** with whatever the card then waits on — `repro-reqd`, `thought-reqd`, `tokens-reqd` — or with nothing, or closes the card.
    It never stays alongside a `-reqd` label.

## Starting work on a card

`a-star:a-star` picks a card up once its plan is approved, starting with the card's tracker edits; this section is what XTDB needs of them.

### Read the neighbourhood first

You MUST read the issue, its recent comments, and its one-hop neighbourhood — parent, sub-issues, blocked-by, blocking — before you touch any code.
An issue read on its own can look ready while its blocker is still open, or restate a decision its parent has already settled.

With chalk in use, its `github` agent fetches the neighbourhood in a single GraphQL call.
Otherwise, `gh issue view N --comments` plus:

```bash
gh api graphql -f query='
  query($number: Int!) {
    repository(owner: "xtdb", name: "xtdb") {
      issue(number: $number) {
        parent { number title state }
        subIssues(first: 20) { nodes { number title state } }
        blockedBy(first: 20) { nodes { number title state } }
        blocking(first: 20) { nodes { number title state } }
      }
    }
  }' -F number=N
```

Where the change is non-trivial and the *why* or the *why now* isn't obvious from the issue or its neighbours, you MUST ask before starting.
A *why now* MUST be traceable to something the user said, a commit, or a file you can name.
`chalk:issue`, `chalk:commit` and `chalk:pr` ask the same question once the artefact is drafted, which is after the code is written.

### Say so on the card

When you pick up an issue or PR, you MUST say so on the card *before* you start working on it.
Two edits, and they're the whole of it:

- **Assign it to yourself.**
  The assignee is whoever is currently responsible for moving the item forward (see [The assignee owns progression](#the-assignee-owns-progression) below), so `@me` iff you're *about to work on it*.
  An issue or PR you're filing but not starting immediately stays unassigned.
  `gh issue edit N --add-assignee @me` / `gh pr edit N --add-assignee @me`.
- **Set board `Status` to `In progress`.**
  Assigning has already moved an issue to `Todo`, so this is the move that takes it the rest of the way, and the sync carries it to the issue status.
  `gh project item-edit --id <item-id> --project-id PVT_kwDOBNKmUs4AJUwS --field-id PVTSSF_lADOBNKmUs4AJUwSzgFuIbk --single-select-option-id 1ef0eeb9`
  Get `<item-id>` from `gh project item-list 13 --owner xtdb --format json`, matching on the issue number — it's the *project item's* id, not the issue's.
  Where the card is also on the [client project board](#the-client-project-board), this is the move that takes it to `Selected` there too.

The board is where everybody else sees who is on what, and for anyone outside your session it's the only place they can see it.
An unassigned card sitting in `Todo` while somebody is halfway through the work is how two people start the same thing.

The chalk skills do both of these for you — see [Using chalk](#using-chalk).

## When the work lands

When a change reaches `main` — whether you landed it, or you're told it has landed — you MUST run this checklist over the card that carries it.
With `a-star`, this checklist is XTDB's instructions for a-star's `landed` column: a session running a-star runs it when the card moves there, and any other session when told.
Landing is usually a human's move, cherry-picking or merging outside your session, so being told is the common trigger, and the checklist runs then rather than waiting for a cleanup you may never be asked to do.
A card closed without it is what a release audit has to dig out afterwards, as a fix missing from the release notes or a refactor cluttering them.

1. **Find the card.**
   It's the issue the change resolves, or the PR itself where it's standalone, per [What goes where](#what-goes-where).
   An interim PR, one step towards an issue that stays open, has nothing to do here: the checklist runs when that issue closes.
2. **Check the card has closed.**
   A commit closes an issue when it reaches `main` only where its message carries a closing keyword (`resolves #N`); otherwise you MUST close the issue by hand.
3. **Set the milestone iff the change is end-user-visible.**
   Apply the end-user-visible test in [Milestones](#milestones); the blocking test no longer applies, since the work has landed.
   - **Passes** → set the open milestone, looked up as [Milestones](#milestones) says rather than remembered.
   - **Fails** → the card MUST NOT carry one, so remove any that was set by reflex.
   - **Can't tell** → you MUST ask.
4. **Put it on the client project board iff the same test passes.**
   One judgement answers both steps: the [client project board](#the-client-project-board) takes exactly what the milestone does.
   - **Passes** → the card MUST be on it, in `Awaiting test-env deploy`; add it first where it isn't.
   - **Fails** → the card MUST NOT be on it; archive it where it is.
5. **Keep the 2.x board to one card per entry.**
   The issue or standalone PR is on it; a PR that resolved an issue is not, so archive one that was added.

With chalk in use, the board moves go through its `github` agent, with the IDs from [Cached IDs](#cached-ids), per [Using chalk](#using-chalk).

## Cached IDs

The boards' IDs are stable — cached here to avoid re-fetching each session.
The open milestone is *not* cached because it changes with each release (see the `gh api` lookup in [Milestones](#milestones)).

- Project (number): `13`, owner `xtdb`
- Project (node ID): `PVT_kwDOBNKmUs4AJUwS`
- `Status` field ID: `PVTSSF_lADOBNKmUs4AJUwSzgFuIbk`
  - `Todo`: `a9f1d437`
  - `Backlog`: `41a95590`
  - `In progress`: `1ef0eeb9`
  - `In review`: `34b2f44b`
  - `✅ Awaiting demo`: `3fbaabb5`
- `Stream` field ID: `PVTSSF_lADOBNKmUs4AJUwSzgTHM3Q`
  - `Long-run reliability`: `c7d77520`
  - `Operations`: `6e6dc34c`
  - `Indexing`: `b10b59ed`
  - `Multi-DB`: `549cec84`
  - `Authn/Authz`: `c4ecefe6`
  - `CDC / IVM`: `83edd538`

The client project board's IDs:

- Project (number): `42`, owner `xtdb`
- Project (node ID): `PVT_kwDOBNKmUs4BPBHB`
- `Status` field ID: `PVTSSF_lADOBNKmUs4BPBHBzg9jM28`
  - `Backlog`: `fe1476f9`
  - `Selected`: `17322c07`
  - `Awaiting test-env deploy`: `10fe088c`
  - `Awaiting prod deploy`: `62df88c7`

Issue statuses (org-level, a fixed set; read as `Issue.status`, set with `setIssueStatus(issueId, statusId)`):

- `Backlog`: `IS_kgAC`
- `Todo`: `IS_kgAD`
- `In progress`: `IS_kgAE`
- `In review`: `IS_kgAI`
- `Done`: `IS_kgAF`
- `Not planned`: `IS_kgAG`
- `Duplicate`: `IS_kgAH`

Issue types (org-level, set on the issue itself rather than the project board):

- `Task` — a specific piece of work: `IT_kwDOBNKmUs4A3DI3`
- `Bug` — an unexpected problem or behaviour: `IT_kwDOBNKmUs4A3DI5`
- `Feature` — a request, idea, or new functionality: `IT_kwDOBNKmUs4A3DI7`
- `Epic` — larger projects that require breaking down: `IT_kwDOBNKmUs4BnRe4`

## Using chalk

**Where the chalk plugin is available, use it** — `chalk:issue` for issues, `chalk:pr` for pull requests, `chalk:commit` for commit messages.
It carries the voice and structure those artefacts are held to, and its `github` agent does the board, assignee and issue-type mechanics for you.

**Where it isn't available, the conventions still hold.**
You MUST write the artefacts to the conventions in this file, and make the board and assignee edits with plain `gh`.
Chalk is the convenient route to the conventions rather than the source of them, so "chalk wasn't loaded" is not a reason for an unassigned card, a card left in `🔖 Selected`, or an issue body with no *why*.

With chalk in use, two rules:

- **Every GitHub interaction it covers MUST go through its `github` agent rather than raw `gh`** — issue creation, comments, PR creation, project-board updates, issue-type assignment, label changes, blocked-by/sub-issue wiring.
  That is what stops the voice guidance in the calling skill being bypassed.
- **You MUST paste the IDs from this file into the agent's prompt verbatim** for anything board- or issue-type-related — project IDs, field IDs, option IDs, issue-type IDs, labels, reviewers.
  Chalk is deliberately generic and its own instructions require the caller to supply these, so you MUST NOT ask it to discover them, and MUST NOT paraphrase them.

Under the hood, chalk runs the commands below:

- Add an existing issue/PR to the board: `gh project item-add 13 --owner xtdb --url <url>`
- Take an item off the board: `gh project item-archive 13 --owner xtdb --id <item-id>` — **archive, and you MUST NOT `item-delete`** unless a human explicitly says delete.
  Archiving keeps the card associated with the project so the tracking history survives; deleting destroys the association outright.
  Archiving is the default for any "take this off the board" instruction, including undoing a mistaken add of your own.
  Gotcha: archived items are invisible to *both* `gh project item-list` and the GraphQL `ProjectV2.items` connection, so neither can distinguish "archived" from "never added" — check via the issue instead, with the `projectItems(includeArchived: true)` query above.
- Set a field on an item: `gh project item-edit --id <item-id> --project-id PVT_kwDOBNKmUs4AJUwS --field-id <field-id> --single-select-option-id <option-id>`
- Set the issue type (org-level, not exposed on plain `gh`): `gh api graphql -f query='mutation($issue:ID!,$type:ID!){ updateIssueIssueType(input:{issueId:$issue,issueTypeId:$type}){ issue { id } } }' -f issue=<issue-node-id> -f type=<type-id>`
- Add the breaking-change label: `gh issue edit N --add-label 'breaking change'` / `gh pr edit N --add-label 'breaking change'`

Re-fetch IDs where the tables above look stale:

- Project fields/options: `gh project field-list 13 --owner xtdb`, then `gh api graphql -f query='query { node(id: "<field-id>") { ... on ProjectV2SingleSelectField { options { id name } } } }'`.
- Issue types: `gh api graphql -f query='query { organization(login: "xtdb") { issueTypes(first: 20) { nodes { id name } } } }'`.

## The assignee owns progression

**The assignee is whoever is currently responsible for moving the item forward, end-to-end.**
That means chasing whoever needs chasing, unblocking what needs unblocking, replying to whoever needs replying to, and working out what needs doing.
It doesn't mean doing all of it yourself — delegate where that helps — but the coordination is yours.

- **You MUST keep the card description accurate as the work changes.**
  Journaling comments are welcome on top, but the description is what lets a reader understand the current state without reducing over the comment history.
  Updating it is `chalk:issue`'s job.
- **You MUST keep `Status` correct.**
  Awaiting review means the reviewer is actually on the PR; needing a re-review means pressing the re-review button, so they're notified.
- **On a PR, the assignee holds the lock on the branch.**

**You MUST fix the assignee whenever it's wrong** — if it's you and it shouldn't be, or it's not you and it should be, change it, including to nobody.
That's the more common case, and it costs nothing.

## Branches live on your fork

You SHOULD work from a fork of `xtdb/xtdb` rather than pushing branches to the main repo, so branch cleanup is yours rather than everyone's.
