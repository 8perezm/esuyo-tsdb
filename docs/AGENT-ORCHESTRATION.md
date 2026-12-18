# How the work is orchestrated

The rules the leader (Claude, in the owner's session) follows when it plans work,
hands it to worker models, checks it and puts it on `main`. The owner can read
this to know what to expect, and change any rule by saying so. The record of what
is happening right now is `ROADMAP-V1.md`; this file is the rulebook.

Private material (prices, benchmark numbers, usage figures, credentials) is kept
outside the repository and is not repeated here.

## 0. Current settings (the one place numbers live; edit here when the owner changes them)

Everything the owner changes from time to time is in this table. No other file, scheduled reminder or brief repeats these numbers: they point here. When the owner says "increase to 8", "drop to 3", "no DeepSeek today", the leader edits this table FIRST (value, date, owner's words), then acts on it, then tells the owner what changed.

| Setting | Value | Since | Owner's words / note |
|---|---|---|---|
| **Target number of live workers** | **7** | 2026-12-18 | "We will be running with 7 agents until the task [moving developer documents out of ./docs into the private repository] is completed." TEMPORARY: return to 6 when the docs-split job is merged. (was 6) |
| Main model for building | `opencode-go/muse-ember-1.1` (`#high` normal, `#xhigh` hardest) | 2026-12-17 | "Use Ember for most of the work" |
| Review model | `opencode-go/hy4-flash` (`#high`) | 2026-12-17 | "Use hy4 for reviews" |
| Last-resort model | `opencode-go/deepseek-v4.1-flash` (weekday starts only 04-06 and 10-01 UTC; weekends any time) | 2026-12-17 | "Use DeepSeek as a last resort"; not used on 2026-12-17 |
| Approved machines | dev-02 (server), the laptop, dev-03 (details in `worker-rules/MACHINES.md`) | 2026-12-17 | |
| Server disk floor | exactly 20 GB free, never raised | 2026-12-16 | About 154 GB free on 2026-12-18 after the owner agreed old generated comparison data could go |
| **Full test suites at once on the server** | **3** | 2026-12-18 | Was 2 because each build takes about 9 GB and the disk was tight; raised when the old comparison data (112 GB) was deleted. Not more than 3: the timing-sensitive tests flake above about 20 test threads on 20 cores |

**How a change of the worker count works.**
- **Raising** (for example 6 to 8): the leader launches the extra workers immediately from the queue (reviews of finished branches first, then new jobs), checking that the machines can take them (load, suite slots, disk) and says so if they cannot.
- **Lowering** (for example 6 to 3): the leader stops refilling. Workers that are running are NOT stopped; they finish their task and report, and slots are not refilled until the live count is under the new target. The leader stops a running worker only if the owner says so.
- **The scheduled check** (every 30 minutes) tells the leader to read this table for the target. The leader compares the live count with it at every check and every finish, and refills or holds accordingly.
- The leader records every change in the change log below, and updates the private orchestration notes and the memory index in the same step.

Change log: 2026-12-16 4 workers; 2026-12-17 6 workers; 2026-12-18 settings moved into this table; 2026-12-18 server suite slots 2 to 3 (disk space freed).

## 1. Roles

- **Owner**: decides scope, trade-offs and anything that changes behaviour a user
  can see (for example error versus NULL, a dependency, a security trade-off).
- **Leader**: plans, writes the briefs, launches and watches workers, reads and
  checks what they report without trusting it, merges, runs the final gates and
  pushes `main`. The leader does not do the hands-on build work if a worker can.
- **Workers**: separate model sessions (OpenCode, agent `builder`), each in its
  own git worktree and branch. They write code, tests and reports. They cannot
  commit, merge, delete or push; the leader does.
- **Reviewers**: workers whose job is to disprove a branch. A reviewer is never
  the same model as the author.

## 2. Limits

- **The target number of live workers is set in section 0** (currently 6). The leader keeps exactly that many live at all times, never more, and refills a slot the moment a worker finishes: reviews of finished branches first, then merges, then the next most important job; it also keeps the live count equal to the target when the owner changes it. (History: 4 until 2026-12-17, then 6.)
- **Models** (owner, 2026-12-17, after the upgrade to OpenCode Go Plus): `muse-ember-1.1` does most of the work (builds, fixes, merges, soaks, documentation), `hy4-flash` does the reviews, and `deepseek-v4.1-flash` is a last resort for the hardest problems. The paid
  ids, never the `-free` ones. **Thinking variants** are chosen with `-m provider/model#variant` (Ember: minimal, low, medium, high, xhigh, max; Hy4: none, high; DeepSeek: low, high, max): Ember `#high` normally and `#xhigh` for root-cause and concurrency work, Hy4 `#high` for reviews. The scorecard records the variant. Banned by the owner: Muse Spark, Subq Savant,
  MiMo, other DeepSeek ids.
- **DeepSeek hours (owner, 2026-12-16)**: on weekdays do not start or resume a
  DeepSeek worker between 22:30 and 10:00 UTC; use it again from 10:00. Weekends
  have no peak hours and it may start at any time. A DeepSeek worker already
  running may finish, and its brief must end before 01:00 UTC on a weekday night.
- **No automatic fallback** to another model. If a session is cut off by the
  provider, the leader resumes the same session later, or says so and uses
  another allowed model.
- **Resume instead of restart**: a resumed session keeps its context and cache.
- Every worker gets a **time limit** (usually 2 to 3 hours) and a deadline for
  starting new runs, so that a report always exists.

## 3. Life of a change

1. **Brief.** One tight task, the files to read first, the proof required, the
   time limit, the ports and directories it may use, and a list of what is
   forbidden. The brief ends with: report plainly what was not done.
2. **Branch.** A new worktree and branch from the right base (a review branches
   from the branch it reviews, never from an integration branch).
3. **Build.** The author works, runs targeted tests, then fmt, clippy and the full
   suite, and writes a report with exact rerun commands.
4. **Collect.** The leader reads the whole report, commits the worker's tree,
   merges the current `main` into the branch, and runs a compile check of **all
   targets, tests included**, even when the merge was clean.
5. **Independent review.** A different model reproduces the claims, attacks the
   change, measures speed against `main`, and returns **GO or NO-GO** with the
   deciding evidence, severities, and what it did not do.
6. **Fix rounds** until the review says GO. A NO-GO is normal; every round is
   scored.
7. **Gates on the integration tree.** The reviewed branches are merged into one
   tree and tested together: fmt, clippy with warnings as errors, the full suite,
   chaos seeds (standalone and Raft), and real client programs (standalone and
   Raft).
8. **Merge and push.** The tested commit is merged into `main`; the leader checks
   that the code on `main` is byte-for-byte the code that was tested, then pushes.
   Pushing `main` after passing gates is authorised; force pushes are not, and
   nothing else is pushed.
9. **Record.** `ROADMAP-V1.md` is updated at every event, and the worker is scored.

## 4. Reviews

- A reviewer **reproduces, not reads**: it reruns the author's claims on its own
  build, then tries to break the change with its own harness.
- It compares **release with release**, against `main`, with several alternations
  under a quiet-machine wrapper; anything over 3% against `main` is a finding.
- It must say **what it did not do**. Honest gaps are scored higher than a
  confident report with holes.
- Findings are classed: blocks the merge regardless; needs an owner decision;
  fix later. Owner decisions are written with the measured numbers so the owner
  can decide without guessing.
- Security reviews measure the real attack (rates, lockouts, bypasses), not the
  design on paper.

## 5. Gates

Nothing reaches `main` without all of these on the final merged tree:

1. `cargo fmt --check` and `cargo clippy --all-features --all-targets -- -D warnings`.
2. The full test suite, with the number of tests passed recorded. A flaky test is
   named, rerun, and logged in the roadmap; it is never ignored silently.
3. Chaos runs (kill and power-cut style) for a single node and for a Raft cluster.
4. Real client programs against a single node and a cluster.
5. For performance-sensitive changes, a speed table against `main`.

## 6. Machines and resources

- Three Linux machines are approved: the **benchmark server** `dev-02` (miguel@192.168.5.40, 20 cores; drained, cordoned and
  idle, used only by this project; everything lives under one directory; **the free disk floor is exactly
  20 GB and is never lowered**; the leader alerts at 27 GB) and the **benchmark
  laptop** (a RAM disk for builds; its SSD is spared: no run data there) and
  **dev-03** (agent@192.168.5.92, added 2026-12-17: i5-8500T, 6 cores, 30 GB, 256 GB NVMe, no sudo;
  toolchain and `zig cc` copied from dev-02, psycopg in `~/bench/pyclient`; a quiet host for
  3-node proofs, soaks and timing, builds in its 16 GB `/dev/shm`; **no full suites**, except the one
  timing run per job the owner asked for: first data point 1.45x slower than dev-02 in total).
- Build and test discipline for workers: the standard build environment (no
  debug info, no incremental builds), one target directory per worker, a lock so
  only one cargo build runs at a time, **at most two full suites at once** on the
  server and **never a full suite on the laptop**, delete test executables after
  every run, wait with one long blocking command instead of polling.
- Never touch other people's files or the system's services; never stop the
  shared OpenCode service; never write the owner's data directory.
- **Before stopping a process, check which working directory it belongs to.** Stop
  only processes the leader's workers started, by process id, never by pattern.
- Timing numbers are only taken under the quiet wrapper, on the laptop.

## 7. Watching

- **Hourly check, every hour a worker runs** (owner's standing order): for each
  worker, hours running, idle minutes, last words and command; load, locks and
  disk on both machines. The leader judges each worker (progressing, stuck,
  looping, past its limit) and acts: unblock, redirect, give a deadline, stop or
  leave.
- Monitors for: a worker leaving the active list (a watcher script, `watch-workers.sh`, polls the
  active sessions every 45 s and prints one line when a registered worker finishes or never started;
  workers are detached background processes, so without it nothing triggers the leader and finished
  workers sat idle up to 30 minutes). Monitor tools expire after 5 to 30 minutes whatever the settings, so the watcher runs as a background shell task that EXITS on the first event (the harness notifies the leader when a background task exits); the leader re-arms it after every event and at every check, server disk below 27 GB, laptop RAM disk above 90%.
- **After every launch** read the head of the worker's output file within a minute and check that
  the session is active. A leader refills to 6 live workers at every check.
- A worker that ends its turn with a run still pending is resumed with a short
  continue brief.
- **Scorecard**: every finished worker is scored out of 10 for result and for
  effort, with what it delivered and what it did not, to decide which model gets
  which kind of task.

## 8. Merging

- Keep each file's existing **line endings**; a whole-file change makes every later
  merge conflict on every line.
- Resolve conflicts by understanding both sides (additive hunks keep both). A
  conflict in code that decides results (for example arithmetic) goes back to the
  author with a verification plan, not to a quick pick.
- Branches that depend on one another are merged in a stated order; a disk
  format version number claimed by two branches is coordinated before either
  merges.
- Decisions the owner has made bind every brief (licence, COPY semantics, what
  version 1 is, password rules, login throttle trade-off, merge feature branches
  before splitting large files). They are recorded in the roadmap and in the
  leader's notes.

## 9. Bugs in batches

Open bugs are grouped by type and area (see `ROADMAP-V1.md` section 7a). One worker
session takes several in one branch, because the review and the gate, not the
fixing, dominate the time. Each bug still gets its own commit and a test that
fails on `main` and passes on the branch; a high-severity bug leads its batch and
is not squeezed; a batch closes only when every item is fixed or moved to an
owner decision with the reason. An item is removed from `ROADMAP-V1.md` at the
merge that closes it (or at the owner's accepted decision, or when it is proven
not a bug), and one line is added to `docs/ROADMAP-V1-CLOSED.md` with the date,
short title, severity and the commit plus test or document that proves it. The
roadmap is a live list of open and in-review work, with the current state of each
row and no log of dated updates; a merged branch alone does not close a finding
whose own evidence still shows it open.

## 10. Confidentiality and safety

- Competitor benchmark numbers and licence-bound files stay in the private
  folder, which is never committed. Repository documents carry no competitor
  numbers.
- Workers never receive secrets; credentials are never printed or copied.
- No attribution lines in commit messages.
- Questions that belong to the owner are asked with the decision named, and the
  work continues on what does not depend on the answer.

## 11. Lessons that became rules

| Date | What happened | Rule |
|---|---|---|
| 2026-12-16 | A guard patch from a bisect was wrong; only an adversarial stress review found duplicate keys and a wedge | Concurrency changes need a stress review by a second model, not just green tests |
| 2026-12-16 | A reported speed loss was a debug build compared with a release build | Compare release with release |
| 2026-12-16 | Two workers deleting each other's test executables corrupted runs; the server disk filled five times | One target directory per worker, suite slots, delete own executables only |
| 2026-12-16 | A clean-looking merge of `main` did not compile the tests (a new struct field) | Compile all targets after every merge |
| 2026-12-16 | A whole-file line-ending change made a branch conflict on every line | Keep each file's line endings |
| 2026-12-16 | The leader stopped a process by guess and hit another worker's run | Check the working directory before stopping anything |
| 2026-12-16 | A worker's full suite without the standard environment grew its target to 43 GB | Every brief carries the full environment line; disk monitor at 27 GB |
| 2026-12-16 | A login throttle that refused over-limit guesses immediately leaked the result of every guess | Security claims are tested by measuring the real attack |
| 2026-12-16 | Reviews found real regressions the authors and the leader missed (guarded division, signed zero, missing column in backups) | Authors are never trusted to review themselves |
| 2026-12-17 | The leader committed a worker's tree with `git add -A src tests docs scripts`, leaving four edited example files uncommitted; the compile check ran on the working directory, so it passed while the committed branch did not compile | Commit with `git add -A` for the whole tree (check `git status` is clean except untracked scratch), and compile-check from `git archive` of the committed branch, never the working directory |
| 2026-12-17 | The gate script printed `SCRIPT_RC=0` although the full suite hit its 3000 s timeout (`test 124`, 11 of 194 suites ran, 12 tests hung in a merge deadlock) | Read the `test` line and the suite count of the gate output, never `SCRIPT_RC`; a merge of two reviewed branches needs its own gate and can hide a deadlock neither branch has |

## Making sure workers finish every task (added 2026-12-17)

Today workers skipped required items in five ways: a reviewer stopped at 0.9 h of 2.5 h with half the list undone, an author never ran the full suite on a change in the commit-guard hot path, an author dismissed a 53% insert slowdown as a "small absolute delta", a power-loss oracle examined zero acknowledged writes and still reported success, and a harness model discarded fsynced data. The rules that answer this:

1. **Exit gate in every brief and every resumed session.** `scratchpad/done-block.md` is appended to each brief (and attached to running sessions as the instruction entry `leader-exit-gate`): the worker lists every requirement of the brief in a table with status and an evidence file, may not stop while items are open and time remains, and ends the report with "What I did NOT do".
2. **Negative control.** Every proof or oracle must be run once against a deliberately broken input and print how many cases it examined; a check that examined 0 cases or never failed is not evidence.
3. **Speed against pristine main** for any statement-path change: 7 alternations, runs of at least 5 s, quiet host, above +2% is a finding.
4. **The leader verifies, not just reads.** Before accepting a report the leader checks (a) the requirements table has an evidence file for each DONE, (b) one or two headline numbers against the saved logs, (c) the real test counts in the gate output, (d) that the claimed new tests exist in `git diff --stat`. A missing item goes back to the same worker (resume) with only the missing items.
5. **A different model reviews, and the review is told to distrust the proof**, not only the code: the power-loss and roles reviews found what the authors' own evidence hid.
6. **Hourly check compares progress to the table**, not just to activity: a worker that is busy but has not started items 3 to 5 at the two-thirds mark gets a message with the remaining items and the time left.
| 2026-12-17 | Four workers launched at once exited immediately with `Failed to change directory`; found 30 minutes later at the next check, because `export MSYS_NO_PATHCONV=1` was set in the same shell call BEFORE the launcher | Launch first, export the path-conversion override only afterwards (for the API calls); read each worker's output head and the active list right after launching |
| 2026-12-17 | The leader committed with `git add docs` in the main checkout and swept another session's untracked `docs/RESTRUCTURE-PLAN.md` into a docs commit | In the main checkout stage only the specific files changed; `git add -A` is only for worker worktrees |
| 2026-12-17 | The leader told the owner the benchmark server was a shared node with other tenants, from an unverified guess | Never state facts about the owner's machines that were not read from them; the server is dedicated to this project |
| 2026-12-17 | Workers cannot run `git merge`/`git archive` in their sessions (permission rule); the time-zone worker finished with the merge undone | The leader merges `main` into the branch before the brief (or hands over a mid-merge tree with the conflicting files named); a byte-exact pristine-main tar is published on every host (`~/bench/pristine-main-<commit>.tgz`) for speed comparisons |
| 2026-12-17 | Workers finished with the hardest items undone and a short report (round 10, round 2) | The exit gate (above); the leader hands the leftovers to the next round at once and does not call a branch done |
| 2026-12-17 | A worker's hand-made merge of `main` (git merge blocked for it) looked fine in `src/` and `tests/` but dropped 878 files of docs, scripts and bench, and left 29 `.orig/.rej` files that the leader committed with `git add -A` | After any worker-made merge the leader runs `git diff --numstat main HEAD` summed per top-level directory BEFORE committing (expected: only the feature's files differ), deletes merge leftovers, and rebuilds docs/scripts/bench with a 3-way merge against the old merge base; a manual tree is joined with `git merge -s ours main` only after that check |

## Standing rules live in documents, briefs hold only the task (added 2026-12-18, owner's idea)

A worker brief used to repeat about 9 KB of standing rules (machines, environment line, locks, disk and load, waiting, exit gate), and the repeated copies had drifted into contradicting each other (laptop-only versus server, laptop suites versus never). The standing rules now live in four documents in a folder next to the worktrees, outside the repository (`worker-rules/`: `README-FIRST.md`, `WORKER-RULES.md`, `MACHINES.md`, `EXIT-GATE.md`, each with a version stamp). A brief is a short header, a read-first pointer and the task. The worker's first message must say `Rules read: worker-rules <version>`, which the leader checks. When a rule changes, the leader edits the document once, bumps the version, and tells running workers with one short instruction to re-read it; the lessons table records why. The folder never contains private benchmark material, because workers must not read it. The leader builds briefs with a small generator script from a task file.
| 2026-12-18 | A reviewed GO branch (constraints, new WAL record kind) merged text-clean with main (power-loss added an exhaustive match over record kinds) but failed to compile: `non-exhaustive patterns` | Reviews run on the tree they were given; after main moves, re-merge and compile all targets BEFORE gates; new enum variants need a grep of every exhaustive match; the fix goes on the feature branch, not on the integration tree |

## Keeping branches close to `main` (added 2026-12-18, owner's concern: branches far behind `main` make merging harder)

A branch that drifts far from `main` costs more at merge time: today the time-zone branch was about 200 commits behind, and COMPRESS and time zones each hit four text conflicts plus one semantic break (a new record kind broke an exhaustive match elsewhere). The rule is to merge `main` into a branch often, but only when nobody is working on it.

1. **Only the leader merges** `main` into a branch. Workers cannot run git merge (and the one hand-made merge that was allowed dropped 878 files). If conflicts are large the leader hands the worker the tree in mid-merge and the worker resolves them by editing files; the leader commits.
2. **Merge window = the gap between rounds.** A round is one worker session on a branch (2 to 3 hours). When it finishes and before the next worker (author or reviewer) starts, the leader merges current `main`, runs the per-directory diff check (`git diff --numstat main HEAD` per top-level directory), and compiles ALL targets from `git archive`. No merge of `main` into a branch that a worker or reviewer is working on: it would invalidate their build and their evidence.
3. **Maximum lag is one round.** Because every round starts from a freshly merged tree, a branch is never more than about one round (2 to 3 hours of `main` movement) behind its own worker. The hourly check lists `behind=N` per worker; a branch idle for a long time (not in a round) is merged at the next gap, not left to age.
4. **New jobs** branch from the latest `main`; nothing to merge.
5. **Merges to `main` are allowed at any time** (they do not touch a worker's tree). If a merge to `main` touches files a running worker is editing, the leader tells that worker at once so it can plan for the later merge.
6. **Reviews run on the tree they are given.** After a review verdict, if `main` moved, the leader merges again, recompiles, and runs the gates on the merged tree before pushing. A semantic break found there goes back to the feature branch as a fix, not as a patch on the integration tree.
7. **The speed baseline moves with `main`.** Whenever `main` is merged into a branch, the leader builds a new pristine tarball from that `main`, puts it on all three hosts and names it in the next brief (`worker-rules/MACHINES.md` refers to the file in the brief); a baseline older than a merge that touched the measured path can hide a regression or invent one.

## Restructure drain (added 2026-12-18, owner: do the restructure sooner; the leader decides the timing)

Job 11 (splitting the large files, then the module and crate restructure in `docs/RESTRUCTURE-PLAN.md`) is under way. Until the branches in flight have merged the leader does not launch new author jobs that edit the big source files (`sql/exec.rs`, `plan.rs`, `pg_compat.rs`, `pg/mod.rs`, `partition.rs`, `repl/*.rs`, `sql/expr.rs`, `sql/catalog.rs`): free slots go to reviews, merges, documentation and test/script tidying and to the splitter tool and its dry run (`tools/restructure/`). Workers put new scripts and evidence under `tools/review-harness/<task>/`, not `scripts/`, and keep their hunks in the big files small (worker-rules v3). Each restructure step is proven by a mechanical line-multiset proof, an item-set proof and an identical test list, not by reading the diff (plan rules 6 and 7). The leader reports each step as it merges and does not ask first.

