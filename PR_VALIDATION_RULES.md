# Local PR validation rules: the Rust port of `lmcache_l2_plugins`

Companion to `NATIVE_PORT_INSTRUCTIONS.md` (the port brief). That file says what to build and what done means. This file says what must be proven, on your own machine and on the real devices, before any pull request in this work is raised or updated in `LMCache/lmcache_l2_plugins`.

The plan is one rewrite and one cutover. The storage engine moves to Rust once. After the swap there is no Python engine, no runtime switch between engines and no fallback. That shapes these rules in two ways:

- The Python engine is the oracle only until the swap deletes it, so what it knows is frozen first (§5).
- The swap PR carries the whole risk, so its gate is the heaviest (§11).

CI is not the validator. The runners have no real storage and run only the checks the repo already has. A PR arrives with its evidence; it does not go looking for it.

Read this file and the port brief at the start of every session.

## 0. Inputs and precedence

```text
AUTO_OPEN_DRAFT = no      # yes: with the gate green and a PASS verdict, push to the fork and open a draft PR without asking
PR_LINE_BUDGET  = 1500    # added or changed lines per PR, not counting generated files, lock files, fixtures and whole-file deletions
VERIFIER        = <a fresh agent session that did not write the change; "human" if there is none>
SHADOW_HOURS    = 24      # length of the shadow soak the swap PR needs (§11)
```

The port brief's inputs (`BENCH_ROOTS`, `PEER_HOSTS`, `PRIVILEGED_OK`, `WRITE_BUDGET`) apply here unchanged.

When rules conflict, the earlier one wins:

1. `AGENTS.md` in `lmcache_l2_plugins`.
2. The port brief's rules R1 to R10 and its stop-and-ask list.
3. This file.
4. The defaults of any workflow plugin you run under, pstack included (§17).

This repo has no PR policy of its own for agents, so three things are fixed here, following `LMCache/LMCache`:

- PRs open as drafts, and only a human marks them ready.
- Every commit carries `Signed-off-by`, as the repo's history does.
- You do not push or open a PR without the user's word, unless `AUTO_OPEN_DRAFT` is `yes`.

The reviewer HTML explainer that `LMCache/LMCache` requires is not required here. Attach one only if a maintainer asks.

## 1. The idea

Writing the Rust is the cheap part. Knowing it is right is the expensive part, so the verification is built first and treated as part of the product.

- The Python engine is the oracle, and it has an end date. A check asks "do the two engines agree", not "is this correct". Once the swap deletes the Python engine nothing more can be asked of it.
- One engine at a time. The product runs Python until the swap and Rust after it. No hybrid state ships: a path that crosses between languages per object costs more than it saves and doubles what has to be verified.
- With no fallback, rollback is pinning the last Python release. That works only while the on-disk format is unchanged, because a pool of another format version is refused at start in both directions. The format rule in the port brief (R2) is what makes this plan safe.
- A green test suite is not parity. Anthropic's Rust API passed about 98% of its ported tests in a month when only about a quarter of production inputs matched.
- A verifier can be satisfied the wrong way. Something other than the verifier has to judge whether a fix is one you would ship.
- A number means nothing until you can say what limits it.
- A check that cannot fail proves nothing. Show that each one can.

## 2. Shape of a PR

**V1. One unit.** A PR does one thing a reviewer can check in one sitting: a refactor, one engine slice, one fix, or one measured optimisation. A cleanup found on the way gets its own PR. A behaviour-preserving change and a behaviour change never share one.

**V2. Series order.** Each step preserves behaviour against the step before it and brings its own differential check.

| Step | Content | Product runs | Compared |
|---|---|---|---|
| 0 | The gate and the differential harness. No product change. | Python | Python against Python |
| 1 | The engine boundary inside the adapter, and tests ported to it | Python | old adapter against refactored adapter; old and ported tests both green |
| 2 to n | Rust engine slices, built and tested in the tree, unused by the product | Python | Python engine against Rust engine, through the boundary |
| swap | The shell calls Rust. The Python engine, its coupled tests and `format.py` are deleted in the same PR. | Rust | everything (§11) |
| after | Fixes and improvements | Rust | Rust against the frozen oracle (§5) |

Shape the boundary in step 1 so it crosses FFI cheaply: plain data in and out, no shared mutable objects, side effects as an explicit event stream.

Slices land on the main branch by default. If the maintainers prefer an integration branch, the same rules apply with that branch as the base, and the swap is its merge.

**V3. No hybrid, no switch.** Until the swap, the Rust engine is constructed only by tests and the harness, through a private constructor argument. No adapter param, environment variable or import fallback selects an engine, before the swap or after it. The swap removes the private argument together with the Python engine.

**V4. Commit order proves the work.** Pin before reshape: a characterization test or equivalence check lands before the structure moves, and lint or type checks are not a pin. Failing reproduction before fix. Subtraction before addition. Baseline before optimisation. Every commit builds, passes Tier 0 alone, and carries `Signed-off-by`.

**V5. Size.** Over `PR_LINE_BUDGET`, split or ask. A human has to read every changed line, so size is a review cost, not a style point. In the swap PR, whole-file deletions are listed, not counted.

**V6. Class.** The gate derives the class from the changed paths. You may raise it, never lower it.

| Class | Touches | Tiers |
|---|---|---|
| A | docs, CI, packaging, tooling only | 0, 1 |
| B | Python: the boundary, the shell, tests | 0, 1, 2 |
| C | the Rust engine, FFI or its build | 0, 1, 2 |
| D | carries a performance claim | as B or C, plus §8 on the affected cells |
| S | the swap | 0 to 3, the checklist in §11, the user's sign-off |
| E | after the swap: durable-write order, the syscall sequence, anything near the on-disk format | 0 to 3, and the user's sign-off |

## 3. The gate

**V7. One command.** Build `tools/pr_gate`, the smallest script that does the job, with one entry point that takes a tier, runs every check for the current head, and writes `gate.json` and logs into an evidence directory named by the head SHA. Each check records its exact command, exit code, duration and artifacts. Nothing is run by hand and reported from memory. The reviewer and the verifier rerun the same command.

**V8. Test the artifacts you ship.** Build the shell wheel, its sdist and the engine wheel from the head, install them into a clean environment, and run the tests from outside the checkout, as CI does. Assert the plugin imports from `site-packages`. The engine is benchmarked from release builds only; the gate records the build profile and refuses a performance comparison on a debug build.

**V9. Four results only:** `pass`, `fail`, `not run (reason)`, `not applicable (reason)`. A check you could not run is never reported as passing. Paste output; do not describe it.

**V10. Red means no PR.** Do not raise a PR to see what CI says. A flaky check is a finding: measure its failure rate on one build, find the cause, fix the check or the code. Never rerun until green. After two failed fixes that share an assumption, stop, write the assumption down, and test it directly before a third.

| Tier | Budget | What runs |
|---|---|---|
| 0 | seconds, on every edit | format and lint for Python and Rust; `cargo test`; unit tests of the touched module; the encode check (V14) |
| 1 | minutes | the local mirror of CI (Appendix); engine wheel build and clean install; the old and the ported suites on the Python engine, the ported suite on the Rust engine; the replay check with all lanes (§4); the test-change list and port map (§6); blast radius (§9) |
| 2 | tens of minutes, on a real `BENCH_ROOT` | the repo e2e against the installed wheels, one server and cross-server; the upgrade and rollback checks (port brief C2, C3) when engine or shell changed; differential cases and recorded traces on the real root; a 50-kill crash loop when a durable path changed; the smoke A/B (§8); a sanitizer run when Rust changed |
| 3 | hours | the port brief's gates in full: F2 volume, F3 at 500 kills, the F5 soak, the §5.7 matrix |

## 4. The parity signal

**V11. Lanes.** Each lane is its own process and its own environment.

- `ref`: the Python engine. Before the swap, the wheel built from the merge base. After the swap, the last Python release in its pinned environment (V20) for as long as that still installs, and the frozen corpus (V19) otherwise.
- `cand`: the head. Before the swap, the Rust engine through the boundary. After it, the product.
- `aa`: `ref` a second time.
- `product`: before the swap, the head wheel as a user gets it. It must equal `ref`: Rust landing in the tree must not change what ships.

Any `ref` against `aa` difference is noise from the harness or from nondeterminism, never a finding. Fix the normalizer, or mark the case concurrent, until `aa` is clean. Only then read `ref` against `cand`. When a difference appears, suspect the observation first and rerun `aa` before touching the engine.

**V12. World, case, channels.**

- World: what a case's lanes share. The root (tmpfs or a real `BENCH_ROOT`), pool geometry and adapter params, number of pools, LMCache version, pre-existing state (empty, or a pool the other engine wrote), the fault plan.
- Case: a deterministic script of operations (store, lookup, load, delete, list, tick, close, reopen, crash at a point) with seeded payloads and faults scripted through the seam.
- Channels: everything observable, each one normalized.

| Channel | Compared |
|---|---|
| results | per task: store ok and bytes, lookup and load bitmaps, exception type |
| bytes | the digest of every destination buffer on a hit; the guard pages around it untouched |
| events | the ordered stored, accessed and deleted notifications, and their order against completions |
| views | `report_status()`, a full `list_l2_keys()` walk, `get_usage()` |
| disk | every pool file decoded: super, record sequence, payload digests, names and sizes |
| durability | the seam's journal: writes, syncs, truncates and unlinks per file, in order |
| liveness | which calls returned within their bound under a scripted hang |

Map what is random by construction (nonces, timestamps, task ids) to ordinals. Serialized cases compare disk bytes exactly. Concurrent cases compare the live set and each object's record fields and digest, because placement depends on scheduling in both engines.

**V13. Checkpoints and fingerprints.** Order the comparison along the path, so the first difference says where to look:

- store: accept or reject, key hash and layout fingerprint, placement, payload checks, object bytes, PUT record, sealed block, completion, notification;
- load: lookup, entry, read, validation outcome and miss reason, destination digest, notification;
- start: super, replayed records, live set, recovered notifications.

All of these can be read from the channels without instrumenting the Python engine.

A difference record holds the case, the operation index, the checkpoint, the field, the first differing byte and both lengths. Its fingerprint is checkpoint, field, offset and length gap. Group by fingerprint: one fingerprint is usually one bug. Fix the earliest checkpoint first and rerun everything, because an early difference hides later ones.

**V14. Three speeds of the same check.**

- Encode check, under a second, no I/O: Rust encoders and hashes, byte for byte, against `format.py` before the swap and against the golden vectors after it.
- Replay check, seconds: scripted cases on tmpfs through the fault seam, all channels, all lanes.
- Device check, minutes: the same cases plus recorded traces on a real `BENCH_ROOT`.

**V15. Recorded traces.** Record real serving sessions at the adapter's public interface: operation, key hash, size, layout fingerprint, relative time. No payloads and no key text. Payload bytes are regenerated from a seed, so content checks still work. Replay the traces through the lanes. Synthetic cases cover what you thought of; traces cover what real traffic does.

**V16. Cases come from behaviours and have to earn their place.** Every case names the contract-inventory items it covers. An item with no case is listed as uncovered in the PR. A case counts only if it goes red when its behaviour is broken: break the behaviour in a scratch build, or use a seeded bug from §15, and watch it fail. Expected values come from the reference lane or from the requirement, never from the candidate.

**V17. Mutate where this code has edges.** Sizes 0, 1, 4095, 4096, 4097 and the largest allowed object plus and minus one. Key lengths around 3987 bytes. Counts of 0 and 1. A capacity that just fits and one that just does not. A fault at every Nth syscall. Keep a mutant only if it finds a difference or reaches a line no case reached, measured on both sides while both exist (`coverage.py` for Python, `cargo llvm-cov` for Rust). A line still unreached after several tries is listed as difficult, with a decision: the harness needs more reach, or the line is dead.

**V18. The ratchet.** Check in the list of cases the Rust engine does not pass yet. A PR may only shorten it. A case that passed at the merge base and fails at the head blocks the PR. Every PR reports cases run, operations compared, differences by fingerprint, `aa` noise, and the change to the list. The list is empty before the swap PR is raised.

## 5. Freezing the oracle

The swap deletes the only thing that knows the right answers. Before the swap PR is raised, capture them.

**V19. Freeze, from the last Python commit:**

- the corpus: for every differential case and recorded trace, the normalized output of every channel;
- golden vectors: encoder and hash outputs from `format.py`;
- golden pools: pool directories the Python engine wrote, in each state that matters. Fresh; after rotation; after drops and deletes; killed at each of the five crash points; with a log left unsettled by a failed super write; superseded by a newer owner; with peers;
- the baseline: raw results of the performance matrix on every `BENCH_ROOT`, with their fingerprints.

Each artifact carries a checksum and the commit that produced it. Keep them in the repo when they are small, and as release assets referenced by hash otherwise.

**V20. Pin the reference.** Record the last Python release, its wheel hash and a lock of its environment, so the gate can rebuild a `ref` lane on demand. One day it will stop installing; the frozen artifacts are what remain.

**V21. After the swap, a frozen expected output is never regenerated from the candidate.** Changing one is a contract change: the PR gives the reason and needs the user's sign-off. A case added after the swap has no Python answer. Say so, and take its expected values from the design doc or the requirement.

## 6. Test integrity

Most of the existing tests reach inside the Python engine, so they have to be rewritten to survive the swap. That rewrite is where assertions get quietly weaker.

**V22. Port the tests before the engine.** A test coupled to Python internals is rewritten against the engine boundary or the adapter's public interface, using the fault API from the port brief (§3.5), while the Python engine still exists. It passes on the Python engine first. No Rust slice is raised before the tests for its behaviours are ported and green on Python.

**V23. The port map.** The gate lists every old test with its ported counterpart or its retirement reason, and every old assertion that has no counterpart. A ported test that asserts less than its original is a weakened test, unless the dropped assertion was about a Python internal with no observable effect. Say which.

**V24. Old tests stay until the swap** as a cross-check, and are deleted only in the swap PR.

**V25. Tests are not edited to fit the implementation.** The gate lists every change under `tests/`, `.github/e2e/` and the frozen artifacts against the merge base: removed tests, removed or loosened assertions, new skips and xfails, widened tolerances and timeouts, expected values now computed by the code under test, mocks standing in for real paths. Each line needs a reason in the PR. The verifier reads this list first.

**V26. Fail before, pass after.** Every new or changed test comes with two pasted runs: failing on the pre-change code for the expected reason, passing on the head. A ported test is also shown to fail on a seeded bug for its behaviour.

**V27. Assert what a user of the adapter or of the boundary can observe:** results, bytes, events, status, files. A test that survives a broken behaviour, or breaks under a harmless internal change, is rewritten or dropped, with the reason in the V25 list.

## 7. No shortcuts the verifier cannot see

**V28. Port what the Python engine does, not what you think it does.** When unsure, run it and look. Anything inferred instead of observed is listed in the PR as a guess. After the swap you can no longer look, so close the guess list before it.

**V29. Not acceptable, even with every check green:**

- special-casing benchmark or test keys, sizes or paths;
- golden outputs embedded in engine code;
- copying bytes the Python engine produced into a Rust path;
- skipping validation, sync or notification where the harness does not look;
- branching on a test mode;
- after the swap: any way left to select or import the Python engine, a compatibility shim, or old and new paths kept side by side.

If the cheapest way to make the lanes agree is not the way you would ship, it is the wrong fix. Stop and record it in `PORT_LOG.md`.

**V30. Fix the first wrong decision, not the place it surfaced.** A guard, retry, clamp or swallowed error is a fix only if the state it handles is legitimate. Then look for the same fault elsewhere and fix the class.

**V31. Diff hygiene before commit.** No comments that narrate the change, no dead code, no handling for failures that cannot occur, no speculative options or abstractions. PR prose is plain and short.

## 8. Performance evidence

Applies to class D and to every Tier 2 smoke run. Protocol and noise band are the port brief's §5. The two sides are two environments: the Python reference and the Rust candidate.

**V32. Write the claim first,** in the words you would ship ("store at 4 MiB, 16 in flight, on nfs42: p99 down 20%"), and the result that would change the decision.

**V33. Name the limiter,** from a profile or counters taken in a run you do not report. Why is the number not double? Without a limiter the verdict is inconclusive.

**V34. Both sides tuned and equal.** Release build, `isal` present on the Python side, same params, same device state, at least 5 runs per side, alternating, reported as median and range.

**V35. Do the arithmetic.** Throughput against the device ceiling. Time saved against the time the changed piece took: a piece that is 10% of the run cannot make it more than about 11% faster. A result past a limit measured something else.

**V36. Count errors and work.** All stores ok, hits equal the expected count, bytes written and read equal the expected totals, verification on. A fast rejection is not a fast store.

**V37. Give the micro result as a share of the end-to-end path** (set F in the port brief).

**V38. The verdict is one of:** faster, slower, no measurable difference, inconclusive. One primary number in the PR body, with unit, runs, range and limiter. The rest lives in the evidence directory.

**V39. Tuning is one change, one measurement, keep or revert.** One commit per accepted change and one decision-log row per attempt: hypothesis, change, before, after, verdict. Freeze the harness before tuning starts, after showing it separates a known slow build from a known fast one. A change that might help is not kept. A target is not relaxed in order to be met.

**V40. A PR with no performance claim says so.** It still runs the smoke A/B if it touches the engine, the shell's task path or their build flags. The bar there is "not worse". After the swap the comparison is against the previous Rust build and the frozen Python baseline (V19).

## 9. Blast radius

**V41.** For every PR above class A, state the one fact the change is safe because of, and prove it by running real code, not by argument. Then look where grep does not reach:

- pools the Python release wrote, opened by Rust; pools Rust wrote, opened by the Python release;
- `--l2-adapter` JSON already in deployments;
- LMCache at the declared floor, at the latest PyPI release and at `dev`;
- the `autumn` plugin, which shares the build, `plugin.toml` discovery and CI;
- installs on every supported platform and Python version, from a clean environment with no Rust toolchain. With no fallback, a platform without an engine wheel cannot install the plugin at all.

List what you confirmed, what you checked and cleared, and what is unproven.

## 10. Independent verdict

**V42. The author does not grade the work.** Before the PR is raised, `VERIFIER` gets a clean clone at the head SHA, both instruction files and the evidence directory, and none of your reasoning. It:

1. reruns the gate and compares its `gate.json` with yours;
2. reads the port map (V23), the test-change list (V25) and the guess list (V28);
3. tries to break the change, and reports only findings it reproduced, each with the command and its output;
4. checks each claim in the PR body against an artifact.

It returns `PASS`, `PASS+NOTES` or `FAIL` for that SHA and patch id. Green CI and an approving bot are not verdicts. If you can choose the verifier's model, choose a different one from the author's.

**V43. A verdict covers a patch, not a branch.** After any new commit or rebase, compare `git patch-id --stable` with the verdict's. Same patch, and the rebase brought in nothing under the plugin, engine, test or gate paths: the verdict stands. Otherwise it is void.

**V44. The verdict does not replace the human review.**

## 11. The swap PR

**V45.** Class S. It is raised only when every line below holds, and the evidence for each is in the bundle.

1. The ratchet list is empty and the port map has no gap.
2. Every gate in the port brief is green on every `BENCH_ROOT`, for the exact Rust engine build the swap ships: F1 to F5, C1 to C6, P1 to P3, Q1 to Q4.
3. The oracle is frozen and the reference is pinned (§5).
4. Upgrade and rollback are rehearsed on a real shared root with at least 3 `lmcache server` processes. All start on the Python release and are upgraded one at a time under load, with every object readable throughout. Then one is rolled back to the Python release and still reads everything.
5. A shadow soak of `SHADOW_HOURS` has run at the swap's parent commit. A test-only adapter gives each operation to the Python engine, whose answer is returned, and to the Rust engine on a second root, and records differences by fingerprint without payloads. Use real serving traffic if you have it and replayed traces otherwise. No difference is left unexplained.
6. One wave. The PR wires the shell to Rust and deletes `pool.py`, `peers.py` and `format.py` (after moving what the shell still needs), the coupled tests, the Python side of the fault API, the private engine argument, and every reference to them in docs, README, e2e and tools. The e2e probe reads pools through the engine's offline reader.
7. A clean install works on every supported platform and Python version with no Rust toolchain present: `pip install "lmcache-l2-plugins[manifest_fs]"`, then the e2e.
8. The PR states the release plan: the version bump, a release note that names the engine change, the last Python version as the rollback, and that the on-disk format is unchanged.
9. The user has signed off.

## 12. Raising and updating

**V46. Preconditions.** The tiers for the class are green, the ratchet has not regressed, the verdict on the current patch id is `PASS` or `PASS+NOTES`, the branch is rebased on the upstream default branch, and the drift check (§14) is done.

**V47. Opening.** With `AUTO_OPEN_DRAFT = yes`, push to the fork and open the PR as a draft. Otherwise show the user the title, the body and the evidence summary, and wait. Never mark a PR ready. Never push to upstream. The swap PR always waits for the user.

**V48. Title and body.** Title: under 70 characters, in the style of the repo's history (`fix: ...`, `test: ...`, `ci: ...`), with a scope when it helps. Body: a one-minute briefing of about 40 lines at most, in this order, dropping empty parts: Why; What changed; Scope, including what is deliberately left out; Tradeoffs, only the alternatives a reviewer would ask about; Blast radius; Verification. State the AI assistance.

**V49. The Verification part is generated from `gate.json`, not written by hand.** It holds: head SHA and patch id; tiers and results; the parity line (cases, operations, differences, `aa` noise, ratchet change); fail-before and pass-after output for each fix; the performance verdict line; the verifier and its verdict; and a list titled "Not verified" (§16 has the standing entries).

**V50. Updating a PR.** Back to draft first. Rerun Tiers 0 and 1 always, and the higher tiers the class needs. New evidence directory for the new SHA. Refresh the title and body. New verdict, unless V43 keeps the old one. An earlier human review does not cover later commits.

## 13. Memory

**V51. A correction outlasts the session.** Each one from the user, a reviewer or the verifier is fixed at the highest level that works:

1. change the structure so the mistake cannot be written;
2. a lint or gate check whose error names the fix;
3. a test;
4. a line in the rule table.

Show that each new check fails on the real past mistake.

**V52. The rule table** lives in `docs/design/manifest_fs/native-port.md`: the rule, what enforces it, where it came from. A rule that nothing enforces and that is broken twice gets enforced in the same change. Read the table at the start of every session and before raising a PR. Treat `AGENTS.md` as the maintainers' file: propose changes to the user, do not edit it.

**V53. A correction that names a class of mistake triggers a search.** Find every instance in the existing code, and fix or list them in that PR or the next.

## 14. Drift

Until the swap, the reference moves while you port.

**V54.** Before each PR, rebase, then list the upstream changes since your last sync under `lmcache_l2_plugins/manifest_fs/`, `tests/manifest_fs/`, `.github/e2e/` and the build files. Every change to the Python engine is mirrored in the Rust engine in the same series, or recorded as an exemption with a reason. Rerun the replay check after the rebase.

**V55.** Resolve LMCache `dev` to a SHA again and record it. Rerun the integration checks (port brief C4) if it crossed a release or touched `l2_adapters/`. This one stays after the swap.

**V56.** Propose, as its own class A PR, a CI check that fails when a change to the Python engine's files has no matching change in the engine crate and no exemption marker. The swap PR removes it.

## 15. Gate self-test

**V57.** Keep a small set of seeded bugs as patches against the Rust engine, each breaking one promise:

- skip the XXH3 check on load;
- store the digest in the wrong byte order;
- compute the block CRC over one byte too few;
- publish to the index before the log is synced;
- report a drop before its store;
- ignore a short write;
- take `flock` in place of the fcntl lock;
- touch a destination buffer after its completion.

The gate must go red on every one, at the cheapest tier that could see it. Run the set when the gate or the harness changes, at every phase end, and before the swap. A seeded bug the gate misses is a gate bug, fixed before the next PR. After the swap this set is the main proof that the frozen oracle still bites.

## 16. What the local gate does not prove

Say this in every PR:

- behaviour over weeks of real traffic. The shadow soak is hours;
- workloads that are not in the recorded traces;
- filesystems, kernels and CPU architectures that are not in `BENCH_ROOTS`;
- multi-host behaviour, unless `PEER_HOSTS` was used;
- anything the ratchet still lists.

## 17. Running under pstack

In Claude Code the entry command is `/pstack:poteto-mode`. Its playbooks map onto this work as follows.

| Work | Playbook | Here |
|---|---|---|
| the harness, the engine boundary, test porting, any behaviour-preserving step | refactoring | its pin is the `ref` against `cand` differential (§4) |
| closing a parity difference | bug fix | reproduce in the replay check first; the failing case lands before the fix |
| a measured slowdown | perf issue | baseline and numbers per §8 |
| sustained tuning against a target | hillclimb | decision log, keep or revert (V39) |
| before raising | opening a PR | as a draft, per §0 |
| deciding a PR is fit to land | shipping, its first step | the independent verdict (§10); merging stays with humans |

Two of its principles describe the swap: migrate the callers and delete the legacy path in one wave, and converge on the target instead of keeping compatibility code for the transition.

Two pstack defaults are overridden: it opens PRs ready, and it proceeds without asking on external actions it considers reversible. §0 decides both.

## Appendix: local mirror of CI

```bash
# Tier 0
ruff check . && isort --check-only .
actionlint
for f in $(git ls-files '*.sh'); do bash -n "$f" || exit 1; done
(cd <engine crate> && cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test)

# Tier 1: what package.yml, test.yml and build_doc.yml run. Use a scratch worktree:
# the version stamp edits pyproject.toml and must not be committed.
python -m pip install build twine packaging pytest "setuptools>=77.0.3" wheel
python -m pytest -q .github/tests
python .github/scripts/prepare_package.py --run-id 12345 --run-attempt 1
python -m build
python -m twine check --strict dist/*
python -m build_support.verify_package dist/*.whl    lmcache-l2-plugins <project.version>.dev12345001
python -m build_support.verify_package dist/*.tar.gz lmcache-l2-plugins <project.version>.dev12345001
(cd <engine crate> && maturin build --release)   # then install the wheel into a clean environment and import it
python -m pip install -r requirements/docs.txt && make -C docs html SPHINXOPTS="-W --keep-going -n"

# Tier 2: e2e against the installed wheels, run from a directory that holds only .github/e2e
REV=$(git ls-remote https://github.com/LMCache/LMCache.git refs/heads/dev | cut -f1)   # record it
# install CPU torch, LMCache at $REV (NO_GPU_EXT=1, --no-build-isolation),
# then dist/*.whl[manifest_fs,test], the engine wheel and pytest-timeout
mkdir -p "$STAGE/.github" && cp -R .github/e2e "$STAGE/.github/" && cd "$STAGE"
python -c "import lmcache_l2_plugins, pathlib; p = pathlib.Path(lmcache_l2_plugins.__file__).resolve(); assert 'site-packages' in p.parts, p"
MANIFEST_FS_ROOT=<BENCH_ROOT>/e2e bash .github/e2e/common_scripts/run.sh .github/e2e/manifest_fs
```

The repo has no pre-commit config; its `AGENTS.md` names Ruff, isort, `actionlint`, `bash -n` and `.github/tests` as the checks to run by hand. `docs/source/developer_guide/publishing.md` ("Reproduce package checks") is the reference for the packaging block.

Once the engine wheel is a dependency of the `manifest_fs` extra, `verify_package` and the e2e install step have to resolve the locally built engine wheel (uv's find-links setting does it). That touches shared build and CI code and needs maintainer sign-off.

## Where the rules come from

| Lesson | Source | Rules |
|---|---|---|
| Verification is the bottleneck, so build it first | Anthropic | §1, V2 |
| A partial rewrite that crosses languages per item is not worth its cost; rewrite fully | Anthropic | §1, V3 |
| The old implementation is the oracle; ask whether they agree | Anthropic, LiteLLM | §1, V11 |
| Passing ported tests is not parity, and ported tests get weakened | Anthropic | §1, V22 to V26 |
| Checkpoints locate a difference, fingerprints group them, early ones hide later ones | Anthropic | V13 |
| A sub-second local check before the slow real one | Anthropic | V14 |
| Every fix carries a test that fails before and passes after | Anthropic, pstack | V26 |
| A verifier rewards the cheapest match; a human judges whether it ships | Anthropic | V29, V42, V44 |
| Port exactly, then search for the other guesses | Anthropic | V28, V53 |
| Corrections become rules, lints, tests and merge checks | Anthropic, pstack | V51, V52, V56 |
| The reference keeps changing during the port | Anthropic | V54, V55 |
| Record the shape of traffic and differences, not the content | Anthropic | V15, V45 |
| Refactor first, then swap; each step gets its own differential test | LiteLLM | V2 |
| The final swap deletes the old implementation | LiteLLM | V2, V45 |
| World, case, channels, oracle; normalize; a reference-against-reference lane | LiteLLM | V11, V12 |
| Coverage-guided mutation; keep a mutant only if it earns its place | LiteLLM | V17 |
| Behaviours in plain words first; check that a case exercises its behaviour | LiteLLM | V16 |
| Prove it on the real artifact, not a proxy | pstack | V8 |
| Small units that each end in a check; an order that proves itself | pstack | V1, V4 |
| Migrate callers and delete the legacy path in one wave; no transition-only compatibility code | pstack | V3, V45 |
| Test behaviour, not implementation | pstack | V27 |
| Fix root causes; attack the premise after two failed fixes | pstack | V10, V30 |
| Explain the number; the benchmark checklist | pstack | V32 to V39 |
| Blast radius: one safety fact, proven by a run | pstack | V41 |
| Only a non-author's verdict counts, and it covers a patch | pstack | V42, V43 |
| A PR body is a one-minute briefing | pstack | V48 |
| Build the tool a reviewer can rerun | pstack | V7, V57 |

- Anthropic, "Migrating our Messages API to Rust": https://www.anthropic.com/research/migrating-api-to-rust
- LiteLLM, "Routing in Rust": https://docs.litellm.ai/blog/router-rust
- pstack (poteto), skills and playbooks: https://github.com/cursor/plugins/tree/main/pstack
