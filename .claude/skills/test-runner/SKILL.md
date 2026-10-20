---
name: test-runner
description: Run tests in the fdb-record-layer codebase, interpret results, and diagnose failures.
  Some example usages:
  "Run EmbeddedRelationalStatementTest"
  "Run the yaml integration tests"
  "Why is this test failing?"
  "Run the tests for the class I just modified"
---

Always apply the `using-gradle` skill for Gradle task syntax and build commands.

## How to run tests

Use `./scripts/run_tests.py`, never a bare `./gradlew` test invocation. It takes the same
arguments, exits with the same code, and prints a digest that names what failed and why.

```
./scripts/run_tests.py :fdb-relational-core:test --tests 'com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalStatementTest'
./scripts/run_tests.py :yaml-tests:quickTest --tests 'YamlIntegrationTests.myTestName'
./scripts/run_tests.py --force :yaml-tests:quickTest       # --force after editing only a resource
```

Everything from the first Gradle argument onwards is passed through untouched, so any task from the
`using-gradle` skill works. `./scripts/README.md` documents the remaining flags (`--report-only`,
`--ci-env`, `--verbose`, `--max-failures`).

Do **not**:

- hand-roll `> /tmp/x.log 2>&1` plus `grep`/`sed` pipelines to extract the result — that is exactly
  what this script exists to replace, and `echo $?` after a redirect reports the redirect's status
  rather than Gradle's;
- read `.out/reports/test-summary.md` or `.out/reports/test-failures.md` without having just run
  the script. The build only ever appends to them and never truncates them, so they accumulate
  months of unrelated runs. The script truncates them before each run, which is what makes them
  trustworthy afterwards.

## Reading the result

The digest opens with a single `RESULT:` line. Act on it before reading anything else — most of
these are not test bugs at all:

| RESULT | What to do |
|---|---|
| `PASS` | Done. |
| `FAILED` | Real test failures; each is listed with its cause and origin frame. See below. |
| `NO TESTS RAN` | The task was up to date, so nothing ran. Re-run with `--force`. Never report this as a pass. |
| `NO TESTS MATCHED FILTER` | The `--tests` pattern matched nothing. Gradle filters on `class.method`, not on JUnit display names. For a yaml test the method is the one in `YamlIntegrationTests.java` that runs its file (`insert-enum.yamsql` → `insertEnum`) — grep for the file name to find it. |
| `BUILD FAILED before any test ran` | A compile or configuration error; the first `javac` error is quoted. Fix that first. |
| `TEST WORKER CRASHED` / `OUT OF MEMORY` | The test JVM died. Not a test assertion; look at the named crash dump or reduce parallelism. |
| `FDB UNREACHABLE` | Every failure was a connection error. Check the cluster is running and that `fdb-environment.yaml` points at it. Ask the user rather than guessing. |
| `GRADLE LOCK CONTENTION` / `GRADLE DAEMON FAILURE` | Gradle itself could not run. Retry, or `./gradlew --stop`. |

For `FAILED`, each entry gives you `Cause:` (the exception and message), the assertion message, and
one of:

- `Location:` for a yaml test — the `.yamsql` file and line that disagreed (the `explain:` or
  `result:` line, not the `query:` above it). Go there first. There is no `Origin:` for yaml tests,
  because the only Java frames are the framework reporting the failure.
- `Origin:` for anything else — the frame in this repo most likely to be the throw site.

Full stack traces are in `.out/reports/test-failures.md`, one `###` heading per failure — read the
block for the test you care about rather than the whole file.

## Diagnosing specific failures

- `plan mismatch` or `Planner metrics have changed` in a yaml test → the query plan or planner
  metrics changed. If the new plan is correct, add
  `@MaintainYamlTestConfig(YamlTestConfigFilters.CORRECT_EXPECTATIONS)` to that test's entry in
  `yaml-tests/src/test/java/YamlIntegrationTests.java` and re-run; the framework records the new
  expectation. If it is *not* obviously correct, investigate the plan change instead.
- `result mismatch` in a yaml test → data or query logic changed; inspect the `.yamsql` file at the
  `Location:` line.
- `BlockingInAsyncContextException` → something called `join()`/`get()` inside an async context.
  Chain the future instead of blocking.
- Timeout → possible deadlock; look for a blocking call inside a completion lambda.
- A test that fails only sometimes → re-run with `--force`, and for yaml tests pin the seed
  (`-Ptests.yaml.seed=...`) as described in the `using-gradle` skill.

## Changing the failure report

The digest contains no stack-trace or markdown parsing. The test listener in
`gradle/testing.gradle` hands each failure to `buildSrc`, which writes `test-failures.md` and
`test-summary.md` for people and `test-results.jsonl` for tools; `scripts/run_tests.py` reads only
the JSONL.

If a failure is hard to read, improve the renderer in
`buildSrc/src/main/java/com/apple/foundationdb/gradle/testreport/` rather than adding heuristics
to the script — the same change then improves the GitHub Actions summary for humans. That code is
unit tested in `buildSrc/src/test/java/...`; run them with `./gradlew -p buildSrc test` (Gradle does
not run buildSrc's tests as part of a normal build; CI does). After touching the Python side, run
`python3 scripts/test_run_tests.py`.
