# scripts

Developer scripts. Nothing here is part of the build; Gradle never invokes these.

## `run_tests.py` — run tests and get a readable answer

```
./scripts/run_tests.py :yaml-tests:test --tests 'YamlIntegrationTests.insertEnum'
```

Everything from the first Gradle argument onwards is passed to `./gradlew` untouched, and the
script exits with Gradle's own exit code, so it is a drop-in replacement for a bare `./gradlew`
invocation. What you get on top is a digest. This one is real output, from a yaml test with a
deliberately wrong `explain:`:

```
=== run_tests: :yaml-tests:test --tests YamlIntegrationTests.insertEnum ===
RESULT: FAILED — 2 of 10 tests failed (:yaml-tests:test)   (gradle exit 1, 42s)

task                pass    skip    fail
:yaml-tests:test       8       0       2

FAILURES (2 shown of 2)

[1] YamlIntegrationTests > insertEnum(Runner) > Embedded  (1,359ms)
    Location: insert-enum.yamsql:40
    Cause:  org.opentest4j.AssertionFailedError: ‼️ plan mismatch at insert-enum.yamsql:40
      SCAN(&lt;,&gt;) | TFILTER TableB
      SCAN(&lt;,&gt;) | TFILTER TableA
      ↪ expected plan :
      SCAN(<,>) | TFILTER TableB
      ↩ actual plan:
      SCAN(<,>) | TFILTER TableA
    HINT: a query plan changed. If the new plan is correct, add
          @MaintainYamlTestConfig(YamlTestConfigFilters.CORRECT_EXPECTATIONS) to this test's
          entry in yaml-tests/src/test/java/YamlIntegrationTests.java and re-run to record it.

[2] YamlIntegrationTests > insertEnum(Runner) > JDBC In-Process  (277ms)
    ... the same, for the other connection config ...

full stack traces: .out/reports/test-failures.md
log:               .out/test-logs/run-20260929-140017.log
rerun these:       ./scripts/run_tests.py --force :yaml-tests:test --tests 'YamlIntegrationTests.insertEnum'
```

For a yaml test, `Location:` is the `.yamsql` file and line to look at, and it comes first. It is
the line that disagreed (the `explain:` or `result:`), not the `query:` above it. A failure in an
included file reads `child.yamsql:26 (included from parent.yamsql:29)`. There is no `Origin:` for
yaml tests: the only Java frames are the framework reporting the failure. (The `&lt;`/`&gt;` in the
word-diff lines come from the yaml framework's diff renderer; the expected and actual plans below
them are exact.)

The `RESULT:` line distinguishes the cases that a raw Gradle log makes you work out for yourself:

| RESULT | Means |
|---|---|
| `PASS` | Tests ran and passed. |
| `FAILED` | Tests ran and some failed; each one is listed below with its cause. |
| `NO TESTS RAN` | The test task was up to date, so Gradle skipped it. Re-run with `--force`. |
| `NO TESTS MATCHED FILTER` | Your `--tests` pattern matched nothing. Gradle filters on `class.method`, not on JUnit display names. For a yaml test that is the method in `YamlIntegrationTests.java` that runs the file (`insert-enum.yamsql` → `insertEnum`), not the file name. |
| `BUILD FAILED before any test ran` | A compile or configuration error; the first `javac` error is quoted. |
| `TEST WORKER CRASHED` / `OUT OF MEMORY` | The JVM running the tests died. Not a test bug. |
| `FDB UNREACHABLE` | Every failure was an FDB connection error. Check your cluster and `fdb-environment.yaml`. |
| `GRADLE LOCK CONTENTION` / `GRADLE DAEMON FAILURE` | Gradle itself could not run. |

### Flags

Wrapper flags are only recognised *before* the first Gradle argument.

| Flag | Effect |
|---|---|
| `--force`, `--rerun` | Attach Gradle's `--rerun` to each test task. Use this whenever re-running the same tests after editing only a resource, or Gradle will report the task up to date and run nothing. |
| `--log PATH` | Where to write the full output. Default `.out/test-logs/run-<timestamp>.log`, pruned to the newest 10. |
| `--verbose` | Stream all Gradle output. By default only task lines and failures are echoed; the full text always goes to the log. |
| `--report-only [LOG]` | Re-digest an existing log (yours, or one downloaded from CI) without running anything. Defaults to the newest log. |
| `--ci-env` | Run with CI's `GRADLE_OPTS` and flags, to reproduce a failure that only happens there. |
| `--max-failures N` | Show at most N failures (default 10). |

### Worked examples

```bash
# A single JUnit test class
./scripts/run_tests.py :fdb-record-layer-core:test --tests '*OnlineIndexerSimpleTest'

# A single yaml test, forcing a re-run after editing the .yamsql file
./scripts/run_tests.py --force :yaml-tests:test --tests 'YamlIntegrationTests.insertEnum'

# Reproduce a CI shard locally
./scripts/run_tests.py --ci-env :fdb-record-layer-core:jar :fdb-record-layer-core:test \
    :fdb-record-layer-core:destructiveTest

# Look again at the last run without re-running it
./scripts/run_tests.py --report-only
```

### Caveats

* **Do not run a bare `./gradlew test` concurrently with this script.** The build appends its
  reports to three repo-global files (`.out/reports/test-summary.md`, `test-failures.md` and
  `test-results.jsonl`), which the script truncates before each run so the digest only ever
  reflects the current one. Concurrent runs of the script itself are refused (exit 75) for the
  same reason.
* Tests that need FDB need a running cluster and an `fdb-environment.yaml` in the repo root. The
  script warns about an obviously broken setup before Gradle starts, but it cannot fix it.
* Requires Python 3 and nothing else. `requirements.txt` in this directory is for other tooling;
  do not make this script depend on it, or it will stop working in exactly the situations where you
  need it.

### Where the reports come from

The script does no stack-trace or markdown parsing. The build's test listener
(`gradle/testing.gradle`) hands each failure to `buildSrc`, which writes all three reports:

| File | For | Written by |
|---|---|---|
| `test-failures.md` | people, and the CI job summary | `TestReportWriter.toMarkdown` |
| `test-summary.md` | people, and the CI job summary | `TestReportWriter.recordTask` |
| `test-results.jsonl` | tools — this script reads only this | `TestReportWriter`, one JSON object per line |

If a failure is hard to read, improve the renderer in
`buildSrc/src/main/java/com/apple/foundationdb/gradle/testreport/`, not this script: the same
change then improves the CI summary for humans. That code has its own tests, which Gradle does not
run as part of a normal build (CI does), so `python3 scripts/test_run_tests.py` and
`./gradlew -p buildSrc test`
together cover the whole pipeline.

### `test_run_tests.py`

Unit tests for the log parsing and classification above:

```
python3 scripts/test_run_tests.py
```

Worth running after changing this script or the JSON record shapes in `buildSrc` — the fixtures
are copies of the records that build writes, so they fail if the two drift apart.
