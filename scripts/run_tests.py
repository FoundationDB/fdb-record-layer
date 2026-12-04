#!/usr/bin/env python3
"""Run Gradle tests and print a short, scannable digest of the result.

The point of this script is that `./gradlew :some:test --tests Foo` alone does not tell you what
you want to know: it buries the verdict in thousands of lines, and answering "what actually broke"
means opening a multi-megabyte log. This wraps the same invocation and prints:

  * a single RESULT line that distinguishes a test failure from a compile error, a filter that
    matched nothing, an up-to-date task that ran nothing, a dead worker, or an unreachable FDB
  * per-task pass/skip/fail counts
  * for each failure, the cause and the origin frame

Gradle's own exit code is always passed through, so this is a drop-in replacement in scripts.

Usage:
    scripts/run_tests.py [wrapper flags] <gradle args...>
    scripts/run_tests.py --report-only [log]

Everything from the first non-wrapper-flag argument onwards goes to `./gradlew` untouched.
Requires only Python 3 and the repo's Gradle wrapper.
"""

import json
import os
import re
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

REPORTS_DIR = REPO_ROOT / ".out" / "reports"
SUMMARY_MD = REPORTS_DIR / "test-summary.md"
FAILURES_MD = REPORTS_DIR / "test-failures.md"
# The machine-readable companion to the two markdown reports, written by build-logic. This is what
# the digest reads; the markdown is for people and for the CI job summary.
RESULTS_JSONL = REPORTS_DIR / "test-results.jsonl"
LOG_DIR = REPO_ROOT / ".out" / "test-logs"
LOCK_FILE = REPO_ROOT / ".out" / ".run-tests.lock"

LOGS_TO_KEEP = 10

# Task names that run tests. Used both to decide whether `--rerun` can be attached to an argument
# and to tell a test failure apart from a failure that happened before any test ran.
# Keep in sync with the task definitions in gradle/testing.gradle (and CONTRIBUTING.md);
# TestTaskNames in test_run_tests.py fails if a registered test task is missing from this list.
TEST_TASK_NAMES = frozenset([
    "test",
    "quickTest",
    "destructiveTest",
    "performanceTest",
    "indexScenarioTest",
    "rpcTest",
    "mixedModeTest",
    "singleVersionTest",
    "scalarFallbackTest",
    "allTest",
])

# The CI environment, reproduced for --ci-env. Source: actions/run-gradle/action.yml.
CI_GRADLE_OPTS = (
    "-XX:+HeapDumpOnOutOfMemoryError -XX:+TieredCompilation -Xmx4096m -Dfile.encoding=UTF-8 "
    "-Duser.country -Duser.language=en -Duser.variant "
    "--add-opens=java.base/java.lang=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
    "--add-opens=java.base/java.util=ALL-UNNAMED "
    "--add-opens=java.prefs/java.util.prefs=ALL-UNNAMED"
)
CI_GRADLE_ARGS = [
    "--no-daemon",
    "--warning-mode", "all",
    "-PcoreNotStrict",
    "-Ptests.ci=true",
    "-PreleaseBuild=false",
    "-PpublishBuild=false",
]

# Lines worth echoing live so that progress is visible and a hang is obvious. Everything goes to
# the log regardless.
STREAM_FILTER = re.compile(
    r"^> Task |FAILED|FAILURE|^BUILD |^\* What went wrong|error: |^Execution failed for task")

MAX_FAILURES_DEFAULT = 10
# The whole point is a digest; the rest is one click away in test-failures.md.
MESSAGE_LINES_PER_FAILURE = 6
MESSAGE_LINE_WIDTH = 160

USAGE = """Run Gradle tests and digest the result.

    scripts/run_tests.py [flags] <gradle args...>
    scripts/run_tests.py --report-only [log]

Flags (recognised only before the first Gradle argument):
    --force, --rerun      Attach Gradle's --rerun to each test task, defeating UP-TO-DATE.
    --log PATH            Write the full Gradle output here (default: .out/test-logs/run-*.log).
    --verbose             Stream all Gradle output instead of just the interesting lines.
    --report-only [LOG]   Re-digest an existing log without running Gradle (default: newest log).
    --ci-env              Use CI's GRADLE_OPTS and flags, to reproduce a CI-only failure.
    --max-failures N      Show at most N failures (default: %d).
    -h, --help            This message.

Examples:
    scripts/run_tests.py :yaml-tests:test --tests 'YamlIntegrationTests.insertEnum'
    scripts/run_tests.py --force :fdb-record-layer-core:test --tests '*OnlineIndexerSimpleTest'
    scripts/run_tests.py --ci-env :fdb-record-layer-core:test :fdb-record-layer-core:destructiveTest
""" % MAX_FAILURES_DEFAULT


# --------------------------------------------------------------------------------------------- #
# Argument handling
# --------------------------------------------------------------------------------------------- #

class Options:
    def __init__(self):
        self.force = False
        self.verbose = False
        self.log_path = None
        self.report_only = False
        self.ci_env = False
        self.max_failures = MAX_FAILURES_DEFAULT
        # Set when the markdown reports demonstrably belong to a different run than the log.
        self.ignore_reports = False
        self.gradle_args = []


def parse_args(argv):
    """Splits our own flags off the front and leaves the rest for Gradle.

    Deliberately hand-rolled rather than argparse: Gradle's own `--tests`, `-P` and `-D` flags must
    reach it verbatim, and argparse would either claim them or require escaping at every call site.
    """
    options = Options()
    index = 0
    while index < len(argv):
        arg = argv[index]
        if arg in ("-h", "--help"):
            print(USAGE, end="")
            sys.exit(0)
        elif arg in ("--force", "--rerun"):
            options.force = True
        elif arg == "--verbose":
            options.verbose = True
        elif arg == "--ci-env":
            options.ci_env = True
        elif arg == "--log":
            index += 1
            if index >= len(argv):
                fail("--log needs a path")
            # Resolved against the caller's directory, which is not necessarily the repo root.
            options.log_path = Path(argv[index]).resolve()
        elif arg == "--max-failures":
            index += 1
            if index >= len(argv) or not argv[index].isdigit() or int(argv[index]) < 1:
                fail("--max-failures needs a number of at least 1")
            options.max_failures = int(argv[index])
        elif arg == "--report-only":
            options.report_only = True
            # An optional positional log path, but not if it's the next flag.
            if index + 1 < len(argv) and not argv[index + 1].startswith("-"):
                index += 1
                options.log_path = Path(argv[index]).resolve()
        elif arg == "--":
            options.gradle_args = argv[index + 1:]
            return options
        else:
            options.gradle_args = argv[index:]
            return options
        index += 1
    return options


def is_test_task(arg):
    """Whether a Gradle argument names a task that runs tests, e.g. `:yaml-tests:quickTest`."""
    if arg.startswith("-"):
        return False
    return arg.rsplit(":", 1)[-1] in TEST_TASK_NAMES


# Gradle flags whose value is a separate argument. That value can easily look like a task name
# (`-x test`, `--tests test`), and treating it as one puts `--rerun` in a position Gradle rejects.
FLAGS_TAKING_A_VALUE = frozenset([
    "-x", "--exclude-task", "--tests", "-P", "-D", "--include-build", "--init-script",
    "--project-dir", "-p", "--settings-file", "-c", "--build-file", "-b", "--max-workers",
    "--priority", "--console", "--warning-mode", "--project-cache-dir", "-g", "--gradle-user-home",
])


def with_rerun(gradle_args):
    """Inserts Gradle's `--rerun` after each test task.

    `--rerun` is a task option, so it must directly follow the task it applies to; anywhere else
    Gradle rejects the whole command line.
    """
    expanded = []
    previous = None
    for arg in gradle_args:
        expanded.append(arg)
        consumed_by_previous_flag = previous in FLAGS_TAKING_A_VALUE
        # `--rerun` already present means the caller asked for it themselves; don't double it up.
        if is_test_task(arg) and not consumed_by_previous_flag and "--rerun" not in gradle_args:
            expanded.append("--rerun")
        previous = arg
    return expanded


def fail(message):
    print("run_tests: %s" % message, file=sys.stderr)
    sys.exit(2)


# --------------------------------------------------------------------------------------------- #
# Preflight
# --------------------------------------------------------------------------------------------- #

def warn(message):
    print("run_tests: warning: %s" % message, file=sys.stderr)


def check_java_version():
    try:
        result = subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        warn("could not run `java -version`; is a JDK on your PATH?")
        return
    match = re.search(r'version "(\d+)(?:\.(\d+))?', result.stderr + result.stdout)
    if match:
        # A JDK 8 reports `1.8.0_x`, where the major version is the second component.
        major = match.group(2) if match.group(1) == "1" else match.group(1)
        if major != "21":
            warn("java is version %s, but this build requires JDK 21 "
                 "(try: export JAVA_HOME=$(/usr/libexec/java_home -v 21))" % major)


def check_fdb_reachable():
    """Warns about the FDB setup before Gradle starts.

    An unreachable cluster otherwise surfaces minutes later as a wall of identical stack traces,
    which is a slow and confusing way to learn that FDB simply isn't running.
    """
    environment_file = REPO_ROOT / "fdb-environment.yaml"
    if not environment_file.exists():
        warn("fdb-environment.yaml is missing from the repo root; tests that need FDB will fall "
             "back to the default cluster file and may fail")
        return

    text = environment_file.read_text(encoding="utf-8", errors="replace")
    # Deliberately loose: anything that does not look like a cluster file is skipped rather than
    # guessed at, since a missed warning is harmless and a wrong one is not.
    cluster_files = re.findall(r"^\s*-\s*(\S+\.cluster)\s*$", text, re.MULTILINE)
    existing = [path for path in cluster_files if Path(path).expanduser().exists()]
    for path in cluster_files:
        if path not in existing:
            warn("cluster file %s (from fdb-environment.yaml) does not exist" % path)
    if not existing:
        return

    # A cluster file is `<description>:<id>@host:port[:tls],host:port,...`. Any one coordinator
    # answering means the cluster is up, so every one has to be tried before warning.
    contents = Path(existing[0]).expanduser().read_text(encoding="utf-8", errors="replace")
    coordinators = re.findall(r"[@,]([^,\s]+:\d+)(?::tls)?", contents)
    if not coordinators:
        return
    for coordinator in coordinators:
        host, _, port = coordinator.rpartition(":")
        if not host or not port.isdigit():
            continue
        try:
            with socket.create_connection((host, int(port)), timeout=2):
                return
        except OSError:
            continue
    warn("no FDB coordinator in %s is accepting connections; is your cluster running?"
         % existing[0])


def preflight(gradle_args):
    check_java_version()
    if any(is_test_task(arg) for arg in gradle_args):
        check_fdb_reachable()


# --------------------------------------------------------------------------------------------- #
# Running Gradle
# --------------------------------------------------------------------------------------------- #

def new_log_path():
    return LOG_DIR / ("run-%s.log" % time.strftime("%Y%m%d-%H%M%S"))


def prune_logs():
    logs = sorted(LOG_DIR.glob("run-*.log"), key=lambda path: path.stat().st_mtime, reverse=True)
    for stale in logs[LOGS_TO_KEEP:]:
        stale.unlink(missing_ok=True)


def newest_log():
    logs = sorted(LOG_DIR.glob("run-*.log"), key=lambda path: path.stat().st_mtime, reverse=True)
    return logs[0] if logs else None


def run_gradle(options, log_path):
    """Runs Gradle, tees its output to `log_path`, and returns its exit code."""
    command = ["./gradlew", "--console=plain"]
    if options.ci_env:
        command += CI_GRADLE_ARGS
    command += with_rerun(options.gradle_args) if options.force else options.gradle_args

    environment = dict(os.environ)
    if options.ci_env:
        environment["GRADLE_OPTS"] = CI_GRADLE_OPTS

    print("run_tests: %s" % " ".join(command), file=sys.stderr)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    echoing = True
    with open(log_path, "w", encoding="utf-8", errors="replace") as log:
        with subprocess.Popen(
            command,
            cwd=REPO_ROOT,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        ) as process:
            for line in process.stdout:
                log.write(line)
                if echoing and (options.verbose or STREAM_FILTER.search(line)):
                    try:
                        sys.stdout.write(line)
                        sys.stdout.flush()
                    except BrokenPipeError:
                        # Piped into something that stopped reading, e.g. `| head`. Keep draining
                        # Gradle so it finishes and we can still report its exit code.
                        echoing = False
            return process.wait()


# --------------------------------------------------------------------------------------------- #
# Reading the log
# --------------------------------------------------------------------------------------------- #

TASK_LINE = re.compile(r"^> Task (\S+)(?: (UP-TO-DATE|NO-SOURCE|FROM-CACHE|SKIPPED|FAILED))?\s*$")
STARTED_LINE = re.compile(r"^\S+ (?P<name>.+) STARTED$")
FINISHED_LINE = re.compile(r"^\S+ (?P<name>.+) (?:SUCCESS|FAILURE|SKIPPED) \([\d,]+ms\)$")
BUILD_RESULT_LINE = re.compile(r"^BUILD (SUCCESSFUL|FAILED) in (.+)$")
JAVAC_ERROR_LINE = re.compile(r"^(/.*\.java):(\d+): error: (.*)$")


class LogFacts:
    """Everything the digest needs from the Gradle output, gathered in a single streaming pass.

    Test logs routinely exceed 50 MB, so nothing here re-reads the file.
    """

    def __init__(self):
        self.tasks = {}                # task path -> outcome ("" when it executed normally)
        self.failed_task_lines = []    # tasks reported FAILED, in order
        self.build_result = None       # "SUCCESSFUL" / "FAILED"
        self.build_duration = None
        self.javac_errors = []
        self.no_tests_found_for = None
        self.what_went_wrong = []
        self.executor_crash = None
        self.oom = None
        self.lock_contention = None
        self.daemon_failure = None
        self.had_failing_tests = False
        self.fdb_errors = 0
        self.in_progress = []          # tests that started but never finished
        self._started = []
        self._collecting_what_went_wrong = False

    def observe(self, line):
        line = line.rstrip("\n")

        match = TASK_LINE.match(line)
        if match:
            self.tasks[match.group(1)] = match.group(2) or ""
            if match.group(2) == "FAILED":
                self.failed_task_lines.append(match.group(1))
            return

        match = BUILD_RESULT_LINE.match(line)
        if match:
            self.build_result = match.group(1)
            self.build_duration = match.group(2)
            return

        match = STARTED_LINE.match(line)
        if match:
            self._started.append(match.group("name"))
            return

        match = FINISHED_LINE.match(line)
        if match:
            name = match.group("name")
            if name in self._started:
                self._started.remove(name)
            return

        if self._collecting_what_went_wrong:
            if line.startswith("* Try:") or line.startswith("* Exception is:"):
                self._collecting_what_went_wrong = False
            elif line.strip():
                self.what_went_wrong.append(line)
        elif line.startswith("* What went wrong:"):
            self._collecting_what_went_wrong = True

        match = JAVAC_ERROR_LINE.match(line)
        if match:
            self.javac_errors.append((match.group(1), match.group(2), match.group(3)))
            return

        match = re.search(r"No tests found for given includes: \[([^\]]*)\]", line)
        if match:
            self.no_tests_found_for = match.group(1)
        match = re.search(
            r"Process 'Gradle Test Executor (\d+)' finished with non-zero exit value (\d+)", line)
        if match:
            self.executor_crash = (match.group(1), match.group(2))
        match = re.search(r"java\.lang\.OutOfMemoryError:?\s*(.*)", line)
        if match and self.oom is None:
            self.oom = match.group(1).strip() or "OutOfMemoryError"
        if "Timeout waiting to lock" in line:
            self.lock_contention = line.strip()
        if ("Gradle build daemon disappeared" in line
                or "Unable to start the daemon process" in line
                or "Could not connect to the Gradle daemon" in line):
            self.daemon_failure = line.strip()
        if "There were failing tests" in line:
            self.had_failing_tests = True
        if ("no fdb_c in java.library.path" in line
                or "Could not read fdb-environment.yaml" in line
                or re.search(r"FDBException.*cluster file", line)
                or "UnsatisfiedLinkError" in line):
            self.fdb_errors += 1

    def finish(self):
        self.in_progress = list(self._started)

    def test_tasks_executed(self):
        """Test tasks that actually ran, as opposed to being skipped as up to date."""
        return [task for task, outcome in self.tasks.items()
                if is_test_task(task) and outcome in ("", "FAILED")]

    def test_tasks_skipped(self):
        return {task: outcome for task, outcome in self.tasks.items()
                if is_test_task(task) and outcome in ("UP-TO-DATE", "NO-SOURCE", "FROM-CACHE")}

    def non_test_failed_tasks(self):
        return [task for task in self.failed_task_lines if not is_test_task(task)]


def read_log(path):
    with open(path, encoding="utf-8", errors="replace") as log:
        return facts_from_lines(log)


def facts_from_lines(lines):
    facts = LogFacts()
    for line in lines:
        facts.observe(line)
    facts.finish()
    return facts


# --------------------------------------------------------------------------------------------- #
# Reading the machine-readable report
# --------------------------------------------------------------------------------------------- #
#
# The build writes .out/reports/test-results.jsonl alongside the markdown, one JSON object per line,
# specifically so that nothing here has to parse a report meant for humans. The record shapes are
# defined and tested in build-logic/src/*/java/com/apple/foundationdb/gradle/testreport/TestReportWriter*.

class Failure:
    """One failed test, as recorded by the build."""

    def __init__(self, record=None):
        record = record or {}
        self.name = record.get("test")
        self.task = record.get("task")
        self.cause = record.get("cause")
        self.caused_by = record.get("causedBy")
        self.origin = record.get("origin")
        # For yaml tests, the .yamsql file and line that failed; null for everything else.
        self.location = record.get("location")
        self.duration_millis = record.get("durationMillis")
        self.message = record.get("message") or []
        self.count = 1

    def key(self):
        return (self.name, self.cause)


def read_records():
    """Every record from the results file, skipping anything unparseable.

    A truncated final line is normal if a build was killed mid-write, and is not worth failing over.
    """
    if not RESULTS_JSONL.exists():
        return []
    records = []
    with open(RESULTS_JSONL, encoding="utf-8", errors="replace") as results:
        for line in results:
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except ValueError:
                continue
    return records


def counts_from(records, known_tasks):
    """Per-task (passed, skipped, failed) totals, restricted to tasks this run executed.

    The file is append-only and shared by every Gradle invocation in the repo, so a record is only
    trustworthy if the task it names also appeared in our own log.
    """
    rows = {}
    order = []
    for record in records:
        task = record.get("task")
        if record.get("kind") != "task" or task not in known_tasks:
            continue
        if task not in rows:
            rows[task] = [0, 0, 0]
            order.append(task)
        rows[task][0] += record.get("passed", 0)
        rows[task][1] += record.get("skipped", 0)
        rows[task][2] += record.get("failed", 0)
    return [(task, rows[task][0], rows[task][1], rows[task][2]) for task in order]


def failures_from(records):
    """Failures in the order they were recorded, with identical repeats collapsed.

    The same test failing identically in two tasks, or across a retry, is one thing to look at.
    """
    deduped = []
    seen = {}
    for record in records:
        if record.get("kind") != "failure":
            continue
        failure = Failure(record)
        if failure.key() in seen:
            seen[failure.key()].count += 1
        else:
            seen[failure.key()] = failure
            deduped.append(failure)
    return deduped



# --------------------------------------------------------------------------------------------- #
# Classification
# --------------------------------------------------------------------------------------------- #

# Substrings of a failure mapped to the action they imply. Kept short on purpose: a hint earns its
# place only if it names the file to edit or the thing to check. The needles are the framework's
# own wording (see CheckExplainConfig in yaml-tests), so check them there before changing one.
HINTS = [
    ("plan mismatch",
     "a query plan changed. If the new plan is correct, add "
     "@MaintainYamlTestConfig(YamlTestConfigFilters.CORRECT_EXPECTATIONS) to this test's entry in "
     "yaml-tests/src/test/java/YamlIntegrationTests.java and re-run to record it."),
    ("Planner metrics have changed",
     "planner metrics changed. Re-run with CORRECT_EXPECTATIONS to record them, or work out why "
     "the plan got more expensive."),
    ("No planner metrics",
     "there are no recorded planner metrics for this query. Re-run with CORRECT_EXPECTATIONS to "
     "record them."),
    ("BlockingInAsyncContext",
     "something called join() or get() inside an async context. Find the blocking call at the "
     "origin frame and chain the future instead."),
    ("TimeoutException",
     "possible deadlock. Look for a blocking call inside a completion lambda."),
]


def hint_for(failure):
    """The first hint whose needle appears anywhere in the failure's summary.

    The cause chain is searched as well as the headline: for yaml tests the telling message, such
    as the plan mismatch, is on the `Caused by:` rather than on the wrapper that failed the test.
    """
    texts = [failure.cause or "", failure.caused_by or ""] + list(failure.message)
    for needle, hint in HINTS:
        if any(needle in text for text in texts):
            return hint
    return None


# A line that is nothing but a horizontal rule, such as the `⏤⏤⏤` separators yaml-tests puts
# between sections of a message. Decoration only, so not worth one of the few lines a digest shows.
RULE_LINE = re.compile(r"^\s*[─-╿⏤\-=_~]{3,}\s*$")


def visible_message(message):
    """The message lines worth printing in the digest: rules dropped, then the first few kept."""
    return [line for line in message if not RULE_LINE.match(line)][:MESSAGE_LINES_PER_FAILURE]


def format_failure(index, failure):
    """The digest's lines for one failure, numbered `index`."""
    repeats = "  (x%d)" % failure.count if failure.count > 1 else ""
    duration = ""
    if failure.duration_millis is not None:
        duration = "  ({:,}ms)".format(failure.duration_millis)
    lines = ["[%d] %s%s%s" % (index, failure.name, duration, repeats)]
    # For a yaml test the file and line is the single most useful fact, so it comes first.
    if failure.location:
        lines.append("    Location: %s" % failure.location)
    if failure.cause:
        lines.append("    Cause:  %s" % cap(failure.cause))
    if failure.caused_by:
        lines.append("    Caused by: %s" % cap(failure.caused_by))
    if failure.origin:
        lines.append("    Origin: %s" % failure.origin)
    for line in visible_message(failure.message):
        lines.append("      %s" % cap(line))
    hint = hint_for(failure)
    if hint:
        lines.extend(textwrap.wrap(hint, width=96, initial_indent="    HINT: ",
                                   subsequent_indent="          "))
    return lines


def newest_crash_dump():
    """The most recent JVM crash dump, if one is lying about.

    A crashing test worker drops `hs_err_pid<n>.log` in its working directory, which is the repo
    root or a module directory. Those two levels are searched deliberately: a recursive walk of the
    whole tree costs the best part of a second, every run, to answer a question that almost always
    has no answer.
    """
    candidates = list(REPO_ROOT.glob("hs_err_pid*.log")) + list(REPO_ROOT.glob("*/hs_err_pid*.log"))
    if not candidates:
        return None
    return max(candidates, key=lambda path: path.stat().st_mtime)


# Causes that mean "FDB is not usable here", as opposed to "this test is broken".
FDB_SETUP_FAILURE = re.compile(
    r"UnsatisfiedLinkError|no fdb_c in java\.library\.path|fdb-environment\.yaml|cluster file")


def is_fdb_failure(failure):
    return bool(FDB_SETUP_FAILURE.search("%s %s" % (failure.cause or "", failure.caused_by or "")))


def classify(facts, exit_code, counts, failures):
    """The one-line verdict. Order matters: infrastructure problems masquerade as test failures."""
    if facts.lock_contention:
        return ("GRADLE LOCK CONTENTION",
                "%s — wait for the other build, or run ./gradlew --stop" % facts.lock_contention)
    if facts.daemon_failure:
        return ("GRADLE DAEMON FAILURE",
                "%s — retry, or use --ci-env which runs with --no-daemon" % facts.daemon_failure)

    failed_non_test = facts.non_test_failed_tasks()
    if failed_non_test and not facts.test_tasks_executed():
        detail = failed_non_test[0]
        if facts.javac_errors:
            path, line, message = facts.javac_errors[0]
            detail += " (%d javac error%s; first: %s:%s %s)" % (
                len(facts.javac_errors), "" if len(facts.javac_errors) == 1 else "s",
                Path(path).name, line, message)
        return "BUILD FAILED before any test ran", detail

    if facts.no_tests_found_for:
        return ("NO TESTS MATCHED FILTER",
                "includes [%s] matched nothing. Gradle filters on class.method, not on JUnit "
                "display names. A yaml test's method is the one in YamlIntegrationTests.java that "
                "runs its file (insert-enum.yamsql -> insertEnum), not the file name."
                % facts.no_tests_found_for)

    if facts.executor_crash:
        executor, code = facts.executor_crash
        detail = "Gradle Test Executor %s exited %s" % (executor, code)
        crash_file = newest_crash_dump()
        if crash_file:
            detail += "; see %s" % relative(crash_file)
        return "TEST WORKER CRASHED", detail
    if facts.oom:
        return ("OUT OF MEMORY",
                "%s in a test worker (Test.maxHeapSize is 4g); reduce parallelism or raise the heap"
                % facts.oom)

    total_failed = sum(row[3] for row in counts)
    # Only when *every* failure is an FDB connection problem is this a setup issue rather than N
    # test bugs. Judged per failure, from the causes the build recorded: counting matching log lines
    # instead would over-trigger, because one such failure prints many matching lines.
    if failures and all(is_fdb_failure(failure) for failure in failures):
        return ("FDB UNREACHABLE",
                "all %d failures are FDB connection errors. Is your cluster running, and does "
                "fdb-environment.yaml point at it?" % len(failures))
    if not failures and not total_failed and facts.fdb_errors:
        return ("FDB UNREACHABLE",
                "the build hit FDB connection errors before any test reported a result. Is your "
                "cluster running, and does fdb-environment.yaml point at it?")

    if total_failed or failures or facts.had_failing_tests:
        total_run = sum(row[1] + row[2] + row[3] for row in counts)
        where = (", ".join(row[0] for row in counts if row[3])
                 or ", ".join(facts.test_tasks_executed()) or "no task")
        return ("FAILED",
                "%d of %d tests failed (%s)" % (total_failed or len(failures), total_run, where))

    if exit_code == 0 and sum(row[1] + row[2] for row in counts) == 0:
        skipped = facts.test_tasks_skipped()
        if skipped:
            return ("NO TESTS RAN",
                    "%s — Gradle considered it up to date. Re-run with --force."
                    % ", ".join("%s was %s" % item for item in skipped.items()))
        return "NO TESTS RAN", "no test task produced any result"

    if exit_code == 0:
        passed = sum(row[1] for row in counts)
        skipped = sum(row[2] for row in counts)
        return "PASS", "%d passed, %d skipped, 0 failed" % (passed, skipped)

    return "UNKNOWN FAILURE", "gradle exited %d" % exit_code


# --------------------------------------------------------------------------------------------- #
# The digest
# --------------------------------------------------------------------------------------------- #

def colour(text, code, enabled):
    return "\033[%sm%s\033[0m" % (code, text) if enabled else text


def cap(line):
    """Bounds a line that is about to be printed. The full text is always in test-failures.md."""
    return line if len(line) <= MESSAGE_LINE_WIDTH else line[:MESSAGE_LINE_WIDTH] + " ..."


def rerun_filter(name):
    """Turns a JUnit display name back into something usable with `--tests`."""
    segments = name.split(" > ")
    test_class = segments[0].split("$")[0]
    if len(segments) < 2:
        return test_class
    method = segments[1].split("(")[0].strip()
    return "%s.%s" % (test_class, method) if method else test_class


def print_digest(options, facts, exit_code, log_path, elapsed):
    use_colour = (sys.stdout.isatty()
                  and not os.environ.get("NO_COLOR")
                  and os.environ.get("TERM") != "dumb")

    records = [] if options.ignore_reports else read_records()
    counts = counts_from(records, set(facts.tasks))
    failures = failures_from(records)
    verdict, detail = classify(facts, exit_code, counts, failures)

    invocation = " ".join(options.gradle_args) or "--report-only %s" % log_path.name
    # When re-reading somebody else's log there is no wall clock of our own, so fall back to the
    # duration Gradle reported. Never use the summary rows' times - one real row read 72,157,455ms.
    duration = format_duration(elapsed) if elapsed else (facts.build_duration or "unknown")
    print()
    print("=== run_tests: %s ===" % invocation)
    verdict_colour = "32" if verdict == "PASS" else "31"
    print("%s %s — %s   (gradle exit %d, %s)" % (
        colour("RESULT:", "1;" + verdict_colour, use_colour),
        colour(verdict, verdict_colour, use_colour),
        detail, exit_code, duration))

    # An all-zero table says nothing that the RESULT line hasn't already said.
    if any(row[1] + row[2] + row[3] for row in counts):
        print()
        width = max(max(len(row[0]) for row in counts), len("task"))
        print("%-*s  %6s  %6s  %6s" % (width, "task", "pass", "skip", "fail"))
        for task, passed, skipped, failed in counts:
            print("%-*s  %6d  %6d  %6d" % (width, task, passed, skipped, failed))

    if facts.in_progress:
        print()
        print("HINT: %d test(s) started but never reported a result — a worker probably died "
              "mid-test:" % len(facts.in_progress))
        for name in facts.in_progress[:5]:
            print("        %s" % name)

    if failures:
        print()
        shown = failures[:options.max_failures]
        print("FAILURES (%d shown of %d)" % (len(shown), len(failures)))
        for index, failure in enumerate(shown, start=1):
            print()
            for line in format_failure(index, failure):
                print(line)
        if len(failures) > len(shown):
            print()
            print("... and %d more failures — see %s"
                  % (len(failures) - len(shown), relative(FAILURES_MD)))

    if verdict == "UNKNOWN FAILURE" and facts.what_went_wrong:
        print()
        print("* What went wrong:")
        for line in facts.what_went_wrong[:12]:
            print("  %s" % line)

    print()
    if failures:
        print("full stack traces: %s" % relative(FAILURES_MD))
    print("log:               %s" % relative(log_path))
    if failures:
        filters = []
        for failure in failures:
            candidate = rerun_filter(failure.name)
            if candidate not in filters:
                filters.append(candidate)
        shown_filters = filters[:5]
        task_args = [arg for arg in options.gradle_args if is_test_task(arg)]
        if task_args:
            print("rerun these:       ./scripts/run_tests.py --force %s %s"
                  % (" ".join(task_args),
                     " ".join("--tests '%s'" % f for f in shown_filters)))
            if len(filters) > len(shown_filters):
                print("                     (+%d more failing tests)"
                      % (len(filters) - len(shown_filters)))


def relative(path):
    try:
        return str(Path(path).resolve().relative_to(Path.cwd()))
    except ValueError:
        return str(path)


def format_duration(seconds):
    seconds = int(seconds)
    if seconds < 60:
        return "%ds" % seconds
    return "%dm%02ds" % (seconds // 60, seconds % 60)


# --------------------------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------------------------- #

def acquire_lock():
    """Serialises runs, because the markdown reports are shared, mutable, repo-global state."""
    # Imported here rather than at the top because it is POSIX-only, and nothing else in this script
    # needs to care about that.
    import fcntl
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    # Opened for update rather than truncated: truncating would wipe the holder's pid before we
    # discover that they hold the lock, and the message below points the reader at this file.
    handle = open(LOCK_FILE, "a+", encoding="utf-8")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.seek(0)
        holder = handle.read().strip() or "unknown pid"
        handle.close()
        print("run_tests: another run_tests.py is already running in this repo (%s, see %s). "
              "The markdown test reports cannot be shared between concurrent runs."
              % (holder, relative(LOCK_FILE)), file=sys.stderr)
        sys.exit(75)
    handle.seek(0)
    handle.truncate()
    handle.write("pid %d\n" % os.getpid())
    handle.flush()
    return handle


def main(argv):
    options = parse_args(argv)
    os.chdir(REPO_ROOT)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    if options.report_only:
        return report_only(options)

    if not options.gradle_args:
        print(USAGE, end="")
        return 2
    if not (REPO_ROOT / "gradlew").exists():
        fail("no gradlew in %s" % REPO_ROOT)

    preflight(options.gradle_args)

    # The lock is held across the digest as well as the run: the reports are only read afterwards,
    # and another run starting in the meantime would truncate them mid-read.
    lock = acquire_lock()
    try:
        prune_logs()
        log_path = options.log_path or new_log_path()
        # These are append-only and never truncated by the build, so without this the digest would
        # happily report failures from runs weeks ago.
        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        SUMMARY_MD.unlink(missing_ok=True)
        FAILURES_MD.unlink(missing_ok=True)
        RESULTS_JSONL.unlink(missing_ok=True)

        started = time.time()
        exit_code = run_gradle(options, log_path)
        elapsed = time.time() - started

        digest(options, read_log_safely(log_path), exit_code, log_path, elapsed)
    finally:
        lock.close()
    return exit_code


def report_only(options):
    """Re-digests an existing log without running anything.

    The results file is deliberately *not* consulted unless it plausibly belongs to the log being
    read: it describes whichever run wrote it last, so pairing it with an older log would
    confidently report another run's failures.
    """
    log_path = options.log_path or newest_log()
    if log_path is None or not Path(log_path).exists():
        fail("no log to report on (looked in %s)" % relative(LOG_DIR))
    log_path = Path(log_path)
    facts = read_log_safely(log_path)
    exit_code = 0 if facts.build_result == "SUCCESSFUL" else 1
    if not reports_match(log_path):
        print("run_tests: note: %s was written after this log, so it describes a later run; "
              "reporting from the log alone." % relative(RESULTS_JSONL), file=sys.stderr)
        options.ignore_reports = True
    digest(options, facts, exit_code, log_path, 0)
    return exit_code


def reports_match(log_path):
    """Whether the results file was written by the run that produced this log.

    The build appends to it while the log is being written, so a results file newer than the log's
    final write belongs to a later run.
    """
    if not RESULTS_JSONL.exists():
        return False
    slack_seconds = 60
    return RESULTS_JSONL.stat().st_mtime <= log_path.stat().st_mtime + slack_seconds



def read_log_safely(log_path):
    """Reads the log, degrading to empty facts rather than losing Gradle's exit code."""
    try:
        return read_log(log_path)
    except OSError as error:
        print("run_tests: could not read %s (%s)" % (relative(log_path), error), file=sys.stderr)
        return LogFacts()


def digest(options, facts, exit_code, log_path, elapsed):
    """Never let a reporting bug change the verdict: the exit code is Gradle's, always."""
    try:
        print_digest(options, facts, exit_code, log_path, elapsed)
    except Exception as error:  # noqa: BLE001 - a broken digest must not mask the test result
        print("run_tests: RESULT: DIGEST ERROR (%s: %s) — raw log at %s"
              % (type(error).__name__, error, relative(log_path)), file=sys.stderr)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.exit(main(sys.argv[1:]))
