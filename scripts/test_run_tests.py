#!/usr/bin/env python3

#
# test_run_tests.py
#
# This source file is part of the FoundationDB open source project
#
# Copyright 2015-2026 Apple Inc. and the FoundationDB project authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Unit tests for run_tests.py

Run with `python3 scripts/test_run_tests.py`.

These cover the log parsing and the classification, which is where the risk lives. Several of the
cases below - a dead test worker, an up-to-date task, a filter that matched nothing - are slow or
awkward to reproduce against a real build, and getting them wrong means confidently reporting the
wrong reason a build failed. The fixtures are real output shapes produced by gradle/testing.gradle,
so these tests also fail loudly if that file changes its report format.
"""

import os
import re
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
from run_tests import (
    Failure,
    MESSAGE_LINE_WIDTH,
    REPO_ROOT,
    TEST_TASK_NAMES,
    cap,
    classify,
    counts_from,
    facts_from_lines,
    failures_from,
    format_failure,
    hint_for,
    is_fdb_failure,
    parse_args,
    rerun_filter,
    with_rerun,
)


def verdict_of(log_lines, exit_code, counts=(), failures=()):
    """Classifies a synthetic run the way the digest would."""
    facts = facts_from_lines(log_lines)
    return classify(facts, exit_code, list(counts), list(failures))


def fdb_failure(name):
    """A failure whose recorded cause is an FDB setup problem rather than a test bug."""
    return Failure({
        'test': name,
        'cause': 'java.lang.UnsatisfiedLinkError: no fdb_c in java.library.path',
    })


def failure_record(name, **overrides):
    """A results-file failure record, in the shape build-logic writes."""
    record = {
        'kind': 'failure',
        'test': name,
        'task': ':a:test',
        'durationMillis': 712,
        'cause': 'java.lang.AssertionError: nope',
        'causedBy': None,
        'origin': 'Foo.bar(Foo.java:1)',
        'message': [],
    }
    record.update(overrides)
    return record


def task_record(task, passed, skipped, failed, duration_millis=1000):
    return {
        'kind': 'task',
        'task': task,
        'passed': passed,
        'skipped': skipped,
        'failed': failed,
        'durationMillis': duration_millis,
    }


RULE = '⏤' * 15


def yaml_plan_mismatch_record():
    """The record build-logic writes for a real yaml plan mismatch.

    Derived from the genuine trace in build-logic's test resources
    (traces/yaml-plan-mismatch.txt), whose parsing TestFailureParserTest checks. Keep the two in step.
    """
    return failure_record(
        'YamlIntegrationTests > wrongPlan()',
        task=':yaml-tests:test',
        durationMillis=1304,
        location='wrong-plan.yamsql:33',
        cause='com.apple.foundationdb.relational.yamltests.YamlExecutionContext$YamlExecutionError: '
              '‼️ Error executing query command at wrong-plan.yamsql:32 '
              'against connection for versions [!current_version]',
        causedBy='org.opentest4j.AssertionFailedError: ‼️ plan mismatch at wrong-plan.yamsql:33',
        origin=None,
        message=[RULE, 'THIS IS NOT THE CORRECT PLAN', 'SCAN([IS T1])', RULE,
                 '↪ expected plan :', 'THIS IS NOT THE CORRECT PLAN', RULE,
                 '↩ actual plan:', 'SCAN([IS T1])'])


class TestClassification(unittest.TestCase):
    """The single RESULT line. Order matters: infrastructure problems look like test failures."""

    def test_up_to_date_task_is_not_reported_as_success(self):
        verdict, detail = verdict_of(
            ['> Task :yaml-tests:quickTest UP-TO-DATE', 'BUILD SUCCESSFUL in 1s'], 0)
        self.assertEqual('NO TESTS RAN', verdict)
        self.assertIn('--force', detail)

    def test_compile_failure_names_the_task_and_first_javac_error(self):
        verdict, detail = verdict_of([
            '> Task :fdb-relational-core:compileTestJava FAILED',
            '/repo/src/test/java/Foo.java:42: error: cannot find symbol',
            'FAILURE: Build failed with an exception.',
            '* What went wrong:',
            "Execution failed for task ':fdb-relational-core:compileTestJava'.",
            '* Try:',
        ], 1)
        self.assertEqual('BUILD FAILED before any test ran', verdict)
        self.assertIn('compileTestJava', detail)
        self.assertIn('Foo.java:42', detail)

    def test_filter_matching_nothing_is_not_a_test_failure(self):
        verdict, detail = verdict_of([
            '> Task :yaml-tests:test',
            "Execution failed for task ':yaml-tests:test'.",
            '> No tests found for given includes: [YamlIntegrationTests.nope](filter)',
        ], 1)
        self.assertEqual('NO TESTS MATCHED FILTER', verdict)
        self.assertIn('YamlIntegrationTests.nope', detail)
        # The usual mistake is filtering on the .yamsql file name; the method name is what matters.
        self.assertIn('YamlIntegrationTests.java', detail)

    def test_crashed_worker_outranks_the_test_failures_it_caused(self):
        # A dead worker also makes Gradle report "There were failing tests".
        verdict, detail = verdict_of([
            '> Task :fdb-record-layer-core:test FAILED',
            "Process 'Gradle Test Executor 5' finished with non-zero exit value 134",
            '> There were failing tests.',
        ], 1, counts=[(':fdb-record-layer-core:test', 3, 0, 2)])
        self.assertEqual('TEST WORKER CRASHED', verdict)
        self.assertIn('134', detail)

    def test_out_of_memory_outranks_the_test_failures_it_caused(self):
        verdict, detail = verdict_of([
            '> Task :fdb-record-layer-lucene:test FAILED',
            '    java.lang.OutOfMemoryError: Java heap space',
        ], 1, counts=[(':fdb-record-layer-lucene:test', 3, 0, 1)])
        self.assertEqual('OUT OF MEMORY', verdict)
        self.assertIn('Java heap space', detail)

    def test_gradle_lock_contention_is_not_mistaken_for_a_build_problem(self):
        verdict, detail = verdict_of(
            ['Timeout waiting to lock journal cache (/x/.gradle/caches). Owner PID: 123'], 1)
        self.assertEqual('GRADLE LOCK CONTENTION', verdict)
        self.assertIn('--stop', detail)

    def test_daemon_that_would_not_start_is_reported_as_such(self):
        verdict, _ = verdict_of(['Unable to start the daemon process.'], 1)
        self.assertEqual('GRADLE DAEMON FAILURE', verdict)

    def test_failing_tests_are_counted_from_the_summary_rows(self):
        verdict, detail = verdict_of(
            ['> Task :yaml-tests:quickTest FAILED', '> There were failing tests.'], 1,
            counts=[(':yaml-tests:quickTest', 42, 1, 3)])
        self.assertEqual('FAILED', verdict)
        self.assertTrue(detail.startswith('3 of 46'), detail)

    def test_clean_run_reports_pass_with_its_counts(self):
        verdict, detail = verdict_of(
            ['> Task :fdb-extensions:test', 'BUILD SUCCESSFUL in 9s'], 0,
            counts=[(':fdb-extensions:test', 128, 1, 0)])
        self.assertEqual('PASS', verdict)
        self.assertIn('128 passed, 1 skipped', detail)

    def test_unexplained_failure_is_admitted_rather_than_guessed_at(self):
        verdict, _ = verdict_of([
            'FAILURE: Build failed with an exception.',
            '* What went wrong:', 'Something odd.', '* Try:',
        ], 1)
        self.assertEqual('UNKNOWN FAILURE', verdict)

    def test_unreachable_fdb_is_diagnosed_once_instead_of_per_test(self):
        verdict, detail = verdict_of([
            '> Task :fdb-record-layer-core:test FAILED',
            '    java.lang.UnsatisfiedLinkError: no fdb_c in java.library.path',
        ], 1,
            counts=[(':fdb-record-layer-core:test', 0, 0, 2)],
            failures=[fdb_failure('AnyTest > a()'), fdb_failure('AnyTest > b()')])
        self.assertEqual('FDB UNREACHABLE', verdict)
        self.assertIn('cluster', detail)

    def test_some_fdb_failures_do_not_excuse_the_others(self):
        # The FDB verdict is decided per failure. Counting matching log lines instead would
        # over-trigger, because one FDB failure prints several of them, and real failures would then
        # be blamed on the cluster.
        real = Failure({
            'test': 'RealTest > broken()',
            'cause': 'org.opentest4j.AssertionFailedError: expected: <1> but was: <2>',
        })
        verdict, detail = verdict_of([
            '> Task :fdb-record-layer-core:test FAILED',
            '    java.lang.UnsatisfiedLinkError: no fdb_c in java.library.path',
            '    java.lang.UnsatisfiedLinkError: no fdb_c in java.library.path',
            '    java.lang.UnsatisfiedLinkError: no fdb_c in java.library.path',
        ], 1,
            counts=[(':fdb-record-layer-core:test', 0, 0, 2)],
            failures=[fdb_failure('AnyTest > a()'), real])
        self.assertEqual('FAILED', verdict)

    def test_fdb_trouble_before_any_test_reported_is_still_diagnosed(self):
        verdict, _ = verdict_of([
            '> Task :fdb-record-layer-core:test FAILED',
            '    Could not read fdb-environment.yaml',
        ], 1)
        self.assertEqual('FDB UNREACHABLE', verdict)

    def test_fdb_failures_are_recognised_from_either_cause_field(self):
        chained = Failure({
            'test': 'AnyTest > a()',
            'cause': 'java.util.concurrent.CompletionException: wrapped',
            'causedBy': 'com.apple.foundationdb.FDBException: could not read cluster file',
        })
        self.assertTrue(is_fdb_failure(chained))

        assertion = Failure({
            'test': 'AnyTest > b()',
            'cause': 'org.opentest4j.AssertionFailedError: expected: <1> but was: <2>',
        })
        self.assertFalse(is_fdb_failure(assertion))
        self.assertFalse(is_fdb_failure(Failure()))


class TestLogParsing(unittest.TestCase):
    """Facts gathered from Gradle's output in a single streaming pass."""

    def test_test_that_started_but_never_finished_is_flagged(self):
        # These per-test lines come from the listener in gradle/testing.gradle.
        facts = facts_from_lines([
            '> Task :a:test',
            '2026-01-01T00:00:00.1Z SomeTest > alpha() STARTED',
            '2026-01-01T00:00:01.2Z SomeTest > alpha() SUCCESS (1,234ms)',
            '2026-01-01T00:00:02.3Z SomeTest > beta() STARTED',
            'BUILD FAILED in 3s',
        ])
        self.assertEqual(['SomeTest > beta()'], facts.in_progress)

    def test_build_result_and_duration_are_picked_up(self):
        facts = facts_from_lines(['BUILD FAILED in 3m 12s'])
        self.assertEqual('FAILED', facts.build_result)
        self.assertEqual('3m 12s', facts.build_duration)

    def test_executed_test_tasks_are_told_apart_from_skipped_ones(self):
        facts = facts_from_lines([
            '> Task :a:compileJava UP-TO-DATE',
            '> Task :a:test',
            '> Task :b:quickTest FAILED',
            '> Task :c:test NO-SOURCE',
        ])
        self.assertEqual([':a:test', ':b:quickTest'], sorted(facts.test_tasks_executed()))
        self.assertEqual([':c:test'], list(facts.test_tasks_skipped()))

    def test_failed_non_test_task_is_not_counted_as_a_test_task(self):
        facts = facts_from_lines(['> Task :a:compileTestJava FAILED'])
        self.assertEqual([':a:compileTestJava'], facts.non_test_failed_tasks())
        self.assertEqual([], facts.test_tasks_executed())

    def test_what_went_wrong_block_is_captured_and_bounded(self):
        facts = facts_from_lines([
            'FAILURE: Build failed with an exception.',
            '* What went wrong:',
            'Gradle could not start your build.',
            '> Something specific.',
            '* Try:',
            '> Run with --stacktrace.',
        ])
        self.assertEqual(['Gradle could not start your build.', '> Something specific.'],
                         facts.what_went_wrong)


class TestCounts(unittest.TestCase):
    """test-results.jsonl is append-only and shared by every Gradle run in the repo."""

    def setUp(self):
        self.records = [
            task_record(':fdb-relational-api:test', 0, 0, 5),
            task_record(':yaml-tests:quickTest', 1003, 2, 1),
            task_record(':stale-module:test', 9, 9, 9),
            task_record(':yaml-tests:quickTest', 7, 0, 0),
        ]
        self.counts = counts_from(
            self.records, {':fdb-relational-api:test', ':yaml-tests:quickTest'})

    def test_records_for_tasks_this_run_did_not_execute_are_ignored_as_stale(self):
        self.assertNotIn(':stale-module:test', [task for task, *_ in self.counts])

    def test_repeated_task_records_are_summed(self):
        by_task = {task: (p, s, f) for task, p, s, f in self.counts}
        self.assertEqual((1010, 2, 1), by_task[':yaml-tests:quickTest'])

    def test_row_order_follows_the_file(self):
        self.assertEqual([':fdb-relational-api:test', ':yaml-tests:quickTest'],
                         [task for task, *_ in self.counts])

    def test_failure_records_are_not_counted_as_tasks(self):
        counts = counts_from([failure_record('T > m()')], {':a:test'})
        self.assertEqual([], counts)


class TestFailureRecords(unittest.TestCase):
    """The digest relays what build-logic recorded; it never parses a stack trace or markdown."""

    def test_fields_are_read_straight_off_the_record(self):
        failure = failures_from([yaml_plan_mismatch_record()])[0]

        self.assertEqual('YamlIntegrationTests > wrongPlan()', failure.name)
        self.assertEqual(':yaml-tests:test', failure.task)
        self.assertEqual(1304, failure.duration_millis)
        self.assertEqual('wrong-plan.yamsql:33', failure.location)
        self.assertTrue(failure.cause.endswith(
            'Error executing query command at wrong-plan.yamsql:32 '
            'against connection for versions [!current_version]'))
        self.assertEqual(
            'org.opentest4j.AssertionFailedError: ‼️ plan mismatch at wrong-plan.yamsql:33',
            failure.caused_by)
        self.assertIsNone(failure.origin)
        self.assertIn('↩ actual plan:', failure.message)

    def test_the_same_failure_twice_is_reported_once_with_a_count(self):
        # Retries and multi-task builds produce these.
        records = [failure_record('A > a()'),
                   failure_record('B > b()', cause='different'),
                   failure_record('A > a()')]
        failures = failures_from(records)

        self.assertEqual(['A > a()', 'B > b()'], [f.name for f in failures])
        self.assertEqual(2, failures[0].count)
        self.assertEqual(1, failures[1].count)

    def test_task_records_are_not_mistaken_for_failures(self):
        self.assertEqual([], failures_from([task_record(':a:test', 1, 0, 0)]))

    def test_an_absent_cause_chain_is_tolerated(self):
        failure = failures_from([failure_record('A > a()', causedBy=None)])[0]
        self.assertIsNone(failure.caused_by)

    def test_a_record_missing_optional_fields_does_not_crash(self):
        failure = failures_from([{'kind': 'failure', 'test': 'A > a()'}])[0]
        self.assertEqual('A > a()', failure.name)
        self.assertEqual([], failure.message)
        self.assertIsNone(failure.duration_millis)

    def test_overlong_lines_are_truncated_when_printed(self):
        self.assertEqual(MESSAGE_LINE_WIDTH + len(' ...'), len(cap('z' * 500)))
        self.assertEqual('short', cap('short'))

    def test_plan_mismatch_earns_a_hint_from_the_cause_chain(self):
        # For yaml tests the plan mismatch is on the `Caused by:`, not on the wrapper that failed
        # the test, so a hint that only looked at the headline would never fire.
        failure = failures_from([yaml_plan_mismatch_record()])[0]
        self.assertNotIn('plan mismatch', failure.cause)
        self.assertIn('CORRECT_EXPECTATIONS', hint_for(failure))

    def test_changed_planner_metrics_earn_a_hint(self):
        # The wording is the framework's own (CheckExplainConfig); an earlier needle,
        # "metrics mismatch", matched nothing the framework ever says.
        failure = failures_from([failure_record(
            'T > m()',
            causedBy='org.opentest4j.AssertionFailedError: ‼️ Planner metrics have changed for x.yamsql:5')])[0]
        self.assertIn('planner metrics changed', hint_for(failure))

    def test_a_failure_with_nothing_recognisable_gets_no_hint(self):
        self.assertIsNone(hint_for(failures_from([failure_record('T > m()')])[0]))


class TestFailureFormatting(unittest.TestCase):
    """What the digest prints for each failure."""

    def test_the_yamsql_location_comes_first(self):
        lines = format_failure(1, failures_from([yaml_plan_mismatch_record()])[0])

        self.assertEqual('[1] YamlIntegrationTests > wrongPlan()  (1,304ms)', lines[0])
        self.assertEqual('    Location: wrong-plan.yamsql:33', lines[1])
        self.assertTrue(lines[2].startswith('    Cause:  '))
        self.assertFalse(any(line.startswith('    Origin:') for line in lines))

    def test_the_comparison_fits_because_rule_lines_are_skipped(self):
        # Three of the nine message lines are `⏤⏤⏤` separators; dropping them is what lets both
        # sides of the comparison fit in the few lines a digest shows.
        lines = format_failure(1, failures_from([yaml_plan_mismatch_record()])[0])

        self.assertIn('      ↪ expected plan :', lines)
        self.assertIn('      ↩ actual plan:', lines)
        self.assertFalse(any('⏤' in line for line in lines))

    def test_ordinary_failures_show_their_origin_and_no_location(self):
        lines = format_failure(2, failures_from([failure_record('MyTest > m()')])[0])

        self.assertIn('    Origin: Foo.bar(Foo.java:1)', lines)
        self.assertFalse(any('Location:' in line for line in lines))


class TestTaskNames(unittest.TestCase):
    """The script keeps its own list of test tasks, which has to follow the Gradle build."""

    def test_every_test_task_the_build_registers_is_known_to_the_script(self):
        # The script cannot ask Gradle (that would mean configuring the whole build before every run),
        # so it keeps a list, and a task missing from it is not told apart from a build failure: a
        # failing `indexScenarioTest` was once reported as "BUILD FAILED before any test ran", and
        # `--force` did not attach `--rerun` to it. This is what stops that happening again.
        registered = set()
        for gradle_file in REPO_ROOT.rglob('*.gradle'):
            if {'.out', '.gradle', 'build'} & set(gradle_file.relative_to(REPO_ROOT).parts):
                continue
            registered.update(re.findall(r"tasks\.register\(\s*'(\w+)'\s*,\s*Test\b",
                                         gradle_file.read_text(encoding='utf-8')))

        self.assertIn('indexScenarioTest', registered, 'the scan should find the tasks it is looking for')
        self.assertEqual(set(), registered - TEST_TASK_NAMES,
                         'add these to TEST_TASK_NAMES in scripts/run_tests.py')

    def test_failing_index_scenario_task_is_a_test_failure_not_a_build_failure(self):
        verdict, _ = verdict_of(
            ['> Task :fdb-record-layer-lucene:indexScenarioTest FAILED', '> There were failing tests.'], 1,
            counts=[(':fdb-record-layer-lucene:indexScenarioTest', 40, 0, 2)])
        self.assertEqual('FAILED', verdict)

    def test_rerun_is_attached_to_the_index_scenario_task(self):
        self.assertEqual([':fdb-record-layer-lucene:indexScenarioTest', '--rerun'],
                         with_rerun([':fdb-record-layer-lucene:indexScenarioTest']))


class TestArgumentHandling(unittest.TestCase):
    """Gradle's own flags must survive untouched, and --rerun must land in a legal position."""

    def test_rerun_is_attached_to_each_test_task(self):
        # `--rerun` is a task option: after a non-task token Gradle rejects the whole command line.
        self.assertEqual([':m:test', '--rerun', '--tests', 'X'],
                         with_rerun([':m:test', '--tests', 'X']))

    def test_unqualified_task_name_is_still_recognised(self):
        self.assertEqual(['quickTest', '--rerun'], with_rerun(['quickTest']))

    def test_non_test_tasks_and_flags_are_left_alone(self):
        self.assertEqual(['-PsomeFlag', ':a:test', '--rerun', ':b:build'],
                         with_rerun(['-PsomeFlag', ':a:test', ':b:build']))

    def test_property_whose_value_ends_in_a_task_name_is_not_a_task(self):
        self.assertEqual(['-Psomething=test'], with_rerun(['-Psomething=test']))

    def test_value_of_a_preceding_flag_is_not_treated_as_a_task(self):
        # `--rerun` after a non-task token is a hard Gradle error, so `-x test` must be left alone.
        self.assertEqual(['build', '-x', 'test'], with_rerun(['build', '-x', 'test']))
        self.assertEqual([':m:test', '--rerun', '--tests', 'test'],
                         with_rerun([':m:test', '--tests', 'test']))

    def test_rerun_the_caller_supplied_is_not_duplicated(self):
        self.assertEqual([':m:test', '--rerun'], with_rerun([':m:test', '--rerun']))

    def test_wrapper_flags_are_consumed_and_gradle_args_pass_through(self):
        options = parse_args(['--force', '--max-failures', '3', ':m:test', '--tests', 'Foo'])
        self.assertTrue(options.force)
        self.assertEqual(3, options.max_failures)
        self.assertEqual([':m:test', '--tests', 'Foo'], options.gradle_args)

    def test_parsing_stops_at_the_first_gradle_argument(self):
        options = parse_args([':m:test', '--verbose'])
        self.assertFalse(options.verbose)
        self.assertEqual([':m:test', '--verbose'], options.gradle_args)

    def test_double_dash_ends_wrapper_parsing_explicitly(self):
        options = parse_args(['--force', '--', '--max-failures', '9'])
        self.assertTrue(options.force)
        self.assertEqual(['--max-failures', '9'], options.gradle_args)

    def test_display_name_becomes_a_filter_gradle_understands(self):
        # A real yaml display name: method with its parameter types, then the connection config.
        self.assertEqual('YamlIntegrationTests.insertEnum',
                         rerun_filter('YamlIntegrationTests > insertEnum(Runner) > Embedded'))

    def test_nested_test_class_maps_back_to_its_outer_class(self):
        self.assertEqual('SynchronizedSessionTest.newRunners',
                         rerun_filter('SynchronizedSessionTest$Run > newRunners()'))


if __name__ == '__main__':
    unittest.main()
