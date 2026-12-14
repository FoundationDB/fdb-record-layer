/*
 * TestFailureParserTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.apple.foundationdb.gradle.testreport;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link TestFailureParser}.
 *
 * <p>Most fixtures are real traces, or traces produced here by actually throwing, because the point
 * is to be correct about what test frameworks in this repository really emit. The pathological cases
 * at the end matter because this code runs inside a test listener: anything it throws would fail the
 * test task and hide the failure it was reporting.
 *
 * <p>Hand-written traces are text blocks, so that they read like the output they imitate. Frames are
 * written {@code \tat ...} because checkstyle forbids literal tabs, and a trailing space that matters
 * is written {@code \s}, because text blocks strip trailing whitespace.
 */
class TestFailureParserTest {

    private static final String ESC = "\033";

    private static final List<String> YAML_FIXTURES = List.of(
            "yaml-plan-mismatch",
            "yaml-plan-contains-mismatch",
            "yaml-result-mismatch",
            "yaml-included-plan-mismatch",
            "yaml-integration-plan-mismatch",
            "yaml-include-not-found",
            "yaml-planner-metrics-changed");

    private static TestFailure parse(String testName, String trace) {
        return TestFailureParser.parse(testName, ":a-module:test", 42L, trace);
    }

    private static TestFailure parseFixture(String name) {
        return parse("YamlIntegrationTests > " + name + "()", fixture(name));
    }

    private static String fixture(String name) {
        String resource = "traces/" + name + ".txt";
        try (InputStream in = TestFailureParserTest.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("missing fixture " + resource);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void singleLineExceptionBecomesTheCauseWithNoMessageBlock() {
        TestFailure failure = parse("MyTest > someCase()", """
                org.opentest4j.AssertionFailedError: expected: <true> but was: <false>
                \tat app//com.apple.foundationdb.relational.MyTest.someCase(MyTest.java:22)
                """);

        assertThat(failure.cause())
                .isEqualTo("org.opentest4j.AssertionFailedError: expected: <true> but was: <false>");
        assertThat(failure.messageLines()).isEmpty();
        assertThat(failure.origin()).isEqualTo("MyTest.someCase(MyTest.java:22)");
        assertThat(failure.causedBy()).isNull();
    }

    @Test
    void hamcrestStyleMessageStaysInTheMessageBlock() {
        // Hamcrest puts the class on one line and the comparison on the next two.
        TestFailure failure = parse("OnlineIndexerSimpleTest > logsEnd()", """
                java.lang.AssertionError:\s
                Expected: a collection with size <1>
                     but: collection size was <4>
                \tat org.hamcrest.MatcherAssert.assertThat(MatcherAssert.java:20)
                \tat com.apple.foundationdb.record.provider.foundationdb.OnlineIndexerSimpleTest.logsEnd(OnlineIndexerSimpleTest.java:178)
                """);

        assertThat(failure.cause()).isEqualTo("java.lang.AssertionError");
        assertThat(failure.messageLines()).containsExactly(
                "Expected: a collection with size <1>",
                "     but: collection size was <4>");
        assertThat(failure.origin()).isEqualTo("OnlineIndexerSimpleTest.logsEnd(OnlineIndexerSimpleTest.java:178)");
    }

    @Test
    void singleLineMessageIsFoldedIntoTheCause() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError:\s
                the one thing that went wrong
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:1)
                """);

        assertThat(failure.cause()).isEqualTo("java.lang.AssertionError: the one thing that went wrong");
        assertThat(failure.messageLines()).isEmpty();
    }

    // Yaml-test failures. The fixtures under resources/.../traces are genuine output, not
    // reconstructions: the shape is unusual enough that a hand-written fixture would test the wrong
    // thing. Two sources, because the shape depends on the route. yaml-integration-* is the trace as a
    // normal YamlIntegrationTests run under Gradle delivers it to the test listener (taken from the
    // run log, minus testLogging's indentation). The others are printStackTrace() of what YamlRunner
    // throws when invoked directly, as CheckExplainTest does: synthetic YAML_FILE frames, the location
    // given twice, and up to four levels of wrapping.

    @Test
    void yamlPlanMismatchShowsTheAssertionRatherThanItsWrappers() {
        TestFailure failure = parseFixture("yaml-plan-mismatch");

        assertThat(failure.cause()).startsWith(
                "com.apple.foundationdb.relational.yamltests.YamlExecutionContext$YamlExecutionError: "
                        + "‼️ Error executing query command at wrong-plan.yamsql:32");
        assertThat(failure.causedBy())
                .isEqualTo("org.opentest4j.AssertionFailedError: ‼️ plan mismatch at wrong-plan.yamsql:33");
        // The expected/actual comparison is the whole point of the failure and must be in plain view.
        assertThat(failure.messageLines())
                .contains("↪ expected plan :", "THIS IS NOT THE CORRECT PLAN", "↩ actual plan:", "SCAN([IS T1])");
        assertThat(failure.messageLines()).noneMatch(line -> line.contains("YAML_FILE"));
        assertThat(failure.messageLines()).noneMatch(line -> line.startsWith("Caused by:"));
    }

    @Test
    void yamlIntegrationTestFailureAsGradleDeliversIt() {
        // The commonest shape, and quite different from the others: run through YamlIntegrationTests
        // under Gradle, the test listener receives the bare assertion, with no YamlExecutionError
        // wrappers and so no synthetic YAML_FILE frames. The location must come from the message.
        TestFailure failure = parseFixture("yaml-integration-plan-mismatch");

        assertThat(failure.location()).isEqualTo("insert-enum.yamsql:40");
        assertThat(failure.cause()).isEqualTo("org.opentest4j.AssertionFailedError: ‼️ plan mismatch at insert-enum.yamsql:40");
        assertThat(failure.causedBy()).isNull();
        assertThat(failure.origin()).isNull();
        assertThat(failure.messageLines())
                .contains("↪ expected plan :", "SCAN(<,>) | TFILTER TableB", "↩ actual plan:", "SCAN(<,>) | TFILTER TableA");
        assertThat(failure.messageLines()).noneMatch(line -> line.contains(ESC));
    }

    @Test
    void yamlLocationIsTheLineThatDisagreedNotTheQuery() {
        // The outer error names the `query:` line (32); the nested one names the `explain:` line (33),
        // which is the one to edit.
        assertThat(parseFixture("yaml-plan-mismatch").location()).isEqualTo("wrong-plan.yamsql:33");
        assertThat(parseFixture("yaml-plan-contains-mismatch").location()).isEqualTo("wrong-contains.yamsql:33");
        assertThat(parseFixture("yaml-result-mismatch").location()).isEqualTo("result-mismatch.yamsql:33");
    }

    @Test
    void yamlLocationInAnIncludedFileNamesWhereItWasIncludedFrom() {
        assertThat(parseFixture("yaml-included-plan-mismatch").location())
                .isEqualTo("include-child.yamsql:26 (included from include-parent.yamsql:29)");
    }

    @Test
    void yamlLocationFallsBackToTheMessageWhenTheFramesAreGone() {
        // A trace that has lost its synthetic YAML_FILE frames still names the location in the text.
        TestFailure failure = parse("T > m()", """
                org.opentest4j.AssertionFailedError: ‼️ plan mismatch at parent.yamsql:29 > child.yamsql:26:
                ↪ expected plan :
                X
                \tat com.apple.foundationdb.relational.yamltests.command.QueryCommand.reportTestFailure(QueryCommand.java:319)
                """);

        assertThat(failure.location()).isEqualTo("child.yamsql:26 (included from parent.yamsql:29)");
        assertThat(failure.origin()).isNull();
    }

    @Test
    void nonYamlFailuresHaveNoLocation() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError: nope
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:7)
                """);

        assertThat(failure.location()).isNull();
        assertThat(failure.origin()).isEqualTo("MyTest.m(MyTest.java:7)");
    }

    @Test
    void yamlIncludeThatCannotBeFoundIsLocatedAtTheIncludeLine() {
        // The framework's synthetic frame for a broken `include:` line is itself named `include`, and is the
        // only location there is. Treating every `include` frame as "where it was included from" finds none.
        TestFailure failure = parseFixture("yaml-include-not-found");

        assertThat(failure.location()).isEqualTo("include-non-existent.yamsql:25");
        assertThat(failure.causedBy()).contains("could not find 'this_does_not_exist.yamsql'");
    }

    @Test
    void yamlLocationIsFoundInMessagesThatSayForRatherThanAt() {
        // "Planner metrics have changed for a.yamsql:26 > b.yamsql:35": not "plan mismatch at ...". The trace
        // is the bare assertion, so there are no synthetic frames and the message is all there is.
        TestFailure failure = parseFixture("yaml-planner-metrics-changed");

        assertThat(failure.location())
                .isEqualTo("include-with-explain.yamsql:35 (included from simple-include-with-wrong-metric.yamsql:26)");
    }

    @Test
    void yamlFailuresHaveNoJavaOrigin() {
        // The only Java frames are the framework's own reporting code (QueryCommand.reportTestFailure
        // and friends), which is never where a yaml test is fixed.
        for (String fixture : YAML_FIXTURES) {
            assertThat(parseFixture(fixture).origin()).as(fixture).isNull();
        }
    }

    @Test
    void yamlResultMismatchShowsTheComparison() {
        TestFailure failure = parseFixture("yaml-result-mismatch");

        assertThat(failure.causedBy())
                .isEqualTo("org.opentest4j.AssertionFailedError: ‼️ result mismatch at result-mismatch.yamsql:33");
        assertThat(failure.messageLines()).contains("↪ expected result:", "[{2=null}]");
    }

    @Test
    void multiLineMessageOnAWrappedCauseIsShown() {
        // Not yaml-specific: a wrapper with a one-line message around an assertion with a multi-line one
        // should show the assertion's lines, which is where the detail is.
        TestFailure failure = parse("MyTest > m()", """
                java.util.concurrent.CompletionException: wrapped
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:1)
                Caused by: java.lang.AssertionError:\s
                Expected: a collection with size <1>
                     but: collection size was <4>
                \tat com.apple.foundationdb.Inner.check(Inner.java:9)
                """);

        assertThat(failure.cause()).isEqualTo("java.util.concurrent.CompletionException: wrapped");
        assertThat(failure.messageLines()).containsExactly(
                "Expected: a collection with size <1>",
                "     but: collection size was <4>");
    }

    @Test
    void ansiColourEscapesAreStripped() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError: \033[31mplan mismatch\033[0m
                \033[32mexpected: 1\033[0m
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:1)
                """);

        assertThat(failure.cause()).isEqualTo("java.lang.AssertionError: plan mismatch");
        assertThat(failure.messageLines()).containsExactly("expected: 1");
        assertThat(failure.stackTrace()).doesNotContain(ESC);
    }

    @Test
    void deepestCauseOfThePrimaryChainIsReported() {
        TestFailure failure = parse("MyTest > m()", """
                java.util.concurrent.CompletionException: wrapper
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:1)
                Caused by: com.apple.foundationdb.record.RecordCoreException: middle
                \tat com.apple.foundationdb.Inner.go(Inner.java:2)
                Caused by: com.apple.foundationdb.FDBException: Batch GRV rate limit
                \tat com.apple.foundationdb.NativeFuture.marshalWhenDone(NativeFuture.java:76)
                """);

        assertThat(failure.causedBy())
                .isEqualTo("com.apple.foundationdb.FDBException: Batch GRV rate limit");
    }

    @Test
    void causeNestedInsideASuppressedBlockIsNotMistakenForThePrimaryChain() {
        // Real traces repeat the cause inside `Suppressed:`, indented further. Taking the last
        // `Caused by:` in the file would pick the copy from the suppressed block.
        TestFailure failure = parse("MyTest > m()", """
                java.util.concurrent.CompletionException: wrapper
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:1)
                Caused by: com.apple.foundationdb.FDBException: the real one
                \tat com.apple.foundationdb.Inner.go(Inner.java:2)
                \tSuppressed: java.util.concurrent.CompletionException: a side effect
                \t\tat com.apple.foundationdb.Other.go(Other.java:3)
                \tCaused by: com.apple.foundationdb.FDBException: not this one
                \t\tat com.apple.foundationdb.Other.go(Other.java:4)
                """);

        assertThat(failure.causedBy()).isEqualTo("com.apple.foundationdb.FDBException: the real one");
    }

    @Test
    void redundantCauseIsOmittedRatherThanRepeated() {
        // `CompletionException: X` / `Caused by: X` would otherwise print the same text twice.
        TestFailure failure = parse("MyTest > m()", """
                java.util.concurrent.CompletionException: com.apple.foundationdb.FDBException: boom
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:1)
                Caused by: com.apple.foundationdb.FDBException: boom
                \tat com.apple.foundationdb.Inner.go(Inner.java:2)
                """);

        assertThat(failure.causedBy()).isNull();
    }

    @Test
    void theTestsOwnFrameIsPreferredOverDeeperRepositoryFrames() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError: nope
                \tat app//com.apple.foundationdb.record.Helper.check(Helper.java:9)
                \tat app//com.apple.foundationdb.record.MyTest.m(MyTest.java:44)
                """);

        assertThat(failure.origin()).isEqualTo("MyTest.m(MyTest.java:44)");
    }

    @Test
    void nestedTestClassFramesResolveToTheOuterClass() {
        // The display name says `SynchronizedSessionTest$Run`; the frames say the outer class.
        TestFailure failure = parse("SynchronizedSessionTest$Run > newRunners()", """
                org.opentest4j.AssertionFailedError: expected: <true> but was: <false>
                \tat app//com.apple.foundationdb.record.provider.foundationdb.SynchronizedSessionTest.newRunners(SynchronizedSessionTest.java:262)
                """);

        assertThat(failure.origin()).isEqualTo("SynchronizedSessionTest.newRunners(SynchronizedSessionTest.java:262)");
    }

    @Test
    void framesThatOnlyRethrowAreSkippedWhenLookingForTheOrigin() {
        TestFailure failure = parse("SomeOtherTest > m()", """
                com.apple.foundationdb.record.provider.foundationdb.FDBExceptions$FDBStoreRetriableException: Batch GRV rate limit
                \tat app//com.apple.foundationdb.record.provider.foundationdb.FDBExceptions.wrapException(FDBExceptions.java:206)
                \tat app//com.apple.foundationdb.record.provider.foundationdb.FDBDatabase.mapAsyncToSyncException(FDBDatabase.java:1101)
                \tat app//com.apple.foundationdb.async.AsyncUtil$LoopPartial.apply(AsyncUtil.java:350)
                \tat app//com.apple.foundationdb.record.provider.foundationdb.FDBDatabaseRunnerImpl$RunRetriable.handle(FDBDatabaseRunnerImpl.java:232)
                """);

        assertThat(failure.origin())
                .isEqualTo("FDBDatabaseRunnerImpl$RunRetriable.handle(FDBDatabaseRunnerImpl.java:232)");
    }

    @Test
    void classloaderPrefixesAreStrippedFromFrames() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError: nope
                \tat java.base@21.0.9/java.lang.reflect.Method.invoke(Method.java:580)
                \tat app//com.apple.foundationdb.MyTest.m(MyTest.java:7)
                """);

        assertThat(failure.origin()).isEqualTo("MyTest.m(MyTest.java:7)");
    }

    @Test
    void tracesWithNoRepositoryFrameFallBackToTheTopFrame() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.IllegalStateException: from a library
                \tat org.somelib.Thing.go(Thing.java:11)
                """);

        assertThat(failure.origin()).isEqualTo("org.somelib.Thing.go(Thing.java:11)");
    }

    @Test
    void junitReflectionFramesAreCollapsed() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError: nope
                \tat com.apple.foundationdb.MyTest.m(MyTest.java:7)
                \tat java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke0(Native Method)
                \tat java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke(NativeMethodAccessorImpl.java:77)
                \tat java.base/jdk.internal.reflect.DelegatingMethodAccessorImpl.invoke(DelegatingMethodAccessorImpl.java:43)
                \tat java.base/java.lang.reflect.Method.invoke(Method.java:568)
                \tat org.junit.platform.commons.util.ReflectionUtils.invokeMethod(ReflectionUtils.java:727)
                \tat org.junit.platform.engine.support.SomethingElse.run(SomethingElse.java:1)
                """);

        assertThat(failure.stackTrace()).contains("... junit stack ...");
        assertThat(failure.stackTrace()).doesNotContain("NativeMethodAccessorImpl");
    }

    @Test
    void anEnormousSingleLineCauseIsCapped() {
        // A RecordCoreException carrying a large addLogInfo payload would otherwise put kilobytes on
        // the one line that is always displayed.
        TestFailure failure = parse("MyTest > m()",
                "java.lang.AssertionError: did not expect " + "q".repeat(3000) + "\n"
                        + "\tat com.apple.foundationdb.MyTest.m(MyTest.java:1)\n");

        assertThat(failure.cause())
                .hasSize(TestFailureParser.MAX_LINE_LENGTH + " ...".length())
                .endsWith(" ...");
    }

    @Test
    void anEnormousMessageIsBoundedWithACountOfWhatWasDropped() {
        StringBuilder trace = new StringBuilder("java.lang.AssertionError: many lines\n");
        for (int i = 0; i < TestFailureParser.MAX_MESSAGE_LINES + 10; i++) {
            trace.append("line ").append(i).append('\n');
        }
        trace.append("\tat com.apple.foundationdb.MyTest.m(MyTest.java:1)\n");

        TestFailure failure = parse("MyTest > m()", trace.toString());

        assertThat(failure.messageLines()).hasSize(TestFailureParser.MAX_MESSAGE_LINES + 1);
        assertThat(failure.messageLines().get(TestFailureParser.MAX_MESSAGE_LINES))
                .isEqualTo("... (10 more lines, see the full stack trace)");
    }

    @Test
    void blankLinesInsideAMessageAreKeptButTrimmedAtTheEnds() {
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError: header

                first

                second

                \tat com.apple.foundationdb.MyTest.m(MyTest.java:1)
                """);

        assertThat(failure.messageLines()).containsExactly("first", "", "second");
    }

    @Test
    void realThrowableRoundTrips() {
        // Guards against the fixtures above drifting from what a JVM actually prints.
        Throwable thrown = new CompletionException(new IllegalStateException("the real cause"));
        TestFailure failure = parse("MyTest > m()", stackTraceOf(thrown));

        assertThat(failure.cause()).startsWith("java.util.concurrent.CompletionException");
        assertThat(failure.stackTrace()).contains("TestFailureParserTest");
    }

    @Test
    void traceWithNoFramesAtAllIsStillSummarised() {
        TestFailure failure = parse("MyTest > m()", "java.lang.IllegalStateException: no frames here");

        assertThat(failure.cause()).isEqualTo("java.lang.IllegalStateException: no frames here");
        assertThat(failure.origin()).isNull();
        assertThat(failure.causedBy()).isNull();
        assertThat(failure.stackTrace()).isEqualTo("java.lang.IllegalStateException: no frames here");
    }

    @Test
    void anEmptyOrNullTraceDoesNotThrow() {
        for (String trace : List.of("", "   ", "\n\n\n")) {
            assertThat(parse("MyTest > m()", trace).cause())
                    .as("trace %s", trace.replace("\n", "\\n"))
                    .isEqualTo("failed with no exception message");
        }
        assertThat(parse("MyTest > m()", null).cause()).isEqualTo("failed with no exception message");
    }

    @Test
    void nullTestNameDoesNotThrow() {
        assertThat(parse(null, "java.lang.IllegalStateException: boom").cause())
                .isEqualTo("java.lang.IllegalStateException: boom");
    }

    @Test
    void messageThatItselfLooksLikeAStackFrameDoesNotBreakParsing() {
        // A test asserting over captured trace text. The split happens at the embedded frame, which
        // is wrong in principle, but it must still produce a usable summary rather than throw.
        TestFailure failure = parse("MyTest > m()", """
                java.lang.AssertionError: expected the log to contain
                \tat com.example.Fake.frame(Fake.java:1)
                """);

        assertThat(failure.cause()).isEqualTo("java.lang.AssertionError: expected the log to contain");
        assertThat(failure.stackTrace()).contains("com.example.Fake.frame");
    }

    private static String stackTraceOf(Throwable thrown) {
        StringWriter writer = new StringWriter();
        thrown.printStackTrace(new java.io.PrintWriter(writer));
        return writer.toString();
    }
}
