/*
 * TestReportWriterTest.java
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

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link TestReportWriter}.
 *
 * <p>The JSON Lines assertions are an on-disk contract for tools that read the results, notably
 * {@code scripts/run_tests.py}; if a field is renamed here, the digest silently stops reporting it,
 * and these tests are what should catch it.
 */
class TestReportWriterTest {

    @TempDir
    Path reports;

    private TestFailure failure(String name, String cause, List<String> message, String trace) {
        return new TestFailure(name, ":a:test", 712L, cause, null, "Foo.bar(Foo.java:1)", null,
                message, trace);
    }

    @Test
    void theCauseAndOriginAreVisibleAndOnlyTheFramesAreFolded() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(failure("MyTest > m()", "java.lang.AssertionError: nope",
                List.of("expected: 1", "actual:   2"), """
                java.lang.AssertionError: nope
                \tat Foo
                """));

        String markdown = Files.readString(reports.resolve("test-failures.md"));
        String beforeTheFold = markdown.substring(0, markdown.indexOf("<details>"));
        assertThat(beforeTheFold)
                .contains("### ❌ MyTest > m()")
                .contains("**Cause:** `java.lang.AssertionError: nope`")
                .contains("**Origin:** `Foo.bar(Foo.java:1)`")
                .contains("expected: 1");
        assertThat(markdown).contains("<summary>Full stack trace</summary>");
    }

    @Test
    void messageContainingAFenceGetsAWiderFence() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(failure("MyTest > m()", "boom",
                List.of("```", "SELECT 1", "```"), "trace"));

        String markdown = Files.readString(reports.resolve("test-failures.md"));
        assertThat(markdown).contains("""
                ````
                ```
                SELECT 1
                ```
                ````
                """);
    }

    @Test
    void plainTextIsWrappedInInlineCode() {
        assertThat(TestReportWriter.inlineCode("plain")).isEqualTo("`plain`");
    }

    @Test
    void textContainingBackticksGetsALongerDelimiterSoThatItStaysInlineCode() {
        // Left raw, a message like this renders its `<b>` as HTML and its backticks as formatting. Markdown
        // allows a code span to be delimited by a run of backticks longer than any run inside it.
        assertThat(TestReportWriter.inlineCode("a `quoted` thing")).isEqualTo("``a `quoted` thing``");
        assertThat(TestReportWriter.inlineCode("a ``double`` thing")).isEqualTo("```a ``double`` thing```");
    }

    @Test
    void textStartingOrEndingWithABacktickIsPaddedSoTheDelimiterIsNotMerged() {
        assertThat(TestReportWriter.inlineCode("`both`")).isEqualTo("`` `both` ``");
        assertThat(TestReportWriter.inlineCode("ends with `")).isEqualTo("`` ends with ` ``");
    }

    @Test
    void causeContainingBackticksAndHtmlIsRenderedAsCodeInTheMarkdown() {
        String markdown = TestReportWriter.toMarkdown(new TestFailure("MyTest > m()", ":a:test", 1L,
                "java.lang.AssertionError: with <b>html</b> and `ticks`", null, null, null, List.of(), ""));

        assertThat(markdown)
                .contains("**Cause:** `` java.lang.AssertionError: with <b>html</b> and `ticks` ``");
    }

    @Test
    void theFailuresFileGetsATitleOnceAndOnlyWhenThereIsAFailure() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        assertThat(reports.resolve("test-failures.md")).doesNotExist();

        report.recordFailure(failure("A > a()", "x", List.of(), "t"));
        report.recordFailure(failure("B > b()", "y", List.of(), "t"));

        String markdown = Files.readString(reports.resolve("test-failures.md"));
        assertThat(markdown.split("# Test failures", -1)).hasSize(2);
    }

    @Test
    void theSummaryTableHeaderIsWrittenOnceWithFailSkipPassColumns() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.initialise();
        report.recordTask(":yaml-tests:quickTest", 1003, 2, 1, 184000L);

        List<String> lines = Files.readAllLines(reports.resolve("test-summary.md"));
        assertThat(lines).hasSize(3);
        assertThat(lines.get(0)).isEqualTo("|Test run|❌|⚠️|✅|time|");
        // Columns are failed, skipped, passed, matching the table CI has always published. Counts
        // are plain; only the duration is grouped.
        assertThat(lines.get(2)).isEqualTo("|:yaml-tests:quickTest|1|2|1003|184,000ms|");
    }

    @Test
    void failuresAreWrittenAsOneJsonObjectPerLine() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(new TestFailure("MyTest > m()", ":a:test", 712L,
                "java.lang.AssertionError: nope", "java.io.IOException: underlying",
                "Foo.bar(Foo.java:1)", null, List.of("expected: 1"), "the full trace"));

        JsonObject record = onlyJsonRecord();
        assertThat(record.get("kind").getAsString()).isEqualTo("failure");
        assertThat(record.get("test").getAsString()).isEqualTo("MyTest > m()");
        assertThat(record.get("task").getAsString()).isEqualTo(":a:test");
        assertThat(record.get("durationMillis").getAsLong()).isEqualTo(712L);
        assertThat(record.get("cause").getAsString()).isEqualTo("java.lang.AssertionError: nope");
        assertThat(record.get("causedBy").getAsString()).isEqualTo("java.io.IOException: underlying");
        assertThat(record.get("origin").getAsString()).isEqualTo("Foo.bar(Foo.java:1)");
        assertThat(record.getAsJsonArray("message")).hasSize(1);
        // The trace is deliberately absent: it lives in the markdown, and including it here would
        // multiply the file size for data no tool reads.
        assertThat(record.has("stackTrace")).isFalse();
    }

    @Test
    void anAbsentCauseChainIsExplicitlyNullRatherThanMissing() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(failure("MyTest > m()", "boom", List.of(), "t"));

        JsonObject record = onlyJsonRecord();
        assertThat(record.has("causedBy")).isTrue();
        assertThat(record.get("causedBy").isJsonNull()).isTrue();
        assertThat(record.has("location")).isTrue();
        assertThat(record.get("location").isJsonNull()).isTrue();
    }

    @Test
    void yamlLocationIsTheFirstFieldAndIsInTheJson() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(new TestFailure("YamlIntegrationTests > wrongPlan()", ":yaml-tests:test", 5L,
                "YamlExecutionError: boom", "AssertionFailedError: ‼️ plan mismatch at wrong-plan.yamsql:33",
                null, "wrong-plan.yamsql:33", List.of("↪ expected plan :"), "trace"));

        String markdown = Files.readString(reports.resolve("test-failures.md"));
        String block = markdown.substring(markdown.indexOf("### ❌"));
        String fields = block.substring(block.indexOf("\n\n") + 2);
        // The closing delimiter sits on the last line so there is no trailing newline: this is a
        // prefix, ending part-way through the `**Cause:**` line.
        assertThat(fields).startsWith("""
                **Location:** `wrong-plan.yamsql:33`
                **Cause:**""");
        assertThat(markdown).doesNotContain("**Origin:**");
        assertThat(onlyJsonRecord().get("location").getAsString()).isEqualTo("wrong-plan.yamsql:33");
    }

    @Test
    void taskTotalsAreWrittenAsTheirOwnRecordKind() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordTask(":m:test", 128, 1, 3, 9000L);

        JsonObject record = onlyJsonRecord();
        assertThat(record.get("kind").getAsString()).isEqualTo("task");
        assertThat(record.get("task").getAsString()).isEqualTo(":m:test");
        assertThat(record.get("passed").getAsInt()).isEqualTo(128);
        assertThat(record.get("skipped").getAsInt()).isEqualTo(1);
        assertThat(record.get("failed").getAsInt()).isEqualTo(3);
        assertThat(record.get("durationMillis").getAsLong()).isEqualTo(9000L);
    }

    @Test
    void jsonIsWrittenWithoutHtmlEscaping() throws IOException {
        // Every test name contains ` > `; HTML-escaped, it would appear as a Unicode escape sequence.
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(failure("MyTest > m()", "expected: <1> but was: <2>", List.of(), "t"));

        String line = Files.readAllLines(reports.resolve("test-results.jsonl")).get(0);
        assertThat(line).contains("\"test\":\"MyTest > m()\"").contains("<1>").doesNotContain("\\u003");
    }

    @Test
    void textWithNewlinesAndQuotesStaysOnOneJsonLine() throws IOException {
        // The reason the machine-readable format is JSON Lines: one record must never span lines,
        // whatever an assertion message contains.
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(failure("MyTest > m()", "said \"hi\"\nthen left\ttabbed",
                List.of("a\nb"), "trace"));

        List<String> lines = Files.readAllLines(reports.resolve("test-results.jsonl"));
        assertThat(lines).hasSize(1);
        assertThat(JsonParser.parseString(lines.get(0)).getAsJsonObject()
                .get("cause").getAsString()).isEqualTo("said \"hi\"\nthen left\ttabbed");
    }

    @Test
    void recordsAccumulateInOrderAcrossManyEvents() throws IOException {
        TestReportWriter report = new TestReportWriter(reports);
        report.initialise();
        report.recordFailure(failure("A > a()", "x", List.of(), "t"));
        report.recordFailure(failure("B > b()", "y", List.of(), "t"));
        report.recordTask(":m:test", 1, 0, 2, 5L);

        List<String> lines = Files.readAllLines(reports.resolve("test-results.jsonl"));
        assertThat(lines).hasSize(3);
        assertThat(kindsOf(lines)).containsExactly("failure", "failure", "task");
    }

    @Test
    void markdownIsProducedForAFailureWithNoMessageAndNoTrace() {
        // The parser can legitimately produce both empty; the renderer must not emit a stray fence.
        String markdown = TestReportWriter.toMarkdown(
                new TestFailure("MyTest > m()", ":a:test", 1L, "boom", null, null, null, List.of(), ""));

        assertThat(markdown).doesNotContain("```").doesNotContain("<details>");
        // The duration is part of the heading, not a field of its own.
        assertThat(markdown)
                .contains("### ❌ MyTest > m() (1ms)")
                .contains("**Cause:** `boom`")
                .doesNotContain("**Duration:**");
    }

    @Test
    void longMessagesAreCutInTheMarkdownButTheTraceStaysWhole() {
        List<String> message = new java.util.ArrayList<>();
        for (int i = 0; i < 30; i++) {
            message.add("line " + i);
        }
        String markdown = TestReportWriter.toMarkdown(new TestFailure("MyTest > m()", ":a:test", 1L,
                "boom", null, null, null, message, "every single frame"));

        assertThat(markdown).contains("line 11").doesNotContain("line 12");
        assertThat(markdown).contains("... (18 more lines, see the full stack trace)");
        assertThat(markdown).contains("every single frame");
    }

    private JsonObject onlyJsonRecord() throws IOException {
        List<String> lines = Files.readAllLines(reports.resolve("test-results.jsonl"));
        assertThat(lines).hasSize(1);
        return JsonParser.parseString(lines.get(0)).getAsJsonObject();
    }

    private static List<String> kindsOf(List<String> jsonLines) {
        return jsonLines.stream()
                .map(line -> JsonParser.parseString(line).getAsJsonObject().get("kind").getAsString())
                .toList();
    }
}
