/*
 * TestReportWriter.java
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

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;

/**
 * Writes the test reports that a build run leaves behind in {@code .out/reports}.
 *
 * <p>Two audiences, two formats, one source of truth:
 *
 * <ul>
 *     <li>{@code test-summary.md} and {@code test-failures.md} are for people. CI publishes them
 *         into the job summary, and they are human-readable.</li>
 *     <li>{@code test-results.jsonl} is for tools. It exists so that nothing downstream has to
 *         parse the markdown: {@code scripts/run_tests.py} reads this instead.</li>
 * </ul>
 *
 * <p>All three are append-only, one line or one block per event, because several Gradle test tasks
 * can be running concurrently and a format needing a rewrite (a JSON array, say) could not survive
 * that. JSON Lines is used rather than JSON for exactly this reason.
 *
 * <p>Nothing here throws a checked exception at the caller: this is driven from a Gradle test
 * listener, where failing would break the build for a reporting problem.
 */
public final class TestReportWriter {

    // HTML escaping is Gson's default, and would write the `>` in every test name (and any `<` or `=`
    // in a message) as a Unicode escape sequence: valid JSON, but this file is meant to be legible to
    // a person reading it as much as to a tool.
    private static final Gson GSON = new GsonBuilder().serializeNulls().disableHtmlEscaping().create();

    /** How many message lines the markdown shows before deferring to the folded stack trace. */
    private static final int MARKDOWN_MESSAGE_LINES = 12;

    private final Path reportsDirectory;
    private final Path summaryMarkdown;
    private final Path failuresMarkdown;
    private final Path resultsJsonl;

    public TestReportWriter(Path reportsDirectory) {
        this.reportsDirectory = reportsDirectory;
        this.summaryMarkdown = reportsDirectory.resolve("test-summary.md");
        this.failuresMarkdown = reportsDirectory.resolve("test-failures.md");
        this.resultsJsonl = reportsDirectory.resolve("test-results.jsonl");
    }

    /** Creates the reports directory and the summary table header, if they are not there already. */
    public void initialise() {
        try {
            Files.createDirectories(reportsDirectory);
        } catch (IOException e) {
            throw new UncheckedIOException("could not create " + reportsDirectory, e);
        }
        // Concurrent test tasks can both find the file missing; a duplicated header is untidy but
        // harmless, whereas locking here would serialize the whole build.
        if (!Files.exists(summaryMarkdown)) {
            append(summaryMarkdown, "|Test run|❌|⚠️|✅|time|\n|-|-|-|-|-|\n");
        }
    }

    /** Records one failed test, in both the human and the machine format. */
    public void recordFailure(TestFailure failure) {
        if (!Files.exists(failuresMarkdown)) {
            append(failuresMarkdown, "# Test failures\n\n");
        }
        append(failuresMarkdown, toMarkdown(failure));
        appendJson(new FailureRecord(failure));
    }

    /** Records the totals for one finished test task. */
    public void recordTask(String taskPath, int passed, int skipped, int failed, long durationMillis) {
        append(summaryMarkdown, String.format(Locale.ROOT, "|%s|%d|%d|%d|%s|%n",
                taskPath, failed, skipped, passed, thousands(durationMillis) + "ms"));
        appendJson(new TaskRecord(taskPath, passed, skipped, failed, durationMillis));
    }

    /**
     * Renders one failure as markdown: a heading, the cause and origin in plain view, the exception
     * message fenced, and the full stack trace folded away.
     *
     * <p>The split is deliberate. Putting the cause behind the fold, as this report used to, means a
     * reader has to expand every block to learn anything, and a tool has to parse a stack trace.
     */
    static String toMarkdown(TestFailure failure) {
        StringBuilder markdown = new StringBuilder();
        markdown.append("### ❌ ").append(failure.testName());
        markdown.append(" (").append(thousands(failure.durationMillis())).append("ms)").append("\n\n");
        // For a yaml test the file and line is the single most useful fact, so it comes first.
        if (failure.location() != null) {
            markdown.append("**Location:** ").append(inlineCode(failure.location())).append('\n');
        }
        markdown.append("**Cause:** ").append(inlineCode(failure.cause())).append('\n');
        if (failure.causedBy() != null) {
            markdown.append("**Caused by:** ").append(inlineCode(failure.causedBy())).append('\n');
        }
        if (failure.origin() != null) {
            markdown.append("**Origin:** ").append(inlineCode(failure.origin())).append('\n');
        }

        List<String> message = failure.messageLines();
        if (!message.isEmpty()) {
            List<String> shown = message.subList(0, Math.min(message.size(), MARKDOWN_MESSAGE_LINES));
            String text = String.join("\n", shown);
            if (message.size() > shown.size()) {
                text += "\n... (" + (message.size() - shown.size())
                        + " more lines, see the full stack trace)";
            }
            String fence = fenceFor(text);
            markdown.append('\n').append(fence).append('\n').append(text).append('\n')
                    .append(fence).append('\n');
        }

        if (!failure.stackTrace().isEmpty()) {
            // The blank line after </summary> is required for the fence to render inside the fold.
            markdown.append("\n<details>\n<summary>Full stack trace</summary>\n\n");
            String fence = fenceFor(failure.stackTrace());
            markdown.append(fence).append('\n').append(failure.stackTrace()).append('\n')
                    .append(fence).append("\n\n");
            markdown.append("</details>\n");
        }
        return markdown.append('\n').toString();
    }

    /**
     * A code fence long enough to enclose {@code content} without the content closing it early.
     *
     * <p>Assertion messages can legitimately contain a fence: anything asserting over markdown, or
     * echoing a fixture that does. A three-backtick fence would then end mid-message, mangling the
     * rendered output and truncating the message for anything reading it back.
     */
    static String fenceFor(String content) {
        StringBuilder fence = new StringBuilder("```");
        while (content.contains(fence)) {
            fence.append('`');
        }
        return fence.toString();
    }

    /**
     * Wraps text as markdown inline code, which is what stops characters such as {@code <b>} or {@code &}
     * in an exception message from being rendered as HTML.
     *
     * <p>Markdown lets a code span be delimited by a run of backticks longer than any run inside it, so
     * text containing backticks (which this repository's messages sometimes do) gets a longer delimiter
     * rather than being left raw. When the text itself starts or ends with a backtick, it is padded with a
     * space, which markdown strips, so that the delimiter and the text are not read as one run.
     */
    static String inlineCode(String text) {
        int longestRun = 0;
        int currentRun = 0;
        for (int i = 0; i < text.length(); i++) {
            currentRun = text.charAt(i) == '`' ? currentRun + 1 : 0;
            longestRun = Math.max(longestRun, currentRun);
        }
        String delimiter = "`".repeat(longestRun + 1);
        boolean needsPadding = text.startsWith("`") || text.endsWith("`");
        return needsPadding ? delimiter + " " + text + " " + delimiter : delimiter + text + delimiter;
    }

    static String thousands(long value) {
        return String.format(Locale.ROOT, "%,d", value);
    }

    private void appendJson(Object record) {
        append(resultsJsonl, GSON.toJson(record) + "\n");
    }

    private static void append(Path file, String text) {
        try {
            Files.writeString(file, text, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("could not append to " + file, e);
        }
    }

    /**
     * The JSON shape of a failure. Declared separately from {@link TestFailure} so that the on-disk
     * contract that tools such as {@code scripts/run_tests.py} depend on is visible in one place,
     * and so that the full stack trace is left out: it belongs in the markdown, and including it
     * here would multiply the file size for data no tool needs.
     */
    private record FailureRecord(String kind,
                                 String test,
                                 String task,
                                 long durationMillis,
                                 String location,
                                 String cause,
                                 String causedBy,
                                 String origin,
                                 List<String> message) {
        FailureRecord(TestFailure failure) {
            this("failure",
                    failure.testName(),
                    failure.taskPath(),
                    failure.durationMillis(),
                    failure.location(),
                    failure.cause(),
                    failure.causedBy(),
                    failure.origin(),
                    failure.messageLines());
        }
    }

    /** The JSON shape of a finished test task. */
    private record TaskRecord(String kind,
                              String task,
                              int passed,
                              int skipped,
                              int failed,
                              long durationMillis) {
        TaskRecord(String task, int passed, int skipped, int failed, long durationMillis) {
            this("task", task, passed, skipped, failed, durationMillis);
        }
    }
}
