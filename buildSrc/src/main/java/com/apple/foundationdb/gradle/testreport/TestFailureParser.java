/*
 * TestFailureParser.java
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Turns a raw stack trace dump into a {@link TestFailure}.
 *
 * <p>Everything here is a heuristic over text that a test framework happened to print, so it is
 * written to degrade rather than fail: input matching none of the patterns falls back to something
 * truthful but less specific. This runs inside a Gradle test listener, where a thrown exception
 * would fail the test task itself and obscure the very failure it was trying to report.
 */
public final class TestFailureParser {

    /**
     * Assertion messages sometimes carry ANSI colour escapes, which are line noise in a report.
     * Written as a regex escape rather than a literal so that no control character appears here.
     */
    private static final Pattern ANSI_ESCAPE = Pattern.compile("\\x1B\\[[0-9;]*m");

    /**
     * A Java stack frame line, e.g. {@code \tat com.example.Foo.bar(Foo.java:12)}. Within each
     * throwable of a trace, everything before the first frame is the exception class and its
     * (possibly multi-line) message.
     */
    private static final Pattern JAVA_FRAME = Pattern.compile("^[ \\t]+at [\\w$.@/]+\\(");

    /**
     * A frame from this repository, capturing the fully qualified member and the source location.
     * Tolerates the prefixes the JVM adds under a module path or a custom classloader, such as
     * {@code app//} and {@code java.base@21.0.9/}.
     */
    private static final Pattern REPO_FRAME = Pattern.compile(
            "^[ \\t]+at (?:app//)?(com\\.apple\\.foundationdb\\.[\\w$.]+)\\(([\\w$]+\\.java:\\d+)\\)");

    private static final Pattern CAUSED_BY = Pattern.compile("^([ \\t]*)Caused by: (.*)$");

    /**
     * A synthetic frame the yaml-tests framework puts on its {@code YamlExecutionError}, e.g.
     * {@code at YAML_FILE.config [explain: SCAN([IS T1])] (wrong-plan.yamsql:33)}. The "method" is a
     * free-form description that can itself contain parentheses and spaces, so the location is taken
     * from the last parenthesised group on the line.
     */
    private static final Pattern YAML_FRAME = Pattern.compile(
            "^[ \\t]+at YAML_FILE\\.(.*)\\(([^()\\s]+\\.yamsql):(\\d+)\\)\\s*$");

    /** The description the yaml framework gives the frames of an {@code include:} chain. */
    private static final String INCLUDE_FRAME = "include";

    /**
     * The location as the yaml framework writes it into its own messages, e.g.
     * {@code ‼️ plan mismatch at parent.yamsql:29 > child.yamsql:26:}, or {@code ‼️ Planner metrics have
     * changed for parent.yamsql:29 > child.yamsql:26}. This is the usual source: a YamlIntegrationTests
     * failure reaches the Gradle test listener as the bare assertion, without the wrappers that carry the
     * synthetic frames. A {@code file.yamsql:line} after "at" or "for" is unmistakable, so nothing else about the
     * message is relied on.
     */
    private static final Pattern MESSAGE_LOCATION = Pattern.compile(
            "\\b(?:at|for)\\s+(?:line\\s+)?((?:[^\\s>]+\\.yamsql:\\d+\\s+>\\s+)*[^\\s>]+\\.yamsql:\\d+)");

    /** Frames that exist only to re-wrap or re-throw somebody else's failure. */
    private static final List<String> RETHROWING_FRAMES = List.of(
            "FDBExceptions.wrapException",
            "FDBDatabase.mapAsyncToSyncException",
            "FDBDatabase.lambda$new$",
            "NativeFuture.marshalWhenDone",
            "async.AsyncUtil$");

    /**
     * Frames the JUnit platform contributes between the test method and the runner. Collapsing them
     * keeps the interesting part of a trace on screen.
     */
    private static final Pattern JUNIT_FRAMES = Pattern.compile(
            "(?s)(?<indent>\\s+)at java\\.base/jdk\\.internal\\.reflect\\.NativeMethodAccessorImpl\\.invoke0\\(Native Method\\)"
                    + "\\s+at java\\.base/jdk\\.internal\\.reflect\\.NativeMethodAccessorImpl\\.invoke\\(NativeMethodAccessorImpl\\.java:\\d+\\)"
                    + "\\s+at java\\.base/jdk\\.internal\\.reflect\\.DelegatingMethodAccessorImpl\\.invoke\\(DelegatingMethodAccessorImpl\\.java:\\d+\\)"
                    + "\\s+at java\\.base/java\\.lang\\.reflect\\.Method\\.invoke\\(Method\\.java:\\d+\\)"
                    + "\\s+at org\\.junit\\.platform\\.commons\\.util\\.ReflectionUtils\\.invokeMethod\\(ReflectionUtils\\.java:\\d+\\).*?"
                    + "(?=\\s+Suppressed:|\\s+Caused by:|$)");

    /** A displayed line long enough to be a payload rather than a summary is cut to this. */
    static final int MAX_LINE_LENGTH = 400;

    /**
     * How many message lines to keep. Generous, because consumers summarise further; the
     * untruncated text is always available in {@link TestFailure#stackTrace()}.
     */
    static final int MAX_MESSAGE_LINES = 40;

    private TestFailureParser() {
    }

    /**
     * Reduces a stack trace to its reportable parts.
     *
     * @param testName the test's full display name
     * @param taskPath the Gradle task that ran it
     * @param durationMillis how long it ran
     * @param rawStackTrace the trace as the test framework printed it; may be null or blank
     * @return a summary; never null, even for input matching none of the patterns
     */
    public static TestFailure parse(String testName,
                                    String taskPath,
                                    long durationMillis,
                                    String rawStackTrace) {
        String trace = stripAnsi(collapseJunitFrames(rawStackTrace == null ? "" : rawStackTrace));
        List<Section> sections = sections(trace);
        Section top = sections.get(0);

        String headline = top.header().isBlank() ? "failed with no exception message" : top.header().strip();
        List<String> remainder = trimBlankEnds(top.message());
        // Hamcrest and friends put the exception class on one line and the message on the following
        // ones. When that message is a single line, fold it in so short failures read as one line.
        if (headline.endsWith(":") && remainder.size() == 1) {
            headline = headline + " " + remainder.get(0).strip();
            remainder = List.of();
        }
        headline = cap(stripTrailingColon(headline));

        String causedBy = null;
        if (sections.size() > 1) {
            causedBy = stripTrailingColon(sections.get(sections.size() - 1).header().strip());
            // A `CompletionException: X` wrapping an `X` would otherwise say the same thing twice.
            if (headline.contains(causedBy)) {
                causedBy = null;
            }
        }

        List<String> message = deepestMessage(sections, remainder);
        String location = yamlLocation(sections, headline, causedBy, message);
        // For a yaml test the Java frames are the framework reporting the failure, never the place to
        // fix it, so the location takes the origin's place rather than sitting next to a red herring.
        String origin = location != null
                ? null
                : originFrame(String.join("\n", allFrames(sections)), testClassOf(testName));

        return new TestFailure(testName,
                taskPath,
                durationMillis,
                headline,
                causedBy == null ? null : cap(causedBy),
                origin,
                location,
                boundMessage(message),
                trace.strip());
    }

    /**
     * One throwable in a printed cause chain: its header line, the rest of its message, and its
     * frames (including any {@code Suppressed:} blocks, which stay with the throwable they belong to).
     */
    private record Section(String header, List<String> message, List<String> frames) {
    }

    /**
     * Splits a trace into the throwables of its primary cause chain, outermost first.
     *
     * <p>Only {@code Caused by:} lines at the smallest indentation start a new section. Copies nested
     * inside a {@code Suppressed:} block are indented further, and belong to the chain of whatever
     * was suppressed rather than to the one that failed the test.
     */
    private static List<Section> sections(String trace) {
        List<String> lines = trimBlankEnds(trace.lines().toList());
        if (lines.isEmpty()) {
            return List.of(new Section("", List.of(), List.of()));
        }
        int minIndent = Integer.MAX_VALUE;
        for (String line : lines) {
            Matcher match = CAUSED_BY.matcher(line);
            if (match.matches()) {
                minIndent = Math.min(minIndent, match.group(1).length());
            }
        }
        List<Integer> starts = new ArrayList<>(List.of(0));
        for (int i = 1; i < lines.size(); i++) {
            Matcher match = CAUSED_BY.matcher(lines.get(i));
            if (match.matches() && match.group(1).length() == minIndent) {
                starts.add(i);
            }
        }
        List<Section> sections = new ArrayList<>();
        for (int s = 0; s < starts.size(); s++) {
            int from = starts.get(s);
            int to = s + 1 < starts.size() ? starts.get(s + 1) : lines.size();
            Matcher causedBy = CAUSED_BY.matcher(lines.get(from));
            String header = s > 0 && causedBy.matches() ? causedBy.group(2) : lines.get(from);
            List<String> body = lines.subList(from + 1, to);
            int firstFrame = 0;
            while (firstFrame < body.size() && !isFrame(body.get(firstFrame))) {
                firstFrame++;
            }
            sections.add(new Section(header,
                    List.copyOf(body.subList(0, firstFrame)),
                    List.copyOf(body.subList(firstFrame, body.size()))));
        }
        return sections;
    }

    private static boolean isFrame(String line) {
        return JAVA_FRAME.matcher(line).find() || YAML_FRAME.matcher(line).matches();
    }

    /**
     * The message worth showing: that of the deepest throwable which has one. Wrappers typically
     * carry a one-line message around a cause whose message is the detail, such as an assertion's
     * expected/actual comparison; if nothing in the chain has more to say, the top-level remainder.
     */
    private static List<String> deepestMessage(List<Section> sections, List<String> topRemainder) {
        for (int i = sections.size() - 1; i > 0; i--) {
            List<String> message = trimBlankEnds(sections.get(i).message());
            if (!message.isEmpty()) {
                return message;
            }
        }
        return topRemainder;
    }

    private static List<String> allFrames(List<Section> sections) {
        List<String> frames = new ArrayList<>();
        for (Section section : sections) {
            frames.addAll(section.frames());
        }
        return frames;
    }

    /**
     * Where a yaml test failed, as {@code file.yamsql:line}, or null if this is not a yaml failure.
     *
     * <p>There are two shapes. Most often, as a YamlIntegrationTests failure reaches the Gradle
     * listener, the trace is the bare assertion and the location is only in its message, which the
     * framework writes as {@code ... at file.yamsql:line} (or {@code for}). When the
     * {@code YamlExecutionError} wrappers survive (as they do when YamlRunner is called directly), their
     * stack is replaced with synthetic {@code YAML_FILE} frames naming the file and line. Those usually come
     * in several: the outer error points at the {@code query:} line, a more deeply nested one at the
     * {@code explain:} or {@code result:} line that actually disagreed. The innermost frame of the deepest is
     * the line a reader has to edit, and later frames named {@code include} give the chain of files that
     * pulled it in. Frames win when present, being structured; otherwise the message is used.
     */
    static String yamlLocation(List<Section> sections, String headline, String causedBy,
                               List<String> message) {
        for (int i = sections.size() - 1; i >= 0; i--) {
            String primary = null;
            List<String> includedFrom = new ArrayList<>();
            for (String frame : sections.get(i).frames()) {
                Matcher match = YAML_FRAME.matcher(frame);
                if (!match.matches()) {
                    continue;
                }
                String where = match.group(2) + ":" + match.group(3);
                if (primary == null) {
                    // The innermost frame is the location, whatever it is called: for a broken `include:` line
                    // it is itself named `include`.
                    primary = where;
                } else if (INCLUDE_FRAME.equals(match.group(1).strip())
                        && !where.equals(primary) && !includedFrom.contains(where)) {
                    includedFrom.add(where);
                }
            }
            if (primary != null) {
                return describeLocation(primary, includedFrom);
            }
        }
        List<String> texts = new ArrayList<>();
        texts.add(causedBy);
        texts.add(headline);
        texts.addAll(message);
        for (String text : texts) {
            Matcher match = text == null ? null : MESSAGE_LOCATION.matcher(text);
            if (match != null && match.find()) {
                // The framework writes include chains outermost first: `parent:12 > child:41`.
                List<String> chain = new ArrayList<>(List.of(match.group(1).split(" > ")));
                String innermost = chain.remove(chain.size() - 1);
                Collections.reverse(chain);
                return describeLocation(innermost, chain);
            }
        }
        return null;
    }

    private static String describeLocation(String where, List<String> includedFrom) {
        return includedFrom.isEmpty()
                ? where
                : where + " (included from " + String.join(", from ", includedFrom) + ")";
    }

    /**
     * The name a frame from the failing test itself would carry. Nested test classes display as
     * {@code OuterTest$Nested} but their frames name the outer class, so the name is cut at the
     * {@code $}.
     */
    static String testClassOf(String testName) {
        if (testName == null) {
            return "";
        }
        int separator = testName.indexOf(" > ");
        String topLevel = separator < 0 ? testName : testName.substring(0, separator);
        int nested = topLevel.indexOf('$');
        return nested < 0 ? topLevel : topLevel.substring(0, nested);
    }

    /**
     * The single frame most likely to point at the cause: the failing test's own frame if it
     * appears, else the topmost frame from this repository that is not merely re-throwing (that
     * being the throw site), else whatever is on top.
     */
    static String originFrame(String frames, String testClass) {
        List<String[]> repoFrames = new ArrayList<>();
        for (String line : frames.lines().toList()) {
            Matcher match = REPO_FRAME.matcher(line);
            if (match.find()) {
                repoFrames.add(new String[] {match.group(1), match.group(2)});
            }
        }
        if (repoFrames.isEmpty()) {
            // Nothing from this repository in the trace, so the top frame is the best answer going.
            return frames.lines()
                    .map(String::strip)
                    .filter(line -> !line.isEmpty())
                    .findFirst()
                    .map(line -> line.replaceFirst("^at ", ""))
                    .orElse(null);
        }
        String[] chosen = repoFrames.stream()
                .filter(frame -> isOwnedBy(frame[0], testClass))
                .findFirst()
                .or(() -> repoFrames.stream().filter(frame -> !isRethrowing(frame[0])).findFirst())
                .orElse(repoFrames.get(0));
        return simpleMember(chosen[0]) + "(" + chosen[1] + ")";
    }

    private static boolean isOwnedBy(String member, String testClass) {
        if (testClass == null || testClass.isEmpty()) {
            return false;
        }
        String owner = simpleMember(member).split("\\.")[0];
        return owner.equals(testClass) || owner.startsWith(testClass + "$");
    }

    private static boolean isRethrowing(String member) {
        return RETHROWING_FRAMES.stream().anyMatch(member::contains);
    }

    /** {@code com.apple.foundationdb.record.Foo$Bar.baz} becomes {@code Foo$Bar.baz}. */
    static String simpleMember(String fullyQualifiedMember) {
        String[] parts = fullyQualifiedMember.split("\\.");
        return parts.length <= 2
                ? fullyQualifiedMember
                : parts[parts.length - 2] + "." + parts[parts.length - 1];
    }

    static String stripAnsi(String text) {
        return ANSI_ESCAPE.matcher(text).replaceAll("");
    }

    static String collapseJunitFrames(String trace) {
        return JUNIT_FRAMES.matcher(trace).replaceAll("\n${indent}... junit stack ...");
    }

    static String cap(String line) {
        return line.length() <= MAX_LINE_LENGTH ? line : line.substring(0, MAX_LINE_LENGTH) + " ...";
    }

    private static List<String> boundMessage(List<String> lines) {
        List<String> trimmed = trimBlankEnds(lines);
        List<String> bounded = new ArrayList<>();
        for (String line : trimmed.subList(0, Math.min(trimmed.size(), MAX_MESSAGE_LINES))) {
            bounded.add(cap(line));
        }
        if (trimmed.size() > MAX_MESSAGE_LINES) {
            bounded.add("... (" + (trimmed.size() - MAX_MESSAGE_LINES)
                    + " more lines, see the full stack trace)");
        }
        return bounded;
    }

    private static String stripTrailingColon(String line) {
        return line.endsWith(":") ? line.substring(0, line.length() - 1) : line;
    }

    /** Drops blank lines at either end, keeping any inside: those are usually deliberate layout. */
    private static List<String> trimBlankEnds(List<String> lines) {
        int from = 0;
        int to = lines.size();
        while (from < to && lines.get(from).isBlank()) {
            from++;
        }
        while (to > from && lines.get(to - 1).isBlank()) {
            to--;
        }
        return List.copyOf(lines.subList(from, to));
    }
}
