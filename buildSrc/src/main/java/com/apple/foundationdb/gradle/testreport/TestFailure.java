/*
 * TestFailure.java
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

import java.util.List;

/**
 * One failed test, reduced to the parts a reader actually needs.
 *
 * <p>The whole point of this type is that a raw stack trace answers "what happened" only after you
 * have read forty lines of it. {@link #cause()} and {@link #origin()} answer it on one line each,
 * and {@link #messageLines()} carries the assertion detail (an expected/actual diff, say) without
 * the frames. {@link #stackTrace()} keeps the original for when none of that is enough.
 *
 * @param testName the full display name, e.g. {@code MyTest > someCase() > [1] EMBEDDED}
 * @param taskPath the Gradle task that ran it, e.g. {@code :yaml-tests:quickTest}
 * @param durationMillis how long the test ran before failing
 * @param cause the exception class and, where it is short enough to be useful, its message
 * @param causedBy the deepest cause in the chain, or null when there is none worth showing
 * @param origin the frame from this repository most likely to be the throw site, or null
 * @param location for a yaml test, the {@code .yamsql} file and line that failed, e.g.
 *     {@code child.yamsql:26 (included from parent.yamsql:29)}; null for anything else
 * @param messageLines the exception message, split into lines, without the frames
 * @param stackTrace the full trace, junit frames collapsed and ANSI escapes stripped
 */
public record TestFailure(String testName,
                          String taskPath,
                          long durationMillis,
                          String cause,
                          String causedBy,
                          String origin,
                          String location,
                          List<String> messageLines,
                          String stackTrace) {

    public TestFailure {
        messageLines = messageLines == null ? List.of() : List.copyOf(messageLines);
    }
}
