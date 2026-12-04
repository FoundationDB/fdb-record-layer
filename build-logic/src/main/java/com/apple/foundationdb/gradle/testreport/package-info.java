/*
 * package-info.java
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

/**
 * The reports a test run leaves behind in {@code .out/reports}.
 *
 * <p>This lives in {@code build-logic} rather than in {@code gradle/testing.gradle} for one reason:
 * turning a stack trace into "what failed, and where" is a pile of heuristics over text, and
 * heuristics need tests. The Gradle test listener is a few lines of adapter over
 * {@link com.apple.foundationdb.gradle.testreport.TestFailureParser} and
 * {@link com.apple.foundationdb.gradle.testreport.TestReportWriter}.
 *
 * <p>Two audiences are served from one parsed model: markdown for people and for the CI job
 * summary, and JSON Lines for tools, so that no tool ever has to parse a report meant for humans.
 */
package com.apple.foundationdb.gradle.testreport;
