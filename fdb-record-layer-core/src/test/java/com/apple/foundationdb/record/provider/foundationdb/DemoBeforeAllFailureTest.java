/*
 * DemoBeforeAllFailureTest.java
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

package com.apple.foundationdb.record.provider.foundationdb;

import com.apple.foundationdb.record.RecordCoreException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * DO NOT MERGE. The class fails before any of its tests run, on purpose.
 *
 * <p>A failure in {@code @BeforeAll} belongs to the class rather than to any test, so it takes a different path
 * through the Gradle test listener than every failure in {@link DemoFailureShapesTest}. This is here to see what
 * the job summary shows for it.
 */
class DemoBeforeAllFailureTest {

    @BeforeAll
    static void setUpFailsBeforeAnyTestRuns() {
        throw new RecordCoreException("Could not set up the shared fixture")
                .addLogInfo("fixture", "demo");
    }

    @Test
    void testInAClassWhoseSetUpFailedNeverRuns() {
        assertThat(true).isTrue();
    }
}
