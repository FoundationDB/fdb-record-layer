/*
 * SemanticVersionAutoQATest.java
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

package com.apple.foundationdb.relational.yamltests.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class SemanticVersionAutoQATest {

    @ParameterizedTest
    @ValueSource(strings = {"4.0.559.0", "3", "!min_version", "!current_version", "!max_version"})
    void toStringRoundTripsNonSnapshot(String rawVersion) {
        // toString of a non-SNAPSHOT or special version gives back the parsed text, and parses to an equal version
        final SemanticVersion version = SemanticVersion.parse(rawVersion);
        assertEquals(rawVersion, version.toString());
        assertEquals(version, SemanticVersion.parse(version.toString()));
    }

    @Test
    void toStringRoundTripsSnapshot() {
        // BUG AQA-95: SemanticVersion.toString appends the prerelease List with List.toString, giving "X-[SNAPSHOT]".
        // Spec: SemanticVersion class javadoc ("an optional -SNAPSHOT at the end") and parse javadoc example
        // "4.0.560.0-SNAPSHOT"; ExternalServer compares the server version with getVersion().toString().
        // toString of a SNAPSHOT version must give back the version text (ExternalServer compares it to the server's version)
        final String rawVersion = "4.0.560.0-SNAPSHOT";
        assertEquals(rawVersion, SemanticVersion.parse(rawVersion).toString());
    }

    @Test
    void overflowingComponentIsRejectedWithIllegalArgument() {
        // a component that does not fit in an int is rejected with an IllegalArgumentException, not a different error
        assertThrows(IllegalArgumentException.class, () -> SemanticVersion.parse("4.0.99999999999.0"));
    }
}
