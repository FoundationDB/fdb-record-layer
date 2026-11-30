/*
 * DemoFailureShapesTest.java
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

import com.apple.foundationdb.FDBException;
import com.apple.foundationdb.record.RecordCoreException;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * DO NOT MERGE. Almost every test in this class fails on purpose.
 *
 * <p>This exists to see, in a real CI run, what each of the shapes of failure that the Gradle test listener has to
 * report looks like in the job summary: one-line and multi-line messages from different assertion libraries,
 * exceptions with and without messages, cause chains, very long messages, characters that are special in markdown,
 * parameterized and nested tests, and so on. Each test is named for the shape it produces.
 *
 * <p>It deliberately mixes assertion libraries, because they format their messages differently, even though new
 * tests should use AssertJ.
 */
class DemoFailureShapesTest {

    @Test
    void passingTestSoThatTheSummaryHasPassesToo() {
        assertThat(1 + 1).isEqualTo(2);
    }

    @Test
    void skippedTestSoThatTheSummaryHasSkipsToo() {
        assumeTrue(false, "skipped on purpose");
    }

    @Test
    void junitAssertEqualsFailsWithAOneLineMessage() {
        assertEquals(1, 2);
    }

    @Test
    void assertjIsEqualToFailsWithAMultiLineMessage() {
        assertThat(List.of("alpha", "beta", "gamma")).containsExactly("alpha", "gamma", "beta");
    }

    @Test
    void hamcrestFailsWithTheClassOnOneLineAndTheComparisonOnTheNextTwo() {
        org.hamcrest.MatcherAssert.assertThat(List.of(1, 2, 3, 4), hasSize(1));
    }

    @Test
    void assertjFailFailsWithAJavaLangAssertionError() {
        fail("failing with AssertJ's fail, which throws a plain java.lang.AssertionError");
    }

    @Test
    void uncheckedExceptionWithNoMessageFails() {
        throw new IllegalStateException();
    }

    @Test
    void nullPointerExceptionInTestCodeFails() {
        final String nothing = List.<String>of().stream().findFirst().orElse(null);
        assertThat(nothing.length()).isPositive();
    }

    @Test
    void recordCoreExceptionWithLogInfoFails() {
        throw new RecordCoreException("Found corrupt record")
                .addLogInfo("primary_key", "[1, 2, 3]")
                .addLogInfo("record_type", "DemoRecord");
    }

    @Test
    void completionExceptionWrappingARecordCoreExceptionFails() {
        // join() is deliberate: this is what a test that forgets to unwrap an async failure looks like.
        CompletableFuture.supplyAsync(() -> {
            throw new RecordCoreException("Async work failed").addLogInfo("stage", "second");
        }).join();
    }

    @Test
    void wrappedFdbExceptionRethrownThroughFdbExceptionsFails() {
        // FDBExceptions.wrapException is the frame that sits on top of nearly every FDB failure in this repository,
        // and is never where the problem is.
        throw FDBExceptions.wrapException(new FDBException("transaction_too_old", 1007));
    }

    @Test
    void assertThrowsWithTheWrongExceptionTypeFailsWithACause() {
        assertThrows(IllegalStateException.class, () -> {
            throw new IllegalArgumentException("this is not the type that was expected");
        });
    }

    @Test
    void assertThrowsWhenNothingIsThrownFails() {
        assertThrows(IllegalStateException.class, () -> { });
    }

    @Test
    void singleLineMessageOfThreeThousandCharactersFails() {
        fail("did not expect " + "q".repeat(3000));
    }

    @Test
    void messageOfSixtyLinesFails() {
        fail(IntStream.range(0, 60)
                .mapToObj(i -> "line " + i + " of a message that is much too long to show in full")
                .collect(Collectors.joining("\n", "a long message follows:\n", "")));
    }

    @Test
    void messageContainingAMarkdownCodeFenceFails() {
        fail("""
                expected this SQL to be formatted:
                ```
                SELECT *
                  FROM t
                ```
                but it was not""");
    }

    @Test
    void messageWithAnsiColourCodesAndHtmlCharactersFails() {
        fail("\u001B[31mred\u001B[0m and \u001B[32mgreen\u001B[0m, with <b>html</b>, an & sign and `backticks`");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void parameterizedTestFailsForOddValues(final int value) {
        assertThat(value % 2).isZero();
    }

    @Timeout(1)
    @Test
    void testThatNeverFinishesFailsWithATimeout() throws InterruptedException {
        new CountDownLatch(1).await();
    }

    @Nested
    class InsideANestedClass {
        @Test
        void failureInANestedClassFails() {
            fail("failing inside a nested class, whose display name includes the outer class");
        }
    }
}
