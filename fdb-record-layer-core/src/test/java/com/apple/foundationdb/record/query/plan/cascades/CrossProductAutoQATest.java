/*
 * CrossProductAutoQATest.java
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.apple.foundationdb.record.query.combinatorics.CrossProduct;
import com.apple.foundationdb.record.query.combinatorics.EnumeratingIterator;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Additional tests for {@link CrossProduct}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class CrossProductAutoQATest {

    @Test
    void skipAfterHasNextAppliesToLastReturnedTuple() {
        // BUG AQA-86: CrossProduct.ComplexIterator extends Guava AbstractIterator, so hasNext() pre-computes the next
        // tuple and skip(level) then works on that tuple instead of the last returned one. Spec:
        // EnumeratingIterator.skip javadoc ("Consider the last returned ordering of the iterator").
        // the javadoc of skip refers to the last returned ordering, even if hasNext() was called in between
        final List<List<String>> sources = ImmutableList.of(
                ImmutableList.of("a1", "a2"), ImmutableList.of("b1", "b2"));
        final EnumeratingIterator<String> iterator = CrossProduct.crossProduct(sources).iterator();
        assertEquals(ImmutableList.of("a1", "b1"), iterator.next());
        assertTrue(iterator.hasNext());
        iterator.skip(0);
        assertEquals(ImmutableList.of("a2", "b1"), iterator.next());
    }
}
