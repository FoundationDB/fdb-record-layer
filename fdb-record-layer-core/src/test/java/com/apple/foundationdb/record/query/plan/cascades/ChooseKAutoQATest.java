/*
 * ChooseKAutoQATest.java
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

import com.apple.foundationdb.record.query.combinatorics.ChooseK;
import com.apple.foundationdb.record.query.combinatorics.EnumeratingIterator;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Additional tests for {@link ChooseK}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class ChooseKAutoQATest {
    @Test
    void skipAfterHasNextAppliesToLastReturnedCombination() {
        // BUG AQA-86: same prefetch problem in ChooseK.ComplexIterator. Spec: EnumeratingIterator.skip javadoc
        // ("Consider the last returned ordering of the iterator").
        // skip(level) after hasNext() must skip relative to the last returned combination (EnumeratingIterator javadoc)
        final EnumeratingIterator<String> iterator = ChooseK.chooseK(ImmutableList.of("a", "b", "c", "d"), 2).iterator();
        assertEquals(ImmutableList.of("a", "b"), iterator.next());
        assertTrue(iterator.hasNext());
        iterator.skip(0);
        assertTrue(iterator.hasNext());
        assertEquals(ImmutableList.of("b", "c"), iterator.next());
    }
}
