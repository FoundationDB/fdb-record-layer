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

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Test
    void skipZeroOnLastCombinationEndsIteration() {
        // skip(0) on the last combination must leave hasNext() false
        final EnumeratingIterator<Integer> iterator = ChooseK.chooseK(ImmutableList.of(0, 1, 2, 3, 4), 3).iterator();
        List<Integer> last = null;
        while (iterator.hasNext()) {
            last = iterator.next();
        }
        assertEquals(ImmutableList.of(2, 3, 4), last);

        final EnumeratingIterator<Integer> iterator2 = ChooseK.chooseK(ImmutableList.of(0, 1, 2, 3, 4), 3).iterator();
        List<Integer> combination = iterator2.next();
        while (!combination.equals(ImmutableList.of(2, 3, 4))) {
            combination = iterator2.next();
        }
        iterator2.skip(0);
        assertFalse(iterator2.hasNext());
    }

    @Test
    void exhaustiveSkipAtFixedLevelMatchesReference() {
        // for every n <= 7, k, and level, always calling skip(level) after next() matches a prefix-filtered reference
        for (int n = 2; n <= 7; n++) {
            final List<Integer> elements = IntStream.range(0, n).boxed().collect(Collectors.toList());
            for (int k = 1; k <= n; k++) {
                final List<List<Integer>> all = ImmutableList.copyOf(ChooseK.chooseK(elements, k));
                for (int level = 0; level < k; level++) {
                    final List<List<Integer>> expected = new ArrayList<>();
                    List<Integer> lastPrefix = null;
                    for (final List<Integer> combination : all) {
                        final List<Integer> prefix = combination.subList(0, level + 1);
                        if (lastPrefix == null || !lastPrefix.equals(prefix)) {
                            expected.add(combination);
                            lastPrefix = prefix;
                        }
                    }
                    final List<List<Integer>> actual = new ArrayList<>();
                    final EnumeratingIterator<Integer> iterator = ChooseK.chooseK(elements, k).iterator();
                    while (iterator.hasNext()) {
                        actual.add(iterator.next());
                        iterator.skip(level);
                    }
                    assertEquals(expected, actual, "n=" + n + ", k=" + k + ", level=" + level);
                }
            }
        }
    }

    @Test
    void rangeOverloadEnumeratesAllSubsets() {
        // chooseK(elements, 0, n + 1) yields all 2^n subsets, grouped by increasing size
        final List<Integer> elements = ImmutableList.of(0, 1, 2, 3);
        final List<List<Integer>> actual = ImmutableList.copyOf(ChooseK.chooseK(elements, 0, elements.size() + 1));
        assertEquals(16, actual.size());
        assertEquals(16, actual.stream().distinct().count());
        assertEquals(ImmutableList.of(0, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 4), actual.stream().map(List::size).collect(Collectors.toList()));
        assertEquals(ImmutableList.of(), actual.get(0));
        assertEquals(elements, actual.get(15));
    }
}
