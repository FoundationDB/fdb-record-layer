/*
 * UndoableListTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2027 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.ir;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests {@link UndoableList}. A list of actions takes the place of the trail of an inference: the test runs the actions
 * after a mark in the reverse order of the changes, as the end of a trial does.
 */
class UndoableListTest {
    /**
     * Before the mark, the list gets {@code a} and {@code b}. After it, the list gets {@code c}, loses {@code a}, and
     * gets {@code d}. The actions after the mark, run in the reverse order, first remove {@code d}, then add {@code a}
     * at its old index, and then remove {@code c}.
     */
    @Test
    void undoOfChangesInReverseOrderRestoresList() {
        final List<Runnable> trail = new ArrayList<>();
        final UndoableList<String> list = new UndoableList<>(trail::add);
        list.add("a");
        list.add("b");
        final int mark = trail.size();
        list.add("c");
        assertThat(list.remove(0)).isEqualTo("a");
        list.add("d");
        assertThat(list).containsExactly("b", "c", "d");
        for (int index = trail.size() - 1; index >= mark; index--) {
            trail.remove(index).run();
        }
        assertThat(list).containsExactly("a", "b");
    }

    /**
     * A copy of a range keeps its elements when the list changes later.
     */
    @Test
    void copyOfRangeKeepsElementsAfterChangesOfList() {
        final UndoableList<String> list = new UndoableList<>(undo -> { });
        list.add("a");
        list.add("b");
        list.add("c");
        final List<String> copy = list.copyOfRange(1, 3);
        list.remove(1);
        assertThat(copy).containsExactly("b", "c");
        assertThat(list).containsExactly("a", "c");
        assertThat(list.indexOf("c")).isEqualTo(1);
        assertThat(list.indexOf("b")).isEqualTo(-1);
        assertThat(list.size()).isEqualTo(2);
        assertThat(list.isEmpty()).isFalse();
    }
}
