/*
 * UnionFindTest.java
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

package com.apple.foundationdb.record.ir;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests {@link UnionFind}. The structure compares elements by identity. Each string literal of this class is one
 * object, so the same literal names the same element.
 */
class UnionFindTest {
    /**
     * The connections a–b, c–d, b–d, and e–f give the components {a, b, c, d} and {e, f}. No connection a–c exists,
     * but the sequence a–b, b–d, d–c connects a and c.
     */
    @Test
    void componentsAfterUnionsAreConnectedElements() {
        final UnionFind<String> unionFind = new UnionFind<>();
        unionFind.union("a", "b");
        unionFind.union("c", "d");
        unionFind.union("b", "d");
        unionFind.union("e", "f");
        assertThat(unionFind.components(ImmutableList.of("a", "b", "c", "d", "e", "f")))
                .containsExactly(ImmutableList.of("a", "b", "c", "d"), ImmutableList.of("e", "f"));
    }

    @Test
    void componentsKeepOrderOfElements() {
        final UnionFind<String> unionFind = new UnionFind<>();
        unionFind.union("d", "b");
        unionFind.union("c", "a");
        assertThat(unionFind.components(ImmutableList.of("a", "b", "c", "d")))
                .containsExactly(ImmutableList.of("a", "c"), ImmutableList.of("b", "d"));
    }

    @Test
    void componentsOfElementsWithoutConnectionsAreSingletons() {
        final UnionFind<String> unionFind = new UnionFind<>();
        unionFind.union("a", "a");
        assertThat(unionFind.components(ImmutableList.of("a", "b")))
                .containsExactly(ImmutableList.of("a"), ImmutableList.of("b"));
    }

    @Test
    void componentsOfChainAreOneComponent() {
        final List<Object> elements = IntStream.range(0, 100)
                .mapToObj(index -> new Object())
                .collect(ImmutableList.toImmutableList());
        final UnionFind<Object> unionFind = new UnionFind<>();
        for (int index = elements.size() - 1; index > 0; index--) {
            unionFind.union(elements.get(index), elements.get(index - 1));
        }
        assertThat(unionFind.components(elements)).containsExactly(elements);
    }

    /**
     * The connections a–b and b–c connect a and c. No connection names d, so d is a component of its own, and the
     * query adds it to the structure.
     */
    @Test
    void isConnectedAfterUnionsIsTrueForElementsOfOneComponent() {
        final UnionFind<String> unionFind = new UnionFind<>();
        unionFind.union("a", "b");
        unionFind.union("b", "c");
        assertThat(unionFind.isConnected("a", "c")).isTrue();
        assertThat(unionFind.isConnected("c", "c")).isTrue();
        assertThat(unionFind.isConnected("a", "d")).isFalse();
        assertThat(unionFind.isConnected("d", "d")).isTrue();
        assertThat(unionFind.components(ImmutableList.of("a", "b", "c", "d")))
                .containsExactly(ImmutableList.of("a", "b", "c"), ImmutableList.of("d"));
    }

    @Test
    void componentsOfNarrowerTypeGroupThoseElements() {
        final UnionFind<Object> unionFind = new UnionFind<>();
        final Object connection = new Object();
        unionFind.union("a", connection);
        unionFind.union(connection, "b");
        final List<List<String>> components = unionFind.components(ImmutableList.of("a", "b", "c"));
        assertThat(components).containsExactly(ImmutableList.of("a", "b"), ImmutableList.of("c"));
    }
}
