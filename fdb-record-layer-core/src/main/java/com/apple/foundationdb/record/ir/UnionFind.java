/*
 * UnionFind.java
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

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The components of a set of elements and of the connections between them. A connection is a pair of elements. Two
 * elements are in the same component if a sequence of connections connects them. The checker uses this class to split
 * the decisions of a statement into components that it can decide one at a time: the variants of the choices, see
 * {@code TypeInference.tryChooseByCost}, and the open nullabilities, see {@link Nullabilities#tryDecide}.
 *
 * <p>The class is a union-find structure. It holds the components of the connections that {@link #union} received so
 * far, so at the start each element is a component of its own. Each component is a tree of parent references, and the
 * root of the tree identifies the component. {@link #union} makes the root of the smaller tree a child of the root of
 * the larger tree. The lookup of a root sets the parent of each second element on its path to the parent of its
 * parent. With these two techniques, a sequence of operations takes almost linear time.</p>
 *
 * <p>Elements are compared by identity.</p>
 *
 * @param <T> the type of the elements
 */
final class UnionFind<T> {
    /**
     * The index of each element that a connection named.
     */
    @Nonnull
    private final Map<T, Integer> indexes = new IdentityHashMap<>();
    /**
     * The parent of each element, by index; a root is its own parent.
     */
    @Nonnull
    private int[] parents = new int[16];
    /**
     * The number of elements of the tree of each root, by index.
     */
    @Nonnull
    private int[] sizes = new int[16];

    /**
     * Adds a connection: merges the component of one element with the component of another element.
     *
     * @param first an element
     * @param second another element, or the same element
     */
    void union(@Nonnull final T first, @Nonnull final T second) {
        int root = root(index(first));
        int other = root(index(second));
        if (root == other) {
            return;
        }
        if (sizes[root] < sizes[other]) {
            final int smaller = root;
            root = other;
            other = smaller;
        }
        parents[other] = root;
        sizes[root] += sizes[other];
    }

    /**
     * Returns the components of elements: the elements grouped by their component, after the connections so far. An
     * element that no connection named is a component of its own.
     *
     * @param elements the elements, each one time
     * @param <E> the type of the elements, which can be narrower than the type of all elements of this structure
     * @return one list for each component, in the order of the first element of each one; the elements of a component
     *         keep their order
     */
    @Nonnull
    <E extends T> List<List<E>> components(@Nonnull final List<E> elements) {
        final Map<Integer, List<E>> components = new LinkedHashMap<>();
        for (final E element : elements) {
            components.computeIfAbsent(root(index(element)), root -> new ArrayList<>()).add(element);
        }
        return components.values()
                .stream()
                .<List<E>>map(ImmutableList::copyOf)
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns whether two elements are in the same component, after the connections so far. An element that no
     * connection named is a component of its own.
     *
     * @param first an element
     * @param second another element, or the same element
     * @return {@code true} if a sequence of connections connects the two elements, or if they are the same element
     */
    boolean isConnected(@Nonnull final T first, @Nonnull final T second) {
        return root(index(first)) == root(index(second));
    }

    /**
     * Returns the index of an element, and adds the element as a component of its own if no connection named it yet.
     */
    private int index(@Nonnull final T element) {
        final Integer index = indexes.get(element);
        if (index != null) {
            return index;
        }
        final int next = indexes.size();
        if (next == parents.length) {
            parents = Arrays.copyOf(parents, 2 * next);
            sizes = Arrays.copyOf(sizes, 2 * next);
        }
        parents[next] = next;
        sizes[next] = 1;
        indexes.put(element, next);
        return next;
    }

    /**
     * Returns the root of the tree of an element. On the way, each second element gets the parent of its parent as its
     * parent, so that later lookups take fewer steps.
     */
    private int root(final int index) {
        int current = index;
        while (parents[current] != current) {
            parents[current] = parents[parents[current]];
            current = parents[current];
        }
        return current;
    }
}
