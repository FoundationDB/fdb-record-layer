/*
 * UndoableList.java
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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterators;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Consumer;

/**
 * A list whose changes a trial of the checker can undo, see {@code TypeInference.startTrial}. Each change gives an
 * action that undoes it to an undo log. The inference puts the action on its trail while a trial runs, and it drops
 * the action otherwise. The trail runs the actions in the reverse order of the changes, so each action finds the list
 * as the change left it.
 *
 * <p>Example: on a trial, the inference adds a deferred subtype requirement to its list of deferred requirements, and
 * the check of the deferred requirements then removes another one. When the trial ends without its changes, the trail
 * first adds the removed requirement again at its old index, and then it removes the added requirement.</p>
 *
 * @param <T> the type of the elements
 */
final class UndoableList<T> implements Iterable<T> {
    @Nonnull
    private final List<T> elements = new ArrayList<>();
    /**
     * Receives the action that undoes each change, see {@code TypeInference.remember}.
     */
    @Nonnull
    private final Consumer<Runnable> undoLog;

    /**
     * Creates an empty list.
     *
     * @param undoLog receives the action that undoes each change
     */
    UndoableList(@Nonnull final Consumer<Runnable> undoLog) {
        this.undoLog = undoLog;
    }

    /**
     * Adds an element at the end of the list.
     *
     * @param element the element
     */
    void add(@Nonnull final T element) {
        elements.add(element);
        undoLog.accept(() -> elements.remove(elements.size() - 1));
    }

    /**
     * Removes the element at an index.
     *
     * @param index the index of the element
     * @return the removed element
     */
    @Nonnull
    T remove(final int index) {
        final T element = elements.remove(index);
        undoLog.accept(() -> elements.add(index, element));
        return element;
    }

    /**
     * Returns the element at an index.
     *
     * @param index the index of the element
     * @return the element
     */
    @Nonnull
    T get(final int index) {
        return elements.get(index);
    }

    /**
     * Returns the index of the first occurrence of an element, compared by {@link Object#equals}.
     *
     * @param element the element
     * @return the index, or -1 if the list does not contain the element
     */
    int indexOf(@Nonnull final T element) {
        return elements.indexOf(element);
    }

    int size() {
        return elements.size();
    }

    boolean isEmpty() {
        return elements.isEmpty();
    }

    /**
     * Returns a copy of the elements from one index to another one.
     *
     * @param fromIndex the index of the first element of the copy
     * @param toIndex the index after the last element of the copy
     * @return the elements, in order
     */
    @Nonnull
    ImmutableList<T> copyOfRange(final int fromIndex, final int toIndex) {
        return ImmutableList.copyOf(elements.subList(fromIndex, toIndex));
    }

    /**
     * Returns an iterator over the elements, which cannot remove an element. The list must not change while the
     * iterator is in use.
     */
    @Nonnull
    @Override
    public Iterator<T> iterator() {
        return Iterators.unmodifiableIterator(elements.iterator());
    }
}
