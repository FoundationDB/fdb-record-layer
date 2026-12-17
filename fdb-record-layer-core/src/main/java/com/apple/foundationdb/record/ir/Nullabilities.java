/*
 * Nullabilities.java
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

import com.google.common.base.Preconditions;
import com.google.common.base.Verify;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The nullabilities of one type inference, see {@link TypeInference}, and the requirements between them. A
 * {@link Nullability} is the nullability of one part of a type: of the type itself, or of an element type, a field
 * type, a parameter type, or a result type in it. Its value is "nullable" or "not nullable". It is open while no
 * requirement decides it.
 *
 * <p>Two kinds of requirements relate nullabilities:</p>
 * <ul>
 *     <li>An equality makes two nullabilities one, see {@link #equate}. One of them becomes the representative of both,
 *     in a union-find structure.</li>
 *     <li>A nullability constraint relates a source and a target in one direction, see {@link #constrain}: if the
 *     source is "nullable", then the target is "nullable". A subtype requirement of the inference adds such
 *     constraints, because a value of a type that is not nullable is also a value of the nullable version of the
 *     type.</li>
 * </ul>
 *
 * <p>A requirement decides a nullability at once where it can. A nullable source makes each target of its
 * constraints nullable, and a target that is not nullable makes each of its sources not nullable. If a nullability
 * must be "nullable" and "not nullable", the requirement fails, and the statement is an error. A nullability that no
 * requirement decides stays open until {@link #decide} gives it a value by the rule of Swift.</p>
 *
 * <p>The constants {@link #NULLABLE} and {@link #NOT_NULLABLE} are the nullabilities that a program states. They
 * never change, and they store no constraints, so all inferences share them.</p>
 *
 * <p>An inference undoes a trial unification, see {@code TypeInference.wouldUnify}. So each change here gives an action
 * that undoes it to the undo log of the inference.</p>
 */
final class Nullabilities {
    /**
     * The nullability "nullable", as a program states it, for example in the type {@code int?}.
     */
    @Nonnull
    static final Nullability NULLABLE = new Nullability(true);
    /**
     * The nullability "not nullable", as a program states it, for example in the type {@code int}.
     */
    @Nonnull
    static final Nullability NOT_NULLABLE = new Nullability(false);
    /**
     * The capacity of an edge of the network of {@link #decide} that no minimum cut contains.
     */
    private static final int UNLIMITED = Integer.MAX_VALUE / 2;

    /**
     * The open nullabilities that this object made, in the order of their creation.
     */
    @Nonnull
    private final List<Nullability> created = new ArrayList<>();
    /**
     * Takes an action that undoes a change. The inference keeps the action only while a trial unification runs.
     */
    @Nonnull
    private final Consumer<Runnable> undoLog;

    /**
     * Creates the nullabilities of an inference.
     *
     * @param undoLog takes an action that undoes a change, see {@code TypeInference.wouldUnify}
     */
    Nullabilities(@Nonnull final Consumer<Runnable> undoLog) {
        this.undoLog = undoLog;
    }

    /**
     * Returns the constant for a nullability that a program states.
     *
     * @param isNullable whether the nullability is "nullable"
     * @return {@link #NULLABLE} or {@link #NOT_NULLABLE}
     */
    @Nonnull
    static Nullability of(final boolean isNullable) {
        return isNullable ? NULLABLE : NOT_NULLABLE;
    }

    /**
     * Returns a new open nullability.
     *
     * @return the nullability, which only the requirements of this object and {@link #decide} can decide
     */
    @Nonnull
    Nullability newNullability() {
        final Nullability nullability = new Nullability();
        created.add(nullability);
        return nullability;
    }

    /**
     * Returns whether a requirement or {@link #decide} decided a nullability.
     *
     * @param nullability the nullability
     * @return {@code true} if the nullability is "nullable" or "not nullable", and {@code false} if it is open
     */
    static boolean isDecided(@Nonnull final Nullability nullability) {
        final Nullability representative = nullability.representative();
        return representative.isNullable || representative.isNotNullable;
    }

    /**
     * Returns the value of a nullability that is decided.
     *
     * @param nullability the nullability
     * @return {@code true} if the nullability is "nullable"
     * @throws IllegalStateException if the nullability is still open
     */
    static boolean isNullable(@Nonnull final Nullability nullability) {
        final Nullability representative = nullability.representative();
        Preconditions.checkState(representative.isNullable || representative.isNotNullable,
                "an inference decides each nullability when it is solved");
        return representative.isNullable;
    }

    /**
     * Requires two nullabilities to be equal. The two then have one representative, which has the constraints of
     * both, and the value of each that is decided.
     *
     * @param first a nullability
     * @param second another nullability
     * @return {@code false} if one of the two must be "nullable" and the other one "not nullable"
     */
    boolean equate(@Nonnull final Nullability first, @Nonnull final Nullability second) {
        final Nullability a = first.representative();
        final Nullability b = second.representative();
        if (a == b) {
            return true;
        }
        if (b.isConstant) {
            return decideAs(a, b.isNullable);
        }
        if (a.isConstant) {
            return decideAs(b, a.isNullable);
        }
        // b becomes a part of a, so its constraints become constraints of a
        b.parent = a;
        final int targetCount = a.targets.size();
        final int sourceCount = a.sources.size();
        a.targets.addAll(b.targets);
        a.sources.addAll(b.sources);
        undoLog.accept(() -> {
            b.parent = null;
            a.targets.subList(targetCount, a.targets.size()).clear();
            a.sources.subList(sourceCount, a.sources.size()).clear();
        });
        // a decided value of either one decides both, also along the constraints that a has now
        return (!b.isNullable || decideAs(a, true)) && (!b.isNotNullable || decideAs(a, false))
                && (!a.isNullable || propagateNullable(a)) && (!a.isNotNullable || propagateNotNullable(a));
    }

    /**
     * Requires a nullability to have a value.
     *
     * @param nullability the nullability
     * @param isNullable whether it must be "nullable"
     * @return {@code false} if the nullability is decided with the other value
     */
    boolean require(@Nonnull final Nullability nullability, final boolean isNullable) {
        return equate(nullability, of(isNullable));
    }

    /**
     * Adds a nullability constraint: if the source is "nullable", then the target is "nullable". A source that is "not
     * nullable" permits both values of the target. The constraint decides the target if the source is "nullable", and
     * the source if the target is "not nullable".
     *
     * @param source the nullability of a part of the type of a value
     * @param target the nullability of the matching part of the expected type
     * @return {@code false} if the source must be "nullable" and the target "not nullable"
     */
    boolean constrain(@Nonnull final Nullability source, @Nonnull final Nullability target) {
        final Nullability from = source.representative();
        final Nullability to = target.representative();
        if (from == to) {
            return true;
        }
        // a constant stores no constraints; the other nullability stores the constraint, which decide() counts
        if (!from.isConstant) {
            from.targets.add(to);
            undoLog.accept(() -> from.targets.remove(from.targets.size() - 1));
        }
        if (!to.isConstant) {
            to.sources.add(from);
            undoLog.accept(() -> to.sources.remove(to.sources.size() - 1));
        }
        return (!from.isNullable || decideAs(to, true)) && (!to.isNotNullable || decideAs(from, false));
    }

    /**
     * Decides open nullabilities by the rule of Swift. A nullability constraint has a nullability difference if its
     * source is "not nullable" and its target is "nullable". With other values, a constraint that is met has two equal
     * nullabilities. The rule chooses the values with the fewest nullability differences. On a tie, it chooses the
     * values with the fewest "nullable". Without a nullability difference, the two nullabilities of each constraint are
     * equal, as with equalities. So for a statement whose constraints permit that, the rule gives the values that
     * equalities alone give.
     *
     * <p>The rule is a minimum cut. Each open nullability is a node of a network. A node on the side of the source is
     * "nullable", and a node on the side of the sink is "not nullable". A constraint from {@code u} to {@code v} gives
     * two edges. The edge from {@code u} to {@code v} has an unlimited capacity, so no minimum cut contains it: a cut
     * that contains it makes {@code u} "nullable" and {@code v} "not nullable", which violates the constraint. The edge
     * from {@code v} to {@code u} has the capacity 1: a cut that contains it makes {@code u} "not nullable" and
     * {@code v} "nullable", which is a nullability difference. A constraint to a nullability that is decided as
     * "nullable" is an edge of capacity 1 from the source, and a constraint from one that is decided as "not nullable"
     * is an edge of capacity 1 to the sink. A maximum flow gives a cut of the minimum capacity. The nodes that are
     * reachable from the source in the residual network are the smallest source side of such a cut, which has the
     * fewest "nullable".</p>
     *
     * <p>Each augmenting path increases the value of the flow by 1. So the computation does one search for each
     * nullability difference of the result, and one more search. A statement without a nullability difference needs
     * one search, which is linear in the number of nullabilities and constraints.</p>
     *
     * @param only the nullabilities to decide, or {@code null} to decide all open nullabilities of this object; the
     *        rule considers all open nullabilities in both cases
     * @return whether the method decided a nullability
     */
    boolean decide(@Nullable final Set<Nullability> only) {
        final List<Nullability> open = new ArrayList<>();
        final Map<Nullability, Integer> indexes = new IdentityHashMap<>();
        for (final Nullability nullability : created) {
            final Nullability representative = nullability.representative();
            if (!representative.isNullable && !representative.isNotNullable && !indexes.containsKey(representative)) {
                indexes.put(representative, open.size());
                open.add(representative);
            }
        }
        if (open.isEmpty()) {
            return false;
        }
        final int source = open.size();
        final int sink = source + 1;
        final Network network = new Network(open.size() + 2);
        for (int index = 0; index < open.size(); index++) {
            final Nullability nullability = open.get(index);
            for (final Nullability target : nullability.targets) {
                final Nullability to = target.representative();
                final Integer toIndex = indexes.get(to);
                if (toIndex != null) {
                    if (toIndex != index) {
                        network.addEdge(index, toIndex, UNLIMITED);
                        network.addEdge(toIndex, index, 1);
                    }
                } else if (to.isNullable) {
                    // a nullability difference if this nullability is "not nullable"
                    network.addEdge(source, index, 1);
                }
            }
            for (final Nullability nullabilitySource : nullability.sources) {
                // a constraint between two open nullabilities is an edge of the targets of its source already
                if (nullabilitySource.representative().isNotNullable) {
                    // a nullability difference if this nullability is "nullable"
                    network.addEdge(index, sink, 1);
                }
            }
        }
        network.maximizeFlow(source, sink);
        final boolean[] isNullable = network.reachable(source);
        final Set<Nullability> wanted = new HashSet<>();
        if (only != null) {
            only.forEach(nullability -> wanted.add(nullability.representative()));
        }
        boolean decided = false;
        for (int index = 0; index < open.size(); index++) {
            final Nullability nullability = open.get(index);
            if (only == null || wanted.contains(nullability)) {
                // the values of a minimum cut satisfy every constraint, so no decision can fail
                Verify.verify(decideAs(nullability, isNullable[index]));
                decided = true;
            }
        }
        return decided;
    }

    /**
     * Decides a representative, and the nullabilities that its constraints decide then.
     *
     * @return {@code false} if the representative, or a nullability that the constraints then require to have the
     *         same value, is decided with the other value
     */
    private boolean decideAs(@Nonnull final Nullability representative, final boolean isNullable) {
        if (isNullable ? representative.isNullable : representative.isNotNullable) {
            return true;
        }
        if (isNullable ? representative.isNotNullable : representative.isNullable) {
            return false;
        }
        // a constant is decided, so this representative is not a constant
        setValue(representative, isNullable);
        return isNullable ? propagateNullable(representative) : propagateNotNullable(representative);
    }

    /**
     * Makes each nullability nullable that is a direct or an indirect target of a nullable representative.
     */
    private boolean propagateNullable(@Nonnull final Nullability representative) {
        final Deque<Nullability> work = new ArrayDeque<>();
        work.add(representative);
        while (!work.isEmpty()) {
            for (final Nullability target : work.remove().targets) {
                final Nullability to = target.representative();
                if (to.isNotNullable) {
                    return false;
                }
                if (!to.isNullable) {
                    setValue(to, true);
                    work.add(to);
                }
            }
        }
        return true;
    }

    /**
     * Makes each nullability not nullable that is a direct or an indirect source of a representative that is not
     * nullable.
     */
    private boolean propagateNotNullable(@Nonnull final Nullability representative) {
        final Deque<Nullability> work = new ArrayDeque<>();
        work.add(representative);
        while (!work.isEmpty()) {
            for (final Nullability source : work.remove().sources) {
                final Nullability from = source.representative();
                if (from.isNullable) {
                    return false;
                }
                if (!from.isNotNullable) {
                    setValue(from, false);
                    work.add(from);
                }
            }
        }
        return true;
    }

    private void setValue(@Nonnull final Nullability representative, final boolean isNullable) {
        if (isNullable) {
            representative.isNullable = true;
            undoLog.accept(() -> representative.isNullable = false);
        } else {
            representative.isNotNullable = true;
            undoLog.accept(() -> representative.isNotNullable = false);
        }
    }

    /**
     * The nullability of one part of a type during an inference, see {@link Nullabilities}. Only
     * {@link Nullabilities} changes it. Only a representative stores a value and constraints.
     */
    static final class Nullability {
        /**
         * Whether this nullability is one of the constants, which never change.
         */
        private final boolean isConstant;
        /**
         * The targets of the constraints of which this representative is the source.
         */
        @Nonnull
        private final List<Nullability> targets = new ArrayList<>();
        /**
         * The sources of the constraints of which this representative is the target.
         */
        @Nonnull
        private final List<Nullability> sources = new ArrayList<>();
        /**
         * The nullability that an equality merged this one into, or {@code null} for a representative.
         */
        @Nullable
        private Nullability parent;
        /**
         * Whether this representative is decided as "nullable".
         */
        private boolean isNullable;
        /**
         * Whether this representative is decided as "not nullable".
         */
        private boolean isNotNullable;

        /**
         * Creates an open nullability.
         */
        private Nullability() {
            this.isConstant = false;
        }

        /**
         * Creates a constant.
         */
        private Nullability(final boolean isNullable) {
            this.isConstant = true;
            this.isNullable = isNullable;
            this.isNotNullable = !isNullable;
        }

        /**
         * Returns the representative of this nullability, which stores its value and its constraints.
         */
        @Nonnull
        private Nullability representative() {
            Nullability current = this;
            while (current.parent != null) {
                current = current.parent;
            }
            return current;
        }
    }

    /**
     * A flow network for the minimum cut of {@link #decide}. Edge {@code e} and its reverse edge {@code e ^ 1} are
     * added together, and the capacity of an edge is its residual capacity.
     */
    private static final class Network {
        /**
         * The indexes of the edges that leave each node.
         */
        @Nonnull
        private final List<List<Integer>> outgoing;
        /**
         * The node that each edge goes to.
         */
        @Nonnull
        private final List<Integer> heads = new ArrayList<>();
        /**
         * The residual capacity of each edge.
         */
        @Nonnull
        private final List<Integer> capacities = new ArrayList<>();

        private Network(final int size) {
            outgoing = new ArrayList<>(size);
            for (int node = 0; node < size; node++) {
                outgoing.add(new ArrayList<>());
            }
        }

        private void addEdge(final int from, final int to, final int capacity) {
            outgoing.get(from).add(heads.size());
            heads.add(to);
            capacities.add(capacity);
            outgoing.get(to).add(heads.size());
            heads.add(from);
            capacities.add(0);
        }

        /**
         * Computes a maximum flow from the source to the sink with the algorithm of Edmonds and Karp, which augments
         * the flow along shortest paths.
         */
        private void maximizeFlow(final int source, final int sink) {
            boolean augmented = true;
            while (augmented) {
                augmented = augment(source, sink);
            }
        }

        /**
         * Augments the flow along one shortest path with residual capacity from the source to the sink.
         *
         * @return {@code false} if no such path exists
         */
        private boolean augment(final int source, final int sink) {
            final int[] reachedBy = new int[outgoing.size()];
            final boolean[] reached = new boolean[outgoing.size()];
            final Deque<Integer> queue = new ArrayDeque<>();
            reached[source] = true;
            queue.add(source);
            while (!queue.isEmpty() && !reached[sink]) {
                for (final int edge : outgoing.get(queue.remove())) {
                    final int head = heads.get(edge);
                    if (capacities.get(edge) > 0 && !reached[head]) {
                        reached[head] = true;
                        reachedBy[head] = edge;
                        queue.add(head);
                    }
                }
            }
            if (!reached[sink]) {
                return false;
            }
            int bottleneck = UNLIMITED;
            for (int node = sink; node != source; node = heads.get(reachedBy[node] ^ 1)) {
                bottleneck = Math.min(bottleneck, capacities.get(reachedBy[node]));
            }
            for (int node = sink; node != source; node = heads.get(reachedBy[node] ^ 1)) {
                final int edge = reachedBy[node];
                capacities.set(edge, capacities.get(edge) - bottleneck);
                capacities.set(edge ^ 1, capacities.get(edge ^ 1) + bottleneck);
            }
            return true;
        }

        /**
         * Returns the nodes that are reachable from a node through edges with residual capacity.
         */
        @Nonnull
        private boolean[] reachable(final int start) {
            final boolean[] reached = new boolean[outgoing.size()];
            final Deque<Integer> queue = new ArrayDeque<>();
            reached[start] = true;
            queue.add(start);
            while (!queue.isEmpty()) {
                for (final int edge : outgoing.get(queue.remove())) {
                    final int head = heads.get(edge);
                    if (capacities.get(edge) > 0 && !reached[head]) {
                        reached[head] = true;
                        queue.add(head);
                    }
                }
            }
            return reached;
        }
    }
}
