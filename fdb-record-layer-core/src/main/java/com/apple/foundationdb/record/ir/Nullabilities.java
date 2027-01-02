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
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;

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
 * requirement decides stays open until {@link #tryDecide} gives it a value by the rule of Swift.</p>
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
     * The limit of the number of calls of one search of the values of a component, see {@link Search}.
     */
    private final int maxSearchCalls;

    /**
     * Creates the nullabilities of an inference.
     *
     * @param undoLog takes an action that undoes a change, see {@code TypeInference.wouldUnify}
     * @param maxSearchCalls the limit of the number of calls of one search of the values of a component, see
     *        {@link #tryDecide}
     */
    Nullabilities(@Nonnull final Consumer<Runnable> undoLog, final int maxSearchCalls) {
        this.undoLog = undoLog;
        this.maxSearchCalls = maxSearchCalls;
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
     * @return the nullability, which only the requirements of this object and {@link #tryDecide} can decide
     */
    @Nonnull
    Nullability newNullability() {
        final Nullability nullability = new Nullability();
        created.add(nullability);
        // a trial that creates a nullability also removes it again, so that trials leave no unused nullabilities
        undoLog.accept(() -> created.remove(created.size() - 1));
        return nullability;
    }

    /**
     * Returns whether a requirement or {@link #tryDecide} decided a nullability.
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
     * Decides each open nullability by the rule of Swift. A nullability constraint has a nullability difference if its
     * source is "not nullable" and its target is "nullable". With other values, a constraint that is met has two equal
     * nullabilities. The rule takes the values with the fewest nullability differences. Of these, it takes the values
     * that are "nullable" only where each other one of them is "nullable" too. Without a nullability difference, the
     * two nullabilities of each constraint are equal, as with equalities. So for a statement whose constraints permit
     * that, the rule gives the values that equalities alone give.
     *
     * <p>A literal whose type is nullable costs nothing here, as in Swift: for {@code let x: Int? = id(42)} with a
     * generic {@code id}, the Swift compiler infers {@code T = Int?} and converts the literal to an optional, but for
     * {@code id(k)} with {@code k: Int}, it infers {@code T = Int}. Only the choice of variants counts literals of a
     * nullable type, see {@link #tryCheapestCost}.</p>
     *
     * <p>Such values always exist. An assignment gives a value to each open nullability. Take two cheapest assignments,
     * {@code x} and {@code y}. The assignment that is "nullable" exactly where both are "nullable" meets the
     * constraints too, and so does the assignment that is "nullable" where one of them is "nullable". For each
     * constraint, the two new assignments together have as many differences as {@code x} and {@code y} together: in
     * each assignment that meets the constraint, its source and its target are "not nullable" and "not nullable", "not
     * nullable" and "nullable", or "nullable" and "nullable", and the two new assignments take the same two of these
     * three pairs as {@code x} and {@code y}. Neither new assignment has fewer differences than the fewest, so both are
     * cheapest. So the assignment that is "nullable" exactly where all cheapest assignments are "nullable" is cheapest
     * too.</p>
     *
     * <p>A search finds the values, separately for each component of the open nullabilities, see {@link Search}. Two
     * open nullabilities are in one component if a sequence of constraints between open nullabilities connects them.
     * The values of one component change no difference of another component, so the values of the statement consist of
     * the values of its components.</p>
     *
     * <p>{@code TypeInference.solve} calls this method at the end of a statement, so the method decides all open
     * nullabilities.</p>
     *
     * @return {@code false} if the search of a component needs more calls than the limit of this object; the method
     *         then decides the nullabilities of the components before that component only
     */
    boolean tryDecide() {
        for (final List<Nullability> component : components()) {
            final Optional<boolean[]> isNullable = new Search(component, maxSearchCalls).tryCheapestValues();
            if (isNullable.isEmpty()) {
                return false;
            }
            for (int index = 0; index < component.size(); index++) {
                // the values of the search meet every constraint, so no decision can fail
                Verify.verify(decideAs(component.get(index), isNullable.get()[index]));
            }
        }
        return true;
    }

    /**
     * Returns the cost of the nullabilities for the choice of variants, and decides no nullability. The cost has two
     * parts, see {@link Cost}:
     * <ol>
     *     <li>the number of literals whose type the requirements decide as nullable at its top: the literals and the
     *     array constructors whose nullability is decided as "nullable", for example because the key of a variant has
     *     a nullable type where the literal is an argument;</li>
     *     <li>the fewest nullability differences that the requirements permit: the differences between nullabilities
     *     that are decided, and for each component of the open nullabilities the differences of the values of
     *     {@link #tryDecide}.</li>
     * </ol>
     * The choice of variants compares the first part before the second, as Swift does: with {@code f(_: Int?, _: Int)}
     * and {@code f(_: Int, _: Int?)}, the Swift compiler calls the second for {@code f(1, k)}, and it converts even
     * five variables to optionals before it converts one literal. A literal whose nullability is still open counts
     * as not nullable, because {@link #tryDecide} gives it no cost later. More requirements cannot decrease either
     * part. So the search for the variants of overloaded functions uses this cost as a lower bound, see
     * {@code TypeInference.search}.
     *
     * @param literals the nullability of the type of each literal and each array constructor of the statement, at the
     *        top of the type, also if two of them are the same nullability; a literal whose type has no shape yet has
     *        none
     * @return the cost of the nullabilities, or empty if the search of a component needs more calls than the limit of
     *         this object
     */
    @Nonnull
    Optional<Cost> tryCheapestCost(@Nonnull final List<Nullability> literals) {
        final OptionalInt openDifferences = tryCheapestOpenDifferences(representative -> true);
        return openDifferences.isPresent()
                ? Optional.of(new Cost(decidedNullableLiterals(literals),
                        decidedDifferences() + openDifferences.getAsInt()))
                : Optional.empty();
    }

    /**
     * Returns the fewest nullability differences of some components of the open nullabilities, see {@link #tryDecide}:
     * the sum of the fewest differences of each component whose representatives a predicate selects. The predicate
     * must select all representatives of a component or none of them. The components of the open parts of a statement
     * do this, see {@code TypeInference.tryChooseByCost}, because a constraint between two open nullabilities connects
     * them there too. The method decides no nullability.
     *
     * @param isSelected selects the open representatives of the components
     * @return the fewest nullability differences of the selected components, or empty if the search of a component
     *         needs more calls than the limit of this object
     */
    @Nonnull
    OptionalInt tryCheapestOpenDifferences(@Nonnull final Predicate<Nullability> isSelected) {
        int differences = 0;
        for (final List<Nullability> component : components()) {
            if (isSelected.test(component.get(0))) {
                final OptionalInt cheapest = new Search(component, maxSearchCalls).tryCheapestDifferences();
                if (cheapest.isEmpty()) {
                    return OptionalInt.empty();
                }
                differences += cheapest.getAsInt();
            }
        }
        return OptionalInt.of(differences);
    }

    /**
     * Gives each nullability constraint between two open nullabilities to an action, as the pair of the representatives
     * of its source and of its target. These pairs are the connections of the components of the open nullabilities,
     * see {@link #tryDecide}. The inference adds them to the connections of the components of a statement, see
     * {@code TypeInference.tryChooseByCost}.
     *
     * @param action the action, which takes the source and then the target
     */
    void forEachOpenConstraint(@Nonnull final BiConsumer<Nullability, Nullability> action) {
        forEachConstraintBetween(openRepresentatives(), action);
    }

    /**
     * Returns the number of nullabilities of literals that are decided as "nullable", see {@link #tryDecide}.
     */
    private static int decidedNullableLiterals(@Nonnull final List<Nullability> literals) {
        int count = 0;
        for (final Nullability literal : literals) {
            if (literal.representative().isNullable) {
                count++;
            }
        }
        return count;
    }

    /**
     * Returns the number of nullability constraints whose source is decided as "not nullable" and whose target is
     * decided as "nullable". A constraint between two constants is not stored, see {@link #constrain}, so it does not
     * count. Such a constraint is the same for every solution of a statement.
     */
    private int decidedDifferences() {
        int differences = 0;
        final Set<Nullability> representatives = Collections.newSetFromMap(new IdentityHashMap<>());
        for (final Nullability nullability : created) {
            final Nullability representative = nullability.representative();
            if (representatives.add(representative)) {
                for (final Nullability target : representative.targets) {
                    if (representative.isNotNullable && target.representative().isNullable) {
                        differences++;
                    }
                }
                for (final Nullability source : representative.sources) {
                    // only the target stores a constraint from a constant, so the targets above do not count it
                    final Nullability from = source.representative();
                    if (from.isConstant && from.isNotNullable && representative.isNullable) {
                        differences++;
                    }
                }
            }
        }
        return differences;
    }

    /**
     * Returns the open representatives of the nullabilities of this object, each one time.
     */
    @Nonnull
    private List<Nullability> openRepresentatives() {
        final List<Nullability> open = new ArrayList<>();
        final Set<Nullability> representatives = Collections.newSetFromMap(new IdentityHashMap<>());
        for (final Nullability nullability : created) {
            final Nullability representative = nullability.representative();
            if (!representative.isNullable && !representative.isNotNullable && representatives.add(representative)) {
                open.add(representative);
            }
        }
        return open;
    }

    /**
     * Returns the components of the open representatives, see {@link #tryDecide}.
     */
    @Nonnull
    private List<List<Nullability>> components() {
        final List<Nullability> open = openRepresentatives();
        final UnionFind<Nullability> components = new UnionFind<>();
        forEachConstraintBetween(open, components::union);
        return components.components(open);
    }

    /**
     * Gives each constraint from one of the open representatives to an open nullability to an action, see
     * {@link #forEachOpenConstraint}.
     */
    private static void forEachConstraintBetween(@Nonnull final List<Nullability> open,
                                                 @Nonnull final BiConsumer<Nullability, Nullability> action) {
        for (final Nullability source : open) {
            for (final Nullability target : source.targets) {
                final Nullability to = target.representative();
                if (!to.isNullable && !to.isNotNullable) {
                    action.accept(source, to);
                }
            }
        }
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
        Nullability representative() {
            Nullability current = this;
            while (current.parent != null) {
                current = current.parent;
            }
            return current;
        }
    }

    /**
     * The cost of the nullabilities for the choice of variants, see {@link #tryCheapestCost}. A cost is lower than
     * another cost if it has fewer nullable literals, or as many nullable literals and fewer nullability differences.
     *
     * @param nullableLiterals the number of literals and array constructors whose type the requirements decide as
     *        nullable at its top
     * @param differences the fewest nullability differences that the requirements permit
     */
    record Cost(int nullableLiterals, int differences) implements Comparable<Cost> {
        @Override
        public int compareTo(@Nonnull final Cost other) {
            return nullableLiterals == other.nullableLiterals
                    ? Integer.compare(differences, other.differences)
                    : Integer.compare(nullableLiterals, other.nullableLiterals);
        }
    }

    /**
     * The search for the values of the open nullabilities of one component that {@link #tryDecide} takes: the cheapest
     * values that are "nullable" only where each other one of the cheapest values is "nullable" too.
     *
     * <p>The search is depth-first. It decides the nullabilities in the order of the component, which is the order of
     * their creation, and it tries "not nullable" first and then "nullable" for each one. A value decides other
     * nullabilities too, as the constraints require: "nullable" makes each target nullable, and "not nullable" makes
     * each source not nullable. So both values of the next open nullability always meet the constraints.</p>
     *
     * <p>The search continues a branch only if the lower bound of its differences is below the differences of the
     * cheapest values so far. The lower bound counts the differences of the constraints that the branch decides:</p>
     * <ul>
     *     <li>each constraint between two decided nullabilities counts its difference;</li>
     *     <li>for each open nullability, the constraints between it and decided nullabilities count the smaller of the
     *     two numbers of differences that its two values give.</li>
     * </ul>
     *
     * <p>A constraint between two open nullabilities counts nothing. So each constraint counts at most one time, and
     * the bound is never above the differences of a branch that the search completes. So the search finds the
     * cheapest values.</p>
     *
     * <p>The search keeps values only if they are cheaper than the values it keeps already. So it keeps the first
     * cheapest values in its order. These are the values that are "nullable" only where each other cheapest values are
     * "nullable" too. Those values exist, see {@link #tryDecide}, and where they differ from other cheapest values for
     * the first time, they are "not nullable", which the search tries first.</p>
     *
     * <p>The number of calls of {@link #search} can grow exponentially with the size of the component. The search
     * fails when their number exceeds the limit, as the search for the variants of overloaded functions does, see
     * {@code TypeInference.search}.</p>
     */
    private static final class Search {
        /**
         * The open targets of the constraints of each nullability of the component, by index, one entry for each
         * constraint.
         */
        @Nonnull
        private final int[][] targets;
        /**
         * The open sources of the constraints of each nullability of the component, by index, one entry for each
         * constraint.
         */
        @Nonnull
        private final int[][] sources;
        /**
         * The number of constraints of each nullability from a source that is decided as "not nullable": the
         * differences if the nullability is "nullable".
         */
        @Nonnull
        private final int[] differencesIfNullable;
        /**
         * The number of constraints of each nullability to a target that is decided as "nullable": the differences
         * if the nullability is "not nullable".
         */
        @Nonnull
        private final int[] differencesIfNotNullable;
        /**
         * Whether the running branch decided each nullability.
         */
        @Nonnull
        private final boolean[] isDecided;
        /**
         * The value that the running branch gave each decided nullability.
         */
        @Nonnull
        private final boolean[] isNullable;
        /**
         * The indexes of the nullabilities that the running branch decided, the latest last.
         */
        @Nonnull
        private final List<Integer> decided = new ArrayList<>();
        private final int maxCalls;
        private int calls;
        /**
         * The differences of the cheapest values so far, or {@link Integer#MAX_VALUE} before the first.
         */
        private int cheapest = Integer.MAX_VALUE;
        /**
         * The cheapest values so far, or {@code null} before the search.
         */
        @Nullable
        private boolean[] cheapestValues;

        /**
         * Prepares the search for one component.
         *
         * @param component the open representatives of the component, in the order of the search
         * @param maxCalls the limit of the number of calls of {@link #search}
         */
        private Search(@Nonnull final List<Nullability> component, final int maxCalls) {
            final int size = component.size();
            final Map<Nullability, Integer> indexes = new IdentityHashMap<>();
            for (int index = 0; index < size; index++) {
                indexes.put(component.get(index), index);
            }
            final List<List<Integer>> targetLists = new ArrayList<>(size);
            final List<List<Integer>> sourceLists = new ArrayList<>(size);
            for (int index = 0; index < size; index++) {
                targetLists.add(new ArrayList<>());
                sourceLists.add(new ArrayList<>());
            }
            differencesIfNullable = new int[size];
            differencesIfNotNullable = new int[size];
            for (int index = 0; index < size; index++) {
                final Nullability nullability = component.get(index);
                for (final Nullability target : nullability.targets) {
                    final Nullability to = target.representative();
                    final Integer toIndex = indexes.get(to);
                    if (toIndex == null) {
                        // an open nullability with a target that is "not nullable" is "not nullable" itself
                        Verify.verify(to.isNullable || to.isNotNullable);
                        if (to.isNullable) {
                            differencesIfNotNullable[index]++;
                        }
                    } else if (toIndex != index) {
                        targetLists.get(index).add(toIndex);
                        sourceLists.get(toIndex).add(index);
                    }
                }
                for (final Nullability source : nullability.sources) {
                    // a constraint from an open source is a target of that source, which the loop above adds
                    if (source.representative().isNotNullable) {
                        differencesIfNullable[index]++;
                    }
                }
            }
            targets = toArrays(targetLists);
            sources = toArrays(sourceLists);
            isDecided = new boolean[size];
            isNullable = new boolean[size];
            this.maxCalls = maxCalls;
        }

        /**
         * Returns the values of the nullabilities of the component that {@link #tryDecide} takes, in the order of the
         * component: {@code true} for "nullable".
         *
         * @return the values, or empty if the search needs more calls than its limit
         */
        @Nonnull
        private Optional<boolean[]> tryCheapestValues() {
            return search(0) ? Optional.of(Objects.requireNonNull(cheapestValues)) : Optional.empty();
        }

        /**
         * Returns the number of differences of the values that {@link #tryDecide} takes for the component.
         *
         * @return the number, or empty if the search needs more calls than its limit
         */
        @Nonnull
        private OptionalInt tryCheapestDifferences() {
            return search(0) ? OptionalInt.of(cheapest) : OptionalInt.empty();
        }

        /**
         * Completes the running branch: decides the first open nullability from an index on with each of its two
         * values, and searches on from there. A branch without open nullabilities is complete, and its values are the
         * cheapest so far if no values that the search keeps already are as cheap.
         *
         * @return {@code false} if the search needs more calls than its limit
         */
        private boolean search(final int start) {
            calls++;
            if (calls > maxCalls) {
                return false;
            }
            final int bound = lowerBound();
            if (bound >= cheapest) {
                return true;
            }
            int next = start;
            while (next < isDecided.length && isDecided[next]) {
                next++;
            }
            if (next == isDecided.length) {
                cheapest = bound;
                cheapestValues = isNullable.clone();
                return true;
            }
            return branch(next, false) && branch(next, true);
        }

        /**
         * Gives a value to an open nullability, searches on, and then undoes the decisions of the value.
         *
         * @return {@code false} if the search needs more calls than its limit
         */
        private boolean branch(final int index, final boolean value) {
            final int mark = decided.size();
            decide(index, value);
            final boolean isWithinLimit = search(index + 1);
            while (decided.size() > mark) {
                isDecided[decided.remove(decided.size() - 1)] = false;
            }
            return isWithinLimit;
        }

        /**
         * Decides an open nullability, and the open nullabilities that its value decides through the constraints:
         * each direct or indirect target for "nullable", and each direct or indirect source for "not nullable".
         */
        private void decide(final int index, final boolean value) {
            final Deque<Integer> work = new ArrayDeque<>();
            set(index, value, work);
            while (!work.isEmpty()) {
                final int current = work.remove();
                for (final int other : value ? targets[current] : sources[current]) {
                    if (isDecided[other]) {
                        // a decided nullability with the other value would have decided this one already
                        Verify.verify(isNullable[other] == value);
                    } else {
                        set(other, value, work);
                    }
                }
            }
        }

        private void set(final int index, final boolean value, @Nonnull final Deque<Integer> work) {
            isDecided[index] = true;
            isNullable[index] = value;
            decided.add(index);
            work.add(index);
        }

        /**
         * Returns the lower bound of the differences of each completion of the running branch, see {@link Search}.
         */
        private int lowerBound() {
            int bound = 0;
            for (int index = 0; index < isDecided.length; index++) {
                if (isDecided[index] && isNullable[index]) {
                    bound += differencesIfNullable[index];
                } else if (isDecided[index]) {
                    bound += differencesIfNotNullable[index] + decidedAs(targets[index], true);
                } else {
                    bound += Math.min(differencesIfNotNullable[index] + decidedAs(targets[index], true),
                            differencesIfNullable[index] + decidedAs(sources[index], false));
                }
            }
            return bound;
        }

        /**
         * Returns the number of entries of a list of indexes whose nullability the running branch decided with a value.
         */
        private int decidedAs(@Nonnull final int[] indexes, final boolean value) {
            int count = 0;
            for (final int index : indexes) {
                if (isDecided[index] && isNullable[index] == value) {
                    count++;
                }
            }
            return count;
        }

        @Nonnull
        private static int[][] toArrays(@Nonnull final List<List<Integer>> lists) {
            final int[][] arrays = new int[lists.size()][];
            for (int index = 0; index < lists.size(); index++) {
                arrays[index] = lists.get(index).stream().mapToInt(Integer::intValue).toArray();
            }
            return arrays;
        }
    }
}
