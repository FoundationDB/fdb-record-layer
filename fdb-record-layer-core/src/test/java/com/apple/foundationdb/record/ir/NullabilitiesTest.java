/*
 * NullabilitiesTest.java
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

import com.apple.foundationdb.record.ir.Nullabilities.Nullability;
import com.apple.test.RandomSeedSource;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the decision of open nullabilities, see {@link Nullabilities#tryDecide}, and the cost of the nullabilities for
 * the choice of variants, see {@link Nullabilities#tryCheapestCost}. The random test compares the search with an
 * enumeration of all values of the open nullabilities.
 */
class NullabilitiesTest {
    /**
     * The source of a constraint whose source is the constant "not nullable", see {@link Constraint}.
     */
    private static final int NOT_NULLABLE_SOURCE = -1;
    /**
     * The target of a constraint whose target is the constant "nullable", see {@link Constraint}.
     */
    private static final int NULLABLE_TARGET = -2;

    /**
     * For random equalities, constraints, and literals, the search gives the fewest differences of an enumeration of all
     * values, and the values that are nullable only where each other cheapest values are nullable too. The literals
     * change nothing: an open literal costs nothing in the decision. The constraints never decide a nullability before
     * {@link Nullabilities#tryDecide}: a source "not nullable" permits both values of its target, and a target
     * "nullable" permits both values of its source. So no literal is decided as nullable, and the cost has no nullable
     * literal.
     */
    @ParameterizedTest(name = "tryDecideOfRandomConstraintsGivesLeastCheapestValues[seed={0}]")
    @RandomSeedSource({0x0fdb5eedL, 0xba5eba11L, 0x5eed1e55L})
    void tryDecideOfRandomConstraintsGivesLeastCheapestValues(final long seed) {
        final Random random = new Random(seed);
        for (int statement = 0; statement < 500; statement++) {
            checkRandomStatement(random);
        }
    }

    /**
     * A chain of two open nullabilities between the constants: "not nullable" to {@code a}, {@code a} to {@code b}, and
     * {@code b} to "nullable". Each value of the two has one difference. The search needs five calls: the first call,
     * "not nullable" for {@code a}, the two values of {@code b} after it, and "nullable" for {@code a}, which makes
     * {@code b} nullable too. With a limit of four calls, it fails, and so does the search for the cost.
     */
    @Test
    void tryDecideOfComponentAboveLimitIsFalse() {
        final Nullabilities nullabilities = new Nullabilities(undo -> { }, 4);
        chain(nullabilities);
        assertThat(nullabilities.tryCheapestCost(ImmutableList.of())).isEmpty();
        assertThat(nullabilities.tryCheapestOpenDifferences(representative -> true)).isEmpty();
        assertThat(nullabilities.tryDecide()).isFalse();
    }

    @Test
    void tryDecideOfComponentWithinLimitTakesNotNullable() {
        final Nullabilities nullabilities = new Nullabilities(undo -> { }, 5);
        final List<Nullability> chain = chain(nullabilities);
        assertThat(nullabilities.tryCheapestCost(ImmutableList.of())).contains(new Nullabilities.Cost(0, 1));
        assertThat(nullabilities.tryDecide()).isTrue();
        assertThat(chain).noneMatch(Nullabilities::isNullable);
    }

    /**
     * The nullability of a literal whose value is used where a nullable type is expected: "not nullable" gives one
     * nullability difference, and "nullable" gives none. The decision gives a literal no cost, as the Swift compiler
     * does when it infers a type argument: for {@code let x: Int? = id(42)}, it infers {@code T = Int?}. While the
     * nullability is open, the cost for the choice of variants counts no nullable literal.
     */
    @Test
    void tryDecideMakesLiteralNullableWithoutCost() {
        final Nullabilities nullabilities = new Nullabilities(undo -> { }, 10);
        final Nullability literal = nullabilities.newNullability();
        assertThat(nullabilities.constrain(literal, Nullabilities.NULLABLE)).isTrue();
        assertThat(nullabilities.tryCheapestCost(ImmutableList.of(literal))).contains(new Nullabilities.Cost(0, 0));
        assertThat(nullabilities.tryDecide()).isTrue();
        assertThat(Nullabilities.isNullable(literal)).isTrue();
    }

    /**
     * A literal whose nullability an equality decides as "nullable", as the key of a variant does for a literal
     * argument, counts as one nullable literal for the choice of variants, once for each literal of the nullability.
     */
    @Test
    void tryCheapestCostCountsLiteralsDecidedAsNullable() {
        final Nullabilities nullabilities = new Nullabilities(undo -> { }, 10);
        final Nullability nullable = nullabilities.newNullability();
        final Nullability open = nullabilities.newNullability();
        assertThat(nullabilities.equate(nullable, Nullabilities.NULLABLE)).isTrue();
        assertThat(nullabilities.tryCheapestCost(ImmutableList.of(nullable, nullable, open)))
                .contains(new Nullabilities.Cost(2, 0));
    }

    /**
     * Two chains are two components with one nullability difference each, see {@link #chain}. The fewest differences of
     * the components that a predicate selects count only these components. The representatives of one chain are
     * selected together, as the components of a statement select them.
     */
    @Test
    void tryCheapestOpenDifferencesCountsSelectedComponents() {
        final Nullabilities nullabilities = new Nullabilities(undo -> { }, 10);
        final List<Nullability> first = chain(nullabilities);
        chain(nullabilities);
        assertThat(nullabilities.tryCheapestOpenDifferences(representative -> true)).hasValue(2);
        assertThat(nullabilities.tryCheapestOpenDifferences(first::contains)).hasValue(1);
        assertThat(nullabilities.tryCheapestOpenDifferences(representative -> false)).hasValue(0);
        assertThat(nullabilities.tryCheapestCost(ImmutableList.of())).contains(new Nullabilities.Cost(0, 2));
    }

    /**
     * 100 open nullabilities without constraints between them are 100 components. Each search needs three calls: the
     * first call and one for each of the two values. So a limit of three calls suffices, although all searches together
     * need 300 calls.
     */
    @Test
    void tryDecideOfManyComponentsNeedsLimitOfOneComponent() {
        final Nullabilities nullabilities = new Nullabilities(undo -> { }, 3);
        final List<Nullability> open = new ArrayList<>();
        for (int index = 0; index < 100; index++) {
            final Nullability nullability = nullabilities.newNullability();
            assertThat(nullabilities.constrain(Nullabilities.NOT_NULLABLE, nullability)).isTrue();
            assertThat(nullabilities.constrain(nullability, Nullabilities.NULLABLE)).isTrue();
            open.add(nullability);
        }
        assertThat(nullabilities.tryCheapestCost(ImmutableList.of())).contains(new Nullabilities.Cost(0, 100));
        assertThat(nullabilities.tryDecide()).isTrue();
        assertThat(open).noneMatch(Nullabilities::isNullable);
    }

    /**
     * Makes the chain of {@link #decideOfComponentAboveLimitFails}.
     */
    @Nonnull
    private static List<Nullability> chain(@Nonnull final Nullabilities nullabilities) {
        final Nullability a = nullabilities.newNullability();
        final Nullability b = nullabilities.newNullability();
        assertThat(nullabilities.constrain(Nullabilities.NOT_NULLABLE, a)).isTrue();
        assertThat(nullabilities.constrain(a, b)).isTrue();
        assertThat(nullabilities.constrain(b, Nullabilities.NULLABLE)).isTrue();
        return ImmutableList.of(a, b);
    }

    /**
     * Makes up to eight open nullabilities with random equalities, constraints, and literals, and compares the search
     * with the enumeration of all values.
     */
    private static void checkRandomStatement(@Nonnull final Random random) {
        final Nullabilities nullabilities = new Nullabilities(undo -> { }, Integer.MAX_VALUE);
        final int size = 1 + random.nextInt(8);
        final List<Nullability> open = new ArrayList<>();
        for (int index = 0; index < size; index++) {
            open.add(nullabilities.newNullability());
        }
        final List<Constraint> constraints = new ArrayList<>();
        final List<Constraint> equalities = new ArrayList<>();
        final List<Integer> literals = new ArrayList<>();
        final int count = random.nextInt(3 * size + 1);
        for (int index = 0; index < count; index++) {
            final int kind = random.nextInt(10);
            final int first = random.nextInt(size);
            final int second = random.nextInt(size);
            if (kind == 0) {
                assertThat(nullabilities.equate(open.get(first), open.get(second))).isTrue();
                equalities.add(new Constraint(first, second));
            } else if (kind == 1) {
                literals.add(first);
            } else if (kind == 2) {
                assertThat(nullabilities.constrain(Nullabilities.NOT_NULLABLE, open.get(first))).isTrue();
                constraints.add(new Constraint(NOT_NULLABLE_SOURCE, first));
            } else if (kind <= 4) {
                assertThat(nullabilities.constrain(open.get(first), Nullabilities.NULLABLE)).isTrue();
                constraints.add(new Constraint(first, NULLABLE_TARGET));
            } else {
                // a constraint between two nullabilities that are equal already makes no difference
                assertThat(nullabilities.constrain(open.get(first), open.get(second))).isTrue();
                constraints.add(new Constraint(first, second));
            }
        }
        int fewest = Integer.MAX_VALUE;
        int least = 0;
        for (int values = 0; values < 1 << size; values++) {
            if (meetsAll(values, constraints, equalities)) {
                final int differences = differences(values, constraints);
                if (differences < fewest) {
                    fewest = differences;
                    least = values;
                } else if (differences == fewest) {
                    // the values that are nullable where both are nullable are cheapest too, see
                    // Nullabilities.tryDecide
                    least &= values;
                }
            }
        }
        final List<Nullability> literalNullabilities = literals.stream()
                .map(open::get)
                .collect(ImmutableList.toImmutableList());
        assertThat(meetsAll(least, constraints, equalities)).isTrue();
        assertThat(differences(least, constraints)).isEqualTo(fewest);
        assertThat(nullabilities.tryCheapestCost(literalNullabilities)).contains(new Nullabilities.Cost(0, fewest));
        assertThat(nullabilities.tryDecide()).isTrue();
        for (int index = 0; index < size; index++) {
            assertThat(Nullabilities.isNullable(open.get(index))).isEqualTo(isNullable(least, index));
        }
    }

    /**
     * Returns whether values meet the constraints between two open nullabilities and the equalities.
     */
    private static boolean meetsAll(final int values, @Nonnull final List<Constraint> constraints,
                                    @Nonnull final List<Constraint> equalities) {
        for (final Constraint constraint : constraints) {
            if (constraint.source() >= 0 && constraint.target() >= 0
                    && isNullable(values, constraint.source()) && !isNullable(values, constraint.target())) {
                return false;
            }
        }
        for (final Constraint equality : equalities) {
            if (isNullable(values, equality.source()) != isNullable(values, equality.target())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns the number of constraints whose source is "not nullable" and whose target is "nullable".
     */
    private static int differences(final int values, @Nonnull final List<Constraint> constraints) {
        int differences = 0;
        for (final Constraint constraint : constraints) {
            final boolean sourceIsNullable = constraint.source() != NOT_NULLABLE_SOURCE
                    && isNullable(values, constraint.source());
            final boolean targetIsNullable = constraint.target() == NULLABLE_TARGET
                    || isNullable(values, constraint.target());
            if (!sourceIsNullable && targetIsNullable) {
                differences++;
            }
        }
        return differences;
    }

    private static boolean isNullable(final int values, final int index) {
        return (values >> index & 1) == 1;
    }

    /**
     * A constraint, or an equality, between two nullabilities by their indexes. The source {@link #NOT_NULLABLE_SOURCE}
     * is the constant "not nullable", and the target {@link #NULLABLE_TARGET} is the constant "nullable".
     *
     * @param source the index of the source
     * @param target the index of the target
     */
    private record Constraint(int source, int target) {
    }
}
