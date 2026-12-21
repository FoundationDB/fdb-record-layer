/*
 * CompensationAutoQATest.java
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

import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.PredicateMultiMap.PredicateCompensationFunction;
import com.apple.foundationdb.record.query.plan.cascades.PredicateMultiMap.ResultCompensationFunction;
import com.apple.foundationdb.record.query.plan.cascades.expressions.FullUnorderedScanExpression;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ValuePredicate;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link Compensation} combining operations.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class CompensationAutoQATest {
    @Test
    void unionOfPossibleWithImpossibleIsImpossible() {
        // BUG AQA-71: IMPOSSIBLE does not override union, so a needed compensation unioned with it yields a composite
        // whose isImpossible() is false. Spec: Compensation.impossibleCompensation javadoc
        // (Compensation.java:409-416); WithSelectCompensation.union (638-641); SelectExpression.compensate (845-866).
        // a needed, possible compensation unioned with the impossible compensation must be impossible
        final var possible = possibleForMatch();
        assertThat(possible.isImpossible()).isFalse();

        final var unioned = possible.union(Compensation.impossibleCompensation());
        assertThat(unioned.isImpossible()).isTrue();
    }

    @Test
    void unionOfImpossibleWithPossibleIsImpossible() {
        // BUG AQA-71: same as unionOfPossibleWithImpossibleIsImpossible. Spec: Compensation.impossibleCompensation
        // javadoc (Compensation.java:409-416); WithSelectCompensation.union (638-641); SelectExpression.compensate
        // (845-866).
        // the impossible compensation unioned with a needed, possible compensation must be impossible
        final var unioned = Compensation.impossibleCompensation().union(possibleForMatch());
        assertThat(unioned.isImpossible()).isTrue();
    }

    @Test
    void intersectWithImpossibleOnEitherSideReturnsOtherCompensation() {
        // the impossible compensation is the identity of intersection from both sides
        final var possible = possibleForMatch();
        assertThat(Compensation.impossibleCompensation().intersect(possible)).isSameAs(possible);
        assertThat(possible.intersect(Compensation.impossibleCompensation())).isSameAs(possible);
    }

    @Test
    void unionOfCompensationsWithUnmatchedForEachQuantifierIsImpossible() {
        // unioning a compensation that has an unmatched for-each quantifier yields the impossible compensation
        final var memoizer = Memoizer.noMemoization(PlannerStage.PLANNED);
        final var a = CorrelationIdentifier.of("a");
        final var quantifier = Quantifier.forEach(memoizer.memoizeExploratoryExpression(fuse()), a);
        final var unmatched =
                Quantifier.forEach(memoizer.memoizeExploratoryExpression(fuse()), CorrelationIdentifier.of("u"));
        final var predicate = predicateOver(a, Comparisons.Type.EQUALS);
        final var map = new LinkedIdentityMap<QueryPredicate, PredicateCompensationFunction>();
        map.put(predicate, PredicateCompensationFunction.ofPredicate(predicate));
        final var withUnmatched =
                Compensation.noCompensation()
                        .derived(false, map, ImmutableList.of(quantifier), ImmutableSet.of(unmatched),
                                ImmutableSet.of(a), ResultCompensationFunction.noCompensationNeeded(),
                                GroupByMappings.empty());

        assertThat(withUnmatched.union(possibleForMatch(quantifier)).isImpossible()).isTrue();
        assertThat(possibleForMatch(quantifier).union(withUnmatched).isImpossible()).isTrue();
    }

    @Nonnull
    private static Compensation possibleForMatch() {
        final var memoizer = Memoizer.noMemoization(PlannerStage.PLANNED);
        return possibleForMatch(Quantifier.forEach(memoizer.memoizeExploratoryExpression(fuse()),
                CorrelationIdentifier.of("a")));
    }

    @Nonnull
    private static Compensation possibleForMatch(@Nonnull final Quantifier quantifier) {
        final var a = quantifier.getAlias();
        final var predicate = predicateOver(a, Comparisons.Type.LESS_THAN);
        final var map = new LinkedIdentityMap<QueryPredicate, PredicateCompensationFunction>();
        map.put(predicate, PredicateCompensationFunction.ofPredicate(predicate));
        return Compensation.noCompensation()
                .derived(false, map, ImmutableList.of(quantifier), ImmutableSet.of(), ImmutableSet.of(a),
                        ResultCompensationFunction.noCompensationNeeded(), GroupByMappings.empty());
    }

    @Nonnull
    private static ValuePredicate predicateOver(@Nonnull final CorrelationIdentifier alias,
                                                @Nonnull final Comparisons.Type type) {
        return new ValuePredicate(
                FieldValue.ofFieldName(QuantifiedObjectValue.of(alias, RuleTestHelper.TYPE_S), "one"),
                new Comparisons.SimpleComparison(type, (long)5));
    }

    @Nonnull
    private static FullUnorderedScanExpression fuse() {
        return new FullUnorderedScanExpression(ImmutableSet.of("someType"), RuleTestHelper.TYPE_S, new AccessHints());
    }
}
