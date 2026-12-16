/*
 * QueryPredicateAutoQATest.java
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

package com.apple.foundationdb.record.query.plan.cascades.predicates;

import com.apple.foundationdb.record.Bindings;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.ValueEquivalence;
import com.apple.foundationdb.record.query.plan.cascades.predicates.simplification.ConstantFoldingRuleSet;
import com.apple.foundationdb.record.query.plan.cascades.predicates.simplification.DefaultQueryPredicateRuleSet;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.ConstantObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.NullValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.simplification.Simplification;
import com.apple.foundationdb.record.query.plan.serialization.DefaultPlanSerializationRegistry;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.Map;

import static com.apple.foundationdb.record.query.plan.cascades.predicates.NotPredicate.not;
import static com.apple.foundationdb.record.query.plan.cascades.values.ValueTestHelpers.field;
import static com.apple.foundationdb.record.query.plan.cascades.values.ValueTestHelpers.qov;
import static com.apple.foundationdb.record.query.plan.cascades.values.ValueTestHelpers.rcv;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for the {@link QueryPredicate} implementations.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class QueryPredicateAutoQATest {

    @Nonnull
    private static ValuePredicate stringEquals(@Nonnull final Value value, @Nonnull final String comparand) {
        return new ValuePredicate(value, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, comparand));
    }

    @Test
    void predicateWithValueAndRangesIsNullRangeOnNullValueIsTrue() {
        // BUG AQA-23: PredicateWithValueAndRanges.eval returns NULL for a NULL value before checking an IS NULL range.
        // Spec: SQL three-valued logic; ConstantFoldingPredicateWithRangesRule javadoc (NULL IS NULL -> TRUE).
        // A NULL value lies in the IS NULL range: eval must agree with the residual predicate (NULL IS NULL is TRUE).
        final Value nullLiteral = new LiteralValue<>(Type.primitiveType(Type.TypeCode.INT, true), null);
        final RangeConstraints.Builder rangeBuilder = RangeConstraints.newBuilder();
        assertThat(rangeBuilder.addComparisonMaybe(new Comparisons.NullComparison(Comparisons.Type.IS_NULL))).isTrue();
        final PredicateWithValueAndRanges predicate =
                PredicateWithValueAndRanges.ofRanges(nullLiteral, ImmutableSet.of(rangeBuilder.build().orElseThrow()));

        final EvaluationContext context = EvaluationContext.empty();
        assertThat(predicate.toResidualPredicate().eval(null, context)).isTrue();
        assertThat(predicate.eval(null, context)).isTrue();
    }

    @Test
    void andSemanticEqualsUnderAliasMapRequiresAllChildrenOfOtherMatched() {
        // BUG AQA-24: ValueEquivalence.semanticEquals(Set, Set) checks sizes and that each left element has some match,
        // not a bijection, so AND semanticEquals is asymmetric. Spec: Correlated#semanticEquals javadoc.
        // AND(q1.a = 'x', q2.a = 'x') must not equal AND(q2.a = 'x', q2.b = 'y') under q1 -> q2: nothing matches q2.b = 'y'.
        final Type recordType = rcv().getResultType();
        final CorrelationIdentifier q1 = CorrelationIdentifier.of("q1");
        final CorrelationIdentifier q2 = CorrelationIdentifier.of("q2");
        final Value q1Value = QuantifiedObjectValue.of(q1, recordType);
        final Value q2Value = QuantifiedObjectValue.of(q2, recordType);

        final QueryPredicate left = AndPredicate.and(stringEquals(field(q1Value, "a"), "x"),
                stringEquals(field(q2Value, "a"), "x"));
        final QueryPredicate right = AndPredicate.and(stringEquals(field(q2Value, "a"), "x"),
                stringEquals(field(q2Value, "b"), "y"));
        final AliasMap aliasMap = AliasMap.ofAliases(q1, q2);

        assertThat(right.semanticEquals(left, aliasMap.inverse())).isFalse();
        assertThat(left.semanticEquals(right, aliasMap)).isFalse();
    }

    @Test
    void constantFoldingOfExcludedMiddleOverNullKeepsNull() {
        // (NULL = 'x') OR NOT (NULL = 'x') is NULL under three-valued logic, so it must not fold to TRUE.
        final ValuePredicate nullEqualsX = stringEquals(new NullValue(Type.primitiveType(Type.TypeCode.STRING, true)), "x");
        final QueryPredicate predicate = OrPredicate.or(nullEqualsX, not(nullEqualsX));
        final EvaluationContext context = EvaluationContext.empty();
        assertThat(predicate.eval(null, context)).isNull();

        final QueryPredicate simplified = Simplification.optimize(predicate, context, AliasMap.emptyMap(),
                ImmutableSet.of(), ConstantFoldingRuleSet.ofSimplificationRules()).get();
        assertThat(simplified.isTautology()).isFalse();
        assertThat(simplified.eval(null, context)).isNull();
    }

    @Test
    void deMorganOverNullOperandPreservesEvaluation() {
        // NOT (p OR FALSE) and NOT (p AND q) with p evaluating to NULL keep their value after default simplification.
        final ValuePredicate nullEqualsX = stringEquals(new NullValue(Type.primitiveType(Type.TypeCode.STRING, true)), "x");
        final ValuePredicate literalEqualsX = stringEquals(LiteralValue.ofScalar("x"), "x");
        final EvaluationContext context = EvaluationContext.empty();
        for (final QueryPredicate predicate : new QueryPredicate[] {
                not(OrPredicate.or(nullEqualsX, ConstantPredicate.FALSE)),
                not(AndPredicate.and(nullEqualsX, literalEqualsX)),
                not(not(nullEqualsX))}) {
            final Boolean expected = predicate.eval(null, context);
            final QueryPredicate simplified = Simplification.optimize(predicate, context, AliasMap.emptyMap(),
                    ImmutableSet.of(), DefaultQueryPredicateRuleSet.ofSimplificationRules()).get();
            assertThat(simplified.eval(null, context)).as("simplified %s to %s", predicate, simplified).isEqualTo(expected);
        }
    }

    @Test
    void constantPredicateNullSurvivesSerialization() {
        // Serializing ConstantPredicate.NULL must not turn it into TRUE or FALSE.
        final PlanSerializationContext serializationContext =
                new PlanSerializationContext(DefaultPlanSerializationRegistry.INSTANCE, PlanHashable.CURRENT_FOR_CONTINUATION);
        for (final ConstantPredicate constant : new ConstantPredicate[] {ConstantPredicate.NULL, ConstantPredicate.FALSE, ConstantPredicate.TRUE}) {
            final ConstantPredicate roundTripped =
                    ConstantPredicate.fromProto(serializationContext, constant.toProto(serializationContext));
            assertThat(roundTripped).isEqualTo(constant);
            assertThat(roundTripped.eval(null, EvaluationContext.empty())).isEqualTo(constant.eval(null, EvaluationContext.empty()));
        }
    }

    @Nonnull
    private static RangeConstraints range(@Nonnull final Comparisons.Comparison... comparisons) {
        final RangeConstraints.Builder builder = RangeConstraints.newBuilder();
        for (final Comparisons.Comparison comparison : comparisons) {
            assertThat(builder.addComparisonMaybe(comparison)).isTrue();
        }
        return builder.build().orElseThrow();
    }

    @Nonnull
    private static Comparisons.Comparison simple(@Nonnull final Comparisons.Type type, @Nonnull final Object comparand) {
        return new Comparisons.SimpleComparison(type, comparand);
    }

    @Test
    void rangeConstraintsSemanticHashCodeConsistentWithSemanticEquals() {
        // BUG AQA-32: RangeConstraints.semanticHashCode hashes CompilableRange, which has no equals/hashCode, so two
        // semantically equal ranges get different (identity, per-run) hash codes. Spec: Correlated#semanticHashCode javadoc.
        // Two RangeConstraints built from the same comparisons are semantically equal, so their semantic hash codes
        // (Correlated#semanticHashCode: consistent with semanticEquals, no identity hashing) must be equal.
        final RangeConstraints first = range(simple(Comparisons.Type.GREATER_THAN, 5));
        final RangeConstraints second = range(simple(Comparisons.Type.GREATER_THAN, 5));
        assertThat(first.semanticEquals(second, AliasMap.emptyMap())).isTrue();
        assertThat(first.semanticHashCode()).isEqualTo(second.semanticHashCode());
    }

    @Test
    void rangeConstraintsProtoRoundTripOfSingleComparison() {
        // ofComparisonMaybe builds a range for scan-prefix comparisons only, and fromProto(toProto(r)) is semantically r.
        assertThat(RangeConstraints.ofComparisonMaybe(simple(Comparisons.Type.NOT_EQUALS, 5))).isEmpty();
        final PlanSerializationContext serializationContext =
                new PlanSerializationContext(DefaultPlanSerializationRegistry.INSTANCE, PlanHashable.CURRENT_FOR_CONTINUATION);
        for (final Comparisons.Comparison comparison : new Comparisons.Comparison[] {
                simple(Comparisons.Type.EQUALS, 5),
                new Comparisons.NullComparison(Comparisons.Type.IS_NULL),
                simple(Comparisons.Type.STARTS_WITH, "a")}) {
            final RangeConstraints original = RangeConstraints.ofComparisonMaybe(comparison).orElseThrow();
            final RangeConstraints roundTripped = RangeConstraints.fromProto(serializationContext, original.toProto(serializationContext));
            assertThat(roundTripped.getComparisons()).isEqualTo(original.getComparisons());
            assertThat(roundTripped.getDeferredRanges()).isEqualTo(original.getDeferredRanges());
            assertThat(roundTripped.semanticEquals(original, AliasMap.emptyMap())).isTrue();
            assertThat(roundTripped.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                    .isEqualTo(original.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
        }
    }

    @Test
    void compiledRangeMergingWithNullRanges() {
        // Intersections of value ranges with IS NULL / NOT NULL, adjacent and single-point ranges compile as expected.
        final EvaluationContext context = EvaluationContext.empty();
        final Comparisons.Comparison isNull = new Comparisons.NullComparison(Comparisons.Type.IS_NULL);
        final Comparisons.Comparison notNull = new Comparisons.NullComparison(Comparisons.Type.NOT_NULL);
        assertThat(range(isNull, notNull).isEmpty(context)).isTrue();
        assertThat(range(isNull, simple(Comparisons.Type.EQUALS, 5)).isEmpty(context)).isTrue();
        assertThat(range(notNull, simple(Comparisons.Type.EQUALS, 5)).isEmpty(context)).isFalse();
        assertThat(range(simple(Comparisons.Type.LESS_THAN, 5), simple(Comparisons.Type.GREATER_THAN_OR_EQUALS, 5)).isEmpty(context)).isTrue();
        assertThat(range(simple(Comparisons.Type.LESS_THAN_OR_EQUALS, 5), simple(Comparisons.Type.GREATER_THAN, 5)).isEmpty(context)).isTrue();
        assertThat(range(simple(Comparisons.Type.LESS_THAN_OR_EQUALS, 5), simple(Comparisons.Type.GREATER_THAN_OR_EQUALS, 5)).isEmpty(context)).isFalse();
        assertThat(range(simple(Comparisons.Type.LESS_THAN, 3), simple(Comparisons.Type.GREATER_THAN, 7)).isEmpty(context)).isTrue();

        assertThat(range(notNull).encloses(range(simple(Comparisons.Type.EQUALS, 5)), context)).isTrue();
        assertThat(range(notNull).encloses(range(isNull), context)).isFalse();
        assertThat(range(isNull).encloses(range(isNull), context)).isTrue();
        assertThat(range(simple(Comparisons.Type.GREATER_THAN, 0)).encloses(range(notNull), context)).isFalse();
    }

    @Test
    void isNullDoesNotImplyLessThanCandidate() {
        // BUG AQA-49: RangeConstraints uses tuple order (NULL lowest), so Range.lessThan encloses singleton(NULL) and
        // x IS NULL is said to imply a filtered-index predicate x < c; Cascades can then answer IS NULL from a sparse
        // index that has no NULL entries (0 rows). Spec: QueryPredicate.impliesCandidatePredicateMaybe @return; SQL
        // three-valued logic (NULL < c is not TRUE).
        // x IS NULL does not imply x < 'm' (NULL < 'm' is not TRUE), so the query predicate must not map to a filtered
        // index whose filter is x < 'm': that index has no entries for rows where x is NULL.
        final Value value = field(qov(), "a");
        final PredicateWithValueAndRanges query = PredicateWithValueAndRanges.sargable(value,
                range(new Comparisons.NullComparison(Comparisons.Type.IS_NULL)));
        final PredicateWithValueAndRanges candidate = PredicateWithValueAndRanges.sargable(value,
                range(simple(Comparisons.Type.LESS_THAN, "m")));

        assertThat(query.impliesCandidatePredicateMaybe(ValueEquivalence.empty(), query, candidate, EvaluationContext.empty()))
                .isEmpty();
    }

    @Test
    void predicateWithValueAndRangesEvalWithConstantAndLiteralComparands() {
        // A range mixing a constant-object-value comparand and a literal-value comparand is still evaluated:
        // 5 is in (> 3 AND < $c) with $c = 10, and 15 is not.
        final CorrelationIdentifier constantAlias = CorrelationIdentifier.uniqueId();
        final EvaluationContext context = EvaluationContext.forBinding(
                Bindings.Internal.CONSTANT.bindingName(constantAlias.getId()), Map.of("c", 10));
        final Value constant = ConstantObjectValue.of(constantAlias, "c", Type.primitiveType(Type.TypeCode.INT, false));
        final RangeConstraints mixedRange = range(
                new Comparisons.ValueComparison(Comparisons.Type.GREATER_THAN, LiteralValue.ofScalar(3)),
                new Comparisons.ValueComparison(Comparisons.Type.LESS_THAN, constant));
        assertThat(mixedRange.isCompileTimeEvaluable()).isTrue();

        assertThat(PredicateWithValueAndRanges.ofRanges(LiteralValue.ofScalar(5), ImmutableSet.of(mixedRange)).eval(null, context))
                .isTrue();
        assertThat(PredicateWithValueAndRanges.ofRanges(LiteralValue.ofScalar(15), ImmutableSet.of(mixedRange)).eval(null, context))
                .isFalse();
    }
}
