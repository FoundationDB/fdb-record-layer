/*
 * CardinalitiesPropertyAutoQATest.java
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

package com.apple.foundationdb.record.query.plan.cascades.properties;

import com.apple.foundationdb.record.query.plan.cascades.AccessHints;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.expressions.FullUnorderedScanExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.LogicalIntersectionExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.TableFunctionExpression;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ConstantPredicate;
import com.apple.foundationdb.record.query.plan.cascades.properties.CardinalitiesProperty.Cardinalities;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.RangeValue;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPredicatesFilterPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryRangePlan;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;

import static com.apple.foundationdb.record.query.plan.cascades.properties.CardinalitiesProperty.cardinalities;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link CardinalitiesProperty}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class CardinalitiesPropertyAutoQATest {

    @Nonnull
    private static TableFunctionExpression range(final long beginInclusive, final long endExclusive, final long step) {
        final RangeValue rangeValue = (RangeValue)new RangeValue.RangeFn()
                .encapsulate(CallSiteArguments.ofPositional(LiteralValue.ofScalar(beginInclusive),
                        LiteralValue.ofScalar(endExclusive), LiteralValue.ofScalar(step)));
        return new TableFunctionExpression(rangeValue);
    }

    @Nonnull
    private static Quantifier.ForEach rangeQuantifier(final long endExclusive) {
        return Quantifier.forEach(Reference.initialOf(range(0L, endExclusive, 1L)));
    }

    @Nonnull
    private static Quantifier.ForEach unknownCardinalityQuantifier() {
        final FullUnorderedScanExpression scan = new FullUnorderedScanExpression(
                ImmutableSet.of("T"), Type.Record.fromFields(ImmutableList.of()), new AccessHints());
        return Quantifier.forEach(Reference.initialOf(scan));
    }

    @Test
    void rangeWithStepNotDividingLengthCountsAllElements() {
        // BUG AQA-81: RangeValue.getCardinalities uses Math.floorDiv(end - begin, step), but the cursor emits ceil((end
        // - begin) / step) rows. Spec: RangeValue javadoc (inclusive start, exclusive end, step) and
        // RangeValue.Cursor.getNext.
        // range(0, 10, 3) produces 0, 3, 6, 9: the cardinality must be exactly 4
        final Cardinalities result = cardinalities().evaluate(range(0L, 10L, 3L));

        assertThat(result.getMinCardinality().getCardinality()).isEqualTo(4L);
        assertThat(result.getMaxCardinality().getCardinality()).isEqualTo(4L);
    }

    @Test
    void rangeWithBeginAfterEndHasZeroCardinality() {
        // BUG AQA-81: the same floorDiv gives -3 for range(5, 2), and Cardinality.ofCardinality throws
        // IllegalArgumentException, which getCardinalities does not catch. Spec: RangeValue.checkValidRange allows
        // begin > end and the cursor returns no rows; getCardinalities falls back to unknown on RecordCoreException.
        // range(5, 2) produces no rows: its cardinality must be zero (and computing it must not throw)
        final Cardinalities result = cardinalities().evaluate(range(5L, 2L, 1L));

        assertThat(result.getMinCardinality().getCardinality()).isEqualTo(0L);
        assertThat(result.getMaxCardinality().getCardinality()).isEqualTo(0L);
    }

    @Test
    void intersectionMaxCardinalityDoesNotDependOnChildOrder() {
        // BUG AQA-82: CardinalitiesProperty.intersectCardinalities replaces a known max cardinality with unknown when a
        // later member's max is unknown, so the result depends on child order. Spec: intersectCardinalities comment
        // ("If the cardinality in one member is unknown but not in the other, we'll take the more constraining one").
        // the intersection of range(1) with an unbounded scan is bounded by 1, whichever child comes first
        final Cardinalities unknownFirst = cardinalities().evaluate(LogicalIntersectionExpression.fromQuantifiers(
                ImmutableList.of(unknownCardinalityQuantifier(), rangeQuantifier(1L)), ImmutableList.of()));
        final Cardinalities knownFirst = cardinalities().evaluate(LogicalIntersectionExpression.fromQuantifiers(
                ImmutableList.of(rangeQuantifier(1L), unknownCardinalityQuantifier()), ImmutableList.of()));

        assertThat(unknownFirst.getMaxCardinality().getCardinality()).isEqualTo(1L);
        assertThat(knownFirst.getMaxCardinality().isUnknown()).isFalse();
        assertThat(knownFirst.getMaxCardinality().getCardinality()).isEqualTo(1L);
    }

    @Test
    void predicatesFilterPlanHasZeroMinCardinality() {
        // BUG AQA-83: visitRecordQueryPredicatesFilterPlan returns cardinalitiesFromChild.floor(0L), which is a no-op,
        // so the filter keeps the child's min cardinality (regression from 9e8e9d9ce). Spec: Cardinalities.floor
        // javadoc ("minimum and maximum are each raised to at least minimum"); visitRecordQueryFilterPlan sets min 0.
        // a filter can drop every row of its child, so its minimum cardinality must be 0 (as for RecordQueryFilterPlan)
        final RecordQueryRangePlan rangePlan = new RecordQueryRangePlan(LiteralValue.ofScalar(3));
        assertThat(cardinalities().evaluate(rangePlan).getMinCardinality().getCardinality()).isEqualTo(3L);
        final RecordQueryPredicatesFilterPlan filterPlan = new RecordQueryPredicatesFilterPlan(
                Quantifier.physical(Reference.plannedOf(rangePlan)), ImmutableList.of(ConstantPredicate.FALSE));

        final Cardinalities result = cardinalities().evaluate(filterPlan);

        assertThat(result.getMinCardinality().getCardinality()).isEqualTo(0L);
        assertThat(result.getMaxCardinality().getCardinality()).isEqualTo(3L);
    }
}
