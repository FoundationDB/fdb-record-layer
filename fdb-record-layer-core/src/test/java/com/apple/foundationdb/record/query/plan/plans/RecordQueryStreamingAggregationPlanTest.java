/*
 * RecordQueryStreamingAggregationPlanTest.java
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

package com.apple.foundationdb.record.query.plan.plans;

import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.query.plan.ScanComparisons;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.CountValue;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.NumericAggregationValue;
import com.apple.foundationdb.record.query.plan.cascades.values.RecordConstructorValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

class RecordQueryStreamingAggregationPlanTest {

    private static RecordQueryScanPlan scanPlanOver(final Type flowedType, final String recordType) {
        return new RecordQueryScanPlan(ImmutableSet.of(recordType), flowedType, null, ScanComparisons.EMPTY, false, false);
    }

    private static Type recordTypeWith(final Type.TypeCode fieldType) {
        return Type.Record.fromFields(false, List.of(
                Type.Record.Field.of(Type.primitiveType(fieldType), Optional.of("a"))));
    }

    @Test
    void withChildReplacesInnerPlanButPreservesGroupingAndAggregateState() {
        final var recordType = recordTypeWith(Type.TypeCode.LONG);
        final var alias = CorrelationIdentifier.of("q");
        final var originalQuantifier = Quantifier.physical(Reference.plannedOf(scanPlanOver(recordType, "R")), alias);
        final var aggregateValue = new CountValue(originalQuantifier.getFlowedObjectValue());
        final var originalPlan = RecordQueryStreamingAggregationPlan.ofFlattened(originalQuantifier, null, aggregateValue);

        final var newChildPlan = scanPlanOver(recordType, "S");
        final var withNewChild = originalPlan.withChild(Reference.plannedOf(newChildPlan));

        assertSame(newChildPlan, withNewChild.getInner().getRangesOverPlan());
        assertEquals(alias, withNewChild.getInner().getAlias());
        assertNotSame(originalPlan.getInner(), withNewChild.getInner());

        assertSame(originalPlan.getGroupingValue(), withNewChild.getGroupingValue());
        assertSame(originalPlan.getAggregateValue(), withNewChild.getAggregateValue());
        assertSame(originalPlan.getGroupingKeyAlias(), withNewChild.getGroupingKeyAlias());
        assertSame(originalPlan.getAggregateAlias(), withNewChild.getAggregateAlias());
        assertSame(originalPlan.getCompleteResultValue(), withNewChild.getCompleteResultValue());
    }

    /**
     * A grouped streaming aggregation over BIT_OR() and BIT_AND() survives a round-trip through its proto
     * representation, with both aggregates deserialized as themselves.
     */
    @Test
    void serializationRoundTripWithBitwiseAggregatesPreservesPlan() {
        final var recordType = Type.Record.fromFields(false, List.of(
                Type.Record.Field.of(Type.primitiveType(Type.TypeCode.LONG), Optional.of("g")),
                Type.Record.Field.of(Type.primitiveType(Type.TypeCode.INT), Optional.of("i")),
                Type.Record.Field.of(Type.primitiveType(Type.TypeCode.LONG), Optional.of("l"))));
        final var quantifier = Quantifier.physical(Reference.plannedOf(scanPlanOver(recordType, "R")), CorrelationIdentifier.of("q"));
        final var flowed = quantifier.getFlowedObjectValue();
        final var aggregateValue = RecordConstructorValue.ofUnnamed(List.of(
                new NumericAggregationValue.BitOr(NumericAggregationValue.PhysicalOperator.BIT_OR_I, FieldValue.ofFieldName(flowed, "i")),
                new NumericAggregationValue.BitOr(NumericAggregationValue.PhysicalOperator.BIT_OR_L, FieldValue.ofFieldName(flowed, "l")),
                new NumericAggregationValue.BitAnd(NumericAggregationValue.PhysicalOperator.BIT_AND_I, FieldValue.ofFieldName(flowed, "i")),
                new NumericAggregationValue.BitAnd(NumericAggregationValue.PhysicalOperator.BIT_AND_L, FieldValue.ofFieldName(flowed, "l"))));
        final var groupingValue = RecordConstructorValue.ofUnnamed(List.of(FieldValue.ofFieldName(flowed, "g")));
        final var plan = RecordQueryStreamingAggregationPlan.ofFlattened(quantifier, groupingValue, aggregateValue);

        final var serializationContext = PlanSerializationContext.newForCurrentMode();
        final RecordQueryPlan deserialized = RecordQueryPlan.fromRecordQueryPlanProto(serializationContext,
                plan.toRecordQueryPlanProto(serializationContext));

        assertThat(deserialized).isInstanceOf(RecordQueryStreamingAggregationPlan.class);
        final var deserializedPlan = (RecordQueryStreamingAggregationPlan)deserialized;
        assertThat(deserializedPlan.getAggregateValue()).isEqualTo(plan.getAggregateValue());
        assertThat(deserializedPlan.getAggregateValue().getChildren())
                .map(Value::getClass)
                .containsExactly(NumericAggregationValue.BitOr.class, NumericAggregationValue.BitOr.class,
                        NumericAggregationValue.BitAnd.class, NumericAggregationValue.BitAnd.class);
        assertThat(deserializedPlan.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isEqualTo(plan.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
    }
}
