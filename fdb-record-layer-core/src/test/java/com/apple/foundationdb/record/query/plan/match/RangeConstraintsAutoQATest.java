/*
 * RangeConstraintsAutoQATest.java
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

package com.apple.foundationdb.record.query.plan.match;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.planprotos.PRangeConstraints;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.predicates.RangeConstraints;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.UUID;

import static com.apple.foundationdb.record.query.expressions.Comparisons.Type.EQUALS;
import static com.apple.foundationdb.record.query.expressions.Comparisons.Type.GREATER_THAN;
import static com.apple.foundationdb.record.query.expressions.Comparisons.Type.LESS_THAN;
import static com.apple.foundationdb.record.query.expressions.Comparisons.Type.STARTS_WITH;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link RangeConstraints}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class RangeConstraintsAutoQATest {

    @Test
    void enclosesFollowsCodePointOrderForSupplementaryCharacters() {
        // U+1F600 is above U+FFFD in code point order (used by Comparisons), but below it in UTF-16 order.
        final String emoji = new String(Character.toChars(0x1F600));
        final String replacement = new String(Character.toChars(0xFFFD));
        assertThat(Comparisons.compare(emoji, replacement)).isPositive();

        final RangeConstraints query = simpleRange(EQUALS, emoji);
        assertThat(simpleRange(LESS_THAN, replacement).encloses(query, EvaluationContext.empty())).isFalse();
        assertThat(simpleRange(GREATER_THAN, replacement).encloses(query, EvaluationContext.empty())).isTrue();
    }

    @Test
    void enclosesUsesUnsignedOrderForBytesAndUuids() {
        // Comparisons orders bytes and UUIDs unsigned, so enclosure must use the same order.
        final RangeConstraints bytesQuery = simpleRange(EQUALS, ByteString.copyFrom(new byte[] {(byte)0x80}));
        assertThat(simpleRange(GREATER_THAN, ByteString.copyFrom(new byte[] {0x01}))
                .encloses(bytesQuery, EvaluationContext.empty())).isTrue();
        assertThat(simpleRange(LESS_THAN, ByteString.copyFrom(new byte[] {0x01}))
                .encloses(bytesQuery, EvaluationContext.empty())).isFalse();

        final UUID small = new UUID(1L, 0L);
        final UUID highBit = new UUID(Long.MIN_VALUE, 0L);
        final RangeConstraints uuidQuery = simpleRange(EQUALS, highBit);
        assertThat(simpleRange(GREATER_THAN, small).encloses(uuidQuery, EvaluationContext.empty())).isTrue();
        assertThat(simpleRange(LESS_THAN, small).encloses(uuidQuery, EvaluationContext.empty())).isFalse();
    }

    @Test
    void builderAddMergesEvaluableAndDeferredComparisons() {
        // Builder.add intersects the compilable and deferred comparisons of another range with the builder's own.
        final RangeConstraints.Builder otherBuilder = RangeConstraints.newBuilder();
        assertThat(otherBuilder.addComparisonMaybe(new Comparisons.SimpleComparison(LESS_THAN, 10L))).isTrue();
        assertThat(otherBuilder.addComparisonMaybe(new Comparisons.SimpleComparison(STARTS_WITH, "a"))).isTrue();
        final RangeConstraints other = otherBuilder.build().orElseThrow();

        final RangeConstraints.Builder builder = RangeConstraints.newBuilder();
        assertThat(builder.addComparisonMaybe(new Comparisons.SimpleComparison(GREATER_THAN, 20L))).isTrue();
        builder.add(other);
        final RangeConstraints merged = builder.build().orElseThrow();

        assertThat(merged.getComparisons()).hasSize(3);
        assertThat(merged.getDeferredRanges()).hasSize(1);
        assertThat(merged.isCompileTimeEvaluable()).isFalse();

        // Without the deferred part the merged compilable range (20, +inf) & (-inf, 10) is empty.
        final RangeConstraints.Builder compilableOnly = RangeConstraints.newBuilder();
        assertThat(compilableOnly.addComparisonMaybe(new Comparisons.SimpleComparison(GREATER_THAN, 20L))).isTrue();
        compilableOnly.add(simpleRange(LESS_THAN, 10L));
        assertThat(compilableOnly.build().orElseThrow().isEmpty(EvaluationContext.empty())).isTrue();
    }

    @Test
    void entireRangeFromProtoEnclosesEverything() {
        // A proto without an evaluable range and without deferred ranges is the entire range ("null = entire range").
        final RangeConstraints entire = RangeConstraints.fromProto(PlanSerializationContext.newForCurrentMode(),
                PRangeConstraints.getDefaultInstance());
        assertThat(entire.encloses(simpleRange(EQUALS, 5L), EvaluationContext.empty())).isTrue();
        assertThat(entire.encloses(entire, EvaluationContext.empty())).isTrue();
        assertThat(simpleRange(EQUALS, 5L).encloses(entire, EvaluationContext.empty())).isFalse();
    }

    @Test
    void compileTimeEvalOfLiteralComparandsPreservesEnclosure() {
        // compileTimeEval replaces literal ValueComparisons by SimpleComparisons; the range must stay the same.
        final RangeConstraints.Builder builder = RangeConstraints.newBuilder();
        assertThat(builder.addComparisonMaybe(new Comparisons.ValueComparison(GREATER_THAN, new LiteralValue<>(1L)))).isTrue();
        assertThat(builder.addComparisonMaybe(new Comparisons.ValueComparison(LESS_THAN, new LiteralValue<>(10L)))).isTrue();
        final RangeConstraints range = builder.build().orElseThrow();
        final RangeConstraints evaluated = range.compileTimeEval(EvaluationContext.empty());

        assertThat(evaluated.getComparisons()).allMatch(Comparisons.SimpleComparison.class::isInstance);
        assertThat(evaluated.encloses(range, EvaluationContext.empty())).isTrue();
        assertThat(range.encloses(evaluated, EvaluationContext.empty())).isTrue();
        assertThat(evaluated.encloses(simpleRange(EQUALS, 10L), EvaluationContext.empty())).isFalse();
        assertThat(evaluated.encloses(simpleRange(EQUALS, 5L), EvaluationContext.empty())).isTrue();
    }

    @Nonnull
    private static RangeConstraints simpleRange(@Nonnull Comparisons.Type type, @Nonnull Object comparand) {
        final RangeConstraints.Builder builder = RangeConstraints.newBuilder();
        assertThat(builder.addComparisonMaybe(new Comparisons.SimpleComparison(type, comparand))).isTrue();
        return builder.build().orElseThrow();
    }
}
