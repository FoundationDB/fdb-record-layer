/*
 * HaversineDistanceValueAutoQATest.java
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

package com.apple.foundationdb.record.query.plan.cascades.values;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.provider.foundationdb.GeospatialRTreeScanBounds;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ValuePredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Additional tests for {@link HaversineDistanceValue}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class HaversineDistanceValueAutoQATest {

    private static final double APPLE_LAT = 37.3346;
    private static final double APPLE_LON = -122.0090;
    private static final double GG_LAT = 37.8199;
    private static final double GG_LON = -122.4783;

    @Test
    void fourArgFormEvalReturnsNullWhenAnyCoordinateIsNull() {
        // Each of the four positions evaluating to null yields a null distance rather than an exception.
        for (int nullPosition = 0; nullPosition < 4; nullPosition++) {
            final Value[] args = new Value[4];
            for (int i = 0; i < 4; i++) {
                args[i] = i == nullPosition
                          ? new NullValue(Type.primitiveType(Type.TypeCode.DOUBLE))
                          : LiteralValue.ofScalar(1.0);
            }
            final var value = new HaversineDistanceValue(args[0], args[1], args[2], args[3]);
            Assertions.assertNull(value.evalWithoutStore(EvaluationContext.empty()), "null at position " + nullPosition);
        }
    }

    @Test
    void fourArgFormEvalIsCorrectAcrossAntimeridian() {
        // One degree of longitude straddling the antimeridian must equal one degree straddling the prime meridian.
        final var acrossSeam = new HaversineDistanceValue(
                LiteralValue.ofScalar(10.0), LiteralValue.ofScalar(179.5),
                LiteralValue.ofScalar(10.0), LiteralValue.ofScalar(-179.5));
        final var acrossPrime = new HaversineDistanceValue(
                LiteralValue.ofScalar(10.0), LiteralValue.ofScalar(-0.5),
                LiteralValue.ofScalar(10.0), LiteralValue.ofScalar(0.5));

        final double seam = (Double) acrossSeam.evalWithoutStore(EvaluationContext.empty());
        final double prime = (Double) acrossPrime.evalWithoutStore(EvaluationContext.empty());
        Assertions.assertEquals(prime, seam, 1.0e-6);
        Assertions.assertTrue(seam > 100_000.0 && seam < 120_000.0, "unexpected distance " + seam);
    }

    @Test
    void swappedGreaterThanOrEqualsComparisonProducesWithinDistancePredicate() {
        // radius >= haversine(...) is the mirror of haversine(...) <= radius and must be absorbed the same way.
        final var latColumn = LiteralValue.ofScalar(0.0);
        final var lonColumn = LiteralValue.ofScalar(1.0);
        final var centerLat = LiteralValue.ofScalar(APPLE_LAT);
        final var centerLon = LiteralValue.ofScalar(APPLE_LON);
        final var radius = LiteralValue.ofScalar(1_000.0);
        final var haversine = new HaversineDistanceValue(latColumn, lonColumn, centerLat, centerLon);

        final var relOp = (RelOpValue) new RelOpValue.GteFn().encapsulate(CallSiteArguments.ofPositional(radius, haversine));
        final QueryPredicate predicate = relOp.toQueryPredicate(null, Quantifier.current()).orElseThrow();

        Assertions.assertInstanceOf(ValuePredicate.class, predicate);
        final var comparison = ((ValuePredicate) predicate).getComparison();
        Assertions.assertInstanceOf(Comparisons.WithinDistanceComparison.class, comparison);
        Assertions.assertSame(radius, ((Comparisons.WithinDistanceComparison) comparison).getRadiusMetersValue());
    }

    @Test
    void constantHaversineComparisonPredicateIsEvaluable() {
        // BUG AQA-36: same defect, another trigger: RelOpValue.toQueryPredicate calls
        // HaversineDistanceValue.transformComparisonMaybe before constant folding, so a comparison over constants also
        // becomes the unevaluable 2-arg placeholder. Spec: HaversineDistanceValue class javadoc ("#eval computes the
        // great-circle distance so the predicate can be evaluated without an index").
        // A haversine <= radius comparison over constants only has no index-side column; the predicate it turns into
        // must still evaluate (here to TRUE: the two points are ~67 km apart).
        final var haversine = new HaversineDistanceValue(
                LiteralValue.ofScalar(APPLE_LAT), LiteralValue.ofScalar(APPLE_LON),
                LiteralValue.ofScalar(GG_LAT), LiteralValue.ofScalar(GG_LON));
        Assertions.assertTrue(
                GeospatialRTreeScanBounds.haversineMeters(APPLE_LAT, APPLE_LON, GG_LAT, GG_LON) < 100_000.0);
        final var relOp = (RelOpValue) new RelOpValue.LteFn().encapsulate(
                CallSiteArguments.ofPositional(haversine, LiteralValue.ofScalar(100_000.0)));

        final QueryPredicate predicate = relOp.toQueryPredicate(TypeRepository.empty(), Quantifier.current())
                .orElseThrow();

        Assertions.assertEquals(Boolean.TRUE, predicate.eval(null, EvaluationContext.empty()));
    }
}
