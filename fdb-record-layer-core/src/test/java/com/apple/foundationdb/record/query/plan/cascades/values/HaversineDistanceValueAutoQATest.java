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
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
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
