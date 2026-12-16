/*
 * GeospatialRTreeScanBoundsAutoQATest.java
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

package com.apple.foundationdb.record.provider.foundationdb;

import com.apple.foundationdb.async.rtree.RTree;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.tuple.Tuple;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;


import static com.apple.foundationdb.record.provider.foundationdb.GeospatialRTreeScanBounds.encodeCoordinate;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional boundary tests for {@link GeospatialRTreeScanBounds}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class GeospatialRTreeScanBoundsAutoQATest {
    private static final long SCALE = 10_000_000L;

    private static RTree.Point point(final double latitude, final double longitude, final long scale) {
        return new RTree.Point(Tuple.from(encodeCoordinate(latitude, scale), encodeCoordinate(longitude, scale)));
    }

    // Degenerate MBR covering exactly one stored point, laid out as (lowLat, lowLon, highLat, highLon).
    private static RTree.Rectangle pointMbr(final RTree.Point point) {
        return new RTree.Rectangle(Tuple.from(point.getCoordinate(0), point.getCoordinate(1),
                point.getCoordinate(0), point.getCoordinate(1)));
    }

    @ParameterizedTest
    @ValueSource(doubles = {179.99999996, -179.99999996})
    void withinDistanceZeroRadiusCenterCellOnSeamKeepsOppositeSeamPoint(final double centerLongitude) {
        // BUG AQA-39: computeRectangles adds the seam rectangle only when the raw west/east longitude is exactly
        // -180/180, so a radius-0 center that rounds into the seam cell prunes the opposite-seam point that
        // containsPosition accepts. Spec: overlapsMbrApproximately javadoc (only false positives, removed by
        // containsPosition).
        // Radius 0 with a center that rounds onto the +/-180 seam cell: containsPosition treats -180 and +180 as the
        // same cell, so pruning must keep a point stored on the other side of the seam.
        final GeospatialRTreeScanBounds bounds =
                GeospatialRTreeScanBounds.withinDistance(TupleRange.ALL, 10.0, centerLongitude, 0.0, SCALE);
        final RTree.Point oppositeSeam = point(10.0, -Math.signum(centerLongitude) * 180.0, SCALE);
        assertThat(bounds.containsPosition(oppositeSeam)).isTrue();
        assertThat(bounds.overlapsMbrApproximately(pointMbr(oppositeSeam))).isTrue();
    }
}
