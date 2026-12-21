/*
 * GeospatialRTreeIndexAutoQATest.java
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

package com.apple.foundationdb.record.provider.foundationdb.indexes;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecordsGeoProto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexOptions;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecord;
import com.apple.foundationdb.record.provider.foundationdb.GeospatialRTreeScanBounds;
import com.apple.foundationdb.record.provider.foundationdb.query.DualPlannerTest;
import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.expressions.DoubleValueOrParameter;
import com.apple.foundationdb.record.query.expressions.GeospatialWithinDistanceComponent;
import com.apple.foundationdb.record.query.expressions.Query;
import com.apple.foundationdb.record.query.expressions.QueryComponent;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional edge-case tests for {@link GeospatialRTreeIndexMaintainer}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
@Tag(Tags.RequiresFDB)
class GeospatialRTreeIndexAutoQATest extends FDBRecordStoreQueryTestBase {
    private static final String UNGROUPED_INDEX = "cityLocation";
    private static final String GROUPED_INDEX = "cityLocationByCountry";
    private static final ImmutableMap<String, String> SMALL_NODE_OPTIONS =
            ImmutableMap.of(IndexOptions.RTREE_MIN_M, "2", IndexOptions.RTREE_MAX_M, "4");

    private static final RecordMetaDataHook UNGROUPED_HOOK = metaData ->
            metaData.addIndex("City", new Index(UNGROUPED_INDEX,
                    field("location").nest(concat(field("latitude"), field("longitude"))),
                    IndexTypes.GEOSPATIAL_RTREE, SMALL_NODE_OPTIONS));

    private static final RecordMetaDataHook GROUPED_HOOK = metaData ->
            metaData.addIndex("City", new Index(GROUPED_INDEX,
                    field("location").nest(concat(field("latitude"), field("longitude"))).groupBy(field("country")),
                    IndexTypes.GEOSPATIAL_RTREE, SMALL_NODE_OPTIONS));

    private void openRecordStore(final FDBRecordContext context, final RecordMetaDataHook hook) throws Exception {
        openAnyRecordStore(TestRecordsGeoProto.getDescriptor(), context, hook);
    }

    private static TestRecordsGeoProto.City city(final int id, final String country,
                                                 final double latitude, final double longitude) {
        final TestRecordsGeoProto.City.Builder builder =
                TestRecordsGeoProto.City.newBuilder().setGeoNameId(id).setCountry(country);
        builder.getLocationBuilder().setLatitude(latitude).setLongitude(longitude);
        return builder.build();
    }

    private static TestRecordsGeoProto.City cityWithoutLocation(final int id, final String country) {
        return TestRecordsGeoProto.City.newBuilder().setGeoNameId(id).setCountry(country).build();
    }

    private void saveCities(@Nonnull final RecordMetaDataHook hook,
                            @Nonnull final List<TestRecordsGeoProto.City> cities) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, hook);
            for (final TestRecordsGeoProto.City c : cities) {
                recordStore.saveRecord(c);
            }
            commit(context);
        }
    }

    private Set<Long> scanIds(@Nonnull final RecordMetaDataHook hook, @Nonnull final String indexName,
                              @Nonnull final TupleRange prefixRange,
                              final double centerLatitude, final double centerLongitude,
                              final double radiusMeters) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, hook);
            final Index index = recordStore.getRecordMetaData().getIndex(indexName);
            final long scale = GeospatialRTreeIndexHelper.getScale(index);
            final GeospatialRTreeScanBounds bounds = GeospatialRTreeScanBounds.withinDistance(prefixRange,
                    centerLatitude, centerLongitude, radiusMeters, scale);
            final List<IndexEntry> entries = context.asyncToSync(FDBStoreTimer.Waits.WAIT_ADVANCE_CURSOR,
                    recordStore.scanIndex(index, bounds, null, ScanProperties.FORWARD_SCAN).asList());
            return entries.stream()
                    .map(entry -> entry.getPrimaryKey().getLong(0))
                    .collect(Collectors.toSet());
        }
    }

    @Test
    void withinDistanceWithNullLocationRecordInMultiLevelTreeSkipsNullPoint() throws Exception {
        // FIXED UPSTREAM AQA-13 (#4539): GeospatialRTreeScanBounds.overlapsMbrApproximately calls longValue() on a null MBR coordinate, so a
        // distance scan throws NPE once the tree has internal nodes and holds a record without a location. Spec:
        // GeospatialRTreeIndexMaintainer.encodePoint javadoc, "A null coordinate is preserved as null".
        // A record without a location is indexed with null coordinates; scanning a multi-level tree must skip it.
        final ImmutableList.Builder<TestRecordsGeoProto.City> cities = ImmutableList.builder();
        cities.add(city(1, "X", 0.0, 0.0));
        cities.add(cityWithoutLocation(2, "X"));
        // Exceeding the maximum fan-out of 4 splits the root, so the scan checks node MBRs.
        for (int i = 10; i < 13; i++) {
            cities.add(city(i, "X", i, i));
        }
        saveCities(UNGROUPED_HOOK, cities.build());

        assertThat(scanIds(UNGROUPED_HOOK, UNGROUPED_INDEX, TupleRange.ALL, 0.0, 0.0, 100_000.0))
                .containsExactlyInAnyOrder(1L);
    }

    @Test
    void updateLocationMovesPointInIndex() throws Exception {
        // Re-saving a record with a new location removes the old point and inserts the new one.
        final ImmutableList.Builder<TestRecordsGeoProto.City> cities = ImmutableList.builder();
        cities.add(city(1, "X", 0.0, 0.0));
        for (int i = 10; i < 25; i++) {
            cities.add(city(i, "X", i, i));
        }
        saveCities(UNGROUPED_HOOK, cities.build());
        saveCities(UNGROUPED_HOOK, ImmutableList.of(city(1, "X", -40.0, 100.0)));

        assertThat(scanIds(UNGROUPED_HOOK, UNGROUPED_INDEX, TupleRange.ALL, 0.0, 0.0, 100_000.0)).isEmpty();
        assertThat(scanIds(UNGROUPED_HOOK, UNGROUPED_INDEX, TupleRange.ALL, -40.0, 100.0, 1_000.0))
                .containsExactlyInAnyOrder(1L);
    }

    @Test
    void withinDistanceZeroRadiusMatchesPointInCenterCell() throws Exception {
        // FIXED UPSTREAM AQA-14 (#4539): with radius 0, containsPosition compares the quantized stored point to the raw center, so a point in
        // the center cell is dropped when the center is not on the precision grid. Spec: GeospatialRTreeScanBounds
        // withinDistance javadoc, "non-positive values match only the exact center cell".
        // Javadoc: "non-positive values match only the exact center cell"; a point stored at the center qualifies.
        final double latitude = 0.12345678; // more fractional digits than the default precision of 7
        saveCities(UNGROUPED_HOOK, ImmutableList.of(city(1, "X", latitude, 0.0), city(2, "X", 1.0, 1.0)));

        assertThat(scanIds(UNGROUPED_HOOK, UNGROUPED_INDEX, TupleRange.ALL, latitude, 0.0, 0.0))
                .containsExactlyInAnyOrder(1L);
    }

    @Test
    void withinDistanceAroundPoleCoversAllMeridians() throws Exception {
        // A circle reaching the north pole must find nearby points on the far side of the pole.
        final ImmutableList.Builder<TestRecordsGeoProto.City> cities = ImmutableList.builder();
        cities.add(city(1, "X", 89.5, 0.0));     // center
        cities.add(city(2, "X", 89.8, 180.0));   // ~78 km over the pole, inside
        cities.add(city(3, "X", 89.7, -90.0));   // ~60 km, inside
        cities.add(city(4, "X", 88.0, 0.0));     // ~167 km, outside
        for (int i = 10; i < 25; i++) {
            cities.add(city(i, "X", i, i));
        }
        saveCities(UNGROUPED_HOOK, cities.build());

        assertThat(scanIds(UNGROUPED_HOOK, UNGROUPED_INDEX, TupleRange.ALL, 89.5, 0.0, 100_000.0))
                .containsExactlyInAnyOrder(1L, 2L, 3L);
    }

    @Test
    void groupedScanAcrossGroupsResumesFromContinuationWithLimitOne() throws Exception {
        // Resuming a multi-group scan one entry at a time returns every match exactly once.
        final ImmutableList.Builder<TestRecordsGeoProto.City> cities = ImmutableList.builder();
        int id = 1;
        for (final String country : ImmutableList.of("A", "B", "C")) {
            cities.add(city(id++, country, 0.0, 0.0));
            cities.add(city(id++, country, 0.3, 0.0));
            cities.add(city(id++, country, 5.0, 5.0)); // outside
        }
        saveCities(GROUPED_HOOK, cities.build());

        final ScanProperties limitOne = new ScanProperties(ExecuteProperties.newBuilder()
                .setReturnedRowLimit(1).build());
        final List<Long> ids = new ArrayList<>();
        byte[] continuation = null;
        boolean exhausted = false;
        for (int iteration = 0; iteration < 20 && !exhausted; iteration++) {
            try (FDBRecordContext context = openContext()) {
                openRecordStore(context, GROUPED_HOOK);
                final Index index = recordStore.getRecordMetaData().getIndex(GROUPED_INDEX);
                final GeospatialRTreeScanBounds bounds = GeospatialRTreeScanBounds.withinDistance(TupleRange.ALL,
                        0.0, 0.0, 100_000.0, GeospatialRTreeIndexHelper.getScale(index));
                try (RecordCursor<IndexEntry> cursor = recordStore.scanIndex(index, bounds, continuation, limitOne)) {
                    final RecordCursorResult<IndexEntry> result =
                            context.asyncToSync(FDBStoreTimer.Waits.WAIT_ADVANCE_CURSOR, cursor.onNext());
                    if (result.hasNext()) {
                        ids.add(result.get().getPrimaryKey().getLong(0));
                        continuation = result.getContinuation().toBytes();
                    } else {
                        assertThat(result.getNoNextReason().isSourceExhausted()).isTrue();
                        exhausted = true;
                    }
                }
            }
        }

        assertThat(exhausted).isTrue();
        assertThat(ids).containsExactlyInAnyOrder(1L, 2L, 4L, 5L, 7L, 8L);
    }

    @Nonnull
    private static GeospatialWithinDistanceComponent withinDistance(final double centerLatitude,
                                                                    final double centerLongitude,
                                                                    final double radiusMeters) {
        return new GeospatialWithinDistanceComponent(DoubleValueOrParameter.value(centerLatitude),
                DoubleValueOrParameter.value(centerLongitude), DoubleValueOrParameter.value(radiusMeters),
                field("location").nest(concat(field("latitude"), field("longitude"))));
    }

    @Nonnull
    private Set<Long> queryIds(@Nonnull final RecordMetaDataHook hook,
                               @Nonnull final QueryComponent filter) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, hook);
            final RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType("City")
                    .setFilter(filter)
                    .build();
            final RecordQueryPlan plan = planQuery(query);
            return context.asyncToSync(FDBStoreTimer.Waits.WAIT_ADVANCE_CURSOR,
                    plan.execute(recordStore).map(rec -> rec.getPrimaryKey().getLong(0)).asList())
                    .stream().collect(Collectors.toSet());
        }
    }

    @DualPlannerTest
    void withinDistanceQueryWithoutIndexReturnsPointsInsideRadius() throws Exception {
        // BUG AQA-36: GeospatialWithinDistanceComponent.expand always builds the reduced 2-arg
        // HaversineDistanceValue, so when no geo index binds it the Cascades residual filter throws "placeholder form
        // cannot be evaluated directly". Spec: HaversineDistanceValue class javadoc ("#eval computes the great-circle
        // distance so the predicate can be evaluated without an index").
        // Without any geospatial index, both planners must evaluate the within-distance filter against each record.
        saveCities(NO_HOOK, ImmutableList.of(
                city(1, "X", 0.0, 0.0),
                city(2, "X", 0.5, 0.0),
                city(3, "X", 5.0, 5.0)));

        assertThat(queryIds(NO_HOOK, withinDistance(0.0, 0.0, 100_000.0))).containsExactlyInAnyOrder(1L, 2L);
    }

    @DualPlannerTest
    void groupedIndexWithoutGroupingPredicateReturnsMatchesFromAllGroups() throws Exception {
        // BUG AQA-36: same as above, for a grouped geo index that the query cannot use (no grouping predicate). Spec:
        // HaversineDistanceValue class javadoc.
        // The grouped index cannot serve a query that does not bind the grouping column; the result must still be
        // correct (every group's points inside the radius).
        saveCities(GROUPED_HOOK, ImmutableList.of(
                city(1, "A", 0.0, 0.0),
                city(2, "B", 0.3, 0.0),
                city(3, "B", 5.0, 5.0)));

        assertThat(queryIds(GROUPED_HOOK, withinDistance(0.0, 0.0, 100_000.0))).containsExactlyInAnyOrder(1L, 2L);
    }

    @DualPlannerTest
    void twoWithinDistancePredicatesReturnIntersection() throws Exception {
        // BUG AQA-37: in Cascades both WithinDistanceComparisons merge into one ComparisonRange on the coordinates
        // placeholder, and toEquivalentPlan throws while planning a valid AND query. Spec:
        // GeospatialRTreeScanMatchCandidate.extractWithinDistanceComparison javadoc ("anything else indicates the
        // matcher accepted a shape the visitor cannot plan").
        // AND of two circles must return only points inside both, whichever predicate (if any) the index serves.
        saveCities(UNGROUPED_HOOK, ImmutableList.of(
                city(1, "X", 0.0, 0.0),      // inside first only
                city(2, "X", 0.5, 0.0),      // inside both
                city(3, "X", 1.0, 0.0),      // inside second only
                city(4, "X", 5.0, 5.0)));    // inside neither

        assertThat(queryIds(UNGROUPED_HOOK, Query.and(
                withinDistance(0.0, 0.0, 60_000.0),
                withinDistance(1.0, 0.0, 60_000.0)))).containsExactlyInAnyOrder(2L);
    }

    @Test
    void negativeRadiusIndexScanAgreesWithFilterEvaluation() throws Exception {
        // BUG AQA-38: GeospatialRTreeScanBounds clamps a negative radius to 0 (center cell matches), but
        // GeospatialWithinDistanceComponent.evalMessage checks distance <= radius, so with radius -1 the index
        // returns the center point and the filter rejects it. Spec: GeospatialWithinDistanceComponent javadoc ("this
        // filter is exactly what such an index evaluates"); withinDistance javadoc ("non-positive values match only
        // the exact center cell").
        // GeospatialWithinDistanceComponent javadoc: "this filter is exactly what such an index evaluates". A point
        // exactly at the center with a negative radius must give the same answer from the index and from the filter.
        saveCities(UNGROUPED_HOOK, ImmutableList.of(city(1, "X", 0.0, 0.0)));
        final GeospatialWithinDistanceComponent filter = withinDistance(0.0, 0.0, -1.0);

        final Set<Long> withIndex = scanIds(UNGROUPED_HOOK, UNGROUPED_INDEX, TupleRange.ALL, 0.0, 0.0, -1.0);
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, UNGROUPED_HOOK);
            final FDBStoredRecord<Message> rec = recordStore.loadRecord(Tuple.from(1L));
            assertThat(filter.eval(recordStore, EvaluationContext.EMPTY, rec))
                    .isEqualTo(withIndex.contains(1L));
        }
    }

    @DualPlannerTest(planner = DualPlannerTest.Planner.OLD)
    void inListOnGroupingColumnReturnsListedGroups() throws Exception {
        // An IN over a literal list on the grouping column of a geo-indexed type returns the listed values' records.
        // Old planner only: since #4816/#4843, Cascades does not support a record-query IN over a literal list or a
        // named parameter (those are covered through yamsql, where literals become ConstantObjectValues).
        saveCities(NO_HOOK, ImmutableList.of(city(1, "A", 0.0, 0.0), city(2, "B", 0.3, 0.0)));

        assertThat(queryIds(NO_HOOK, Query.field("country").in(ImmutableList.of("A", "C"))))
                .containsExactlyInAnyOrder(1L);
    }
}
