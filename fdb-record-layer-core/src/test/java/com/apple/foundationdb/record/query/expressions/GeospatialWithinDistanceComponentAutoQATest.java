/*
 * GeospatialWithinDistanceComponentAutoQATest.java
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

package com.apple.foundationdb.record.query.expressions;

import com.apple.foundationdb.record.Bindings;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.TestRecordsGeoProto;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecord;
import com.apple.foundationdb.record.provider.foundationdb.query.DualPlannerTest;
import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;

@Tag(Tags.RequiresFDB)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class GeospatialWithinDistanceComponentAutoQATest extends FDBRecordStoreQueryTestBase {
    private static final String INDEX_NAME = "cityLocation";
    private static final RecordMetaDataHook INDEX_HOOK = metaData ->
            metaData.addIndex("City", new Index(INDEX_NAME, coordinates(), IndexTypes.GEOSPATIAL_RTREE));
    private static final String GROUPED_INDEX_NAME = "cityLocationByCountry";
    private static final RecordMetaDataHook GROUPED_INDEX_HOOK = metaData ->
            metaData.addIndex("City", new Index(GROUPED_INDEX_NAME,
                    field("location").nest(concat(field("latitude"), field("longitude"))).groupBy(field("country")),
                    IndexTypes.GEOSPATIAL_RTREE));

    @Test
    void nestedComponentEvaluatesAgainstNestedMessage() throws Exception {
        // FIXED UPSTREAM AQA-16 (#4539): GeospatialWithinDistanceComponent.evalMessage evaluates its coordinates against the top-level record
        // instead of the nested message. Spec: QueryComponent.evalMessage javadoc, "If the key expression is meaningful
        // against a subrecord, it should evaluate against the message."
        // Nested under field("location"), the coordinates expression is relative to the Location message, so it must be
        // evaluated against that message rather than the top-level City record.
        saveCities(NO_HOOK, ImmutableList.of(city(1, 0.0, 0.0)));
        final GeospatialWithinDistanceComponent inner = new GeospatialWithinDistanceComponent(
                DoubleValueOrParameter.value(0.0), DoubleValueOrParameter.value(0.0),
                DoubleValueOrParameter.value(1000.0), concat(field("latitude"), field("longitude")));
        final QueryComponent filter = Query.field("location").matches(inner);
        filter.validate(TestRecordsGeoProto.City.getDescriptor());

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, NO_HOOK);
            final FDBStoredRecord<Message> rec = Objects.requireNonNull(recordStore.loadRecord(Tuple.from(1L)));
            assertThat(filter.eval(recordStore, EvaluationContext.EMPTY, rec)).isTrue();
        }
    }

    @Test
    void parameterizedFilterAgreesWithIndexScan() throws Exception {
        // The same parameterized filter must select the same records whether evaluated per record or via the index.
        final List<TestRecordsGeoProto.City> cities = ImmutableList.of(
                city(1, 10.0, 20.0), city(2, 10.5, 20.0), city(3, 10.7, 20.7), city(4, -10.0, -20.0));
        saveCities(INDEX_HOOK, cities);
        final GeospatialWithinDistanceComponent filter = new GeospatialWithinDistanceComponent(
                DoubleValueOrParameter.parameter("lat"), DoubleValueOrParameter.parameter("lon"),
                DoubleValueOrParameter.parameter("radius"), coordinates());
        final EvaluationContext bindings = EvaluationContext.forBindings(Bindings.newBuilder()
                .set("lat", 10.0).set("lon", 20.0).set("radius", 100_000.0).build());

        final List<Long> indexed;
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, INDEX_HOOK);
            final RecordQueryPlan plan = planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(filter).build());
            assertThat(plan.getUsedIndexes()).contains(INDEX_NAME);
            indexed = executeIds(context, plan, bindings);
        }
        final List<Long> evaluated = new ArrayList<>();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, INDEX_HOOK);
            for (final TestRecordsGeoProto.City c : cities) {
                final FDBStoredRecord<Message> rec =
                        Objects.requireNonNull(recordStore.loadRecord(Tuple.from((long)c.getGeoNameId())));
                if (Boolean.TRUE.equals(filter.eval(recordStore, bindings, rec))) {
                    evaluated.add((long)c.getGeoNameId());
                }
            }
        }
        assertThat(indexed).containsExactlyInAnyOrder(1L, 2L);
        assertThat(evaluated).containsExactlyInAnyOrderElementsOf(indexed);
    }

    @Test
    void planHashDistinguishesSwappedCenterAndParameters() {
        // Swapping the center latitude and longitude, or replacing a value by a parameter, changes the plan hash;
        // equal parameterized components hash equally.
        final GeospatialWithinDistanceComponent original = new GeospatialWithinDistanceComponent(
                DoubleValueOrParameter.value(1.0), DoubleValueOrParameter.value(2.0),
                DoubleValueOrParameter.value(3.0), coordinates());
        final GeospatialWithinDistanceComponent swapped = new GeospatialWithinDistanceComponent(
                DoubleValueOrParameter.value(2.0), DoubleValueOrParameter.value(1.0),
                DoubleValueOrParameter.value(3.0), coordinates());
        final GeospatialWithinDistanceComponent parameterized = parameterized("lat");
        for (final PlanHashable.PlanHashMode mode : ImmutableList.of(PlanHashable.CURRENT_LEGACY, PlanHashable.CURRENT_FOR_CONTINUATION)) {
            assertThat(swapped.planHash(mode)).isNotEqualTo(original.planHash(mode));
            assertThat(parameterized.planHash(mode)).isNotEqualTo(original.planHash(mode));
            assertThat(parameterized("lat").planHash(mode)).isEqualTo(parameterized.planHash(mode));
            assertThat(parameterized("other").planHash(mode)).isNotEqualTo(parameterized.planHash(mode));
        }
        assertThat(parameterized("lat")).isEqualTo(parameterized).hasSameHashCodeAs(parameterized);
        assertThat(parameterized.toString()).contains("WITHIN 3.0 METERS OF ($lat, 2.0)");
    }

    @Test
    void missingLocationDoesNotMatch() throws Exception {
        // A record without a location is neither inside nor outside the circle, so a scan with the filter skips it,
        // and NOT of the filter skips it too.
        final TestRecordsGeoProto.City noLocation = TestRecordsGeoProto.City.newBuilder().setGeoNameId(3).build();
        saveCities(NO_HOOK, ImmutableList.of(city(1, 0.0, 0.0), city(2, 5.0, 5.0), noLocation));
        final GeospatialWithinDistanceComponent filter = new GeospatialWithinDistanceComponent(
                DoubleValueOrParameter.value(0.0), DoubleValueOrParameter.value(0.0),
                DoubleValueOrParameter.value(1000.0), coordinates());
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, NO_HOOK);
            assertThat(executeIds(context, planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(filter).build()), EvaluationContext.EMPTY))
                    .containsExactly(1L);
            assertThat(executeIds(context, planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(Query.not(filter)).build()), EvaluationContext.EMPTY))
                    .containsExactly(2L);
        }
    }

    @DualPlannerTest
    void parameterizedPlanUsesIndexAndHonorsNewBindings() throws Exception {
        // One plan with a parameterized center and radius must use the index and, executed with different bindings,
        // return the matches for each binding.
        saveCities(INDEX_HOOK, ImmutableList.of(
                city(1, 10.0, 20.0), city(2, 10.5, 20.0), city(3, 10.7, 20.7), city(4, -10.0, -20.0)));
        final GeospatialWithinDistanceComponent filter = new GeospatialWithinDistanceComponent(
                DoubleValueOrParameter.parameter("lat"), DoubleValueOrParameter.parameter("lon"),
                DoubleValueOrParameter.parameter("radius"), coordinates());
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, INDEX_HOOK);
            final RecordQueryPlan plan = planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(filter).build());
            assertThat(plan.getUsedIndexes()).contains(INDEX_NAME);
            assertThat(executeIds(context, plan, bindings(10.0, 20.0, 100_000.0))).containsExactlyInAnyOrder(1L, 2L);
            assertThat(executeIds(context, plan, bindings(10.0, 20.0, 1_000.0))).containsExactly(1L);
            assertThat(executeIds(context, plan, bindings(-10.0, -20.0, 1_000.0))).containsExactly(4L);
        }
    }

    @DualPlannerTest
    void nestedFilterReturnsPointsInsideRadius() throws Exception {
        // The nested form field("location").matches(<geo over latitude, longitude>) selects the same records as the
        // flat form, with or without the index serving it.
        saveCities(INDEX_HOOK, ImmutableList.of(city(1, 0.0, 0.0), city(2, 0.5, 0.0), city(3, 0.7, 0.7)));
        final QueryComponent filter = Query.field("location").matches(new GeospatialWithinDistanceComponent(
                DoubleValueOrParameter.value(0.0), DoubleValueOrParameter.value(0.0),
                DoubleValueOrParameter.value(100_000.0), concat(field("latitude"), field("longitude"))));
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, INDEX_HOOK);
            final RecordQueryPlan plan = planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(filter).build());
            assertThat(executeIds(context, plan, EvaluationContext.EMPTY)).containsExactlyInAnyOrder(1L, 2L);
        }
    }

    @DualPlannerTest
    void parameterizedScanResumesFromContinuation() throws Exception {
        // Resuming a parameterized within-distance plan one row at a time returns every match exactly once.
        final ImmutableList.Builder<TestRecordsGeoProto.City> cities = ImmutableList.builder();
        cities.add(city(1, 0.0, 0.0)).add(city(2, 0.5, 0.0)).add(city(3, 0.0, 0.5)).add(city(4, 0.7, 0.7));
        for (int i = 10; i < 25; i++) {
            cities.add(city(i, i, i));
        }
        saveCities(INDEX_HOOK, cities.build());
        final RecordQuery query = RecordQuery.newBuilder().setRecordType("City")
                .setFilter(new GeospatialWithinDistanceComponent(DoubleValueOrParameter.parameter("lat"),
                        DoubleValueOrParameter.parameter("lon"), DoubleValueOrParameter.parameter("radius"),
                        coordinates()))
                .build();
        final EvaluationContext evaluationContext = bindings(0.0, 0.0, 100_000.0);
        final ExecuteProperties limitOne = ExecuteProperties.newBuilder().setReturnedRowLimit(1).build();
        final List<Long> ids = new ArrayList<>();
        byte[] continuation = null;
        boolean exhausted = false;
        for (int iteration = 0; iteration < 10 && !exhausted; iteration++) {
            try (FDBRecordContext context = openContext()) {
                openRecordStore(context, INDEX_HOOK);
                final RecordQueryPlan plan = planQuery(query);
                assertThat(plan.getUsedIndexes()).contains(INDEX_NAME);
                try (RecordCursor<QueryResult> cursor = plan.executePlan(recordStore, evaluationContext,
                        continuation, limitOne)) {
                    final RecordCursorResult<QueryResult> result =
                            context.asyncToSync(FDBStoreTimer.Waits.WAIT_ADVANCE_CURSOR, cursor.onNext());
                    if (result.hasNext()) {
                        ids.add(Objects.requireNonNull(result.get().getQueriedRecord()).getPrimaryKey().getLong(0));
                        continuation = result.getContinuation().toBytes();
                    } else {
                        exhausted = true;
                    }
                }
            }
        }
        assertThat(exhausted).isTrue();
        assertThat(ids).containsExactlyInAnyOrder(1L, 2L, 3L);
    }

    @Test
    void valueExpressionSourceSurvivesProtoRoundTrip() {
        // A Value-backed center or radius (as produced by the Cascades planner) must deserialize to an equal source
        // with the same plan hash, evaluating to the same double.
        final DoubleValueOrParameter original = DoubleValueOrParameter.valueExpression(LiteralValue.ofScalar(1234.5));
        final PlanSerializationContext serializationContext = PlanSerializationContext.newForCurrentMode();
        final DoubleValueOrParameter roundTripped = DoubleValueOrParameter.fromProto(serializationContext,
                original.toProto(serializationContext));
        assertThat(roundTripped).isEqualTo(original).hasSameHashCodeAs(original);
        assertThat(roundTripped.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isEqualTo(original.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
        assertThat(roundTripped.getValue(EvaluationContext.EMPTY)).isEqualTo(1234.5);
        assertThat(DoubleValueOrParameter.valueExpression(LiteralValue.ofScalar(1.0))
                .planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isNotEqualTo(original.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
    }

    @DualPlannerTest
    void groupedIndexWithParameterizedGroupingHonorsBindings() throws Exception {
        // One plan with the grouping column bound by a parameter must use the grouped index and return only the
        // bound group's matches, for each binding.
        saveCities(GROUPED_INDEX_HOOK, ImmutableList.of(
                city(1, "A", 0.0, 0.0), city(2, "A", 0.3, 0.0), city(3, "B", 0.0, 0.0), city(4, "B", 5.0, 5.0)));
        final QueryComponent filter = Query.and(Query.field("country").equalsParameter("country"),
                new GeospatialWithinDistanceComponent(DoubleValueOrParameter.value(0.0),
                        DoubleValueOrParameter.value(0.0), DoubleValueOrParameter.parameter("radius"), coordinates()));
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, GROUPED_INDEX_HOOK);
            final RecordQueryPlan plan = planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(filter).build());
            assertThat(plan.getUsedIndexes()).contains(GROUPED_INDEX_NAME);
            assertThat(executeIds(context, plan, groupBindings("A", 100_000.0))).containsExactlyInAnyOrder(1L, 2L);
            assertThat(executeIds(context, plan, groupBindings("B", 100_000.0))).containsExactly(3L);
            assertThat(executeIds(context, plan, groupBindings("C", 100_000.0))).isEmpty();
        }
    }

    @DualPlannerTest
    void residualFilterIsAppliedAfterIndexScan() throws Exception {
        // A non-geospatial filter AND'd with the within-distance filter must still be applied when the index serves
        // the distance predicate.
        saveCities(INDEX_HOOK, ImmutableList.of(
                city(1, "A", 0.0, 0.0), city(2, "B", 0.3, 0.0), city(3, "A", 5.0, 5.0)));
        final QueryComponent filter = Query.and(Query.field("country").equalsValue("A"),
                new GeospatialWithinDistanceComponent(DoubleValueOrParameter.value(0.0),
                        DoubleValueOrParameter.value(0.0), DoubleValueOrParameter.value(100_000.0), coordinates()));
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, INDEX_HOOK);
            final RecordQueryPlan plan = planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(filter).build());
            assertThat(plan.getUsedIndexes()).contains(INDEX_NAME);
            assertThat(executeIds(context, plan, EvaluationContext.EMPTY)).containsExactly(1L);
        }
    }

    @Test
    void residualFilterOnPrimaryKeyFieldIsAppliedAfterIndexScan() throws Exception {
        // BUG AQA-62: AvailableFields treats GEOSPATIAL_RTREE as an aggregate index, so the covering filter reads the
        // primary key from the latitude position. Spec: GeospatialRTreeIndexMaintainer class javadoc (grouping
        // columns, two coordinates, primary key in the key suffix); RTreeIndexHelper.java:197-203.
        // A filter on the primary key field AND'd with the within-distance filter must select by the record's primary
        // key, which a geospatial index entry stores after the two coordinates. (Old planner: Cascades prefers a
        // primary key range scan here.)
        saveCities(INDEX_HOOK, ImmutableList.of(city(1, 0.0, 0.0), city(2, 0.3, 0.0), city(3, 5.0, 5.0)));
        final QueryComponent filter = Query.and(Query.field("geo_name_id").greaterThan(1),
                new GeospatialWithinDistanceComponent(DoubleValueOrParameter.value(0.0),
                        DoubleValueOrParameter.value(0.0), DoubleValueOrParameter.value(100_000.0), coordinates()));
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, INDEX_HOOK);
            final RecordQueryPlan plan = planQuery(RecordQuery.newBuilder()
                    .setRecordType("City").setFilter(filter).build());
            assertThat(plan.getUsedIndexes()).contains(INDEX_NAME);
            assertThat(executeIds(context, plan, EvaluationContext.EMPTY)).containsExactly(2L);
        }
    }

    @Nonnull
    private static EvaluationContext groupBindings(@Nonnull final String country, final double radius) {
        return EvaluationContext.forBindings(Bindings.newBuilder().set("country", country).set("radius", radius).build());
    }

    @Nonnull
    private static EvaluationContext bindings(final double latitude, final double longitude, final double radius) {
        return EvaluationContext.forBindings(Bindings.newBuilder()
                .set("lat", latitude).set("lon", longitude).set("radius", radius).build());
    }

    @Nonnull
    private static GeospatialWithinDistanceComponent parameterized(@Nonnull final String latitudeParameter) {
        return new GeospatialWithinDistanceComponent(DoubleValueOrParameter.parameter(latitudeParameter),
                DoubleValueOrParameter.value(2.0), DoubleValueOrParameter.value(3.0), coordinates());
    }

    @Nonnull
    private static KeyExpression coordinates() {
        return field("location").nest(concat(field("latitude"), field("longitude")));
    }

    @Nonnull
    private static TestRecordsGeoProto.City city(final int id, @Nonnull final String country,
                                                 final double latitude, final double longitude) {
        return city(id, latitude, longitude).toBuilder().setCountry(country).build();
    }

    @Nonnull
    private static TestRecordsGeoProto.City city(final int id, final double latitude, final double longitude) {
        final TestRecordsGeoProto.City.Builder builder = TestRecordsGeoProto.City.newBuilder().setGeoNameId(id);
        builder.getLocationBuilder().setLatitude(latitude).setLongitude(longitude);
        return builder.build();
    }

    private void openRecordStore(@Nonnull final FDBRecordContext context, @Nonnull final RecordMetaDataHook hook) throws Exception {
        openAnyRecordStore(TestRecordsGeoProto.getDescriptor(), context, hook);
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

    @Nonnull
    private List<Long> executeIds(@Nonnull final FDBRecordContext context, @Nonnull final RecordQueryPlan plan,
                                  @Nonnull final EvaluationContext evaluationContext) {
        return context.asyncToSync(FDBStoreTimer.Waits.WAIT_ADVANCE_CURSOR,
                plan.executePlan(recordStore, evaluationContext, null, ExecuteProperties.SERIAL_EXECUTE)
                        .map(result -> Objects.requireNonNull(result.getQueriedRecord()).getPrimaryKey().getLong(0))
                        .asList());
    }
}
