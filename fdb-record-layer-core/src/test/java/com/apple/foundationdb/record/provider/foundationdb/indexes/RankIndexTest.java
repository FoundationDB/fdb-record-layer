/*
 * RankIndexTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2020 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.record.Bindings;
import com.apple.foundationdb.record.EndpointType;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.FunctionNames;
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.PipelineOperation;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.RecordCursorIterator;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.RecordFunction;
import com.apple.foundationdb.record.RecordIndexUniquenessViolation;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.RecordMetaDataProto;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecordsRankProto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexAggregateFunction;
import com.apple.foundationdb.record.metadata.IndexOptions;
import com.apple.foundationdb.record.metadata.IndexRecordFunction;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.expressions.EmptyKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.GroupingKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.FDBIndexedRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBQueriedRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecord;
import com.apple.foundationdb.record.provider.foundationdb.IndexFunctionHelper;
import com.apple.foundationdb.record.provider.foundationdb.query.DualPlannerTest;
import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.expressions.FieldWithComparison;
import com.apple.foundationdb.record.query.expressions.Query;
import com.apple.foundationdb.record.query.expressions.QueryRecordFunctionWithComparison;
import com.apple.foundationdb.record.query.expressions.QueryComponent;
import com.apple.foundationdb.record.query.expressions.QueryRecordFunction;
import com.apple.foundationdb.record.query.plan.QueryPlanner;
import com.apple.foundationdb.record.query.plan.RecordQueryPlanner;
import com.apple.foundationdb.record.query.plan.cascades.CascadesPlanner;
import com.apple.foundationdb.record.query.plan.cascades.GraphExpansion;
import com.apple.foundationdb.record.query.plan.cascades.OrderingPart;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.WindowOrderingPart;
import com.apple.foundationdb.record.query.plan.cascades.expressions.TableFunctionExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.LogicalDistinctExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.LogicalSortExpression;
import com.apple.foundationdb.record.query.plan.cascades.predicates.OrPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ValuePredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.cascades.values.CompileTimeWindowValue;
import com.apple.foundationdb.record.query.plan.cascades.values.ExplodeValue;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.WindowFrameSpecification;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.BindingMatcher;
import com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryIndexPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.record.util.pair.Pair;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.common.collect.Collections2;
import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multiset;
import com.google.common.collect.Sets;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static com.apple.foundationdb.record.provider.foundationdb.query.FDBQueryGraphTestHelpers.fullTypeScan;
import static com.apple.foundationdb.record.query.plan.ScanComparisons.range;
import static com.apple.foundationdb.record.query.plan.ScanComparisons.unbounded;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.ListMatcher.exactly;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.PrimitiveMatchers.containsAll;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.PrimitiveMatchers.equalsObject;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.QueryPredicateMatchers.valuePredicate;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.coveringIndexPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.filterPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.indexPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.mapPlan;
import static com.apple.foundationdb.record.query.plan.cascades.properties.UsedTypesProperty.usedTypes;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.indexPlanOf;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.intersectionOnExpressionPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.predicates;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.predicatesFilterPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.queryComponents;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.recordTypes;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.scanComparisons;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.scanPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.typeFilterPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.RecordQueryPlanMatchers.unorderedPrimaryKeyDistinctPlan;
import static com.apple.foundationdb.record.query.plan.cascades.matching.structure.ValueMatchers.fieldValueWithFieldNames;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.bounds;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.coveringIndexScan;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.fetch;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.filter;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.hasTupleString;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.inParameter;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.inValues;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.indexName;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.indexScan;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.indexScanType;
import static com.apple.foundationdb.record.query.plan.match.PlanMatchers.scoreForRank;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasToString;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Tests for {@code RANK} type indexes.
 */
@Tag(Tags.RequiresFDB)
class RankIndexTest extends FDBRecordStoreQueryTestBase {
    protected void openRecordStore(FDBRecordContext context) throws Exception {
        openRecordStore(context, NO_HOOK);
    }

    protected void openRecordStore(FDBRecordContext context, RecordMetaDataHook hook) throws Exception {
        RecordMetaDataBuilder metaDataBuilder = RecordMetaData.newBuilder().setRecords(TestRecordsRankProto.getDescriptor());
        metaDataBuilder.addIndex("BasicRankedRecord",
                new Index("rank_by_gender", field("score").groupBy(field("gender")),
                        IndexTypes.RANK));
        metaDataBuilder.addIndex("NestedRankedRecord",
                new Index("score_by_country",
                        Key.Expressions.concat(field("country"),
                                field("scores", KeyExpression.FanType.FanOut)
                                        .nest(Key.Expressions.concatenateFields("game", "tier", "score")))
                                .group(2),
                        IndexTypes.RANK));
        metaDataBuilder.getRecordType("HeaderRankedRecord").setPrimaryKey(field("header").nest(Key.Expressions.concatenateFields("group", "id")));
        metaDataBuilder.addIndex("HeaderRankedRecord",
                new Index("score_by_nested_id",
                        field("score").groupBy(field("header").nest(field("group"))),
                        IndexTypes.RANK));
        metaDataBuilder.addIndex("RepeatedRankedRecord",
                new Index("score_by_repeated_field",
                        field("score", KeyExpression.FanType.FanOut).ungrouped(),
                        IndexTypes.RANK));
        // Partitions by a column of one nested type and ranks a column of another, so that the entry key is
        // (y.d, x.a, x.b): x is covered in full, y only in part -- y.c has to come from the record.
        metaDataBuilder.getRecordType("TwoNestedRankedRecord")
                .setPrimaryKey(field("x").nest(Key.Expressions.concatenateFields("a", "b")));
        metaDataBuilder.addIndex("TwoNestedRankedRecord",
                new Index("nested_a_by_nested_d",
                        field("x").nest(field("a")).groupBy(field("y").nest(field("d"))),
                        IndexTypes.RANK));
        hook.apply(metaDataBuilder);
        final RecordMetaData metaData = metaDataBuilder.getRecordMetaData();
        createOrOpenRecordStore(context, isUseCascadesPlanner() ? countDuplicatesInAllRankIndexes(metaData) : metaData);
    }

    /**
     * Sets {@link IndexOptions#RANK_COUNT_DUPLICATES} on every rank index. The Cascades planner only answers
     * {@code RANK()} from a rank index that counts duplicates -- one that does not computes {@code DENSE_RANK()} -- so
     * that is what the Cascades side of a dual planner test needs; SQL DDL sets the option on every rank index too.
     */
    private static RecordMetaData countDuplicatesInAllRankIndexes(@Nonnull final RecordMetaData metaData) {
        final var protoBuilder = metaData.toProto().toBuilder();
        for (final var indexBuilder : protoBuilder.getIndexesBuilderList()) {
            final boolean countsDuplicates = indexBuilder.getOptionsList().stream()
                    .anyMatch(option -> option.getKey().equals(IndexOptions.RANK_COUNT_DUPLICATES));
            if (IndexTypes.RANK.equals(indexBuilder.getType()) && !countsDuplicates) {
                indexBuilder.addOptions(RecordMetaDataProto.Index.Option.newBuilder()
                        .setKey(IndexOptions.RANK_COUNT_DUPLICATES)
                        .setValue(Boolean.TRUE.toString()));
            }
        }
        return RecordMetaData.newBuilder()
                .setLocalFileDescriptor(TestRecordsRankProto.getDescriptor())
                .setRecords(protoBuilder.build())
                .getRecordMetaData();
    }

    static final Object[][] RECORDS = new Object[][] {
        { "achilles", 100, "M" },
        { "helen", 200, "F" },
        { "hector", 75, "M" },
        { "penelope", 200, "F" },
        { "laodice", 300, "F" }
    };

    @BeforeEach
    public void loadRecords() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            for (Object[] rec : RECORDS) {
                recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                                       .setName((String) rec[0])
                                       .setScore((Integer) rec[1])
                                       .setGender((String) rec[2])
                                       .build());
            }
            commit(context);
        }
    }

    // Need to explicitly construct QueryComponent because we're using an internal parameter
    private QueryComponent rankComparisonFor(@Nonnull String fieldName,
                                             @Nonnull Comparisons.Type type,
                                             @Nonnull String rankParameter) {
        return new FieldWithComparison(fieldName,
                new Comparisons.ParameterComparison(type, rankParameter, Bindings.Internal.RANK));
    }

    @DualPlannerTest
    void checkScores() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            FDBStoredRecord<Message> rec = recordStore.loadRecord(Tuple.from("achilles"));
            assertNotNull(rec);
            TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
            myrec.mergeFrom(rec.getRecord());
            assertEquals(100, myrec.getScore());
            commit(context);
        }
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.field("score").equalsValue(200))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertMatchesExactly(plan,
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_VALUE))
                        .and(scanComparisons(range("[[200],[200]]"))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            int i = 0;
            try (RecordCursorIterator<FDBQueriedRecord<Message>> cursor = recordStore.executeQuery(plan).asIterator()) {
                while (cursor.hasNext()) {
                    FDBQueriedRecord<Message> rec = cursor.next();
                    TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                    myrec.mergeFrom(rec.getRecord());
                    assertEquals(200, myrec.getScore());
                    i++;
                }
            }
            assertEquals(2, i);
        }
    }

    @Test
    void checkRankScan() throws Exception {
        TupleRange range = new TupleRange(Tuple.from(0L), Tuple.from(2L), EndpointType.RANGE_INCLUSIVE, EndpointType.RANGE_EXCLUSIVE);
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            int i = 0;
            try (RecordCursorIterator<FDBIndexedRecord<Message>> cursor = recordStore.scanIndexRecords("BasicRankedRecord$score", IndexScanType.BY_RANK,
                                                                             range, null, ScanProperties.FORWARD_SCAN).asIterator()) {
                while (cursor.hasNext()) {
                    FDBIndexedRecord<Message> rec = cursor.next();
                    TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                    myrec.mergeFrom(rec.getRecord());
                    assertTrue(myrec.getScore() < 200);
                    i++;
                }
            }
            assertEquals(2, i);
        }
        range = TupleRange.allOf(Tuple.from("M", 0L));
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            try (RecordCursor<FDBIndexedRecord<Message>> cursor = recordStore.scanIndexRecords("rank_by_gender", IndexScanType.BY_RANK,
                    range, null, new ScanProperties(ExecuteProperties.newBuilder().setReturnedRowLimit(1).build()))) {
                FDBIndexedRecord<Message> rec = cursor.getNext().get();
                TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                myrec.mergeFrom(rec.getRecord());
                assertEquals("hector", myrec.getName());
                assertEquals(75, myrec.getScore());
            }
        }
    }

    @DualPlannerTest
    void checkRanks() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            FDBStoredRecord<Message> rec = recordStore.loadRecord(Tuple.from("achilles"));
            assertNotNull(rec);
            RecordFunction<Long> rank = Query.rank("score").getFunction();
            assertEquals((Long)1L, recordStore.evaluateRecordFunction(rank, rec).get());
            commit(context);
        }
        final BindingMatcher<? extends RecordQueryIndexPlan> rankScanMatcher =
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("[[2],[2]]")));

        final RecordQueryPlan plan;
        if (planner instanceof CascadesPlanner) {
            // The same thing spelled with a window value, which the rewriting rule turns into a WindowExpression that
            // the rank index's match candidate can be matched against. Query.rank builds an existential self-join over
            // a RankValue instead, which no candidate models. The scan is the same; the window value is projected
            // rather than merely compared, so the scan reports the rank and a map reassembles the record above it.
            plan = rankEqualsTwoViaWindowValue((CascadesPlanner)planner);
            assertMatchesExactly(plan, mapPlan(rankScanMatcher));
        } else {
            RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType("BasicRankedRecord")
                    .setFilter(Query.rank("score").equalsValue(2L))
                    .build();
            plan = planQuery(query);
            assertMatchesExactly(plan, rankScanMatcher);
        }

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            int i = 0;
            try (RecordCursorIterator<FDBQueriedRecord<Message>> cursor = executeRankPlan(plan).asIterator()) {
                while (cursor.hasNext()) {
                    FDBQueriedRecord<Message> rec = cursor.next();
                    TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                    myrec.mergeFrom(rec.getRecord());
                    assertEquals(200, myrec.getScore());
                    i++;
                }
            }
            assertEquals(2, i); // 2 records tied for this rank.
        }
    }

    @Nonnull
    static Stream<Arguments> concurrentMutationsToRankIndex() {
        // Rank indexes don't have support for true concurrent updates, i.e., they rely on the
        // store's concurrency manager preventing multiple updates to the same index. So for now,
        // only run with a concurrency > 1 if the store does not disable the concurrency manager.
        return Stream.of(
                Arguments.of(1, Named.of("!disableConcurrencyManagement", false)),
                Arguments.of(10, Named.of("!disableConcurrencyManagement", false)),
                Arguments.of(100, Named.of("!disableConcurrencyManagement", false)),
                Arguments.of(1, Named.of("disableConcurrencyManagement", true))
        );
    }

    /**
     * Attempt to have multiple rank index updates going concurrently. The index maintainer structure
     * does not currently support this, so this only works if the store manager is instead serializing
     * mutations. At some point, we should push the concurrency control into the index maintainer, and
     * then this test can assert on more.
     *
     * <p>This is mainly intended at present as a smoke test to trip if someone modifies the store's concurrency
     * management to admit concurrent record updates before the rank index is updated. When we make the rank
     * index more robust, we should also consider improving the test coverage to include concurrently:
     *
     * <ul>
     *     <li>Deleting items from the index</li>
     *     <li>Updating existing items in the index</li>
     *     <li>Adding duplicate index</li>
     * </ul>
     *
     * @param concurrency the amount of concurrent reads to perform
     * @param disableConcurrencyManagement whether to disable the store's concurrency management
     * @throws Exception encountered while running the test
     */
    @ParameterizedTest(name = "concurrentMutationsToRankIndex[concurrency={0}, {1}]")
    @MethodSource
    void concurrentMutationsToRankIndex(int concurrency, boolean disableConcurrencyManagement) throws Exception {
        final List<TestRecordsRankProto.BasicRankedRecord> records;
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore = recordStore.asBuilder().setDisableConcurrencyManagement(disableConcurrencyManagement).open();
            recordStore.deleteAllRecords();
            records = IntStream.range(0, 500).mapToObj(recNo ->
                    TestRecordsRankProto.BasicRankedRecord.newBuilder()
                            .setName("" + recNo)
                            .setGender(recNo % 2 == 0 ? "F" : "M")
                            .setScore(((recNo + 1) / 2) * (recNo % 2 == 0 ? 1 : -1))
                            .build()
            ).toList();
            saveRecordsConcurrently(records, concurrency);
            commit(context);
        }
        final List<TestRecordsRankProto.BasicRankedRecord> sortedRecords = records.stream()
                .sorted(Comparator.comparingInt(TestRecordsRankProto.BasicRankedRecord::getScore))
                .toList();
        final RecordFunction<Long> rank = Query.rank("score").getFunction();

        // Validate records are internally consistent.
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore = recordStore.asBuilder().setDisableConcurrencyManagement(disableConcurrencyManagement).open();
            checkRankConcurrently(rank, sortedRecords, concurrency);
        }
        // Rebuild the index and try again. This time, the index should be corrected and return the right information
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore = recordStore.asBuilder().setDisableConcurrencyManagement(disableConcurrencyManagement).open();
            recordStore.rebuildIndex(recordStore.getRecordMetaData().getIndex("BasicRankedRecord$score")).get(5, TimeUnit.SECONDS);
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore = recordStore.asBuilder().setDisableConcurrencyManagement(disableConcurrencyManagement).open();
            checkRankConcurrently(rank, sortedRecords, concurrency);
        }
    }

    private void saveRecordsConcurrently(@Nonnull List<? extends Message> records, int concurrency) throws Exception {
        final Deque<CompletableFuture<FDBStoredRecord<Message>>> work = new ArrayDeque<>();
        for (Message rec : records) {
            work.addLast(recordStore.saveRecordAsync(rec));
            if (work.size() >= concurrency) {
                work.removeFirst().get(1, TimeUnit.SECONDS);
            }
        }
        AsyncUtil.whenAll(work).get(1, TimeUnit.SECONDS);
    }

    private void checkRankConcurrently(@Nonnull RecordFunction<Long> rankFunction, @Nonnull List<TestRecordsRankProto.BasicRankedRecord> sortedRecords, int concurrency) throws Exception {
        final Deque<CompletableFuture<Void>> work = new ArrayDeque<>();
        long expectedRank = 0;
        for (TestRecordsRankProto.BasicRankedRecord rec : sortedRecords) {
            final long expectedRankForRecord = expectedRank++;
            work.addLast(recordStore.loadRecordAsync(Tuple.from(rec.getName())).thenCompose(stored -> {
                assertNotNull(stored);
                assertEquals(rec, stored.getRecord());
                return recordStore.evaluateRecordFunction(rankFunction, stored).thenAccept(rankValue ->
                        assertEquals(expectedRankForRecord, rankValue));
            }));
            if (work.size() >= concurrency) {
                work.removeFirst().get(1, TimeUnit.SECONDS);
            }
        }
        AsyncUtil.whenAll(work).get(1, TimeUnit.SECONDS);
    }

    @Test
    void checkDuplicateOption() throws Exception {
        RecordFunction<Long> rank = Query.rank("score").getFunction();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            FDBStoredRecord<Message> rec1 = recordStore.loadRecord(Tuple.from("achilles"));
            assertEquals((Long)1L, recordStore.evaluateRecordFunction(rank, rec1).get());
            FDBStoredRecord<Message> rec2 = recordStore.loadRecord(Tuple.from("penelope"));
            assertEquals((Long)2L, recordStore.evaluateRecordFunction(rank, rec2).get());
            FDBStoredRecord<Message> rec3 = recordStore.loadRecord(Tuple.from("laodice"));
            assertEquals((Long)3L, recordStore.evaluateRecordFunction(rank, rec3).get());
        }
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, md -> {
                md.removeIndex("BasicRankedRecord$score");
                md.addIndex("BasicRankedRecord", new Index("score_count_dupes", field("score").ungrouped(),
                        IndexTypes.RANK, Collections.singletonMap(IndexOptions.RANK_COUNT_DUPLICATES, "true")));
            });
            recordStore.rebuildIndex(recordStore.getRecordMetaData().getIndex("score_count_dupes")).join();
            FDBStoredRecord<Message> rec1 = recordStore.loadRecord(Tuple.from("achilles"));
            assertEquals((Long)1L, recordStore.evaluateRecordFunction(rank, rec1).get());
            FDBStoredRecord<Message> rec2 = recordStore.loadRecord(Tuple.from("penelope"));
            assertEquals((Long)2L, recordStore.evaluateRecordFunction(rank, rec2).get());
            FDBStoredRecord<Message> rec3 = recordStore.loadRecord(Tuple.from("laodice"));
            assertEquals((Long)4L, recordStore.evaluateRecordFunction(rank, rec3).get());
        }
    }


    /** An index that counts duplicates, so a tie occupies two slots of the ranked set. */
    @Nonnull
    private RecordMetaDataHook tieIndex() {
        return md -> {
            md.removeIndex("BasicRankedRecord$score");
            md.addIndex("BasicRankedRecord", new Index("score_count_dupes", field("score").ungrouped(),
                    IndexTypes.RANK, Collections.singletonMap(IndexOptions.RANK_COUNT_DUPLICATES, "true")));
        };
    }

    @Nonnull
    private static ScanProperties scanIn(@Nonnull ExecuteProperties.ExecutionMode mode) {
        return ExecuteProperties.newBuilder().setExecutionMode(mode).build().asScanProperties(false);
    }

    /** The names a rank range returns, in scan order. */
    @Nonnull
    private List<String> namesForRankRange(@Nonnull TupleRange range,
                                           @Nonnull ExecuteProperties.ExecutionMode mode) throws Exception {
        final List<String> names = new ArrayList<>();
        try (RecordCursorIterator<FDBIndexedRecord<Message>> cursor =
                     recordStore.scanIndexRecords("score_count_dupes", IndexScanType.BY_RANK, range, null,
                             scanIn(mode)).asIterator()) {
            while (cursor.hasNext()) {
                final TestRecordsRankProto.BasicRankedRecord.Builder rec =
                        TestRecordsRankProto.BasicRankedRecord.newBuilder();
                rec.mergeFrom(cursor.next().getRecord());
                names.add(rec.getName());
            }
        }
        return names;
    }

    @Nonnull
    private static TupleRange inclusiveRanks(long low, long high) {
        return new TupleRange(Tuple.from(low), Tuple.from(high),
                EndpointType.RANGE_INCLUSIVE, EndpointType.RANGE_INCLUSIVE);
    }

    private void buildTieIndex() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, tieIndex());
            recordStore.rebuildIndex(recordStore.getRecordMetaData().getIndex("score_count_dupes")).join();
            commit(context);
        }
    }

    /**
     * Under {@link ExecuteProperties.ExecutionMode#LEGACY} a rank range is a range over ordinal positions in the
     * ranked set. The scores are 75, 100, 200, 200, 300, so positions 3 and 4 are the second 200 and the 300 — but a
     * position is reached through a score bound, which cannot separate one member of a tie from the other, so the
     * first 200 comes back as well. Asserted so the ANSI SQL behaviour cannot change it by accident.
     */
    @Test
    void legacyRankScanOverPositionsIncludesAWholeTie() throws Exception {
        buildTieIndex();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, tieIndex());
            assertEquals(List.of("helen", "penelope", "laodice"),
                    namesForRankRange(inclusiveRanks(3L, 4L), ExecuteProperties.ExecutionMode.LEGACY));
        }
    }

    /**
     * Under {@link ExecuteProperties.ExecutionMode#ANSI_SQL} the same bounds mean SQL ranks: one-based, shared by a
     * tie, and skipping afterwards, so the same scores rank 1, 2, 3, 3, 5 with nothing at rank 4.
     */
    @Test
    void ansiSqlRankScanSelectsWholeTies() throws Exception {
        buildTieIndex();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, tieIndex());
            final ExecuteProperties.ExecutionMode ansi = ExecuteProperties.ExecutionMode.ANSI_SQL;
            assertEquals(List.of("laodice"), namesForRankRange(inclusiveRanks(4L, 5L), ansi));
            assertEquals(List.of("helen", "penelope"), namesForRankRange(inclusiveRanks(3L, 3L), ansi));
            assertEquals(List.of(), namesForRankRange(inclusiveRanks(4L, 4L), ansi));
        }
    }

    /**
     * Every rank range over every tie arrangement, checked against ranks computed outside the index.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("tieArrangements")
    void ansiSqlRankRangesMatchComputedRanks(String name, long[] scores) throws Exception {
        final List<String> names = new ArrayList<>();
        for (int i = 0; i < scores.length; i++) {
            names.add(String.format("r%02d", i));
        }
        final Map<String, Long> ranks = new HashMap<>();
        for (int i = 0; i < scores.length; i++) {
            long smaller = 0;
            for (long other : scores) {
                if (other < scores[i]) {
                    smaller++;
                }
            }
            ranks.put(names.get(i), smaller + 1L);
        }

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, tieIndex());
            recordStore.deleteAllRecords();
            for (int i = 0; i < scores.length; i++) {
                recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                        .setName(names.get(i)).setScore((int)scores[i]).setGender("x").build());
            }
            recordStore.rebuildIndex(recordStore.getRecordMetaData().getIndex("score_count_dupes")).join();
            commit(context);
        }

        final Long[] bounds = {null, 0L, 1L, 2L, 3L, 4L, 5L, 6L};
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, tieIndex());
            for (Long low : bounds) {
                for (Long high : bounds) {
                    for (boolean lowInclusive : new boolean[] {true, false}) {
                        for (boolean highInclusive : new boolean[] {true, false}) {
                            if ((low == null && !lowInclusive) || (high == null && !highInclusive)) {
                                continue;
                            }
                            final List<String> expected = names.stream()
                                    .filter(n -> rankInRange(ranks.get(n), low, lowInclusive, high, highInclusive))
                                    .sorted(Comparator.<String, Long>comparing(ranks::get).thenComparing(n -> n))
                                    .collect(Collectors.toList());
                            final TupleRange range = new TupleRange(
                                    low == null ? null : Tuple.from(low),
                                    high == null ? null : Tuple.from(high),
                                    low == null ? EndpointType.TREE_START
                                                : lowInclusive ? EndpointType.RANGE_INCLUSIVE : EndpointType.RANGE_EXCLUSIVE,
                                    high == null ? EndpointType.TREE_END
                                                 : highInclusive ? EndpointType.RANGE_INCLUSIVE : EndpointType.RANGE_EXCLUSIVE);
                            assertEquals(expected,
                                    namesForRankRange(range, ExecuteProperties.ExecutionMode.ANSI_SQL),
                                    () -> String.format("%s, rank %s%s, %s%s", name,
                                            lowInclusive ? "[" : "(", low == null ? "-inf" : low,
                                            high == null ? "+inf" : high, highInclusive ? "]" : ")"));
                        }
                    }
                }
            }
        }
    }

    private static boolean rankInRange(long rank, Long low, boolean lowInclusive, Long high, boolean highInclusive) {
        if (low != null && (lowInclusive ? rank < low : rank <= low)) {
            return false;
        }
        return high == null || (highInclusive ? rank <= high : rank < high);
    }

    static Stream<Arguments> tieArrangements() {
        return Stream.of(
                Arguments.of("no ties", new long[] {10, 20, 30, 40, 50}),
                Arguments.of("tie at the low bound", new long[] {10, 10, 30, 40, 50}),
                Arguments.of("tie in the middle", new long[] {10, 20, 20, 40, 50}),
                Arguments.of("tie at the high bound", new long[] {10, 20, 30, 50, 50}),
                Arguments.of("two separate ties", new long[] {10, 10, 30, 30, 50}),
                Arguments.of("triple tie", new long[] {10, 20, 20, 20, 50}),
                Arguments.of("every score tied", new long[] {10, 10, 10, 10, 10}));
    }

    @Test
    void checkUpdateWithTies() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            FDBStoredRecord<Message> rec = recordStore.loadRecord(Tuple.from("laodice"));
            RecordFunction<Long> rank = Query.rank("score").getFunction();

            assertEquals((Long)3L, recordStore.evaluateRecordFunction(rank, rec).get());

            assertTrue(recordStore.deleteRecord(Tuple.from("helen")));
            assertEquals((Long)3L, recordStore.evaluateRecordFunction(rank, rec).get());

            assertTrue(recordStore.deleteRecord(Tuple.from("penelope")));
            assertEquals((Long)2L, recordStore.evaluateRecordFunction(rank, rec).get());
        }
    }

    @Test
    void complexRankQuery() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setRequiredResults(ImmutableList.of(field("name")))
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("M"),
                        Query.rank(field("score").groupBy(field("gender"))).greaterThan(0L),
                        Query.rank(field("score").groupBy(field("gender"))).lessThan(2L)
                ))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertMatchesExactly(plan,
                coveringIndexPlan()
                        .where(indexPlanOf(indexPlan()
                                .where(RecordQueryPlanMatchers.indexName("rank_by_gender"))
                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                .and(scanComparisons(range("([M, 0],[M, 2])"))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            try (RecordCursor<FDBQueriedRecord<Message>> cursor = recordStore.executeQuery(plan)) {
                FDBQueriedRecord<Message> rec = cursor.getNext().get();
                TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                myrec.mergeFrom(rec.getRecord());
                assertEquals("achilles", myrec.getName());
                assertEquals(100, myrec.getScore());
                assertFalse(cursor.getNext().hasNext());
            }
        }
    }

    @DualPlannerTest
    void leftHalfIntervalRankQuery() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.rank("score").greaterThan(2L))
                .build();
        RecordQueryPlan plan = rankPlan(query,
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("([2],>"))));
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            try (RecordCursor<FDBQueriedRecord<Message>> cursor = executeRankPlan(plan)) {
                FDBQueriedRecord<Message> rec = cursor.getNext().get();
                TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                myrec.mergeFrom(rec.getRecord());
                assertEquals("laodice", myrec.getName());
                assertEquals(300, myrec.getScore());
                assertFalse(cursor.getNext().hasNext());
            }
        }
    }

    @DualPlannerTest
    void rightHalfIntervalRankQuery() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.rank("score").lessThan(2L))
                .build();
        RecordQueryPlan plan = rankPlan(query,
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("([null],[2])"))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            try (RecordCursor<FDBQueriedRecord<Message>> cursor = executeRankPlan(plan)) {
                RecordCursorResult<FDBQueriedRecord<Message>> result = cursor.getNext();
                FDBQueriedRecord<Message> rec = result.get();
                TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                myrec.mergeFrom(rec.getRecord());
                assertEquals("hector", myrec.getName());
                assertEquals(75, myrec.getScore());
                result = cursor.getNext();
                assertTrue(result.hasNext());
                rec = result.get();
                myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                myrec.mergeFrom(rec.getRecord());
                assertEquals("achilles", myrec.getName());
                assertEquals(100, myrec.getScore());
                result = cursor.getNext();
                assertFalse(result.hasNext());
            }
        }
    }

    @DualPlannerTest
    void halfIntervalGroupedRankQuery() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("M"),
                        Query.rank(field("score").groupBy(field("gender"))).lessThan(1L)))
                .build();
        final BindingMatcher<? extends RecordQueryIndexPlan> rankScanMatcher =
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("rank_by_gender"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("([M, null],[M, 1])")));
        final RecordQueryPlan plan;
        if (planner instanceof CascadesPlanner) {
            plan = rankViaWindowValue("BasicRankedRecord", ImmutableList.of(ImmutableList.of("gender")),
                    ImmutableList.of("score"),
                    new Comparisons.SimpleComparison(Comparisons.Type.LESS_THAN, 1L),
                    baseValue -> ImmutableList.of(new ValuePredicate(
                            FieldValue.ofFieldName(baseValue, "gender"),
                            new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "M"))));
            assertMatchesExactly(plan, mapPlan(rankScanMatcher));
        } else {
            plan = planQuery(query);
            assertMatchesExactly(plan, rankScanMatcher);
        }

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            try (RecordCursor<FDBQueriedRecord<Message>> cursor = executeRankPlan(plan)) {
                FDBQueriedRecord<Message> rec = cursor.getNext().get();
                TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                myrec.mergeFrom(rec.getRecord());
                assertEquals("hector", myrec.getName());
                assertEquals(75, myrec.getScore());
                assertFalse(cursor.getNext().hasNext());
            }
        }
    }

    @DualPlannerTest
    void outOfBoundsRankQueries() throws Exception {
        final List<RecordQuery> queries = Arrays.asList(
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThan(-1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThanOrEquals(-1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThan(-1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThanOrEquals(-1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").equalsValue(-1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThan(0L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThanOrEquals(0L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThan(0L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThanOrEquals(0L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").equalsValue(0L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThan(3L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThanOrEquals(3L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThan(3L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThanOrEquals(3L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").equalsValue(3L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThan(4L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThanOrEquals(4L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThan(4L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThanOrEquals(4L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").equalsValue(4L)).build()
        );
        List<String> boundsStrings = Arrays.asList(
                "([null],[-1])",
                "([null],[-1]]",
                "([-1],>",
                "[[-1],>",
                "[[-1],[-1]]",
                "([null],[0])",
                "([null],[0]]",
                "([0],>",
                "[[0],>",
                "[[0],[0]]",
                "([null],[3])",
                "([null],[3]]",
                "([3],>",
                "[[3],>",
                "[[3],[3]]",
                "([null],[4])",
                "([null],[4]]",
                "([4],>",
                "[[4],>",
                "[[4],[4]]"
        );

        final List<BindingMatcher<RecordQueryIndexPlan>> matchers = boundsStrings.stream()
                .map(bounds ->
                        indexPlan()
                                .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                .and(scanComparisons(range(bounds)))
                )
                .collect(ImmutableList.toImmutableList());


        List<List<String>> resultLists = Arrays.asList(
                Collections.emptyList(),
                Collections.emptyList(),
                Arrays.asList("hector", "achilles", "helen", "penelope", "laodice"),
                Arrays.asList("hector", "achilles", "helen", "penelope", "laodice"),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.singletonList("hector"),
                Arrays.asList("achilles", "helen", "penelope", "laodice"),
                Arrays.asList("hector", "achilles", "helen", "penelope", "laodice"),
                Collections.singletonList("hector"),
                Arrays.asList("hector", "achilles", "helen", "penelope"),
                Arrays.asList("hector", "achilles", "helen", "penelope", "laodice"),
                Collections.emptyList(),
                Collections.singletonList("laodice"),
                Collections.singletonList("laodice"),
                Arrays.asList("hector", "achilles", "helen", "penelope", "laodice"),
                Arrays.asList("hector", "achilles", "helen", "penelope", "laodice"),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyList()
        );

        //
        // The Cascades side reads an index that counts duplicates (it answers RANK() from no other), so helen and
        // penelope, tied on 200, take two slots of the ranked set and the zero-based ranks are 0, 1, 2, 2, 4 rather
        // than the dense 0, 1, 2, 2, 3 above. A LEGACY scan still converts a rank range as a range of positions in the
        // ranked set, and position 3 is penelope's, so the three ranges that end or start there -- < 3, >= 3, = 3 --
        // cut through the tie (see page 06 of the window function design notes, "Rank versus position").
        //
        final List<List<String>> cascadesResultLists = new ArrayList<>(resultLists);
        cascadesResultLists.set(10, Arrays.asList("hector", "achilles"));
        cascadesResultLists.set(11, Arrays.asList("hector", "achilles", "helen", "penelope"));
        cascadesResultLists.set(12, Collections.singletonList("laodice"));
        cascadesResultLists.set(13, Arrays.asList("helen", "penelope", "laodice"));
        cascadesResultLists.set(14, Arrays.asList("helen", "penelope"));
        cascadesResultLists.set(15, Arrays.asList("hector", "achilles", "helen", "penelope"));
        cascadesResultLists.set(18, Collections.singletonList("laodice"));
        cascadesResultLists.set(19, Collections.singletonList("laodice"));
        final List<List<String>> expectedResultLists =
                planner instanceof CascadesPlanner ? cascadesResultLists : resultLists;

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);

            for (int i = 0; i < queries.size(); i++) {
                RecordQueryPlan plan = rankPlan(queries.get(i), matchers.get(i));
                List<String> names = executeRankPlan(plan)
                        .map(record -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(record.getRecord()).getName())
                        .asList().join();
                assertEquals(expectedResultLists.get(i), names, "Iteration " + i);
            }
        }
    }

    @Test
    void outOfBoundsRankQueries2() throws Exception {
        List<RecordQuery> queries = Arrays.asList(
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.and(Query.rank("score").greaterThan(-3L), Query.rank("score").lessThan(-1L))).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.and(Query.rank("score").greaterThan(-3L), Query.rank("score").lessThan(2L))).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.and(Query.rank("score").greaterThan(-3L), Query.rank("score").lessThan(6L))).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.and(Query.rank("score").greaterThan(1L), Query.rank("score").lessThan(6L))).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.and(Query.rank("score").greaterThan(4L), Query.rank("score").lessThan(6L))).build()
        );
        List<String> boundsStrings = Arrays.asList(
                "([-3],[-1])",
                "([-3],[2])",
                "([-3],[6])",
                "([1],[6])",
                "([4],[6])"
        );

        final List<BindingMatcher<RecordQueryIndexPlan>> matchers = boundsStrings.stream()
                .map(bounds ->
                        indexPlan()
                                .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                .and(scanComparisons(range(bounds)))
                )
                .collect(ImmutableList.toImmutableList());

        List<List<String>> resultLists = Arrays.asList(
                Collections.emptyList(),
                Arrays.asList("hector", "achilles"),
                Arrays.asList("hector", "achilles", "helen", "penelope", "laodice"),
                Arrays.asList("helen", "penelope", "laodice"),
                Collections.emptyList()
        );

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);

            for (int i = 0; i < queries.size(); i++) {
                RecordQueryPlan plan = planQuery(queries.get(i));
                assertMatchesExactly(plan, matchers.get(i));
                List<String> names = recordStore.executeQuery(plan)
                        .map(record -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(record.getRecord()).getName())
                        .asList().join();
                assertEquals(names,  resultLists.get(i), "Iteration " + i);
            }
        }
    }

    @DualPlannerTest
    void queryWithRanks() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.field("gender").equalsValue("M"))
                .setSort(field("score"))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertMatchesExactly(plan,
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("rank_by_gender"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_VALUE))
                        .and(scanComparisons(range("[[M],[M]]"))));
        QueryRecordFunction<Long> ranker = Query.rank(field("score").groupBy(field("gender")));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            try (RecordCursorIterator<Pair<Message, Long>> cursor =
                         recordStore.executeQuery(plan)
                                 .mapPipelined(record -> ranker.eval(recordStore, EvaluationContext.EMPTY, record.getStoredRecord())
                                         .thenApply(rank -> Pair.of(record.getRecord(), rank)), recordStore.getPipelineSize(PipelineOperation.RECORD_FUNCTION))
                                 .asIterator()) {
                long rank = 0;
                while (cursor.hasNext()) {
                    Pair<Message, Long> recWithRank = cursor.next();
                    TestRecordsRankProto.BasicRankedRecord.Builder myrec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
                    myrec.mergeFrom(recWithRank.getLeft());
                    assertEquals((Long)rank++, recWithRank.getRight());
                }
            }
        }
    }

    @DualPlannerTest
    void containsNullScore() throws Exception {
        fdb = dbExtension.getDatabase();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.deleteAllRecords(); // Undo loadRecords().

            TestRecordsRankProto.BasicRankedRecord.Builder rec = TestRecordsRankProto.BasicRankedRecord.newBuilder();
            rec.setName("achilles");
            rec.setGender("m");
            recordStore.saveRecord(rec.build());

            rec.clear();
            rec.setName("helen");
            rec.setScore(1);
            rec.setGender("f");
            recordStore.saveRecord(rec.build());

            commit(context);
        }

        List<RecordQuery> queries = Arrays.asList(
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").equalsValue(0L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").equalsValue(1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThanOrEquals(1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").lessThan(1L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThanOrEquals(0L)).build(),
                RecordQuery.newBuilder().setRecordType("BasicRankedRecord").setFilter(Query.rank("score").greaterThan(0L)).build()
        );
        List<String> planStrings = Arrays.asList(
                "Index(BasicRankedRecord$score [[0],[0]] BY_RANK)",
                "Index(BasicRankedRecord$score [[1],[1]] BY_RANK)",
                "Index(BasicRankedRecord$score ([null],[1]] BY_RANK)",
                "Index(BasicRankedRecord$score ([null],[1]) BY_RANK)",
                "Index(BasicRankedRecord$score [[0],> BY_RANK)",
                "Index(BasicRankedRecord$score ([0],> BY_RANK)"
        );

        List<String> boundsStrings = Arrays.asList(
                "[[0],[0]]",
                "[[1],[1]]",
                "([null],[1]]",
                "([null],[1])",
                "[[0],>",
                "([0],>"
        );

        final List<BindingMatcher<RecordQueryIndexPlan>> matchers =
                boundsStrings.stream()
                        .map(bounds ->
                                indexPlan()
                                        .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                        .and(scanComparisons(range(bounds)))
                        )
                        .collect(ImmutableList.toImmutableList());

        List<RecordQueryPlan> plans = IntStream.range(0, queries.size())
                .mapToObj(i -> rankPlan(queries.get(i), matchers.get(i)))
                .collect(Collectors.toList());
        List<List<String>> resultLists = Arrays.asList(
                Collections.singletonList("achilles"),
                Collections.singletonList("helen"),
                Arrays.asList("achilles", "helen"),
                Collections.singletonList("achilles"),
                Arrays.asList("achilles", "helen"),
                Collections.singletonList("helen")
        );
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);

            for (int i = 0; i < plans.size(); i++) {
                List<String> names = executeRankPlan(plans.get(i))
                        .map(record -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(record.getRecord()).getName())
                        .asList().join();
                assertEquals(resultLists.get(i), names);
            }
        }
    }

    @DualPlannerTest
    void writeOnlyRankQuery() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.markIndexWriteOnly("rank_by_gender").join();
            final QueryComponent filter =
                    Query.rank(field("score").groupBy(field("gender"))).equalsValue(1L);
            RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType("BasicRankedRecord")
                    .setFilter(filter)
                    .build();
            RecordQueryPlan plan = recordStore.planQuery(query);
            assertMatchesExactly(plan,
                    filterPlan(
                            typeFilterPlan(
                                    scanPlan().where(scanComparisons(unbounded())))
                                    .where(recordTypes(containsAll(ImmutableSet.of("BasicRankedRecord")))))
                            .where(queryComponents(exactly(equalsObject(filter)))));
            assertThatThrownBy(() -> recordStore.executeQuery(plan).asList().join(), "Plan: " + plan + " " )
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(RecordCoreException.class);
        }
    }

    @Test
    void writeOnlyLookup() {
        assertThrows(RecordCoreException.class, () -> {
            fdb = dbExtension.getDatabase();
            try (FDBRecordContext context = openContext()) {
                openRecordStore(context);
                recordStore.markIndexWriteOnly("rank_by_gender").join();

                // Re-open to reload state.
                openRecordStore(context);
                TestRecordsRankProto.BasicRankedRecord record = TestRecordsRankProto.BasicRankedRecord.newBuilder()
                        .setName("achilles")
                        .setGender("M")
                        .setScore(10)
                        .build();
                FDBStoredRecord<Message> storedRecord = recordStore.saveRecord(record);
                IndexRecordFunction<Long> function = (IndexRecordFunction<Long>) Query.rank(field("score").groupBy(field("gender"))).getFunction();
                recordStore.evaluateRecordFunction(function, storedRecord);
            }
        });
    }

    @DualPlannerTest
    void nestedRankQuery() throws Exception {
        fdb = dbExtension.getDatabase();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.deleteAllRecords(); // Undo loadRecords().
            
            TestRecordsRankProto.NestedRankedRecord.Builder rec;
            TestRecordsRankProto.NestedRankedRecord.GameScore.Builder score;

            rec = TestRecordsRankProto.NestedRankedRecord.newBuilder();
            rec.setName("p1")
                    .setCountry("US");

            score = rec.addScoresBuilder();
            score.setGame("tennis")
                    .setTier("pro")
                    .setScore(10);

            score = rec.addScoresBuilder();
            score.setGame("pingpong")
                    .setTier("pro")
                    .setScore(100);

            recordStore.saveRecord(rec.build());

            rec = TestRecordsRankProto.NestedRankedRecord.newBuilder();
            rec.setName("p2")
                    .setCountry("US");

            score = rec.addScoresBuilder();
            score.setGame("tennis")
                    .setTier("pro")
                    .setScore(15);

            score = rec.addScoresBuilder();
            score.setGame("pingpong")
                    .setTier("pro")
                    .setScore(50);

            recordStore.saveRecord(rec.build());

            rec = TestRecordsRankProto.NestedRankedRecord.newBuilder();
            rec.setName("p3")
                    .setCountry("US");

            score = rec.addScoresBuilder();
            score.setGame("tennis")
                    .setTier("amateur")
                    .setScore(30);

            score = rec.addScoresBuilder();
            score.setGame("pingpong")
                    .setTier("amateur")
                    .setScore(200);

            recordStore.saveRecord(rec.build());

            rec = TestRecordsRankProto.NestedRankedRecord.newBuilder();
            rec.setName("p4")
                    .setCountry("UK");

            score = rec.addScoresBuilder();
            score.setGame("tennis")
                    .setTier("pro")
                    .setScore(50);

            score = rec.addScoresBuilder();
            score.setGame("pingpong")
                    .setTier("pro")
                    .setScore(90);

            recordStore.saveRecord(rec.build());

            commit(context);
        }

        // TODO: The nested query and ranking stuff isn't yet powerful enough to write the necessary query.

    }
    
    @DualPlannerTest
    void repeatedRankQuerySimple() throws Exception {
        fdb = dbExtension.getDatabase();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.deleteAllRecords(); // Undo loadRecords().

            TestRecordsRankProto.RepeatedRankedRecord.Builder rec = TestRecordsRankProto.RepeatedRankedRecord.newBuilder();

            rec.setName("patroclus")
                    .addScore(-5)
                    .addScore(5)
                    .addScore(-10)
                    .addScore(-11)
                    .addScore(-8);
            recordStore.saveRecord(rec.build());

            rec.clear();
            rec.setName("achilles")
                    .addScore(-14)
                    .addScore(5)
                    .addScore(9)
                    .addScore(-8)
                    .addScore(-1)
                    .addScore(-16);
            recordStore.saveRecord(rec.build());

            rec.clear();
            rec.setName("hector")
                    .addScore(-5)
                    .addScore(5)
                    .addScore(-3)
                    .addScore(-2)
                    .addScore(0)
                    .addScore(10);
            recordStore.saveRecord(rec.build());

            commit(context);
        }

        // Reordered by score:
        // [ -16 (Achilles), -14 (Achilles), -11 (Patroclus), -10 (Patroclus), -8 (Achilles, Patroclus), -5 (Hector, Patroclus),
        // -3 (Hector), -2 (Hector), -1 (Achilles), 0 (Hector), 5 (Achilles, Hector, Patroclus), 9 (Achilles), 10 (Hector)]

        GroupingKeyExpression expr = field("score", KeyExpression.FanType.FanOut).ungrouped();
        RecordQuery.Builder builder = RecordQuery.newBuilder()
                .setRecordType("RepeatedRankedRecord")
                .setFilter(
                        Query.rank(expr).lessThanOrEquals(10L));

        final BindingMatcher<? extends RecordQueryIndexPlan> rankScanMatcher =
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("score_by_repeated_field"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("([null],[10]]")));

        RecordQuery query = builder.setRemoveDuplicates(false).build();
        RecordQueryPlan plan;
        if (planner instanceof CascadesPlanner) {
            plan = repeatedRankViaWindowValue((CascadesPlanner)planner,
                    new Comparisons.SimpleComparison(Comparisons.Type.LESS_THAN_OR_EQUALS, 10L));
            assertMatchesExactly(plan, mapPlan(rankScanMatcher));
        } else {
            plan = planQuery(query);
            assertMatchesExactly(plan, rankScanMatcher);
        }
        List<String> res;

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            res = executeRankPlan(plan)
                    .map(rec -> TestRecordsRankProto.RepeatedRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
        }
        if (planner instanceof CascadesPlanner) {
            // The index counts duplicates here, so each (record, score) pair takes a slot of the ranked set. A LEGACY
            // scan converts rank <= 10 as positions: position 10 holds -1 (achilles), so the scan stops at score -1.
            assertEquals(Arrays.asList("achilles", "achilles", "patroclus", "patroclus", "achilles", "patroclus", "hector", "patroclus", "hector", "hector", "achilles"), res);
        } else {
            assertEquals(Arrays.asList("achilles", "achilles", "patroclus", "patroclus", "achilles", "patroclus", "hector", "patroclus", "hector", "hector", "achilles", "hector", "achilles", "hector", "patroclus"), res);
        }
        
        query = builder.setRemoveDuplicates(true).build();
        if (planner instanceof CascadesPlanner) {
            plan = repeatedRankViaWindowValue((CascadesPlanner)planner,
                    new Comparisons.SimpleComparison(Comparisons.Type.LESS_THAN_OR_EQUALS, 10L), true);
        } else {
            plan = planQuery(query);
        }
        if (planner instanceof CascadesPlanner) {
            // the window value is projected, so the scan's entries are mapped rather than covered, and the distinct
            // sits on top of that
            assertMatchesExactly(plan, unorderedPrimaryKeyDistinctPlan(mapPlan(rankScanMatcher)));
        } else {
            assertMatchesExactly(plan, unorderedPrimaryKeyDistinctPlan(rankScanMatcher));
        }

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            res = executeRankPlan(plan)
                    .map(rec -> TestRecordsRankProto.RepeatedRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
        }
        assertEquals(Arrays.asList("achilles", "patroclus", "hector"), res);
    }

    @Test
    void repeatedRankQuery() throws Exception {
        fdb = dbExtension.getDatabase();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.deleteAllRecords(); // Undo loadRecords().

            TestRecordsRankProto.RepeatedRankedRecord.Builder rec = TestRecordsRankProto.RepeatedRankedRecord.newBuilder();

            rec.setName("patroclus")
                    .addScore(-5)
                    .addScore(5)
                    .addScore(-10)
                    .addScore(-11)
                    .addScore(-8);
            recordStore.saveRecord(rec.build());

            rec.clear();
            rec.setName("achilles")
                    .addScore(-14)
                    .addScore(5)
                    .addScore(9)
                    .addScore(-8)
                    .addScore(-1)
                    .addScore(-16);
            recordStore.saveRecord(rec.build());

            rec.clear();
            rec.setName("hector")
                    .addScore(-5)
                    .addScore(5)
                    .addScore(-3)
                    .addScore(-2)
                    .addScore(0)
                    .addScore(10);
            recordStore.saveRecord(rec.build());

            commit(context);
        }

        // Reordered by score:
        // [ -16 (Achilles), -14 (Achilles), -11 (Patroclus), -10 (Patroclus), -8 (Achilles, Patroclus), -5 (Hector, Patroclus),
        // -3 (Hector), -2 (Hector), -1 (Achilles), 0 (Hector), 5 (Achilles, Hector, Patroclus), 9 (Achilles), 10 (Hector)]

        GroupingKeyExpression expr = field("score", KeyExpression.FanType.FanOut).ungrouped();
        RecordQuery.Builder builder = RecordQuery.newBuilder()
                .setRecordType("RepeatedRankedRecord")
                .setFilter(Query.and(
                        Query.rank(expr).greaterThanOrEquals(4L),
                        Query.rank(expr).lessThanOrEquals(10L)));

        RecordQuery query = builder.setRemoveDuplicates(false).build();
        RecordQueryPlan plan = planQuery(query);
        assertMatchesExactly(plan,
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("score_by_repeated_field"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("[[4],[10]]"))));
        List<String> res;

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            res = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.RepeatedRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
        }
        assertEquals(Arrays.asList("achilles", "patroclus", "hector", "patroclus", "hector", "hector", "achilles", "hector", "achilles", "hector", "patroclus"), res);

        query = builder.setRemoveDuplicates(true).build();
        plan = planQuery(query);
        assertMatchesExactly(plan,
                unorderedPrimaryKeyDistinctPlan(
                        indexPlan()
                                .where(RecordQueryPlanMatchers.indexName("score_by_repeated_field"))
                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                .and(scanComparisons(range("[[4],[10]]")))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            res = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.RepeatedRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
        }
        assertEquals(Arrays.asList("achilles", "patroclus", "hector"), res);
    }

    @Test
    void repeatedRankManyTies() throws Exception {
        Random random = new Random(2345);
        TestRecordsRankProto.RepeatedRankedRecord.Builder record1 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record1");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record2 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record2");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record3 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record3");
        for (int i = 0; i < 100; i++) {
            record1.addScore(random.nextInt(20));
            record2.addScore(random.nextInt(20));
            record3.addScore(random.nextInt(20));
        }
        repeatedRank(Stream.of(record1, record2, record3).map(builder -> builder.build()).collect(Collectors.toList()));
    }

    @DualPlannerTest
    void repeatedRankFewTies() throws Exception {
        Random random = new Random(2345);
        TestRecordsRankProto.RepeatedRankedRecord.Builder record1 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record1");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record2 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record2");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record3 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record3");
        for (int i = 0; i < 100; i++) {
            record1.addScore(random.nextInt(100));
            record2.addScore(random.nextInt(100));
            record3.addScore(random.nextInt(100));
        }
        repeatedRank(Stream.of(record1, record2, record3).map(builder -> builder.build()).collect(Collectors.toList()));
    }

    @DualPlannerTest
    void repeatedRankVeryFewTies() throws Exception {
        Random random = new Random(2345);
        TestRecordsRankProto.RepeatedRankedRecord.Builder record1 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record1");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record2 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record2");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record3 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record3");
        for (int i = 0; i < 100; i++) {
            record1.addScore(random.nextInt(1000));
            record2.addScore(random.nextInt(1000));
            record3.addScore(random.nextInt(1000));
        }
        repeatedRank(Stream.of(record1, record2, record3).map(builder -> builder.build()).collect(Collectors.toList()));
    }

    @DualPlannerTest
    void repeatedRankNoTies() throws Exception {
        TestRecordsRankProto.RepeatedRankedRecord.Builder record1 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record1");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record2 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record2");
        TestRecordsRankProto.RepeatedRankedRecord.Builder record3 = TestRecordsRankProto.RepeatedRankedRecord.newBuilder()
                .setName("record3");
        int j = 0;
        for (int i = 0; i < 100; i++) {
            record1.addScore(j);
            j++;
            record2.addScore(j);
            j++;
            record3.addScore(j);
            j++;
        }
        repeatedRank(Stream.of(record1, record2, record3).map(builder -> builder.build()).collect(Collectors.toList()));
    }

    private void repeatedRank(List<TestRecordsRankProto.RepeatedRankedRecord> records) throws Exception {
        fdb = dbExtension.getDatabase();
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.deleteAllRecords(); // Undo loadRecords().
            for (TestRecordsRankProto.RepeatedRankedRecord record : records) {
                recordStore.saveRecord(record);
            }
            commit(context);
        }

        final List<Pair<Integer, String>> recordsSortedByRankWithDuplicates = records.stream()
                .flatMap(record -> record.getScoreList().stream().map(score -> Pair.of(score, record.getName())))
                .sorted(Comparator.comparing(Pair::getLeft))
                .collect(Collectors.toList());

        List<Set<String>> rankWithTies = new ArrayList<>();
        Integer lastScore = null;
        for (Pair<Integer, String> recordsSortedByRankWithDuplicate : recordsSortedByRankWithDuplicates) {
            int score = recordsSortedByRankWithDuplicate.getLeft();
            final String name = recordsSortedByRankWithDuplicate.getRight();
            if (lastScore == null || !lastScore.equals(score)) {
                // A set as the same record can have the same score multiple times, but each unique score,
                // per record, will only be counted once
                Set<String> tie = new HashSet<>();
                tie.add(name);
                rankWithTies.add(tie);
            } else {
                rankWithTies.get(rankWithTies.size() - 1).add(name);
            }
            lastScore = score;
        }


        GroupingKeyExpression expr = field("score", KeyExpression.FanType.FanOut).ungrouped();
        RecordQuery.Builder builder = RecordQuery.newBuilder()
                .setRecordType("RepeatedRankedRecord")
                .setFilter(
                        Query.rank(expr).withParameterComparison(Comparisons.Type.EQUALS, "RANK_VALUE"));

        final BindingMatcher<? extends RecordQueryIndexPlan> rankScanMatcher =
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("score_by_repeated_field"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("[EQUALS $RANK_VALUE]")));

        final RecordQueryPlan plan;
        if (planner instanceof CascadesPlanner) {
            // As in checkRanks: spelled with a window value so the rewriting rule can produce a WindowExpression that
            // the match candidate can be matched against.
            plan = repeatedRankViaWindowValue((CascadesPlanner)planner);
            assertMatchesExactly(plan, mapPlan(rankScanMatcher));
        } else {
            RecordQuery query = builder.setRemoveDuplicates(false).build();
            plan = planQuery(query);
            assertMatchesExactly(plan, rankScanMatcher);
        }

        //
        // Without duplicates counted a tie takes one slot of the ranked set, so the i-th slot is the i-th distinct
        // score. The Cascades side reads an index that counts them, where every occurrence of a score takes a slot,
        // and a LEGACY rank = i is read as position i: every position a tie occupies returns the whole tie.
        //
        final List<Set<String>> expectedAtRank;
        if (planner instanceof CascadesPlanner) {
            final Map<Integer, Set<String>> tieByScore = new HashMap<>();
            recordsSortedByRankWithDuplicates.forEach(scoreAndName ->
                    tieByScore.computeIfAbsent(scoreAndName.getLeft(), ignored -> new HashSet<>()).add(scoreAndName.getRight()));
            expectedAtRank = recordsSortedByRankWithDuplicates.stream()
                    .map(scoreAndName -> tieByScore.get(scoreAndName.getLeft()))
                    .collect(Collectors.toList());
        } else {
            expectedAtRank = rankWithTies;
        }
        assertAll(IntStream.range(0, expectedAtRank.size()).mapToObj(i -> () -> {
            Set<String> tie = expectedAtRank.get(i);

            try (FDBRecordContext context = openContext()) {
                try {
                    openRecordStore(context);
                } catch (Exception e) {
                    Assertions.fail(e);
                }
                final List<String> actualRecords = namesAtRank(plan, i);
                assertThat("For Rank " + i, actualRecords, containsInAnyOrder(tie.toArray()));
            }
        }));
    }

    @DualPlannerTest
    void headerRankQuery() {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("HeaderRankedRecord")
                .setFilter(Query.and(
                        Query.field("header").matches(Query.field("group").equalsValue("buffaloes")),
                        Query.rank(field("score").groupBy(field("header").nest(field("group")))).greaterThan(1L)))
                .build();
        final BindingMatcher<? extends RecordQueryIndexPlan> rankScanMatcher =
                indexPlan()
                        .where(RecordQueryPlanMatchers.indexName("score_by_nested_id"))
                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                        .and(scanComparisons(range("([buffaloes, 1],[buffaloes]]")));
        if (planner instanceof CascadesPlanner) {
            final RecordQueryPlan plan = rankViaWindowValue("HeaderRankedRecord",
                    ImmutableList.of(ImmutableList.of("header", "group")), ImmutableList.of("score"),
                    new Comparisons.SimpleComparison(Comparisons.Type.GREATER_THAN, 1L),
                    baseValue -> ImmutableList.of(new ValuePredicate(
                            FieldValue.ofFieldNames(baseValue, ImmutableList.of("header", "group")),
                            new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "buffaloes"))));
            assertMatchesExactly(plan, mapPlan(rankScanMatcher));
            return;
        }
        RecordQueryPlan plan = planQuery(query);
        assertEquals("ISCAN(score_by_nested_id ([buffaloes, 1],[buffaloes]] BY_RANK)", plan.toString());
        assertMatchesExactly(plan, rankScanMatcher);
    }

    @Test
    void rankWithoutGroupRestriction() throws Exception {
        // Grouped rank in filter but query results include all groups.
        final var filter = Query.rank(field("score").groupBy(field("gender"))).equalsValue(1L);
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(filter)
                .build();
        RecordQueryPlan plan = planQuery(query);
        if (planner instanceof RecordQueryPlanner) {
            assertMatchesExactly(plan,
                    filterPlan(
                            typeFilterPlan(
                                    scanPlan().where(scanComparisons(unbounded())))
                                    .where(recordTypes(containsAll(ImmutableSet.of("BasicRankedRecord")))))
                            .where(queryComponents(exactly(equalsObject(filter)))));
        } else {
            // TODO We currently cannot plan this query as the query component associated with it does not have a QGM
            //      representation which would be encoded as the compensation of that predicate.
            Assertions.fail();
        }
        
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("achilles", "laodice"), names);
            commit(context);
        }
    }

    @Test
    void rankPlusOtherQuery() throws Exception {
        // Filter by the overall rank, not the rank by gender.
        // Further filter by the gender, for which by gender rank index in BY_VALUE mode is suitable.
        // Should then use one rank index for score_for_rank and the other for the index scan.
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("M"),
                        Query.rank(field("score").ungrouped()).greaterThanOrEquals(1L),
                        Query.rank(field("score").ungrouped()).lessThan(3L)))
                .build();
        RecordQueryPlan plan = planQuery(query);
        List<String> tupleBounds = Arrays.asList("GREATER_THAN_OR_EQUALS $__rank_0", "LESS_THAN $__rank_1");
        assertThat(plan, scoreForRank(
                containsInAnyOrder(Arrays.asList(hasToString("__rank_0 = BasicRankedRecord$score.score_for_rank(1)"),
                        hasToString("__rank_1 = BasicRankedRecord$score.score_for_rank_else_skip(3)"))),
                indexScan(allOf(indexName("rank_by_gender"), bounds(anyOf(
                Collections2.permutations(tupleBounds).stream()
                .map(ls -> hasTupleString("[EQUALS M, [" + String.join(" && ", ls) + "]]"))
                .collect(Collectors.toList())))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("achilles"), names);
            commit(context);
        }
    }

    @Test
    void twoRankPredicates() throws Exception {
        // Different rank predicates: at most one can be used in the scan.
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("M"),
                        Query.rank(field("score").ungrouped()).lessThan(3L),
                        Query.rank(field("score").groupBy(field("gender"))).equalsValue(1L)))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertThat(plan, scoreForRank(contains(
                        hasToString("__rank_0 = BasicRankedRecord$score.score_for_rank_else_skip(3)")),
                fetch(filter(new FieldWithComparison("score",
                                new Comparisons.ParameterComparison(Comparisons.Type.LESS_THAN, "__rank_0", Bindings.Internal.RANK)),
                        coveringIndexScan(indexScan(allOf(indexName("rank_by_gender"), bounds(hasTupleString("[[M, 1],[M, 1]]")))))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("achilles"), names);
            commit(context);
        }
    }

    @Test
    void rankPlusRankIn1() throws Exception {
        // Different rank predicates: at most one can be used in the scan.
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("M"),
                        Query.rank(field("score").ungrouped()).in(Arrays.asList(0L, 2L)),
                        Query.rank(field("score").groupBy(field("gender"))).lessThanOrEquals(1L)))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertThat(plan, inValues(equalTo(Arrays.asList(0L, 2L)), scoreForRank(
                containsInAnyOrder(
                        hasToString("__rank_0 = BasicRankedRecord$score.score_for_rank($__in_rank__0)")),
                fetch(filter(rankComparisonFor("score", Comparisons.Type.EQUALS, "__rank_0"),
                        coveringIndexScan(indexScan(allOf(indexName("rank_by_gender"), bounds(hasTupleString("([M, null],[M, 1]]"))))))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("hector"), names);
            commit(context);
        }
    }

    @Test
    void rankPlusRankIn2() throws Exception {
        // Different rank predicates: at most one can be used in the scan.
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("M"),
                        Query.rank(field("score").ungrouped()).lessThan(3L),
                        Query.rank(field("score").groupBy(field("gender"))).in("mranks")))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertThat(plan, inParameter(equalTo("mranks"), scoreForRank(
                containsInAnyOrder(
                        hasToString("__rank_0 = BasicRankedRecord$score.score_for_rank_else_skip(3)")),
                fetch(filter(rankComparisonFor("score", Comparisons.Type.LESS_THAN, "__rank_0"),
                        coveringIndexScan(indexScan(allOf(indexName("rank_by_gender"), bounds(hasTupleString("[EQUALS M, EQUALS $__in_rank__0]"))))))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            EvaluationContext bound = EvaluationContext.forBinding("mranks", Arrays.asList(0L, 1L, 3L));
            List<String> names = plan.execute(recordStore, bound)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("hector", "achilles"), names);
            commit(context);
        }
    }

    @Test
    void headerRankAndIdQuery() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("HeaderRankedRecord")
                .setFilter(Query.and(
                        Query.field("header").matches(Query.field("group").equalsValue("buffaloes")),
                        Query.field("header").matches(Query.field("id").greaterThan(100)),
                        Query.rank(field("score").groupBy(field("header").nest(field("group"))))
                                .lessThan(2L)))
                .build();
        planner.setIndexScanPreference(QueryPlanner.IndexScanPreference.PREFER_SCAN);
        RecordQueryPlan plan = planQuery(query);
        assertEquals("SRANK __rank_0 = score_by_nested_id.score_for_rank_else_skip(buffaloes, 2) | " +
                        "SCAN(([buffaloes, 100],[buffaloes]]) | TFILTER HeaderRankedRecord | QCFILTER score LESS_THAN $__rank_0",
                plan.toString());

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            TestRecordsRankProto.HeaderRankedRecord.Builder recordBuilder = TestRecordsRankProto.HeaderRankedRecord.newBuilder();

            // id too low
            recordBuilder.getHeaderBuilder().setGroup("buffaloes").setId(99);
            recordBuilder.setScore(1);
            recordStore.saveRecord(recordBuilder.build());

            // rank too high
            recordBuilder.getHeaderBuilder().setGroup("buffaloes").setId(101);
            recordBuilder.setScore(100);
            recordStore.saveRecord(recordBuilder.build());

            // match
            recordBuilder.getHeaderBuilder().setGroup("buffaloes").setId(102);
            recordBuilder.setScore(10);
            recordStore.saveRecord(recordBuilder.build());

            // wrong group
            recordBuilder.getHeaderBuilder().setGroup("bison").setId(110);
            recordBuilder.setScore(2);
            recordStore.saveRecord(recordBuilder.build());

            List<Integer> ids = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.HeaderRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getHeader().getId())
                    .asList().join();
            assertEquals(Arrays.asList(102), ids);
            commit(context);
        }
    }

    @Test
    public void rankPlusRankHighOutOfBounds() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("F"),
                        Query.rank(field("score").ungrouped()).lessThan(100L),
                        Query.rank(field("score").groupBy(field("gender"))).greaterThan(0L)))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertThat(plan, scoreForRank(
                containsInAnyOrder(hasToString("__rank_0 = BasicRankedRecord$score.score_for_rank_else_skip(100)")),
                fetch(filter(rankComparisonFor("score", Comparisons.Type.LESS_THAN, "__rank_0"),
                        coveringIndexScan(indexScan(allOf(indexName("rank_by_gender"), bounds(hasTupleString("([F, 0],[F]]")))))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("laodice"), names);
            commit(context);
        }
    }

    @Test
    public void rankPlusRankLowOutOfBounds() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("F"),
                        Query.rank(field("score").ungrouped()).greaterThan(100L),
                        Query.rank(field("score").groupBy(field("gender"))).greaterThan(0L)))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertThat(plan, scoreForRank(containsInAnyOrder(
                hasToString("__rank_0 = BasicRankedRecord$score.score_for_rank(100)")),
                fetch(filter(rankComparisonFor("score", Comparisons.Type.GREATER_THAN, "__rank_0"),
                        coveringIndexScan(indexScan(allOf(indexName("rank_by_gender"), bounds(hasTupleString("([F, 0],[F]]")))))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Collections.emptyList(), names);
            commit(context);
        }
    }

    @Test
    public void rankPlusMatchingNonRankIndex() throws Exception {
        RecordMetaDataHook hook = md -> md.addIndex("BasicRankedRecord", new Index("AaaSumIndex", field("score").ungrouped(), IndexTypes.SUM));
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, hook);
            // Ordinarily the stable order is the persistent form; force new index to the front.
            recordStore.getRecordMetaData().getRecordType("BasicRankedRecord").getIndexes().sort(Comparator.comparing(Index::getName));
            recordStore.rebuildIndex(recordStore.getRecordMetaData().getIndex("AaaSumIndex")).join();
            commit(context);
        }
        // New index should not interfere with score_for_rank choice.
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.and(
                        Query.field("gender").equalsValue("F"),
                        Query.rank(field("score").ungrouped()).equalsValue(2L)))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertEquals("SRANK __rank_0 = BasicRankedRecord$score.score_for_rank(2) | " +
                        "ISCAN(rank_by_gender [EQUALS F, EQUALS $__rank_0])",
                plan.toString());

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, hook);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("helen", "penelope"), names);
            assertEquals(875L, recordStore.evaluateAggregateFunction(Collections.singletonList("BasicRankedRecord"),
                    new IndexAggregateFunction(FunctionNames.SUM, field("score"), null), Key.Evaluated.EMPTY, IsolationLevel.SNAPSHOT)
                    .join().getLong(0));
            commit(context);
        }
    }

    @DualPlannerTest
    public void compoundWithNullOther() throws Exception {
        final var filter = Query.or(
                Query.field("gender").notEquals("M"),
                Query.rank("score").lessThanOrEquals(0L));
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(filter)
                .build();
        final RecordQueryPlan plan;
        if (planner instanceof CascadesPlanner) {
            plan = rankCombinedWithPredicateViaWindowValue((rankValue, baseValue) -> OrPredicate.or(
                    new ValuePredicate(rankValue,
                            new Comparisons.SimpleComparison(Comparisons.Type.LESS_THAN_OR_EQUALS, 0L)),
                    new ValuePredicate(FieldValue.ofFieldName(baseValue, "gender"),
                            new Comparisons.SimpleComparison(Comparisons.Type.NOT_EQUALS, "M"))));
            // as in rankScanUnion: a row satisfies the disjunction by its rank or by its gender, so the scan reports
            // every row's rank and the disjunction is a residual. The old planner cannot use the rank index here at
            // all and falls back on a full scan with the query component as a filter.
            assertMatchesExactly(plan,
                    mapPlan(
                            predicatesFilterPlan(
                                    indexPlan()
                                            .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                            .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                            .and(scanComparisons(unbounded())))));
        } else {
            plan = planQuery(query);
            assertEquals("SCAN(<,>) | TFILTER BasicRankedRecord | QCFILTER Or([gender NOT_EQUALS M, rank(Field { 'score' None} group 1) LESS_THAN_OR_EQUALS 0])", plan.toString());
            assertMatchesExactly(plan,
                    filterPlan(
                            typeFilterPlan(
                                    scanPlan().where(scanComparisons(unbounded())))
                                    .where(recordTypes(containsAll(ImmutableSet.of("BasicRankedRecord")))))
                            .where(queryComponents(exactly(equalsObject(filter)))));
        }

        TestRecordsRankProto.BasicRankedRecord recordWithNoGender = TestRecordsRankProto.BasicRankedRecord.newBuilder()
                .setName("no_assumptions").setScore(500).build();

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.saveRecord(recordWithNoGender);
            List<String> names = executeRankPlan(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(ImmutableSet.of("hector", "helen", "laodice", "penelope"), ImmutableSet.copyOf(names));
            commit(context);
        }
    }

    @Test
    void countNotPossibleWithoutUniqueIndex() throws Exception {
        assertThrows(RecordCoreException.class, () -> {
            try (FDBRecordContext context = openContext()) {
                openRecordStore(context);
                recordStore.evaluateAggregateFunction(Collections.singletonList("BasicRankedRecord"),
                        IndexFunctionHelper.count(field("gender")),
                        Key.Evaluated.scalar("M"),
                        IsolationLevel.SERIALIZABLE);
            }
        });
    }

    @Test
    public void uniquenessViolationWithTies() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.deleteAllRecords(); // Undo loadRecords
            commit(context);
        }
        assertThrows(RecordIndexUniquenessViolation.class, () -> {
            try (FDBRecordContext context = openContext()) {
                openRecordStore(context, md -> {
                    md.addUniversalIndex(FDBRecordStoreTestBase.globalCountIndex());
                    md.removeIndex("rank_by_gender");
                    md.addIndex("BasicRankedRecord",
                            new Index("unique_rank_by_gender", field("score").groupBy(field("gender")), EmptyKeyExpression.EMPTY,
                                    IndexTypes.RANK, IndexOptions.UNIQUE_OPTIONS));
                });
                for (Object[] rec : RECORDS) {
                    recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                            .setName((String) rec[0])
                            .setScore((Integer) rec[1])
                            .setGender((String) rec[2])
                            .build());
                }
                commit(context);
            }
        });
    }

    @Test
    public void countIfUnique() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            recordStore.deleteAllRecords(); // Undo loadRecords().
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, md -> {
                md.addUniversalIndex(FDBRecordStoreTestBase.globalCountIndex());
                md.removeIndex("rank_by_gender");
                md.addIndex("BasicRankedRecord",
                        new Index("unique_rank_by_gender", field("score").groupBy(field("gender")), EmptyKeyExpression.EMPTY,
                                IndexTypes.RANK, IndexOptions.UNIQUE_OPTIONS));
            });
            for (Object[] rec : RECORDS) {
                if ("F".equals(rec[2])) {
                    continue;
                }
                recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                        .setName((String) rec[0])
                        .setScore((Integer) rec[1])
                        .setGender((String) rec[2])
                        .build());
            }
            assertEquals(2L,
                    recordStore.evaluateAggregateFunction(Collections.singletonList("BasicRankedRecord"),
                            IndexFunctionHelper.count(field("gender")),
                            Key.Evaluated.scalar("M"),
                            IsolationLevel.SERIALIZABLE)
                            .join().getLong(0));
            commit(context);
        }
    }

    /**
     * The names of the records at the given rank.
     */
    @Nonnull
    private List<String> namesAtRank(@Nonnull final RecordQueryPlan plan, final int rank) {
        return executeRankPlan(plan, Bindings.newBuilder().set("RANK_VALUE", rank).build())
                .map(rec -> TestRecordsRankProto.RepeatedRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                .asList().join();
    }

    /**
     * {@code rank() over (partition by <partitioningFieldPaths> order by <orderingFieldPath>) <rankComparison>}, with
     * {@code otherPredicates} on the base record alongside it, built as a graph so that the predicate carries a
     * {@link CompileTimeWindowValue} rather than the {@link RankValue} {@code Query.rank} produces: the rewriting rule
     * turns the former into a {@link WindowExpression} a rank index's match candidate can be matched against, while the
     * latter becomes an existential self-join no candidate models.
     */
    @Nonnull
    private RecordQueryPlan rankViaWindowValue(@Nonnull final String recordTypeName,
                                               @Nonnull final List<List<String>> partitioningFieldPaths,
                                               @Nonnull final List<String> orderingFieldPath,
                                               @Nonnull final Comparisons.Comparison rankComparison,
                                               @Nonnull final Function<Value, List<QueryPredicate>> otherPredicates) {
        return planGraph(() -> {
            final var base = fullTypeScan(planner.getRecordMetaData(), recordTypeName);
            final var baseValue = base.getFlowedObjectValue();
            final var rankValue = new CompileTimeWindowValue(CompileTimeWindowValue.WindowFunction.RANK,
                    ImmutableList.of(),
                    partitioningFieldPaths.stream()
                            .map(fieldPath -> (Value)FieldValue.ofFieldNames(baseValue, fieldPath))
                            .collect(ImmutableList.toImmutableList()),
                    ImmutableList.of(new WindowOrderingPart(FieldValue.ofFieldNames(baseValue, orderingFieldPath),
                            OrderingPart.RequestedSortOrder.ASCENDING)),
                    WindowFrameSpecification.defaultSpecification());
            final var expansion = GraphExpansion.builder();
            expansion.addQuantifier(base);
            expansion.addPredicate(new ValuePredicate(rankValue, rankComparison));
            otherPredicates.apply(baseValue).forEach(expansion::addPredicate);
            expansion.addResultValue(baseValue);
            final var qun = Quantifier.forEach(Reference.initialOf(expansion.build().buildSelect()));
            return Reference.initialOf(LogicalSortExpression.unsorted(qun));
        });
    }

    /**
     * {@code rank() over (order by score)} over the whole table, under the single predicate the caller builds from the
     * window value and the base record, which stays above the window expression because it mentions the window value.
     *
     * <p>That is where a predicate combined with {@code Query.rank(...)} belongs: the rank is taken over every record,
     * not over the records the other predicate keeps, so filtering first would rank a different set of rows. The
     * rewriting rule pushes a predicate that does not mention the window value below the window, which is WHERE's own
     * meaning, so a faithful spelling of these queries has to hand the rule one predicate that does.
     */
    @Nonnull
    private RecordQueryPlan rankCombinedWithPredicateViaWindowValue(
            @Nonnull final BiFunction<Value, Value, QueryPredicate> predicate) {
        return planGraph(() -> Reference.initialOf(LogicalSortExpression.unsorted(
                rankCombinedWithPredicateQuantifier(predicate))));
    }

    /**
     * The same, except that the predicate the caller builds is a select of its own on top, which is how a conjunction
     * of a rank comparison and a plain predicate has to be spelled: handed to the rewriting rule as one predicate it
     * stays one opaque conjunct, and a plain predicate alongside the rank in the same select would be pushed below the
     * window, where filtering would rank a different set of rows.
     */
    @Nonnull
    private RecordQueryPlan rankThenFilterViaWindowValue(@Nonnull final Comparisons.Comparison rankComparison,
                                                         @Nonnull final Function<Value, QueryPredicate> predicateAbove) {
        return planGraph(() -> {
            final var rankedQun = rankCombinedWithPredicateQuantifier(
                    (rankValue, baseValue) -> new ValuePredicate(rankValue, rankComparison));
            final var above = GraphExpansion.builder();
            above.addQuantifier(rankedQun);
            // the select below flows the record in a column of its own, so a column of it is read through that
            above.addPredicate(predicateAbove.apply(
                    FieldValue.ofOrdinalNumber(rankedQun.getFlowedObjectValue(), 0)));
            above.addResultValue(FieldValue.ofOrdinalNumber(rankedQun.getFlowedObjectValue(), 0));
            final var qun = Quantifier.forEach(Reference.initialOf(above.build().buildSelect()));
            return Reference.initialOf(LogicalSortExpression.unsorted(qun));
        });
    }

    /**
     * A quantifier over {@code rank() over (order by score)} on the whole table under the caller's predicate, flowing
     * the base record as it stands so that anything above reads its columns directly.
     */
    @Nonnull
    private Quantifier.ForEach rankCombinedWithPredicateQuantifier(
            @Nonnull final BiFunction<Value, Value, QueryPredicate> predicate) {
        final var base = fullTypeScan(planner.getRecordMetaData(), "BasicRankedRecord");
        final var baseValue = base.getFlowedObjectValue();
        final var rankValue = new CompileTimeWindowValue(CompileTimeWindowValue.WindowFunction.RANK,
                ImmutableList.of(), ImmutableList.of(),
                ImmutableList.of(new WindowOrderingPart(FieldValue.ofFieldName(baseValue, "score"),
                        OrderingPart.RequestedSortOrder.ASCENDING)),
                WindowFrameSpecification.defaultSpecification());
        final var expansion = GraphExpansion.builder();
        expansion.addQuantifier(base);
        expansion.addPredicate(predicate.apply(rankValue, baseValue));
        expansion.addResultValue(baseValue);
        return Quantifier.forEach(Reference.initialOf(expansion.build().buildSelect()));
    }

    /**
     * The plan for a query whose only filter is an ungrouped rank comparison, spelled as a window value for the
     * Cascades planner and left as it is for the old one, with the scan asserted either way. The window value is
     * projected rather than merely compared, so the Cascades plan maps the entries the scan reports.
     */
    @Nonnull
    private RecordQueryPlan rankPlan(@Nonnull final RecordQuery query,
                                     @Nonnull final BindingMatcher<? extends RecordQueryIndexPlan> rankScanMatcher) {
        if (planner instanceof CascadesPlanner) {
            final var rankComparison =
                    ((QueryRecordFunctionWithComparison)Objects.requireNonNull(query.getFilter())).getComparison();
            final var plan = rankViaWindowValue(Iterables.getOnlyElement(query.getRecordTypes()),
                    ImmutableList.of(), ImmutableList.of("score"), rankComparison,
                    baseValue -> ImmutableList.of());
            assertMatchesExactly(plan, mapPlan(rankScanMatcher));
            return plan;
        }
        final var plan = planQuery(query);
        assertMatchesExactly(plan, rankScanMatcher);
        return plan;
    }

    /**
     * Executes the plan as {@code recordStore.executeQuery} does, with the types it uses registered: a graph-built plan
     * decodes index entries into a record type of its own, which has to be in a repository for an entry to be read at
     * all. What comes back is the queried record the scan reported, which the map above it keeps.
     */
    @Nonnull
    private RecordCursor<FDBQueriedRecord<Message>> executeRankPlan(@Nonnull final RecordQueryPlan plan) {
        return executeRankPlan(plan, Bindings.EMPTY_BINDINGS);
    }

    @Nonnull
    private RecordCursor<FDBQueriedRecord<Message>> executeRankPlan(@Nonnull final RecordQueryPlan plan,
                                                                    @Nonnull final Bindings bindings) {
        return executeRankPlan(plan, bindings, null, ExecuteProperties.SERIAL_EXECUTE);
    }

    @Nonnull
    private RecordCursor<FDBQueriedRecord<Message>> executeRankPlan(@Nonnull final RecordQueryPlan plan,
                                                                    @Nonnull final Bindings bindings,
                                                                    @Nullable final byte[] continuation,
                                                                    @Nonnull final ExecuteProperties executeProperties) {
        final var typeRepository = TypeRepository.newBuilder().addAllTypes(usedTypes().evaluate(plan)).build();
        return plan.executePlan(recordStore,
                        EvaluationContext.forBindingsAndTypeRepository(bindings, typeRepository), continuation,
                        executeProperties)
                .map(QueryResult::getQueriedRecord);
    }

    /**
     * {@code rank() over (order by score) = $RANK_VALUE} over the exploded repeated field, which is what
     * {@code field("score", FanOut).ungrouped()} indexes.
     */
    @Nonnull
    private RecordQueryPlan repeatedRankViaWindowValue(@Nonnull final CascadesPlanner cascadesPlanner) {
        return repeatedRankViaWindowValue(cascadesPlanner,
                new Comparisons.ParameterComparison(Comparisons.Type.EQUALS, "RANK_VALUE"));
    }

    /**
     * {@code rank() over (order by score) <rankComparison>} over the exploded repeated field, as
     * {@link #repeatedRankViaWindowValue(CascadesPlanner)} but for any comparison.
     */
    @Nonnull
    private RecordQueryPlan repeatedRankViaWindowValue(@Nonnull final CascadesPlanner cascadesPlanner,
                                                       @Nonnull final Comparisons.Comparison rankComparison) {
        return repeatedRankViaWindowValue(cascadesPlanner, rankComparison, false);
    }

    /**
     * {@code rank() over (order by score) <rankComparison>} over the exploded repeated field, optionally with the
     * duplicates one record contributes removed, which is what {@code setRemoveDuplicates(true)} asks for.
     */
    @Nonnull
    private RecordQueryPlan repeatedRankViaWindowValue(@Nonnull final CascadesPlanner cascadesPlanner,
                                                       @Nonnull final Comparisons.Comparison rankComparison,
                                                       final boolean removeDuplicates) {
        return planGraph(() -> {
            final var base = (Quantifier.ForEach)fullTypeScan(cascadesPlanner.getRecordMetaData(),
                    "RepeatedRankedRecord");
            //
            // An explode is a table function over an ExplodeValue, flowing an (element, ordinal) struct per element. A
            // select over it projecting the element is what the window then orders by -- the same shape a fan-out key
            // expression expands to, which flows the element rather than the struct (KeyExpressionExpansionVisitor),
            // so that the ordering the query states and the one the candidate provides are the same value.
            //
            final var explode = Quantifier.forEach(Reference.initialOf(new TableFunctionExpression(
                    new ExplodeValue(FieldValue.ofFieldName(base.getFlowedObjectValue(), "score")))));
            final var element = Quantifier.forEach(Reference.initialOf(
                    GraphExpansion.builder()
                            .addQuantifier(explode)
                            .build()
                            .buildSelectWithResultValue(
                                    ExplodeValue.elementValue(explode.getFlowedObjectValue()))));
            final var rankValue = new CompileTimeWindowValue(CompileTimeWindowValue.WindowFunction.RANK,
                    ImmutableList.of(), ImmutableList.of(),
                    ImmutableList.of(new WindowOrderingPart(element.getFlowedObjectValue(),
                            OrderingPart.RequestedSortOrder.ASCENDING)),
                    WindowFrameSpecification.defaultSpecification());
            final var expansion = GraphExpansion.builder();
            expansion.addQuantifier(base);
            expansion.addQuantifier(element);
            expansion.addPredicate(new ValuePredicate(rankValue, rankComparison));
            expansion.addResultValue(base.getFlowedObjectValue());
            final var qun = Quantifier.forEach(Reference.initialOf(expansion.build().buildSelect()));
            if (removeDuplicates) {
                return Reference.initialOf(LogicalSortExpression.unsorted(
                        Quantifier.forEach(Reference.initialOf(new LogicalDistinctExpression(qun)))));
            }
            return Reference.initialOf(LogicalSortExpression.unsorted(qun));
        });
    }

    /**
     * {@code rank(score) over (order by score) = 2} over the whole table, built as a graph so that the predicate
     * carries a {@link CompileTimeWindowValue} rather than the {@link RankValue} {@code Query.rank} produces.
     */
    @Nonnull
    private RecordQueryPlan rankEqualsTwoViaWindowValue(@Nonnull final CascadesPlanner cascadesPlanner) {
        return planGraph(() -> {
            final var base = fullTypeScan(cascadesPlanner.getRecordMetaData(), "BasicRankedRecord");
            final var scoreValue = FieldValue.ofFieldName(base.getFlowedObjectValue(), "score");
            final var rankValue = new CompileTimeWindowValue(CompileTimeWindowValue.WindowFunction.RANK,
                    ImmutableList.of(), ImmutableList.of(),
                    ImmutableList.of(new WindowOrderingPart(scoreValue, OrderingPart.RequestedSortOrder.ASCENDING)),
                    WindowFrameSpecification.defaultSpecification());
            final var builder = GraphExpansion.builder();
            builder.addQuantifier(base);
            builder.addPredicate(new ValuePredicate(rankValue,
                    new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, 2L)));
            builder.addResultValue(base.getFlowedObjectValue());
            final var qun = Quantifier.forEach(Reference.initialOf(builder.build().buildSelect()));
            return Reference.initialOf(LogicalSortExpression.unsorted(qun));
        });
    }

    @Test
    public void countDistinct() throws Exception {
        final IndexAggregateFunction countByGender = new IndexAggregateFunction(FunctionNames.COUNT_DISTINCT,
                field("score").groupBy(field("gender")),
                null);
        final List<String> types = Collections.singletonList("BasicRankedRecord");
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            assertEquals(2, recordStore.evaluateAggregateFunction(types, countByGender, Key.Evaluated.scalar("M"), IsolationLevel.SERIALIZABLE).join().getLong(0));
            assertEquals(2, recordStore.evaluateAggregateFunction(types, countByGender, Key.Evaluated.scalar("F"), IsolationLevel.SERIALIZABLE).join().getLong(0));
            commit(context);
        }
    }

    @Test
    public void covering() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.rank("score").greaterThanOrEquals(2L))
                .setRequiredResults(Arrays.asList(field("name"), field("score")))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertThat(plan, coveringIndexScan(
                indexScan(allOf(indexName("BasicRankedRecord$score"), indexScanType(IndexScanType.BY_RANK), bounds(hasTupleString("[[2],>"))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<String> names = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            assertEquals(Arrays.asList("helen", "penelope", "laodice"), names);
            commit(context);
        }
    }

    @Test
    public void coveringScoreValues() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.field("gender").equalsValue("M"))
                .setRequiredResults(Arrays.asList(field("gender"), field("score")))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertThat(plan, coveringIndexScan(
                indexScan(allOf(indexName("rank_by_gender"), indexScanType(IndexScanType.BY_VALUE), bounds(hasTupleString("[[M],[M]]"))))));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            List<Integer> scores = recordStore.executeQuery(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getScore())
                    .asList().join();
            assertEquals(Arrays.asList(75, 100), scores);
            commit(context);
        }
    }

    @Test
    public void rankScanContinuation() throws Exception {
        RecordQuery query = RecordQuery.newBuilder()
                .setRecordType("BasicRankedRecord")
                .setFilter(Query.rank("score").lessThan(100))
                .build();
        RecordQueryPlan plan = planQuery(query);
        assertTrue(plan.hasIndexScan("BasicRankedRecord$score"));

        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            Multiset<String> names = HashMultiset.create();
            byte[] continuation = null;
            do {
                RecordCursor<FDBQueriedRecord<Message>> recs = recordStore.executeQuery(plan,
                        continuation, ExecuteProperties.newBuilder().setReturnedRowLimit(2).build());
                recs.forEach(rec -> names.add(TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())).join();
                continuation = recs.getNext().getContinuation().toBytes();
            } while (continuation != null);
            assertEquals(ImmutableMultiset.of("achilles", "hector", "helen", "penelope", "laodice"), names);
            commit(context);
        }
    }

    @DualPlannerTest
    void rankScanIntersection() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, md -> {
                md.removeIndex("rank_by_gender");
                md.addIndex("BasicRankedRecord", "gender");
            });
            recordStore.rebuildIndex(recordStore.getRecordMetaData().getIndex("BasicRankedRecord$gender")).join();
            // Laodice fails the rank test; need something that fails the gender test.
            recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                    .setName("patroclus")
                    .setScore(200)
                    .setGender("M")
                    .build());
            RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType("BasicRankedRecord")
                    .setFilter(Query.and(
                            Query.rank("score").equalsValue(2),
                            Query.field("gender").equalsValue("F")))
                    .build();
            final RecordQueryPlan plan;
            if (planner instanceof CascadesPlanner) {
                plan = rankThenFilterViaWindowValue(
                        new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, 2L),
                        rankedValue -> new ValuePredicate(FieldValue.ofFieldName(rankedValue, "gender"),
                                new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "F")));
            } else {
                plan = planQuery(query);
            }
            if (planner instanceof RecordQueryPlanner) {
                assertMatchesExactly(plan,
                                intersectionOnExpressionPlan(
                                        indexPlan()
                                                .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                                .and(scanComparisons(range("[[2],[2]]"))),
                                        indexPlan()
                                                .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$gender"))
                                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_VALUE))
                                                .and(scanComparisons(range("[[F],[F]]")))));
            } else {
                // the rank is projected rather than merely compared, so one scan answers the rank and the other
                // predicate is a residual on top of it -- where the old planner intersects two scans, neither of which
                // could report a rank
                assertMatchesExactly(plan,
                        mapPlan(
                                predicatesFilterPlan(
                                        indexPlan()
                                                .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                                .and(scanComparisons(range("[[2],[2]]"))))
                                        .where(predicates(valuePredicate(fieldValueWithFieldNames("gender"),
                                                new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "F"))))));
            }

            Set<String> names = new HashSet<>();
            Function<FDBQueriedRecord<Message>, String> name = rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName();
            RecordCursor<String> cursor = executeRankPlan(plan, Bindings.EMPTY_BINDINGS, null, ExecuteProperties.newBuilder().setReturnedRowLimit(1).build()).map(name);
            RecordCursorResult<String> result = cursor.getNext();
            assertTrue(result.hasNext());
            names.add(result.get());
            cursor = executeRankPlan(plan, Bindings.EMPTY_BINDINGS, result.getContinuation().toBytes(), ExecuteProperties.newBuilder().setReturnedRowLimit(1).build()).map(name);
            result = cursor.getNext();
            assertTrue(result.hasNext());
            names.add(result.get());
            cursor = executeRankPlan(plan, Bindings.EMPTY_BINDINGS, result.getContinuation().toBytes(), ExecuteProperties.newBuilder().setReturnedRowLimit(1).build()).map(name);
            result = cursor.getNext();
            assertFalse(result.hasNext());
            assertEquals(Sets.newHashSet("penelope", "helen"), names);
            commit(context);
        }
    }

    @DualPlannerTest
    void rankScanUnion() throws Exception {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, md -> {
                md.removeIndex("rank_by_gender");
                md.addIndex("BasicRankedRecord", "gender");
            });
            recordStore.rebuildIndex(recordStore.getRecordMetaData().getIndex("BasicRankedRecord$gender")).join();
            // Laodice fails the rank test; need something that fails the gender test.
            recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                    .setName("patroclus")
                    .setScore(200)
                    .setGender("M")
                    .build());
            RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType("BasicRankedRecord")
                    .setFilter(Query.or(
                            Query.rank("score").equalsValue(2),
                            Query.field("gender").equalsValue("F")))
                    .build();
            final RecordQueryPlan plan;
            if (planner instanceof CascadesPlanner) {
                plan = rankCombinedWithPredicateViaWindowValue((rankValue, baseValue) -> OrPredicate.or(
                        new ValuePredicate(rankValue, new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, 2L)),
                        new ValuePredicate(FieldValue.ofFieldName(baseValue, "gender"),
                                new Comparisons.SimpleComparison(Comparisons.Type.EQUALS, "F"))));
                // Nothing can narrow the scan: a row satisfies the disjunction by its rank or by its gender, so every
                // row's rank has to be computed. One scan over the whole index reports them and the disjunction is a
                // residual, where the old planner unions two scans -- which it can do only because neither of its
                // branches has to report a rank.
                assertMatchesExactly(plan,
                        mapPlan(
                                predicatesFilterPlan(
                                        indexPlan()
                                                .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                                .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                                .and(scanComparisons(unbounded())))));
            } else {
                plan = planQuery(query);
                assertMatchesExactly(plan,
                        RecordQueryPlanMatchers.unionOnExpressionPlan(
                                indexPlan()
                                        .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$score"))
                                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_RANK))
                                        .and(scanComparisons(range("[[2],[2]]"))),
                                indexPlan()
                                        .where(RecordQueryPlanMatchers.indexName("BasicRankedRecord$gender"))
                                        .and(RecordQueryPlanMatchers.indexScanType(IndexScanType.BY_VALUE))
                                        .and(scanComparisons(range("[[F],[F]]")))));
            }

            final List<String> names = executeRankPlan(plan)
                    .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                    .asList().join();
            commit(context);

            assertEquals(ImmutableSet.of("helen", "laodice", "patroclus", "penelope"), ImmutableSet.copyOf(names));
        }
    }

    @Test
    void checkScoreForRank() throws Exception {
        IndexAggregateFunction function = new IndexAggregateFunction(FunctionNames.SCORE_FOR_RANK, field("score").groupBy(field("gender")), null);
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            assertEquals(100, recordStore.evaluateAggregateFunction(Collections.singletonList("BasicRankedRecord"),
                    function, Key.Evaluated.concatenate("M", 1L), IsolationLevel.SERIALIZABLE)
                    .join().getLong(0));
            commit(context);
        }
    }

    @Test
    public void checkRankForScore() throws Exception {
        IndexAggregateFunction function = new IndexAggregateFunction(FunctionNames.RANK_FOR_SCORE, field("score").groupBy(field("gender")), null);
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context);
            assertEquals(1L, recordStore.evaluateAggregateFunction(Collections.singletonList("BasicRankedRecord"),
                    function, Key.Evaluated.concatenate("M", 100), IsolationLevel.SERIALIZABLE)
                    .join().getLong(0));
            // Nobody has this score: this is the rank they would have with it.
            assertEquals(2L, recordStore.evaluateAggregateFunction(Collections.singletonList("BasicRankedRecord"),
                    function, Key.Evaluated.concatenate("M", 101), IsolationLevel.SERIALIZABLE)
                    .join().getLong(0));
            commit(context);
        }
    }

    @Test
    @Tag(Tags.Slow)
    public void testForRankUpdateTimingError() throws Exception {
        fdb = dbExtension.getDatabase();

        // The NPE happens every so often, so I'm doing it 20 times as that seems to be "enough".
        for (int i = 0; i < 20; i++) {
            int score = 100 * (i + 1) + 1000;
            TestRecordsRankProto.BasicRankedRecord record1 = TestRecordsRankProto.BasicRankedRecord.newBuilder()
                    .setName("patroclus").setScore(score).setGender("M").build();
            score += 50;
            TestRecordsRankProto.BasicRankedRecord record2 = TestRecordsRankProto.BasicRankedRecord.newBuilder()
                    .setName("patroclus").setScore(score).setGender("M").build();

            try (FDBRecordContext context = openContext()) {
                openRecordStore(context);
                recordStore.saveRecord(record1);
                FDBStoredRecord<Message> storedRecord2 = recordStore.saveRecord(record2);

                RecordFunction<Long> rankFunction = Query.rank("score").getFunction();
                Long rank = recordStore.evaluateRecordFunction(rankFunction, storedRecord2).get();
                assertNotNull(rank);

                RecordQuery query = RecordQuery.newBuilder()
                        .setRecordType("BasicRankedRecord")
                        .setFilter(Query.rank("score").equalsValue(rank))
                        .build();
                RecordQueryPlan plan = planQuery(query);
                assertEquals("ISCAN(BasicRankedRecord$score [[" + rank + "],[" + rank + "]] BY_RANK)", plan.toString());

                recordStore.executeQuery(plan)
                        .map(rec -> TestRecordsRankProto.BasicRankedRecord.newBuilder().mergeFrom(rec.getRecord()).getName())
                        .asList()
                        .thenAccept(list -> assertTrue(list.contains(record2.getName())))
                        .get();

                recordStore.deleteRecord(Tuple.from("patroclus"));
                commit(context);
            } catch (NullPointerException e) {
                e.printStackTrace();
                fail("Null pointer exception: " + e.getMessage());
            }
        }
    }

    /**
     * Where a column that is neither ranked nor part of the partition can live in a RANK index. There is no value half
     * to carry it in: it has to join either the ranked tuple or the grouping, and both change what the rank means.
     */
    @Test
    void anExtraColumnHasNowhereToLiveInARankIndex() throws Exception {
        fdb = dbExtension.getDatabase();

        // (a) as the value half of a keyWithValue, via the (root, value) constructor -- the root is no longer a
        // GroupingKeyExpression, which is what the rank index requires
        assertEquals("InvalidExpressionException: index type requires grouping",
                describe(md -> md.addIndex("BasicRankedRecord",
                        new Index("extra_as_value",
                                field("score").groupBy(field("gender")),
                                field("description"),
                                IndexTypes.RANK, IndexOptions.EMPTY_OPTIONS))));

        // (b) the same thing spelled out
        assertEquals("InvalidExpressionException: index type requires grouping",
                describe(md -> md.addIndex("BasicRankedRecord",
                        new Index("extra_as_key_with_value",
                                Key.Expressions.keyWithValue(
                                        Key.Expressions.concat(field("gender"), field("score"), field("description")), 2),
                                IndexTypes.RANK))));

        // (c) inside the ranked tuple: ranks run over (score, description), so hector's 75 sorts before achilles' 100
        assertEquals("[Field { 'gender' None}, Field { 'score' None}, Field { 'description' None}] group 2  ->  "
                        + "[key=(\"M\", 75, \"trojan\", \"hector\") value=(), "
                        + "key=(\"M\", 100, \"greek\", \"achilles\") value=()]",
                describe(md -> md.addIndex("BasicRankedRecord",
                        new Index("extra_in_ranked_tuple",
                                Key.Expressions.concat(field("gender"), field("score"), field("description")).group(2),
                                IndexTypes.RANK))));

        // (d) as another grouping column: one ranked set per (gender, description), so the entries sort by description
        assertEquals("[Field { 'gender' None}, Field { 'description' None}, Field { 'score' None}] group 1  ->  "
                        + "[key=(\"M\", \"greek\", 100, \"achilles\") value=(), "
                        + "key=(\"M\", \"trojan\", 75, \"hector\") value=()]",
                describe(md -> md.addIndex("BasicRankedRecord",
                        new Index("extra_as_grouping",
                                Key.Expressions.concat(field("gender"), field("description"), field("score")).group(1),
                                IndexTypes.RANK))));
    }

    /**
     * Opens a store with the given index, writes two records and reports either the failure or the index entries.
     */
    @Nonnull
    private String describe(@Nonnull final RecordMetaDataHook hook) {
        try (FDBRecordContext context = openContext()) {
            openRecordStore(context, hook);
            recordStore.deleteAllRecords();
            final var index = recordStore.getRecordMetaData().getAllIndexes().stream()
                    .filter(i -> i.getName().startsWith("extra_")).findFirst().orElseThrow();
            recordStore.rebuildIndex(index).join();
            recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                    .setName("achilles").setScore(100).setGender("M").setDescription("greek").build());
            recordStore.saveRecord(TestRecordsRankProto.BasicRankedRecord.newBuilder()
                    .setName("hector").setScore(75).setGender("M").setDescription("trojan").build());
            final var entries = new ArrayList<String>();
            try (RecordCursorIterator<IndexEntry> cursor =
                         recordStore.scanIndex(index, IndexScanType.BY_VALUE, TupleRange.ALL, null,
                                 ScanProperties.FORWARD_SCAN).asIterator()) {
                while (cursor.hasNext()) {
                    final var entry = cursor.next();
                    entries.add("key=" + entry.getKey() + " value=" + entry.getValue());
                }
            }
            return index.getRootExpression() + "  ->  " + entries;
        } catch (final Exception e) {
            return e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }
}
