/*
 * OfflineStoredQueriesProcessorTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2026 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.recordlayer.query;

import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordStoreState;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerColumn;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerIndex;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.recordlayer.metric.StoreTimerMetricCollector;
import com.apple.foundationdb.relational.recordlayer.query.cache.NoOpMetricCollector;
import com.apple.foundationdb.relational.recordlayer.query.cache.RelationalPlanCache;
import com.apple.foundationdb.relational.recordlayer.query.cache.StoredQueryPlan;
import com.codahale.metrics.MetricRegistry;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/**
 * Tests warm-up with record metadata and options passed by the caller. Needs no database.
 *
 * <p>The record metadata has indexes that the template's table lacks. They stand for indexes a template cannot
 * describe, such as indexes on several record types.
 *
 * <p>A query that finds a stored-query plan leaves the plan cache empty; one that does not plans afresh and fills it.
 */
class OfflineStoredQueriesProcessorTest {

    private static final int VERSION = 7;

    private static final String QUERY = "SELECT * FROM BOOKS WHERE YEAR > 1980";

    @Test
    void planStoredQueriesWithIndexOnlyInRecordMetaDataPlansWithThatIndex() {
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var cache = RelationalPlanCache.buildWithDefaults();

        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, booksMetaDataWithIndexes(),
                NoOpMetricCollector.INSTANCE, Options.NONE);

        assertThat(storedRecordQueryPlans(cache, template)).singleElement().asString().startsWith("ISCAN(YEAR_IDX");
        assertThat(cachedPlans(cache, template)).isZero();
    }

    /**
     * The function is compiled into a copy of the template, and its body must still see the index.
     */
    @Test
    void planStoredQueriesWithTemporaryFunctionPlansWithIndexOnlyInRecordMetaData() {
        final var template = booksTemplate(false, VERSION, "SELECT * FROM RECENT()",
                List.of("CREATE TEMPORARY FUNCTION RECENT() ON COMMIT DROP FUNCTION AS " + QUERY));
        final var cache = RelationalPlanCache.buildWithDefaults();

        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, booksMetaDataWithIndexes(),
                NoOpMetricCollector.INSTANCE, Options.NONE);

        assertThat(storedRecordQueryPlans(cache, template)).singleElement().asString().contains("ISCAN(YEAR_IDX");
    }

    /**
     * The options are part of the key.
     */
    @Test
    void planStoredQueriesWithOptionsIsFoundOnlyWithTheSameOptions() throws Exception {
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var metaData = booksMetaDataWithIndexes();
        final var options = Options.builder().withOption(Options.Name.DISABLE_PLANNER_REWRITING, true).build();
        final var cache = RelationalPlanCache.buildWithDefaults();

        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, metaData, NoOpMetricCollector.INSTANCE, options);

        final var sameOptions = new FDBStoreTimer();
        planWithCache(cache, template, metaData, allReadable(), options, QUERY, sameOptions);
        assertThat(storedQueryPlanCounts(sameOptions)).containsExactly(entry(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT, 1));
        assertThat(cachedPlans(cache, template)).isZero();

        final var otherOptions = new FDBStoreTimer();
        planWithCache(cache, template, metaData, allReadable(), Options.NONE, QUERY, otherOptions);
        assertThat(storedQueryPlanCounts(otherOptions))
                .containsExactly(entry(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_PLANNER_CONFIGURATION, 1));
        assertThat(cachedPlans(cache, template)).isOne();
    }

    @Test
    void lookupWithUnusedIndexDisabledFindsStoredQueryPlan() throws Exception {
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var metaData = booksMetaDataWithIndexes();
        final var cache = RelationalPlanCache.buildWithDefaults();
        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, metaData, NoOpMetricCollector.INSTANCE, Options.NONE);

        final var timer = new FDBStoreTimer();
        final var plan = planWithCache(cache, template, metaData, withDisabled("TITLE_IDX"), Options.NONE, QUERY, timer);

        assertThat(plan.getRecordQueryPlan().getUsedIndexes()).containsExactly("YEAR_IDX");
        assertThat(storedQueryPlanCounts(timer)).containsExactly(entry(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT, 1));
        assertThat(cachedPlans(cache, template)).isZero();
    }

    @Test
    void lookupWithUsedIndexDisabledPlansAfresh() throws Exception {
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var metaData = booksMetaDataWithIndexes();
        final var cache = RelationalPlanCache.buildWithDefaults();
        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, metaData, NoOpMetricCollector.INSTANCE, Options.NONE);

        final var timer = new FDBStoreTimer();
        final var plan = planWithCache(cache, template, metaData, withDisabled("YEAR_IDX"), Options.NONE, QUERY, timer);

        assertThat(plan.getRecordQueryPlan().getUsedIndexes()).doesNotContain("YEAR_IDX");
        assertThat(storedQueryPlanCounts(timer))
                .containsExactly(entry(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_INDEX_NOT_READABLE, 1));
        assertThat(cachedPlans(cache, template)).isOne();
    }

    @Test
    void lookupWithAnotherTemplateVersionCountsVersionMiss() throws Exception {
        final var metaData = booksMetaDataWithIndexes();
        final var cache = RelationalPlanCache.buildWithDefaults();
        OfflineStoredQueriesProcessor.planStoredQueries(cache, booksTemplate(false, VERSION, QUERY, List.of()), metaData,
                NoOpMetricCollector.INSTANCE, Options.NONE);

        final var timer = new FDBStoreTimer();
        planWithCache(cache, booksTemplate(false, VERSION + 1, QUERY, List.of()), metaData, allReadable(), Options.NONE,
                QUERY, timer);

        assertThat(storedQueryPlanCounts(timer)).containsExactly(entry(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_MISS_VERSION, 1));
    }

    /**
     * A query that is not a stored query is not a miss of the stored-query plans.
     */
    @Test
    void lookupOfAnotherQueryCountsNothing() throws Exception {
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var metaData = booksMetaDataWithIndexes();
        final var cache = RelationalPlanCache.buildWithDefaults();
        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, metaData, NoOpMetricCollector.INSTANCE, Options.NONE);

        final var timer = new FDBStoreTimer();
        planWithCache(cache, template, metaData, allReadable(), Options.NONE, "SELECT * FROM BOOKS WHERE TITLE = 'X'", timer);

        assertThat(storedQueryPlanCounts(timer)).isEmpty();
        assertThat(cachedPlans(cache, template)).isOne();
    }

    /**
     * Warming the same template version again adds nothing. Another version has another key, so its plan is added too.
     */
    @Test
    void planStoredQueriesTwiceAddsEachPlanOnce() {
        final var metaData = booksMetaDataWithIndexes();
        final var cache = RelationalPlanCache.buildWithDefaults();
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var timer = new FDBStoreTimer();
        final var metricCollector = StoreTimerMetricCollector.fromStoreTimer(timer);

        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, metaData, metricCollector, Options.NONE);
        OfflineStoredQueriesProcessor.planStoredQueries(cache, template, metaData, metricCollector, Options.NONE);
        OfflineStoredQueriesProcessor.planStoredQueries(cache, booksTemplate(false, VERSION + 1, QUERY, List.of()),
                metaData, metricCollector, Options.NONE);

        assertThat(storedRecordQueryPlans(cache, template)).hasSize(2);
        assertThat(timer.getCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_PLANS_WARMED)).isEqualTo(3);
        assertThat(timer.getCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED)).isEqualTo(2);
    }

    @Test
    void planStoredQueriesCountsOnTheMetricRegistry() {
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var registry = new MetricRegistry();

        OfflineStoredQueriesProcessor.planStoredQueries(RelationalPlanCache.buildWithDefaults(), template,
                booksMetaDataWithIndexes(), StoreTimerMetricCollector.fromMetricRegistry(registry), Options.NONE);

        assertThat(registry.counter(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_TEMPLATES_PROCESSED.title()).getCount()).isEqualTo(1);
        assertThat(registry.counter(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_QUERIES_PROCESSED.title()).getCount()).isEqualTo(1);
        assertThat(registry.counter(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_PLANS_WARMED.title()).getCount()).isEqualTo(1);
        assertThat(registry.timer(RelationalMetric.RelationalEvent.OFFLINE_STORED_QUERIES_WARM_UP.title()).getCount()).isEqualTo(1);
    }

    @Test
    void planStoredQueriesCountsOnTheStoreTimer() {
        final var template = booksTemplate(false, VERSION, QUERY, List.of());
        final var timer = new FDBStoreTimer();

        OfflineStoredQueriesProcessor.planStoredQueries(RelationalPlanCache.buildWithDefaults(), template,
                booksMetaDataWithIndexes(), StoreTimerMetricCollector.fromStoreTimer(timer), Options.NONE);

        assertThat(timer.getCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_TEMPLATES_PROCESSED)).isEqualTo(1);
        assertThat(timer.getCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_QUERIES_PROCESSED)).isEqualTo(1);
        assertThat(timer.getCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_PLANS_WARMED)).isEqualTo(1);
        assertThat(timer.getCount(RelationalMetric.RelationalEvent.OFFLINE_STORED_QUERIES_WARM_UP)).isEqualTo(1);
    }

    @Nonnull
    private static QueryPlan.PhysicalQueryPlan planWithCache(@Nonnull final RelationalPlanCache cache,
                                                             @Nonnull final RecordLayerSchemaTemplate template,
                                                             @Nonnull final RecordMetaData metaData,
                                                             @Nonnull final RecordStoreState storeState,
                                                             @Nonnull final Options options,
                                                             @Nonnull final String query,
                                                             @Nonnull final FDBStoreTimer timer) throws Exception {
        return (QueryPlan.PhysicalQueryPlan) PlanGenerator.create(Optional.of(cache), template, metaData, storeState,
                        StoreTimerMetricCollector.fromStoreTimer(timer), options, PreparedParams.empty())
                .getPlan(query);
    }

    /**
     * The stored-query plan lookup counters that are not zero.
     */
    @Nonnull
    private static Map<RelationalMetric.RelationalCount, Integer> storedQueryPlanCounts(@Nonnull final FDBStoreTimer timer) {
        final var counts = new EnumMap<RelationalMetric.RelationalCount, Integer>(RelationalMetric.RelationalCount.class);
        for (final var count : RelationalMetric.RelationalCount.values()) {
            if (count.name().startsWith("STORED_QUERY_PLANS_") && count != RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED
                    && timer.getCount(count) != 0) {
                counts.put(count, timer.getCount(count));
            }
        }
        return counts;
    }

    @Nonnull
    private static RecordStoreState allReadable() {
        return new RecordStoreState(null, null);
    }

    @Nonnull
    private static RecordStoreState withDisabled(@Nonnull final String indexName) {
        return new RecordStoreState(null, Map.of(indexName, IndexState.DISABLED));
    }

    @Nonnull
    private static List<String> storedRecordQueryPlans(@Nonnull final RelationalPlanCache cache,
                                                       @Nonnull final RecordLayerSchemaTemplate template) {
        return cache.getStoredQueryPlans().getPlans(template.getName()).stream()
                .map(StoredQueryPlan::getPlan)
                .map(plan -> plan.getRecordQueryPlan().toString())
                .toList();
    }

    private static long cachedPlans(@Nonnull final RelationalPlanCache cache,
                                    @Nonnull final RecordLayerSchemaTemplate template) {
        long total = 0;
        for (final var secondaryKey : cache.getStats().getAllSecondaryKeys(template.getName())) {
            total += cache.getStats().getAllTertiaryMappings(template.getName(), secondaryKey).size();
        }
        return total;
    }

    /**
     * The template's record metadata with two extra indexes.
     */
    @Nonnull
    private static RecordMetaData booksMetaDataWithIndexes() {
        return booksTemplate(true, VERSION, QUERY, List.of()).toRecordMetadata();
    }

    @Nonnull
    private static RecordLayerSchemaTemplate booksTemplate(final boolean withIndexes, final int version,
                                                           @Nonnull final String storedQuery,
                                                           @Nonnull final List<String> tempFunctions) {
        final var tableBuilder = RecordLayerTable.newBuilder(false)
                .setName("BOOKS")
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("ID")
                        .setDataType(DataType.Primitives.LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("YEAR")
                        .setDataType(DataType.Primitives.INTEGER.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("TITLE")
                        .setDataType(DataType.Primitives.STRING.type())
                        .build())
                .addPrimaryKeyPart(List.of("ID"));
        if (withIndexes) {
            tableBuilder.addIndex(valueIndex("YEAR_IDX", "YEAR"));
            tableBuilder.addIndex(valueIndex("TITLE_IDX", "TITLE"));
        }
        return RecordLayerSchemaTemplate.newBuilder()
                .setName("BOOKS_TEMPLATE")
                .setVersion(version)
                .addTable(tableBuilder.build())
                .addStoredQuery("BY_YEAR", storedQuery, tempFunctions, Map.of(), List.of())
                .build();
    }

    @Nonnull
    private static RecordLayerIndex valueIndex(@Nonnull final String name, @Nonnull final String column) {
        return RecordLayerIndex.newBuilder()
                .setName(name)
                .setTableName("BOOKS")
                .setIndexType(IndexTypes.VALUE)
                .setKeyExpression(Key.Expressions.field(column, KeyExpression.FanType.None))
                .build();
    }
}
