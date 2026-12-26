/*
 * IndexAvailabilityPlanCacheTest.java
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

package com.apple.foundationdb.relational.recordlayer.query;

import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.RecordStoreState;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metrics.MetricCollector;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalConnection;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.query.cache.RelationalPlanCache;
import com.apple.foundationdb.relational.util.Supplier;
import com.apple.foundationdb.relational.utils.Ddl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.net.URI;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests of {@link Options.Name#PLAN_CACHE_INDEX_AVAILABILITY}: the same query is planned through the
 * plan cache against record stores in which different indexes are being built, and the cache's hit and miss counts
 * show when a cached plan is reused and when the query is planned again.
 */
public class IndexAvailabilityPlanCacheTest {

    private static final String TEMPLATE =
            "CREATE TABLE t1(id bigint, a1 bigint, a2 bigint, a3 bigint, PRIMARY KEY(id))" +
            " CREATE INDEX i1 AS SELECT a1 FROM t1 ORDER BY a1" +
            " CREATE INDEX f2 AS SELECT a2 FROM t1 WHERE a2 > 100 ORDER BY a2" +
            " CREATE INDEX i3 AS SELECT a3 FROM t1 ORDER BY a3" +
            " CREATE TABLE t2(id bigint, b1 bigint, PRIMARY KEY(id))" +
            " CREATE INDEX j1 AS SELECT b1 FROM t2 ORDER BY b1";

    /** Served by the filtered index {@code F2} when it is readable. */
    private static final String QUERY = "SELECT * FROM t1 WHERE a2 > 250";

    private static final RecordStoreState ALL_READABLE = new RecordStoreState(null, null);

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    private RecordLayerSchemaTemplate schemaTemplate;

    @BeforeEach
    void createTemplate() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/INDEX_AVAILABILITY_PLAN_CACHE"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(TEMPLATE)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection().unwrap(EmbeddedRelationalConnection.class);
            connection.setAutoCommit(false);
            connection.createNewTransaction();
            schemaTemplate = connection.getSchemaTemplate().unwrap(RecordLayerSchemaTemplate.class);
            connection.rollback();
            connection.setAutoCommit(true);
        }
    }

    @Test
    void offByDefault() {
        assertThat(Options.defaultOptions().get(Options.Name.PLAN_CACHE_INDEX_AVAILABILITY)).isEqualTo(false);
        assertThat(RelationalPlanCache.buildWithDefaults().isKeyedByIndexAvailability()).isFalse();
        assertThat(RelationalPlanCache.newRelationalCacheBuilder().setIndexAvailability(true).build()
                .isKeyedByIndexAvailability()).isTrue();
    }

    @Test
    void anIndexBuildOnAnotherTableReusesThePlan() throws Exception {
        final var cache = newCache(true);
        assertPlanned(cache, ALL_READABLE);
        assertReused(cache, building("J1"));
    }

    @Test
    void anIndexBuildOnAnotherTablePlansAgainByReadableIndexes() throws Exception {
        final var cache = newCache(false);
        assertPlanned(cache, ALL_READABLE);
        assertPlanned(cache, building("J1"));
    }

    @Test
    void missingIndexThePlanDoesNotUseReusesThePlan() throws Exception {
        final var cache = newCache(true);
        final var plan = assertPlanned(cache, ALL_READABLE);
        assertThat(plan.getRecordQueryPlan().getUsedIndexes()).containsExactly("F2");
        assertThat(assertReused(cache, building("I3")).getRecordQueryPlan().getUsedIndexes()).containsExactly("F2");
    }

    @Test
    void missingIndexThePlanUsesPlansAgain() throws Exception {
        final var cache = newCache(true);
        assertPlanned(cache, ALL_READABLE);
        final var plan = assertPlanned(cache, building("F2"));
        assertThat(plan.getRecordQueryPlan().getUsedIndexes()).doesNotContain("F2");
    }

    @Test
    void anIndexThatBecomesReadablePlansAgain() throws Exception {
        final var cache = newCache(true);
        assertThat(assertPlanned(cache, building("F2")).getRecordQueryPlan().getUsedIndexes()).doesNotContain("F2");
        assertThat(assertPlanned(cache, ALL_READABLE).getRecordQueryPlan().getUsedIndexes()).containsExactly("F2");
        // Both availability states now have their own plan.
        assertReused(cache, building("F2"));
        assertReused(cache, ALL_READABLE);
    }

    @Test
    void theSameAvailabilityReusesThePlan() throws Exception {
        final var cache = newCache(true);
        assertPlanned(cache, building("I3"));
        assertReused(cache, building("I3"));
    }

    @Test
    void missingIndexPlansAgainByReadableIndexes() throws Exception {
        final var cache = newCache(false);
        assertPlanned(cache, ALL_READABLE);
        assertPlanned(cache, building("I3"));
    }

    @Nonnull
    private static RelationalPlanCache newCache(boolean indexAvailability) {
        return RelationalPlanCache.newRelationalCacheBuilder()
                .setIndexAvailability(indexAvailability)
                .setExecutor(Runnable::run)
                .setSecondaryExecutor(Runnable::run)
                .setTertiaryExecutor(Runnable::run)
                .build();
    }

    @Nonnull
    private static RecordStoreState building(@Nonnull final String indexName) {
        return new RecordStoreState(null, Map.of(indexName, IndexState.WRITE_ONLY));
    }

    @Nonnull
    private QueryPlan.PhysicalQueryPlan assertPlanned(@Nonnull final RelationalPlanCache cache,
                                                      @Nonnull final RecordStoreState storeState) throws Exception {
        final var metrics = new CountingMetricCollector();
        final var plan = plan(cache, storeState, metrics);
        assertThat(metrics.countOf(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT)).isZero();
        return plan;
    }

    @Nonnull
    private QueryPlan.PhysicalQueryPlan assertReused(@Nonnull final RelationalPlanCache cache,
                                                     @Nonnull final RecordStoreState storeState) throws Exception {
        final var metrics = new CountingMetricCollector();
        final var plan = plan(cache, storeState, metrics);
        assertThat(metrics.countOf(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT)).isEqualTo(1);
        assertThat(metrics.countOf(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS)).isZero();
        return plan;
    }

    @Nonnull
    private QueryPlan.PhysicalQueryPlan plan(@Nonnull final RelationalPlanCache cache,
                                             @Nonnull final RecordStoreState storeState,
                                             @Nonnull final MetricCollector metrics) throws Exception {
        final var plan = PlanGenerator.create(
                        Optional.of(cache),
                        schemaTemplate,
                        schemaTemplate.toRecordMetadata(),
                        storeState,
                        metrics,
                        Options.NONE,
                        PreparedParams.empty())
                .getPlan(QUERY);
        assertThat(plan).isInstanceOf(QueryPlan.PhysicalQueryPlan.class);
        return (QueryPlan.PhysicalQueryPlan)plan;
    }

    private static final class CountingMetricCollector implements MetricCollector {
        private final Map<RelationalMetric.RelationalCount, Integer> counts =
                new EnumMap<>(RelationalMetric.RelationalCount.class);

        @Override
        public void increment(@Nonnull final RelationalMetric.RelationalCount count, final int amount) {
            counts.merge(count, amount, Integer::sum);
        }

        @Override
        public <T> T clock(@Nonnull final RelationalMetric.RelationalEvent event,
                           @Nonnull final Supplier<T> supplier) throws RelationalException {
            return supplier.get();
        }

        int countOf(@Nonnull final RelationalMetric.RelationalCount count) {
            return counts.getOrDefault(count, 0);
        }
    }
}
