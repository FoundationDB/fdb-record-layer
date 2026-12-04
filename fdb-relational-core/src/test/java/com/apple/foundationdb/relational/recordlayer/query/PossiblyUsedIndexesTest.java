/*
 * PossiblyUsedIndexesTest.java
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
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalConnection;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.query.cache.NoOpMetricCollector;
import com.apple.foundationdb.relational.utils.Ddl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.net.URI;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link QueryPlan.PhysicalQueryPlan#getPossiblyUsedIndexes()}: every index on every table a query reads,
 * taken from the metadata and independent of the index states of the store the query is planned against.
 */
public class PossiblyUsedIndexesTest {

    private static final String TEMPLATE =
            "CREATE TABLE t1(id bigint, a1 bigint, a2 bigint, a3 bigint, PRIMARY KEY(id))" +
            " CREATE INDEX i1 AS SELECT a1 FROM t1 ORDER BY a1" +
            " CREATE INDEX f2 AS SELECT a2 FROM t1 WHERE a2 > 100 ORDER BY a2" +
            " CREATE INDEX i3 AS SELECT a3 FROM t1 ORDER BY a3" +
            " CREATE TABLE t2(id bigint, b1 bigint, PRIMARY KEY(id))" +
            " CREATE INDEX j1 AS SELECT b1 FROM t2 ORDER BY b1" +
            " CREATE TABLE t3(id bigint, c1 bigint, PRIMARY KEY(id))" +
            " CREATE INDEX k1 AS SELECT c1 FROM t3 ORDER BY c1" +
            " CREATE VIEW v2 AS SELECT id, b1 FROM t2 WHERE b1 > 0" +
            " CREATE FUNCTION t2_ids() AS SELECT id FROM t2";

    private static final RecordStoreState ALL_READABLE = new RecordStoreState(null, null);

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    private RecordLayerSchemaTemplate schemaTemplate;

    @BeforeEach
    void createTemplate() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/POSSIBLY_USED_INDEXES"))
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
    void includesIndexesWhateverTheirState() throws Exception {
        final var storeState = new RecordStoreState(null,
                Map.of("F2", IndexState.DISABLED, "I3", IndexState.WRITE_ONLY));
        final var plan = plan("SELECT * FROM t1 WHERE a2 > 250", storeState);
        assertThat(plan.getRecordQueryPlan().getUsedIndexes()).doesNotContain("F2", "I3");
        assertThat(plan.getPossiblyUsedIndexes()).containsExactlyInAnyOrder("I1", "F2", "I3");
    }

    /**
     * The filtered index serves the first query but not the second, so the two get different plans. The second does
     * not even scan the table: the planner picks a full scan of an index on a column the query never mentions, which
     * is why the set has to cover every index on the table and cannot be narrowed to indexes matching a predicate.
     */
    @Test
    void sameForEveryPlanOfTheQuery() throws Exception {
        final var indexPlan = plan("SELECT * FROM t1 WHERE a2 > 250", ALL_READABLE);
        final var otherPlan = plan("SELECT * FROM t1 WHERE a2 > 50", ALL_READABLE);
        assertThat(indexPlan.getRecordQueryPlan().getUsedIndexes()).containsExactly("F2");
        assertThat(otherPlan.getRecordQueryPlan().getUsedIndexes()).doesNotContain("F2");
        assertThat(otherPlan.getPossiblyUsedIndexes())
                .isEqualTo(indexPlan.getPossiblyUsedIndexes())
                .containsExactlyInAnyOrder("I1", "F2", "I3");
    }

    @Test
    void excludesTablesTheQueryDoesNotRead() throws Exception {
        assertThat(plan("SELECT * FROM t2 WHERE b1 = 7", ALL_READABLE).getPossiblyUsedIndexes())
                .containsExactly("J1");
    }

    @Test
    void joinCoversEveryTable() throws Exception {
        assertThat(plan("SELECT * FROM t1, t2 WHERE t1.id = t2.id", ALL_READABLE).getPossiblyUsedIndexes())
                .containsExactlyInAnyOrder("I1", "F2", "I3", "J1");
    }

    @Test
    void subqueryCoversItsTable() throws Exception {
        assertThat(plan("SELECT * FROM t1 WHERE EXISTS (SELECT id FROM t2 WHERE t2.b1 = t1.a1)", ALL_READABLE)
                .getPossiblyUsedIndexes())
                .containsExactlyInAnyOrder("I1", "F2", "I3", "J1");
    }

    @Test
    void viewExpandsToItsTable() throws Exception {
        assertThat(plan("SELECT * FROM v2", ALL_READABLE).getPossiblyUsedIndexes()).containsExactly("J1");
    }

    @Test
    void functionExpandsToItsTable() throws Exception {
        assertThat(plan("SELECT * FROM t2_ids()", ALL_READABLE).getPossiblyUsedIndexes()).containsExactly("J1");
    }

    @Test
    void keptWithANewExecutionContext() throws Exception {
        final var plan = plan("SELECT * FROM t1 WHERE a2 > 250", ALL_READABLE);
        final var rebound = plan("SELECT * FROM t1 WHERE a2 > 300", ALL_READABLE);
        assertThat(plan.withExecutionContext(rebound.getQueryExecutionContext()).getPossiblyUsedIndexes())
                .isEqualTo(plan.getPossiblyUsedIndexes());
    }

    @Nonnull
    private QueryPlan.PhysicalQueryPlan plan(@Nonnull final String query,
                                             @Nonnull final RecordStoreState storeState) throws Exception {
        final var plan = PlanGenerator.create(
                        Optional.empty(),
                        schemaTemplate,
                        schemaTemplate.toRecordMetadata(),
                        storeState,
                        NoOpMetricCollector.INSTANCE,
                        Options.NONE,
                        PreparedParams.empty())
                .getPlan(query);
        assertThat(plan).isInstanceOf(QueryPlan.PhysicalQueryPlan.class);
        return (QueryPlan.PhysicalQueryPlan)plan;
    }
}
