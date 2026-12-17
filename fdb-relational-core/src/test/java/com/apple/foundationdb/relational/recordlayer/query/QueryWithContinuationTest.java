/*
 * QueryWithContinuationTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2025 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.relational.api.Continuation;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.RelationalPreparedStatement;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.api.RelationalStatement;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.metrics.MetricCollector;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.continuation.ContinuationProto;
import com.apple.foundationdb.relational.recordlayer.AbstractDatabase;
import com.apple.foundationdb.relational.recordlayer.ContinuationImpl;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalConnection;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
import com.apple.foundationdb.relational.recordlayer.Utils;
import com.apple.foundationdb.relational.utils.Ddl;
import com.apple.foundationdb.relational.utils.RelationalAssertions;
import com.apple.foundationdb.relational.utils.ResultSetAssert;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.net.URI;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class QueryWithContinuationTest {

    private static final String schemaTemplate =
            "CREATE TYPE AS STRUCT Location (address string, latitude string, longitude string)" +
                    " CREATE TYPE AS STRUCT \"ReviewerEndorsements\" (\"endorsementId\" bigint, \"endorsementText\" string)" +
                    " CREATE TYPE AS STRUCT RestaurantComplexReview (reviewer bigint, rating bigint, endorsements \"ReviewerEndorsements\" array)" +
                    " CREATE TYPE AS STRUCT RestaurantTag (tag string, weight bigint)" +
                    " CREATE TYPE AS STRUCT ReviewerStats (start_date bigint, school_name string, hometown string)" +
                    " CREATE TABLE RestaurantComplexRecord (rest_no bigint, name string, location Location, reviews RestaurantComplexReview ARRAY, tags RestaurantTag array, customer string array, encoded_bytes bytes, PRIMARY KEY(rest_no))" +
                    " CREATE TABLE RestaurantReviewer (id bigint, name string, email string, stats ReviewerStats, PRIMARY KEY(id))" +
                    " CREATE INDEX record_name_idx ON RestaurantComplexRecord(name)" +
                    " CREATE INDEX reviewer_name_idx ON RestaurantReviewer(name)" +
                    " CREATE INDEX mv1 AS SELECT R.rating from RestaurantComplexRecord AS Rec, (select rating from Rec.reviews) R" +
                    " CREATE INDEX mv2 AS SELECT endo.\"endorsementText\" FROM RestaurantComplexRecord rec, (SELECT X.\"endorsementText\" FROM rec.reviews rev, (SELECT \"endorsementText\" from rev.endorsements) X) endo";

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    public QueryWithContinuationTest() {
        Utils.enableCascadesDebugger();
    }

    @Test
    void preparedStatement() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (RelationalPreparedStatement ps = ddl.setSchemaAndGetConnection().prepareStatement("SELECT * FROM RestaurantComplexRecord")) {
                ps.setMaxRows(2);
                continuation = assertResult(ps, 10L, 11L);
                assertContinuation(continuation, false, false);
            }
            try (RelationalPreparedStatement ps = ddl.setSchemaAndGetConnection().prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                ps.setMaxRows(2);
                ps.setBytes("continuation", continuation.serialize());
                continuation = assertResult(ps, 12L, 13L);
                assertContinuation(continuation, false, false);

                ps.setBytes("continuation", continuation.serialize());
                continuation = assertResult(ps, 14L);
                assertContinuation(continuation, false, true);
            }
        }
    }

    @Test
    void preparedStatementWithExecuteContinuation() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                try (var statement = connection.prepareStatement("SELECT * FROM RestaurantComplexRecord")) {
                    statement.setMaxRows(2);
                    continuation = assertResult(statement, 10L, 11L);
                    assertContinuation(continuation, false, false);
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setMaxRows(2);
                    statement.setBytes("continuation", continuation.serialize());
                    continuation = assertResult(statement, 12L, 13L);
                    assertContinuation(continuation, false, false);

                    statement.setBytes("continuation", continuation.serialize());
                    continuation = assertResult(statement, 14L);
                    assertContinuation(continuation, false, true);
                }
            }
        }
    }

    @Test
    void preparedStatementWithLimit() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (RelationalPreparedStatement ps = ddl.setSchemaAndGetConnection().prepareStatement("SELECT * FROM RestaurantComplexRecord")) {
                ps.setMaxRows(2);
                continuation = assertResult(ps, 10L, 11L);
                assertContinuation(continuation, false, false);
            }
            try (RelationalPreparedStatement ps = ddl.setSchemaAndGetConnection().prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                ps.setBytes("continuation", continuation.serialize());
                ps.setMaxRows(2);
                continuation = assertResult(ps, 12L, 13L);
                assertContinuation(continuation, false, false);

                ps.setBytes("continuation", continuation.serialize());
                continuation = assertResult(ps, 14L);
                assertContinuation(continuation, false, true);
            }
        }
    }

    @Test
    void preparedStatementWithParam() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                try (var statement = connection.prepareStatement("SELECT * FROM RestaurantComplexRecord WHERE REST_NO > ?p")) {
                    statement.setMaxRows(2);
                    statement.setInt("p", 9);
                    continuation = assertResult(statement, 10L, 11L);
                    assertContinuation(continuation, false, false);
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setBytes("continuation", continuation.serialize());
                    statement.setMaxRows(2);
                    continuation = assertResult(statement, 12L, 13L);
                    assertContinuation(continuation, false, false);

                    statement.setBytes("continuation", continuation.serialize());
                    continuation = assertResult(statement, 14L);
                    assertContinuation(continuation, false, true);
                }
            }
        }
    }

    @Test
    void preparedStatementWithLiteral() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                try (var statement = connection.prepareStatement("SELECT * FROM RestaurantComplexRecord WHERE REST_NO > 9")) {
                    statement.setMaxRows(2);
                    continuation = assertResult(statement, 10L, 11L);
                    assertContinuation(continuation, false, false);
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setMaxRows(2);
                    statement.setBytes("continuation", continuation.serialize());
                    continuation = assertResult(statement, 12L, 13L);
                    assertContinuation(continuation, false, false);

                    statement.setBytes("continuation", continuation.serialize());
                    continuation = assertResult(statement, 14L);
                    assertContinuation(continuation, false, true);
                }
            }
        }
    }

    @Test
    void preparedStatementWithDifferentLimit() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                try (var statement = connection.prepareStatement("SELECT * FROM RestaurantComplexRecord WHERE REST_NO > 9")) {
                    statement.setMaxRows(2);
                    continuation = assertResult(statement, 10L, 11L);
                    assertContinuation(continuation, false, false);
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setMaxRows(4);
                    statement.setBytes("continuation", continuation.serialize());
                    continuation = assertResult(statement, 12L, 13L, 14L);
                    assertContinuation(continuation, false, true);
                }
            }
        }
    }

    @Test
    void preparedStatementWithDifferentLimitParam() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                try (var statement = connection.prepareStatement("SELECT * FROM RestaurantComplexRecord WHERE REST_NO > 9")) {
                    statement.setMaxRows(2);
                    continuation = assertResult(statement, 10L, 11L);
                    assertContinuation(continuation, false, false);
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setBytes("continuation", continuation.serialize());
                    statement.setMaxRows(4);
                    continuation = assertResult(statement, 12L, 13L, 14L);
                    assertContinuation(continuation, false, true);
                }
            }
        }
    }

    @Test
    void standardStatement() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                try (RelationalStatement statement = connection.createStatement()) {
                    statement.setMaxRows(2);
                    try (final RelationalResultSet resultSet = statement.executeQuery("SELECT * FROM RestaurantComplexRecord")) {
                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumn("REST_NO", 10L)
                                .hasNextRow().hasColumn("REST_NO", 11L)
                                .hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, false);
                    }
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setMaxRows(2);
                    statement.setBytes("continuation", continuation.serialize());
                    try (final RelationalResultSet resultSet = statement.executeQuery()) {
                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumn("REST_NO", 12L)
                                .hasNextRow().hasColumn("REST_NO", 13L)
                                .hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, false);
                    }

                    statement.setBytes("continuation", continuation.serialize());
                    statement.setMaxRows(2);
                    try (final RelationalResultSet resultSet = statement.executeQuery()) {
                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumn("REST_NO", 14L)
                                .hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, true);
                    }
                }
            }
        }
    }

    @Test
    void executeContinuationInSupportedPlanHashModeAccepted() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            try (RelationalConnection connection = ddl.setSchemaAndGetConnection()) {
                final String query = "SELECT * FROM RestaurantComplexRecord";
                final ContinuationImpl currentContinuation = firstPageContinuation(connection, query);
                Assertions.assertThat(planSerializationMode(currentContinuation)).isEqualTo(PlanHashable.CURRENT_FOR_CONTINUATION.name());

                // A continuation produced by a release that produces VC1 is resumed (down-level), and the next one is
                // produced in the engine's current mode, as an engine rolled back from VC1 would do.
                final Continuation vc1Continuation = inPlanHashMode(currentContinuation, physicalPlan(connection, query),
                        PlanHashable.PlanHashMode.VC1);
                Continuation continuation = executeContinuationAndAssert(connection, vc1Continuation, 2, true, 12L, 13L);
                Assertions.assertThat(planSerializationMode(continuation)).isEqualTo(PlanHashable.CURRENT_FOR_CONTINUATION.name());

                continuation = executeContinuationAndAssert(connection, continuation, 2, false, 14L);
                assertContinuation(continuation, false, true);
            }
        }
    }

    @Test
    void executeContinuationInUnsupportedPlanHashModeRejected() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            try (RelationalConnection connection = ddl.setSchemaAndGetConnection()) {
                final String query = "SELECT * FROM RestaurantComplexRecord";
                // VL0 is a legacy plan hash kind, so no engine accepts continuations in it.
                final Continuation vl0Continuation = inPlanHashMode(firstPageContinuation(connection, query),
                        physicalPlan(connection, query), PlanHashable.PlanHashMode.VL0);
                final String continuationString = java.util.Base64.getEncoder().encodeToString(vl0Continuation.serialize());
                try (RelationalStatement statement = connection.createStatement()) {
                    RelationalAssertions.assertThrowsSqlException(() -> statement.executeQuery("EXECUTE CONTINUATION B64'" + continuationString + "'"))
                            .hasErrorCode(ErrorCode.INVALID_CONTINUATION);
                }
            }
        }
    }

    @Test
    @SuppressWarnings("deprecation") // the deprecated plan hash mode options must be ignored
    void planHashModeOptionsIgnored() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            try (RelationalConnection connection = ddl.setSchemaAndGetConnection()) {
                final String query = "SELECT * FROM RestaurantComplexRecord";
                final QueryPlan.PhysicalQueryPlan plan = physicalPlan(connection, query);
                final ContinuationImpl currentContinuation = firstPageContinuation(connection, query);

                // Neither a mode the engine does not accept, nor one it accepts but does not produce, is used.
                for (final PlanHashable.PlanHashMode planHashMode : List.of(PlanHashable.PlanHashMode.VL0, PlanHashable.PlanHashMode.VC1)) {
                    connection.setOption(Options.Name.CURRENT_PLAN_HASH_MODE, planHashMode.name());
                    Assertions.assertThat(planSerializationMode(firstPageContinuation(connection, query)))
                            .isEqualTo(PlanHashable.CURRENT_FOR_CONTINUATION.name());
                }

                // VC1 is accepted even though the option does not list it.
                connection.setOption(Options.Name.VALID_PLAN_HASH_MODES, PlanHashable.CURRENT_FOR_CONTINUATION.name());
                executeContinuationAndAssert(connection,
                        inPlanHashMode(currentContinuation, plan, PlanHashable.PlanHashMode.VC1), 2, true, 12L, 13L);
            }
        }
    }

    @Test
    void getSerializedPlanFromContinuationReadsOnlyValidPlanHashModes() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            try (RelationalConnection connection = ddl.setSchemaAndGetConnection()) {
                final String query = "SELECT * FROM RestaurantComplexRecord";
                final QueryPlan.PhysicalQueryPlan plan = physicalPlan(connection, query);
                final ContinuationImpl vc0Continuation = firstPageContinuation(connection, query);
                final ContinuationImpl vc1Continuation = inPlanHashMode(vc0Continuation, plan, PlanHashable.PlanHashMode.VC1);

                for (final var modeAndContinuation : Map.of(
                        PlanHashable.PlanHashMode.VC0, vc0Continuation,
                        PlanHashable.PlanHashMode.VC1, vc1Continuation).entrySet()) {
                    final Optional<RecordQueryPlan> serializedPlan = plan.getSerializedPlanFromContinuation(modeAndContinuation.getValue());
                    Assertions.assertThat(serializedPlan).isPresent();
                    Assertions.assertThat(serializedPlan.get().planHash(modeAndContinuation.getKey()))
                            .isEqualTo(modeAndContinuation.getValue().getPlanHash());
                }

                // A plan serialized in a mode the engine does not accept is not read.
                Assertions.assertThat(plan.getSerializedPlanFromContinuation(inPlanHashMode(vc0Continuation, plan, PlanHashable.PlanHashMode.VL0)))
                        .isEmpty();

                // Nor is a continuation without a compiled statement.
                final ContinuationProto noStatementProto = ContinuationProto.parseFrom(vc0Continuation.serialize()).toBuilder()
                        .clearCompiledStatement().build();
                Assertions.assertThat(plan.getSerializedPlanFromContinuation(ContinuationImpl.parseContinuation(noStatementProto.toByteArray())))
                        .isEmpty();
            }
        }
    }

    @Test
    void validPlanHashModesContainsCurrentPlanHashMode() {
        Assertions.assertThat(OptionsUtils.getCurrentPlanHashMode()).isEqualTo(PlanHashable.CURRENT_FOR_CONTINUATION);
        Assertions.assertThat(OptionsUtils.getValidPlanHashModes()).contains(OptionsUtils.getCurrentPlanHashMode());
    }

    @Nonnull
    private Continuation executeContinuationAndAssert(@Nonnull RelationalConnection connection,
                                                      @Nonnull Continuation continuation,
                                                      int maxRows,
                                                      boolean expectDownLevel,
                                                      long... expectedRestNos) throws Exception {
        try (RelationalStatement statement = connection.createStatement()) {
            final String continuationString = java.util.Base64.getEncoder().encodeToString(continuation.serialize());
            statement.setMaxRows(maxRows);
            try (RelationalResultSet resultSet = statement.executeQuery("EXECUTE CONTINUATION B64'" + continuationString + "'")) {
                var resultSetAssert = ResultSetAssert.assertThat(resultSet);
                for (long restNo : expectedRestNos) {
                    resultSetAssert = resultSetAssert.hasNextRow().hasColumn("REST_NO", restNo);
                }
                resultSetAssert.hasNoNextRow();
                final Continuation nextContinuation = resultSet.getContinuation();
                final var metricCollector = metricCollector(connection);
                Assertions.assertThat(metricCollector.getCountsForCounter(RelationalMetric.RelationalCount.CONTINUATION_ACCEPTED)).isEqualTo(1L);
                if (expectDownLevel) {
                    Assertions.assertThat(metricCollector.getCountsForCounter(RelationalMetric.RelationalCount.CONTINUATION_DOWN_LEVEL)).isEqualTo(1L);
                } else {
                    Assertions.assertThat(metricCollector.hasCounter(RelationalMetric.RelationalCount.CONTINUATION_DOWN_LEVEL)).isFalse();
                }
                return nextContinuation;
            }
        }
    }

    @Nonnull
    private static ContinuationImpl firstPageContinuation(@Nonnull RelationalConnection connection,
                                                          @Nonnull String query) throws Exception {
        try (RelationalStatement statement = connection.createStatement()) {
            statement.setMaxRows(2);
            try (RelationalResultSet resultSet = statement.executeQuery(query)) {
                ResultSetAssert.assertThat(resultSet).hasNextRow().hasNextRow().hasNoNextRow();
                return ContinuationImpl.parseContinuation(resultSet.getContinuation().serialize());
            }
        }
    }

    /**
     * Returns {@code continuation} as a release producing continuations in {@code planHashMode} would have produced
     * it, since this engine only produces them in its current mode. Only the serialization mode and the plan hash
     * change: the serialized form of the plans these tests use does not depend on the mode.
     */
    @Nonnull
    private static ContinuationImpl inPlanHashMode(@Nonnull ContinuationImpl continuation,
                                                   @Nonnull QueryPlan.PhysicalQueryPlan plan,
                                                   @Nonnull PlanHashable.PlanHashMode planHashMode) throws Exception {
        final ContinuationProto proto = ContinuationProto.parseFrom(continuation.serialize());
        final ContinuationProto relabelled = proto.toBuilder()
                .setPlanHash(plan.planHash(planHashMode))
                .setCompiledStatement(proto.getCompiledStatement().toBuilder()
                        .setPlanSerializationMode(planHashMode.name()))
                .build();
        return ContinuationImpl.parseContinuation(relabelled.toByteArray());
    }

    @Nonnull
    private static QueryPlan.PhysicalQueryPlan physicalPlan(@Nonnull RelationalConnection connection,
                                                            @Nonnull String query) throws Exception {
        final EmbeddedRelationalConnection embeddedConnection = (EmbeddedRelationalConnection) connection;
        embeddedConnection.setAutoCommit(false);
        embeddedConnection.createNewTransaction();
        try {
            final AbstractDatabase database = embeddedConnection.getRecordLayerDatabase();
            final FDBRecordStoreBase<?> store = database.loadSchema(connection.getSchema()).loadStore().unwrap(FDBRecordStoreBase.class);
            final PlanContext planContext = PlanContext.Builder.create()
                    .fromDatabase(database)
                    .fromRecordStore(store, connection.getOptions())
                    .withSchemaTemplate(embeddedConnection.getSchemaTemplate())
                    .withMetricsCollector(embeddedConnection.getMetricCollector())
                    .build();
            return (QueryPlan.PhysicalQueryPlan) PlanGenerator.create(Optional.empty(), planContext, store, Options.NONE).getPlan(query);
        } finally {
            embeddedConnection.rollback();
            embeddedConnection.setAutoCommit(true);
        }
    }

    @Nonnull
    private static MetricCollector metricCollector(@Nonnull RelationalConnection connection) {
        return Objects.requireNonNull(((EmbeddedRelationalConnection) connection).getMetricCollector());
    }

    @Nonnull
    private static String planSerializationMode(@Nonnull Continuation continuation) throws Exception {
        return ContinuationProto.parseFrom(continuation.serialize()).getCompiledStatement().getPlanSerializationMode();
    }

    @Test
    void standardStatementWithLiterals() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                try (RelationalStatement statement = connection.createStatement()) {
                    statement.setMaxRows(2);
                    try (final RelationalResultSet resultSet = statement.executeQuery("SELECT * FROM RestaurantComplexRecord WHERE REST_NO > 9")) {
                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumn("REST_NO", 10L)
                                .hasNextRow().hasColumn("REST_NO", 11L)
                                .hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, false);
                    }
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setMaxRows(2);
                    statement.setBytes("continuation", continuation.serialize());
                    try (final RelationalResultSet resultSet = statement.executeQuery()) {
                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumn("REST_NO", 12L)
                                .hasNextRow().hasColumn("REST_NO", 13L)
                                .hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, false);
                    }
                    statement.setMaxRows(2);
                    statement.setBytes("continuation", continuation.serialize());
                    try (final RelationalResultSet resultSet = statement.executeQuery()) {
                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumn("REST_NO", 14L)
                                .hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, true);
                    }
                }
            }
        }
    }

    @Test
    void standardStatementWithDatetimeValueFunctionUsesTheSameTimestamp() throws Exception {
        try (var ddl = Ddl.builder().database(URI.create("/TEST/QT")).relationalExtension(relationalExtension).schemaTemplate(schemaTemplate).build()) {
            executeInsert(ddl);
            Continuation continuation;
            try (final var connection = ddl.setSchemaAndGetConnection()) {
                final long firstCurrentTimestamp;
                try (RelationalStatement statement = connection.createStatement()) {
                    statement.setMaxRows(1);
                    try (final RelationalResultSet resultSet = statement.executeQuery("SELECT *, CURRENT_TIMESTAMP AS ts FROM RestaurantComplexRecord WHERE REST_NO > 9")) {

                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumn("REST_NO", 10L);
                        firstCurrentTimestamp = resultSet.getLong("ts");
                        ResultSetAssert.assertThat(resultSet).hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, false);
                    }
                }
                try (var statement = connection.prepareStatement("EXECUTE CONTINUATION ?continuation")) {
                    statement.setBytes("continuation", continuation.serialize());
                    try (final RelationalResultSet resultSet = statement.executeQuery()) {
                        ResultSetAssert.assertThat(resultSet)
                                .hasNextRow().hasColumns(Map.of("REST_NO", 11L, "ts", firstCurrentTimestamp))
                                .hasNextRow().hasColumns(Map.of("REST_NO", 12L, "ts", firstCurrentTimestamp))
                                .hasNextRow().hasColumns(Map.of("REST_NO", 13L, "ts", firstCurrentTimestamp))
                                .hasNextRow().hasColumns(Map.of("REST_NO", 14L, "ts", firstCurrentTimestamp))
                                .hasNoNextRow();
                        continuation = resultSet.getContinuation();
                        assertContinuation(continuation, false, true);
                    }
                }
            }
        }
    }

    private Continuation assertResult(RelationalPreparedStatement ps, Long... values) throws SQLException {
        Continuation continuation;
        try (final RelationalResultSet resultSet = ps.executeQuery()) {
            ResultSetAssert assertResult = ResultSetAssert.assertThat(resultSet);
            for (Long value : values) {
                assertResult.hasNextRow().hasColumn("REST_NO", value);
            }
            assertResult.hasNoNextRow();
            continuation = resultSet.getContinuation();
        }
        return continuation;
    }

    private void assertContinuation(Continuation continuation, boolean atBegin, boolean atEnd) throws Exception {
        ContinuationImpl impl = (ContinuationImpl) continuation;
        Assertions.assertThat(impl.atBeginning()).isEqualTo(atBegin);
        Assertions.assertThat(impl.atEnd()).isEqualTo(atEnd);
        Assertions.assertThat(impl.getVersion()).isEqualTo(1);
        ContinuationProto proto = ContinuationProto.parseFrom(continuation.serialize());
        Assertions.assertThat(proto.getBindingHash()).isNotNull();
        Assertions.assertThat(proto.getBindingHash()).isNotZero();
        Assertions.assertThat(proto.getPlanHash()).isNotNull();
        Assertions.assertThat(proto.getPlanHash()).isNotZero();
    }

    private void executeInsert(Ddl ddl) throws SQLException {
        try (RelationalStatement statement = ddl.setSchemaAndGetConnection().createStatement()) {
            final int updateCount = statement.executeUpdate("INSERT INTO RestaurantComplexRecord(rest_no) VALUES (10), (11), (12), (13), (14)");
            Assertions.assertThat(updateCount).isEqualTo(5);
        }
    }
}
