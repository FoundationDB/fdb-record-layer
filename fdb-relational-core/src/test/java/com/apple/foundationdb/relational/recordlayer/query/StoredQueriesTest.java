/*
 * StoredQueriesTest.java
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

import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalConnection;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.query.cache.QueryCacheKey;
import com.apple.foundationdb.relational.recordlayer.query.cache.RelationalPlanCache;
import com.apple.foundationdb.relational.utils.ConnectionUtils;
import com.apple.foundationdb.relational.utils.Ddl;
import com.apple.foundationdb.relational.utils.RelationalAssertions;
import com.apple.foundationdb.relational.utils.ResultSetAssert;
import com.codahale.metrics.MetricFilter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.net.URI;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Map;

public class StoredQueriesTest {

    private static final String SCHEMA_TEMPLATE =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_col1 AS select * from t1 where col1 = 10" +
                    " CREATE STORED QUERY by_id AS select * from t1 where id = 1";

    /** Stored query body has a typo (`select1` rather than `select`) — DDL fails to parse. */
    private static final String SCHEMA_TEMPLATE_BAD_SYNTAX =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE STORED QUERY by_col1 AS select1 * from t1 where col1 = 10";

    /** Stored query body is itself a DDL statement — rejected by the grammar. */
    private static final String SCHEMA_TEMPLATE_DDL_IN_QUERY =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE STORED QUERY ddl_t AS CREATE TABLE t2(id bigint, col1 bigint, PRIMARY KEY(id))";

    /** Stored query references a column that does not exist on the table. */
    private static final String SCHEMA_TEMPLATE_BAD_COLUMN =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_col1 AS select * from t1 where col3 = 10" + // col3 does not exit
                    " CREATE STORED QUERY by_id AS select * from t1 where id = 1";

    /** One stored query whose body calls a single temp function. */
    private static final String SCHEMA_TEMPLATE_TF_SINGLE =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_x" +
                    "   DECLARE" +
                    "       FUNCTION sq1(in x bigint) AS (SELECT * FROM t1 WHERE col1 < 40 + x)" +
                    " AS SELECT * FROM sq1(10)";

    /**
     * Chained temp functions.
     */
    private static final String SCHEMA_TEMPLATE_TF_CHAINED =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_chained" +
                    "   DECLARE" +
                    "       FUNCTION sq1(in x bigint) AS (SELECT * FROM t1 WHERE col1 < x);" +
                    "       FUNCTION sq2(in x bigint) AS (SELECT * FROM sq1(x + 1))" +
                    " AS SELECT * FROM sq2(50)";

    /** The first stored query's temp function references a column that does not exist. */
    private static final String SCHEMA_TEMPLATE_TF_BAD =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_bad" +
                    "   DECLARE" +
                    "       FUNCTION sq_bad() AS (SELECT * FROM t1 WHERE col_does_not_exist = 1)" +
                    " AS SELECT * FROM sq_bad()" +
                    " CREATE STORED QUERY by_good" +
                    "   DECLARE" +
                    "       FUNCTION sq_good() AS (SELECT * FROM t1 WHERE col1 = 10)" +
                    " AS SELECT * FROM sq_good()";

    /** Typo in the temp-function keyword  — DDL fails to parse. */
    private static final String SCHEMA_TEMPLATE_TF_BAD_SYNTAX =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE STORED QUERY by_x" +
                    "   DECLARE" +
                    "       FUNCTION1 sq1(in x bigint) AS (SELECT * FROM t1 WHERE col1 < x)" +
                    " AS SELECT * FROM sq1(10)";


    /**
     * Both halves of the parameter's domain: a plan with the null bound, and a value-free one.
     */
    private static final String SCHEMA_TEMPLATE_TWO_CASES =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_col1(p bigint)" +
                    "   PREPARE FOR (p IS NOT NULL), (p IS NULL)" +
                    " AS select * from t1 where col1 = p";

    /** A boolean pinned to each of its values, which is what gives a plan per value rather than one generic plan. */
    private static final String SCHEMA_TEMPLATE_BOOLEAN_CASES =
            "CREATE TABLE t1(id bigint, col1 bigint, col2 bigint, flag boolean, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_flag(b boolean)" +
                    "   PREPARE FOR (b = TRUE), (b = FALSE)" +
                    " AS select * from t1 where flag = b";

    private static final String PER_FUNCTION_CASES_QUERY =
            "SELECT A.id FROM t1_by_flag() AS A, t2_by_flag() AS B WHERE A.id = B.id";

    /** Each declared function gets its own parameter, so each case pins the two functions independently. */
    private static final String SCHEMA_TEMPLATE_PER_FUNCTION_CASES =
            "CREATE TABLE t1(id bigint, flag boolean, PRIMARY KEY(id))" +
                    " CREATE TABLE t2(id bigint, flag boolean, PRIMARY KEY(id))" +
                    " CREATE INDEX t1_flag_true AS SELECT id FROM t1 WHERE flag = true ORDER BY id" +
                    " CREATE INDEX t1_flag_false AS SELECT id FROM t1 WHERE flag = false ORDER BY id" +
                    " CREATE INDEX t2_flag_true AS SELECT id FROM t2 WHERE flag = true ORDER BY id" +
                    " CREATE INDEX t2_flag_false AS SELECT id FROM t2 WHERE flag = false ORDER BY id" +
                    " CREATE STORED QUERY by_flags(flag1 boolean, flag2 boolean)" +
                    "   PREPARE FOR (flag1 = TRUE, flag2 = TRUE), (flag1 = TRUE, flag2 = FALSE)," +
                    "               (flag1 = FALSE, flag2 = TRUE), (flag1 = FALSE, flag2 = FALSE)" +
                    "   DECLARE" +
                    "       FUNCTION t1_by_flag() AS (SELECT * FROM t1 WHERE flag = flag1);" +
                    "       FUNCTION t2_by_flag() AS (SELECT * FROM t2 WHERE flag = flag2)" +
                    " AS " + PER_FUNCTION_CASES_QUERY;

    /**
     * The first query's parameter type cannot be resolved at warm-up; the second must still be warmed. A template type
     * in a parameter list is written {@code TYPE s1} — unlike a column definition, the keyword is required.
     */
    private static final String SCHEMA_TEMPLATE_UNRESOLVABLE_TYPE =
            "CREATE TYPE AS STRUCT s1(f1 bigint)" +
                    " CREATE TABLE t1(id bigint, col1 bigint, st s1, PRIMARY KEY(id))" +
                    " CREATE INDEX i1 AS SELECT col1 FROM t1" +
                    " CREATE STORED QUERY by_struct(p TYPE s1)" +
                    "   PREPARE FOR (p IS NOT NULL)" +
                    " AS select * from t1 where st = p" +
                    " CREATE STORED QUERY by_col1 AS select * from t1 where col1 = 10";

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    @BeforeEach
    void clearMetrics() {
        relationalExtension.getMetricRegistry().removeMatching(MetricFilter.ALL);
    }

    private long eventCounterCount(RelationalMetric.RelationalCount count) {
        return relationalExtension.getMetricRegistry().counter(count.title()).getCount();
    }

    private long countCachedPlans(RelationalConnection connection, String templateName) throws SQLException {
        final var embeddedConnection = connection.unwrap(EmbeddedRelationalConnection.class);
        final RelationalPlanCache cache = embeddedConnection.getRecordLayerDatabase().getPlanCache();
        if (cache == null) {
            return 0;
        }
        long total = 0;
        for (QueryCacheKey secondaryKey : cache.getStats().getAllSecondaryKeys(templateName)) {
            total += cache.getStats().getAllTertiaryMappings(templateName, secondaryKey).size();
        }
        return total;
    }

    private long countStoredPlans(RelationalConnection connection, String templateName) throws SQLException {
        final var embeddedConnection = connection.unwrap(EmbeddedRelationalConnection.class);
        final RelationalPlanCache cache = embeddedConnection.getRecordLayerDatabase().getPlanCache();
        if (cache == null) {
            return 0;
        }
        return cache.getStoredQueryPlans().getPlans(templateName).size();
    }

    @Test
    void storedQueriesInTemplate() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/STOREDQUERIES_DB"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final var embeddedConnection = connection.unwrap(EmbeddedRelationalConnection.class);
            embeddedConnection.setAutoCommit(false);
            embeddedConnection.createNewTransaction();
            final var schemaTemplate = embeddedConnection.getSchemaTemplate().unwrap(RecordLayerSchemaTemplate.class);
            embeddedConnection.rollback();
            embeddedConnection.setAutoCommit(true);
            final var storedQueries = schemaTemplate.getStoredQueries();
            Assertions.assertEquals(2, storedQueries.size());
            Assertions.assertEquals("select * from t1 where col1 = 10",
                    schemaTemplate.findStoredQueryByName("BY_COL1").orElseThrow().getQuery());
            Assertions.assertEquals("select * from t1 where id = 1",
                    schemaTemplate.findStoredQueryByName("BY_ID").orElseThrow().getQuery());
            Assertions.assertEquals(0, countCachedPlans(connection, ddl.getSchemaTemplateName())); // we do not generate plans at ddl execution for now
        }
    }

    @Test
    void startupPlanGeneration() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/RESTART_DB"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE)
                .build()) {
            final String templateName = ddl.getSchemaTemplateName();

            // create a new engine
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());

            // Connect via the fresh driver and verify the fresh engine has the stored plans
            Assertions.assertEquals(Long.valueOf(2), new ConnectionUtils(engineDriver).getFromCatalog(
                    conn -> countStoredPlans(conn, templateName)));
        }
    }

    @Test
    void storedQueriesUsage() throws Exception {
        final String dbUri = "/TEST/STOREDQUERIES_DB2";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            Assertions.assertEquals(0, countCachedPlans(connection, templateName));

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10, 1)");
                stmt.execute("INSERT INTO T1 VALUES (2, 20, 2)");
                stmt.execute("INSERT INTO T1 VALUES (3, 30, 3)");
            }
            Assertions.assertEquals(0, countCachedPlans(connection, templateName)); // we do not generate plans at ddl execution for now

            // create a new engine
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // OfflineStoredQueriesProcessor ran during fresh-engine construction and
            // warmed both stored queries into the stored-query plans, not the plan cache.
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_WRITE_ONLY_STORE));
            Assertions.assertEquals(2, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
            Assertions.assertEquals(Long.valueOf(2), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));

            // select statement should find its stored-query plan; the plan cache is not used
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var stmt = c.createStatement(); RelationalResultSet rs = stmt.executeQuery("select * from t1 where col1 = 10")) {
                    Assertions.assertTrue(rs.next());
                    Assertions.assertEquals(1, rs.getLong("ID"));
                    Assertions.assertFalse(rs.next());
                }
            });
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));

            // the other stored query too
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var stmt = c.createStatement(); RelationalResultSet rs = stmt.executeQuery("select * from t1 where id = 1")) {
                    Assertions.assertTrue(rs.next());
                    Assertions.assertEquals(1, rs.getLong("ID"));
                    Assertions.assertFalse(rs.next());
                }
            });
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
            Assertions.assertEquals(2, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));

            // non-stored query, new record in the plan cache
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var stmt = c.createStatement(); RelationalResultSet rs = stmt.executeQuery("select * from t1 where col2 = 1")) {
                    Assertions.assertTrue(rs.next());
                    Assertions.assertEquals(1, rs.getLong("ID"));
                    Assertions.assertFalse(rs.next());
                }
            });
            Assertions.assertEquals(Long.valueOf(1), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));
            Assertions.assertEquals(Long.valueOf(2), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
            Assertions.assertEquals(2, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
        }
    }

    @Test
    void storedQueriesUsageParams() throws Exception {
        final String dbUri = "/TEST/STOREDQUERIES_DB3";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            Assertions.assertEquals(0, countCachedPlans(connection, templateName));

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10, 1)");
                stmt.execute("INSERT INTO T1 VALUES (2, 20, 2)");
                stmt.execute("INSERT INTO T1 VALUES (3, 30, 3)");
            }
            Assertions.assertEquals(0, countCachedPlans(connection, templateName)); // we do not generate plans at ddl execution for now

            // create a new engine
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // Connect via the fresh driver and verify the fresh engine has the stored plans
            Assertions.assertEquals(Long.valueOf(2), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));

            // select with different literal than stored — canonical SQL matches, stored-query plan, plan cache empty
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var stmt = c.createStatement(); RelationalResultSet rs = stmt.executeQuery("select * from t1 where col1 = 20")) {
                    Assertions.assertTrue(rs.next());
                    Assertions.assertEquals(2, rs.getLong("ID"));
                    Assertions.assertFalse(rs.next());
                }
            });
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));

            // select with different literal than stored — canonical SQL matches, stored-query plan, plan cache empty
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var stmt = c.createStatement(); RelationalResultSet rs = stmt.executeQuery("select * from t1 where id = 2")) {
                    Assertions.assertTrue(rs.next());
                    Assertions.assertEquals(2, rs.getLong("ID"));
                    Assertions.assertFalse(rs.next());
                }
            });
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));
        }
    }

    @Test
    void storedQueriesUsageJdbcPrepare() throws Exception {
        final String dbUri = "/TEST/STOREDQUERIES_DB4";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            Assertions.assertEquals(0, countCachedPlans(connection, templateName));

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10, 1)");
                stmt.execute("INSERT INTO T1 VALUES (2, 20, 2)");
                stmt.execute("INSERT INTO T1 VALUES (3, 30, 3)");
            }
            Assertions.assertEquals(0, countCachedPlans(connection, templateName)); // we do not generate plans at ddl execution for now

            // create a new engine
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // Connect via the fresh driver and verify the fresh engine has the stored plans
            Assertions.assertEquals(Long.valueOf(2), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));

            // JDBC PreparedStatement on col1 with bound parameter — canonical SQL matches stored BY_COL1, stored-query plan
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var ps = c.prepareStatement("select * from t1 where col1 = ?")) {
                    ps.setInt(1, 20);
                    try (RelationalResultSet rs = ps.executeQuery()) {
                        Assertions.assertTrue(rs.next());
                        Assertions.assertEquals(2, rs.getLong("ID"));
                        Assertions.assertFalse(rs.next());
                    }
                }
            });
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));

            // JDBC PreparedStatement on id with bound parameter — canonical SQL matches stored BY_ID, stored-query plan
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var ps = c.prepareStatement("select * from t1 where id = ?")) {
                    ps.setInt(1, 2);
                    try (RelationalResultSet rs = ps.executeQuery()) {
                        Assertions.assertTrue(rs.next());
                        Assertions.assertEquals(2, rs.getLong("ID"));
                        Assertions.assertFalse(rs.next());
                    }
                }
            });
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));
        }
    }

    @Test
    void badStoredQuery() {
        RelationalAssertions.assertThrowsSqlException(() ->
                Ddl.builder()
                        .database(URI.create("/TEST/BADSTOREDQUERY_DB"))
                        .relationalExtension(relationalExtension)
                        .schemaTemplate(SCHEMA_TEMPLATE_BAD_SYNTAX)
                        .build())
                .hasErrorCode(ErrorCode.SYNTAX_ERROR);
    }

    @Test
    void storedQueryDdl() {
        RelationalAssertions.assertThrowsSqlException(() ->
                Ddl.builder()
                        .database(URI.create("/TEST/DDLSTOREDQUERY_DB"))
                        .relationalExtension(relationalExtension)
                        .schemaTemplate(SCHEMA_TEMPLATE_DDL_IN_QUERY)
                        .build())
                .hasErrorCode(ErrorCode.SYNTAX_ERROR);
    }

    @Test
    void storedQueryBadColumn() throws Exception {
        final String dbUri = "/TEST/STOREDQUERIES_DB5";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_BAD_COLUMN)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();

            Assertions.assertEquals(0, countCachedPlans(connection, templateName));

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10, 1)");
                stmt.execute("INSERT INTO T1 VALUES (2, 20, 2)");
                stmt.execute("INSERT INTO T1 VALUES (3, 30, 3)");
            }
            Assertions.assertEquals(0, countCachedPlans(connection, templateName)); // we do not generate plans at ddl execution for now

            // create a new engine
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // OfflineStoredQueriesProcessor ran during fresh-engine construction and attempted both
            // stored queries: the one naming a column that does not exist failed to plan, the other
            // was stored. Asserted on the warm-up's own counters, which say this directly.
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_QUERIES_PROCESSED));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_QUERIES_FAILED));
            // Warm-up does not use the plan cache, so none of its counters move.
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_WRITE_ONLY_STORE));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));

            // but only one query has valid column and was planned
            Assertions.assertEquals(Long.valueOf(1), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));
        }
    }

    @Test
    void tempFuncIsStored() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/SQ_TF_PERSIST"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_TF_SINGLE)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final var embeddedConnection = connection.unwrap(EmbeddedRelationalConnection.class);
            embeddedConnection.setAutoCommit(false);
            embeddedConnection.createNewTransaction();
            final var schemaTemplate = embeddedConnection.getSchemaTemplate().unwrap(RecordLayerSchemaTemplate.class);
            embeddedConnection.rollback();
            embeddedConnection.setAutoCommit(true);

            final var storedQueries = schemaTemplate.getStoredQueries();
            Assertions.assertEquals(1, storedQueries.size());

            final var sq = schemaTemplate.findStoredQueryByName("BY_X").orElseThrow();
            Assertions.assertEquals("SELECT * FROM sq1(10)", sq.getQuery());
            Assertions.assertEquals(1, sq.getTempFunctions().size());
            final var tempFuncSource = sq.getTempFunctions().get(0);
            Assertions.assertTrue(tempFuncSource.startsWith("CREATE TEMPORARY FUNCTION sq1"),
                    "Expected CREATE TEMPORARY FUNCTION text, got: " + tempFuncSource);
        }
    }

    @Test
    void startupPlanGenerationWithTempFunc() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/SQ_TF_SINGLE"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_TF_SINGLE)
                .build()) {
            final String templateName = ddl.getSchemaTemplateName();

            // fresh engine triggers OfflineStoredQueriesProcessor
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // The stored query SELECT (which calls the temp function) is planned and stored.
            Assertions.assertEquals(Long.valueOf(1), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));
            // Warm-up does not use the plan cache, so none of its counters move.
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_WRITE_ONLY_STORE));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
        }
    }

    @Test
    void storedQueriesUsageWithTempFunc() throws Exception {
        final String dbUri = "/TEST/SQ_TF_USAGE";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_TF_SINGLE)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10, 1)");
                stmt.execute("INSERT INTO T1 VALUES (2, 20, 2)");
                stmt.execute("INSERT INTO T1 VALUES (3, 30, 3)");
            }

            // fresh engine triggers OfflineStoredQueriesProcessor
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // pre-warmed: 1 stored query (SELECT * FROM sq1(10)) in the stored-query plans.
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_WRITE_ONLY_STORE));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
            Assertions.assertEquals(Long.valueOf(1), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));

            // The runtime user installs the same temp function in their session, then runs the
            // canonical SELECT. It should find the pre-warmed plan.
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                c.setAutoCommit(false);
                try (var stmt = c.createStatement()) {
                    stmt.execute("CREATE TEMPORARY FUNCTION sq1(in x bigint) ON COMMIT DROP FUNCTION " +
                            "AS SELECT * FROM t1 WHERE col1 < 40 + x");
                    try (RelationalResultSet rs = stmt.executeQuery("SELECT * FROM sq1(10)")) {
                        // sq1(10) → SELECT * FROM t1 WHERE col1 < 50 → all three rows.
                        Assertions.assertTrue(rs.next());
                        Assertions.assertEquals(1, rs.getLong("ID"));
                        Assertions.assertTrue(rs.next());
                        Assertions.assertEquals(2, rs.getLong("ID"));
                        Assertions.assertTrue(rs.next());
                        Assertions.assertEquals(3, rs.getLong("ID"));
                        Assertions.assertFalse(rs.next());
                    }
                }
                c.rollback();
            });

            // SELECT found the pre-warmed plan: the plan cache stays empty.
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));
        }
    }

    @Test
    void startupPlanGenerationChained() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/SQ_TF_CHAINED"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_TF_CHAINED)
                .build()) {
            final String templateName = ddl.getSchemaTemplateName();

            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // sq2 references sq1; both must install correctly for the SELECT to plan.
            Assertions.assertEquals(Long.valueOf(1), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_WRITE_ONLY_STORE));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
        }
    }

    @Test
    void badTempFunc() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/SQ_TF_BAD"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_TF_BAD)
                .build()) {
            final String templateName = ddl.getSchemaTemplateName();

            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            // The stored query whose temp function fails to compile is skipped; the good one still plans.
            Assertions.assertEquals(Long.valueOf(1), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));
        }
    }

    @Test
    void tempFuncBadSyntax() {
        RelationalAssertions.assertThrowsSqlException(() ->
                        Ddl.builder()
                                .database(URI.create("/TEST/SQ_TF_BAD_SYNTAX_DB"))
                                .relationalExtension(relationalExtension)
                                .schemaTemplate(SCHEMA_TEMPLATE_TF_BAD_SYNTAX)
                                .build())
                .hasErrorCode(ErrorCode.SYNTAX_ERROR);
    }

    @Test
    void storedQueryWithCurrentTimestampFunction() throws Exception {
        final var schemaTemplate =
                "CREATE TABLE t1(id bigint, col1 bigint, PRIMARY KEY(id))" +
                        " CREATE STORED QUERY with_current_timestamp AS select current_timestamp() AS ts, id from t1";
        final String dbUri = "/TEST/STORED_QUERY_WITH_TIMESTAMP";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(schemaTemplate)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10), (2, 20)");
            }

            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);

            Assertions.assertEquals(Long.valueOf(1),
                    connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));

            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var stmt = c.createStatement()) {
                    final RelationalResultSet rs = stmt.executeQuery("select current_timestamp() AS ts, id from t1");
                    ResultSetAssert.assertThat(rs)
                            .hasNextRow()
                            .hasColumn("ID", 1L);

                    final var firstTimestamp = rs.getLong("TS");
                    ResultSetAssert.assertThat(rs)
                            .hasNextRow()
                            .hasColumns(Map.of("ID",  2L, "TS", firstTimestamp))
                            .hasNoNextRow();
                }
            });

            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
        }
    }

    /**
     * One stored query, two prepared cases, two plans.
     */
    @Test
    void eachPreparedCaseWarmsItsOwnPlan() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/SQ_CASES_DB"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_TWO_CASES)
                .build()) {
            final String templateName = ddl.getSchemaTemplateName();
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());

            Assertions.assertEquals(Long.valueOf(2), new ConnectionUtils(engineDriver).getFromCatalog(
                    conn -> countStoredPlans(conn, templateName)));
            // Counts plans, not queries: one stored query, two cases, two plans.
            Assertions.assertEquals(2, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_PLANS_WARMED));
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_PLANS_FAILED));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_QUERIES_PROCESSED));
        }
    }

    /**
     * Both warmed plans are reachable from a client. An empty plan cache is the proof of a hit: a miss would
     * plan afresh and insert. The failure mode here is a silent miss, correct rows either way.
     */
    @Test
    void clientBindingHitsThePlanWarmedForItsCase() throws Exception {
        final String dbUri = "/TEST/SQ_CASES_HIT_DB";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_TWO_CASES)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10, 1)");
                stmt.execute("INSERT INTO T1 VALUES (2, 20, 2)");
            }

            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);
            Assertions.assertEquals(Long.valueOf(2), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));

            // A non-null binding must match the plan warmed value-free with a non-nullable type.
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var ps = c.prepareStatement("select * from t1 where col1 = ?P")) {
                    ps.setLong("P", 20L);
                    try (RelationalResultSet rs = ps.executeQuery()) {
                        Assertions.assertTrue(rs.next());
                        Assertions.assertEquals(2, rs.getLong("ID"));
                        Assertions.assertFalse(rs.next());
                    }
                }
            });
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));

            // A null binding must match the plan built with the null already bound: no row satisfies `col1 = NULL`.
            connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                try (var ps = c.prepareStatement("select * from t1 where col1 = ?P")) {
                    ps.setNull("P", Types.BIGINT);
                    try (RelationalResultSet rs = ps.executeQuery()) {
                        Assertions.assertFalse(rs.next());
                    }
                }
            });
            Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));
        }
    }

    /**
     * A boolean pinned to each of its values gets a plan per value, and each binding finds its own.
     */
    @Test
    void eachBooleanCaseWarmsAndIsHit() throws Exception {
        final String dbUri = "/TEST/SQ_BOOL_CASES_DB";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_BOOLEAN_CASES)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, 10, 1, true)");
                stmt.execute("INSERT INTO T1 VALUES (2, 20, 2, false)");
            }

            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);
            Assertions.assertEquals(Long.valueOf(2), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));

            for (final boolean bound : new boolean[]{true, false}) {
                final long expectedId = bound ? 1L : 2L;
                connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
                    try (var ps = c.prepareStatement("select * from t1 where flag = ?B")) {
                        ps.setBoolean("B", bound);
                        try (RelationalResultSet rs = ps.executeQuery()) {
                            Assertions.assertTrue(rs.next());
                            Assertions.assertEquals(expectedId, rs.getLong("ID"));
                            Assertions.assertFalse(rs.next());
                        }
                    }
                });
                Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));
            }
        }
    }

    /**
     * The client binds one name, {@code ?flag}, to a different value in each temp function. The stored query declares a
     * parameter per function, which is only reachable because the cache key ignores parameter names.
     */
    @Test
    void perFunctionParametersHitWhenClientReusesOneName() throws Exception {
        final String dbUri = "/TEST/SQ_PER_FUNCTION_CASES_DB";
        try (var ddl = Ddl.builder()
                .database(URI.create(dbUri))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_PER_FUNCTION_CASES)
                .build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            final String templateName = ddl.getSchemaTemplateName();
            final String schemaName = connection.getSchema();

            // The id whose flags are (t1, t2): 1 = (true, true), 2 = (false, true), 3 = (true, false), 4 = (false, false).
            try (var stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO T1 VALUES (1, true), (2, false), (3, true), (4, false)");
                stmt.execute("INSERT INTO T2 VALUES (1, true), (2, true), (3, false), (4, false)");
            }

            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());
            final var connectionUtils = new ConnectionUtils(engineDriver);
            Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_WRITE_ONLY_STORE));
            Assertions.assertEquals(4, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_ADDED));
            Assertions.assertEquals(Long.valueOf(4), connectionUtils.getFromCatalog(c -> countStoredPlans(c, templateName)));

            final boolean[][] cases = {{true, true}, {false, true}, {true, false}, {false, false}};
            for (int i = 0; i < cases.length; i++) {
                final long expectedId = i + 1;
                runPerFunctionQuery(connectionUtils, dbUri, schemaName, cases[i][0], cases[i][1], expectedId);
                Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT));
                Assertions.assertEquals(i + 1, eventCounterCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT));
                Assertions.assertEquals(0, eventCounterCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_MISS));
                Assertions.assertEquals(Long.valueOf(0), connectionUtils.getFromCatalog(c -> countCachedPlans(c, templateName)));
            }
        }
    }

    private static void runPerFunctionQuery(@Nonnull final ConnectionUtils connectionUtils,
                                            @Nonnull final String dbUri,
                                            @Nonnull final String schemaName,
                                            final boolean t1Flag,
                                            final boolean t2Flag,
                                            final long expectedId) throws Exception {
        connectionUtils.runAgainstConnection(dbUri, schemaName, c -> {
            c.setAutoCommit(false);
            createFlagFunction(c, "CREATE TEMPORARY FUNCTION t1_by_flag() ON COMMIT DROP FUNCTION AS " +
                    "SELECT * FROM t1 WHERE flag = ?flag", t1Flag);
            createFlagFunction(c, "CREATE TEMPORARY FUNCTION t2_by_flag() ON COMMIT DROP FUNCTION AS " +
                    "SELECT * FROM t2 WHERE flag = ?flag", t2Flag);
            try (var stmt = c.createStatement();
                    RelationalResultSet rs = stmt.executeQuery(PER_FUNCTION_CASES_QUERY)) {
                Assertions.assertTrue(rs.next());
                Assertions.assertEquals(expectedId, rs.getLong("ID"));
                Assertions.assertFalse(rs.next());
            }
            c.rollback();
        });
    }

    private static void createFlagFunction(@Nonnull final RelationalConnection connection, @Nonnull final String ddl,
                                           final boolean flag) throws SQLException {
        try (var ps = connection.prepareStatement(ddl)) {
            ps.setBoolean("flag", flag);
            ps.execute();
        }
    }

    /**
     * The built template keeps no named types, so that stored query is skipped and the next one still warms.
     */
    @Test
    void parameterTypeWarmUpCannotResolveSkipsOnlyThatQuery() throws Exception {
        try (var ddl = Ddl.builder()
                .database(URI.create("/TEST/SQ_UNRESOLVABLE_DB"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE_UNRESOLVABLE_TYPE)
                .build()) {
            final String templateName = ddl.getSchemaTemplateName();
            final var engineDriver = relationalExtension.getDriver(
                    com.apple.foundationdb.record.provider.foundationdb.FormatVersion.getDefaultFormatVersion());

            Assertions.assertEquals(Long.valueOf(1), new ConnectionUtils(engineDriver).getFromCatalog(
                    conn -> countStoredPlans(conn, templateName)));
            // Plan counters are per case, query counters per query — and here the two cases belong to different queries.
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_PLANS_FAILED));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_PLANS_WARMED));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_QUERIES_FAILED));
            Assertions.assertEquals(1, eventCounterCount(RelationalMetric.RelationalCount.OFFLINE_STORED_QUERIES_QUERIES_PROCESSED));
        }
    }

}
