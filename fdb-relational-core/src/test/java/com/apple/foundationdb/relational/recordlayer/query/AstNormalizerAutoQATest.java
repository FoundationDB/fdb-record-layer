/*
 * AstNormalizerAutoQATest.java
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

import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.provider.foundationdb.FormatVersion;
import com.apple.foundationdb.record.query.plan.QueryPlanConstraint;
import com.apple.foundationdb.relational.api.EmbeddedRelationalArray;
import com.apple.foundationdb.relational.api.EmbeddedRelationalStruct;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.RelationalPreparedStatement;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
import com.apple.foundationdb.relational.recordlayer.ddl.NoOpMetadataOperationsFactory;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerColumn;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.recordlayer.query.cache.NoOpMetricCollector;
import com.apple.foundationdb.relational.utils.ConnectionUtils;
import com.apple.foundationdb.relational.utils.Ddl;
import com.codahale.metrics.MetricFilter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.net.URI;
import java.sql.Array;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests for {@link AstNormalizer}, focused on named parameters that are declared but carry no value, and on
 * queries that share a plan cache entry because parameter names are not part of the canonical query string.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class AstNormalizerAutoQATest {

    @Nonnull
    private static final PlannerConfiguration plannerConfiguration = PlannerConfiguration.ofAllAvailableIndexes();

    @Nonnull
    private static final String RANGE_TEMPLATE = "CREATE TABLE t1(id bigint, col1 bigint, PRIMARY KEY(id))";

    @Nonnull
    private static final String STRING_TEMPLATE = "CREATE TABLE s1(id bigint, s string, PRIMARY KEY(id))";

    @Nonnull
    private static final String STORED_SAME_PARAMETER_TEMPLATE = RANGE_TEMPLATE +
            " CREATE STORED QUERY in_range(p bigint)" +
            "   PREPARE FOR (p IS NOT NULL)" +
            " AS select id from t1 where id >= p and id <= p";

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    @BeforeEach
    void clearMetrics() {
        relationalExtension.getMetricRegistry().removeMatching(MetricFilter.ALL);
    }

    @Test
    void normalizeAstValueFreeParameterInConstantInListSharesCacheKeyWithBoundValue() throws Exception {
        // a declared-but-unbound parameter inside an all-constant IN list must canonicalize like a bound one
        final var query = "select title from books where id in (?param_a, 2)";
        final var valueFree = normalize(query, PreparedParams.empty().withDeclaredTypeParams(Map.of("param_a", "BIGINT")));
        final var bound = normalize(query, PreparedParams.ofNamed(Map.of("param_a", 1L)));
        assertThat(valueFree.getQueryCacheKey()).isEqualTo(bound.getQueryCacheKey());
    }

    @Test
    void normalizeAstValueFreeArrayParameterInListSharesCacheKeyWithBoundArray() throws Exception {
        // a declared-but-unbound parameter used as the whole IN list must canonicalize like a bound array
        final var query = "select title from books where id in ?param_a";
        final var valueFree = normalize(query, PreparedParams.empty().withDeclaredTypeParams(Map.of("param_a", "BIGINT ARRAY")));
        final var bound = normalize(query, PreparedParams.ofNamed(Map.of("param_a",
                EmbeddedRelationalArray.newBuilder().addAll(1L, 2L).build())));
        assertThat(valueFree.getQueryCacheKey()).isEqualTo(bound.getQueryCacheKey());
    }

    @Test
    void valueFreeStringParameterConstrainsAsABoundValueDoes() throws Exception {
        // a declared STRING parameter must warm the same constraint as a bound non-null string
        final var query = "select id from books where title = ?param_a";
        final var warmed = planConstraint(query, PreparedParams.empty().withDeclaredTypeParams(Map.of("param_a", "STRING")));
        final var fromValue = planConstraint(query, PreparedParams.ofNamed(Map.of("param_a", "abc")));
        assertThat(warmed).isEqualTo(fromValue);
    }

    @Test
    void storedQueryWithRepeatedParameterServesClientWithTwoDistinctNames() throws Exception {
        // a plan warmed value-free for `id >= p and id <= p` must bind each place on its own for `?lo` / `?hi`
        final String dbUri = "/TEST/AQA_SQ_SAME_PARAM_DB";
        try (var ddl = Ddl.builder().database(URI.create(dbUri)).relationalExtension(relationalExtension)
                .schemaTemplate(STORED_SAME_PARAMETER_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            final var connectionUtils = new ConnectionUtils(relationalExtension.getDriver(FormatVersion.getDefaultFormatVersion()));
            final List<Long> ids = new ArrayList<>();
            connectionUtils.runAgainstConnection(dbUri, connection.getSchema(), c -> {
                try (var ps = c.prepareStatement("select id from t1 where id >= ?lo and id <= ?hi")) {
                    ps.setLong("lo", 2L);
                    ps.setLong("hi", 4L);
                    ids.addAll(queryIds(ps));
                }
            });
            assertThat(ids).containsExactly(2L, 3L, 4L);
            assertThat(relationalExtension.getMetricRegistry()
                    .counter(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT.title()).getCount()).isEqualTo(1L);
        }
    }

    @Test
    void storedQueryWithRepeatedParameterServesClientWithUnnamedParameters() throws Exception {
        // the stored query docs say a plain `?` at the same place reuses the warmed plan; each `?` keeps its own value
        final String dbUri = "/TEST/AQA_SQ_SAME_PARAM_UNNAMED_DB";
        try (var ddl = Ddl.builder().database(URI.create(dbUri)).relationalExtension(relationalExtension)
                .schemaTemplate(STORED_SAME_PARAMETER_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            final var connectionUtils = new ConnectionUtils(relationalExtension.getDriver(FormatVersion.getDefaultFormatVersion()));
            final List<Long> ids = new ArrayList<>();
            connectionUtils.runAgainstConnection(dbUri, connection.getSchema(), c -> {
                try (var ps = c.prepareStatement("select id from t1 where id >= ? and id <= ?")) {
                    ps.setLong(1, 3L);
                    ps.setLong(2, 5L);
                    ids.addAll(queryIds(ps));
                }
            });
            assertThat(ids).containsExactly(3L, 4L, 5L);
            assertThat(relationalExtension.getMetricRegistry()
                    .counter(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT.title()).getCount()).isEqualTo(1L);
        }
    }

    @Test
    void namedAndUnnamedParametersInSwappedPlacesBindByPosition() throws Exception {
        // `? .. ?hi` and `?lo .. ?` share a canonical string; each run must still use its own values
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_MIXED_PARAMS_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            try (var ps = connection.prepareStatement("select id from t1 where id > ? and id < ?hi")) {
                ps.setLong(1, 1L);
                ps.setLong("hi", 4L);
                assertThat(queryIds(ps)).containsExactly(2L, 3L);
            }
            try (var ps = connection.prepareStatement("select id from t1 where id > ?lo and id < ?")) {
                ps.setLong("lo", 2L);
                ps.setLong(1, 5L);
                assertThat(queryIds(ps)).containsExactly(3L, 4L);
            }
            assertThat(relationalExtension.getMetricRegistry()
                    .counter(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT.title()).getCount()).isEqualTo(1L);
        }
    }

    @Test
    void temporaryFunctionWithSwappedParameterNamesUsesItsOwnValues() throws Exception {
        // two temp functions that differ only in which name sits where share a key; values must follow position
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_TF_SWAPPED_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            assertThat(idsThroughFunction(connection, "id > ?a and id < ?b", 1L, 4L)).containsExactly(2L, 3L);
            assertThat(idsThroughFunction(connection, "id > ?b and id < ?a", 5L, 2L)).containsExactly(3L, 4L);
        }
    }

    @Test
    void temporaryFunctionUnnamedDefaultAndBodyParametersBindByPosition() throws Exception {
        // the first `?` (a parameter DEFAULT) and the second `?` (in the body) must each get their own JDBC value
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_TF_UNNAMED_DEFAULT_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            connection.setAutoCommit(false);
            try {
                try (var ps = connection.prepareStatement("CREATE TEMPORARY FUNCTION f_upto(IN hi BIGINT DEFAULT ?) " +
                        "ON COMMIT DROP FUNCTION AS SELECT id FROM t1 WHERE id > ? AND id < hi")) {
                    ps.setLong(1, 4L);
                    ps.setLong(2, 1L);
                    ps.execute();
                }
                try (var ps = connection.prepareStatement("SELECT id FROM f_upto() WHERE id <> ?")) {
                    ps.setLong(1, 3L);
                    assertThat(queryIds(ps)).containsExactly(2L);
                }
            } finally {
                connection.rollback();
                connection.setAutoCommit(true);
            }
        }
    }

    @Test
    void temporaryFunctionsAndOuterQueryKeepTheirOwnParameterValues() throws Exception {
        // two temp functions with `?` / `?p` and an outer query reusing `?` and `?p` with other values stay apart
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_TF_OWN_VALUES_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            connection.setAutoCommit(false);
            try {
                try (var ps = connection.prepareStatement("CREATE TEMPORARY FUNCTION f_above() " +
                        "ON COMMIT DROP FUNCTION AS SELECT id FROM t1 WHERE id > ?")) {
                    ps.setLong(1, 1L);
                    ps.execute();
                }
                try (var ps = connection.prepareStatement("CREATE TEMPORARY FUNCTION f_below() " +
                        "ON COMMIT DROP FUNCTION AS SELECT id FROM t1 WHERE id < ?p")) {
                    ps.setLong("p", 5L);
                    ps.execute();
                }
                try (var ps = connection.prepareStatement("SELECT a.id FROM f_above() AS a, f_below() AS b " +
                        "WHERE a.id = b.id AND a.id <> ? AND a.id <> ?p")) {
                    ps.setLong(1, 2L);
                    ps.setLong("p", 4L);
                    assertThat(queryIds(ps)).containsExactly(3L);
                }
            } finally {
                connection.rollback();
                connection.setAutoCommit(true);
            }
        }
    }

    @Test
    void unnamedParametersInCteAndSelectListBindByPositionOnMissAndHit() throws Exception {
        // `?` in a CTE, the select list and the outer WHERE are bound by text position, on a plan miss and on a hit
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_CTE_UNNAMED_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            final var query = "WITH c AS (SELECT id FROM t1 WHERE id > ?) SELECT id + ? AS id FROM c WHERE id < ?";
            try (var ps = connection.prepareStatement(query)) {
                ps.setLong(1, 1L);
                ps.setLong(2, 100L);
                ps.setLong(3, 4L);
                assertThat(queryIds(ps)).containsExactlyInAnyOrder(102L, 103L);
            }
            try (var ps = connection.prepareStatement(query)) {
                ps.setLong(1, 2L);
                ps.setLong(2, 10L);
                ps.setLong(3, 5L);
                assertThat(queryIds(ps)).containsExactlyInAnyOrder(13L, 14L);
            }
        }
    }

    @Test
    void likeWithParameterEscapeFollowsEachBindingOnSharedPlan() throws Exception {
        // one `LIKE ? ESCAPE ?` text run with '\', NULL, '|' and a two-character escape: each run uses its own escape
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_LIKE_PARAM_ESCAPE_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(STRING_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertStrings(connection);
            final var query = "select id from s1 where s like ? escape ?";
            assertThat(likeIds(connection, query, "a\\_%", "\\")).containsExactly(1L);
            assertThat(likeIds(connection, query, "a\\_%", null)).containsExactly(3L);
            assertThat(likeIds(connection, query, "a\\_%", "|")).containsExactly(3L);
            assertThat(likeIds(connection, query, null, "\\")).isEmpty();
            assertThatThrownBy(() -> likeIds(connection, query, "a%", "||"))
                    .isInstanceOf(SQLException.class)
                    .extracting(e -> ((SQLException)e).getSQLState())
                    .isEqualTo(ErrorCode.INVALID_ESCAPE_CHARACTER.getErrorCode());
        }
    }

    @Test
    void likeWithLiteralEscapeFollowsEachLiteralOnSharedPlan() throws Exception {
        // literal escapes are now stripped into constants; queries differing only in the escape must not mix up
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_LIKE_LITERAL_ESCAPE_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(STRING_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertStrings(connection);
            assertThat(literalLikeIds(connection, "select id from s1 where s like 'a\\_%' escape '\\'")).containsExactly(1L);
            assertThat(literalLikeIds(connection, "select id from s1 where s like 'a\\_%' escape '|'")).containsExactly(3L);
            assertThat(literalLikeIds(connection, "select id from s1 where s like 'a\\_%' escape null")).containsExactly(3L);
            assertThat(literalLikeIds(connection, "select id from s1 where s not like 'a\\_%' escape '\\'"))
                    .containsExactly(2L, 3L);
            assertThatThrownBy(() -> literalLikeIds(connection, "select id from s1 where s like 'a%' escape '||'"))
                    .isInstanceOf(SQLException.class)
                    .extracting(e -> ((SQLException)e).getSQLState())
                    .isEqualTo(ErrorCode.INVALID_ESCAPE_CHARACTER.getErrorCode());
        }
    }

    @Test
    void updateAndInsertSelectWithUnnamedParametersBindByPositionOnMissAndHit() throws Exception {
        // `?` in UPDATE SET / WHERE and in both parts of INSERT ... SELECT must take each run's own values
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_DML_UNNAMED_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            final var update = "UPDATE t1 SET col1 = ? WHERE id = ?";
            updateTwoLongs(connection, update, 10L, 1L);
            updateTwoLongs(connection, update, 30L, 3L);
            final var insert = "INSERT INTO t1 SELECT id + ?, col1 + ? FROM t1 WHERE id < ?";
            updateThreeLongs(connection, insert, 100L, 1000L, 2L);
            updateThreeLongs(connection, insert, 200L, 2000L, 4L);
            final Map<Long, Long> rows = new TreeMap<>();
            try (var ps = connection.prepareStatement("select id, col1 from t1");
                    RelationalResultSet resultSet = ps.executeQuery()) {
                while (resultSet.next()) {
                    rows.put(resultSet.getLong("ID"), resultSet.getLong("COL1"));
                }
            }
            assertThat(rows).containsExactlyEntriesOf(new TreeMap<>(Map.of(
                    1L, 10L, 2L, 2L, 3L, 30L, 4L, 4L, 5L, 5L,
                    101L, 1010L, 201L, 2010L, 202L, 2002L, 203L, 2030L)));
        }
    }

    @Test
    void explainWithUnnamedParameterDoesNotDisturbLaterExecution() throws Exception {
        // EXPLAIN puts a prefix before the `?`; its rank must still be 1, and the real query must use its own value
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_EXPLAIN_UNNAMED_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            try (var ps = connection.prepareStatement("EXPLAIN select id from t1 where id > ?")) {
                ps.setLong(1, 3L);
                try (RelationalResultSet resultSet = ps.executeQuery()) {
                    assertThat(resultSet.next()).isTrue();
                }
            }
            try (var ps = connection.prepareStatement("select id from t1 where id > ?")) {
                ps.setLong(1, 2L);
                assertThat(queryIds(ps)).containsExactly(3L, 4L, 5L);
            }
        }
    }

    @Test
    void likeEscapeLiteralEqualToAnotherLiteralDoesNotLeakIntoSharedPlan() throws Exception {
        // `s <> '|'` equals the escape literal (value dedup); `s <> 'zz'` does not; in either order results stay right
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_LIKE_DEDUP_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(STRING_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertStrings(connection);
            final var dup = "select id from s1 where s <> '|' and s like 'a|_%' escape '|'";
            final var noDup = "select id from s1 where s <> 'a_b' and s like 'a|_%' escape '|'";
            assertThat(literalLikeIds(connection, dup)).containsExactly(1L);
            assertThat(literalLikeIds(connection, noDup)).isEmpty();
            assertThat(literalLikeIds(connection, dup)).containsExactly(1L);
            final var dupB = "select id from s1 where s <> '\\' and s like 'a\\_%' escape '\\'";
            final var noDupB = "select id from s1 where s <> 'axb' and s like 'a\\_%' escape '\\'";
            assertThat(literalLikeIds(connection, noDupB)).containsExactly(1L);
            assertThat(literalLikeIds(connection, dupB)).containsExactly(1L);
        }
    }

    @Test
    void arrayParameterInSelectListIsReturned() throws Exception {
        // BUG AQA-61: a probe() visitation skips registering the array literal but processComplexLiteral still looks
        // it up and orElseThrow fails. Spec: QueryVisitor.probe() javadoc ("visitations that only inspect their
        // result and that are repeated for real later"); Literals.getFirstDuplicateOfConstantIdMaybe returns
        // Optional.
        // an array bound to a `?` in the select list of an ungrouped query must come back as is
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_ARRAY_PARAM_SELECT_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            assertThat(sortedArray(connection, "select ? as a from t1 where id = 1",
                    EmbeddedRelationalArray.newBuilder().addAll(3L, 1L, 2L).build()))
                    .containsExactly(3L, 1L, 2L);
        }
    }

    @Test
    void constantInSelectListOfAggregateQueryFollowsEachLiteral() throws Exception {
        // BUG AQA-60: the grouped-query branch of QueryVisitor bakes select-list literals into the cached plan while
        // the cache key strips them. Spec: docs/sphinx/source/reference/sql_commands/DDL/CREATE/STORED_QUERY.rst:175
        // (literals stripped, any query of the same shape reuses the plan); SQL semantics.
        // the select-list constant is stripped from the cache key, so the second query must not return the first one's
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_GROUPED_CONSTANT_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            assertThat(literalLikeIds(connection, "select 7 as id, count(*) as c from t1")).containsExactly(7L);
            assertThat(literalLikeIds(connection, "select 8 as id, count(*) as c from t1")).containsExactly(8L);
        }
    }

    @Test
    void arraySortOfArrayLiteralUsesEachLiteral() throws Exception {
        // array literals in `ARRAY_SORT([..])` are stripped to constants; queries differing only in them must not mix up
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_ARRAY_SORT_LITERAL_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            assertThat(sortedArray(connection, "select array_sort([3, 1, 2]) as a from t1 where id = 1", null))
                    .containsExactly(1, 2, 3);
            assertThat(sortedArray(connection, "select array_sort([9, 8, 7]) as a from t1 where id = 1", null))
                    .containsExactly(7, 8, 9);
            assertThat(sortedArray(connection, "select array_sort(['b', 'c', 'a']) as a from t1 where id = 1", null))
                    .containsExactly("a", "b", "c");
        }
    }

    @Test
    void arraySortOfStructArrayParameterWithOtherFieldTypeSortsByItsOwnType() throws Exception {
        // the same `ARRAY_SORT(? ORDER BY a)` text, bound to structs whose A is BIGINT, then STRING, sorts each by A
        try (var ddl = Ddl.builder().database(URI.create("/TEST/AQA_ARRAY_SORT_STRUCT_DB")).relationalExtension(relationalExtension)
                .schemaTemplate(RANGE_TEMPLATE).build()) {
            final var connection = ddl.setSchemaAndGetConnection();
            insertRange(connection);
            final var query = "select x.a as v from (select array_sort(? order by a) as s from t1 where id = 1 group by id) as g, g.s as x";
            final var longs = EmbeddedRelationalArray.newBuilder()
                    .addStruct(EmbeddedRelationalStruct.newBuilder().addLong("A", 10L).addString("B", "x").build())
                    .addStruct(EmbeddedRelationalStruct.newBuilder().addLong("A", 9L).addString("B", "y").build())
                    .build();
            assertThat(firstColumn(connection, query, longs)).containsExactly(9L, 10L);
            final var strings = EmbeddedRelationalArray.newBuilder()
                    .addStruct(EmbeddedRelationalStruct.newBuilder().addString("A", "10").addLong("B", 1L).build())
                    .addStruct(EmbeddedRelationalStruct.newBuilder().addString("A", "9").addLong("B", 2L).build())
                    .build();
            assertThat(firstColumn(connection, query, strings)).containsExactly("10", "9");
        }
    }

    @Nonnull
    private static List<Object> sortedArray(@Nonnull final RelationalConnection connection, @Nonnull final String query,
                                            @Nullable final Array parameter) throws SQLException {
        try (var ps = connection.prepareStatement(query)) {
            if (parameter != null) {
                ps.setArray(1, parameter);
            }
            try (RelationalResultSet resultSet = ps.executeQuery()) {
                assertThat(resultSet.next()).isTrue();
                final List<Object> result = List.of((Object[]) resultSet.getArray("A").getArray());
                assertThat(resultSet.next()).isFalse();
                return result;
            }
        }
    }

    @Nonnull
    private static List<Object> firstColumn(@Nonnull final RelationalConnection connection, @Nonnull final String query,
                                            @Nonnull final Array parameter) throws SQLException {
        final List<Object> values = new ArrayList<>();
        try (var ps = connection.prepareStatement(query)) {
            ps.setArray(1, parameter);
            try (RelationalResultSet resultSet = ps.executeQuery()) {
                while (resultSet.next()) {
                    values.add(resultSet.getObject(1));
                }
            }
        }
        return values;
    }

    private static void updateTwoLongs(@Nonnull final RelationalConnection connection, @Nonnull final String sql,
                                       final long first, final long second) throws SQLException {
        try (var ps = connection.prepareStatement(sql)) {
            ps.setLong(1, first);
            ps.setLong(2, second);
            ps.executeUpdate();
        }
    }

    private static void updateThreeLongs(@Nonnull final RelationalConnection connection, @Nonnull final String sql,
                                         final long first, final long second, final long third) throws SQLException {
        try (var ps = connection.prepareStatement(sql)) {
            ps.setLong(1, first);
            ps.setLong(2, second);
            ps.setLong(3, third);
            ps.executeUpdate();
        }
    }

    @Nonnull
    private static List<Long> likeIds(@Nonnull final RelationalConnection connection, @Nonnull final String query,
                                      @Nullable final String pattern, @Nullable final String escape) throws SQLException {
        try (var ps = connection.prepareStatement(query)) {
            if (pattern == null) {
                ps.setNull(1, Types.VARCHAR);
            } else {
                ps.setString(1, pattern);
            }
            if (escape == null) {
                ps.setNull(2, Types.VARCHAR);
            } else {
                ps.setString(2, escape);
            }
            return queryIds(ps);
        }
    }

    @Nonnull
    private static List<Long> literalLikeIds(@Nonnull final RelationalConnection connection,
                                             @Nonnull final String query) throws SQLException {
        try (var ps = connection.prepareStatement(query)) {
            return queryIds(ps);
        }
    }

    private static void insertStrings(@Nonnull final RelationalConnection connection) throws SQLException {
        try (var ps = connection.prepareStatement("INSERT INTO s1 VALUES (1, ?), (2, ?), (3, ?)")) {
            ps.setString(1, "a_b");
            ps.setString(2, "axb");
            ps.setString(3, "a\\xb");
            ps.executeUpdate();
        }
    }

    @Nonnull
    private static List<Long> idsThroughFunction(@Nonnull final RelationalConnection connection,
                                                 @Nonnull final String predicate,
                                                 final long a, final long b) throws SQLException {
        connection.setAutoCommit(false);
        try {
            try (var ps = connection.prepareStatement("CREATE TEMPORARY FUNCTION f_range() ON COMMIT DROP FUNCTION AS " +
                    "SELECT id FROM t1 WHERE " + predicate)) {
                ps.setLong("a", a);
                ps.setLong("b", b);
                ps.execute();
            }
            try (var ps = connection.prepareStatement("SELECT id FROM f_range()")) {
                return queryIds(ps);
            }
        } finally {
            connection.rollback();
            connection.setAutoCommit(true);
        }
    }

    private static void insertRange(@Nonnull final RelationalConnection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("INSERT INTO t1 VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
        }
    }

    @Nonnull
    private static List<Long> queryIds(@Nonnull final RelationalPreparedStatement ps) throws SQLException {
        final List<Long> ids = new ArrayList<>();
        try (RelationalResultSet resultSet = ps.executeQuery()) {
            while (resultSet.next()) {
                ids.add(resultSet.getLong("ID"));
            }
        }
        return ids;
    }

    @Nonnull
    private static AstNormalizer.NormalizationResult normalize(@Nonnull final String query,
                                                               @Nonnull final PreparedParams preparedParams) throws RelationalException {
        return AstNormalizer.normalizeAst(booksTemplate(), QueryParser.parse(query), PreparedParams.copyOf(preparedParams),
                plannerConfiguration, false, PlanHashable.PlanHashMode.VC0, query, QueryEvaluationConstants.empty());
    }

    @Nonnull
    private static QueryPlanConstraint planConstraint(@Nonnull final String query,
                                                      @Nonnull final PreparedParams preparedParams) throws Exception {
        return PlanGenerator.create(
                        booksTemplate(),
                        booksTemplate().toRecordMetadata(),
                        NoOpMetadataOperationsFactory.INSTANCE,
                        NoOpMetricCollector.INSTANCE,
                        Options.NONE,
                        preparedParams)
                .getPlan(query)
                .getConstraint();
    }

    @Nonnull
    private static RecordLayerSchemaTemplate booksTemplate() {
        return RecordLayerSchemaTemplate.newBuilder()
                .setName("BOOKS_TEMPLATE")
                .setVersion(1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("BOOKS")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("ID")
                                .setDataType(DataType.Primitives.NULLABLE_LONG.type())
                                .build())
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("TITLE")
                                .setDataType(DataType.Primitives.NULLABLE_STRING.type())
                                .build())
                        .addPrimaryKeyPart(List.of("ID"))
                        .build())
                .build();
    }
}
