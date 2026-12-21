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

import com.apple.foundationdb.relational.api.EmbeddedRelationalArray;
import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.RelationalPreparedStatement;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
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
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link AstNormalizer}, focused on named parameters that are declared but carry no value, and on
 * queries that share a plan cache entry because parameter names are not part of the canonical query string.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class AstNormalizerAutoQATest {

    @Nonnull
    private static final String RANGE_TEMPLATE = "CREATE TABLE t1(id bigint, col1 bigint, PRIMARY KEY(id))";

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    @BeforeEach
    void clearMetrics() {
        relationalExtension.getMetricRegistry().removeMatching(MetricFilter.ALL);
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
    private static List<Long> literalLikeIds(@Nonnull final RelationalConnection connection,
                                             @Nonnull final String query) throws SQLException {
        try (var ps = connection.prepareStatement(query)) {
            return queryIds(ps);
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
}
