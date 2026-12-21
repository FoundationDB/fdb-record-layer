/*
 * QueryVisitorAutoQATest.java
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

import com.apple.foundationdb.relational.api.RelationalStatement;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
import com.apple.foundationdb.relational.utils.Ddl;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.net.URI;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests for {@link com.apple.foundationdb.relational.recordlayer.query.visitors.QueryVisitor}, run through
 * SQL statements.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class QueryVisitorAutoQATest {

    private static final String SCHEMA_TEMPLATE = "CREATE TABLE T(id bigint, name string, PRIMARY KEY(id))";

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    @Test
    void visitUpdateStatementRepeatedTargetColumnFailsWithSemanticError() throws Exception {
        // BUG AQA-72: QueryVisitor.visitUpdateStatement builds the SET targets with an ImmutableMap.Builder and no
        // duplicate check, so a repeated column surfaces as an internal Guava error (XXXXX). Spec: ISO/IEC 9075-2
        // 14.15 <set clause list> Syntax Rule ("Equivalent <object column>s shall not appear more than once").
        // ISO SQL: a column must not be assigned twice in one SET clause; this must be a user error (class 42), not internal
        try (var ddl = ddl(); var statement = statement(ddl)) {
            assertThatThrownBy(() -> statement.executeUpdate("UPDATE T SET name = 'x', name = 'y' WHERE id = 1"))
                    .isInstanceOf(SQLException.class)
                    .satisfies(e -> assertThat(((SQLException) e).getSQLState()).startsWith("42"));
        }
    }

    @Test
    void visitUpdateStatementSetDefaultIsNotAnInternalError() throws Exception {
        // BUG AQA-73: the grammar accepts SET col = DEFAULT, but ExpressionVisitor.visitUpdatedElement dereferences
        // the null expression(). Spec: RelationalParser.g4:496 (updatedElement accepts DEFAULT); ISO/IEC 9075-2 14.15
        // <update source>.
        // the grammar accepts SET col = DEFAULT; it must be supported or rejected as a user error, not fail internally
        try (var ddl = ddl(); var statement = statement(ddl)) {
            assertThatThrownBy(() -> statement.executeUpdate("UPDATE T SET name = DEFAULT WHERE id = 1"))
                    .isInstanceOf(SQLException.class)
                    .satisfies(e -> assertThat(((SQLException) e).getSQLState()).doesNotStartWith("XX"));
        }
    }

    @Test
    void visitInlineTableItemWithoutDefinitionPromotesMixedNumericRows() throws Exception {
        // VALUES rows of INT and DOUBLE, with and without a table definition, are promoted to DOUBLE
        try (var ddl = ddl(); var statement = statement(ddl)) {
            assertThat(rows(statement, "SELECT * FROM VALUES (1), (2.5)")).containsExactly(List.of(1.0d), List.of(2.5d));
            assertThat(rows(statement, "SELECT x FROM VALUES (5.5), (6) AS v(x)")).containsExactly(List.of(5.5d), List.of(6.0d));
            assertThat(rows(statement, "SELECT x FROM VALUES (3), (4) AS v(x)")).containsExactly(List.of(3), List.of(4));
        }
    }

    @Test
    void visitCtesShadowingTableReadsBaseTableInsideDefinition() throws Exception {
        // a non-recursive CTE named like a table reads the base table in its own definition
        try (var ddl = ddl(); var statement = statement(ddl)) {
            assertThat(rows(statement, "WITH T AS (SELECT id FROM T WHERE id = 1) SELECT * FROM T"))
                    .containsExactly(List.of(1L));
            assertThat(rows(statement, "WITH a AS (SELECT id FROM T), b AS (SELECT id FROM a WHERE id > 1) SELECT * FROM b"))
                    .containsExactlyInAnyOrder(List.of(2L), List.of(3L));
        }
    }

    @Test
    void visitSimpleTableWithoutFromAggregatesOverExactlyOneRow() throws Exception {
        // without FROM, aggregates run over a single synthetic row, also inside a derived table
        try (var ddl = ddl(); var statement = statement(ddl)) {
            assertThat(rows(statement, "SELECT COUNT(*)")).containsExactly(List.of(1L));
            assertThat(rows(statement, "SELECT * FROM (SELECT COUNT(*) AS c, SUM(2) AS s) AS q")).containsExactly(List.of(1L, 2));
        }
    }

    @Nonnull
    private static List<List<Object>> rows(@Nonnull RelationalStatement statement, @Nonnull String sql) throws SQLException {
        final List<List<Object>> rows = new ArrayList<>();
        try (var resultSet = statement.executeQuery(sql)) {
            final int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                final List<Object> row = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    row.add(resultSet.getObject(i));
                }
                rows.add(row);
            }
        }
        return rows;
    }

    @Nonnull
    private static RelationalStatement statement(@Nonnull Ddl ddl) throws SQLException {
        return ddl.setSchemaAndGetConnection().createStatement();
    }

    @Nonnull
    private Ddl ddl() throws Exception {
        final var ddl = Ddl.builder().database(URI.create("/TEST/QVAQ"))
                .relationalExtension(relationalExtension)
                .schemaTemplate(SCHEMA_TEMPLATE)
                .build();
        try (var insert = statement(ddl)) {
            insert.executeUpdate("INSERT INTO T VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        }
        return ddl;
    }
}
