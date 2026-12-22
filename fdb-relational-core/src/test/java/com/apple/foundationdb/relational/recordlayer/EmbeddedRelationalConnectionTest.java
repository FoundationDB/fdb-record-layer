/*
 * EmbeddedRelationalConnectionTest.java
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

package com.apple.foundationdb.relational.recordlayer;

import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.RelationalPreparedStatement;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.api.RelationalStatement;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.SchemaTemplate;
import com.apple.foundationdb.relational.utils.SimpleDatabaseRule;
import com.apple.foundationdb.relational.utils.TestSchemas;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests of {@link EmbeddedRelationalConnection}: which schema template it plans a statement against.
 */
public class EmbeddedRelationalConnectionTest {
    @RegisterExtension
    @Order(0)
    public static final RelationalExtension relational = new EmbeddedRelationalExtension();

    @RegisterExtension
    @Order(1)
    public final SimpleDatabaseRule dbRule = new SimpleDatabaseRule(EmbeddedRelationalConnectionTest.class, TestSchemas.restaurant());

    @RegisterExtension
    @Order(2)
    public final RelationalConnectionRule connRule = new RelationalConnectionRule(dbRule::getConnectionUri)
            .withOptions(Options.NONE)
            .withSchema("TEST_SCHEMA");

    /**
     * Tests that the template of the schema is loaded from the catalog when the transaction has no bound template.
     */
    @Test
    void testCatalogTemplate() throws SQLException, RelationalException {
        final EmbeddedRelationalConnection conn = connRule.getUnderlyingEmbeddedConnection();
        conn.setAutoCommit(false);
        try {
            conn.ensureTransactionActive();
            assertThat(conn.getTransaction().getBoundSchemaTemplateMaybe()).isEmpty();

            final SchemaTemplate catalogTemplate = conn.getSchemaTemplate();
            final SchemaTemplate template = conn.getBoundOrCatalogSchemaTemplate();
            assertThat(template.getName()).isEqualTo(catalogTemplate.getName());
            assertThat(template.getVersion()).isEqualTo(catalogTemplate.getVersion());
            assertThat(template.getTables()).isEqualTo(catalogTemplate.getTables());
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }
    }

    /**
     * Tests that the template that is bound to the transaction is used without reading the catalog. The schema is
     * removed from the catalog in the transaction, so that any read of its template from the catalog fails.
     */
    @Test
    void testBoundTemplate() throws SQLException, RelationalException {
        final EmbeddedRelationalConnection conn = connRule.getUnderlyingEmbeddedConnection();
        conn.setAutoCommit(false);
        try {
            conn.ensureTransactionActive();
            final SchemaTemplate boundTemplate = bindTemplateAndRemoveSchema(conn);

            assertThatThrownBy(conn::getSchemaTemplate)
                    .isInstanceOfSatisfying(RelationalException.class,
                            exception -> assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.UNDEFINED_SCHEMA));
            assertThat(conn.getBoundOrCatalogSchemaTemplate()).isSameAs(boundTemplate);
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }
    }

    /**
     * Tests that a statement runs when the transaction has a bound template, although the schema is no longer in the
     * catalog. The first statement of the transaction loads the metadata of the schema, so that the second one does not
     * need the catalog for anything but its template.
     */
    @Test
    void testStatementWithBoundTemplate() throws SQLException, RelationalException {
        final EmbeddedRelationalConnection conn = connRule.getUnderlyingEmbeddedConnection();
        conn.setAutoCommit(false);
        try {
            try (RelationalStatement statement = conn.createStatement();
                    RelationalResultSet resultSet = statement.executeQuery("SELECT * FROM RESTAURANT")) {
                assertThat(resultSet.next()).isFalse();
            }
            bindTemplateAndRemoveSchema(conn);

            try (RelationalStatement statement = conn.createStatement();
                    RelationalResultSet resultSet = statement.executeQuery("SELECT * FROM RESTAURANT")) {
                assertThat(resultSet.next()).isFalse();
            }
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }
    }

    /**
     * Tests the same for a prepared statement.
     */
    @Test
    void testPreparedStatementWithBoundTemplate() throws SQLException, RelationalException {
        final EmbeddedRelationalConnection conn = connRule.getUnderlyingEmbeddedConnection();
        conn.setAutoCommit(false);
        try {
            try (RelationalStatement statement = conn.createStatement();
                    RelationalResultSet resultSet = statement.executeQuery("SELECT * FROM RESTAURANT")) {
                assertThat(resultSet.next()).isFalse();
            }
            bindTemplateAndRemoveSchema(conn);

            try (RelationalPreparedStatement statement = conn.prepareStatement("SELECT * FROM RESTAURANT WHERE REST_NO = ?")) {
                statement.setLong(1, 42L);
                try (RelationalResultSet resultSet = statement.executeQuery()) {
                    assertThat(resultSet.next()).isFalse();
                }
            }
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }
    }

    /**
     * Binds the template of the schema to the transaction of the connection, and then removes the schema from the
     * catalog in that transaction.
     */
    private static SchemaTemplate bindTemplateAndRemoveSchema(EmbeddedRelationalConnection conn) throws SQLException, RelationalException {
        final SchemaTemplate boundTemplate = conn.getSchemaTemplate();
        conn.getTransaction().setBoundSchemaTemplate(boundTemplate);
        conn.getBackingCatalog().deleteSchema(conn.getTransaction(), conn.getPath(), conn.getSchema());
        return boundTemplate;
    }
}
