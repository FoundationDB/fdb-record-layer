/*
 * RecordLayerStoreCatalogTestBase.java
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

package com.apple.foundationdb.relational.recordlayer.catalog;

import com.apple.foundationdb.record.provider.foundationdb.FDBDatabase;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpace;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpacePath;
import com.apple.foundationdb.relational.api.Continuation;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.api.Transaction;
import com.apple.foundationdb.relational.api.catalog.SchemaExistsBehavior;
import com.apple.foundationdb.relational.api.catalog.StoreCatalog;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.api.metadata.Schema;
import com.apple.foundationdb.relational.recordlayer.ContinuationImpl;
import com.apple.foundationdb.relational.recordlayer.RecordContextTransaction;
import com.apple.foundationdb.relational.recordlayer.RelationalKeyspaceProvider;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerColumn;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchema;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerView;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.net.URI;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public abstract class RecordLayerStoreCatalogTestBase {
    FDBDatabase fdb;

    StoreCatalog storeCatalog;

    KeySpace keySpace;

    RecordLayerStoreCatalogTestBase() {
        final RelationalKeyspaceProvider keyspaceProvider = RelationalKeyspaceProvider.instance();
        keyspaceProvider.registerDomainIfNotExists("TEST");
        keySpace = keyspaceProvider.getKeySpace();
    }

    /**
     * {@code AfterEach} action that deletes the stores of all the schemas listed in the catalog, and then the catalog
     * store itself. Since the tests save into the real catalog of the cluster and expect to find it
     * empty, each test has to clean up behind itself for the next test. Technically it’d be sufficient to delete
     * only the catalog store, but that would leave the stores of the databases behind and then cause “Schema «TEST»
     * already exists” errors in later {@code CREATE SCHEMA} commands of the same name.
     */
    @AfterEach
    void deleteCatalogAndStores() throws RelationalException, SQLException {
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            final FDBRecordContext context = txn.unwrap(FDBRecordContext.class);
            final List<ListedSchema> schemas = new ArrayList<>();
            Continuation continuation = ContinuationImpl.BEGIN;
            do {
                try (RelationalResultSet result = storeCatalog.listSchemas(txn, continuation)) {
                    while (result.next()) {
                        final URI databaseUri = URI.create(result.getString("DATABASE_ID"));
                        final String databasePath = databaseUri.getPath();
                        if (databasePath.equals("/__SYS")) {
                            // the catalog is deleted last, below
                            continue;
                        }
                        final String domainName = databasePath.split("/")[1];
                        final String schemaName = result.getString("SCHEMA_NAME");
                        schemas.add(new ListedSchema(databaseUri, domainName, schemaName));
                    }
                    continuation = result.getContinuation();
                }
            } while (!continuation.atEnd());
            // the domains of the databases that other tests created may not be registered in this key space yet
            schemas.stream()
                    .map(ListedSchema::domainName)
                    .distinct()
                    .forEach(RelationalKeyspaceProvider.instance()::registerDomainIfNotExists);
            for (final ListedSchema schema : schemas) {
                deleteStore(context, schemaPath(schema));
            }
            deleteCatalog(context);
            txn.commit();
        }
    }

    /**
     * Deletes the store of the catalog, i.e. the schema {@code CATALOG} of the database {@code /__SYS}.
     */
    private void deleteCatalog(FDBRecordContext context) throws RelationalException {
        final RelationalKeyspaceProvider.RelationalSchemaPath catalogPath =
                RelationalKeyspaceProvider.toDatabasePath(URI.create("/__SYS"), keySpace).schemaPath("CATALOG");
        deleteStore(context, catalogPath);
    }

    /**
     * Deletes the record store at the given path, synchronously.
     */
    private static void deleteStore(FDBRecordContext context, KeySpacePath storePath) {
        context.asyncToSync(FDBStoreTimer.Waits.WAIT_DELETE_STORE, FDBRecordStore.deleteStoreAsync(context, storePath));
    }

    /**
     * A schema listed in the catalog, with the name of the domain of its database.
     */
    private record ListedSchema(URI databaseUri, String domainName, String schemaName) {
    }

    /**
     * Returns the path of the store of a schema listed in the catalog.
     */
    private KeySpacePath schemaPath(ListedSchema schema) throws RelationalException {
        return RelationalKeyspaceProvider.toDatabasePath(schema.databaseUri(), keySpace).schemaPath(schema.schemaName());
    }

    @Test
    void testListSchemasEmptyResult() throws RelationalException, SQLException {
        // list all schemas
        Set<String> fullSchemaNames = new HashSet<>();
        try (Transaction listTxn = new RecordContextTransaction(fdb.openContext())) {
            Continuation continuation = ContinuationImpl.BEGIN;
            do {
                try (RelationalResultSet result = storeCatalog.listSchemas(listTxn, continuation)) {
                    // there should only ever be one entry, but by collecting them all we get a better error in the assertion
                    while (result.next()) {
                        fullSchemaNames.add(result.getString("DATABASE_ID") + "?schema=" + result.getString("SCHEMA_NAME"));
                    }
                    continuation = result.getContinuation();
                }
            } while (!continuation.atEnd());
        }
        //the only entry should be the catalog
        Assertions.assertEquals(Set.of("/__SYS?schema=CATALOG"), fullSchemaNames);
    }

    @Test
    void testListSchemas() throws RelationalException, SQLException {
        int n = 24;
        // save schemas
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            final var template = generateTestSchemaTemplate("test_template_name", 1);
            storeCatalog.getSchemaTemplateCatalog().createTemplate(txn, template);
            for (int i = 0; i < n; i++) {
                Schema schema = template.generateSchema("/TEST/test_database_id" + i / 2, "test_schema_name" + i);
                storeCatalog.createDatabase(txn, URI.create(schema.getDatabaseName()));
                storeCatalog.saveSchema(txn, schema, false, SchemaExistsBehavior.ERROR);
            }
            txn.commit();
        }
        // list all schemas
        Set<String> fullSchemaNames = new HashSet<>();
        try (Transaction listTxn = new RecordContextTransaction(fdb.openContext())) {
            Continuation continuation = ContinuationImpl.BEGIN;
            do {
                try (RelationalResultSet result = storeCatalog.listSchemas(listTxn, continuation)) {
                    // to test continuation, read all results and then continue with the continuation
                    while (result.next()) {
                        fullSchemaNames.add(result.getString("DATABASE_ID") + "?schema=" + result.getString("SCHEMA_NAME"));
                    }
                    continuation = result.getContinuation();
                }
            } while (!continuation.atEnd());
        }
        Assertions.assertEquals(n + 1, fullSchemaNames.size());
        for (int i = 0; i < n; i++) {
            Assertions.assertTrue(fullSchemaNames.contains("/TEST/test_database_id" + i / 2 + "?schema=test_schema_name" + i));
        }
        //should also contain the sys catalog schema
        Assertions.assertTrue(fullSchemaNames.contains("/__SYS?schema=CATALOG"));
        // list schemas of 1 database
        Set<String> resultSet = new HashSet<>();
        try (Transaction listTxn = new RecordContextTransaction(fdb.openContext())) {
            Continuation continuation = ContinuationImpl.BEGIN;
            do {
                try (RelationalResultSet result = storeCatalog.listSchemas(listTxn, URI.create("/TEST/test_database_id1"), continuation)) {
                    while (result.next()) {
                        resultSet.add(result.getString("DATABASE_ID") + "?schema=" + result.getString("SCHEMA_NAME"));
                    }
                    continuation = result.getContinuation();
                }
            } while (!continuation.atEnd());
        }
        Assertions.assertEquals(2, resultSet.size());
        Assertions.assertTrue(resultSet.contains("/TEST/test_database_id1?schema=test_schema_name2"));
        Assertions.assertTrue(resultSet.contains("/TEST/test_database_id1?schema=test_schema_name3"));
    }

    @Test
    void testSaveSchema() throws RelationalException {
        String templateName = "test_template_name";
        final var templateVersion = 1;
        Schema schema1 = generateTestSchema("test_schema_name", "/TEST/test_database_id", templateName, templateVersion);
        // save record in FDB
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            storeCatalog.getSchemaTemplateCatalog().createTemplate(txn, schema1.getSchemaTemplate());
            storeCatalog.createDatabase(txn, URI.create(schema1.getDatabaseName()));
            storeCatalog.saveSchema(txn, schema1, false, SchemaExistsBehavior.ERROR);
            txn.commit();
        }
        // check schema exists!
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            final var exists = storeCatalog.doesSchemaExist(txn, URI.create(schema1.getDatabaseName()), schema1.getName());
            Assertions.assertTrue(exists);
        }
        // check database exists!
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            final var exists = storeCatalog.doesDatabaseExist(txn, URI.create(schema1.getDatabaseName()));
            Assertions.assertTrue(exists);
        }
    }

    @Test
    void testSaveSchemaWithCreateDatabase() throws RelationalException {
        String templateName = "test_template_name";
        final var templateVersion = 1;
        Schema schema1 = generateTestSchema("test_schema_name", "/TEST/test_database_id", templateName, templateVersion);
        // save record in FDB
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            storeCatalog.getSchemaTemplateCatalog().createTemplate(txn, schema1.getSchemaTemplate());
            storeCatalog.saveSchema(txn, schema1, true, SchemaExistsBehavior.ERROR);
            txn.commit();
        }
        // check schema exists!
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            final var exists = storeCatalog.doesSchemaExist(txn, URI.create(schema1.getDatabaseName()), schema1.getName());
            Assertions.assertTrue(exists);
        }
        // check database exists!
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            final var exists = storeCatalog.doesDatabaseExist(txn, URI.create(schema1.getDatabaseName()));
            Assertions.assertTrue(exists);
        }
    }

    @Test
    void testDatabaseDeleteWorks() throws RelationalException {
        final Schema schema1 = generateTestSchema("test_schema_name1", "/TEST/test_database_id1", "test_template_name", 1);
        final Schema schema2 = generateTestSchema("test_schema_name2", "/TEST/test_database_id1", "test_template_name", 1);
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            storeCatalog.getSchemaTemplateCatalog().createTemplate(txn, schema1.getSchemaTemplate());
            storeCatalog.createDatabase(txn, URI.create(schema1.getDatabaseName()));
            storeCatalog.saveSchema(txn, schema1, false, SchemaExistsBehavior.ERROR);
            storeCatalog.saveSchema(txn, schema2, false, SchemaExistsBehavior.ERROR);
            txn.commit();
        }

        //it should exist
        try (Transaction listTxn = new RecordContextTransaction(fdb.openContext())) {
            Assertions.assertTrue(storeCatalog.doesDatabaseExist(listTxn, URI.create(schema1.getDatabaseName())), "Did not find a database!");
            Assertions.assertTrue(storeCatalog.doesSchemaExist(listTxn, URI.create(schema1.getDatabaseName()), schema1.getName()), "Did not find a schema!");
            Assertions.assertTrue(storeCatalog.doesSchemaExist(listTxn, URI.create(schema2.getDatabaseName()), schema2.getName()), "Did not find a schema!");
        }

        //now delete it
        boolean operationCompleted = false;
        while (!operationCompleted) {
            try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
                operationCompleted = storeCatalog.deleteDatabase(txn, URI.create(schema1.getDatabaseName()), false);
                try {
                    txn.commit();
                } catch (RelationalException ex) {
                    if (ex.getErrorCode() != ErrorCode.TRANSACTION_INACTIVE && ex.getErrorCode() != ErrorCode.TRANSACTION_TIMEOUT) {
                        throw ex;
                    }
                }
            }
        }
        //now database and its schemas shouldn't exist
        try (Transaction listTxn = new RecordContextTransaction(fdb.openContext())) {
            Assertions.assertFalse(storeCatalog.doesDatabaseExist(listTxn, URI.create(schema1.getDatabaseName())), "Did not find a database!");
            Assertions.assertFalse(storeCatalog.doesSchemaExist(listTxn, URI.create(schema1.getDatabaseName()), schema1.getName()), "Did not find a schema!");
            Assertions.assertFalse(storeCatalog.doesSchemaExist(listTxn, URI.create(schema2.getDatabaseName()), schema2.getName()), "Did not find a schema!");
        }
    }

    @Test
    void testDoesDatabaseExist() throws RelationalException {
        final Schema schema1 = generateTestSchema("test_schema_name1", "/TEST/test_database_id1", "test_template_name", 1);
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            storeCatalog.getSchemaTemplateCatalog().createTemplate(txn, schema1.getSchemaTemplate());
            storeCatalog.createDatabase(txn, URI.create(schema1.getDatabaseName()));
            storeCatalog.saveSchema(txn, schema1, false, SchemaExistsBehavior.ERROR);
            txn.commit();
        }

        //check if it exists
        try (Transaction listTxn = new RecordContextTransaction(fdb.openContext())) {
            Assertions.assertTrue(storeCatalog.doesDatabaseExist(listTxn, URI.create(schema1.getDatabaseName())), "Did not find a database!");
        }
    }

    @Test
    void testListDatabases() throws RelationalException, SQLException {
        // save 2 schemas
        final Schema schema1 = generateTestSchema("test_schema_name1", "/TEST/test_database_id1", "test_template_name", 1);
        final Schema schema2 = generateTestSchema("test_schema_name2", "/TEST/test_database_id2", "test_template_name", 1);
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            storeCatalog.createDatabase(txn, URI.create(schema1.getDatabaseName()));
            storeCatalog.createDatabase(txn, URI.create(schema2.getDatabaseName()));
            storeCatalog.getSchemaTemplateCatalog().createTemplate(txn, schema1.getSchemaTemplate());
            storeCatalog.saveSchema(txn, schema1, false, SchemaExistsBehavior.ERROR);
            storeCatalog.saveSchema(txn, schema2, false, SchemaExistsBehavior.ERROR);
            txn.commit();
        }
        // list databases
        Set<String> databases = new HashSet<>();
        try (Transaction listTxn = new RecordContextTransaction(fdb.openContext())) {
            Continuation continuation = ContinuationImpl.BEGIN;
            do {
                RelationalResultSet result = storeCatalog.listDatabases(listTxn, continuation);
                while (result.next()) {
                    databases.add(result.getString("DATABASE_ID"));
                }
                continuation = result.getContinuation();
            } while (!continuation.atEnd());
        }
        Assertions.assertEquals(3, databases.size());
        Assertions.assertTrue(databases.contains("/TEST/test_database_id1"));
        Assertions.assertTrue(databases.contains("/TEST/test_database_id2"));
        Assertions.assertTrue(databases.contains("/__SYS"));
    }

    @Test
    void testAllTheSchemas() throws RelationalException, SQLException {
        try (Transaction txn = new RecordContextTransaction(fdb.openContext())) {
            final RelationalResultSet relationalResultSet = storeCatalog.listSchemas(txn, ContinuationImpl.BEGIN);
            int schemaCount = 0;
            final var schemas = new ArrayList<String>();
            while (relationalResultSet.next()) {
                schemaCount += 1;
                schemas.add(relationalResultSet.getString("SCHEMA_NAME"));
            }
            Assertions.assertEquals(1, schemaCount, schemas::toString);
            Assertions.assertTrue(schemas.contains("CATALOG"));
        }

    }

    @SuppressWarnings({"SameParameterValue"})
    static RecordLayerSchema generateTestSchema(@Nonnull final String schemaName,
                                                @Nonnull final String databaseId,
                                                @Nonnull final String schemaTemplateName,
                                                final int schemaTemplateVersion) {
        return generateTestSchema(schemaName, databaseId, schemaTemplateName, schemaTemplateVersion, false);
    }

    @SuppressWarnings({"SameParameterValue"})
    static RecordLayerSchema generateTestSchema(@Nonnull final String schemaName,
                                                @Nonnull final String databaseId,
                                                @Nonnull final String schemaTemplateName,
                                                final int schemaTemplateVersion,
                                                boolean withViews) {
        final var template = generateTestSchemaTemplate(schemaTemplateName, schemaTemplateVersion, withViews);
        return template.generateSchema(databaseId, schemaName);
    }

    @Nonnull
    static RecordLayerSchemaTemplate generateTestSchemaTemplate(@Nonnull final String schemaTemplateName, int version) {
        return generateTestSchemaTemplate(schemaTemplateName, version, false);
    }

    @Nonnull
    static RecordLayerSchemaTemplate generateTestSchemaTemplate(@Nonnull final String schemaTemplateName, int version, boolean withViews) {
        final var builder = RecordLayerSchemaTemplate
                .newBuilder()
                .addTable(
                        RecordLayerTable
                                .newBuilder(false)
                                .addColumn(
                                        RecordLayerColumn
                                                .newBuilder()
                                                .setName("A")
                                                .setDataType(DataType.Primitives.STRING.type())
                                                .build())
                                .setName("test_table1")
                                .build())
                .addTable(
                        RecordLayerTable
                                .newBuilder(false)
                                .addColumn(
                                        RecordLayerColumn
                                                .newBuilder()
                                                .setName("A")
                                                .setDataType(DataType.Primitives.STRING.type())
                                                .build())
                                .setName("test_table2")
                                .build())
                .setVersion(version)
                .setName(schemaTemplateName);

        if (withViews) {
            builder.addView(RecordLayerView
                            .newBuilder()
                            .setName("test_view1")
                            .setDescription("select * from test_table1")
                            .setViewCompiler(ignored -> null)
                            .build()
            ).addView(RecordLayerView
                            .newBuilder()
                            .setName("test_view2")
                            .setDescription("select * from test_table2 where A = 'foo'")
                            .setViewCompiler(ignored -> null)
                            .build());
        }

        return builder.build();
    }
}
