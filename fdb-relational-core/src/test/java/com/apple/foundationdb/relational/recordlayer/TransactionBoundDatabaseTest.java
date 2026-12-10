/*
 * TransactionBoundDatabaseTest.java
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

package com.apple.foundationdb.relational.recordlayer;

import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecord;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.DirectoryLayerDirectory;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpace;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpaceDirectory;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpacePath;
import com.apple.foundationdb.relational.api.EmbeddedRelationalDriver;
import com.apple.foundationdb.relational.api.EmbeddedRelationalEngine;
import com.apple.foundationdb.relational.api.EmbeddedRelationalStruct;
import com.apple.foundationdb.relational.api.KeySet;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.RelationalPreparedStatement;
import com.apple.foundationdb.relational.api.RelationalResultSet;
import com.apple.foundationdb.relational.api.RelationalStatement;
import com.apple.foundationdb.relational.api.Transaction;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.SchemaTemplate;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.query.cache.NoOpMetricCollector;
import com.apple.foundationdb.relational.transactionbound.TransactionBoundEmbeddedRelationalEngine;
import com.apple.foundationdb.relational.utils.ConnectionUtils;
import com.apple.foundationdb.relational.utils.RelationalAssertions;
import com.apple.foundationdb.relational.utils.SimpleDatabaseRule;
import com.apple.foundationdb.relational.utils.TestSchemas;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.BooleanSource;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.net.URI;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class TransactionBoundDatabaseTest {

    private static final String SIMPLE_TYPE = "myType";
    private static final String SIMPLE_FIELD = "field";

    private static final KeySpace KEY_SPACE_FOR_COPY_TEST = new KeySpace(
            new DirectoryLayerDirectory("root", "transaction-bound-test")
                    .addSubdirectory(new KeySpaceDirectory("test", KeySpaceDirectory.KeyType.STRING)
                            .addSubdirectory(new KeySpaceDirectory("db", KeySpaceDirectory.KeyType.LONG)
                                    .addSubdirectory(new KeySpaceDirectory("schema1", KeySpaceDirectory.KeyType.NULL, null))
                                    .addSubdirectory(new KeySpaceDirectory("schema2", KeySpaceDirectory.KeyType.LONG, 1L)))));

    @RegisterExtension
    @Order(0)
    public static final RelationalExtension relational = new EmbeddedRelationalExtension();

    @RegisterExtension
    @Order(1)
    public final SimpleDatabaseRule dbRule = new SimpleDatabaseRule(TransactionBoundDatabaseTest.class, TestSchemas.restaurant());

    @RegisterExtension
    @Order(2)
    public final RelationalConnectionRule connRule = new RelationalConnectionRule(dbRule::getConnectionUri)
            .withOptions(Options.NONE)
            .withSchema("TEST_SCHEMA");

    @Test
    void simpleSelect() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();
        withTransactionBoundConnection(embeddedConnection, Options.NONE, (KeySpace) null, conn -> {
            try (RelationalStatement statement = conn.createStatement()) {
                var record = EmbeddedRelationalStruct.newBuilder()
                        .addLong("REST_NO", 42)
                        .addString("NAME", "FOO")
                        .build();
                statement.executeInsert("RESTAURANT", record);
            }

            try (RelationalStatement statement = conn.createStatement()) {
                try (RelationalResultSet resultSet = statement.executeScan("RESTAURANT", new KeySet(), Options.NONE)) {
                    Assertions.assertThat(resultSet.next()).isTrue();
                    Assertions.assertThat(resultSet.getString("NAME")).isEqualTo("FOO");
                    Assertions.assertThat(resultSet.getLong("REST_NO")).isEqualTo(42L);
                }
            }
        });
    }

    @Test
    void selectWithIncludedPlanCache() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();

        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            try (Transaction transaction = createRecordStoreAndRecordContextTransaction(embeddedConnection, context)) {

                // Then, once we have a transaction that contains both an FDBRecordStoreBase<Message> and an FDBRecordContext,
                // connect to a TransactionBoundDatabase
                TransactionBoundEmbeddedRelationalEngine engine = new TransactionBoundEmbeddedRelationalEngine(
                        Options.builder().withOption(Options.Name.PLAN_CACHE_PRIMARY_TIME_TO_LIVE_MILLIS, 10L).build());
                Assertions.assertThat(engine.getPlanCache()).isNotNull()
                        .extracting(planCache -> planCache.getStats().numEntries()).isEqualTo(0L);
                withTransactionBoundConnection(engine, transaction, context, conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        var record = EmbeddedRelationalStruct.newBuilder()
                                .addLong("REST_NO", 42)
                                .addString("NAME", "FOO")
                                .build();
                        statement.executeInsert("RESTAURANT", record);
                    }

                    try (RelationalStatement statement = conn.createStatement()) {
                        try (RelationalResultSet resultSet = statement.executeQuery("select * from RESTAURANT")) {
                            Assertions.assertThat(resultSet.next()).isTrue();
                            Assertions.assertThat(resultSet.getString("NAME")).isEqualTo("FOO");
                            Assertions.assertThat(resultSet.getLong("REST_NO")).isEqualTo(42L);
                        }
                    }
                });

                //we should have populated the plan cache;
                // Assertions.assertThat(engine.getPlanCache().getStats().numEntries()).isEqualTo(1L);
            }
        }
    }

    /**
     * A stored query warmed through the driver is found by the same query on a connection, without the plan cache.
     */
    @Test
    void planStoredQueriesWarmsPlanThatConnectionFinds() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();
        final String query = "SELECT * FROM RESTAURANT WHERE REST_NO > 10";
        final var schemaTemplate = (RecordLayerSchemaTemplate) getSchemaTemplate(embeddedConnection);
        final var warmUpTemplate = schemaTemplate.toBuilder()
                .addStoredQuery("BY_REST_NO", query, List.of(), Map.of(), List.of())
                .build();
        final var engine = new TransactionBoundEmbeddedRelationalEngine(Options.NONE);

        new EmbeddedRelationalDriver(engine).planStoredQueries(warmUpTemplate,
                getStore(embeddedConnection).getRecordMetaData(), NoOpMetricCollector.INSTANCE, Options.NONE);

        Assertions.assertThat(engine.getPlanCache().getStoredQueryPlans().getPlans(schemaTemplate.getName())).hasSize(1);

        final FDBStoreTimer timer;
        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            timer = context.getTimer();
            Assertions.assertThat(timer).isNotNull();
            try (Transaction transaction = createRecordStoreAndRecordContextTransaction(embeddedConnection, context)) {
                withTransactionBoundConnection(engine, transaction, context, conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        try (RelationalResultSet resultSet = statement.executeQuery(query)) {
                            Assertions.assertThat(resultSet.next()).isFalse();
                        }
                    }
                });
            }
        }
        Assertions.assertThat(timer.getCount(RelationalMetric.RelationalCount.PLAN_CACHE_SECONDARY_MISS)).isZero();
        Assertions.assertThat(timer.getCount(RelationalMetric.RelationalCount.PLAN_CACHE_TERTIARY_HIT)).isZero();
        Assertions.assertThat(timer.getCount(RelationalMetric.RelationalCount.STORED_QUERY_PLANS_HIT)).isEqualTo(1);
        Assertions.assertThat(engine.getPlanCache().getStats().getAllSecondaryKeys(schemaTemplate.getName())).isEmpty();
    }

    @Test
    void planStoredQueriesWithoutPlanCacheDoesNothing() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();
        final var schemaTemplate = (RecordLayerSchemaTemplate) getSchemaTemplate(embeddedConnection);
        final var warmUpTemplate = schemaTemplate.toBuilder()
                .addStoredQuery("BY_REST_NO", "SELECT * FROM RESTAURANT WHERE REST_NO > 10", List.of(), Map.of(),
                        List.of())
                .build();
        final var engine = new TransactionBoundEmbeddedRelationalEngine(
                Options.builder().withOption(Options.Name.PLAN_CACHE_PRIMARY_MAX_ENTRIES, 0).build());
        Assertions.assertThat(engine.getPlanCache()).isNull();

        new EmbeddedRelationalDriver(engine).planStoredQueries(warmUpTemplate,
                getStore(embeddedConnection).getRecordMetaData(), NoOpMetricCollector.INSTANCE, Options.NONE);
    }

    @Test
    void createTemporaryFunction() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();

        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            try (Transaction transaction = createRecordStoreAndRecordContextTransaction(embeddedConnection, context)) {
                withTransactionBoundConnection(transaction, context, conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        statement.executeUpdate("CREATE TEMPORARY FUNCTION REST_FUNC() ON COMMIT DROP FUNCTION AS SELECT * FROM RESTAURANT WHERE REST_NO > 1000");
                    }
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe()).isPresent();
                    final var routinesInBoundSchemaTemplates = transaction.getBoundSchemaTemplateMaybe().get().getInvokedRoutines();
                    Assertions.assertThat(routinesInBoundSchemaTemplates)
                            .hasSize(1)
                            .anyMatch(routine -> routine.getName().equals("REST_FUNC"));
                });
            }
        }
    }

    @Test
    void dropTemporaryFunction() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();

        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            try (Transaction transaction = createRecordStoreAndRecordContextTransaction(embeddedConnection, context)) {
                withTransactionBoundConnection(transaction, context, conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        statement.executeUpdate("CREATE TEMPORARY FUNCTION REST_FUNC() ON COMMIT DROP FUNCTION AS SELECT * FROM RESTAURANT WHERE REST_NO > 1000");
                    }
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe()).isPresent();
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe().get().getInvokedRoutines())
                            .hasSize(1)
                            .anyMatch(routine -> routine.getName().equals("REST_FUNC"));
                    try (RelationalStatement statement = conn.createStatement()) {
                        statement.executeUpdate("DROP TEMPORARY FUNCTION REST_FUNC");
                    }
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe()).isPresent();
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe().get().getInvokedRoutines())
                            .isEmpty();
                });
            }
        }
    }

    @Test
    void dropTemporaryIfExistFunction() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();

        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            try (Transaction transaction = createRecordStoreAndRecordContextTransaction(embeddedConnection, context)) {
                withTransactionBoundConnection(transaction, context, conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        statement.executeUpdate("CREATE TEMPORARY FUNCTION REST_FUNC() ON COMMIT DROP FUNCTION AS SELECT * FROM RESTAURANT WHERE REST_NO > 1000");
                    }
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe()).isPresent();
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe().get().getInvokedRoutines())
                            .hasSize(1)
                            .anyMatch(routine -> routine.getName().equals("REST_FUNC"));
                    try (RelationalStatement statement = conn.createStatement()) {
                        statement.executeUpdate("DROP TEMPORARY FUNCTION IF EXISTS REST_FUNC");
                    }
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe()).isPresent();
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe().get().getInvokedRoutines())
                            .isEmpty();
                    try (RelationalStatement statement = conn.createStatement()) {
                        statement.executeUpdate("DROP TEMPORARY FUNCTION IF EXISTS DOES_NOT_EXISTS");
                    }
                });
            }
        }
    }

    @Test
    void unsetTransactionBoundSchemaTemplate() throws RelationalException, SQLException {
        final var embeddedConnection = connRule.getUnderlyingEmbeddedConnection();

        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            try (Transaction transaction = createRecordStoreAndRecordContextTransaction(embeddedConnection, context)) {
                withTransactionBoundConnection(transaction, context, conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        statement.executeUpdate("CREATE TEMPORARY FUNCTION REST_FUNC() ON COMMIT DROP FUNCTION AS SELECT * FROM RESTAURANT WHERE REST_NO > 1000");
                    }
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe()).isPresent();
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe().get().getInvokedRoutines())
                            .hasSize(1)
                            .anyMatch(routine -> routine.getName().equals("REST_FUNC"));
                    transaction.unsetBoundSchemaTemplate();
                    Assertions.assertThat(transaction.getBoundSchemaTemplateMaybe()).isEmpty();
                });
            }
        }
    }

    @Test
    void copyExportImport() throws RelationalException, SQLException {
        final EmbeddedRelationalConnection embeddedConnection = connRule.getUnderlyingEmbeddedConnection();
        final KeySpacePath sourcePath = KEY_SPACE_FOR_COPY_TEST.path("root")
                .add("test", UUID.randomUUID().toString())
                .add("db", 17L);
        final URI sourceUri = KeySpaceUtils.pathToUri(sourcePath);
        final KeySpacePath destPath = KEY_SPACE_FOR_COPY_TEST.path("root")
                .add("test", UUID.randomUUID().toString())
                .add("db", 23L);
        final URI destUri = KeySpaceUtils.pathToUri(destPath);

        Map<Tuple, Tuple> schema1Data = Map.of(
                Tuple.from(1), Tuple.from("First"),
                Tuple.from(2), Tuple.from("Second")
        );
        Map<Tuple, Tuple> schema2Data = Map.of(
                Tuple.from(3), Tuple.from("Alpha"),
                Tuple.from("X"), Tuple.from("Beta")
        );
        final KeySpacePath sourcePath1 = sourcePath.add("schema1");
        writeDataToPath(embeddedConnection, sourcePath1, schema1Data);
        final KeySpacePath sourcePath2 = sourcePath.add("schema2");
        writeDataToPath(embeddedConnection, sourcePath2, schema2Data);

        Assertions.assertThat(getDataInPath(embeddedConnection, sourcePath1)).isEqualTo(schema1Data);
        Assertions.assertThat(getDataInPath(embeddedConnection, sourcePath2)).isEqualTo(schema2Data);

        // export the data
        final List<byte[]> data = exportDataWithCopy(embeddedConnection, sourceUri, destUri);
        Assertions.assertThat(data).hasSizeGreaterThanOrEqualTo(2);

        importDataWithCopy(embeddedConnection, destUri, data, KEY_SPACE_FOR_COPY_TEST);

        Assertions.assertThat(getDataInPath(embeddedConnection, destPath.add("schema1"))).isEqualTo(schema1Data);
        Assertions.assertThat(getDataInPath(embeddedConnection, destPath.add("schema2"))).isEqualTo(schema2Data);
    }

    @ParameterizedTest
    @BooleanSource("onExport")
    void copyWithNullKeySpace(boolean onExport) throws SQLException, RelationalException {
        final KeySpacePath sourcePath = KEY_SPACE_FOR_COPY_TEST.path("root")
                .add("test", UUID.randomUUID().toString())
                .add("db", 17L);
        final URI sourceUri = KeySpaceUtils.pathToUri(sourcePath);
        final KeySpacePath destPath = KEY_SPACE_FOR_COPY_TEST.path("root")
                .add("test", UUID.randomUUID().toString())
                .add("db", 23L);
        final URI destUri = KeySpaceUtils.pathToUri(destPath);

        final EmbeddedRelationalConnection embeddedConnection = connRule.getUnderlyingEmbeddedConnection();
        List<byte[]> data = new ArrayList<>();
        withTransactionBoundConnection(embeddedConnection, Options.NONE,
                onExport ? null : KEY_SPACE_FOR_COPY_TEST, conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        final ConnectionUtils.SQLFunction<RelationalStatement, RelationalResultSet> export =
                                stmt -> stmt.executeQuery("COPY \"" + sourceUri + "\" PRESERVE INCARNATION");
                        if (onExport) {
                            RelationalAssertions.assertThrowsSqlException(() -> export.apply(statement))
                                    .hasErrorCode(ErrorCode.UNSUPPORTED_OPERATION);
                        } else {
                            data.addAll(getExportedData(export.apply(statement)));
                        }
                    }
                });
        if (!onExport) {
            RelationalAssertions.assertThrowsSqlException(
                    () -> importDataWithCopy(embeddedConnection, destUri, data, null))
                    .hasErrorCode(ErrorCode.UNSUPPORTED_OPERATION);
        }
    }

    @Test
    void copyMultipleStores() throws RelationalException, SQLException, Descriptors.DescriptorValidationException {
        final EmbeddedRelationalConnection embeddedConnection = connRule.getUnderlyingEmbeddedConnection();
        final KeySpacePath sourcePath = KEY_SPACE_FOR_COPY_TEST.path("root")
                .add("test", UUID.randomUUID().toString())
                .add("db", 17L);
        final URI sourceUri = KeySpaceUtils.pathToUri(sourcePath);
        final KeySpacePath destPath = KEY_SPACE_FOR_COPY_TEST.path("root")
                .add("test", UUID.randomUUID().toString())
                .add("db", 23L);
        final URI destUri = KeySpaceUtils.pathToUri(destPath);

        final KeySpacePath sourcePath1 = sourcePath.add("schema1");
        final RecordMetaData metadata = simpleMetaData();
        withStore(embeddedConnection, sourcePath1, metadata,
                store -> {
                    saveSimpleRecord(store, "First");
                    saveSimpleRecord(store, "Second");
                }, true);
        final KeySpacePath sourcePath2 = sourcePath.add("schema2");
        withStore(embeddedConnection, sourcePath2, metadata, store1 -> {
            saveSimpleRecord(store1, "Alpha");
            saveSimpleRecord(store1, "Beta");
        }, true);
        // export the data
        final List<byte[]> data = exportDataWithCopy(embeddedConnection, sourceUri, destUri);
        Assertions.assertThat(data).hasSizeGreaterThanOrEqualTo(2);

        importDataWithCopy(embeddedConnection, destUri, data, KEY_SPACE_FOR_COPY_TEST);

        withStore(embeddedConnection, destPath.add("schema1"), metadata,
                store -> {
                    assertSimpleRecordExists(store, "First");
                    assertSimpleRecordExists(store, "Second");
                }, false);

        withStore(embeddedConnection, destPath.add("schema2"), metadata,
                store -> {
                    assertSimpleRecordExists(store, "Alpha");
                    assertSimpleRecordExists(store, "Beta");
                }, false);
    }

    private static void withStore(final EmbeddedRelationalConnection embeddedConnection,
                                  final KeySpacePath path,
                                  final RecordMetaData metadata,
                                  final Consumer<FDBRecordStore> action,
                                  final boolean newStore) throws RelationalException {
        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            final FDBRecordStore.Builder storeBuilder = FDBRecordStore.newBuilder()
                    .setKeySpacePath(path)
                    .setMetaDataProvider(() -> metadata)
                    .setContext(context);
            final FDBRecordStore store = newStore ? storeBuilder.create() : storeBuilder.open();
            action.accept(store);
            context.commit();
        }
    }


    private void assertSimpleRecordExists(final FDBRecordStore store, final String field) {
        final FDBStoredRecord<Message> rec = store.loadRecord(Tuple.from(field));
        Assertions.assertThat(rec).isNotNull();
        final Message message = rec.getRecord();
        final Descriptors.Descriptor type = getSimpleType(store);
        Assertions.assertThat(message.getField(getSimpleField(type))).isEqualTo(field);
    }

    private static Descriptors.FieldDescriptor getSimpleField(final Descriptors.Descriptor type) {
        return type.findFieldByName(SIMPLE_FIELD);
    }

    private static Descriptors.Descriptor getSimpleType(final FDBRecordStore store) {
        return store.getRecordMetaData().getRecordsDescriptor().findMessageTypeByName(SIMPLE_TYPE);
    }

    private static void saveSimpleRecord(final FDBRecordStore store, final String value) {
        final Descriptors.Descriptor type = getSimpleType(store);
        store.saveRecord(DynamicMessage.newBuilder(type)
                .setField(getSimpleField(type), value).build());
    }

    @Nonnull
    private static RecordMetaData simpleMetaData() throws Descriptors.DescriptorValidationException {
        final DescriptorProtos.FileDescriptorProto.Builder protoBuilder = DescriptorProtos.FileDescriptorProto.newBuilder();
        protoBuilder.addMessageTypeBuilder()
                .setName(SIMPLE_TYPE)
                .addField(protoField(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING, SIMPLE_FIELD, 1));
        protoBuilder.addMessageTypeBuilder()
                .setName("RecordTypeUnion")
                .addField(protoField(SIMPLE_TYPE, "_myType", 1));
        final Descriptors.FileDescriptor fileDescriptor = Descriptors.FileDescriptor.buildFrom(protoBuilder.build(), new Descriptors.FileDescriptor[0]);
        final RecordMetaDataBuilder recordMetaDataBuilder = RecordMetaData.newBuilder().setRecords(fileDescriptor);
        recordMetaDataBuilder.getRecordType(SIMPLE_TYPE)
                .setPrimaryKey(Key.Expressions.field(SIMPLE_FIELD));
        return recordMetaDataBuilder.build();
    }

    private static DescriptorProtos.FieldDescriptorProto protoField(DescriptorProtos.FieldDescriptorProto.Type type, String name, int number) {
        return DescriptorProtos.FieldDescriptorProto.newBuilder()
                .setNumber(number)
                .setName(name)
                .setType(type)
                .build();
    }

    private static DescriptorProtos.FieldDescriptorProto protoField(String typeName, String name, int number) {
        return DescriptorProtos.FieldDescriptorProto.newBuilder()
                .setNumber(number)
                .setName(name)
                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                .setTypeName(typeName)
                .build();
    }

    private void importDataWithCopy(final EmbeddedRelationalConnection embeddedConnection,
                                    final URI destUri,
                                    final List<byte[]> data,
                                    @Nullable final KeySpace keySpace) throws RelationalException, SQLException {
        withTransactionBoundConnection(embeddedConnection, Options.NONE, keySpace, conn -> {
            try (RelationalPreparedStatement stmt = conn.prepareStatement("COPY \"" + destUri + "\" FROM ?")) {
                stmt.setObject(1, data);
                final RelationalResultSet relationalResultSet = stmt.executeQuery();
                Assertions.assertThat(relationalResultSet.next()).isTrue();
                Assertions.assertThat(relationalResultSet.getInt(1)).isEqualTo(data.size());
                Assertions.assertThat(relationalResultSet.next()).isFalse();
            }
        });
    }

    @Nonnull
    private List<byte[]> exportDataWithCopy(final EmbeddedRelationalConnection embeddedConnection, final URI sourceUri,
                                            final URI destUri) throws RelationalException, SQLException {
        List<byte[]> data = new ArrayList<>();
        withTransactionBoundConnection(embeddedConnection, Options.NONE, KEY_SPACE_FOR_COPY_TEST,
                conn -> {
                    try (RelationalStatement statement = conn.createStatement()) {
                        final RelationalResultSet resultSet = statement.executeQuery("COPY \"" + sourceUri + "\" PRESERVE INCARNATION");
                        data.addAll(getExportedData(resultSet));
                    }
                    // sanity check that the destination is already empty
                    try (RelationalStatement statement = conn.createStatement()) {
                        final RelationalResultSet resultSet = statement.executeQuery("COPY \"" + destUri + "\" PRESERVE INCARNATION");
                        Assertions.assertThat(resultSet.next()).isFalse();
                    }
                });
        return data;
    }

    @Nonnull
    private static List<byte[]> getExportedData(final RelationalResultSet resultSet) throws SQLException {
        List<byte[]> data = new ArrayList<>();
        while (resultSet.next()) {
            data.add(resultSet.getBytes(1));
        }
        return data;
    }

    private void writeDataToPath(final EmbeddedRelationalConnection embeddedConnection,
                                 final KeySpacePath path,
                                 final Map<Tuple, Tuple> data) throws RelationalException {
        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            final Subspace subspace = path.toSubspace(context);
            data.forEach((key, value) -> {
                context.ensureActive().set(subspace.pack(key), value.pack());
            });
            context.commit();
        }
    }

    private static Map<Tuple, Tuple> getDataInPath(final EmbeddedRelationalConnection embeddedConnection,
                                                   final KeySpacePath path) throws RelationalException {
        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            return context.ensureActive().getRange(path.toSubspace(context).range()).asList().join()
                    .stream().collect(Collectors.toMap(
                            keyValue -> path.toSubspace(context).unpack(keyValue.getKey()),
                            keyValue -> Tuple.fromBytes(keyValue.getValue())));
        }
    }

    private void withTransactionBoundConnection(@Nonnull final EmbeddedRelationalConnection embeddedConnection,
                                                @Nonnull final Options engineOptions,
                                                @Nullable final KeySpace keySpace,
                                                @Nonnull final ConnectionUtils.SQLConsumer<RelationalConnection> action)
            throws RelationalException, SQLException {
        try (FDBRecordContext context = createNewContext(embeddedConnection)) {
            try (Transaction transaction = createRecordStoreAndRecordContextTransaction(embeddedConnection, context)) {
                EmbeddedRelationalEngine engine = new TransactionBoundEmbeddedRelationalEngine(engineOptions, keySpace);
                withTransactionBoundConnection(engine, transaction, context, action);
            }
        }
    }

    private Transaction createRecordStoreAndRecordContextTransaction(@Nonnull final EmbeddedRelationalConnection embeddedConnection,
                                                                     @Nonnull final FDBRecordContext context) throws SQLException, RelationalException {
        final FDBRecordStore store = getStore(embeddedConnection);
        final SchemaTemplate schemaTemplate = getSchemaTemplate(embeddedConnection);
        final FDBRecordStore newStore = store.asBuilder().setContext(context).open();
        return new RecordStoreAndRecordContextTransaction(newStore, context, schemaTemplate);
    }

    private void withTransactionBoundConnection(@Nonnull final Transaction transaction,
                                                @Nonnull final FDBRecordContext context,
                                                @Nonnull final ConnectionUtils.SQLConsumer<RelationalConnection> action) throws SQLException, RelationalException {
        withTransactionBoundConnection(new TransactionBoundEmbeddedRelationalEngine(), transaction, context, action);
    }

    private void withTransactionBoundConnection(@Nonnull final EmbeddedRelationalEngine engine,
                                                @Nonnull final Transaction transaction,
                                                @Nonnull final FDBRecordContext context,
                                                @Nonnull final ConnectionUtils.SQLConsumer<RelationalConnection> action) throws SQLException, RelationalException {
        EmbeddedRelationalDriver driver = new EmbeddedRelationalDriver(engine);
        try (RelationalConnection conn = driver.connect(dbRule.getConnectionUri(), transaction, Options.NONE)) {
            conn.setSchema("TEST_SCHEMA");
            action.accept(conn);
            // Closing the connection will close the underlying transaction. This seems at odds with the spirit
            // of RecordStoreAndRecordContextTransaction
            context.commit();
        }
    }

    static FDBRecordStore getStore(EmbeddedRelationalConnection connection) throws RelationalException, SQLException {
        connection.setAutoCommit(false);
        connection.createNewTransaction();
        RecordLayerSchema schema = connection.getRecordLayerDatabase().loadSchema("TEST_SCHEMA");
        final var store = schema.loadStore().unwrap(FDBRecordStore.class);
        connection.rollback();
        connection.setAutoCommit(true);
        return store;
    }

    static SchemaTemplate getSchemaTemplate(EmbeddedRelationalConnection connection) throws RelationalException, SQLException {
        connection.setAutoCommit(false);
        connection.createNewTransaction();
        final var schemaTemplate = connection.getSchemaTemplate();
        connection.rollback();
        connection.setAutoCommit(true);
        return schemaTemplate;
    }

    static FDBRecordContext createNewContext(@Nonnull EmbeddedRelationalConnection connection) throws RelationalException {
        return connection.getRecordLayerDatabase().getTransactionManager().createTransaction(Options.NONE).unwrap(FDBRecordContext.class);
    }
}
