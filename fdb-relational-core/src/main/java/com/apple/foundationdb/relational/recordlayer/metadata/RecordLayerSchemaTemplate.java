/*
 * RecordLayerSchemaTemplate.java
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

package com.apple.foundationdb.relational.recordlayer.metadata;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataProto;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.query.combinatorics.TopologicalSort;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.api.metadata.Index;
import com.apple.foundationdb.relational.api.metadata.InvokedRoutine;
import com.apple.foundationdb.relational.api.metadata.SchemaTemplate;
import com.apple.foundationdb.relational.api.metadata.StoredQuery;
import com.apple.foundationdb.relational.api.metadata.Table;
import com.apple.foundationdb.relational.api.metadata.View;
import com.apple.foundationdb.relational.api.metadata.Visitor;
import com.apple.foundationdb.relational.recordlayer.metadata.serde.FileDescriptorSerializer;
import com.apple.foundationdb.relational.recordlayer.metadata.serde.RecordMetadataDeserializer;
import com.apple.foundationdb.relational.recordlayer.metadata.serde.RecordMetadataSerializer;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.Multimap;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@API(API.Status.EXPERIMENTAL)
public final class RecordLayerSchemaTemplate implements SchemaTemplate {

    @Nonnull
    private final String name;

    @Nonnull
    private final Set<RecordLayerTable> tables;

    @Nonnull
    private final Map<String, Supplier<DataType.Named>> auxiliaryTypeSuppliers;

    @Nonnull
    private final Set<RecordLayerInvokedRoutine> invokedRoutines;

    @Nonnull
    private final Set<RecordLayerView> views;

    @Nonnull
    private final Set<RecordLayerSyntheticTable> syntheticTables;

    @Nonnull
    private final Set<RecordLayerStoredQuery> storedQueries;

    private final int version;

    private final boolean enableLongRows;

    private final boolean storeRowVersions;

    @Nonnull
    private final Supplier<RecordMetaData> metaDataSupplier;

    @Nonnull
    private final Supplier<Multimap<String, String>> tableIndexMappingSupplier;

    @Nonnull
    private final Supplier<Set<String>> indexesSupplier;

    @Nonnull
    private final Supplier<Collection<? extends InvokedRoutine>> temporaryInvokedRoutinesSupplier;

    @Nonnull
    private final Supplier<String> transactionBoundMetadataSupplier;

    private final boolean intermingleTables;

    private RecordLayerSchemaTemplate(@Nonnull final String name,
                                      @Nonnull final Set<RecordLayerTable> tables,
                                      @Nonnull final Map<String, Supplier<DataType.Named>> auxiliaryTypeSuppliers,
                                      @Nonnull final Set<RecordLayerInvokedRoutine> invokedRoutines,
                                      @Nonnull final Set<RecordLayerView> views,
                                      @Nonnull final Set<RecordLayerSyntheticTable> syntheticTables,
                                      @Nonnull final Set<RecordLayerStoredQuery> storedQueries,
                                      int version,
                                      boolean enableLongRows,
                                      boolean storeRowVersions,
                                      boolean intermingleTables) {
        this.name = name;
        this.tables = ImmutableSet.copyOf(tables);
        this.auxiliaryTypeSuppliers = auxiliaryTypeSuppliers;
        this.invokedRoutines = ImmutableSet.copyOf(invokedRoutines);
        this.views = ImmutableSet.copyOf(views);
        this.syntheticTables = ImmutableSet.copyOf(syntheticTables);
        this.storedQueries = ImmutableSet.copyOf(storedQueries);
        this.version = version;
        this.enableLongRows = enableLongRows;
        this.storeRowVersions = storeRowVersions;
        this.intermingleTables = intermingleTables;
        this.metaDataSupplier = Suppliers.memoize(this::buildRecordMetadata);
        this.tableIndexMappingSupplier = Suppliers.memoize(this::computeTableIndexMapping);
        this.indexesSupplier = Suppliers.memoize(this::computeIndexes);
        this.temporaryInvokedRoutinesSupplier = Suppliers.memoize(this::computeTemporaryInvokedRoutines);
        this.transactionBoundMetadataSupplier = Suppliers.memoize(this::computeTransactionBoundMetadata);
    }

    private RecordLayerSchemaTemplate(@Nonnull final String name,
                                      @Nonnull final Set<RecordLayerTable> tables,
                                      @Nonnull final Map<String, Supplier<DataType.Named>> auxiliaryTypeSuppliers,
                                      @Nonnull final Set<RecordLayerInvokedRoutine> invokedRoutines,
                                      @Nonnull final Set<RecordLayerView> views,
                                      @Nonnull final Set<RecordLayerSyntheticTable> syntheticTables,
                                      @Nonnull final Set<RecordLayerStoredQuery> storedQueries,
                                      int version,
                                      boolean enableLongRows,
                                      boolean storeRowVersions,
                                      boolean intermingleTables,
                                      @Nonnull final RecordMetaData cachedMetadata) {
        this.name = name;
        this.version = version;
        this.tables = ImmutableSet.copyOf(tables);
        this.auxiliaryTypeSuppliers = auxiliaryTypeSuppliers;
        this.invokedRoutines = ImmutableSet.copyOf(invokedRoutines);
        this.views = ImmutableSet.copyOf(views);
        this.syntheticTables = ImmutableSet.copyOf(syntheticTables);
        this.storedQueries = ImmutableSet.copyOf(storedQueries);
        this.enableLongRows = enableLongRows;
        this.storeRowVersions = storeRowVersions;
        this.intermingleTables = intermingleTables;
        this.metaDataSupplier = Suppliers.memoize(() -> cachedMetadata);
        this.tableIndexMappingSupplier = Suppliers.memoize(this::computeTableIndexMapping);
        this.indexesSupplier = Suppliers.memoize(this::computeIndexes);
        this.temporaryInvokedRoutinesSupplier = Suppliers.memoize(this::computeTemporaryInvokedRoutines);
        this.transactionBoundMetadataSupplier = Suppliers.memoize(this::computeTransactionBoundMetadata);
    }

    @Nonnull
    @Override
    public String getName() {
        return name;
    }

    @Override
    public int getVersion() {
        return version;
    }

    @Override
    public boolean isEnableLongRows() {
        return enableLongRows;
    }

    @Override
    public boolean isStoreRowVersions() {
        return storeRowVersions;
    }

    @VisibleForTesting
    public boolean isIntermingleTables() {
        return intermingleTables;
    }

    @Nonnull
    @Override
    public Set<RecordLayerTable> getTables() {
        return tables;
    }

    @Nonnull
    @Override
    public RecordLayerSchema generateSchema(@Nonnull String databaseId, @Nonnull String schemaName) {
        return new RecordLayerSchema(schemaName, databaseId, this);
    }

    @Nonnull
    public Descriptors.Descriptor getDescriptor(@Nonnull final String tableName) {
        return toRecordMetadata().getRecordType(tableName).getDescriptor();
    }

    @Nonnull
    private RecordMetaData buildRecordMetadata() {
        final var fileDescriptorProtoSerializer = new FileDescriptorSerializer();
        accept(fileDescriptorProtoSerializer);
        final Descriptors.FileDescriptor fileDescriptor;
        final var dependencies = new ArrayList<>(TypeRepository.DEPENDENCIES);
        dependencies.add(RecordMetaDataProto.getDescriptor());
        try {
            fileDescriptor = Descriptors.FileDescriptor.buildFrom(
                    fileDescriptorProtoSerializer.getFileBuilder().build(), dependencies.toArray(new Descriptors.FileDescriptor[0]));
        } catch (Descriptors.DescriptorValidationException e) {
            throw new RelationalException(ErrorCode.SCHEMA_TEMPLATE_SERIALIZATION_FAILURE, e).toUncheckedWrappedException();
        }
        final var recordMetadataSerializer = new RecordMetadataSerializer(fileDescriptor);
        accept(recordMetadataSerializer);
        return recordMetadataSerializer.getBuilder().build();
    }

    @Nonnull
    public RecordMetaData toRecordMetadata() {
        return metaDataSupplier.get();
    }

    /**
     * Deserializes given a {@link RecordMetaData} into a corresponding {@link RecordLayerSchemaTemplate} instance.
     *
     * @param metaData The serialized metadata.
     * @param templateName The name of the schema template.
     * @param version The version of the metadata.
     * @return A {@link RecordLayerSchemaTemplate} instance of the deserialized metadata.
     */
    @Nonnull
    public static RecordLayerSchemaTemplate fromRecordMetadata(@Nonnull final RecordMetaData metaData,
                                                               @Nonnull final String templateName,
                                                               int version) {
        final var deserializer = new RecordMetadataDeserializer(metaData);
        return deserializer.getSchemaTemplate(templateName, version);
    }

    /**
     * Retrieves a {@link Table} by looking up its name.
     *
     * @param tableName The name of the {@link Table}.
     * @return An {@link Optional} containing the {@link Table} if it is found, otherwise {@code Empty}.
     */
    @Nonnull
    @Override
    public Optional<Table> findTableByName(@Nonnull final String tableName) {
        for (final var table : getTables()) {
            if (table.getName().equals(tableName)) {
                return Optional.of(table);
            }
        }
        return Optional.empty();
    }

    @Nonnull
    private Multimap<String, String> computeTableIndexMapping() {
        final var result = ImmutableSetMultimap.<String, String>builder();
        for (final var table : getTables()) {
            for (final var index : table.getIndexes()) {
                result.put(table.getName(), index.getName());
            }
        }
        for (final var syntheticTable : getSyntheticTables()) {
            for (final var index : syntheticTable.getIndexes()) {
                for (final var tableName : syntheticTable.getUnderlyingTableNames()) {
                    result.put(tableName, index.getName());
                }
            }
        }
        return result.build();
    }

    /**
     * Returns a list of all table-scoped {@link Index}es in the schema template.
     *
     * @return a multi-map whose key is the {@link Table} name, and value(s) is the {@link Index}.
     */
    @Nonnull
    @Override
    public Multimap<String, String> getTableIndexMapping() {
        return tableIndexMappingSupplier.get();
    }

    @Nonnull
    private Set<String> computeIndexes() {
        final Set<String> result = new TreeSet<>();

        // TODO: There are few index types that we currently don't handle
        // Namely, universal and multi-type indexes. Once those are handled, we
        // should be able to replace this with logic that gets the indexes from the
        // schema template directly instead of converting it to meta-data.
        final RecordMetaData metaData = toRecordMetadata();
        metaData.getAllIndexes().stream()
                .map(com.apple.foundationdb.record.metadata.Index::getName)
                .forEach(result::add);

        return result;
    }

    @Nonnull
    @Override
    public Set<String> getIndexes() throws RelationalException {
        return indexesSupplier.get();
    }

    @Nonnull
    @Override
    public BitSet getIndexEntriesAsBitset(@Nonnull final Optional<Set<String>> indexNames) throws RelationalException {
        final var indexSet = getIndexes(); // sorted (50)
        final var result = new BitSet(indexSet.size());
        if (indexNames.isEmpty()) { // all indexes are readable.
            result.set(0, indexSet.size()); // set all to '1'.
            return result;
        }
        final Set<String> indexNamesToCheck = indexNames.get();
        final var allExists = indexSet.containsAll(indexNamesToCheck);
        if (!allExists) {
            final Set<String> missingIndexes = indexNamesToCheck.stream()
                    .filter(Predicate.not(indexSet::contains))
                    .collect(ImmutableSet.toImmutableSet());
            throw new RelationalException("could not find some of the provided index names ", ErrorCode.INVALID_SCHEMA_TEMPLATE)
                    .addContext("missingIndexes", missingIndexes);
        }
        int i = 0;
        for (final var index : indexSet) { // sorted
            if (indexNames.get().contains(index)) {
                result.set(i);
            }
            i++;
        }
        return result;
    }

    @Nonnull
    public Map<String, Supplier<DataType.Named>> getAuxiliaryTypeSuppliers() {
        return auxiliaryTypeSuppliers;
    }

    @Nonnull
    @Override
    public Set<RecordLayerInvokedRoutine> getInvokedRoutines() {
        return invokedRoutines;
    }

    @Nonnull
    @Override
    public Optional<? extends InvokedRoutine> findInvokedRoutineByName(@Nonnull final String routineName) {
        return invokedRoutines.stream().filter(routine -> routine.getName().equals(routineName)).findFirst();
    }

    @Nonnull
    @Override
    public Set<RecordLayerView> getViews() {
        return views;
    }

    /**
     * Returns the synthetic tables of this template, of any kind.
     *
     * @return the synthetic tables
     */
    @Nonnull
    @Override
    public Set<RecordLayerSyntheticTable> getSyntheticTables() {
        return syntheticTables;
    }

    /**
     * {@return the unnested synthetic tables of this template}
     */
    @VisibleForTesting
    @Nonnull
    public Set<RecordLayerUnnestedSyntheticTable> getUnnestedSyntheticTables() {
        return syntheticTables.stream()
                .filter(RecordLayerUnnestedSyntheticTable.class::isInstance)
                .map(RecordLayerUnnestedSyntheticTable.class::cast)
                .collect(ImmutableSet.toImmutableSet());
    }

    /**
     * Returns the joined synthetic record types of this template.
     *
     * @return the joined synthetic tables
     */
    @VisibleForTesting
    @Nonnull
    public Set<RecordLayerJoinedSyntheticTable> getJoinedSyntheticTables() {
        return syntheticTables.stream()
                .filter(RecordLayerJoinedSyntheticTable.class::isInstance)
                .map(RecordLayerJoinedSyntheticTable.class::cast)
                .collect(ImmutableSet.toImmutableSet());
    }

    @Nonnull
    @Override
    public Set<RecordLayerStoredQuery> getStoredQueries() {
        return storedQueries;
    }

    @Nonnull
    @Override
    public Optional<DataType> findTypeByName(@Nonnull final String typeName) {
        return findTableByName(typeName)
                .<DataType>map(Table::getDatatype)
                .or(() -> Optional.ofNullable(auxiliaryTypeSuppliers.get(typeName))
                        .map((supplier) -> (DataType)supplier.get()));
    }

    @Nonnull
    @Override
    public Optional<? extends StoredQuery> findStoredQueryByName(@Nonnull final String storedQueryName) {
        return storedQueries.stream().filter(query -> query.getName().equals(storedQueryName)).findFirst();
    }

    @Nonnull
    @Override
    public Optional<? extends View> findViewByName(@Nonnull final String viewName) {
        return views.stream().filter(view -> view.getName().equals(viewName)).findFirst();
    }

    @Nonnull
    private Collection<? extends InvokedRoutine> computeTemporaryInvokedRoutines() {
        return invokedRoutines.stream().filter(RecordLayerInvokedRoutine::isTemporary)
                .sorted(Comparator.comparing(RecordLayerInvokedRoutine::getNormalizedDescription)).collect(ImmutableList.toImmutableList());
    }

    @Nonnull
    @Override
    public Collection<? extends InvokedRoutine> getTemporaryInvokedRoutines() {
        return temporaryInvokedRoutinesSupplier.get();
    }

    @Nonnull
    private String computeTransactionBoundMetadata() {
        return getTemporaryInvokedRoutines().stream().map(InvokedRoutine::getNormalizedDescription)
                .collect(Collectors.joining("||"));
    }

    @Nonnull
    @Override
    public String getTransactionBoundMetadataAsString() {
        return transactionBoundMetadataSupplier.get();
    }

    @Nonnull
    @Override
    public <T extends SchemaTemplate> T unwrap(@Nonnull final Class<T> iface) throws RelationalException {
        return iface.cast(this);
    }

    @Override
    public void accept(@Nonnull final Visitor visitor) {
        visitor.startVisit(this);
        visitor.visit(this);
        for (final var table : getTables()) {
            table.accept(visitor);
        }
        for (final var auxiliaryType : auxiliaryTypeSuppliers.values()) {
            visitor.visit((DataType)auxiliaryType.get());
        }
        for (final var invokedRoutine : getInvokedRoutines()) {
            invokedRoutine.accept(visitor);
        }
        for (final var view : getViews()) {
            view.accept(visitor);
        }
        for (final var syntheticTable : syntheticTables) {
            syntheticTable.accept(visitor);
        }
        for (final var storedQuery : getStoredQueries()) {
            storedQuery.accept(visitor);
        }
        visitor.finishVisit(this);
    }

    public static final class Builder {
        private static final String TABLE_MISSING_RECORD_TYPE_PREFIX = "table '%s' primary key '%s' is missing record type prefix";
        private String name;

        private int version;

        private boolean enableLongRows;

        private boolean intermingleTables;

        private boolean storeRowVersions;

        @Nonnull
        private final Map<String, RecordLayerTable> tables;

        @Nonnull
        private final Map<String, Supplier<DataType.Named>> unresolvedAuxiliaryTypeSuppliers;

        @Nonnull
        private final Map<String, Supplier<DataType.Named>> resolvedAuxiliaryTypeSuppliers;

        @Nonnull
        private final Map<String, RecordLayerInvokedRoutine> invokedRoutines;

        @Nonnull
        private final Map<String, RecordLayerView> views;

        @Nonnull
        private final Map<String, RecordLayerSyntheticTable> syntheticTables;

        @Nonnull
        private final Map<String, RecordLayerStoredQuery> storedQueries;

        /**
         * The names of the synthetic tables by their fingerprint, each in registration order.
         */
        @Nonnull
        private final Map<RecordLayerSyntheticTable.Fingerprint<?>, List<String>> syntheticTableNamesByFingerprint;

        private RecordMetaData cachedMetadata;

        private Builder() {
            tables = new LinkedHashMap<>();
            unresolvedAuxiliaryTypeSuppliers = new LinkedHashMap<>();
            resolvedAuxiliaryTypeSuppliers = new LinkedHashMap<>();
            invokedRoutines = new LinkedHashMap<>();
            views = new LinkedHashMap<>();
            syntheticTables = new LinkedHashMap<>();
            syntheticTableNamesByFingerprint = new HashMap<>();
            storedQueries = new LinkedHashMap<>();
            // enable long rows is TRUE by default
            enableLongRows = true;
        }

        @Nonnull
        public Builder setName(String name) {
            this.name = name;
            return this;
        }

        @Nonnull
        public Builder setVersion(int version) {
            this.version = version;
            return this;
        }

        @Nonnull
        public Builder setEnableLongRows(boolean value) {
            this.enableLongRows = value;
            return this;
        }

        @Nonnull
        public Builder setIntermingleTables(boolean intermingleTables) {
            this.intermingleTables = intermingleTables;
            return this;
        }

        public boolean isIntermingleTables() {
            return intermingleTables;
        }

        @Nonnull
        public Builder setStoreRowVersions(boolean value) {
            this.storeRowVersions = value;
            return this;
        }

        @Nonnull
        public Builder addTable(@Nonnull RecordLayerTable table) {
            verifyNameIsNotUsed(table.getName());
            if (!intermingleTables) {
                Assert.thatUnchecked(Key.Expressions.recordType().isPrefixKey(table.getPrimaryKey()),
                        ErrorCode.INTERNAL_ERROR, TABLE_MISSING_RECORD_TYPE_PREFIX, table.getName(), table.getPrimaryKey());
            }
            tables.put(table.getName(), table);
            return this;
        }

        @Nonnull
        public Builder addTables(@Nonnull final Collection<RecordLayerTable> tables) {
            tables.forEach(this::addTable);
            return this;
        }

        @Nonnull
        public Builder addInvokedRoutine(@Nonnull final RecordLayerInvokedRoutine invokedRoutine) {
            verifyNameIsNotUsed(invokedRoutine.getName());
            invokedRoutines.put(invokedRoutine.getName(), invokedRoutine);
            return this;
        }

        @Nonnull
        public List<RecordLayerInvokedRoutine> getInvokedRoutines() {
            return ImmutableList.copyOf(invokedRoutines.values());
        }

        @Nonnull
        public Builder replaceInvokedRoutine(@Nonnull final RecordLayerInvokedRoutine invokedRoutine) {
            if (invokedRoutines.containsKey(invokedRoutine.getName())) {
                Assert.thatUnchecked(invokedRoutines.get(invokedRoutine.getName()).isTemporary(), ErrorCode.INVALID_FUNCTION_DEFINITION,
                        "attempt to replace non-temporary invoked routine!");
            }
            invokedRoutines.put(invokedRoutine.getName(), invokedRoutine);
            return this;
        }

        public Builder removeInvokedRoutine(@Nonnull final String invokedRoutineName) {
            if (!invokedRoutines.containsKey(invokedRoutineName)) {
                Assert.thatUnchecked(invokedRoutines.get(invokedRoutineName).isTemporary(), ErrorCode.UNDEFINED_FUNCTION,
                        "attempt to non-existent temporary invoked routine!");
            }
            invokedRoutines.remove(invokedRoutineName);
            return this;
        }

        @Nonnull
        public Builder addInvokedRoutines(@Nonnull final Collection<RecordLayerInvokedRoutine> invokedRoutines) {
            invokedRoutines.forEach(this::addInvokedRoutine);
            return this;
        }

        @Nonnull
        public Builder addView(@Nonnull final RecordLayerView view) {
            verifyNameIsNotUsed(view.getName());
            views.put(view.getName(), view);
            return this;
        }

        @Nonnull
        public Builder replaceView(@Nonnull final RecordLayerView view) {
            views.put(view.getName(), view);
            return this;
        }

        public Builder removeView(@Nonnull final String viewName) {
            Assert.thatUnchecked(views.containsKey(viewName), ErrorCode.UNDEFINED_TABLE,
                    "attempt to remove non-existent view!");
            views.remove(viewName);
            return this;
        }

        @Nonnull
        public Builder addSyntheticTable(@Nonnull final RecordLayerSyntheticTable table) {
            verifyNameIsNotUsed(table.getName());
            syntheticTables.put(table.getName(), table);
            syntheticTableNamesByFingerprint.computeIfAbsent(table.getFingerprint(), ignored -> new ArrayList<>())
                    .add(table.getName());
            return this;
        }

        /**
         * {@return the synthetic tables of the given fingerprint, in the order they were added} A definition reuses the
         * first of them producing the same synthetic records as the synthetic table it would add, which makes the table
         * reused the same for the same schema template.
         *
         * @param fingerprint the fingerprint of the synthetic table a definition would add
         * @param <T> the kind of synthetic table with that fingerprint
         */
        @Nonnull
        public <T extends RecordLayerSyntheticTable> List<T> getSyntheticTables(
                @Nonnull final RecordLayerSyntheticTable.Fingerprint<T> fingerprint) {
            return syntheticTableNamesByFingerprint.getOrDefault(fingerprint, List.of()).stream()
                    .map(name -> Assert.castUnchecked(syntheticTables.get(name), fingerprint.getTableClass()))
                    .collect(ImmutableList.toImmutableList());
        }

        /**
         * Defines an index on the table it names, which is either a stored table or a synthetic one.
         *
         * @param index the index
         * @return this builder
         */
        @Nonnull
        public Builder addIndex(@Nonnull final RecordLayerIndex index) {
            final var tableName = index.getTableName();
            final var table = tables.get(tableName);
            if (table != null) {
                tables.put(tableName, RecordLayerTable.Builder.from(table).addIndex(index).build());
                return this;
            }
            final var syntheticTable = syntheticTables.get(tableName);
            Assert.notNullUnchecked(syntheticTable, ErrorCode.UNDEFINED_TABLE, "could not find '%s'", tableName);
            syntheticTables.put(tableName, syntheticTable.withIndex(index));
            return this;
        }

        @Nonnull
        public Builder addSyntheticTables(@Nonnull final Collection<RecordLayerSyntheticTable> syntheticTables) {
            syntheticTables.forEach(this::addSyntheticTable);
            return this;
        }

        @Nonnull
        public Builder addViews(@Nonnull final Collection<RecordLayerView> views) {
            views.forEach(this::addView);
            return this;
        }

        @Nonnull
        public Builder addStoredQuery(@Nonnull final String name, @Nonnull final String storedQuery,
                                      @Nonnull final List<String> tempFunctions,
                                      @Nonnull final Map<String, String> parameters,
                                      @Nonnull final List<Map<String, StoredQuery.ParameterState>> preparedCases) {
            storedQueries.put(name, new RecordLayerStoredQuery(name, storedQuery, tempFunctions, parameters, preparedCases));
            return this;
        }

        @Nonnull
        public Builder addStoredQueries(@Nonnull final Collection<RecordLayerStoredQuery> storedQueries) {
            storedQueries.forEach(storedQuery -> this.storedQueries.put(storedQuery.getName(), storedQuery));
            return this;
        }

        /**
         * Adds an auxiliary type, an auxiliary type is a type that can be referenced later on in a table definition,
         * other auxiliary types or user defined functions. Any {@link DataType.Named} data type can be added as an
         * auxiliary type such as {@code enum}s and {@code struct}s.
         *
         * @param auxiliaryType The auxiliary {@link DataType} to add.
         * @return {@code this} {@link Builder}.
         */
        @Nonnull
        public Builder addAuxiliaryType(@Nonnull DataType.Named auxiliaryType) {
            verifyNameIsNotUsed(auxiliaryType.getName());
            if (((DataType)auxiliaryType).isResolved()) {
                resolvedAuxiliaryTypeSuppliers.put(auxiliaryType.getName(), () -> auxiliaryType);
            } else {
                unresolvedAuxiliaryTypeSuppliers.put(auxiliaryType.getName(), () -> auxiliaryType);
            }
            return this;
        }

        /**
         * Adds a collection auxiliary types, an auxiliary type is a type that can be referenced later on in a table
         * definition, other auxiliary types or user defined functions. Any {@link DataType.Named} data type can be
         * added as an auxiliary type such as {@code enum}s and {@code struct}s.
         *
         * @param auxiliaryTypes The auxiliary {@link DataType}s to add.
         * @return {@code this} {@link Builder}.
         */
        @Nonnull
        public Builder addAuxiliaryTypes(@Nonnull Collection<DataType.Named> auxiliaryTypes) {
            auxiliaryTypes.forEach(this::addAuxiliaryType);
            return this;
        }

        /**
         * Adds an auxiliary type via a supplier, which is only evaluated when the type is needed.
         *
         * <p>An auxiliary type is a type that can be referenced later on in a table definition, in other auxiliary
         * types, or in user defined functions. Prefer {@link #addAuxiliaryType(DataType.Named)} when the
         * {@link DataType.Named} instance already exists; use this method when instantiating the type is expensive
         * and the type may not have any references.
         *
         * <p>The provided supplier must return a resolved type, that is, {@link DataType#isResolved()} must
         * return {@code true} for the returned value. This is checked when the supplier is evaluated.
         * The returned type's name is expected to equal {@code auxiliaryTypeName}.
         *
         * <p>The supplier is evaluated at most once, and only when the type instance is needed:
         * <ul>
         *     <li>by {@link #findType(String)} on this builder, or by {@link RecordLayerSchemaTemplate#findTypeByName(String)}
         *         on the built schema template;</li>
         *     <li>by {@link RecordLayerSchemaTemplate#accept(Visitor)}, which visits every auxiliary type.
         *     <li>to resolve other table/auxiliry types during {@link #build()} which depend on this auxiliary type.</li>
         * </ul>
         *
         * @param auxiliaryTypeName The name to register the auxiliary type under.
         * @param auxiliaryTypeSupplier A supplier of a resolved {@link DataType.Named},
         *                              evaluated at most once as described above.
         * @return {@code this} {@link Builder}.
         */
        @Nonnull
        public Builder addResolvedAuxiliaryTypeSupplier(@Nonnull final String auxiliaryTypeName,
                                                        @Nonnull final Supplier<DataType.Named> auxiliaryTypeSupplier) {
            verifyNameIsNotUsed(auxiliaryTypeName);
            resolvedAuxiliaryTypeSuppliers.put(auxiliaryTypeName, Suppliers.memoize(() -> {
                final var type = auxiliaryTypeSupplier.get();
                Assert.thatUnchecked(((DataType)type).isResolved(),
                        ErrorCode.INVALID_SCHEMA_TEMPLATE,
                        () -> "expected auxiliary type with name '" + auxiliaryTypeName + "' to be resolved");
                return type;
            }));
            return this;
        }

        /**
         * Adds a collection of resolved auxiliary type suppliers, keyed by the names to register them under.
         *
         * <p>See {@link #addResolvedAuxiliaryTypeSupplier(String, Supplier)} for more details.
         *
         * @param resolvedAuxiliaryTypeSuppliersByName A map of resolved {@link DataType.Named} suppliers keyed by the
         *                                             names to register them under.
         * @return {@code this} {@link Builder}.
         */
        @Nonnull
        public Builder addResolvedAuxiliaryTypeSuppliers(@Nonnull final Map<String, Supplier<DataType.Named>> resolvedAuxiliaryTypeSuppliersByName) {
            resolvedAuxiliaryTypeSuppliersByName.forEach(this::addResolvedAuxiliaryTypeSupplier);
            return this;
        }

        @Nonnull
        public Builder setCachedMetadata(@Nonnull final RecordMetaData metadata) {
            this.cachedMetadata = metadata;
            return this;
        }

        @Nonnull
        public RecordLayerTable findTableByStorageName(@Nonnull final String storageName) {
            return tables.values().stream().filter(t -> t.getType().getStorageName().equals(storageName))
                    .findAny()
                    .orElseThrow(() -> Assert.failUnchecked(ErrorCode.UNDEFINED_TABLE, "could not find '" + storageName + "'"));
        }

        @Nonnull
        public RecordLayerTable extractTable(@Nonnull final String name) {
            Assert.thatUnchecked(tables.containsKey(name), ErrorCode.UNDEFINED_TABLE, "could not find '%s'", name);
            return tables.remove(name);
        }

        @Nonnull
        public Optional<DataType> findType(@Nonnull final String name) {
            // we should also check whether the name exists in _both_ databases.
            if (tables.containsKey(name)) {
                return Optional.of(tables.get(name).getDatatype());
            }

            return Optional.ofNullable(unresolvedAuxiliaryTypeSuppliers.get(name))
                    .or(() -> Optional.ofNullable(resolvedAuxiliaryTypeSuppliers.get(name)))
                            .map((supplier) -> (DataType)supplier.get());
        }

        @Nonnull
        public RecordLayerSchemaTemplate build() {
            Assert.thatUnchecked(!tables.isEmpty(), ErrorCode.INVALID_SCHEMA_TEMPLATE, "schema template contains no tables");
            // a synthetic table only exists for the indexes defined on it, so one without any is sort of orphan,
            // hence dropped.
            final var indexedSyntheticTables = syntheticTables.values().stream()
                    .filter(syntheticTable -> !syntheticTable.getIndexes().isEmpty())
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            // make sure all tables and auxiliary types are resolved
            boolean needsResolution = false;
            for (final var table : tables.values()) {
                if (!table.getDatatype().isResolved()) {
                    needsResolution = true;
                    break;
                }
            }

            needsResolution = needsResolution || !unresolvedAuxiliaryTypeSuppliers.isEmpty();

            // todo add resolution parts for the view as well.

            if (needsResolution) {
                resolveTypes();
            }

            if (cachedMetadata != null) {
                return new RecordLayerSchemaTemplate(name, new LinkedHashSet<>(tables.values()),
                        resolvedAuxiliaryTypeSuppliers,
                        new LinkedHashSet<>(invokedRoutines.values()),
                        new LinkedHashSet<>(views.values()),
                        indexedSyntheticTables,
                        new LinkedHashSet<>(storedQueries.values()),
                        version, enableLongRows, storeRowVersions, intermingleTables, cachedMetadata);
            } else {
                return new RecordLayerSchemaTemplate(name, new LinkedHashSet<>(tables.values()),
                        resolvedAuxiliaryTypeSuppliers,
                        new LinkedHashSet<>(invokedRoutines.values()),
                        new LinkedHashSet<>(views.values()),
                        indexedSyntheticTables,
                        new LinkedHashSet<>(storedQueries.values()),
                        version, enableLongRows, storeRowVersions, intermingleTables);
            }
        }

        private void resolveTypes() {
            // collect all named types from tables + auxiliary types.
            final var typesToResolveBuilder = ImmutableMap.<String, DataType.Named>builder();
            final var allTypesBuilder = ImmutableMap.<String, Supplier<DataType.Named>>builder();
            for (final var table : tables.values()) {
                final var dataType = table.getDatatype();
                allTypesBuilder.put(table.getName(), () -> dataType);
                if (!dataType.isResolved()) {
                    typesToResolveBuilder.put(table.getName(), table.getDatatype());
                }
            }

            for (final var auxiliaryType : unresolvedAuxiliaryTypeSuppliers.entrySet()) {
                allTypesBuilder.put(auxiliaryType.getKey(), auxiliaryType.getValue());
                typesToResolveBuilder.put(auxiliaryType.getKey(), auxiliaryType.getValue().get());
            }

            allTypesBuilder.putAll(resolvedAuxiliaryTypeSuppliers);

            final var allTypes = allTypesBuilder.build();
            final var typesToResolve = typesToResolveBuilder.build();

            // create dependency graph
            final var depsBuilder = ImmutableMap.<String, Set<String>>builder();
            for (final var typeToResolve : typesToResolve.entrySet()) {
                depsBuilder.put(typeToResolve.getKey(), getDependencies((DataType)(typeToResolve.getValue()), allTypes.keySet()));
            }

            final var deps = depsBuilder.build();

            // sort it
            final Optional<List<String>> sortedUnresolvedTypes = TopologicalSort.anyTopologicalOrderPermutation(
                    new HashSet<>(typesToResolve.keySet()),
                    id -> deps.getOrDefault(id, ImmutableSet.of()));
            Assert.thatUnchecked(sortedUnresolvedTypes.isPresent(), ErrorCode.INVALID_SCHEMA_TEMPLATE,
                    "Invalid cyclic dependency in the schema definition");

            // resolve types
            final Map<String, DataType.Named> resolvedTypes = new LinkedHashMap<>();
            for (final String unresolvedTypeName : sortedUnresolvedTypes.get()) {
                for (final String dependency : Objects.requireNonNull(deps.getOrDefault(unresolvedTypeName, ImmutableSet.of()))) {
                    // Make sure all the dependencies are in the resolved types map.
                    // If the dependency was already resolved when we began, then the allTypes supplier will provide
                    // a resolved dependency, so just return that.
                    // If the dependency was initially unresolved, then by virtue of walking this list in topological
                    // order, we will have already added the resolved version to the resolvedTypes map, so the
                    // computeIfAbsent lambda here will not run.
                    resolvedTypes.computeIfAbsent(dependency, dependencyName -> {
                        final var resolvedDependency = Objects.requireNonNull(allTypes.get(dependencyName)).get();
                        Assert.thatUnchecked(((DataType)resolvedDependency).isResolved(),
                                ErrorCode.INVALID_SCHEMA_TEMPLATE,
                                () -> "expected auxiliary type with name '" + dependencyName + "' to be resolved");
                        return resolvedDependency;
                    });
                }
                DataType.Named unresolvedType = Objects.requireNonNull(typesToResolve.get(unresolvedTypeName));
                final var typeToAdd = ((DataType)unresolvedType).resolve(resolvedTypes);
                if (typeToAdd instanceof final DataType.Named asNamed) {
                    resolvedTypes.put(asNamed.getName(), asNamed);
                }
            }

            // use the resolved types now to resolve tables
            final var resolvedTables = ImmutableMap.<String, RecordLayerTable>builder();
            for (final var table : tables.values()) {
                if (!table.getDatatype().isResolved()) {
                    final var tableResolvedDataType = (DataType.StructType)resolvedTypes.get(table.getDatatype().getName());
                    final var builder = RecordLayerTable.Builder
                            .from(tableResolvedDataType.withNullable(table.getDatatype().isNullable()))
                            .setPrimaryKey(table.getPrimaryKey())
                            .addIndexes(table.getIndexes())
                            .addGenerations(table.getGenerations());
                    resolvedTables.put(table.getName(), builder.build());
                } else {
                    resolvedTables.put(table.getName(), table);
                }
            }

            tables.clear();
            tables.putAll(resolvedTables.build());

            final var resolvedAuxiliaryTypes = ImmutableMap.<String, Supplier<DataType.Named>>builder();
            for (final var auxiliaryType : unresolvedAuxiliaryTypeSuppliers.entrySet()) {
                final var unresolvedDataType = (DataType) auxiliaryType.getValue().get();
                final var resolvedDataType = (DataType.Named)((DataType) resolvedTypes.get(auxiliaryType.getKey()))
                        .withNullable(unresolvedDataType.isNullable());
                resolvedAuxiliaryTypes.put(auxiliaryType.getKey(), () -> resolvedDataType);
            }

            unresolvedAuxiliaryTypeSuppliers.clear();
            resolvedAuxiliaryTypeSuppliers.putAll(resolvedAuxiliaryTypes.build());
        }

        private void verifyNameIsNotUsed(@Nonnull final String name) {
            Assert.thatUnchecked(!tables.containsKey(name), ErrorCode.INVALID_SCHEMA_TEMPLATE, () -> "table with name '" + name + "' already exists");
            Assert.thatUnchecked(!unresolvedAuxiliaryTypeSuppliers.containsKey(name) && !resolvedAuxiliaryTypeSuppliers.containsKey(name), ErrorCode.INVALID_SCHEMA_TEMPLATE, () -> "type with name '" + name + "' already exists");
            Assert.thatUnchecked(!invokedRoutines.containsKey(name), ErrorCode.INVALID_SCHEMA_TEMPLATE, () -> "routine with name '" + name + "' already exists");
            Assert.thatUnchecked(!views.containsKey(name), ErrorCode.INVALID_SCHEMA_TEMPLATE, () -> "view with name '" + name + "' already exists");
            Assert.thatUnchecked(!syntheticTables.containsKey(name), ErrorCode.INVALID_SCHEMA_TEMPLATE, () -> "synthetic table with name '" + name + "' already exists");
        }

        @Nonnull
        private static Set<String> getDependencies(@Nonnull final DataType dataType, @Nonnull final Set<String> types) {
            // TODO (yhatem) I think this doesn't work in case of recursive types.
            //               moreover, this does not work with inlined types, but this is ok since we don't support them anyway.
            return switch (dataType.getCode()) {
                case ARRAY -> getDependencies(((DataType.ArrayType)dataType).getElementType(), types);
                case STRUCT -> {
                    final ImmutableSet.Builder<String> mapBuilder = ImmutableSet.builder();
                    for (final var field : ((DataType.StructType)dataType).getFields()) {
                        final var fieldType = field.getType();
                        if (fieldType instanceof DataType.Named namedFieldType) {
                            final var depName = namedFieldType.getName();
                            Assert.thatUnchecked(types.contains(depName), ErrorCode.UNKNOWN_TYPE, "could not find type '%s'", depName);
                            mapBuilder.add(depName);
                        } else if (fieldType.getCode() == DataType.Code.ARRAY && ((DataType.ArrayType)fieldType).getElementType() instanceof DataType.Named namedElementType) {
                            final var depName = namedElementType.getName();
                            Assert.thatUnchecked(types.contains(depName), ErrorCode.UNKNOWN_TYPE, "could not find type '%s'", depName);
                            mapBuilder.add(depName);
                        }
                    }
                    yield mapBuilder.build();
                }
                case UNKNOWN -> {
                    final var typeName = ((DataType.UnresolvedType)dataType).getName();
                    Assert.thatUnchecked(types.contains(typeName), ErrorCode.UNKNOWN_TYPE, "could not find type '%s'", typeName);
                    yield Set.of(typeName);
                }
                default -> ImmutableSet.of();
            };
        }
    }

    @Nonnull
    public static Builder newBuilder() {
        return new Builder();
    }

    @Nonnull
    public Builder toBuilder() {
        return newBuilder()
                .setName(name)
                .setVersion(version)
                .setEnableLongRows(enableLongRows)
                .setIntermingleTables(intermingleTables)
                .addTables(getTables())
                .addSyntheticTables(getSyntheticTables())
                .addViews(getViews())
                .addInvokedRoutines(getInvokedRoutines())
                .addStoredQueries(getStoredQueries())
                .addResolvedAuxiliaryTypeSuppliers(getAuxiliaryTypeSuppliers());
    }
}
