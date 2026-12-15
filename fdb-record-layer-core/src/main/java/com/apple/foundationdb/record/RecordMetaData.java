/*
 * RecordMetaData.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2018 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.FormerIndex;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.MetaDataException;
import com.apple.foundationdb.record.metadata.RecordType;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.metadata.UnnestedRecordType;
import com.apple.foundationdb.record.metadata.View;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.metadata.expressions.LiteralKeyExpression;
import com.apple.foundationdb.record.query.combinatorics.PartiallyOrderedSet;
import com.apple.foundationdb.record.query.plan.cascades.UserDefinedFunction;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordPlanner;
import com.apple.foundationdb.record.util.MapUtils;
import com.apple.foundationdb.record.util.ProtoUtils;
import com.google.common.base.Suppliers;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Meta-data for Record Layer record stores.
 *
 * <p>Records are represented using Protobuf {@link com.google.protobuf.Message}s.
 * Each message {@link com.google.protobuf.Descriptors.Descriptor} corresponds to a {@link RecordType}.
 * All message types in the database come from a single {@link com.google.protobuf.Descriptors.FileDescriptor}.
 * The Protobuf file must also define a union message type (conventionally named {@code RecordTypeUnion}) with fields for
 * each of the possible record types.
 * When serializing, the record is put in the corresponding field and the whole saved as a byte string.
 * Then when deserializing, the returned record can be of any of the allowed types.
 *
 * <p>Meta-data can also define any number of secondary {@link Index}es for record types.
 *
 * @see RecordMetaDataBuilder
 */
@API(API.Status.UNSTABLE)
public class RecordMetaData implements RecordMetaDataProvider {
    @Nonnull
    private final Descriptors.FileDescriptor recordsDescriptor;
    @Nonnull
    private final Descriptors.Descriptor unionDescriptor;
    @Nonnull
    private final Map<Descriptors.Descriptor, Descriptors.FieldDescriptor> unionFields;
    @Nonnull
    private final Map<String, RecordType> recordTypes;
    @Nonnull
    private final Map<String, SyntheticRecordType<?>> syntheticRecordTypes;
    @Nonnull
    private final Map<Object, SyntheticRecordType<?>> recordTypeKeyToSyntheticTypeMap;
    @Nonnull
    private final PartiallyOrderedSet<String> syntheticRecordTypeDependencies;
    @Nonnull
    private final Supplier<Set<Descriptors.GenericDescriptor>> nonRecordTypeDescriptorsSupplier;
    @Nonnull
    private final Map<String, UserDefinedFunction> userDefinedFunctionMap;
    @Nonnull
    private final Map<String, View> viewMap;
    @Nonnull
    private final Map<String, StoredQuery> storedQueries;
    @Nonnull
    private final Map<String, Index> indexes;
    @Nonnull
    private final Map<String, Index> universalIndexes;
    @Nonnull
    private final List<FormerIndex> formerIndexes;
    private final boolean splitLongRecords;
    private final boolean storeRecordVersions;
    private final int version;
    private final long subspaceKeyCounter;
    private final boolean usesSubspaceKeyCounter;
    @Nullable
    private final KeyExpression recordCountKey;
    private final boolean usesLocalRecordsDescriptor;
    private final Map<Index, Collection<RecordType>> recordTypesForIndex;

    static final Descriptors.FileDescriptor[] defaultExcludedProtoDependencies = {
            RecordMetaDataProto.getDescriptor(), RecordMetaDataOptionsProto.getDescriptor(), TupleFieldsProto.getDescriptor()
    };

    protected RecordMetaData(@Nonnull RecordMetaData orig) {
        this(orig.getRecordsDescriptor(),
                orig.getUnionDescriptor(),
                Collections.unmodifiableMap(orig.unionFields),
                Collections.unmodifiableMap(orig.recordTypes),
                Collections.unmodifiableMap(orig.syntheticRecordTypes),
                Collections.unmodifiableMap(orig.recordTypeKeyToSyntheticTypeMap),
                orig.syntheticRecordTypeDependencies,
                Collections.unmodifiableMap(orig.indexes),
                Collections.unmodifiableMap(orig.universalIndexes),
                Collections.unmodifiableList(orig.formerIndexes),
                Collections.unmodifiableMap(orig.userDefinedFunctionMap),
                Collections.unmodifiableMap(orig.viewMap),
                Collections.unmodifiableMap(orig.storedQueries),
                orig.splitLongRecords,
                orig.storeRecordVersions,
                orig.version,
                orig.subspaceKeyCounter,
                orig.usesSubspaceKeyCounter,
                orig.recordCountKey,
                orig.usesLocalRecordsDescriptor);
    }

    @SuppressWarnings("squid:S00107") // There is a Builder.
    protected RecordMetaData(@Nonnull Descriptors.FileDescriptor recordsDescriptor,
                             @Nonnull Descriptors.Descriptor unionDescriptor,
                             @Nonnull Map<Descriptors.Descriptor, Descriptors.FieldDescriptor> unionFields,
                             @Nonnull Map<String, RecordType> recordTypes,
                             @Nonnull Map<String, SyntheticRecordType<?>> syntheticRecordTypes,
                             @Nonnull Map<Object, SyntheticRecordType<?>> recordTypeKeyToSyntheticTypeMap,
                             @Nonnull PartiallyOrderedSet<String> syntheticRecordTypeDependencies,
                             @Nonnull Map<String, Index> indexes,
                             @Nonnull Map<String, Index> universalIndexes,
                             @Nonnull List<FormerIndex> formerIndexes,
                             @Nonnull Map<String, UserDefinedFunction> userDefinedFunctionMap,
                             @Nonnull Map<String, View> viewMap,
                             @Nonnull Map<String, StoredQuery> storedQueries,
                             boolean splitLongRecords,
                             boolean storeRecordVersions,
                             int version,
                             long subspaceKeyCounter,
                             boolean usesSubspaceKeyCounter,
                             @Nullable KeyExpression recordCountKey,
                             boolean usesLocalRecordsDescriptor) {
        this.recordsDescriptor = recordsDescriptor;
        this.unionDescriptor = unionDescriptor;
        this.unionFields = unionFields;
        this.recordTypes = recordTypes;
        this.syntheticRecordTypes = syntheticRecordTypes;
        this.recordTypeKeyToSyntheticTypeMap = recordTypeKeyToSyntheticTypeMap;
        this.syntheticRecordTypeDependencies = syntheticRecordTypeDependencies;
        this.indexes = indexes;
        this.universalIndexes = universalIndexes;
        this.formerIndexes = formerIndexes;
        this.nonRecordTypeDescriptorsSupplier = Suppliers.memoize(() -> computeNonRecordTypeDescriptorsMap(unionDescriptor, unionFields));
        this.userDefinedFunctionMap = userDefinedFunctionMap;
        this.viewMap = viewMap;
        this.storedQueries = storedQueries;
        this.splitLongRecords = splitLongRecords;
        this.storeRecordVersions = storeRecordVersions;
        this.version = version;
        this.subspaceKeyCounter = subspaceKeyCounter;
        this.usesSubspaceKeyCounter = usesSubspaceKeyCounter;
        this.recordCountKey = recordCountKey;
        this.usesLocalRecordsDescriptor = usesLocalRecordsDescriptor;
        this.recordTypesForIndex = new ConcurrentHashMap<>();
    }

    @Nonnull
    private static Set<Descriptors.GenericDescriptor> computeNonRecordTypeDescriptorsMap(
            @Nonnull Descriptors.Descriptor unionDescriptor,
            @Nonnull Map<Descriptors.Descriptor, Descriptors.FieldDescriptor> unionFields) {
        return ProtoUtils.getTypeDescriptorsInFile(
                unionDescriptor.getFile(),
                ImmutableSet.copyOf(defaultExcludedProtoDependencies),
                Sets.union(ImmutableSet.of(unionDescriptor), unionFields.keySet()));
    }

    /**
     * Creates an instance of {@link RecordMetaDataBuilder}.
     *
     * @return a new builder
     */
    @Nonnull
    public static RecordMetaDataBuilder newBuilder() {
        return new RecordMetaDataBuilder();
    }

    @Nonnull
    public Descriptors.FileDescriptor getRecordsDescriptor() {
        return recordsDescriptor;
    }

    @Nonnull
    public Descriptors.Descriptor getUnionDescriptor() {
        return unionDescriptor;
    }

    @Nonnull
    public Descriptors.FieldDescriptor getUnionFieldForRecordType(@Nonnull RecordType recordType) {
        final Descriptors.FieldDescriptor unionField = unionFields.get(recordType.getDescriptor());
        if (unionField == null) {
            throw new MetaDataException("Record type " + recordType.getName() + " is not in the union");
        }
        return unionField;
    }

    @Nonnull
    public Map<String, RecordType> getRecordTypes() {
        return recordTypes;
    }

    @Nonnull
    public RecordType getRecordType(@Nonnull String name) {
        RecordType recordType = recordTypes.get(name);
        if (recordType == null) {
            throw unknownTypeException(name);
        }
        return recordType;
    }

    @Nonnull
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public RecordType getRecordTypeForDescriptor(@Nonnull Descriptors.Descriptor descriptor) {
        RecordType recordType = getRecordType(descriptor.getName());
        if (recordType.getDescriptor() != descriptor) {
            throw new MetaDataException("descriptor did not match record type");
        }
        return recordType;
    }

    /**
     * Get the record type that uses the given record type key.
     *
     * @param recordTypeKey the key used as a prefix for some record type
     * @return the record type
     * @throws MetaDataException if the given key does not correspond to any record type
     */
    @Nonnull
    public RecordType getRecordTypeFromRecordTypeKey(@Nonnull Object recordTypeKey) {
        for (RecordType recordType : recordTypes.values()) {
            if (recordType.getRecordTypeKey().equals(recordTypeKey)) {
                return recordType;
            }
        }
        throw new MetaDataException("Unknown record type key " + recordTypeKey);
    }

    @Nonnull
    @API(API.Status.EXPERIMENTAL)
    @SuppressWarnings("squid:S1452")
    public Map<String, SyntheticRecordType<?>> getSyntheticRecordTypes() {
        return syntheticRecordTypes;
    }

    @Nonnull
    @API(API.Status.EXPERIMENTAL)
    @SuppressWarnings("squid:S1452")
    public SyntheticRecordType<?> getSyntheticRecordType(@Nonnull String name) {
        SyntheticRecordType<?> recordType = syntheticRecordTypes.get(name);
        if (recordType == null) {
            throw new MetaDataException("Unknown synthetic record type " + name);
        }
        return recordType;
    }

    /**
     * Get the names of the synthetic record types, partially ordered by their constituents: a synthetic record type
     * depends on the synthetic record types of its constituents. Constituents of stored record types are not part of
     * the order.
     *
     * @return the partial order of synthetic record type names by their synthetic constituents
     */
    @Nonnull
    @API(API.Status.INTERNAL)
    public PartiallyOrderedSet<String> getSyntheticRecordTypeDependencies() {
        return syntheticRecordTypeDependencies;
    }

    /**
     * Get the synthetic record types that have a constituent of the given record type. The record type can be stored or
     * synthetic. Only direct constituents count: a synthetic record type whose constituent is a synthetic record type
     * with a constituent of the given type is not included. Each synthetic record type appears once, even if it has
     * several constituents of the given type.
     *
     * @param recordType the record type of the constituents
     * @return the synthetic record types with a constituent of the given record type
     */
    @Nonnull
    @API(API.Status.INTERNAL)
    public List<SyntheticRecordType<?>> getSyntheticRecordTypesWithConstituent(@Nonnull RecordType recordType) {
        return syntheticRecordTypes.values().stream()
                .filter(syntheticRecordType -> syntheticRecordType.getConstituents().stream()
                        .anyMatch(constituent -> constituent.getRecordType() == recordType))
                .collect(Collectors.toList());
    }

    /**
     * Get the synthetic record types whose records are all generated from records of the given stored record types.
     * That is the case if every stored constituent of the synthetic record type is of one of the given types.
     *
     * @param recordTypes the stored record types records are read from
     * @return the synthetic record types whose records are all generated from records of {@code recordTypes}
     */
    @Nonnull
    @API(API.Status.EXPERIMENTAL)
    public List<SyntheticRecordType<?>> getSyntheticRecordTypesFromRecordTypes(@Nonnull Collection<RecordType> recordTypes) {
        final List<SyntheticRecordType<?>> result = new ArrayList<>();
        for (SyntheticRecordType<?> syntheticRecordType : syntheticRecordTypes.values()) {
            final Set<RecordType> storedRecordTypes = syntheticRecordType.getStoredRecordTypes();
            Verify.verify(!storedRecordTypes.isEmpty());
            if (recordTypes.containsAll(storedRecordTypes)) {
                result.add(syntheticRecordType);
            }
        }
        return result;
    }

    @Nonnull
    @API(API.Status.EXPERIMENTAL)
    @SuppressWarnings("squid:S1452")
    public SyntheticRecordType<?> getSyntheticRecordTypeFromRecordTypeKey(@Nonnull Object recordTypeKey) {
        final SyntheticRecordType<?> recordType = recordTypeKeyToSyntheticTypeMap.get(recordTypeKey);
        if (recordType == null) {
            throw new MetaDataException("Unknown synthetic record type " + recordTypeKey);
        }
        return recordType;
    }

    /**
     * Get a record type or synthetic record type by name as used in an index.
     *
     * @param name the name of the record type
     * @return the possibly synthetic record type
     */
    public RecordType getIndexableRecordType(@Nonnull String name) {
        RecordType recordType = recordTypes.get(name);
        if (recordType == null) {
            recordType = syntheticRecordTypes.get(name);
        }
        if (recordType == null) {
            throw unknownTypeException(name);
        }
        return recordType;
    }

    /**
     * Get a record type or synthetic record type by name as used in a query.
     *
     * @param name the name of the record type
     * @return the possibly synthetic record type
     */
    public RecordType getQueryableRecordType(@Nonnull String name) {
        RecordType recordType = recordTypes.get(name);
        if (recordType == null) {
            recordType = syntheticRecordTypes.get(name);
        }
        if (recordType == null) {
            throw unknownTypeException(name);
        }
        return recordType;
    }

    @Nonnull
    public Index getIndex(@Nonnull String indexName) {
        Index index = indexes.get(indexName);
        if (null == index) {
            throw new MetaDataException("Index " + indexName + " not defined");
        }
        return index;
    }

    public boolean hasIndex(@Nonnull String indexName) {
        return indexes.get(indexName) != null;
    }

    @Nonnull
    public List<Index> getAllIndexes() {
        return new ArrayList<>(indexes.values());
    }

    /**
     * Get the index that uses the given subspace key.
     *
     * @param subspaceKey the key used as a prefix for some index
     * @return the index
     * @throws MetaDataException if the given key does not correspond to any index
     */
    @Nonnull
    public Index getIndexFromSubspaceKey(@Nonnull Object subspaceKey) {
        for (Index index : indexes.values()) {
            if (index.getSubspaceKey().equals(subspaceKey)) {
                return index;
            }
        }
        throw new MetaDataException("Unknown index subspace key " + subspaceKey);
    }

    @Nonnull
    public Index getUniversalIndex(@Nonnull String indexName) {
        Index index = universalIndexes.get(indexName);
        if (null == index) {
            throw new MetaDataException("Index " + indexName + " not defined");
        }
        return index;
    }

    public boolean hasUniversalIndex(@Nonnull String indexName) {
        return universalIndexes.get(indexName) != null;
    }

    @Nonnull
    public List<Index> getUniversalIndexes() {
        return new ArrayList<>(universalIndexes.values());
    }

    public List<FormerIndex> getFormerIndexes() {
        return formerIndexes;
    }

    public boolean isSplitLongRecords() {
        return splitLongRecords;
    }

    public boolean isStoreRecordVersions() {
        return storeRecordVersions;
    }

    public int getVersion() {
        return version;
    }

    /**
     * Get value of the counter used for index subspace keys if the counter-based assignment is used.
     *
     * @return the value of the counter
     * @see RecordMetaDataBuilder#enableCounterBasedSubspaceKeys()
     */
    public long getSubspaceKeyCounter() {
        return subspaceKeyCounter;
    }

    /**
     * Checks if counter-based subspace key assignment is used.
     *
     * @return {@code true} if the subspace key counter is used
     * @see RecordMetaDataBuilder#enableCounterBasedSubspaceKeys()
     */
    public boolean usesSubspaceKeyCounter() {
        return usesSubspaceKeyCounter;
    }

    public List<FormerIndex> getFormerIndexesSince(int version) {
        List<FormerIndex> result = new ArrayList<>();
        for (FormerIndex formerIndex : formerIndexes) {
            // An index that was added *and* removed before this version does not require any action.
            if (formerIndex.getRemovedVersion() > version && formerIndex.getAddedVersion() <= version) {
                result.add(formerIndex);
            }
        }
        return result;
    }

    /**
     * Get all indexes in the meta-data that were modified after the given version. This is useful for determining
     * which indexes have changed when the meta-data used by a given record store is updated.
     *
     * @param version the oldest version from which to look for changed indexes
     * @return a map linking each index that has been modified since the given version to the list of record
     *    types on which that index is defined
     */
    @Nonnull
    public Map<Index, List<RecordType>> getIndexesSince(int version) {
        Map<Index, List<RecordType>> result = new HashMap<>();
        for (RecordType recordType : recordTypes.values()) {
            for (Index index : recordType.getIndexes()) {
                if (index.getLastModifiedVersion() > version) {
                    result.put(index, Collections.singletonList(recordType));
                }
            }
            for (Index index : recordType.getMultiTypeIndexes()) {
                if (index.getLastModifiedVersion() > version) {
                    if (!result.containsKey(index)) {
                        result.put(index, new ArrayList<>());
                    }
                    result.get(index).add(recordType);
                }
            }
        }
        for (Index index : universalIndexes.values()) {
            if (index.getLastModifiedVersion() > version) {
                result.put(index, null);
            }
        }
        for (SyntheticRecordType<?> recordType : syntheticRecordTypes.values()) {
            for (Index index : recordType.getIndexes()) {
                if (index.getLastModifiedVersion() > version) {
                    List<RecordType> storedTypes = List.copyOf(SyntheticRecordPlanner.storedRecordTypesForIndex(this, index, List.of(recordType)));
                    result.put(index, storedTypes);
                }
            }
            for (Index index : recordType.getMultiTypeIndexes()) {
                if (index.getLastModifiedVersion() > version) {
                    if (!result.containsKey(index)) {
                        result.put(index, new ArrayList<>());
                    }
                    result.get(index).addAll(SyntheticRecordPlanner.storedRecordTypesForIndex(this, index, List.of(recordType)));
                }
            }
        }
        return result;
    }

    /**
     * Get all indexes in the meta-data that were modified after the given version that should be built. This is
     * similar to {@link #getIndexesSince(int)}, but it filters out any indexes that stores should no longer try
     * and keep built. In practice, this currently excludes any index that has
     * {@linkplain Index#getReplacedByIndexNames() replacement indexes} defined, as record stores should no longer
     * try to build those indexes, instead relying on the new indexes that replaced them.
     *
     * @param version the oldest version from which to look for changed indexes
     * @return a map linking each index that has been modified since the given version to the list of record
     *    types on which that index is defined
     * @see #getIndexesSince(int)
     * @see Index#getReplacedByIndexNames()
     * @see com.apple.foundationdb.record.metadata.IndexOptions#REPLACED_BY_OPTION_PREFIX
     */
    @API(API.Status.INTERNAL)
    @Nonnull
    public Map<Index, List<RecordType>> getIndexesToBuildSince(int version) {
        final Map<Index, List<RecordType>> indexesToBuild = getIndexesSince(version);
        indexesToBuild.keySet().removeIf(index -> !index.getReplacedByIndexNames().isEmpty());
        return indexesToBuild;
    }

    @Nonnull
    public Collection<RecordType> recordTypesForIndex(@Nonnull Index index) {
        return MapUtils.computeIfAbsent(recordTypesForIndex, index, idx -> {
            if (hasUniversalIndex(idx.getName())) {
                return getRecordTypes().values();
            } else {
                List<RecordType> result = new ArrayList<>();
                for (RecordType recordType : getRecordTypes().values()) {
                    if (recordType.getIndexes().contains(idx)) {
                        return Collections.singletonList(recordType);
                    } else if (recordType.getMultiTypeIndexes().contains(idx)) {
                        result.add(recordType);
                    }
                }
                for (SyntheticRecordType<?> recordType : getSyntheticRecordTypes().values()) {
                    if (recordType.getIndexes().contains(idx)) {
                        return Collections.singletonList(recordType);
                    } else if (recordType.getMultiTypeIndexes().contains(idx)) {
                        result.add(recordType);
                    }
                }
                return result;
            }
        });
    }

    @Nullable
    @API(API.Status.DEPRECATED)
    public KeyExpression getRecordCountKey() {
        return recordCountKey;
    }

    /**
     * Determine whether every record type in this meta-data has {@link RecordType#primaryKeyHasRecordTypePrefix}.
     *
     * <p>If so, records are strictly partitioned by record type.
     *
     * @return {@code true} if every record type has a record type prefix on the primary key
     */
    public boolean primaryKeyHasRecordTypePrefix() {
        return recordTypes.values().stream().allMatch(RecordType::primaryKeyHasRecordTypePrefix);
    }

    /**
     * Determine whether every record type in this meta-data has the same primary key.
     *
     * @return the common primary key or {@code null}
     */
    @Nullable
    public KeyExpression commonPrimaryKey() {
        return commonPrimaryKey(recordTypes.values());
    }

    @Nullable
    public static KeyExpression commonPrimaryKey(@Nonnull Collection<RecordType> recordTypes) {
        KeyExpression common = null;
        boolean first = true;
        for (RecordType recordType : recordTypes) {
            if (first) {
                common = recordType.getPrimaryKey();
                first = false;
            } else if (!common.equals(recordType.getPrimaryKey())) {
                return null;
            }
        }
        return common;
    }

    /**
     * Calculate and return the length common to all the PKs of the given types. The common PK length is calculated by
     * ensuring ALL PKs for the given types have the same length (number of fields). If there is no common length, -1 is
     * returned.
     *
     * @param recordTypes the (non-null) collection of record types to calculate the common PK length for
     * @return the common length for all given types, -1 if not found
     */
    public static int commonPrimaryKeyLength(@Nonnull Collection<RecordType> recordTypes) {
        int common = -1;
        boolean first = true;
        for (RecordType recordType : recordTypes) {
            if (first) {
                common = recordType.getPrimaryKey().getColumnSize();
                first = false;
            } else if (common != recordType.getPrimaryKey().getColumnSize()) {
                return -1;
            }
        }
        return common;
    }

    /**
     * {@return this <code>RecordMetaData</code> instance}
     */
    @Nonnull
    @Override
    public RecordMetaData getRecordMetaData() {
        return this;
    }

    @Nonnull
    public static RecordMetaData build(@Nonnull Descriptors.FileDescriptor descriptor) {
        return RecordMetaData.newBuilder().setRecords(descriptor).getRecordMetaData();
    }

    /**
     * Factory method to deserialize a record meta-data proto. It assumes that the proto contains all of the dependencies
     * and does not process extension options.
     *
     * @param proto the serialized proto message of the {@code RecordMetaData}
     * @return the {@code RecordMetaData} object
     */
    @Nonnull
    public static RecordMetaData build(@Nonnull RecordMetaDataProto.MetaData proto) {
        return RecordMetaData.newBuilder().setRecords(proto).getRecordMetaData();
    }

    private static void getDependencies(@Nonnull Descriptors.FileDescriptor fileDescriptor,
                                        @Nonnull Map<String, Descriptors.FileDescriptor> allDependencies,
                                        @Nullable Map<String, Descriptors.FileDescriptor> excludedDependencies) {
        for (Descriptors.FileDescriptor dependency : fileDescriptor.getDependencies()) {
            if (excludedDependencies != null && excludedDependencies.containsKey(dependency.getName())) {
                // Just pass.
                continue;
            } else if (!allDependencies.containsKey(dependency.getName())) {
                allDependencies.put(dependency.getName(), dependency);
                getDependencies(dependency, allDependencies, excludedDependencies);
            } else if (!allDependencies.get(dependency.getName()).equals(dependency)) {
                throw new MetaDataException("Dependency mismatch found for file").addLogInfo(LogMessageKeys.VALUE, dependency.getName());
            }
        }
    }

    /**
     * Serializes the record meta-data to a {@code MetaData} proto message. By default, it includes all of the
     * dependencies except {@code TupleFieldsProto}, {@code RecordMetaDataOptionsProto} and {@code RecordMetaDataProto}.
     *
     * <p>Note that if this record meta-data object was created with a
     * {@linkplain RecordMetaDataBuilder#setLocalFileDescriptor(Descriptors.FileDescriptor) local file descriptor},
     * then serializing the meta-data to a proto message is disallowed. This is because setting a local file descriptor
     * can change the meta-data in ways that would change its serialization, but it also will not update the meta-data
     * version. This means that if the meta-data were then saved to disk, existing clients would not be informed that
     * the meta-data had been updated.
     *
     * @return the serialized <code>MetaData</code> proto message
     * @throws KeyExpression.SerializationException on any serialization failures
     * @throws MetaDataException if this {@code RecordMetaData} was initialized with a
     *      {@linkplain RecordMetaDataBuilder#setLocalFileDescriptor(Descriptors.FileDescriptor) local file descriptor}
     */
    @Nonnull
    public RecordMetaDataProto.MetaData toProto() {
        return toProto(defaultExcludedProtoDependencies);
    }

    /**
     * Serializes the record meta-data to a <code>MetaData</code> proto message. This operates like
     * {@link #toProto()} except that any dependency in the excluded list is not included in the
     * serialized proto message. If the list is set to {@code null}, then all dependencies will be serialized
     * to the proto message including those that are execluded by default.
     *
     * @param excludedDependencies a list of dependencies not to include in the serialized proto
     * @return the serialized <code>MetaData</code> proto message
     * @throws KeyExpression.SerializationException on any serialization failures
     * @throws MetaDataException if this {@code RecordMetaData} was initialized with a
     *      {@linkplain RecordMetaDataBuilder#setLocalFileDescriptor(Descriptors.FileDescriptor) local file descriptor}
     * @see #toProto()
     */
    @Nonnull
    @SuppressWarnings("deprecation")
    public RecordMetaDataProto.MetaData toProto(@Nullable Descriptors.FileDescriptor[] excludedDependencies)
            throws KeyExpression.SerializationException {
        if (usesLocalRecordsDescriptor) {
            throw new MetaDataException("cannot serialize meta-data with a local records descriptor to proto");
        }
        RecordMetaDataProto.MetaData.Builder builder = RecordMetaDataProto.MetaData.newBuilder();

        // Set the root records.
        builder.setRecords(recordsDescriptor.toProto());

        // Convert the exclusion list to a map
        Map<String, Descriptors.FileDescriptor> excludeMap = null;
        if (excludedDependencies != null) {
            excludeMap = new HashMap<>(excludedDependencies.length);
            for (Descriptors.FileDescriptor dependency : excludedDependencies) {
                excludeMap.put(dependency.getName(), dependency);
            }
        }

        // Add in the rest of dependencies.
        Map<String, Descriptors.FileDescriptor> allDependencies = new TreeMap<>();
        getDependencies(recordsDescriptor, allDependencies, excludeMap);
        for (Descriptors.FileDescriptor dependency : allDependencies.values()) {
            builder.addDependencies(dependency.toProto());
        }

        // Create builders for each index so that we can then add associated record types (etc.).
        Map<String, RecordMetaDataProto.Index.Builder> indexBuilders = new TreeMap<>();
        for (Map.Entry<String, Index> entry : indexes.entrySet()) {
            indexBuilders.put(entry.getKey(), entry.getValue().toProto().toBuilder());
        }

        for (RecordType recordType : getRecordTypes().values()) {
            // Add this record type to each appropriate index.
            for (Index index : recordType.getIndexes()) {
                indexBuilders.get(index.getName()).addRecordType(recordType.getName());
            }
            for (Index index : recordType.getMultiTypeIndexes()) {
                indexBuilders.get(index.getName()).addRecordType(recordType.getName());
            }

            RecordMetaDataProto.RecordType.Builder typeBuilder = builder.addRecordTypesBuilder()
                    .setName(recordType.getName())
                    .setPrimaryKey(recordType.getPrimaryKey().toKeyExpression());
            if (recordType.getSinceVersion() != null) {
                typeBuilder.setSinceVersion(recordType.getSinceVersion());
            }
            if (recordType.hasExplicitRecordTypeKey()) {
                typeBuilder.setExplicitKey(LiteralKeyExpression.toProtoValue(recordType.getExplicitRecordTypeKey()));
            }
        }
        for (SyntheticRecordType<?> syntheticRecordType : syntheticRecordTypes.values()) {
            if (syntheticRecordType instanceof JoinedRecordType) {
                builder.addJoinedRecordTypes(((JoinedRecordType)syntheticRecordType).toProto());
            } else if (syntheticRecordType instanceof UnnestedRecordType) {
                builder.addUnnestedRecordTypes(((UnnestedRecordType)syntheticRecordType).toProto());
            }
            for (Index syntheticIndex : syntheticRecordType.getIndexes()) {
                indexBuilders.get(syntheticIndex.getName()).addRecordType(syntheticRecordType.getName());
            }
        }

        indexBuilders.values().forEach(builder::addIndexes);

        // Add in the former indexes.
        for (FormerIndex formerIndex : getFormerIndexes()) {
            builder.addFormerIndexes(formerIndex.toProto());
        }

        builder.addAllUserDefinedFunctions(userDefinedFunctionMap.values().stream().map(UserDefinedFunction::toProto).collect(Collectors.toList()));
        builder.addAllViews(viewMap.values().stream().map(View::toProto).collect(Collectors.toList()));
        for (final Map.Entry<String, StoredQuery> entry : storedQueries.entrySet()) {
            final StoredQuery storedQuery = entry.getValue();
            final RecordMetaDataProto.PStoredQuery.Builder storedQueryBuilder = RecordMetaDataProto.PStoredQuery.newBuilder()
                    .setName(entry.getKey())
                    .setQuery(storedQuery.getQuery());
            if (!storedQuery.getTempFunctions().isEmpty()) {
                storedQueryBuilder.addAllTempFunctions(storedQuery.getTempFunctions());
            }
            for (final Map.Entry<String, String> parameter : storedQuery.getParameters().entrySet()) {
                storedQueryBuilder.addParameters(RecordMetaDataProto.PStoredQuery.PStoredQueryParameter.newBuilder()
                        .setName(parameter.getKey())
                        .setDeclaredType(parameter.getValue()));
            }
            for (final Map<String, String> preparedCase : storedQuery.getPreparedCases()) {
                final RecordMetaDataProto.PStoredQuery.PPreparedCase.Builder caseBuilder =
                        RecordMetaDataProto.PStoredQuery.PPreparedCase.newBuilder();
                for (final Map.Entry<String, String> parameterState : preparedCase.entrySet()) {
                    caseBuilder.addParameterStates(
                            RecordMetaDataProto.PStoredQuery.PPreparedCase.PParameterState.newBuilder()
                                    .setName(parameterState.getKey())
                                    .setState(parameterState.getValue()));
                }
                storedQueryBuilder.addPreparedCases(caseBuilder);
            }
            builder.addStoredQueries(storedQueryBuilder.build());
        }
        builder.setSplitLongRecords(splitLongRecords);
        builder.setStoreRecordVersions(storeRecordVersions);
        builder.setVersion(version);
        if (usesSubspaceKeyCounter()) {
            builder.setSubspaceKeyCounter(subspaceKeyCounter);
            builder.setUsesSubspaceKeyCounter(true);
        }
        if (recordCountKey != null) {
            builder.setRecordCountKey(recordCountKey.toKeyExpression());
        }

        return builder.build();
    }

    @Nonnull
    public Map<String, UserDefinedFunction> getUserDefinedFunctionMap() {
        return userDefinedFunctionMap;
    }

    @Nonnull
    public Map<String, View> getViewMap() {
        return viewMap;
    }

    @Nonnull
    public Map<String, StoredQuery> getStoredQueries() {
        return storedQueries;
    }

    /**
     * Returns the descriptors of all non-record types in this RecordMetaData instance keyed by their Protobuf full name.
     *
     * <p>All non-record message and enum types included within the descriptor returned by {@link #getRecordsDescriptor()}
     * and its dependencies are included, except the special {@code RecordUnionType} descriptor. The returned set
     * contains the non-record types in the {@link #getRecordsDescriptor()} descriptor, followed by the types from each
     * dependency in the declaration order.
     *
     * @return An immutable set of all the non-record type descriptors in the records file descriptor and its
     *         dependencies.
     */
    @Nonnull
    public Set<Descriptors.GenericDescriptor> getNonRecordTypeDescriptors() {
        return nonRecordTypeDescriptorsSupplier.get();
    }

    /**
     * A stored query is a SQL SELECT statement persisted in the metadata, optionally accompanied by an
     * list of DDL {@code CREATE [OR REPLACE]? TEMPORARY FUNCTION ...} that must be
     * registered before the SELECT is planned.
     */
    public static final class StoredQuery {
        @Nonnull
        private final String query;
        @Nonnull
        private final List<String> tempFunctions;
        @Nonnull
        private final Map<String, String> parameters;
        @Nonnull
        private final List<Map<String, String>> preparedCases;

        public StoredQuery(@Nonnull final String storedQuery, @Nonnull final List<String> tempFunctions) {
            this(storedQuery, tempFunctions, ImmutableMap.of(), ImmutableList.of());
        }

        public StoredQuery(@Nonnull final String storedQuery, @Nonnull final List<String> tempFunctions,
                           @Nonnull final Map<String, String> parameters,
                           @Nonnull final List<Map<String, String>> preparedCases) {
            this.query = storedQuery;
            this.tempFunctions = List.copyOf(tempFunctions);
            this.parameters = ImmutableMap.copyOf(parameters);
            this.preparedCases = preparedCases.stream()
                    .map(ImmutableMap::copyOf)
                    .collect(ImmutableList.toImmutableList());
        }

        @Nonnull
        public String getQuery() {
            return query;
        }

        @Nonnull
        public List<String> getTempFunctions() {
            return tempFunctions;
        }

        /**
         * The parameters this query declares, as a map from parameter name to the SQL text of its declaration: a type,
         * optionally followed by a nullability clause, exactly as written. Empty if the query declares no parameters.
         *
         * @return the declared parameters, keyed by name.
         */
        @Nonnull
        public Map<String, String> getParameters() {
            return parameters;
        }

        /**
         * The combinations this query is warmed for, one plan each, as a list of maps from parameter name to the
         * canonical token naming its state. The record layer stores these and returns them without interpreting them.
         * Empty if the query declares no parameters.
         *
         * @return one map per case, keyed by parameter name.
         */
        @Nonnull
        public List<Map<String, String>> getPreparedCases() {
            return preparedCases;
        }
    }

    /**
     * The type the planner sees for the records of the record type with the given name. The name is resolved with
     * {@link #getRecordType(String)}, which only resolves stored record types.
     *
     * @param recordTypeName the name of a stored record type
     * @return the planner's type for the records of that record type
     * @throws MetaDataException if there is no stored record type with that name
     */
    @Nonnull
    public Type.Record getPlannerType(@Nonnull String recordTypeName) {
        return getPlannerTypeForRecordType(getRecordType(recordTypeName));
    }

    /**
     * The type the planner sees for the records of a record type.
     *
     * @param recordType the record type to describe
     * @return the planner's type for the records of {@code recordType}
     */
    @Nonnull
    public Type.Record getPlannerTypeForRecordType(@Nonnull RecordType recordType) {
        Type.Record plannerType = Type.Record.fromDescriptor(recordType.getDescriptor());
        if (storeRecordVersions) {
            plannerType = plannerType.addPseudoFields();
        }
        return plannerType;
    }

    /**
     * The type the planner sees for records of any of the record types with the given names. The names are resolved
     * with {@link #getRecordType(String)}, which only resolves stored record types.
     *
     * @param recordTypeNames the names of stored record types
     * @return the planner's type for records of any of those record types
     * @throws MetaDataException if there is no stored record type with one of those names
     */
    @Nonnull
    public Type.Record getPlannerType(@Nonnull Collection<String> recordTypeNames) {
        if (recordTypeNames.size() == 1) {
            return getPlannerType(Iterables.getOnlyElement(recordTypeNames));
        }
        return getPlannerTypeForRecordTypes(recordTypeNames.stream()
                .map(this::getRecordType)
                .toList());
    }

    /**
     * The type the planner sees for records of any of several record types: the type of the one record type, or the
     * union of the fields of all of them.
     *
     * @param recordTypes the record types to describe
     * @return the planner's type for records of any of {@code recordTypes}
     */
    @Nonnull
    public Type.Record getPlannerTypeForRecordTypes(@Nonnull Collection<RecordType> recordTypes) {
        if (recordTypes.size() == 1) {
            return getPlannerTypeForRecordType(Iterables.getOnlyElement(recordTypes));
        }
        // todo: should be removed https://github.com/FoundationDB/fdb-record-layer/issues/1884
        LinkedHashMap<String, Type.Record.Field> fieldsByName = recordTypes.stream()
                .map(this::getPlannerTypeForRecordType)
                .flatMap(type -> type.getFields().stream())
                .collect(Collectors.groupingBy(Type.Record.Field::getFieldName,
                        LinkedHashMap::new,
                        Collectors.reducing(null, (Type.Record.Field f1, Type.Record.Field f2) -> {
                            Verify.verify(f1 != null || f2 != null);
                            if (f1 == null) {
                                return Type.Record.Field.of(f2.getFieldType(), f2.getFieldNameOptional());
                            }
                            if (f2 == null) {
                                return Type.Record.Field.of(f1.getFieldType(), f1.getFieldNameOptional());
                            }
                            // TODO improve
                            final Type f1Type = f1.getFieldType();
                            final Type f2Type = f2.getFieldType();
                            if (f1Type.equals(f2Type) || f1Type.isNullable() && f2Type.nullable().equals(f1Type)) {
                                return Type.Record.Field.of(f1Type, f1.getFieldNameOptional());
                            } else if (f2Type.isNullable() && f1Type.nullable().equals(f2Type)) {
                                return Type.Record.Field.of(f2Type, f2.getFieldNameOptional());
                            }

                            throw new IllegalArgumentException("cannot form union type of complex fields");
                        })
                ));
        return Type.Record.fromFields(false, List.copyOf(fieldsByName.values()));
    }

    @Nonnull
    private MetaDataException unknownTypeException(final @Nonnull String name) {
        return new MetaDataException("Unknown record type " + name);
    }
}
