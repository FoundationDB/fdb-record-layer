/*
 * SyntheticRecordType.java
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

package com.apple.foundationdb.record.metadata;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.metadata.expressions.RecordTypeKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.ThenKeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBSyntheticRecord;
import com.apple.foundationdb.record.provider.foundationdb.IndexOrphanBehavior;
import com.apple.foundationdb.record.query.plan.cascades.AccessHint;
import com.apple.foundationdb.record.query.plan.cascades.GraphExpansion;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * A <i>synthetic</i> record type is made up of other record types and not actually stored separately in the record store.
 * It can, however, be indexed, by passing it to an {@link com.apple.foundationdb.record.provider.foundationdb.IndexMaintainer}
 * that will evaluate {@link KeyExpression}s against it.
 * Note: If you are adding a new implementation of this, check out
 * {@link com.apple.foundationdb.record.provider.foundationdb.MetaDataProtoEditor} to make sure it will appropriately
 * update the type names in the synthetic type.
 *
 * @param <C> type of constituent record types
 */
@API(API.Status.EXPERIMENTAL)
public abstract class SyntheticRecordType<C extends SyntheticRecordType.Constituent> extends RecordType {

    @Nonnull
    private final List<C> constituents;

    /**
     * A constituent type of the synthetic record type.
     */
    public static class Constituent {
        @Nonnull
        private final String name;
        @Nonnull
        private final RecordType recordType;

        protected Constituent(@Nonnull String name, @Nonnull RecordType recordType) {
            this.name = name;
            this.recordType = recordType;
        }

        @Nonnull
        public String getName() {
            return name;
        }

        @Nonnull
        public RecordType getRecordType() {
            return recordType;
        }
    }

    protected SyntheticRecordType(@Nonnull RecordMetaData metaData, @Nonnull Descriptors.Descriptor descriptor,
                                  @Nonnull KeyExpression primaryKey, @Nonnull Object recordTypeKey,
                                  @Nonnull List<Index> indexes, @Nonnull List<Index> multiTypeIndexes,
                                  @Nonnull List<C> constituents) {
        super(metaData, descriptor, primaryKey, indexes, multiTypeIndexes, null, recordTypeKey);
        this.constituents = constituents;
    }

    @Nonnull
    public List<C> getConstituents() {
        return constituents;
    }

    /**
     * {@return the stored record types of the constituents of this type}
     */
    @Nonnull
    public abstract Set<RecordType> getStoredRecordTypes();

    @Override
    public boolean isSynthetic() {
        return true;
    }

    /**
     * Whether any constituent of this type is itself of a synthetic record type.
     *
     * @return {@code true} if this type is composed of at least one other synthetic record type
     */
    public boolean hasSyntheticConstituent() {
        return constituents.stream().anyMatch(constituent -> constituent.getRecordType().isSynthetic());
    }

    /**
     * Get the stored record types that records of the given type are generated from. A stored type is its own stored
     * type, and a synthetic type has the stored types of its constituents, transitively.
     *
     * @param recordType a stored or synthetic record type
     * @return the stored record types records of {@code recordType} are made of
     */
    @Nonnull
    protected static Set<RecordType> storedRecordTypesOf(@Nonnull RecordType recordType) {
        if (recordType instanceof SyntheticRecordType<?>) {
            return ((SyntheticRecordType<?>)recordType).getStoredRecordTypes();
        }
        return Collections.singleton(recordType);
    }

    /**
     * Get the primary key of this type as it is nested within the primary key of a synthetic record type that has
     * this type as a constituent.
     *
     * <p>A synthetic primary key starts with {@link Key.Expressions#recordType()}. Nested inside another synthetic
     * record, that expression would evaluate to the record type key of the outer record, so this replaces it with
     * this type's record type key as a literal. The result evaluates to the same tuple as this type's primary key.</p>
     *
     * @return this type's primary key with its record type key as a literal
     */
    @API(API.Status.INTERNAL)
    @Nonnull
    public KeyExpression getPrimaryKeyAsConstituent() {
        final KeyExpression primaryKey = getPrimaryKey();
        if (primaryKey instanceof ThenKeyExpression) {
            final List<KeyExpression> children = ((ThenKeyExpression)primaryKey).getChildren();
            if (!children.isEmpty() && children.get(0) instanceof RecordTypeKeyExpression) {
                final List<KeyExpression> replaced = new ArrayList<>(children.size());
                replaced.add(Key.Expressions.value(getRecordTypeKey()));
                replaced.addAll(children.subList(1, children.size()));
                return Key.Expressions.concat(replaced);
            }
        }
        throw new MetaDataException("synthetic record type primary key does not start with the record type key",
                LogMessageKeys.RECORD_TYPE, getName(),
                LogMessageKeys.PRIMARY_KEY, primaryKey);
    }

    @API(API.Status.INTERNAL)
    @Nonnull
    public CompletableFuture<FDBSyntheticRecord> loadByPrimaryKeyAsync(FDBRecordStore store, Tuple primaryKey) {
        return loadByPrimaryKeyAsync(store, primaryKey, IndexOrphanBehavior.ERROR);
    }

    @API(API.Status.INTERNAL)
    @Nonnull
    public abstract CompletableFuture<FDBSyntheticRecord> loadByPrimaryKeyAsync(FDBRecordStore store, Tuple primaryKey, IndexOrphanBehavior orphanBehavior);

    @Nonnull
    @Override
    @API(API.Status.INTERNAL)
    public abstract GraphExpansion expand(@Nonnull AccessHint accessHint);

    @Override
    public String toString() {
        StringBuilder str = new StringBuilder();
        str.append(getClass().getSimpleName()).append(" {'").append(getName()).append("'");
        for (Constituent constituent : constituents) {
            str.append(", ").append(constituent.getName()).append(":").append(constituent.getRecordType().getName());
        }
        return str.toString();
    }

}
