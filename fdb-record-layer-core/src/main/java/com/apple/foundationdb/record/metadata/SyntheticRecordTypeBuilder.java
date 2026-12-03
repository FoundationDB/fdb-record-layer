/*
 * SyntheticRecordTypeBuilder.java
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
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A builder for {@link SyntheticRecordType}.
 *
 * @param <C> type of constituent record types
 */
@API(API.Status.EXPERIMENTAL)
public abstract class SyntheticRecordTypeBuilder<C extends SyntheticRecordTypeBuilder.Constituent> extends RecordTypeIndexesBuilder {
    @Nonnull
    private final RecordMetaDataBuilder metaDataBuilder;
    @Nonnull
    private final List<C> constituents = new ArrayList<>();

    /**
     * A constituent type within a synthetic record type.
     *
     * <p>A constituent is a record type with an associated correlation name. The correlation name must be unique.
     * The same record type can appear more than once with different correlation names (for implementing self-joins).
     * The record type is usually a stored record type, but it can also be another synthetic record type, in
     * which case each synthetic record of this type contains a synthetic record of the constituent type.</p>
     */
    public static class Constituent {
        @Nonnull
        private final String name;
        @Nullable
        private final RecordTypeBuilder recordType;
        @Nullable
        private final SyntheticRecordTypeBuilder<?> syntheticRecordType;

        protected Constituent(@Nonnull String name, @Nonnull RecordTypeBuilder recordType) {
            this.name = name;
            this.recordType = recordType;
            this.syntheticRecordType = null;
        }

        protected Constituent(@Nonnull String name, @Nonnull SyntheticRecordTypeBuilder<?> syntheticRecordType) {
            this.name = name;
            this.recordType = null;
            this.syntheticRecordType = syntheticRecordType;
        }

        @Nonnull
        public String getName() {
            return name;
        }

        /**
         * Whether the record type of this constituent is itself a synthetic record type.
         *
         * @return {@code true} if this constituent's type is synthetic
         */
        public boolean isSynthetic() {
            return syntheticRecordType != null;
        }

        /**
         * Get the (non-synthetic) record type of this constituent.
         *
         * @return the record type of this constituent
         * @throws MetaDataException if the constituent's type is synthetic
         * @see #getConstituentType()
         */
        @Nonnull
        public RecordTypeBuilder getRecordType() {
            if (recordType == null) {
                throw new MetaDataException("constituent has a synthetic record type",
                        LogMessageKeys.CONSTITUENT, name,
                        LogMessageKeys.RECORD_TYPE, Objects.requireNonNull(syntheticRecordType).getName());
            }
            return recordType;
        }

        /**
         * Get the synthetic record type of this constituent.
         *
         * @return the synthetic record type of this constituent
         * @throws MetaDataException if the constituent's type is not synthetic
         */
        @Nonnull
        public SyntheticRecordTypeBuilder<?> getSyntheticRecordType() {
            if (syntheticRecordType == null) {
                throw new MetaDataException("constituent does not have a synthetic record type",
                        LogMessageKeys.CONSTITUENT, name,
                        LogMessageKeys.RECORD_TYPE, Objects.requireNonNull(recordType).getName());
            }
            return syntheticRecordType;
        }

        /**
         * Get the record type of this constituent, whether it is synthetic or not.
         *
         * @return the record type of this constituent
         */
        @Nonnull
        public RecordTypeIndexesBuilder getConstituentType() {
            return recordType != null ? recordType : Objects.requireNonNull(syntheticRecordType);
        }

        /**
         * Get the name of the record type of this constituent.
         *
         * @return the record type name of this constituent
         */
        @Nonnull
        public String getRecordTypeName() {
            return getConstituentType().getName();
        }

        @Nonnull
        protected RecordType buildRecordType(@Nonnull RecordMetaData metaData) {
            // Synthetic record types are built in dependency order, so a synthetic constituent type is already built.
            return metaData.getIndexableRecordType(getRecordTypeName());
        }
    }

    protected SyntheticRecordTypeBuilder(@Nonnull String name, @Nonnull Object recordTypeKey, @Nonnull RecordMetaDataBuilder metaDataBuilder) {
        super(name);
        this.recordTypeKey = recordTypeKey;
        this.metaDataBuilder = metaDataBuilder;
    }

    @Override
    public SyntheticRecordTypeBuilder<C> setRecordTypeKey(@Nullable Object recordTypeKey) {
        super.setRecordTypeKey(recordTypeKey);
        return this;
    }

    /**
     * Get the constitutents of this synthetic record type.
     *
     * @return list of constituents
     */
    @Nonnull
    public List<C> getConstituents() {
        return constituents;
    }

    @Nonnull
    protected RecordMetaDataBuilder getMetaDataBuilder() {
        return metaDataBuilder;
    }

    @Nonnull
    protected abstract C newConstituent(@Nonnull String name, @Nonnull RecordTypeBuilder recordType);

    /**
     * Create a new constituent whose record type is another synthetic record type.
     *
     * @param name the correlation name for the new constituent
     * @param recordType the synthetic record type for the new constituent
     * @return a new constituent
     */
    @Nonnull
    protected abstract C newConstituent(@Nonnull String name, @Nonnull SyntheticRecordTypeBuilder<?> recordType);

    /**
     * Validate that a synthetic record type can be used as a constituent of this type.
     *
     * @param name the correlation name for the new constituent
     * @param recordType the synthetic record type for the new constituent
     */
    protected void validateSyntheticConstituentType(@Nonnull String name, @Nonnull SyntheticRecordTypeBuilder<?> recordType) {
        if (recordType == this) {
            throw new MetaDataException("synthetic record type cannot be a constituent of itself",
                    LogMessageKeys.RECORD_TYPE, getName(),
                    LogMessageKeys.CONSTITUENT, name);
        }
        if (recordType.metaDataBuilder != metaDataBuilder) {
            throw new MetaDataException("synthetic constituent type belongs to a different meta-data builder",
                    LogMessageKeys.RECORD_TYPE, getName(),
                    LogMessageKeys.CONSTITUENT, name);
        }
    }

    /**
     * Add a new constituent.
     *
     * @param constituent the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    protected C addConstituent(@Nonnull C constituent) {
        constituents.add(constituent);
        return constituent;
    }

    /**
     * Add a new constituent by name.
     *
     * @param name the correlation name for the new constituent
     * @param recordType the record type for the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    public C addConstituent(@Nonnull String name, @Nonnull RecordTypeBuilder recordType) {
        return addConstituent(newConstituent(name, recordType));
    }

    /**
     * Add a new constituent by name.
     *
     * @param name the correlation name for the new constituent
     * @param recordType the name of the record type for the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    public C addConstituent(@Nonnull String name, @Nonnull String recordType) {
        final RecordTypeIndexesBuilder typeBuilder = metaDataBuilder.getIndexableRecordType(recordType);
        if (typeBuilder instanceof SyntheticRecordTypeBuilder<?>) {
            return addConstituent(name, (SyntheticRecordTypeBuilder<?>)typeBuilder);
        }
        return addConstituent(name, (RecordTypeBuilder)typeBuilder);
    }

    /**
     * Add a new constituent whose record type is another synthetic record type.
     *
     * <p>Synthetic record types must not form a cycle through their constituents. A cycle is reported when the
     * meta-data is built.</p>
     *
     * @param name the correlation name for the new constituent
     * @param recordType the synthetic record type for the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    public C addConstituent(@Nonnull String name, @Nonnull SyntheticRecordTypeBuilder<?> recordType) {
        validateSyntheticConstituentType(name, recordType);
        return addConstituent(newConstituent(name, recordType));
    }

    /**
     * Add a new constituent whose record type is another synthetic record type, with a correlation name that is
     * the same as the record type name.
     *
     * @param recordType the synthetic record type for the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    public C addConstituent(@Nonnull SyntheticRecordTypeBuilder<?> recordType) {
        return addConstituent(recordType.getName(), recordType);
    }

    /**
     * Add a new constituent with a correlation name that is the same as the record type name.
     *
     * @param recordType the record type for the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    public C addConstituent(@Nonnull RecordTypeBuilder recordType) {
        return addConstituent(recordType.getName(), recordType);
    }

    /**
     * Add a new constituent with a correlation name that is the same as the record type name.
     *
     * @param constituent name of the record type for the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    protected C addConstituent(@Nonnull String constituent) {
        return addConstituent(constituent, constituent);
    }

    @Nonnull
    @SuppressWarnings("squid:S1452")
    public abstract SyntheticRecordType<?> build(@Nonnull RecordMetaData metaData, @Nonnull Descriptors.FileDescriptor fileDescriptor);

    @API(API.Status.INTERNAL)
    public void buildDescriptor(@Nonnull DescriptorProtos.FileDescriptorProto.Builder fileDescriptorProto, @Nonnull Set<Descriptors.FileDescriptor> sources) {
        final DescriptorProtos.DescriptorProto.Builder descriptorProto = fileDescriptorProto.addMessageTypeBuilder();
        descriptorProto.setName(name);
        addConstituentFields(descriptorProto, sources);
    }

    protected void addConstituentFields(@Nonnull DescriptorProtos.DescriptorProto.Builder descriptorProto, @Nonnull Set<Descriptors.FileDescriptor> sources) {
        int fieldNumber = 0;
        for (Constituent constituent : constituents) {
            final String typeName;
            if (constituent.isSynthetic()) {
                // All synthetic record types are messages in the same synthesized file, which has no package, so
                // the type can be referenced by its name and does not add a dependency.
                typeName = "." + constituent.getSyntheticRecordType().getName();
            } else {
                final Descriptors.Descriptor descriptor = constituent.getRecordType().getDescriptor();
                typeName = "." + descriptor.getFullName();
                sources.add(descriptor.getFile());
            }
            descriptorProto.addFieldBuilder()
                    .setName(constituent.getName())
                    .setNumber(++fieldNumber)
                    .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                    .setTypeName(typeName);
        }
    }

    /**
     * Get the primary key of a constituent's record type, as nested within this type's primary key.
     *
     * <p>For a synthetic constituent type, this is {@link SyntheticRecordType#getPrimaryKeyAsConstituent()},
     * which requires that the constituent type is already built.</p>
     *
     * @param metaData the meta-data being built
     * @param constituent the constituent
     * @return the primary key of the constituent's record type
     */
    @Nonnull
    protected KeyExpression getConstituentPrimaryKey(@Nonnull RecordMetaData metaData, @Nonnull Constituent constituent) {
        final KeyExpression primaryKey;
        if (constituent.isSynthetic()) {
            primaryKey = metaData.getSyntheticRecordType(constituent.getRecordTypeName()).getPrimaryKeyAsConstituent();
        } else {
            primaryKey = constituent.getRecordType().getPrimaryKey();
        }
        if (primaryKey == null) {
            throw new MetaDataException("constituent primary key is null",
                    LogMessageKeys.RECORD_TYPE, getName(),
                    LogMessageKeys.CONSTITUENT, constituent.getName());
        }
        return primaryKey;
    }

    @Nonnull
    protected KeyExpression buildPrimaryKey(@Nonnull RecordMetaData metaData) {
        // The 0th component is the synthetic record type's key, since multiple synthetic records might involve the same children.
        // The nth component is the nth constituent record's primary key, with no flattening.
        return Key.Expressions.concat(
                Key.Expressions.recordType(),
                Key.Expressions.list(constituents.stream()
                        .map(c -> Key.Expressions.field(c.getName()).nest(getConstituentPrimaryKey(metaData, c)))
                        .collect(Collectors.toList())));
    }

}
