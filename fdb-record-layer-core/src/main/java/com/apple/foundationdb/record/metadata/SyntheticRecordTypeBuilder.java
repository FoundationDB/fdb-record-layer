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
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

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
    @Nullable
    private KeyExpression primaryKey;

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
        @Nonnull
        private final RecordTypeIndexesBuilder recordTypeBuilder;

        protected Constituent(@Nonnull String name, @Nonnull RecordTypeIndexesBuilder recordTypeBuilder) {
            this.name = name;
            this.recordTypeBuilder = recordTypeBuilder;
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
            return this.recordTypeBuilder instanceof SyntheticRecordTypeBuilder<?>;
        }

        /**
         * Get the record type of this constituent, which is either a stored record type or another synthetic
         * record type.
         *
         * @return the record type of this constituent
         * @see #isSynthetic()
         */
        @Nonnull
        public RecordTypeIndexesBuilder getRecordType() {
            return this.recordTypeBuilder;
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
    protected abstract C newConstituent(@Nonnull String name, @Nonnull RecordTypeIndexesBuilder recordType);

    /**
     * Add a new constituent.
     *
     * @param constituent the new constituent
     * @return the newly added constituent
     */
    @Nonnull
    protected final C addConstituent(@Nonnull C constituent) {
        constituents.add(constituent);
        // The primary key is built from the constituents, so it has to be built again.
        primaryKey = null;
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
    public C addConstituent(@Nonnull String name, @Nonnull RecordTypeIndexesBuilder recordType) {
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
        return addConstituent(name, metaDataBuilder.getIndexableRecordType(recordType));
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
                typeName = "." + constituent.getRecordType().getName();
            } else {
                final Descriptors.Descriptor descriptor = ((RecordTypeBuilder)constituent.getRecordType()).getDescriptor();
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
     * Get the primary key of this synthetic record type, which is built from the primary keys of its constituents.
     *
     * @return the primary key of this synthetic record type
     */
    @Nonnull
    @Override
    public final KeyExpression getPrimaryKey() {
        if (primaryKey == null) {
            primaryKey = buildPrimaryKey();
        }
        return primaryKey;
    }

    /**
     * Build the primary key of this synthetic record type from the primary keys of its constituents.
     *
     * @return the primary key of this synthetic record type
     */
    @Nonnull
    protected abstract KeyExpression buildPrimaryKey();
}
