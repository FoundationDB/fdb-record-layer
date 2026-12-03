/*
 * FDBSyntheticRecord.java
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

package com.apple.foundationdb.record.provider.foundationdb;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.metadata.UnnestedRecordType;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.TupleHelpers;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A record synthesized from stored records.
 *
 * <p>A {@code FDBSyntheticRecord} is {@link FDBIndexableRecord}, so that indexes can be defined on synthetic records,
 * but not {@link FDBStoredRecord}, since it is not stored separately.
 *
 * <p>Each constituent is usually a stored record. When the record type of a constituent is itself a synthetic
 * record type, the constituent is a synthetic record of that type, and only
 * {@link #getIndexableConstituents()} and {@link #getIndexableConstituent(String)} can return it.</p>
 */
@API(API.Status.EXPERIMENTAL)
public class FDBSyntheticRecord implements FDBIndexableRecord<Message> {

    @Nonnull
    private final Tuple primaryKey;
    @Nonnull
    private final SyntheticRecordType<?> recordType;
    @Nonnull
    private final Message protoRecord;
    @Nonnull
    private final Map<String, FDBIndexableRecord<? extends Message>> constituents;

    private final int keyCount;
    private final int keySize;
    private final int valueSize;

    protected FDBSyntheticRecord(@Nonnull Tuple primaryKey, @Nonnull SyntheticRecordType<?> recordType, @Nonnull Message protoRecord,
                                 @Nonnull FDBStoredSizes size, @Nonnull Map<String, ? extends FDBIndexableRecord<? extends Message>> constituents) {
        this.primaryKey = primaryKey;
        this.recordType = recordType;
        this.protoRecord = protoRecord;
        this.constituents = Collections.unmodifiableMap(constituents);
        this.keyCount = size.getKeyCount();
        this.keySize = size.getKeySize();
        this.valueSize = size.getValueSize();
    }
    
    @Nonnull
    public static FDBSyntheticRecord of(@Nonnull SyntheticRecordType<?> recordType,
                                        @Nonnull Map<String, ? extends FDBIndexableRecord<? extends Message>> constituents) {
        // Each constituent's primary key goes into a subtuple.
        final List<Object> constituentPrimaryKeys = new ArrayList<>(recordType.getConstituents().size() + 1);
        constituentPrimaryKeys.add(recordType.getRecordTypeKey());
        DynamicMessage.Builder recordBuilder = DynamicMessage.newBuilder(recordType.getDescriptor());
        SplitHelper.SizeInfo size = new SplitHelper.SizeInfo();
        for (int i = 0; i < recordType.getConstituents().size(); i++) {
            final SyntheticRecordType.Constituent constituent = recordType.getConstituents().get(i);
            final FDBIndexableRecord<? extends Message> constituentRecord = constituents.get(constituent.getName());
            if (constituentRecord == null) {
                constituentPrimaryKeys.add(null);
            } else {
                constituentPrimaryKeys.add(constituentRecord.getPrimaryKey());
                final Descriptors.FieldDescriptor field = recordType.getDescriptor().getFields().get(i);
                recordBuilder.setField(field, constituentRecord.getRecord());
                size.add(constituentRecord);
            }
        }

        if (recordType instanceof UnnestedRecordType) {
            final UnnestedRecordType unnestedRecordType = (UnnestedRecordType) recordType;
            final String parentName = unnestedRecordType.getParentConstituent().getName();
            Descriptors.FieldDescriptor positionsField = recordType.getDescriptor().findFieldByName(UnnestedRecordType.POSITIONS_FIELD);
            Descriptors.Descriptor positionsDescriptor = positionsField.getMessageType();
            DynamicMessage.Builder positionsBuilder = DynamicMessage.newBuilder(positionsDescriptor);
            for (Map.Entry<String, ? extends FDBIndexableRecord<? extends Message>> constituent : constituents.entrySet()) {
                if (parentName.equals(constituent.getKey())) {
                    continue;
                }
                long index = constituent.getValue().getPrimaryKey().getLong(0);
                positionsBuilder.setField(positionsDescriptor.findFieldByName(constituent.getKey()), index);
            }
            recordBuilder.setField(positionsField, positionsBuilder.build());
        }

        return new FDBSyntheticRecord(Tuple.fromList(constituentPrimaryKeys), recordType, recordBuilder.build(), size, constituents);
    }

    /**
     * Get the primary key for this synthetic record.
     * The primary key is the record type key for the synthetic record type, followed by the primary keys of each
     * of the constituent records as nested tuples.
     *
     * @return primary key for this record
     */
    @Nonnull
    @Override
    public Tuple getPrimaryKey() {
        return primaryKey;
    }

    @Nonnull
    @Override
    public SyntheticRecordType<?> getRecordType() {
        return recordType;
    }

    @Nonnull
    @Override
    public Message getRecord() {
        return protoRecord;
    }

    /**
     * Get the number of keys used to store this record.
     * For a synthetic record, this is the sum of the number of keys used to store each of the constituent records.
     *
     * @return number of keys
     */
    @Override
    public int getKeyCount() {
        return keyCount;
    }

    /**
     * Get the size in bytes of all keys used to store this record.
     * For a synthetic record, this is the sum of the sizes used to store each of the constituent records.
     *
     * @return size in bytes
     */
    @Override
    public int getKeySize() {
        return keySize;
    }

    /**
     * Get the size in bytes of all values used to store this record.
     * For a synthetic record, this is the sum of the sizes used to store each of the constituent records.
     *
     * @return size in bytes
     */
    @Override
    public int getValueSize() {
        return valueSize;
    }

    @Override
    public boolean isSplit() {
        return false;
    }

    @Override
    public boolean hasVersion() {
        return false;
    }

    @Nullable
    @Override
    public FDBRecordVersion getVersion() {
        return null;
    }

    @Override
    public boolean isVersionedInline() {
        return false;
    }

    /**
     * Get the constituent records of this record, which must all be stored records.
     *
     * @return the constituent records by constituent name
     * @throws RecordCoreException if a constituent is a synthetic record
     * @see #getIndexableConstituents()
     */
    @Nonnull
    @SuppressWarnings({"squid:S1452", "unchecked"})
    public Map<String, FDBStoredRecord<? extends Message>> getConstituents() {
        for (Map.Entry<String, FDBIndexableRecord<? extends Message>> constituent : constituents.entrySet()) {
            checkStoredConstituent(constituent.getKey(), constituent.getValue());
        }
        return (Map<String, FDBStoredRecord<? extends Message>>)(Map<String, ?>)constituents;
    }

    /**
     * Get a constituent record of this record, which must be a stored record.
     *
     * @param name the name of the constituent
     * @return the constituent record, or {@code null} if this record has no such constituent
     * @throws RecordCoreException if the constituent is a synthetic record
     * @see #getIndexableConstituent(String)
     */
    @Nullable
    @SuppressWarnings("squid:S1452")
    public FDBStoredRecord<? extends Message> getConstituent(@Nonnull String name) {
        final FDBIndexableRecord<? extends Message> constituent = constituents.get(name);
        checkStoredConstituent(name, constituent);
        return (FDBStoredRecord<? extends Message>)constituent;
    }

    /**
     * Get the constituent records of this record, each of which is either a stored record or a synthetic record.
     *
     * @return the constituent records by constituent name
     */
    @Nonnull
    @SuppressWarnings("squid:S1452")
    public Map<String, FDBIndexableRecord<? extends Message>> getIndexableConstituents() {
        return constituents;
    }

    /**
     * Get a constituent record of this record, which is either a stored record or a synthetic record.
     *
     * @param name the name of the constituent
     * @return the constituent record, or {@code null} if this record has no such constituent
     */
    @Nullable
    @SuppressWarnings("squid:S1452")
    public FDBIndexableRecord<? extends Message> getIndexableConstituent(@Nonnull String name) {
        return constituents.get(name);
    }

    private void checkStoredConstituent(@Nonnull String name, @Nullable FDBIndexableRecord<? extends Message> constituent) {
        if (constituent != null && !(constituent instanceof FDBStoredRecord<?>)) {
            throw new RecordCoreException("constituent is not a stored record")
                    .addLogInfo(LogMessageKeys.RECORD_TYPE, recordType.getName())
                    .addLogInfo(LogMessageKeys.CONSTITUENT, name);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        FDBSyntheticRecord that = (FDBSyntheticRecord)o;
        if (!TupleHelpers.equals(primaryKey, that.primaryKey)) {
            return false;
        }
        if (!recordType.getName().equals(that.recordType.getName())) {
            return false;
        }
        if (!protoRecord.equals(that.protoRecord)) {
            return false;
        }

        return this.keyCount == that.keyCount && this.keySize == that.keySize && this.valueSize == that.valueSize;
    }

    @Override
    public int hashCode() {
        return Objects.hash(primaryKey, recordType, protoRecord, constituents, keyCount, keySize, valueSize);
    }

    @Override
    public String toString() {
        StringBuilder str = new StringBuilder(getRecordType().getName());
        str.append(constituents);
        return str.toString();
    }

}
