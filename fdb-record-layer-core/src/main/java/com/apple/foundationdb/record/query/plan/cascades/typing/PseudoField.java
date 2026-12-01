/*
 * PseudoField.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2025 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.query.plan.cascades.typing;

import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.provider.foundationdb.FDBQueriedRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordVersion;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBSyntheticRecord;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.ZeroCopyByteString;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Map;
import java.util.function.Function;

public enum PseudoField {
    ROW_VERSION(Type.primitiveType(Type.TypeCode.VERSION, true), queriedRecord -> {
        final FDBRecordVersion version = queriedRecord.getVersion();
        return version == null ? null : ZeroCopyByteString.wrap(version.toBytes(false));
    }),
    ;

    @Nonnull
    private static final String PREFIX = "__";

    @Nonnull
    private final String fieldName;
    @Nonnull
    private final Type type;
    @Nonnull
    private final Function<FDBQueriedRecord<?>, Object> valueExtractor;

    PseudoField(@Nonnull Type type, @Nonnull Function<FDBQueriedRecord<?>, Object> valueExtractor) {
        this.fieldName = PREFIX + name();
        this.type = type;
        this.valueExtractor = valueExtractor;
    }

    @Nonnull
    public String getFieldName() {
        return fieldName;
    }

    @Nullable
    private Object extractProtoValue(@Nullable FDBQueriedRecord<?> queriedRecord) {
        if (queriedRecord == null) {
            return null;
        }
        return valueExtractor.apply(queriedRecord);
    }

    /**
     * Fills in this pseudo field of a queried record, if the desired type has it. If the record is synthetic, this
     * also fills it in for the nested records of its constituents that have it, such as the version of the parent of
     * an unnested record. A synthetic record is not stored itself, so only its constituents have a version.
     *
     * @param desiredType the type of the record being built
     * @param queriedRecord the queried record to take the value from
     * @param targetBuilder the builder of the record, holding a copy of the queried record
     */
    public void fillInIfApplicable(@Nonnull Type.Record desiredType, @Nullable FDBQueriedRecord<?> queriedRecord, @Nonnull Message.Builder targetBuilder) {
        if (queriedRecord == null) {
            return;
        }
        fillInField(desiredType, queriedRecord, targetBuilder);
        final FDBSyntheticRecord syntheticRecord = queriedRecord.getSyntheticRecord();
        if (syntheticRecord != null) {
            fillInConstituents(desiredType, syntheticRecord, targetBuilder);
        }
    }

    private void fillInConstituents(@Nonnull Type.Record desiredType, @Nonnull FDBSyntheticRecord syntheticRecord, @Nonnull Message.Builder targetBuilder) {
        final Map<String, Type.Record.Field> fieldNameMap = desiredType.getFieldNameFieldMap();
        for (Map.Entry<String, FDBStoredRecord<? extends Message>> constituent : syntheticRecord.getConstituents().entrySet()) {
            @Nullable Type.Record.Field constituentField = fieldNameMap.get(constituent.getKey());
            if (constituentField == null || !(constituentField.getFieldType() instanceof Type.Record constituentType)
                    || findField(constituentType) == null) {
                // Constituent not in desired type, or it does not have this pseudo field
                continue;
            }
            final Descriptors.FieldDescriptor constituentFieldDescriptor =
                    targetBuilder.getDescriptorForType().findFieldByName(constituentField.getFieldStorageName());
            if (constituentFieldDescriptor == null || !targetBuilder.hasField(constituentFieldDescriptor)) {
                // Constituent not in the record being built
                continue;
            }
            fillInIfApplicable(constituentType, FDBQueriedRecord.stored(constituent.getValue()),
                    targetBuilder.getFieldBuilder(constituentFieldDescriptor));
        }
    }

    @Nullable
    private Type.Record.Field findField(@Nonnull Type.Record desiredType) {
        @Nullable Type.Record.Field field = desiredType.getFieldNameFieldMap().get(fieldName);
        return field == null || !field.getFieldType().equals(type) ? null : field;
    }

    private void fillInField(@Nonnull Type.Record desiredType, @Nonnull FDBQueriedRecord<?> queriedRecord, @Nonnull Message.Builder targetBuilder) {
        @Nullable Type.Record.Field field = findField(desiredType);
        if (field == null) {
            // Field not in desired type
            return;
        }
        if (queriedRecord.getRecord().getDescriptorForType().findFieldByName(field.getFieldStorageName()) != null) {
            // Field is already defined in the record. Do not overwrite
            return;
        }
        @Nullable Object value = extractProtoValue(queriedRecord);
        if (value == null) {
            // Pseudo-field is not set. Nothing to do
            return;
        }

        // Set the appropriate field in the target field descriptor
        final Descriptors.FieldDescriptor targetFieldDescriptor = targetBuilder.getDescriptorForType().findFieldByName(field.getFieldStorageName());
        if (targetFieldDescriptor == null) {
            throw new RecordCoreException("pseudo-field definition missing from target builder")
                    .addLogInfo(LogMessageKeys.FIELD_NAME, fieldName)
                    .addLogInfo(LogMessageKeys.RECORD_TYPE, queriedRecord.getRecordType().getName());
        }
        targetBuilder.setField(targetFieldDescriptor, value);
    }

    @Nonnull
    public Type getType() {
        return type;
    }
}
