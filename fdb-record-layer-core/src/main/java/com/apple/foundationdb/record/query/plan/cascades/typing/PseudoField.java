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
import com.google.common.base.Verify;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.ZeroCopyByteString;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.EnumMap;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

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

    /**
     * Fills in the pseudo fields of the record built from a queried record. A pseudo field holds data of a
     * stored record that is not part of its message, such as its version. A synthetic record is not stored itself, but
     * its constituents are, so for a synthetic record this also fills in the pseudo fields of the nested record of each
     * constituent. A constituent is always a stored record, so there are no further levels to fill in.
     *
     * @param recordType the type of the record being built
     * @param queriedRecord the queried record
     * @param builder the builder of the record, holding a copy of the queried record
     */
    public static void fillAllPseudoFieldValues(@Nonnull final Type.Record recordType,
                                                @Nonnull final FDBQueriedRecord<?> queriedRecord,
                                                @Nonnull final Message.Builder builder) {
        pseudoFieldsOf(recordType).forEach((pseudoField, field) ->
                pseudoField.fillInIfApplicable(field, queriedRecord, builder));

        final FDBSyntheticRecord syntheticRecord = queriedRecord.getSyntheticRecord();
        if (syntheticRecord == null) {
            return;
        }
        final Map<String, Type.Record.Field> fieldsByStorageName = recordType.getFields().stream()
                .filter(field -> field.getFieldStorageNameOptional().isPresent())
                .collect(Collectors.toMap(Type.Record.Field::getFieldStorageName, Function.identity()));
        for (final Map.Entry<String, FDBStoredRecord<? extends Message>> constituent : syntheticRecord.getConstituents().entrySet()) {
            final Type.Record.Field field = Verify.verifyNotNull(fieldsByStorageName.get(constituent.getKey()),
                    "no field for constituent %s", constituent.getKey());
            Verify.verify(field.getFieldType() instanceof Type.Record,
                    "field of constituent %s is not a record", constituent.getKey());
            final Type.Record constituentType = (Type.Record) field.getFieldType();
            final Map<PseudoField, Type.Record.Field> constituentPseudoFields = pseudoFieldsOf(constituentType);
            if (constituentPseudoFields.isEmpty()) {
                continue;
            }
            final Descriptors.FieldDescriptor fieldDescriptor =
                    Verify.verifyNotNull(builder.getDescriptorForType().findFieldByName(field.getFieldStorageName()),
                            "no field descriptor for constituent %s", constituent.getKey());
            Verify.verify(builder.hasField(fieldDescriptor), "record of constituent %s is not set", constituent.getKey());
            final Message.Builder constituentBuilder = builder.getFieldBuilder(fieldDescriptor);
            final FDBQueriedRecord<?> constituentRecord = FDBQueriedRecord.stored(constituent.getValue());
            constituentPseudoFields.forEach((pseudoField, pseudoFieldInType) ->
                    pseudoField.fillInIfApplicable(pseudoFieldInType, constituentRecord, constituentBuilder));
        }
    }

    /**
     * Finds the pseudo fields a record type has.
     *
     * @param recordType the record type
     * @return the field of the record type for each pseudo field it has, by name and type
     */
    @Nonnull
    private static Map<PseudoField, Type.Record.Field> pseudoFieldsOf(@Nonnull final Type.Record recordType) {
        final Map<String, Type.Record.Field> fieldNameMap = recordType.getFieldNameFieldMap();
        final Map<PseudoField, Type.Record.Field> pseudoFields = new EnumMap<>(PseudoField.class);
        for (final PseudoField pseudoField : values()) {
            @Nullable final Type.Record.Field field = fieldNameMap.get(pseudoField.getFieldName());
            if (field != null && field.getFieldType().equals(pseudoField.getType())) {
                pseudoFields.put(pseudoField, field);
            }
        }
        return pseudoFields;
    }

    private void fillInIfApplicable(@Nonnull Type.Record.Field field, @Nonnull FDBQueriedRecord<?> queriedRecord, @Nonnull Message.Builder targetBuilder) {
        if (queriedRecord.getRecord().getDescriptorForType().findFieldByName(field.getFieldStorageName()) != null) {
            // Field is already defined in the record. Do not overwrite
            return;
        }
        @Nullable Object value = valueExtractor.apply(queriedRecord);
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
