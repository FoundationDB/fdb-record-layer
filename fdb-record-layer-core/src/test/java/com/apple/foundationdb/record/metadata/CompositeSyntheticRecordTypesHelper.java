/*
 * CompositeSyntheticRecordTypesHelper.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2026 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.TestRecordsNestedMapProto;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;

import javax.annotation.Nonnull;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;

/**
 * Synthetic record types over {@link TestRecordsNestedMapProto} that have other synthetic record types as
 * constituents, shared by the tests of composed synthetic record types.
 *
 * <ul>
 *     <li>{@value #OUTER_ENTRY}: each entry of an {@code OuterRecord}'s map, unnested.</li>
 *     <li>{@value #ENTRY_OTHER}: {@value #OUTER_ENTRY} joined with {@code OtherRecord} on
 *     {@code entry.int_value = rec_id}. Joining from {@code OtherRecord} uses {@value #OUTER_ENTRY_INT_VALUE_INDEX}.</li>
 *     <li>{@value #OUTER_OTHER}: {@code OuterRecord} joined with {@code OtherRecord} on {@code other_id = rec_id}.</li>
 *     <li>{@value #OUTER_OTHER_ENTRY}: each entry of the map of the {@code OuterRecord} in {@value #OUTER_OTHER},
 *     unnested.</li>
 * </ul>
 */
public final class CompositeSyntheticRecordTypesHelper {
    public static final String OUTER_ENTRY = "OuterEntry";
    public static final String ENTRY_OTHER = "EntryOther";
    public static final String OUTER_OTHER = "OuterOther";
    public static final String OUTER_OTHER_ENTRY = "OuterOtherEntry";
    public static final String OUTER_ENTRY_INT_VALUE_INDEX = "OuterEntry$int_value";
    public static final String OUTER_OTHER_ID_INDEX = "OuterRecord$other_id";
    public static final String ENTRY_OTHER_INDEX = "EntryOther$other_value_key";
    public static final String OUTER_OTHER_ENTRY_INDEX = "OuterOtherEntry$value_other_value";

    @Nonnull
    private static final KeyExpression ENTRIES = field("map").nest(field("entry", KeyExpression.FanType.FanOut));

    private CompositeSyntheticRecordTypesHelper() {
    }

    @Nonnull
    public static RecordMetaDataBuilder newMetaDataBuilder() {
        return RecordMetaData.newBuilder().setRecords(TestRecordsNestedMapProto.getDescriptor());
    }

    @Nonnull
    public static UnnestedRecordTypeBuilder addOuterEntry(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final UnnestedRecordTypeBuilder outerEntry = metaDataBuilder.addUnnestedRecordType(OUTER_ENTRY);
        outerEntry.addParentConstituent("outer", metaDataBuilder.getRecordType("OuterRecord"));
        outerEntry.addNestedConstituent("entry", TestRecordsNestedMapProto.MapRecord.Entry.getDescriptor(), "outer", ENTRIES);
        return outerEntry;
    }

    @Nonnull
    public static Index addOuterEntryIntValueIndex(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final Index index = new Index(OUTER_ENTRY_INT_VALUE_INDEX, field("entry").nest("int_value"));
        metaDataBuilder.addIndex(OUTER_ENTRY, index);
        return index;
    }

    @Nonnull
    public static JoinedRecordTypeBuilder addEntryOther(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final JoinedRecordTypeBuilder entryOther = metaDataBuilder.addJoinedRecordType(ENTRY_OTHER);
        entryOther.addConstituent("oe", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        entryOther.addConstituent("other", metaDataBuilder.getRecordType("OtherRecord"));
        entryOther.addJoin("oe", field("entry").nest("int_value"), "other", field("rec_id"));
        return entryOther;
    }

    @Nonnull
    public static JoinedRecordTypeBuilder addOuterOther(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        metaDataBuilder.addIndex("OuterRecord", new Index(OUTER_OTHER_ID_INDEX, field("other_id")));
        return addOuterOtherWithoutIndex(metaDataBuilder);
    }

    /**
     * Add {@value #OUTER_OTHER} without an index on {@code OuterRecord.other_id}, so joining from {@code OtherRecord}
     * scans {@code OuterRecord}s.
     *
     * @param metaDataBuilder the meta-data builder to add the type to
     * @return the new joined record type
     */
    @Nonnull
    public static JoinedRecordTypeBuilder addOuterOtherWithoutIndex(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final JoinedRecordTypeBuilder outerOther = metaDataBuilder.addJoinedRecordType(OUTER_OTHER);
        outerOther.addConstituent("outer", metaDataBuilder.getRecordType("OuterRecord"));
        outerOther.addConstituent("other", metaDataBuilder.getRecordType("OtherRecord"));
        outerOther.addJoin("outer", field("other_id"), "other", field("rec_id"));
        return outerOther;
    }

    @Nonnull
    public static UnnestedRecordTypeBuilder addOuterOtherEntry(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final UnnestedRecordTypeBuilder outerOtherEntry = metaDataBuilder.addUnnestedRecordType(OUTER_OTHER_ENTRY);
        outerOtherEntry.addParentConstituent("oo", metaDataBuilder.getSyntheticRecordType(OUTER_OTHER));
        outerOtherEntry.addNestedConstituent("entry", TestRecordsNestedMapProto.MapRecord.Entry.getDescriptor(), "oo",
                field("outer").nest(ENTRIES));
        return outerOtherEntry;
    }

    /**
     * Add an index on each of {@value #ENTRY_OTHER} and {@value #OUTER_OTHER_ENTRY}, which have synthetic constituents.
     *
     * @param metaDataBuilder the meta-data builder with the types to add the indexes to
     */
    public static void addComposedTypeIndexes(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        metaDataBuilder.addIndex(ENTRY_OTHER, new Index(ENTRY_OTHER_INDEX, Key.Expressions.concat(
                field("other").nest("other_value"),
                field("oe").nest(field("entry").nest("key")))));
        metaDataBuilder.addIndex(OUTER_OTHER_ENTRY, new Index(OUTER_OTHER_ENTRY_INDEX, Key.Expressions.concat(
                field("entry").nest("value"),
                field("oo").nest(field("other").nest("other_value")))));
    }

    /**
     * Add every type: {@value #OUTER_ENTRY} with its index, {@value #ENTRY_OTHER}, {@value #OUTER_OTHER} and
     * {@value #OUTER_OTHER_ENTRY}.
     *
     * @param metaDataBuilder the meta-data builder to add the types to
     */
    public static void addAll(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        addOuterEntry(metaDataBuilder);
        addOuterEntryIntValueIndex(metaDataBuilder);
        addEntryOther(metaDataBuilder);
        addOuterOther(metaDataBuilder);
        addOuterOtherEntry(metaDataBuilder);
    }
}
