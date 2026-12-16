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
 * <p>The Javadoc of each method that adds a type also writes the type out with its synthetic constituents
 * expanded: {@code unnested(parent, nesting)} is an unnested type and {@code join((constituents), (condition))} a joined type,
 * where {@code _n} is the n-th constituent (or field) of the enclosing type.</p>
 *
 * <p>{@link #addAll} adds the first four types; {@value #OTHER_PAIR} and {@value #ENTRY_OTHER_PAIR} are added separately.</p>
 */
public final class CompositeSyntheticRecordTypesHelper {
    public static final String OUTER_ENTRY = "OuterEntry";
    public static final String ENTRY_OTHER = "EntryOther";
    public static final String OUTER_OTHER = "OuterOther";
    public static final String OUTER_OTHER_ENTRY = "OuterOtherEntry";
    public static final String OTHER_PAIR = "OtherPair";
    public static final String ENTRY_OTHER_PAIR = "EntryOtherPair";

    @Nonnull
    private static final KeyExpression ENTRIES = field("map").nest(field("entry", KeyExpression.FanType.FanOut));

    private CompositeSyntheticRecordTypesHelper() {
    }

    @Nonnull
    public static RecordMetaDataBuilder newMetaDataBuilder() {
        return RecordMetaData.newBuilder().setRecords(TestRecordsNestedMapProto.getDescriptor());
    }

    /**
     * Adds {@value #OUTER_ENTRY} synthetic record type. Case of simple single unnesting.
     * <pre>
     * OuterEntry = unnested(
     *     OuterRecord,
     *     _0.map.entry)
     * </pre>
     *
     * @param metaDataBuilder the metadata builder to add the type to
     * @return the builder of the added type
     */
    @Nonnull
    public static UnnestedRecordTypeBuilder addOuterEntry(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final UnnestedRecordTypeBuilder outerEntry = metaDataBuilder.addUnnestedRecordType(OUTER_ENTRY);
        outerEntry.addParentConstituent("outer", metaDataBuilder.getRecordType("OuterRecord"));
        outerEntry.addNestedConstituent("entry", TestRecordsNestedMapProto.MapRecord.Entry.getDescriptor(), "outer", ENTRIES);
        return outerEntry;
    }

    /**
     * Adds {@value #ENTRY_OTHER} synthetic record type. Case of `join` with `unnested`.
     * <pre>
     * EntryOther = join(
     *     (
     *         unnested(
     *             OuterRecord,
     *             _0.map.entry),
     *         OtherRecord
     *     ),
     *     (_0._1.int_value = _1.rec_id))
     * </pre>
     *
     * @param metaDataBuilder the metadata builder to add the type to
     * @return the builder of the added type
     */
    @Nonnull
    public static JoinedRecordTypeBuilder addEntryOther(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final JoinedRecordTypeBuilder entryOther = metaDataBuilder.addJoinedRecordType(ENTRY_OTHER);
        entryOther.addConstituent("oe", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        entryOther.addConstituent("other", metaDataBuilder.getRecordType("OtherRecord"));
        entryOther.addJoin("oe", field("entry").nest("int_value"), "other", field("rec_id"));
        return entryOther;
    }

    /**
     * Adds {@value #OUTER_OTHER} synthetic record type. Case of simple `join` of stored types.
     * <pre>
     * OuterOther = join(
     *     (
     *         OuterRecord,
     *         OtherRecord
     *     ),
     *     (_0.other_id = _1.rec_id))
     * </pre>
     *
     * @param metaDataBuilder the metadata builder to add the type to
     * @return the builder of the added type
     */
    @Nonnull
    public static JoinedRecordTypeBuilder addOuterOther(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final JoinedRecordTypeBuilder outerOther = metaDataBuilder.addJoinedRecordType(OUTER_OTHER);
        outerOther.addConstituent("outer", metaDataBuilder.getRecordType("OuterRecord"));
        outerOther.addConstituent("other", metaDataBuilder.getRecordType("OtherRecord"));
        outerOther.addJoin("outer", field("other_id"), "other", field("rec_id"));
        return outerOther;
    }

    /**
     * Adds {@value #OUTER_OTHER_ENTRY} synthetic record type. Case of `unnested` with `join`.
     * <pre>
     * OuterOtherEntry = unnested(
     *     join(
     *         (
     *             OuterRecord,
     *             OtherRecord
     *         ),
     *         (_0.other_id = _1.rec_id)),
     *     _0._0.map.entry)
     * </pre>
     *
     * @param metaDataBuilder the metadata builder to add the type to
     * @return the builder of the added type
     */
    @Nonnull
    public static UnnestedRecordTypeBuilder addOuterOtherEntry(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final UnnestedRecordTypeBuilder outerOtherEntry = metaDataBuilder.addUnnestedRecordType(OUTER_OTHER_ENTRY);
        outerOtherEntry.addParentConstituent("oo", metaDataBuilder.getSyntheticRecordType(OUTER_OTHER));
        outerOtherEntry.addNestedConstituent("entry", TestRecordsNestedMapProto.MapRecord.Entry.getDescriptor(), "oo",
                field("outer").nest(ENTRIES));
        return outerOtherEntry;
    }

    /**
     * Adds {@value #OTHER_PAIR} synthetic record type. Case of self `join` of a stored type.
     * <pre>
     * OtherPair = join(
     *     (
     *         OtherRecord,
     *         OtherRecord
     *     ),
     *     (_0.other_id = _1.rec_id))
     * </pre>
     *
     * @param metaDataBuilder the metadata builder to add the type to
     * @return the builder of the added type
     */
    @Nonnull
    public static JoinedRecordTypeBuilder addOtherPair(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final JoinedRecordTypeBuilder otherPair = metaDataBuilder.addJoinedRecordType(OTHER_PAIR);
        otherPair.addConstituent("first", metaDataBuilder.getRecordType("OtherRecord"));
        otherPair.addConstituent("second", metaDataBuilder.getRecordType("OtherRecord"));
        otherPair.addJoin("first", field("other_id"), "second", field("rec_id"));
        return otherPair;
    }

    /**
     * Adds {@value #ENTRY_OTHER_PAIR} synthetic record type. Case of `join` with `unnested` and `join`.
     * <pre>
     * EntryOtherPair = join(
     *     (
     *         unnested(
     *             OuterRecord,
     *             _0.map.entry),
     *         join(
     *             (
     *                 OtherRecord,
     *                 OtherRecord
     *             ),
     *             (_0.other_id = _1.rec_id))
     *     ),
     *     (_0._1.int_value = _1._0.rec_id))
     * </pre>
     *
     * @param metaDataBuilder the metadata builder to add the type to
     * @return the builder of the added type
     */
    @Nonnull
    public static JoinedRecordTypeBuilder addEntryOtherPair(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        final JoinedRecordTypeBuilder entryOtherPair = metaDataBuilder.addJoinedRecordType(ENTRY_OTHER_PAIR);
        entryOtherPair.addConstituent("oe", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        entryOtherPair.addConstituent("op", metaDataBuilder.getSyntheticRecordType(OTHER_PAIR));
        entryOtherPair.addJoin("oe", field("entry").nest("int_value"), "op", field("first").nest("rec_id"));
        return entryOtherPair;
    }

    /**
     * Add every type: {@value #OUTER_ENTRY}, {@value #ENTRY_OTHER}, {@value #OUTER_OTHER} and
     * {@value #OUTER_OTHER_ENTRY}.
     *
     * @param metaDataBuilder the metadata builder to add the types to
     */
    public static void addAll(@Nonnull RecordMetaDataBuilder metaDataBuilder) {
        addOuterEntry(metaDataBuilder);
        addEntryOther(metaDataBuilder);
        addOuterOther(metaDataBuilder);
        addOuterOtherEntry(metaDataBuilder);
    }
}
