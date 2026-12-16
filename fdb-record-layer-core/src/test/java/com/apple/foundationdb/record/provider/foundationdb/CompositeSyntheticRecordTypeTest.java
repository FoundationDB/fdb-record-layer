/*
 * CompositeSyntheticRecordTypeTest.java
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

package com.apple.foundationdb.record.provider.foundationdb;

import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.TestRecordsNestedMapProto;
import com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.RecordType;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.ENTRY_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_ENTRY;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests of synthetic records whose record types have other synthetic record types as constituents, using the types
 * of {@link CompositeSyntheticRecordTypesHelper}.
 */
@Tag(Tags.RequiresFDB)
class CompositeSyntheticRecordTypeTest extends FDBRecordStoreQueryTestBase {

    @Nonnull
    private static RecordMetaData compositeMetaData() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addAll(metaDataBuilder);
        return metaDataBuilder.build();
    }

    @Nonnull
    private static TestRecordsNestedMapProto.OuterRecord outerRecord(long recId, long otherId, long... entryIntValues) {
        final TestRecordsNestedMapProto.MapRecord.Builder map = TestRecordsNestedMapProto.MapRecord.newBuilder();
        for (int i = 0; i < entryIntValues.length; i++) {
            map.addEntryBuilder().setKey("k" + i).setValue("v" + recId + "_" + i).setIntValue(entryIntValues[i]);
        }
        return TestRecordsNestedMapProto.OuterRecord.newBuilder()
                .setRecId(recId)
                .setOtherId(otherId)
                .setMap(map)
                .build();
    }

    @Nonnull
    private static TestRecordsNestedMapProto.OtherRecord otherRecord(long recId) {
        return TestRecordsNestedMapProto.OtherRecord.newBuilder()
                .setRecId(recId)
                .setOtherValue("other" + recId)
                .build();
    }

    @Nonnull
    private SyntheticRecordType<?> syntheticType(@Nonnull String name) {
        return recordStore.getRecordMetaData().getSyntheticRecordType(name);
    }

    @Nonnull
    private Tuple outerEntryKey(long outerRecId, int entryPosition) {
        return Tuple.from(syntheticType(OUTER_ENTRY).getRecordTypeKey(), Tuple.from(outerRecId), Tuple.from(entryPosition));
    }

    @Nonnull
    private Tuple entryOtherKey(long outerRecId, int entryPosition, long otherRecId) {
        return Tuple.from(syntheticType(ENTRY_OTHER).getRecordTypeKey(), outerEntryKey(outerRecId, entryPosition), Tuple.from(otherRecId));
    }

    @Nonnull
    private Tuple outerOtherKey(long outerRecId, long otherRecId) {
        return Tuple.from(syntheticType(OUTER_OTHER).getRecordTypeKey(), Tuple.from(outerRecId), Tuple.from(otherRecId));
    }

    @Nonnull
    private Tuple outerOtherEntryKey(long outerRecId, long otherRecId, int entryPosition) {
        return Tuple.from(syntheticType(OUTER_OTHER_ENTRY).getRecordTypeKey(), outerOtherKey(outerRecId, otherRecId), Tuple.from(entryPosition));
    }

    @Nullable
    private FDBSyntheticRecord loadSynthetic(@Nonnull Tuple primaryKey, @Nonnull IndexOrphanBehavior orphanBehavior) {
        return recordStore.getContext().asyncToSync(FDBStoreTimer.Waits.WAIT_LOAD_RECORD,
                recordStore.loadSyntheticRecord(primaryKey, orphanBehavior));
    }

    private void saveRecords() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            recordStore.saveRecord(outerRecord(1L, 10L, 100L, 200L));
            recordStore.saveRecord(otherRecord(10L));
            recordStore.saveRecord(otherRecord(100L));
            commit(context);
        }
    }

    @Test
    void loadJoinedRecordWithUnnestedConstituent() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            final Tuple primaryKey = entryOtherKey(1L, 0, 100L);
            final FDBSyntheticRecord entryOther = loadSynthetic(primaryKey, IndexOrphanBehavior.ERROR);
            assertThat(entryOther).isNotNull();
            assertThat((Object)entryOther.getPrimaryKey()).isEqualTo(primaryKey);

            final FDBSyntheticRecord outerEntry = loadSynthetic(outerEntryKey(1L, 0), IndexOrphanBehavior.ERROR);
            final FDBStoredRecord<Message> other = recordStore.loadRecord(Tuple.from(100L));
            assertThat(entryOther.getConstituent("oe")).isEqualTo(outerEntry);
            assertThat(entryOther.getConstituent("other")).isEqualTo(other);
            assertThat(entryOther).isEqualTo(FDBSyntheticRecord.of(syntheticType(ENTRY_OTHER), Map.of("oe", outerEntry, "other", other)));

            // The message nests the whole inner synthetic record.
            final Message message = entryOther.getRecord();
            assertThat(message.getField(message.getDescriptorForType().findFieldByName("oe"))).isEqualTo(outerEntry.getRecord());

            // The constituent accessors return constituents of either kind, a synthetic one as a synthetic record.
            assertThat(entryOther.getConstituents()).containsOnlyKeys("oe", "other");
            assertThat(entryOther.getConstituent("oe")).isInstanceOf(FDBSyntheticRecord.class);
            assertThat(entryOther.getConstituent("other")).isInstanceOf(FDBStoredRecord.class);
            commit(context);
        }
    }

    @Test
    void loadUnnestedRecordWithJoinedParent() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            final FDBSyntheticRecord outerOtherEntry = loadSynthetic(outerOtherEntryKey(1L, 10L, 1), IndexOrphanBehavior.ERROR);
            assertThat(outerOtherEntry).isNotNull();
            final FDBSyntheticRecord outerOther = loadSynthetic(outerOtherKey(1L, 10L), IndexOrphanBehavior.ERROR);
            assertThat(outerOtherEntry.getConstituent("oo")).isEqualTo(outerOther);
            final FDBIndexableRecord<? extends Message> entry = outerOtherEntry.getConstituent("entry");
            assertThat(entry).isNotNull();
            assertThat(entry.getRecord()).isEqualTo(outerRecord(1L, 10L, 100L, 200L).getMap().getEntry(1));
            assertThat((Object)outerOtherEntry.getPrimaryKey()).isEqualTo(outerOtherEntryKey(1L, 10L, 1));
            commit(context);
        }
    }

    @ParameterizedTest
    @EnumSource(IndexOrphanBehavior.class)
    void loadWithMissingRecordInSyntheticConstituent(@Nonnull IndexOrphanBehavior orphanBehavior) {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            recordStore.deleteRecord(Tuple.from(1L));
            final List<Tuple> primaryKeys = List.of(
                    entryOtherKey(1L, 0, 100L),
                    outerOtherEntryKey(1L, 10L, 0));
            for (Tuple primaryKey : primaryKeys) {
                assertMissingConstituent(primaryKey, orphanBehavior);
            }
            commit(context);
        }
    }

    @ParameterizedTest
    @EnumSource(IndexOrphanBehavior.class)
    void loadWithMissingEntryInSyntheticConstituent(@Nonnull IndexOrphanBehavior orphanBehavior) {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            // The entry position is past the end of the map, so the inner record is missing.
            assertMissingConstituent(entryOtherKey(1L, 5, 100L), orphanBehavior);
            commit(context);
        }
    }

    private void assertMissingConstituent(@Nonnull Tuple primaryKey, @Nonnull IndexOrphanBehavior orphanBehavior) {
        switch (orphanBehavior) {
            case ERROR:
                assertThatThrownBy(() -> loadSynthetic(primaryKey, orphanBehavior)).isInstanceOf(RecordCoreException.class);
                break;
            case SKIP:
                assertThat(loadSynthetic(primaryKey, orphanBehavior)).isNull();
                break;
            case RETURN:
                final FDBSyntheticRecord shell = loadSynthetic(primaryKey, orphanBehavior);
                assertThat(shell).isNotNull();
                assertThat(shell.getConstituents()).isEmpty();
                break;
            default:
                throw new IllegalArgumentException("unknown orphan behavior");
        }
    }

    @Test
    void forEachStoredPrimaryKeyVisitsStoredRecordsRecursively() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            final List<String> visited = new ArrayList<>();
            syntheticType(ENTRY_OTHER).forEachStoredPrimaryKey(entryOtherKey(1L, 0, 100L),
                    (RecordType recordType, Tuple primaryKey) -> visited.add(recordType.getName() + primaryKey));
            syntheticType(OUTER_OTHER_ENTRY).forEachStoredPrimaryKey(outerOtherEntryKey(2L, 20L, 3),
                    (RecordType recordType, Tuple primaryKey) -> visited.add(recordType.getName() + primaryKey));
            assertThat(visited).containsExactly("OuterRecord(1)", "OtherRecord(100)", "OuterRecord(2)", "OtherRecord(20)");
            commit(context);
        }
    }

    @Test
    void queriedRecordOfSyntheticConstituentIsSynthetic() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            final FDBSyntheticRecord entryOther = loadSynthetic(entryOtherKey(1L, 0, 100L), IndexOrphanBehavior.ERROR);
            assertThat(entryOther).isNotNull();
            // The queried record only carries the index, so it does not have to be one of the meta-data.
            final Index index = new Index("EntryOther$other_rec_id", field("other").nest("rec_id"));
            final var indexEntry = new IndexEntry(index, Tuple.from(100L).addAll(entryOther.getPrimaryKey()), Tuple.from());
            final FDBQueriedRecord<Message> queried = FDBQueriedRecord.synthetic(index, indexEntry, entryOther);

            final FDBQueriedRecord<Message> oe = queried.getConstituent("oe");
            assertThat(oe).isNotNull();
            assertThat(oe.getSyntheticRecord()).isEqualTo(entryOther.getConstituent("oe"));
            assertThat((Object)oe.getPrimaryKey()).isEqualTo(outerEntryKey(1L, 0));
            assertThat(oe.getStoredRecord()).isNull();

            final FDBQueriedRecord<Message> other = queried.getConstituent("other");
            assertThat(other).isNotNull();
            assertThat(other.getStoredRecord()).isEqualTo(entryOther.getConstituent("other"));
            commit(context);
        }
    }
}
