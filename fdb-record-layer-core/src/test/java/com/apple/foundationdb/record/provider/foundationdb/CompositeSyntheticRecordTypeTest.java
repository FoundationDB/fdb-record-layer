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
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.RecordMetaDataProvider;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecordsNestedMapProto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.JoinedRecordTypeBuilder;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.RecordType;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.metadata.UnnestedRecordTypeBuilder;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.record.query.expressions.Query;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordFromStoredRecordPlan;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordMultiStepPlan;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordPlanner;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.ENTRY_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_ENTRY;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY;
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
    private static TestRecordsNestedMapProto.OtherRecord otherRecord(long recId, long otherId) {
        return otherRecord(recId).toBuilder().setOtherId(otherId).build();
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
        saveRecords(compositeMetaData());
    }

    private void saveRecords(@Nonnull RecordMetaData metaData) {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, metaData);
            recordStore.saveRecord(outerRecord(1L, 10L, 100L, 200L));
            recordStore.saveRecord(outerRecord(2L, 100L, 10L, 100L));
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
            final var index = recordStore.getRecordMetaData().getIndex(CompositeSyntheticRecordTypesHelper.OUTER_ENTRY_INT_VALUE_INDEX);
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

    /**
     * The primary keys of every record of each composed type for the records saved by {@link #saveRecords()}.
     */
    @Nonnull
    private Map<String, Set<Tuple>> expectedPrimaryKeys() {
        return Map.of(
                OUTER_ENTRY, Set.of(outerEntryKey(1L, 0), outerEntryKey(1L, 1), outerEntryKey(2L, 0), outerEntryKey(2L, 1)),
                ENTRY_OTHER, Set.of(entryOtherKey(1L, 0, 100L), entryOtherKey(2L, 0, 10L), entryOtherKey(2L, 1, 100L)),
                OUTER_OTHER, Set.of(outerOtherKey(1L, 10L), outerOtherKey(2L, 100L)),
                OUTER_OTHER_ENTRY, Set.of(outerOtherEntryKey(1L, 10L, 0), outerOtherEntryKey(1L, 10L, 1),
                        outerOtherEntryKey(2L, 100L, 0), outerOtherEntryKey(2L, 100L, 1)));
    }

    @Nonnull
    private List<FDBSyntheticRecord> execute(@Nonnull SyntheticRecordFromStoredRecordPlan plan, @Nonnull FDBIndexableRecord<Message> record) {
        return recordStore.getContext().asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, plan.execute(recordStore, record).asList());
    }

    @Nonnull
    private static Set<Tuple> primaryKeys(@Nonnull List<FDBSyntheticRecord> records) {
        return records.stream().map(FDBSyntheticRecord::getPrimaryKey).collect(Collectors.toSet());
    }

    @Test
    void scanForTypeGeneratesRecordsOfComposedTypes() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            final SyntheticRecordPlanner planner = new SyntheticRecordPlanner(recordStore);
            for (Map.Entry<String, Set<Tuple>> expected : expectedPrimaryKeys().entrySet()) {
                final List<FDBSyntheticRecord> records = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        planner.scanForType(syntheticType(expected.getKey())).execute(recordStore).asList());
                assertThat(primaryKeys(records)).as(expected.getKey()).isEqualTo(expected.getValue());
                for (FDBSyntheticRecord record : records) {
                    assertThat(record).isEqualTo(loadSynthetic(record.getPrimaryKey(), IndexOrphanBehavior.ERROR));
                }
            }
            commit(context);
        }
    }

    @Test
    void joinFromSyntheticConstituent() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            final JoinedRecordType entryOther = (JoinedRecordType)syntheticType(ENTRY_OTHER);
            final SyntheticRecordFromStoredRecordPlan plan = new SyntheticRecordPlanner(recordStore)
                    .forJoinConstituent(entryOther, entryOther.getConstituents().get(0));
            final FDBSyntheticRecord outerEntry = loadSynthetic(outerEntryKey(2L, 1), IndexOrphanBehavior.ERROR);
            assertThat(outerEntry).isNotNull();
            assertThat(primaryKeys(execute(plan, outerEntry))).containsExactly(entryOtherKey(2L, 1, 100L));
            commit(context);
        }
    }

    /**
     * Join from {@code OtherRecord} 100 to the {@code OuterEntry} records whose {@code entry.int_value} is 100.
     */
    private void assertJoinToSyntheticConstituent() {
        final JoinedRecordType entryOther = (JoinedRecordType)syntheticType(ENTRY_OTHER);
        final SyntheticRecordFromStoredRecordPlan plan = new SyntheticRecordPlanner(recordStore)
                .forJoinConstituent(entryOther, entryOther.getConstituents().get(1));
        final List<FDBSyntheticRecord> records = execute(plan, recordStore.loadRecord(Tuple.from(100L)));
        assertThat(primaryKeys(records)).containsExactlyInAnyOrder(entryOtherKey(1L, 0, 100L), entryOtherKey(2L, 1, 100L));
        for (FDBSyntheticRecord record : records) {
            assertThat(record.getConstituent("oe")).isInstanceOf(FDBSyntheticRecord.class);
        }
    }

    @Test
    void joinToSyntheticConstituentLooksUpStoredRecords() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            assertJoinToSyntheticConstituent();
            commit(context);
        }
    }

    @Test
    void joinToSyntheticConstituentWithDisabledIndexStillJoins() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            // The lookup generates OuterEntry records from OuterRecord records, so it does not need the index on OuterEntry.
            context.asyncToSync(FDBStoreTimer.Waits.WAIT_INDEX_OPERATION,
                    recordStore.markIndexDisabled(CompositeSyntheticRecordTypesHelper.OUTER_ENTRY_INT_VALUE_INDEX));
            assertJoinToSyntheticConstituent();
            commit(context);
        }
    }


    @Test
    void storedRecordTypesForIndexOnComposedTypes() {
        final RecordMetaData metaData = compositeMetaData();
        final Index index = metaData.getIndex(CompositeSyntheticRecordTypesHelper.OUTER_ENTRY_INT_VALUE_INDEX);
        // Records of EntryOther are generated from OtherRecord, and those of OuterOtherEntry from the OuterRecord that
        // OuterOther records are generated from.
        assertThat(SyntheticRecordPlanner.storedRecordTypesForIndex(metaData, index, List.of(metaData.getSyntheticRecordType(ENTRY_OTHER))))
                .containsExactly(metaData.getRecordType("OtherRecord"));
        assertThat(SyntheticRecordPlanner.storedRecordTypesForIndex(metaData, index, List.of(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY))))
                .containsExactly(metaData.getRecordType("OuterRecord"));
    }

    @Nonnull
    private static RecordMetaData compositeMetaDataWithIndexes() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addAll(metaDataBuilder);
        CompositeSyntheticRecordTypesHelper.addComposedTypeIndexes(metaDataBuilder);
        return metaDataBuilder.build();
    }

    private static final String OTHER_PAIR = "OtherPair";
    private static final String ENTRY_OTHER_PAIR = "EntryOtherPair";
    private static final String ENTRY_OTHER_ENTRY = "EntryOtherEntry";
    private static final String ENTRY_OTHER_PAIR_INDEX = "EntryOtherPair$second_value_key";
    private static final String ENTRY_OTHER_ENTRY_INDEX = "EntryOtherEntry$value_other_value";

    /**
     * The meta-data of {@link #compositeMetaDataWithIndexes()} with more composed types. It adds:
     * <ul>
     *     <li>{@value #OTHER_PAIR}, a stored self-join of {@code OtherRecord}, without an index;</li>
     *     <li>{@value #ENTRY_OTHER_PAIR}, a join of two synthetic constituents, {@value CompositeSyntheticRecordTypesHelper#OUTER_ENTRY}
     *     and {@value #OTHER_PAIR}, so that {@value CompositeSyntheticRecordTypesHelper#OUTER_ENTRY} feeds two joined types;</li>
     *     <li>{@value #ENTRY_OTHER_ENTRY}, which unnests {@value CompositeSyntheticRecordTypesHelper#ENTRY_OTHER}, three
     *     levels deep.</li>
     * </ul>
     */
    @Nonnull
    private static RecordMetaData deeperAndWiderMetaData() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addAll(metaDataBuilder);
        CompositeSyntheticRecordTypesHelper.addComposedTypeIndexes(metaDataBuilder);
        final JoinedRecordTypeBuilder otherPair = metaDataBuilder.addJoinedRecordType(OTHER_PAIR);
        otherPair.addConstituent("first", metaDataBuilder.getRecordType("OtherRecord"));
        otherPair.addConstituent("second", metaDataBuilder.getRecordType("OtherRecord"));
        otherPair.addJoin("first", Key.Expressions.field("other_id"), "second", Key.Expressions.field("rec_id"));
        final JoinedRecordTypeBuilder entryOtherPair = metaDataBuilder.addJoinedRecordType(ENTRY_OTHER_PAIR);
        entryOtherPair.addConstituent("oe", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        entryOtherPair.addConstituent("op", metaDataBuilder.getSyntheticRecordType(OTHER_PAIR));
        entryOtherPair.addJoin("oe", Key.Expressions.field("entry").nest("int_value"), "op", Key.Expressions.field("first").nest("rec_id"));
        metaDataBuilder.addIndex(ENTRY_OTHER_PAIR, new Index(ENTRY_OTHER_PAIR_INDEX, Key.Expressions.concat(
                Key.Expressions.field("op").nest(Key.Expressions.field("second").nest("other_value")),
                Key.Expressions.field("oe").nest(Key.Expressions.field("entry").nest("key")))));
        final UnnestedRecordTypeBuilder entryOtherEntry = metaDataBuilder.addUnnestedRecordType(ENTRY_OTHER_ENTRY);
        entryOtherEntry.addParentConstituent("eo", metaDataBuilder.getSyntheticRecordType(ENTRY_OTHER));
        entryOtherEntry.addNestedConstituent("entry", TestRecordsNestedMapProto.MapRecord.Entry.getDescriptor(), "eo",
                Key.Expressions.field("oe").nest(Key.Expressions.field("outer").nest(
                        Key.Expressions.field("map").nest(Key.Expressions.field("entry", KeyExpression.FanType.FanOut)))));
        metaDataBuilder.addIndex(ENTRY_OTHER_ENTRY, new Index(ENTRY_OTHER_ENTRY_INDEX, Key.Expressions.concat(
                Key.Expressions.field("entry").nest("value"),
                Key.Expressions.field("eo").nest(Key.Expressions.field("other").nest("other_value")))));
        return metaDataBuilder.build();
    }

    /**
     * Check that every index on a synthetic record type holds exactly the entries of the records of that type that the
     * stored records generate.
     */
    private void assertSyntheticIndexesMatchRecords() {
        final SyntheticRecordPlanner planner = new SyntheticRecordPlanner(recordStore);
        for (SyntheticRecordType<?> syntheticRecordType : recordStore.getRecordMetaData().getSyntheticRecordTypes().values()) {
            if (syntheticRecordType.getIndexes().isEmpty()) {
                continue;
            }
            final List<FDBSyntheticRecord> records = recordStore.getContext().asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                    planner.scanForType(syntheticRecordType).execute(recordStore).asList());
            for (Index index : syntheticRecordType.getIndexes()) {
                final List<Tuple> expected = new ArrayList<>();
                for (FDBSyntheticRecord record : records) {
                    for (Key.Evaluated key : index.getRootExpression().evaluate(record)) {
                        expected.add(key.toTuple().addAll(record.getPrimaryKey()));
                    }
                }
                final List<Tuple> actual = recordStore.getContext().asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        recordStore.scanIndex(index, IndexScanType.BY_VALUE, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                                .map(IndexEntry::getKey)
                                .asList());
                assertThat(actual).as(index.getName()).containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }

    @Test
    void maintainIndexesOnComposedTypes() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            recordStore.saveRecord(outerRecord(1L, 10L, 100L, 200L));
            recordStore.saveRecord(otherRecord(10L));
            recordStore.saveRecord(otherRecord(100L));
            assertSyntheticIndexesMatchRecords();
            recordStore.saveRecord(outerRecord(2L, 100L, 10L, 100L));
            recordStore.saveRecord(otherRecord(200L));
            assertSyntheticIndexesMatchRecords();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX)).hasSize(4);
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX)).hasSize(4);
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            // Change a join key and an indexed field of an inner record, and drop an entry.
            recordStore.saveRecord(outerRecord(1L, 100L, 10L));
            assertSyntheticIndexesMatchRecords();
            // Change an indexed field of a stored constituent joined to synthetic constituents.
            recordStore.saveRecord(otherRecord(100L).toBuilder().setOtherValue("changed").build());
            assertSyntheticIndexesMatchRecords();
            recordStore.deleteRecord(Tuple.from(10L));
            assertSyntheticIndexesMatchRecords();
            recordStore.deleteRecord(Tuple.from(2L));
            assertSyntheticIndexesMatchRecords();
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            assertSyntheticIndexesMatchRecords();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX)).isEmpty();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX))
                    .containsExactly(Tuple.from("v1_0", "changed").addAll(outerOtherEntryKey(1L, 100L, 0)));
            commit(context);
        }
    }

    @Nonnull
    private List<Tuple> scanIndexKeys(@Nonnull String indexName) {
        return recordStore.getContext().asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                recordStore.scanIndex(recordStore.getRecordMetaData().getIndex(indexName), IndexScanType.BY_VALUE,
                        TupleRange.ALL, null, ScanProperties.FORWARD_SCAN).map(IndexEntry::getKey).asList());
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 7L, 42L, 1066L})
    void maintainIndexesOnComposedTypesUnderRandomChanges(long seed) {
        final Random random = new Random(seed);
        for (int batch = 0; batch < 4; batch++) {
            try (FDBRecordContext context = openContext()) {
                createOrOpenRecordStore(context, deeperAndWiderMetaData());
                for (int i = 0; i < 15; i++) {
                    // OuterRecords have ids 1 to 5 and OtherRecords 101 to 105, so that a save never replaces a record
                    // of the other type.
                    final long outerId = 1L + random.nextInt(5);
                    final long otherId = 101L + random.nextInt(5);
                    switch (random.nextInt(4)) {
                        case 0:
                            final long[] entryIntValues = new long[random.nextInt(4)];
                            for (int j = 0; j < entryIntValues.length; j++) {
                                entryIntValues[j] = 101L + random.nextInt(5);
                            }
                            recordStore.saveRecord(outerRecord(outerId, 101L + random.nextInt(5), entryIntValues));
                            break;
                        case 1:
                            // An OtherRecord never joins itself in OtherPair: a stored self-join cannot generate the old record
                            // of a record joined to itself exactly.
                            final long pairedId = 101L + (otherId - 101L + 1L + random.nextInt(4)) % 5L;
                            recordStore.saveRecord(otherRecord(otherId, pairedId).toBuilder().setOtherValue("o" + random.nextInt(3)).build());
                            break;
                        case 2:
                            recordStore.deleteRecord(Tuple.from(outerId));
                            break;
                        default:
                            recordStore.deleteRecord(Tuple.from(otherId));
                            break;
                    }
                }
                assertSyntheticIndexesMatchRecords();
                commit(context);
            }
        }
    }

    @Test
    void maintainIndexesOnDeeperAndWiderComposedTypes() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, deeperAndWiderMetaData());
            recordStore.saveRecord(outerRecord(1L, 10L, 10L, 20L));
            recordStore.saveRecord(outerRecord(2L, 20L, 20L));
            recordStore.saveRecord(otherRecord(10L, 20L));
            recordStore.saveRecord(otherRecord(20L, 30L));
            recordStore.saveRecord(otherRecord(30L, 10L));
            assertSyntheticIndexesMatchRecords();
            // Entries 10 and 20 of OuterRecord 1 and entry 20 of OuterRecord 2 each join one OtherPair.
            assertThat(scanIndexKeys(ENTRY_OTHER_PAIR_INDEX)).hasSize(3);
            // Two EntryOther records of OuterRecord 1 with its two entries, and one of OuterRecord 2 with its one entry.
            assertThat(scanIndexKeys(ENTRY_OTHER_ENTRY_INDEX)).hasSize(5);
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, deeperAndWiderMetaData());
            // Change the entries of an OuterRecord, which feeds both joined types over OuterEntry and the type three levels deep.
            recordStore.saveRecord(outerRecord(1L, 10L, 20L, 30L));
            assertSyntheticIndexesMatchRecords();
            // Change the pair and an indexed field of an OtherRecord, which is on both sides of OtherPair.
            recordStore.saveRecord(otherRecord(20L, 10L).toBuilder().setOtherValue("changed").build());
            assertSyntheticIndexesMatchRecords();
            recordStore.deleteRecord(Tuple.from(30L));
            assertSyntheticIndexesMatchRecords();
            recordStore.deleteRecord(Tuple.from(2L));
            assertSyntheticIndexesMatchRecords();
            commit(context);
        }
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, deeperAndWiderMetaData());
            assertSyntheticIndexesMatchRecords();
            // Entry 20 of OuterRecord 1 joins OtherPair (20, 10).
            assertThat(scanIndexKeys(ENTRY_OTHER_PAIR_INDEX)).hasSize(1);
            commit(context);
        }
    }

    @Test
    void maintenancePlanOrdersDeeperAndWiderTypes() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, deeperAndWiderMetaData());
            final SyntheticRecordPlanner planner = new SyntheticRecordPlanner(recordStore);
            final RecordMetaData metaData = recordStore.getRecordMetaData();

            final List<String> outerSteps = steps(planner.fromStoredType(metaData.getRecordType("OuterRecord")));
            assertThat(outerSteps).containsExactlyInAnyOrder(OUTER_ENTRY + "*[OuterRecord]",
                    ENTRY_OTHER + "*[" + OUTER_ENTRY + "]", ENTRY_OTHER_PAIR + "*[" + OUTER_ENTRY + "]",
                    ENTRY_OTHER_ENTRY + "*[" + ENTRY_OTHER + "]",
                    OUTER_OTHER + "[OuterRecord]", OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]");
            // OuterEntry feeds two joined types, and EntryOther feeds the type three levels deep.
            assertThat(outerSteps.indexOf(ENTRY_OTHER + "*[" + OUTER_ENTRY + "]")).isGreaterThan(outerSteps.indexOf(OUTER_ENTRY + "*[OuterRecord]"));
            assertThat(outerSteps.indexOf(ENTRY_OTHER_PAIR + "*[" + OUTER_ENTRY + "]")).isGreaterThan(outerSteps.indexOf(OUTER_ENTRY + "*[OuterRecord]"));
            assertThat(outerSteps.indexOf(ENTRY_OTHER_ENTRY + "*[" + ENTRY_OTHER + "]")).isGreaterThan(outerSteps.indexOf(ENTRY_OTHER + "*[" + OUTER_ENTRY + "]"));

            // The join of two synthetic constituents is generated from the one that contains OtherRecord.
            final List<String> otherSteps = steps(planner.fromStoredType(metaData.getRecordType("OtherRecord")));
            assertThat(otherSteps).containsExactlyInAnyOrder(OTHER_PAIR + "[OtherRecord]",
                    ENTRY_OTHER_PAIR + "*[" + OTHER_PAIR + "]", ENTRY_OTHER + "*[OtherRecord]",
                    ENTRY_OTHER_ENTRY + "*[" + ENTRY_OTHER + "]",
                    OUTER_OTHER + "[OtherRecord]", OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]");
            assertThat(otherSteps.indexOf(ENTRY_OTHER_PAIR + "*[" + OTHER_PAIR + "]")).isGreaterThan(otherSteps.indexOf(OTHER_PAIR + "[OtherRecord]"));
            assertThat(otherSteps.indexOf(ENTRY_OTHER_ENTRY + "*[" + ENTRY_OTHER + "]")).isGreaterThan(otherSteps.indexOf(ENTRY_OTHER + "*[OtherRecord]"));
            commit(context);
        }
    }

    @Test
    void maintenancePlanGeneratesThroughUnindexedTypes() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            final SyntheticRecordPlanner planner = new SyntheticRecordPlanner(recordStore);
            final RecordMetaData metaData = recordStore.getRecordMetaData();

            // OuterOther has no index, but OuterOtherEntry, which is generated from it, does.
            assertThat(steps(planner.fromStoredType(metaData.getRecordType("OtherRecord"))))
                    .containsExactlyInAnyOrder(ENTRY_OTHER + "*[OtherRecord]", OUTER_OTHER + "[OtherRecord]",
                            OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]");
            final List<String> outerSteps = steps(planner.fromStoredType(metaData.getRecordType("OuterRecord")));
            assertThat(outerSteps).containsExactlyInAnyOrder(OUTER_ENTRY + "*[OuterRecord]", ENTRY_OTHER + "*[" + OUTER_ENTRY + "]",
                    OUTER_OTHER + "[OuterRecord]", OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]");
            // Each type comes after the types it is generated from.
            assertThat(outerSteps.indexOf(ENTRY_OTHER + "*[" + OUTER_ENTRY + "]")).isGreaterThan(outerSteps.indexOf(OUTER_ENTRY + "*[OuterRecord]"));
            assertThat(outerSteps.indexOf(OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]")).isGreaterThan(outerSteps.indexOf(OUTER_OTHER + "[OuterRecord]"));

            // With the index on OuterOtherEntry disabled, nothing needs OuterOther records either.
            context.asyncToSync(FDBStoreTimer.Waits.WAIT_INDEX_OPERATION,
                    recordStore.markIndexDisabled(CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX));
            assertThat(steps(new SyntheticRecordPlanner(recordStore).fromStoredType(metaData.getRecordType("OtherRecord"))))
                    .containsExactly(ENTRY_OTHER + "*[OtherRecord]");
            commit(context);
        }
    }

    @Test
    void maintenancePlanRejectsConstituentsOfDifferentTypesSharingStoredType() {
        // The meta-data validator rejects this type, so the meta-data is built without validation.
        final RecordMetaDataBuilder metaDataBuilder = unvalidatedOuterEntryAndOuterOther();
        final JoinedRecordTypeBuilder diamond = metaDataBuilder.addJoinedRecordType("Diamond");
        diamond.addConstituent("oe", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        diamond.addConstituent("oo", metaDataBuilder.getSyntheticRecordType(OUTER_OTHER));
        diamond.addJoin("oe", Key.Expressions.field("outer").nest("rec_id"), "oo", Key.Expressions.field("outer").nest("rec_id"));
        metaDataBuilder.addIndex("Diamond", new Index("Diamond$key", Key.Expressions.field("oe").nest(Key.Expressions.field("entry").nest("key"))));
        assertMaintenancePlanFails(metaDataBuilder.build(false), "affected constituents of synthetic record type have different types");
    }

    @Test
    void maintenancePlanRejectsSelfJoinOfSyntheticType() {
        // The meta-data validator rejects this type, so the meta-data is built without validation.
        final RecordMetaDataBuilder metaDataBuilder = unvalidatedOuterEntryAndOuterOther();
        final JoinedRecordTypeBuilder entryPair = metaDataBuilder.addJoinedRecordType("EntryPair");
        entryPair.addConstituent("first", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        entryPair.addConstituent("second", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        entryPair.addJoin("first", Key.Expressions.field("outer").nest("rec_id"), "second", Key.Expressions.field("outer").nest("rec_id"));
        metaDataBuilder.addIndex("EntryPair", new Index("EntryPair$key", Key.Expressions.field("first").nest(Key.Expressions.field("entry").nest("key"))));
        assertMaintenancePlanFails(metaDataBuilder.build(false), "constituents of synthetic record type share a synthetic record type");
    }

    @Nonnull
    private static RecordMetaDataBuilder unvalidatedOuterEntryAndOuterOther() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addOuterEntry(metaDataBuilder);
        CompositeSyntheticRecordTypesHelper.addOuterOtherWithoutIndex(metaDataBuilder);
        return metaDataBuilder;
    }

    private void assertMaintenancePlanFails(@Nonnull RecordMetaData metaData, @Nonnull String message) {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, metaData);
            final SyntheticRecordPlanner planner = new SyntheticRecordPlanner(recordStore);
            assertThatThrownBy(() -> planner.fromStoredType(metaData.getRecordType("OuterRecord")))
                    .isInstanceOf(RecordCoreException.class)
                    .hasMessageContaining(message);
        }
    }

    @Nonnull
    private static List<String> steps(@Nullable SyntheticRecordMultiStepPlan plan) {
        assertThat(plan).isNotNull();
        return plan.steps().stream()
                .map(step -> step.recordType().getName() + (step.maintained() ? "*" : "")
                        + "[" + step.sourceRecordType() + "]")
                .collect(Collectors.toList());
    }

    @Test
    void deleteRecordsWhereWithIndexOnComposedTypeFails() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addOuterOtherWithoutIndex(metaDataBuilder);
        CompositeSyntheticRecordTypesHelper.addOuterOtherEntry(metaDataBuilder);
        metaDataBuilder.addIndex(OUTER_OTHER_ENTRY, new Index("OuterOtherEntry$key", Key.Expressions.field("entry").nest("key")));
        final RecordMetaData metaData = metaDataBuilder.build();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, metaData);
            recordStore.saveRecord(outerRecord(1L, 10L, 100L));
            recordStore.saveRecord(otherRecord(10L));
            assertThatThrownBy(() -> recordStore.deleteRecordsWhere(Query.field("rec_id").equalsValue(1L)))
                    .isInstanceOf(Query.InvalidExpressionException.class)
                    .hasMessageContaining("OuterOtherEntry$key");
            commit(context);
        }
    }

    /**
     * Open the store with the indexes on composed types, mark those indexes disabled, and save records, so the indexes
     * have to be built.
     */
    private void saveRecordsWithComposedTypeIndexesDisabled(@Nonnull String... otherDisabledIndexes) {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            for (String indexName : List.of(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX, CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX)) {
                context.asyncToSync(FDBStoreTimer.Waits.WAIT_INDEX_OPERATION, recordStore.markIndexDisabled(indexName));
            }
            for (String indexName : otherDisabledIndexes) {
                context.asyncToSync(FDBStoreTimer.Waits.WAIT_INDEX_OPERATION, recordStore.markIndexDisabled(indexName));
            }
            recordStore.saveRecord(outerRecord(1L, 10L, 100L, 200L));
            recordStore.saveRecord(outerRecord(2L, 100L, 10L, 100L));
            recordStore.saveRecord(outerRecord(3L, 200L));
            recordStore.saveRecord(otherRecord(10L));
            recordStore.saveRecord(otherRecord(100L));
            recordStore.saveRecord(otherRecord(200L));
            commit(context);
        }
    }

    @Nonnull
    private OnlineIndexer newIndexer(@Nonnull String indexName) {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            return OnlineIndexer.newBuilder()
                    .setRecordStore(recordStore)
                    .setIndex(indexName)
                    .build();
        }
    }

    private void buildIndex(@Nonnull String indexName) {
        try (OnlineIndexer indexer = newIndexer(indexName)) {
            indexer.buildIndex();
        }
    }

    @Test
    void buildIndexesOnComposedTypesOnline() {
        saveRecordsWithComposedTypeIndexesDisabled();
        buildIndex(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX);
        buildIndex(CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX);
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            assertThat(recordStore.isIndexReadable(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX)).isTrue();
            assertThat(recordStore.isIndexReadable(CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX)).isTrue();
            assertSyntheticIndexesMatchRecords();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX)).hasSize(4);
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX)).hasSize(4);
            commit(context);
        }
    }

    @Test
    void buildIndexOnComposedTypeWithDisabledIndexOnConstituentType() {
        saveRecordsWithComposedTypeIndexesDisabled(CompositeSyntheticRecordTypesHelper.OUTER_ENTRY_INT_VALUE_INDEX);
        // Records of EntryOther are generated from an OtherRecord by looking up the OuterRecords whose entries join to it,
        // so building the index does not need the index on OuterEntry.
        buildIndex(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX);
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            assertThat(recordStore.isIndexReadable(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX)).isTrue();
            assertThat(recordStore.isIndexDisabled(CompositeSyntheticRecordTypesHelper.OUTER_ENTRY_INT_VALUE_INDEX)).isTrue();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX)).hasSize(4);
            commit(context);
        }
    }

    @Nonnull
    private OnlineIndexScrubber newScrubber(@Nonnull String indexName) {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            return OnlineIndexScrubber.newBuilder()
                    .setRecordStore(recordStore)
                    .setIndex(indexName)
                    .setScrubbingPolicy(OnlineIndexScrubber.ScrubbingPolicy.newBuilder()
                            .setLogWarningsLimit(Integer.MAX_VALUE)
                            .setAllowRepair(false)
                            .build())
                    .build();
        }
    }

    private long scrubMissingIndexEntries(@Nonnull String indexName) {
        try (OnlineIndexScrubber scrubber = newScrubber(indexName)) {
            return scrubber.scrubMissingIndexEntries();
        }
    }

    private long scrubDanglingIndexEntries(@Nonnull String indexName) {
        try (OnlineIndexScrubber scrubber = newScrubber(indexName)) {
            return scrubber.scrubDanglingIndexEntries();
        }
    }

    @Test
    void scrubIndexesOnComposedTypesFindsMissingEntries() {
        saveRecordsWithComposedTypeIndexesDisabled();
        for (String indexName : List.of(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX, CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX)) {
            buildIndex(indexName);
            assertThat(scrubMissingIndexEntries(indexName)).as(indexName).isZero();
            try (FDBRecordContext context = openContext()) {
                createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
                final Index index = recordStore.getRecordMetaData().getIndex(indexName);
                final List<Tuple> keys = scanIndexKeys(indexName);
                assertThat(keys).as(indexName).isNotEmpty();
                context.ensureActive().clear(recordStore.indexSubspace(index).pack(keys.get(0)));
                commit(context);
            }
            assertThat(scrubMissingIndexEntries(indexName)).as(indexName).isOne();
        }
    }

    @Test
    void scrubIndexOnComposedTypeFindsDanglingEntries() {
        saveRecordsWithComposedTypeIndexesDisabled();
        final String indexName = CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX;
        buildIndex(indexName);
        assertThat(scrubDanglingIndexEntries(indexName)).isZero();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            final Subspace indexSubspace = recordStore.indexSubspace(recordStore.getRecordMetaData().getIndex(indexName));
            // The OuterRecord has no entry at position 5, and there is no OtherRecord 999.
            context.ensureActive().set(indexSubspace.pack(Tuple.from("other10", "k5").addAll(entryOtherKey(1L, 5, 10L))), new byte[0]);
            context.ensureActive().set(indexSubspace.pack(Tuple.from("other999", "k0").addAll(entryOtherKey(1L, 0, 999L))), new byte[0]);
            commit(context);
        }
        // Scrubbing indexes on synthetic record types only reports issues, as repairing them is not supported.
        assertThat(scrubDanglingIndexEntries(indexName)).isEqualTo(2);
    }

    /**
     * Save records with meta-data that has no synthetic record types or indexes, so that opening the store with
     * {@link #compositeMetaDataWithIndexes()} adds all of the indexes together.
     */
    private void saveRecordsWithoutIndexes() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, CompositeSyntheticRecordTypesHelper.newMetaDataBuilder().build());
            recordStore.saveRecord(outerRecord(1L, 10L, 100L, 200L));
            recordStore.saveRecord(outerRecord(2L, 100L, 10L, 100L));
            recordStore.saveRecord(otherRecord(10L));
            recordStore.saveRecord(otherRecord(100L));
            commit(context);
        }
    }

    /**
     * Open the store with {@link #compositeMetaDataWithIndexes()}, giving every index that needs rebuilding the given
     * state, regardless of how many records there are.
     */
    private void openWithNewIndexState(@Nonnull FDBRecordContext context, @Nonnull IndexState newIndexState) {
        final FDBRecordStoreBase.UserVersionChecker checker = new FDBRecordStoreBase.UserVersionChecker() {
            @Deprecated
            @Override
            public CompletableFuture<Integer> checkUserVersion(int oldUserVersion, int oldMetaDataVersion, RecordMetaDataProvider metaData) {
                return CompletableFuture.completedFuture(oldUserVersion);
            }

            @Override
            public IndexState needRebuildIndex(Index index, long recordCount, boolean indexOnNewRecordTypes) {
                return newIndexState;
            }
        };
        recordStore = getStoreBuilder(context, compositeMetaDataWithIndexes())
                .setUserVersionChecker(checker)
                .createOrOpen();
    }

    @Test
    void checkVersionBuildsIndexesOnComposedTypes() {
        saveRecordsWithoutIndexes();
        try (FDBRecordContext context = openContext()) {
            openWithNewIndexState(context, IndexState.READABLE);
            for (String indexName : List.of(CompositeSyntheticRecordTypesHelper.OUTER_ENTRY_INT_VALUE_INDEX,
                    CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ID_INDEX, CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX,
                    CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX)) {
                assertThat(recordStore.getIndexState(indexName)).as(indexName).isEqualTo(IndexState.READABLE);
            }
            assertSyntheticIndexesMatchRecords();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX)).hasSize(3);
            commit(context);
        }
    }

    @Test
    void checkVersionMakesIndexesOnComposedTypesWriteOnly() {
        saveRecordsWithoutIndexes();
        try (FDBRecordContext context = openContext()) {
            openWithNewIndexState(context, IndexState.WRITE_ONLY);
            for (String indexName : List.of(CompositeSyntheticRecordTypesHelper.OUTER_ENTRY_INT_VALUE_INDEX,
                    CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ID_INDEX, CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_INDEX,
                    CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY_INDEX)) {
                assertThat(recordStore.getIndexState(indexName)).as(indexName).isEqualTo(IndexState.WRITE_ONLY);
            }
            // Maintaining the write-only indexes on composed types looks up the records of their synthetic constituents
            // from stored records, so it does not need the write-only indexes on those types.
            recordStore.saveRecord(otherRecord(200L));
            recordStore.saveRecord(outerRecord(3L, 200L, 10L));
            commit(context);
        }
    }
}
