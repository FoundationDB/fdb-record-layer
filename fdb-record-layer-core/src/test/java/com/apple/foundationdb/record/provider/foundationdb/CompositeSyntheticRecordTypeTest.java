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
import com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.JoinedRecordTypeBuilder;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.RecordType;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.expressions.Query;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryCoveringIndexPlan;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordFromStoredRecordPlan;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordMaintenancePlan;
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

import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.ENTRY_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.OUTER_ENTRY;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.OUTER_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests of synthetic records whose record types have other synthetic record types as constituents, using the types
 * of {@link CompositeSyntheticRecordTypes}.
 */
@Tag(Tags.RequiresFDB)
class CompositeSyntheticRecordTypeTest extends FDBRecordStoreQueryTestBase {

    @Nonnull
    private static RecordMetaData compositeMetaData() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addAll(metaDataBuilder);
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
            assertThat(entryOther.getIndexableConstituent("oe")).isEqualTo(outerEntry);
            assertThat(entryOther.getIndexableConstituent("other")).isEqualTo(other);
            assertThat(entryOther).isEqualTo(FDBSyntheticRecord.of(syntheticType(ENTRY_OTHER), Map.of("oe", outerEntry, "other", other)));

            // The message nests the whole inner synthetic record.
            final Message message = entryOther.getRecord();
            assertThat(message.getField(message.getDescriptorForType().findFieldByName("oe"))).isEqualTo(outerEntry.getRecord());

            // Stored-only accessors refuse a synthetic constituent rather than returning something else.
            assertThatThrownBy(entryOther::getConstituents).isInstanceOf(RecordCoreException.class);
            assertThatThrownBy(() -> entryOther.getConstituent("oe")).isInstanceOf(RecordCoreException.class);
            assertThat(entryOther.getConstituent("other")).isEqualTo(other);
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
            assertThat(outerOtherEntry.getIndexableConstituent("oo")).isEqualTo(outerOther);
            final FDBIndexableRecord<? extends Message> entry = outerOtherEntry.getIndexableConstituent("entry");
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
                assertThat(shell.getIndexableConstituents()).isEmpty();
                break;
            default:
                throw new IllegalArgumentException("unknown orphan behavior");
        }
    }

    @ParameterizedTest
    @EnumSource(IndexOrphanBehavior.class)
    void loadWithMismatchedSyntheticConstituentKeyFails(@Nonnull IndexOrphanBehavior orphanBehavior) {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            // The nested key claims to be an OuterOther record where an OuterEntry record is expected.
            final Tuple primaryKey = Tuple.from(syntheticType(ENTRY_OTHER).getRecordTypeKey(),
                    Tuple.from(syntheticType(OUTER_OTHER).getRecordTypeKey(), Tuple.from(1L), Tuple.from(0L)),
                    Tuple.from(100L));
            assertThatThrownBy(() -> loadSynthetic(primaryKey, orphanBehavior))
                    .isInstanceOf(RecordCoreException.class)
                    .hasMessageContaining("primary key of synthetic constituent does not match its record type");
            commit(context);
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
            final var index = recordStore.getRecordMetaData().getIndex(CompositeSyntheticRecordTypes.OUTER_ENTRY_INT_VALUE_INDEX);
            final var indexEntry = new IndexEntry(index, Tuple.from(100L).addAll(entryOther.getPrimaryKey()), Tuple.from());
            final FDBQueriedRecord<Message> queried = FDBQueriedRecord.synthetic(index, indexEntry, entryOther);

            final FDBQueriedRecord<Message> oe = queried.getConstituent("oe");
            assertThat(oe).isNotNull();
            assertThat(oe.getSyntheticRecord()).isEqualTo(entryOther.getIndexableConstituent("oe"));
            assertThat((Object)oe.getPrimaryKey()).isEqualTo(outerEntryKey(1L, 0));
            assertThat(oe.getStoredRecord()).isNull();

            final FDBQueriedRecord<Message> other = queried.getConstituent("other");
            assertThat(other).isNotNull();
            assertThat(other.getStoredRecord()).isEqualTo(entryOther.getIndexableConstituent("other"));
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

    @Test
    void joinToSyntheticConstituentLooksUpItsIndex() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            final JoinedRecordType entryOther = (JoinedRecordType)syntheticType(ENTRY_OTHER);
            final SyntheticRecordFromStoredRecordPlan plan = new SyntheticRecordPlanner(recordStore)
                    .forJoinConstituent(entryOther, entryOther.getConstituents().get(1));
            final List<FDBSyntheticRecord> records = execute(plan, recordStore.loadRecord(Tuple.from(100L)));
            assertThat(primaryKeys(records)).containsExactlyInAnyOrder(entryOtherKey(1L, 0, 100L), entryOtherKey(2L, 1, 100L));
            for (FDBSyntheticRecord record : records) {
                assertThat(record.getIndexableConstituent("oe")).isInstanceOf(FDBSyntheticRecord.class);
            }
            commit(context);
        }
    }

    @Test
    void joinToSyntheticConstituentWithDisabledIndexFails() {
        saveRecords();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaData());
            context.asyncToSync(FDBStoreTimer.Waits.WAIT_INDEX_OPERATION,
                    recordStore.markIndexDisabled(CompositeSyntheticRecordTypes.OUTER_ENTRY_INT_VALUE_INDEX));
            final JoinedRecordType entryOther = (JoinedRecordType)syntheticType(ENTRY_OTHER);
            final SyntheticRecordPlanner planner = new SyntheticRecordPlanner(recordStore);
            assertThatThrownBy(() -> planner.forJoinConstituent(entryOther, entryOther.getConstituents().get(1)))
                    .isInstanceOf(RecordCoreException.class)
                    .hasMessageContaining("cannot look up records of synthetic constituent for join");
            // Joining from the synthetic constituent only looks up stored records.
            assertThat(planner.forJoinConstituent(entryOther, entryOther.getConstituents().get(0))).isNotNull();
            commit(context);
        }
    }

    @Test
    void storedRecordTypesForIndexOnComposedTypes() {
        final RecordMetaData metaData = compositeMetaData();
        final Index index = metaData.getIndex(CompositeSyntheticRecordTypes.OUTER_ENTRY_INT_VALUE_INDEX);
        // Records of EntryOther are generated from OtherRecord, and those of OuterOtherEntry from the OuterRecord that
        // OuterOther records are generated from.
        assertThat(SyntheticRecordPlanner.storedRecordTypesForIndex(metaData, index, List.of(metaData.getSyntheticRecordType(ENTRY_OTHER))))
                .containsExactly(metaData.getRecordType("OtherRecord"));
        assertThat(SyntheticRecordPlanner.storedRecordTypesForIndex(metaData, index, List.of(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY))))
                .containsExactly(metaData.getRecordType("OuterRecord"));
    }

    @Nonnull
    private static RecordMetaData compositeMetaDataWithIndexes() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addAll(metaDataBuilder);
        CompositeSyntheticRecordTypes.addComposedTypeIndexes(metaDataBuilder);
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
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)).hasSize(4);
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX)).hasSize(4);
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
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)).isEmpty();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX))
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
                createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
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
                            recordStore.saveRecord(otherRecord(otherId).toBuilder().setOtherValue("o" + random.nextInt(3)).build());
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
    void maintenancePlanGeneratesThroughUnindexedTypes() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            final SyntheticRecordPlanner planner = new SyntheticRecordPlanner(recordStore);
            final RecordMetaData metaData = recordStore.getRecordMetaData();

            // OuterOther has no index, but OuterOtherEntry, which is generated from it, does.
            assertThat(steps(planner.forRecordMaintenance(metaData.getRecordType("OtherRecord"))))
                    .containsExactlyInAnyOrder(ENTRY_OTHER + "*[OtherRecord]", OUTER_OTHER + "[OtherRecord]",
                            OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]");
            final List<String> outerSteps = steps(planner.forRecordMaintenance(metaData.getRecordType("OuterRecord")));
            assertThat(outerSteps).containsExactlyInAnyOrder(OUTER_ENTRY + "*[OuterRecord]", ENTRY_OTHER + "*[" + OUTER_ENTRY + "]",
                    OUTER_OTHER + "[OuterRecord]", OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]");
            // Each type comes after the types it is generated from.
            assertThat(outerSteps.indexOf(ENTRY_OTHER + "*[" + OUTER_ENTRY + "]")).isGreaterThan(outerSteps.indexOf(OUTER_ENTRY + "*[OuterRecord]"));
            assertThat(outerSteps.indexOf(OUTER_OTHER_ENTRY + "*[" + OUTER_OTHER + "]")).isGreaterThan(outerSteps.indexOf(OUTER_OTHER + "[OuterRecord]"));

            // With the index on OuterOtherEntry disabled, nothing needs OuterOther records either.
            context.asyncToSync(FDBStoreTimer.Waits.WAIT_INDEX_OPERATION,
                    recordStore.markIndexDisabled(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX));
            assertThat(steps(new SyntheticRecordPlanner(recordStore).forRecordMaintenance(metaData.getRecordType("OtherRecord"))))
                    .containsExactly(ENTRY_OTHER + "*[OtherRecord]");
            commit(context);
        }
    }

    @Nonnull
    private static List<String> steps(@Nullable SyntheticRecordMaintenancePlan plan) {
        assertThat(plan).isNotNull();
        return plan.getSteps().stream()
                .map(step -> step.getRecordType().getName() + (step.isMaintained() ? "*" : "")
                        + step.getSources().stream().map(SyntheticRecordMaintenancePlan.Source::getSourceRecordType).collect(Collectors.toList()))
                .collect(Collectors.toList());
    }

    @Test
    void deleteRecordsWhereWithIndexOnComposedTypeFails() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterOtherWithoutIndex(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterOtherEntry(metaDataBuilder);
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
            for (String indexName : List.of(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX, CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX)) {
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
        buildIndex(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX);
        buildIndex(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX);
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            assertThat(recordStore.isIndexReadable(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)).isTrue();
            assertThat(recordStore.isIndexReadable(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX)).isTrue();
            assertSyntheticIndexesMatchRecords();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)).hasSize(4);
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX)).hasSize(4);
            commit(context);
        }
    }

    @Test
    void buildIndexOnComposedTypeWithUnreadableLookupIndexFails() {
        saveRecordsWithComposedTypeIndexesDisabled(CompositeSyntheticRecordTypes.OUTER_ENTRY_INT_VALUE_INDEX);
        // Records of EntryOther are generated from OtherRecords by looking up OuterEntry records with the disabled index.
        try (OnlineIndexer indexer = newIndexer(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)) {
            assertThatThrownBy(indexer::buildIndex)
                    .hasStackTraceContaining("cannot look up records of synthetic constituent for join");
        }
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            assertThat(recordStore.getIndexState(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)).isEqualTo(IndexState.DISABLED);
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
        for (String indexName : List.of(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX, CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX)) {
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
        final String indexName = CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX;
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
            createOrOpenRecordStore(context, CompositeSyntheticRecordTypes.newMetaDataBuilder().build());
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
    void checkVersionBuildsLookupIndexesBeforeIndexesOnComposedTypes() {
        saveRecordsWithoutIndexes();
        try (FDBRecordContext context = openContext()) {
            openWithNewIndexState(context, IndexState.READABLE);
            for (String indexName : List.of(CompositeSyntheticRecordTypes.OUTER_ENTRY_INT_VALUE_INDEX,
                    CompositeSyntheticRecordTypes.OUTER_OTHER_ID_INDEX, CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX,
                    CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX)) {
                assertThat(recordStore.getIndexState(indexName)).as(indexName).isEqualTo(IndexState.READABLE);
            }
            assertSyntheticIndexesMatchRecords();
            assertThat(scanIndexKeys(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)).hasSize(3);
            commit(context);
        }
    }

    @Test
    void checkVersionDisablesIndexOnComposedTypeWhoseLookupIndexIsNotReadable() {
        saveRecordsWithoutIndexes();
        try (FDBRecordContext context = openContext()) {
            openWithNewIndexState(context, IndexState.WRITE_ONLY);
            assertThat(recordStore.getIndexState(CompositeSyntheticRecordTypes.OUTER_ENTRY_INT_VALUE_INDEX)).isEqualTo(IndexState.WRITE_ONLY);
            assertThat(recordStore.getIndexState(CompositeSyntheticRecordTypes.OUTER_OTHER_ID_INDEX)).isEqualTo(IndexState.WRITE_ONLY);
            // Generating EntryOther records from an OtherRecord looks up OuterEntry records with the write-only index,
            // but OuterOther records are generated from an OtherRecord by scanning OuterRecords.
            assertThat(recordStore.getIndexState(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX)).isEqualTo(IndexState.DISABLED);
            assertThat(recordStore.getIndexState(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX)).isEqualTo(IndexState.WRITE_ONLY);
            recordStore.saveRecord(otherRecord(200L));
            recordStore.saveRecord(outerRecord(3L, 200L, 10L));
            commit(context);
        }
    }

    private void saveRecordsWithComposedTypeIndexes() {
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            recordStore.saveRecord(outerRecord(1L, 10L, 100L, 200L));
            recordStore.saveRecord(outerRecord(2L, 100L, 10L, 100L));
            recordStore.saveRecord(otherRecord(10L));
            recordStore.saveRecord(otherRecord(100L));
            commit(context);
        }
    }

    @Nonnull
    private List<FDBQueriedRecord<Message>> queryRecords(@Nonnull RecordQueryPlan plan) {
        final List<FDBQueriedRecord<Message>> records = new ArrayList<>();
        executeQuery(plan).forEachRemaining(records::add);
        return records;
    }

    @Test
    void queryIndexOnJoinedTypeWithUnnestedConstituent() {
        saveRecordsWithComposedTypeIndexes();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            final RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType(ENTRY_OTHER)
                    .setFilter(Query.field("other").matches(Query.field("other_value").equalsValue("other100")))
                    .build();
            final RecordQueryPlan plan = planQuery(query);
            assertThat(plan.getUsedIndexes()).containsExactly(CompositeSyntheticRecordTypes.ENTRY_OTHER_INDEX);
            final List<FDBQueriedRecord<Message>> records = queryRecords(plan);
            assertThat(records).extracting(FDBRecord::getPrimaryKey)
                    .containsExactly(entryOtherKey(1L, 0, 100L), entryOtherKey(2L, 1, 100L));
            for (FDBQueriedRecord<Message> queriedRecord : records) {
                // The constituent of the unnested type is itself a synthetic record, with constituents of its own.
                final FDBQueriedRecord<Message> outerEntry = queriedRecord.getConstituent("oe");
                assertThat(outerEntry).isNotNull();
                assertThat(outerEntry.getSyntheticRecord()).isNotNull();
                assertThat((Object)outerEntry.getPrimaryKey()).isEqualTo(queriedRecord.getPrimaryKey().getNestedTuple(1));
                assertThat(outerEntry.getConstituent("outer")).isNotNull();
                assertThat(fieldValue(queriedRecord.getRecord(), "oe", "entry", "int_value")).isEqualTo(100L);
            }
            commit(context);
        }
    }

    @Test
    void queryIndexOnUnnestedTypeWithJoinedParent() {
        saveRecordsWithComposedTypeIndexes();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            final RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType(OUTER_OTHER_ENTRY)
                    .setFilter(Query.field("entry").matches(Query.field("value").equalsValue("v2_1")))
                    .build();
            final RecordQueryPlan plan = planQuery(query);
            assertThat(plan.getUsedIndexes()).containsExactly(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX);
            final List<FDBQueriedRecord<Message>> records = queryRecords(plan);
            assertThat(records).extracting(FDBRecord::getPrimaryKey).containsExactly(outerOtherEntryKey(2L, 100L, 1));
            final FDBQueriedRecord<Message> outerOther = records.get(0).getConstituent("oo");
            assertThat(outerOther).isNotNull();
            assertThat((Object)outerOther.getPrimaryKey()).isEqualTo(outerOtherKey(2L, 100L));
            final FDBQueriedRecord<Message> other = outerOther.getConstituent("other");
            assertThat(other).isNotNull();
            assertThat(other.getStoredRecord()).isNotNull();
            assertThat(other.getRecord()).isEqualTo(otherRecord(100L));
            commit(context);
        }
    }

    @Nonnull
    private static Object fieldValue(@Nonnull Message message, @Nonnull String... path) {
        Object value = message;
        for (String fieldName : path) {
            final Message current = (Message)value;
            value = current.getField(current.getDescriptorForType().findFieldByName(fieldName));
        }
        return value;
    }

    @Test
    void coveringQueryOfIndexOnComposedType() {
        saveRecordsWithComposedTypeIndexes();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, compositeMetaDataWithIndexes());
            final RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType(ENTRY_OTHER)
                    .setFilter(Query.field("other").matches(Query.field("other_value").equalsValue("other100")))
                    .setRequiredResults(List.of(
                            Key.Expressions.field("other").nest("other_value"),
                            Key.Expressions.field("oe").nest(Key.Expressions.field("entry").nest("key")),
                            Key.Expressions.field("oe").nest(Key.Expressions.field("outer").nest("rec_id")),
                            Key.Expressions.field("other").nest("rec_id")))
                    .build();
            final RecordQueryPlan plan = planQuery(query);
            assertThat(plan).isInstanceOf(RecordQueryCoveringIndexPlan.class);
            final List<FDBQueriedRecord<Message>> records = queryRecords(plan);
            assertThat(records).extracting(record -> Tuple.from(
                    fieldValue(record.getRecord(), "other", "other_value"),
                    fieldValue(record.getRecord(), "oe", "entry", "key"),
                    fieldValue(record.getRecord(), "oe", "outer", "rec_id"),
                    fieldValue(record.getRecord(), "other", "rec_id")))
                    .containsExactly(Tuple.from("other100", "k0", 1L, 100L), Tuple.from("other100", "k1", 2L, 100L));
            commit(context);
        }
    }

    @Test
    void coveringQueryOfIndexOnComposedTypeWithMissingInnerConstituent() {
        // OuterOther outer joins OtherRecord, so an OuterOtherEntry record's OuterOther constituent can be missing its
        // OtherRecord constituent.
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final JoinedRecordTypeBuilder outerOther = metaDataBuilder.addJoinedRecordType(OUTER_OTHER);
        outerOther.addConstituent("outer", metaDataBuilder.getRecordType("OuterRecord"));
        outerOther.addConstituent("other", metaDataBuilder.getRecordType("OtherRecord"), true);
        outerOther.addJoin("outer", Key.Expressions.field("other_id"), "other", Key.Expressions.field("rec_id"));
        CompositeSyntheticRecordTypes.addOuterOtherEntry(metaDataBuilder);
        metaDataBuilder.addIndex(OUTER_OTHER_ENTRY, new Index(CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY_INDEX, Key.Expressions.concat(
                Key.Expressions.field("entry").nest("value"),
                Key.Expressions.field("oo").nest(Key.Expressions.field("other").nest("other_value")))));
        final RecordMetaData metaData = metaDataBuilder.build();
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, metaData);
            // Saving an OtherRecord does not remove an existing record that outer joined nothing in its place (see
            // issue #1883), so it is saved before the OuterRecord that joins it.
            recordStore.saveRecord(otherRecord(100L));
            recordStore.saveRecord(outerRecord(1L, 10L, 100L));
            recordStore.saveRecord(outerRecord(2L, 100L, 10L));
            assertSyntheticIndexesMatchRecords();

            final RecordQuery query = RecordQuery.newBuilder()
                    .setRecordType(OUTER_OTHER_ENTRY)
                    .setFilter(Query.field("entry").matches(Query.field("value").startsWith("v")))
                    .setRequiredResults(List.of(
                            Key.Expressions.field("entry").nest("value"),
                            Key.Expressions.field("oo").nest(Key.Expressions.field("other").nest("other_value"))))
                    .build();
            final RecordQueryPlan plan = planQuery(query);
            assertThat(plan).isInstanceOf(RecordQueryCoveringIndexPlan.class);
            final List<FDBQueriedRecord<Message>> records = queryRecords(plan);
            assertThat(records).extracting(FDBRecord::getPrimaryKey)
                    .containsExactly(Tuple.from(syntheticType(OUTER_OTHER_ENTRY).getRecordTypeKey(),
                                    Tuple.from(syntheticType(OUTER_OTHER).getRecordTypeKey(), Tuple.from(1L), null), Tuple.from(0)),
                            outerOtherEntryKey(2L, 100L, 0));
            // The missing OtherRecord is absent from the covered record, rather than present with no fields.
            final Message missingOther = (Message)fieldValue(records.get(0).getRecord(), "oo");
            assertThat(missingOther.hasField(missingOther.getDescriptorForType().findFieldByName("other"))).isFalse();
            assertThat(fieldValue(records.get(1).getRecord(), "oo", "other", "other_value")).isEqualTo("other100");
            commit(context);
        }
    }
}
