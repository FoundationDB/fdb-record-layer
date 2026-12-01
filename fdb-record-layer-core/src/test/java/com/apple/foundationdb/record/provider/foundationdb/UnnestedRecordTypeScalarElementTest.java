/*
 * UnnestedRecordTypeScalarElementTest.java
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
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecordsLeaderboardProto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.ScalarElementDescriptors;
import com.apple.foundationdb.record.metadata.UnnestedRecordType;
import com.apple.foundationdb.record.metadata.UnnestedRecordTypeBuilder;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression.FanType;
import com.apple.foundationdb.record.provider.foundationdb.query.FDBRecordStoreQueryTestBase;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of an {@link UnnestedRecordType} with a constituent that unnests an array of scalars.
 */
@Tag(Tags.RequiresFDB)
class UnnestedRecordTypeScalarElementTest extends FDBRecordStoreQueryTestBase {
    @Nonnull
    private static final String UNNESTED_SCORES = "UnnestedScores";
    @Nonnull
    private static final String SCORES_INDEX = "scoreGame";

    @Nonnull
    private static RecordMetaData scoresMetaData() {
        final RecordMetaDataBuilder builder = RecordMetaData.newBuilder()
                .setRecords(TestRecordsLeaderboardProto.getDescriptor());
        final UnnestedRecordTypeBuilder typeBuilder = builder.addUnnestedRecordType(UNNESTED_SCORES);
        typeBuilder.addParentConstituent("parent", builder.getRecordType("FlatLeaderboardRecord"));
        typeBuilder.addScalarNestedConstituent("score", DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64,
                "parent", field("scores", FanType.FanOut));
        builder.addIndex(UNNESTED_SCORES, new Index(SCORES_INDEX,
                concat(field("score").nest("value"), field("parent").nest("game_id"))));
        return builder.getRecordMetaData();
    }

    @Nonnull
    private static TestRecordsLeaderboardProto.FlatLeaderboardRecord leaderboard(@Nonnull final String name,
                                                                                @Nonnull final String game,
                                                                                @Nonnull final long... scores) {
        final TestRecordsLeaderboardProto.FlatLeaderboardRecord.Builder builder =
                TestRecordsLeaderboardProto.FlatLeaderboardRecord.newBuilder().setName(name).setGameId(game);
        for (final long score : scores) {
            builder.addScores(score);
        }
        return builder.build();
    }

    /**
     * Tests that an index over the wrapped elements of a scalar array holds one entry per element, duplicates included,
     * and that the entries follow the records through updates and deletes.
     */
    @Test
    void indexHoldsOneEntryPerElement() {
        final RecordMetaData metaData = scoresMetaData();
        final Index index = metaData.getIndex(SCORES_INDEX);
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, metaData);
            recordStore.saveRecord(leaderboard("a", "g1", 5, 3, 5));
            recordStore.saveRecord(leaderboard("b", "g2", 4));
            recordStore.saveRecord(leaderboard("c", "g3"));

            assertEquals(List.of(Tuple.from(3L, "g1"), Tuple.from(4L, "g2"), Tuple.from(5L, "g1"), Tuple.from(5L, "g1")),
                    scanKeys(index));

            recordStore.saveRecord(leaderboard("a", "g1", 7));
            assertEquals(List.of(Tuple.from(4L, "g2"), Tuple.from(7L, "g1")), scanKeys(index));

            recordStore.deleteRecord(Tuple.from("b"));
            assertEquals(List.of(Tuple.from(7L, "g1")), scanKeys(index));
            commit(context);
        }
    }

    /**
     * Tests that a synthetic record of the type can be loaded from its primary key, and that its constituent holds the
     * element in the wrapper message.
     */
    @Test
    void loadsSyntheticRecord() {
        final RecordMetaData metaData = scoresMetaData();
        final UnnestedRecordType type = (UnnestedRecordType)metaData.getSyntheticRecordType(UNNESTED_SCORES);
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, metaData);
            final FDBStoredRecord<?> stored = recordStore.saveRecord(leaderboard("a", "g1", 5, 3));

            final Tuple primaryKey = Tuple.from(type.getRecordTypeKey(), stored.getPrimaryKey(), Tuple.from(1));
            final FDBSyntheticRecord synthetic = recordStore.loadSyntheticRecord(primaryKey).join();
            assertNotNull(synthetic);
            assertEquals(primaryKey, synthetic.getPrimaryKey());
            final var scoreRecord = synthetic.getConstituent("score").getRecord();
            assertEquals(3L, scoreRecord.getField(scoreRecord.getDescriptorForType()
                    .findFieldByName(ScalarElementDescriptors.VALUE_FIELD)));
            commit(context);
        }
    }

    /**
     * Tests that a meta-data with such a constituent survives serialization to its protobuf form, which names the
     * wrapper message of the constituent but does not contain it.
     */
    @Test
    void roundTripsThroughProto() throws InvalidProtocolBufferException {
        final RecordMetaData original = scoresMetaData();
        final RecordMetaData fromProto = RecordMetaData.build(original.toProto());
        final UnnestedRecordType type = (UnnestedRecordType)fromProto.getSyntheticRecordType(UNNESTED_SCORES);
        assertTrue(type.getConstituents().stream().filter(c -> c.getName().equals("score")).findFirst().orElseThrow()
                .isScalarElement());
        assertEquals(original.getSyntheticRecordType(UNNESTED_SCORES).getDescriptor().toProto(),
                type.getDescriptor().toProto());

        final Index index = fromProto.getIndex(SCORES_INDEX);
        try (FDBRecordContext context = openContext()) {
            createOrOpenRecordStore(context, fromProto);
            // the meta-data rebuilt from its proto has descriptors of its own, which the message has to be of
            recordStore.saveRecord(DynamicMessage.parseFrom(
                    fromProto.getRecordType("FlatLeaderboardRecord").getDescriptor(),
                    leaderboard("a", "g1", 5, 3).toByteArray()));
            assertEquals(List.of(Tuple.from(3L, "g1"), Tuple.from(5L, "g1")), scanKeys(index));
            commit(context);
        }
    }

    @Nonnull
    private List<Tuple> scanKeys(@Nonnull final Index index) {
        return recordStore.scanIndex(index, IndexScanType.BY_VALUE, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                .asList()
                .join()
                .stream()
                .map(IndexEntry::getKey)
                // drop the primary key of the synthetic record, which makes the entries unique
                .map(key -> Tuple.fromList(key.getItems().subList(0, 2)))
                .collect(Collectors.toList());
    }
}
