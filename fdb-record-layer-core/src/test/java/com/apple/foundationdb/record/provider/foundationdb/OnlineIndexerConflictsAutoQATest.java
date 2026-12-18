/*
 * OnlineIndexerConflictsAutoQATest.java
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
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.expressions.EmptyKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.GroupingKeyExpression;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag(Tags.RequiresFDB)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexerConflictsAutoQATest extends OnlineIndexerTest {

    private final Index valueIndex = new Index("newIndex", field("num_value_2"), IndexTypes.VALUE);
    private final Index countIndex = new Index("countIndex", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0), IndexTypes.COUNT);

    private void saveSimple(final long recNo) {
        recordStore.saveRecord(TestRecords1Proto.MySimpleRecord.newBuilder()
                .setRecNo(recNo)
                .setNumValue2((int)recNo + 1)
                .build());
    }

    private void populateAndAddIndex(@Nonnull final Index index) {
        openSimpleMetaData();
        try (FDBRecordContext context = openContext()) {
            for (long recNo = 4; recNo <= 16; recNo += 2) {
                saveSimple(recNo);
            }
            context.commit();
        }
        openSimpleMetaData(allIndexesHook(List.of(index)));
        try (FDBRecordContext context = openContext()) {
            context.commit();
        }
    }

    @Nonnull
    private List<Long> indexedValues() {
        try (FDBRecordContext context = openContext()) {
            // the rebuild leaves the index write-only with a fully built range set
            assertThat(recordStore.markIndexReadable(valueIndex).join()).isTrue();
            final List<Long> values = recordStore.scanIndex(valueIndex, IndexScanType.BY_VALUE, TupleRange.ALL, null, ScanProperties.FORWARD_SCAN)
                    .map(IndexEntry::getKey)
                    .map(key -> key.getLong(0))
                    .asList()
                    .join();
            context.commit();
            return values;
        }
    }

    @Test
    void addRecordInRangeWhileRebuildingKeepsItsIndexEntry() {
        // BUG AQA-54: rebuildIndex on an idempotent index clears the index and scans records as SNAPSHOT, adding read
        // conflicts only for records it indexed, so a concurrent insert does not conflict and its index entry is
        // wiped; the index is then marked readable without it. Spec: OnlineIndexer.rebuildIndexAsync javadoc
        // ("Transactionally rebuild an entire index").
        // If both a transactional rebuild and a concurrent insert into its range commit, the index must contain the new record
        populateAndAddIndex(valueIndex);
        boolean rebuildCommitted;
        try (FDBRecordContext context1 = openContext()) {
            try (OnlineIndexer indexer = OnlineIndexer.newBuilder().setRecordStore(recordStore).setIndex(valueIndex).build()) {
                indexer.rebuildIndex(recordStore);
            }
            try (FDBRecordContext context2 = openContext()) {
                saveSimple(10 + 1);
                context2.commit();
            }
            try {
                context1.commit();
                rebuildCommitted = true;
            } catch (FDBExceptions.FDBStoreTransactionConflictException e) {
                rebuildCommitted = false;
            }
        }
        if (rebuildCommitted) {
            // num_value_2 = rec_no + 1
            assertThat(indexedValues()).containsExactly(5L, 7L, 9L, 11L, 12L, 13L, 15L, 17L);
        }
    }

    @Test
    void addRecordWhileRebuildingCountIndexConflicts() {
        // A non-idempotent index is rebuilt with serializable reads, so a concurrent insert into its range must fail the rebuild
        populateAndAddIndex(countIndex);
        try (FDBRecordContext context1 = openContext()) {
            try (OnlineIndexer indexer = OnlineIndexer.newBuilder().setRecordStore(recordStore).setIndex(countIndex).build()) {
                indexer.rebuildIndex(recordStore);
            }
            try (FDBRecordContext context2 = openContext()) {
                saveSimple(10 + 1);
                context2.commit();
            }
            assertThatThrownBy(context1::commit).isInstanceOf(FDBExceptions.FDBStoreTransactionConflictException.class);
        }
    }

    @Test
    void deleteRecordWhileRebuildingConflicts() {
        // Deleting a record that the transactional rebuild has indexed must fail the rebuild, so that no stale entry is left behind
        populateAndAddIndex(valueIndex);
        try (FDBRecordContext context1 = openContext()) {
            try (OnlineIndexer indexer = OnlineIndexer.newBuilder().setRecordStore(recordStore).setIndex(valueIndex).build()) {
                indexer.rebuildIndex(recordStore);
            }
            try (FDBRecordContext context2 = openContext()) {
                recordStore.deleteRecord(Tuple.from(10L));
                context2.commit();
            }
            assertThatThrownBy(context1::commit).isInstanceOf(FDBExceptions.FDBStoreTransactionConflictException.class);
        }
    }
}
