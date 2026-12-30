/*
 * OnlineIndexerUniqueIndexAutoQATest.java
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

import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.RecordIndexUniquenessViolation;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexOptions;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.tuple.Tuple;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static com.apple.foundationdb.record.metadata.Key.Expressions.keyWithValue;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for unique indexes built with {@link OnlineIndexer} into
 * {@link IndexState#READABLE_UNIQUE_PENDING}, and then resolved.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexerUniqueIndexAutoQATest extends OnlineIndexerTest {

    private static final String INDEX_NAME = "simple$value_2_unique";

    // Save the given records, then build the index with allowUniquePendingState
    private void saveAndBuildAllowingUniquePending(Index index, List<TestRecords1Proto.MySimpleRecord> records) {
        openSimpleMetaData();
        try (FDBRecordContext context = openContext()) {
            records.forEach(recordStore::saveRecord);
            context.commit();
        }
        openSimpleMetaData(allIndexesHook(List.of(index)));
        disableAll(List.of(index));
        try (OnlineIndexer indexer = newIndexerBuilder(index)
                .setLimit(1)
                .setIndexingPolicy(OnlineIndexer.IndexingPolicy.newBuilder().allowUniquePendingState())
                .build()) {
            indexer.buildIndex();
        }
    }

    @Nonnull
    private static TestRecords1Proto.MySimpleRecord.Builder simpleRecord(long recNo) {
        return TestRecords1Proto.MySimpleRecord.newBuilder().setRecNo(recNo);
    }

    @Test
    void updatingValuePartOfDuplicateKeepsUniquePending() {
        // BUG AQA-46: for a keyWithValue unique index in READABLE_UNIQUE_PENDING, a value-only update runs remove +
        // add; the remove clears the violations and the add calls checkUniqueness, which throws outside write-only
        // states. Spec: IndexState.READABLE_UNIQUE_PENDING javadoc; FDBRecordStore ("you normally aren't allowed to
        // add violations"), and this update adds none.
        // A unique index with a value part (keyWithValue) is READABLE_UNIQUE_PENDING because records 0 and 1 share
        // num_value_2. Changing only the non-key value column of record 0 neither adds nor removes a duplication,
        // so the update must commit and both violations must remain.
        final Index index = new Index(INDEX_NAME, keyWithValue(concat(field("num_value_2"), field("num_value_3_indexed")), 1),
                IndexTypes.VALUE, IndexOptions.UNIQUE_OPTIONS);
        saveAndBuildAllowingUniquePending(index, List.of(
                simpleRecord(0).setNumValue2(7).setNumValue3Indexed(0).build(),
                simpleRecord(1).setNumValue2(7).setNumValue3Indexed(1).build()));
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(index).isReadableUniquePending()).isTrue();
            recordStore.saveRecord(simpleRecord(0).setNumValue2(7).setNumValue3Indexed(50).build());
            context.commit();
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(index).isReadableUniquePending()).isTrue();
            assertThat(recordStore.scanUniquenessViolations(index, Tuple.from(7L))
                    .map(RecordIndexUniquenessViolation::getPrimaryKey).asList().join())
                    .containsExactlyInAnyOrder(Tuple.from(0L), Tuple.from(1L));
            context.commit();
        }
    }
}
