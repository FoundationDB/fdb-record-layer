/*
 * OnlineIndexingHeartbeatAutoQATest.java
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

import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.provider.foundationdb.indexing.IndexingHeartbeat;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for indexing heartbeats (see {@link OnlineIndexingHeartbeatTest}).
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexingHeartbeatAutoQATest extends OnlineIndexerTest {

    @Test
    void clearIndexingHeartbeatsWithHugeMinAgeKeepsRecentHeartbeats() {
        // BUG AQA-52: IndexingHeartbeat.clearIndexingHeartbeats computes "now >= heartbeatTime + minAgeMilliseconds",
        // which overflows for huge minAge, so every heartbeat is cleared. Spec: OnlineIndexer.clearIndexingHeartbeats
        // javadoc ("minimum heartbeat age ... to clear").
        // A heartbeat that was just written is younger than Long.MAX_VALUE ms, so it must not be cleared
        final Index index = new Index("hugeMinAgeIndex", field("num_value_2"), IndexTypes.VALUE);
        openSimpleMetaData(allIndexesHook(List.of(index)));
        try (FDBRecordContext context = openContext()) {
            new IndexingHeartbeat(UUID.randomUUID(), "Test", 100, true).updateHeartbeat(recordStore, index);
            context.commit();
        }

        try (OnlineIndexer indexer = newIndexerBuilder(index).build()) {
            assertThat(indexer.getIndexingHeartbeats(0)).hasSize(1);
            assertThat(indexer.clearIndexingHeartbeats(Long.MAX_VALUE, 0)).isZero();
            assertThat(indexer.getIndexingHeartbeats(0)).hasSize(1);
        }
    }
}
