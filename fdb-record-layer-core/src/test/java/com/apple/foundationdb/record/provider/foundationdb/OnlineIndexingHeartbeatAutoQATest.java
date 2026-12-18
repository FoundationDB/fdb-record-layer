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

import com.apple.foundationdb.record.IndexBuildProto;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.provider.foundationdb.indexing.IndexingHeartbeat;
import com.apple.foundationdb.synchronizedsession.SynchronizedSessionLockedException;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests for indexing heartbeats (see {@link OnlineIndexingHeartbeatTest}).
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexingHeartbeatAutoQATest extends OnlineIndexerTest {

    private static final String CRASH_MESSAGE = "Intentionally crash during test";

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

    @Test
    void activeForeignHeartbeatBlocksContinuedExclusiveBuild() {
        // An active exclusive heartbeat of another indexer prevents continuing the build, and is left untouched
        final Index index = new Index("blockedIndex", field("num_value_2"), IndexTypes.VALUE);
        partlyBuild(index);
        final UUID otherId = UUID.randomUUID();
        try (FDBRecordContext context = openContext()) {
            new IndexingHeartbeat(otherId, "other", TimeUnit.MINUTES.toMillis(10), false).updateHeartbeat(recordStore, index);
            context.commit();
        }

        try (OnlineIndexer indexer = newIndexerBuilder(index).build()) {
            assertThatThrownBy(indexer::buildIndex)
                    .isInstanceOf(SynchronizedSessionLockedException.class);
        }

        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(index).isWriteOnly()).isTrue();
            assertThat(IndexingHeartbeat.getIndexingHeartbeats(recordStore, index, 0).join().keySet())
                    .containsExactly(otherId);
            context.commit();
        }
    }

    @Test
    void farFutureAndCorruptHeartbeatsDoNotBlockBuild() {
        // A heartbeat more than a day in the future and an unparseable one are bad data: the build proceeds and clears them
        final Index index = new Index("badDataIndex", field("num_value_2"), IndexTypes.VALUE);
        partlyBuild(index);
        final UUID futureId = UUID.randomUUID();
        final UUID corruptId = UUID.randomUUID();
        try (FDBRecordContext context = openContext()) {
            final long future = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(2);
            final byte[] value = IndexBuildProto.IndexBuildHeartbeat.newBuilder()
                    .setInfo("future")
                    .setCreateTimeMilliseconds(future)
                    .setHeartbeatTimeMilliseconds(future)
                    .build().toByteArray();
            recordStore.ensureContextActive().set(IndexingSubspaces.indexHeartbeatSubspaceBytes(recordStore, index, futureId), value);
            recordStore.ensureContextActive().set(IndexingSubspaces.indexHeartbeatSubspaceBytes(recordStore, index, corruptId),
                    new byte[] {(byte)0xff, (byte)0xff, (byte)0xff});
            context.commit();
        }

        try (OnlineIndexer indexer = newIndexerBuilder(index).build()) {
            final Map<UUID, IndexBuildProto.IndexBuildHeartbeat> heartbeats = indexer.getIndexingHeartbeats(0);
            assertThat(heartbeats.keySet()).containsExactlyInAnyOrder(futureId, corruptId);
            assertThat(heartbeats.get(corruptId).getInfo()).isEqualTo(IndexingHeartbeat.INVALID_HEARTBEAT_INFO);

            indexer.buildIndex();
            assertThat(indexer.getIndexingHeartbeats(0)).isEmpty();
        }
        assertReadable(index);
    }

    @Test
    void buildWithoutMarkReadableClearsOwnHeartbeat() {
        // A session that builds without marking readable must still clear its own heartbeat before returning
        final Index index = new Index("noMarkReadableIndex", field("num_value_2"), IndexTypes.VALUE);
        populateData(40);
        openSimpleMetaData(allIndexesHook(List.of(index)));
        disableAll(List.of(index));

        try (OnlineIndexer indexer = newIndexerBuilder(index).setLimit(7).build()) {
            indexer.buildIndex(false);
            assertThat(indexer.getIndexingHeartbeats(0)).isEmpty();
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(index).isWriteOnly()).isTrue();
            context.commit();
        }
    }

    private void partlyBuild(@Nonnull Index index) {
        populateData(60);
        openSimpleMetaData(allIndexesHook(List.of(index)));
        disableAll(List.of(index));
        final AtomicLong counter = new AtomicLong(0);
        try (OnlineIndexer indexer = newIndexerBuilder(index)
                .setLimit(10)
                .setConfigLoader(old -> {
                    if (counter.incrementAndGet() > 2) {
                        throw new RecordCoreException(CRASH_MESSAGE);
                    }
                    return old;
                })
                .build()) {
            assertThatThrownBy(indexer::buildIndex).hasMessageContaining(CRASH_MESSAGE);
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(index).isWriteOnly()).isTrue();
            assertThat(IndexingHeartbeat.getIndexingHeartbeats(recordStore, index, 0).join()).isEmpty();
            context.commit();
        }
    }
}
