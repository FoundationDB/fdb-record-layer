/*
 * OnlineIndexerAutoQATest.java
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
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.provider.foundationdb.keyspace.KeySpacePath;
import com.apple.foundationdb.record.test.FDBDatabaseExtension;
import com.apple.foundationdb.record.test.TestKeySpace;
import com.apple.foundationdb.record.test.TestKeySpacePathManagerExtension;
import com.apple.test.Tags;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.util.concurrent.TimeUnit;

import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests for {@link OnlineIndexer}.
 */
@Tag(Tags.RequiresFDB)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class OnlineIndexerAutoQATest {
    @RegisterExtension
    final FDBDatabaseExtension dbExtension = new FDBDatabaseExtension();
    @RegisterExtension
    final TestKeySpacePathManagerExtension pathManager = new TestKeySpacePathManagerExtension(dbExtension);

    private FDBDatabase fdb;
    private KeySpacePath path;
    private RecordMetaData metaData;
    private FDBRecordStore recordStore;

    @BeforeEach
    void setUp() {
        final FDBDatabaseFactory factory = dbExtension.getDatabaseFactory();
        factory.setInitialDelayMillis(2L);
        factory.setMaxDelayMillis(4L);
        factory.setMaxAttempts(100);

        fdb = dbExtension.getDatabase();
        fdb.setAsyncToSyncTimeout(5, TimeUnit.MINUTES);
        path = pathManager.createPath(TestKeySpace.RECORD_STORE);
    }

    private void openSimpleMetaData(@Nonnull Index index) {
        RecordMetaDataBuilder metaDataBuilder = RecordMetaData.newBuilder().setRecords(TestRecords1Proto.getDescriptor());
        metaDataBuilder.addIndex("MySimpleRecord", index);
        metaData = metaDataBuilder.getRecordMetaData();
    }

    @Nonnull
    private FDBRecordStore.Builder createStoreBuilder() {
        return FDBRecordStore.newBuilder()
                .setMetaDataProvider(metaData)
                .setFormatVersion(FormatVersion.getMaximumSupportedVersion())
                .setKeySpacePath(path);
    }

    private FDBRecordContext openContext() {
        FDBRecordContext context = fdb.openContext();
        recordStore = createStoreBuilder().setContext(context).createOrOpen(FDBRecordStoreBase.StoreExistenceCheck.NONE);
        return context;
    }

    private static void snooze(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private void saveRecordsAndBuildWithoutMarkingReadable(@Nonnull Index index) {
        try (FDBRecordContext context = openContext()) {
            recordStore.clearAndMarkIndexWriteOnly(index).join();
            for (long i = 0; i < 10; i++) {
                recordStore.saveRecord(TestRecords1Proto.MySimpleRecord.newBuilder()
                        .setRecNo(i).setNumValue2((int)i).build());
            }
            context.commit();
        }
        try (OnlineIndexer indexer = newIndexer(index)) {
            indexer.buildIndex(false);
        }
        try (FDBRecordContext context = openContext()) {
            assertThat(recordStore.getIndexState(index).isWriteOnly()).isTrue();
            context.commit();
        }
    }

    @Nonnull
    private OnlineIndexer newIndexer(@Nonnull Index index) {
        return OnlineIndexer.newBuilder()
                .setDatabase(fdb)
                .setRecordStoreBuilder(createStoreBuilder())
                .addTargetIndex(index)
                .build();
    }

    @Test
    void blockWithoutTtlAfterTimedBlockDoesNotExpire() {
        // BUG AQA-45: IndexingBase.performIndexingStampOperation copies the old stamp and only sets
        // blockExpireEpochMilliSeconds for a positive ttl, so a block without ttl inherits the expiry of an earlier
        // timed block (UNBLOCK does not clear it). Spec: OnlineIndexer.blockIndexBuilds javadoc ("@param ttlSeconds
        // if non-null, the block will automatically expire after this value").
        // A block requested without a ttl must not inherit the expiration time of an earlier, timed block
        final Index index = new Index("simple$num_value_2", field("num_value_2"), IndexTypes.VALUE);
        openSimpleMetaData(index);
        saveRecordsAndBuildWithoutMarkingReadable(index);
        try (OnlineIndexer indexer = newIndexer(index)) {
            indexer.blockIndexBuilds("timed", 1L);
            indexer.unblockIndexBuilds(null);
            final IndexBuildProto.IndexBuildIndexingStamp stamp = indexer.blockIndexBuilds("forever", null).get(index.getName());
            assertThat(stamp.getBlock()).isTrue();
        }
        snooze(1500);
        try (OnlineIndexer indexer = newIndexer(index)) {
            // "ttlSeconds if non-null, the block will automatically expire after this value (in seconds)"
            assertThatThrownBy(indexer::buildIndex)
                    .isInstanceOf(RecordCoreException.class)
                    .hasMessageContaining("blocked");
        }
    }
}
