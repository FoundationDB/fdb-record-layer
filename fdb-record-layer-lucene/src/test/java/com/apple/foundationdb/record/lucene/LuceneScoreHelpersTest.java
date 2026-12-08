/*
 * LuceneScoreHelpersTest.java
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

package com.apple.foundationdb.record.lucene;

import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.lucene.LuceneRecordCursor.ScoreDocIndexEntry;
import com.apple.foundationdb.record.provider.foundationdb.FDBQueriedRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.plan.QueryPlanner;
import com.apple.foundationdb.record.util.pair.Pair;
import com.apple.test.Tags;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.lucene.LuceneIndexTestUtils.SIMPLE_TEXT_SUFFIXES;
import static com.apple.foundationdb.record.lucene.LuceneIndexTestUtils.createSimpleDocument;
import static com.apple.foundationdb.record.provider.foundationdb.indexes.TextIndexTestUtils.SIMPLE_DOC;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of {@link LuceneScoreHelpers}.
 */
@Tag(Tags.RequiresFDB)
class LuceneScoreHelpersTest extends FDBRecordStoreTestBase {

    private void rebuildIndexMetaData(@Nonnull final FDBRecordContext context) {
        final Pair<FDBRecordStore, QueryPlanner> pair =
                LuceneIndexTestUtils.rebuildIndexMetaData(context, path, SIMPLE_DOC, SIMPLE_TEXT_SUFFIXES, isUseCascadesPlanner());
        this.recordStore = pair.getLeft();
        this.planner = pair.getRight();
    }

    private void saveDocuments() {
        // the more often "vision" occurs, the higher the score
        recordStore.saveRecord(createSimpleDocument(1L, "vision vision vision cat", 1));
        recordStore.saveRecord(createSimpleDocument(2L, "vision dog dog dog dog dog dog", 1));
        recordStore.saveRecord(createSimpleDocument(3L, "vision", 1));
    }

    @Nonnull
    private List<FDBQueriedRecord<Message>> search(final boolean includeScoreValue) throws Exception {
        final RecordQuery query = RecordQuery.newBuilder()
                .setRecordType(SIMPLE_DOC)
                .setFilter(new LuceneQueryComponent(LuceneQueryType.QUERY, "vision", false, List.of(), true, null, null, includeScoreValue))
                .build();
        try (RecordCursor<FDBQueriedRecord<Message>> cursor = recordStore.executeQuery(planner.plan(query))) {
            return cursor.asList().get();
        }
    }

    @Test
    void scoreOfNullRecordIsNull() {
        assertThat(LuceneScoreHelpers.scoreOf(null)).isNull();
    }

    @Test
    void scoreOfQueryResultIsScoreOfIndexEntry() throws Exception {
        try (FDBRecordContext context = openContext()) {
            rebuildIndexMetaData(context);
            saveDocuments();

            final List<FDBQueriedRecord<Message>> records = search(true);

            assertThat(records).hasSize(3);
            for (final FDBQueriedRecord<Message> queriedRecord : records) {
                final Float score = LuceneScoreHelpers.scoreOf(queriedRecord);
                assertThat(score).isNotNull().isPositive().isFinite()
                        .isEqualTo(((ScoreDocIndexEntry)queriedRecord.getIndexEntry()).getScore());
            }
            // the scores are those of the hits, not one value for the whole query
            final List<Float> scores = records.stream().map(LuceneScoreHelpers::scoreOf).collect(Collectors.toList());
            assertThat(scores).doesNotHaveDuplicates();
        }
    }

    @Test
    void scoreOfQueryResultIsNullWhenScoreWasNotRequested() throws Exception {
        try (FDBRecordContext context = openContext()) {
            rebuildIndexMetaData(context);
            saveDocuments();

            final List<FDBQueriedRecord<Message>> records = search(false);

            assertThat(records).hasSize(3)
                    .allSatisfy(queriedRecord -> assertThat(LuceneScoreHelpers.scoreOf(queriedRecord)).isNull());
        }
    }

    @Test
    void scoreOfRecordNotFromLuceneSearchIsNull() throws Exception {
        try (FDBRecordContext context = openContext()) {
            rebuildIndexMetaData(context);
            saveDocuments();

            // a plain record scan has no index entry at all
            final List<FDBQueriedRecord<Message>> records = recordStore.scanRecords(null, ScanProperties.FORWARD_SCAN)
                    .map(storedRecord -> FDBQueriedRecord.stored(storedRecord))
                    .asList().get();

            assertThat(records).hasSize(3)
                    .allSatisfy(queriedRecord -> assertThat(LuceneScoreHelpers.scoreOf(queriedRecord)).isNull());
        }
    }
}
