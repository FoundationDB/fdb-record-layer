/*
 * LuceneScoreHelpers.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.provider.foundationdb.FDBQueriedRecord;
import com.google.protobuf.Message;

import javax.annotation.Nullable;

/**
 * Helpers for reading the Lucene score of the records returned by a query.
 * The score is only available if the query asked for it, see {@link LuceneQueryComponent#isIncludeScoreValue()}.
 */
@API(API.Status.EXPERIMENTAL)
public final class LuceneScoreHelpers {
    private LuceneScoreHelpers() {
    }

    /**
     * Get the Lucene score of a record returned by a query.
     *
     * @param queriedRecord a record returned by a query
     * @param <M> the type of the record
     * @return the Lucene score of the record, or {@code null} if the record is {@code null}, did not come from a
     * Lucene search, or the query did not ask for the score
     */
    @Nullable
    public static <M extends Message> Float scoreOf(@Nullable final FDBQueriedRecord<M> queriedRecord) {
        if (queriedRecord == null) {
            return null;
        }
        final IndexEntry indexEntry = queriedRecord.getIndexEntry();
        if (indexEntry instanceof LuceneRecordCursor.ScoreDocIndexEntry scoreDocEntry) {
            return scoreDocEntry.getScore();
        } else {
            return null;
        }
    }
}
