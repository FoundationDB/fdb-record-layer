/*
 * BitmapValueIndexDefinition.java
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

package com.apple.foundationdb.record.provider.foundationdb.indexes;

import com.apple.foundationdb.record.IndexEntry;
import com.apple.foundationdb.record.IndexScanType;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TestRecordsIndexScenariosProto;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.IndexScanRange;
import com.apple.foundationdb.record.provider.foundationdb.indexes.scenarios.IndexDefinition;
import com.apple.foundationdb.record.provider.foundationdb.indexes.scenarios.IndexTarget;
import com.apple.foundationdb.record.provider.foundationdb.indexes.scenarios.ScenarioRecords;

class BitmapValueIndexDefinition implements IndexDefinition {
    @Override
    public TestRecordsIndexScenariosProto.IndexedMessage generateIndexedMessage(final int ordinal) {
        // The value is the record's bit position in the index's bitmaps: the maintainer sets one bit per
        // record, so it must be an integer that is unique per record (a null value is not indexed at all).
        // Records are packed into fixed-size bitmaps by position, so the positions should also be dense;
        // the ordinal is, and with the small bitmaps this test uses (16 bits), neighbouring records share one.
        return TestRecordsIndexScenariosProto.IndexedMessage.newBuilder()
                .setIntValue(ordinal)
                .build();
    }

    @Override
    public Index buildIndex(final IndexTarget target) {
        // The grouped column is the bit position; groupBy(empty) is a single bitmap, groupBy(group) is one
        // bitmap per group.
        return new Index(ScenarioRecords.INDEX_NAME,
                target.indexedField(ScenarioRecords.INT_VALUE).groupBy(target.groupingPrefix()),
                IndexTypes.BITMAP_VALUE, BitmapValueIndexTest.SMALL_BITMAP_OPTIONS);
    }

    @Override
    public RecordCursor<IndexEntry> scanIndex(final FDBRecordStore store, final Index index,
                                              final ScanProperties scanProperties) {
        return store.scanIndex(index,
                new IndexScanRange(IndexScanType.BY_GROUP, TupleRange.ALL), null, scanProperties);
    }
}
