/*
 * LuceneScanQueryTest.java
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

import com.apple.foundationdb.tuple.Tuple;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of {@link LuceneScanQuery} that do not need a database.
 */
class LuceneScanQueryTest {
    private static final Tuple GROUP_KEY = Tuple.from(1L);
    private static final Query QUERY = new TermQuery(new Term("text", "vision"));
    private static final Sort SORT = new Sort(SortField.FIELD_SCORE);
    private static final List<String> STORED_FIELDS = List.of("text");
    private static final List<LuceneIndexExpressions.DocumentFieldType> STORED_FIELD_TYPES = List.of(LuceneIndexExpressions.DocumentFieldType.TEXT);
    private static final Map<String, Set<String>> TERM_MAP = Map.of("text", Set.of("vision"));

    @Test
    void constructorWithoutIncludeScoreValueDoesNotIncludeScore() {
        final LuceneScanQuery scanQuery = new LuceneScanQuery(LuceneScanTypes.BY_LUCENE, GROUP_KEY, QUERY, SORT,
                STORED_FIELDS, STORED_FIELD_TYPES, null, TERM_MAP);

        assertThat(scanQuery.isIncludeScoreValue()).isFalse();
        assertThat(scanQuery.getScanType()).isEqualTo(LuceneScanTypes.BY_LUCENE);
        assertThat(scanQuery.getGroupKey().equals(GROUP_KEY)).isTrue();
        assertThat(scanQuery.getQuery()).isSameAs(QUERY);
        assertThat(scanQuery.getSort()).isSameAs(SORT);
        assertThat(scanQuery.getStoredFields()).isEqualTo(STORED_FIELDS);
        assertThat(scanQuery.getStoredFieldTypes()).isEqualTo(STORED_FIELD_TYPES);
        assertThat(scanQuery.getLuceneQueryHighlightParameters()).isNull();
        assertThat(scanQuery.getTermMap()).isEqualTo(TERM_MAP);
    }
}
