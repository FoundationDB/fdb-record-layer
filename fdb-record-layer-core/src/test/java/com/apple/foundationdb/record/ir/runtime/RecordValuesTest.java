/*
 * RecordValuesTest.java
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

package com.apple.foundationdb.record.ir.runtime;

import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link RecordValues}: the two forms of a record at run time, and the parts of an element that a computed
 * value keeps.
 */
class RecordValuesTest {
    private static final Message RECORD = TestRecords1Proto.MySimpleRecord.newBuilder().setRecNo(1L).build();
    private static final Message OTHER = TestRecords1Proto.MySimpleRecord.newBuilder().setRecNo(2L).build();

    @Test
    void messageOfRecordIsRecordOrDatumOfItsQueryResult() {
        assertThat(RecordValues.message(RECORD)).isSameAs(RECORD);
        assertThat(RecordValues.message(QueryResult.ofComputed(RECORD, Tuple.from(1L)))).isSameAs(RECORD);
    }

    @Test
    void datumOfValueIsValueOrDatumOfItsQueryResult() {
        assertThat(RecordValues.datum(3)).isEqualTo(3);
        assertThat(RecordValues.datum(null)).isNull();
        assertThat(RecordValues.datum(QueryResult.ofComputed(RECORD))).isSameAs(RECORD);
    }

    @Test
    void elementOfValueKeepsQueryResultOfValue() {
        final QueryResult element = QueryResult.ofComputed(RECORD, Tuple.from(1L));
        assertThat(RecordValues.element(element)).isSameAs(element);
        // a value without a query result becomes an element of its own, without a primary key
        final QueryResult computed = RecordValues.element(3);
        assertThat(computed.getDatum()).isEqualTo(3);
        // a tuple is iterable and comparable, so the assertions take it as an object
        assertThat((Object)computed.getPrimaryKey()).isNull();
    }

    @Test
    void withComputedKeepsPartsOfElementWithComputedDatum() {
        final QueryResult element = QueryResult.ofComputed(RECORD, Tuple.from(1L));
        final QueryResult result = (QueryResult)RecordValues.withComputed(element, OTHER);
        assertThat(result.getDatum()).isSameAs(OTHER);
        assertThat((Object)result.getPrimaryKey()).isEqualTo(Tuple.from(1L));
        // a computed value that came with a query result itself gives only its datum
        final QueryResult replaced =
                (QueryResult)RecordValues.withComputed(element, QueryResult.ofComputed(OTHER, Tuple.from(2L)));
        assertThat(replaced.getDatum()).isSameAs(OTHER);
        assertThat((Object)replaced.getPrimaryKey()).isEqualTo(Tuple.from(1L));
        // an element without a query result has no parts to keep
        assertThat(RecordValues.withComputed(RECORD, OTHER)).isSameAs(OTHER);
    }
}
