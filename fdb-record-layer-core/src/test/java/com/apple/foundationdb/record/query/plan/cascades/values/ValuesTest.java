/*
 * ValuesTest.java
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

package com.apple.foundationdb.record.query.plan.cascades.values;

import com.apple.foundationdb.record.query.plan.cascades.Column;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link Values#findCommonRecord} and {@link Values#collapseSimpleSelectMaybe}.
 */
class ValuesTest {
    private static final Type LONG = Type.primitiveType(Type.TypeCode.LONG, false);

    private static final Type.Record RECORD = Type.Record.fromFields(false, ImmutableList.of(
            Type.Record.Field.of(LONG, Optional.of("a")),
            Type.Record.Field.of(LONG, Optional.of("b")),
            Type.Record.Field.of(LONG, Optional.of("c"))));

    private static final Type.Record NESTED = Type.Record.fromFields(false, ImmutableList.of(
            Type.Record.Field.of(RECORD, Optional.of("r"))));

    private static QuantifiedObjectValue record(final String alias) {
        return QuantifiedObjectValue.of(CorrelationIdentifier.of(alias), RECORD);
    }

    private static FieldValue field(final Value base, final int ordinal) {
        return FieldValue.ofOrdinalNumber(base, ordinal);
    }

    private static RecordConstructorValue rcv(final Value... children) {
        return RecordConstructorValue.ofUnnamed(ImmutableList.copyOf(children));
    }

    /**
     * Tests that the record is found if the record constructor reads all fields of it in order.
     */
    @Test
    void testFindCommonRecord1() {
        final QuantifiedObjectValue q = record("q");
        assertThat(Values.findCommonRecord(rcv(field(q, 0), field(q, 1), field(q, 2)))).isEqualTo(q);
    }

    /**
     * Tests that the record is found if the record constructor reads only the leading fields of it.
     */
    @Test
    void testFindCommonRecord2() {
        final QuantifiedObjectValue q = record("q");
        assertThat(Values.findCommonRecord(rcv(field(q, 0), field(q, 1)))).isEqualTo(q);
    }

    /**
     * Tests that no record is found for a record constructor without children.
     */
    @Test
    void testFindCommonRecord3() {
        assertThat(Values.findCommonRecord(rcv())).isNull();
    }

    /**
     * Tests that no record is found if a child of the record constructor is not a field value.
     */
    @Test
    void testFindCommonRecord4() {
        final QuantifiedObjectValue q = record("q");
        assertThat(Values.findCommonRecord(rcv(field(q, 0), LiteralValue.ofScalar(1L)))).isNull();
        assertThat(Values.findCommonRecord(rcv(LiteralValue.ofScalar(1L), field(q, 1)))).isNull();
    }

    /**
     * Tests that no record is found if the fields are not read in order.
     */
    @Test
    void testFindCommonRecord5() {
        final QuantifiedObjectValue q = record("q");
        assertThat(Values.findCommonRecord(rcv(field(q, 1), field(q, 0)))).isNull();
    }

    /**
     * Tests that no record is found if the fields that are read do not start at the first field.
     */
    @Test
    void testFindCommonRecord6() {
        final QuantifiedObjectValue q = record("q");
        assertThat(Values.findCommonRecord(rcv(field(q, 1), field(q, 2)))).isNull();
    }

    /**
     * Tests that no record is found if the fields are read from different records.
     */
    @Test
    void testFindCommonRecord7() {
        assertThat(Values.findCommonRecord(rcv(field(record("q1"), 0), field(record("q2"), 1)))).isNull();
    }

    /**
     * Tests that the record is found if its fields are read through a path of several fields.
     */
    @Test
    void testFindCommonRecord8() {
        final FieldValue inner = field(QuantifiedObjectValue.of(CorrelationIdentifier.of("q"), NESTED), 0);
        assertThat(Values.findCommonRecord(rcv(
                FieldValue.ofOrdinalNumberAndFuseIfPossible(inner, 0),
                FieldValue.ofOrdinalNumberAndFuseIfPossible(inner, 1)))).isEqualTo(inner);
    }

    /**
     * Tests that the record is found if some of its fields are read through a path of several fields, and others from
     * the record itself.
     */
    @Test
    void testFindCommonRecord9() {
        final FieldValue inner = field(QuantifiedObjectValue.of(CorrelationIdentifier.of("q"), NESTED), 0);
        assertThat(Values.findCommonRecord(rcv(
                FieldValue.ofOrdinalNumberAndFuseIfPossible(inner, 0),
                field(inner, 1),
                FieldValue.ofOrdinalNumberAndFuseIfPossible(inner, 2)))).isEqualTo(inner);
    }

    /**
     * Tests that a record constructor over all fields of a record collapses to the record.
     */
    @Test
    void testCollapseSimpleSelect1() {
        final QuantifiedObjectValue q = record("q");
        final RecordConstructorValue named = RecordConstructorValue.ofColumns(ImmutableList.of(
                Column.of(Optional.of("a"), field(q, 0)),
                Column.of(Optional.of("b"), field(q, 1)),
                Column.of(Optional.of("c"), field(q, 2))));
        assertThat(Values.collapseSimpleSelectMaybe(named)).contains(q);
    }

    /**
     * Tests that a record constructor over only some fields of a record does not collapse, as its type is not the type
     * of the record.
     */
    @Test
    void testCollapseSimpleSelect2() {
        final QuantifiedObjectValue q = record("q");
        assertThat(Values.collapseSimpleSelectMaybe(rcv(field(q, 0), field(q, 1)))).isEmpty();
    }
}
