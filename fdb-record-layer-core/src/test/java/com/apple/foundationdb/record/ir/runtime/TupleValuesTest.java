/*
 * TupleValuesTest.java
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

import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.tuple.Tuple;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.UUID;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link TupleValues}: a value of each kind is the same value after its tuple form went through the bytes of
 * a tuple, and the types whose values a resume creates again have no tuple form. Linking registers the record types
 * and the enum types of the program, which the tuple forms of their values need.
 */
class TupleValuesTest {
    private static final ExecutableProgram PROGRAM = ExecutableProgram.link(Resolution.resolve(Lowering.lower(
            parseProgram("""
                    typealias color = enum<RED = 0, GREEN = 1>
                    let c: color = .GREEN
                    let r = (id: 1, name: "a", tags: ["x", "y"], inner: (count: 2), missing: #nullable(3))
                    let u = #union<union<enum<A, B>> { .A: record<id: int>, .B: string }>(.A, (id: 7))"""))));

    @Test
    void decodeOfEncodedValueGivesValueAgain() {
        assertRoundTrip(parseType("int"), 5);
        assertRoundTrip(parseType("bigint"), 5L);
        assertRoundTrip(parseType("float"), 1.5f);
        assertRoundTrip(parseType("double"), 2.5d);
        assertRoundTrip(parseType("boolean"), true);
        assertRoundTrip(parseType("string"), "s");
        assertRoundTrip(parseType("bytes"), ByteString.copyFromUtf8("b"));
        assertRoundTrip(parseType("uuid"), new UUID(1L, 2L));
        assertRoundTrip(parseType("int?"), null);
        assertRoundTrip(parseType("[string?]"), Arrays.asList("x", null));
        // an enum value is its number
        final IEnumType color = (IEnumType)valueType(0);
        assertRoundTrip(color, PROGRAM.enumValue(color, color.values().get(1)));
        // a record with an array, a nested record, and a field that is not set
        final IRecordType record = (IRecordType)valueType(1);
        final IRecordType inner = (IRecordType)record.fields().get(3).type();
        final Message innerMessage = MessageValues.record(PROGRAM.typeRepository(), PROGRAM.cascadesRecordType(inner),
                ImmutableList.of(2));
        assertRoundTrip(record, MessageValues.record(PROGRAM.typeRepository(), PROGRAM.cascadesRecordType(record),
                Arrays.asList(1, "a", ImmutableList.of("x", "y"), innerMessage, null)));
    }

    @Test
    void decodeOfEncodedUnionValueGivesValueAgain() {
        // a union value is its tag and its member value; the tag tells the member type when the value is decoded
        final IType tagged = parseType("union<enum<A, B>> { .A: int, .B: string }");
        assertRoundTrip(tagged, new UnionValue(0, 5));
        assertRoundTrip(tagged, new UnionValue(1, "s"));
        assertRoundTrip(tagged.withNullability(true), null);
        final IType regular = parseType("int | string");
        assertRoundTrip(regular, new UnionValue(PROGRAM.typeIdentity(parseType("string")), "x"));
        assertRoundTrip(parseType("[int | string]"), Arrays.asList(
                new UnionValue(PROGRAM.typeIdentity(parseType("int")), 3), null));
        // a member that is a record
        final IRecordType member = (IRecordType)parseType("record<id: int>");
        assertRoundTrip(valueType(2), new UnionValue(0, MessageValues.record(PROGRAM.typeRepository(),
                PROGRAM.cascadesRecordType(member), ImmutableList.of(7))));
        // a token of one member is its tag, and a token of several members the tuple of its tags
        assertRoundTrip(parseType("tag<int | string, int>"), new TagToken(PROGRAM.typeIdentity(parseType("int"))));
        assertRoundTrip(parseType("tags<" + tagged + ", " + tagged + ">"), new TagsToken(ImmutableSet.of(0L, 1L)));
    }

    @Test
    void hasTupleFormIsFalseForTypesWithoutValueToSave() {
        assertThat(TupleValues.hasTupleForm(valueType(1))).isTrue();
        assertThat(TupleValues.hasTupleForm(parseType("[record<a: int, b: [string?]>?]"))).isTrue();
        // a resume creates streams and functions again, half and void have no value at run time outside of a vector,
        // and a meta token is a type
        assertThat(TupleValues.hasTupleForm(parseType("stream<int>"))).isFalse();
        assertThat(TupleValues.hasTupleForm(parseType("(int) -> int"))).isFalse();
        assertThat(TupleValues.hasTupleForm(parseType("record<a: int, f: (int) -> int>"))).isFalse();
        assertThat(TupleValues.hasTupleForm(parseType("half"))).isFalse();
        assertThat(TupleValues.hasTupleForm(parseType("meta<int>"))).isFalse();
        // a union value has a tuple form if each of its member values has one
        assertThat(TupleValues.hasTupleForm(parseType("int | record<a: [string]>"))).isTrue();
        assertThat(TupleValues.hasTupleForm(parseType("int | ((int) -> int)"))).isFalse();
        assertThat(TupleValues.hasTupleForm(parseType("tag<int | string, int>"))).isTrue();
    }

    /**
     * Checks that a value is the same value after its tuple form went through the bytes of a tuple, which give a nested
     * tuple as a list.
     */
    private static void assertRoundTrip(@Nonnull final IType type, @Nullable final Object value) {
        final byte[] bytes = Tuple.from(TupleValues.encode(type, value, PROGRAM)).pack();
        assertThat(TupleValues.decode(type, Tuple.fromBytes(bytes).get(0), PROGRAM)).as("a value of %s", type)
                .isEqualTo(value);
    }

    /**
     * Returns the type of the value of a {@code let} of the program.
     */
    @Nonnull
    private static IType valueType(final int statement) {
        return ((IResolvedLetFragment)PROGRAM.program().statements().get(statement)).expression().type();
    }
}
