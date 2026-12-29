/*
 * FrlIrUnionTypeParsingTest.java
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

package com.apple.foundationdb.record.ir;

import com.apple.foundationdb.record.ir.cascades.CascadesTypeConverter;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.Optional;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for union types and the token types of their members: tagged unions with an enum discriminator, regular unions
 * whose tags are their member types, and the types {@code tag<U, T>} and {@code tags<U, S>}.
 */
class FrlIrUnionTypeParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IEnumType STORE_TYPE = new IEnumType(false, ImmutableList.of(
            new IEnumType.Value("Restaurant", 0), new IEnumType.Value("Review", 1)));
    private static final IType RESTAURANT = record("id", INT);
    private static final IType REVIEW = record("rating", INT);
    private static final String STORE_RECORD =
            "union<enum<Restaurant, Review>> { .Restaurant: record<id: int>, .Review: record<rating: int> }";

    @Test
    void parseTypeTaggedUnionHasMembersByTag() {
        final IUnionType union = (IUnionType)parseType(STORE_RECORD);
        assertThat(union.isRegular()).isFalse();
        assertThat(union.discriminator()).contains(STORE_TYPE);
        assertThat(union.taggedMembers()).isEqualTo(ImmutableMap.of(
                STORE_TYPE.values().get(0), RESTAURANT, STORE_TYPE.values().get(1), REVIEW));
        assertThat(union.memberType(STORE_TYPE.values().get(1))).contains(REVIEW);
    }

    @Test
    void parseTypeOrderOfMembersDoesNotMatter() {
        final IType tagged = parseType(STORE_RECORD);
        final IType swapped = parseType(
                "union<enum<Restaurant, Review>> { .Review: record<rating: int>, .Restaurant: record<id: int> }");
        assertThat(swapped).isEqualTo(tagged).hasSameHashCodeAs(tagged);
        final IType regular = parseType("int | string");
        assertThat(parseType("string | int")).isEqualTo(regular).hasSameHashCodeAs(regular);
        assertThat(((IUnionType)regular).memberTypes()).containsExactlyInAnyOrder(INT, STRING);
    }

    @Test
    void parseTypeRegularUnionHasOneMemberForEachType() {
        // the tag of a member of a regular union is its type, so a type that occurs twice is one member, and a union
        // of one member stays a union
        assertThat(parseType("int | int")).isEqualTo(IUnionType.regular(false, ImmutableList.of(INT)));
    }

    @Test
    void parseTypeUnionStatesItsNullability() {
        assertThat(parseType("(int | string)?").isNullable()).isTrue();
        assertThat(parseType(STORE_RECORD + "?").isNullable()).isTrue();
        assertThat(parseType("(int | string)?")).isEqualTo(parseType("int | string").withNullability(true));
    }

    @Test
    void parseTypeNullableMemberFails() {
        assertThatThrownBy(() -> parseType("int? | string"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a member of a union is not nullable; the union states its nullability itself, as in "
                        + "(int | string)?");
        assertThatThrownBy(() -> parseType("(int?) | string")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> parseType("union<enum<A>> { .A: int? }")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseTypeBarBindsTighterThanArrow() {
        // the bar belongs to the result type, and a member that is a function type needs parentheses
        assertThat(parseType("(int) -> int | string")).isInstanceOfSatisfying(IFunctionType.class,
                function -> assertThat(function.resultType()).isEqualTo(parseType("int | string")));
        assertThat(parseType("((int) -> int) | string")).isInstanceOfSatisfying(IUnionType.class,
                union -> assertThat(union.memberTypes()).contains(new IFunctionType(false, ImmutableList.of(INT), INT)));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            STORE_RECORD,
            "int | string",
            "(int | string)?",
            "((int) -> int) | string",
            "(int | string) | bigint",
            "union<enum<A = -1, B, C>> { .A: int, .C: int }?",
            "union<enum<`enum`>> { .`enum`: string }",
            "[int | string]",
            "tag<int | string, int>",
    })
    void parseTypeTextOfTypeGivesTheSameType(@Nonnull final String text) {
        final IType type = parseType(text);
        assertThat(parseType(type.toString())).isEqualTo(type);
    }

    @Test
    void parseTypeUnionDoesNotUnnest() {
        // a regular union that is a member of another one stays a member of its own
        final IUnionType nested = (IUnionType)parseType("(int | string) | bigint");
        assertThat(nested.memberTypes()).hasSize(2).contains(parseType("int | string"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the tags are values of the discriminator, distinct, also in their numbers
            "union<enum<A, B>> { .C: int }",
            "union<enum<A, B>> { .A: int, .A: string }",
            "union<enum<A = 1, B = 1>> { .A: int, .B: string }",
            // the discriminator is an enum type that is not nullable
            "union<int> { .A: int }",
            "union<enum<A>?> { .A: int }",
            // a union has at least one member
            "union<enum<A>> { }",
            // a member is not void, a stream type, a meta type, or a token type
            "union<enum<A>> { .A: stream<int> }",
            "union<enum<A>> { .A: meta<int> }",
            "int | stream<int>",
            "() | int",
            // a field of a record is not of a union type or a token type, so that every record type is a Cascades type
            "record<x: int | string>",
            "record<x: (int | string)?>",
            "record<x: [int | string]>",
            "record<t: tag<int | string, int>>",
    })
    void parseTypeInvalidUnionFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseType(text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseTypeTokenTypesRelateUnionWithMembers() {
        final IType union = parseType(STORE_RECORD);
        assertThat(parseType("tag<" + STORE_RECORD + ", record<id: int>>")).isEqualTo(new ITagType(union, RESTAURANT));
        final IType sub = parseType("union<enum<Restaurant, Review>> { .Review: record<rating: int> }");
        assertThat(parseType("tags<" + STORE_RECORD + ", " + sub + ">")).isEqualTo(new ITagsType(union, sub));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the member type of a tag type is a member type of its union
            "tag<int | string, bigint>",
            "tag<int, int>",
            // the second type of a tags type is a sub-union of the first one, of the same kind
            "tags<int | string, int | bigint>",
            "tags<int | string, union<enum<A>> { .A: int }>",
            // a token type is never nullable
            "(tag<int | string, int>)?",
    })
    void parseTypeInvalidTokenTypeFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseType(text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseTypeTaggedUnionIsSubtypeByMemberTypes() {
        // as a record: the same tags, and member types that are subtypes of those of the same tags
        assertThat(parseType("union<enum<A>> { .A: record<x: int> }")
                .isSubtypeOf(parseType("union<enum<A>> { .A: record<x: int?> }?"))).isTrue();
        assertThat(parseType("union<enum<A>> { .A: record<x: int?> }")
                .isSubtypeOf(parseType("union<enum<A>> { .A: record<x: int> }"))).isFalse();
        // in a regular union, a member type is its tag, so another member type is another member
        assertThat(parseType("record<x: int> | string").isSubtypeOf(parseType("record<x: int?> | string")))
                .isFalse();
        assertThat(parseType("int | string").isSubtypeOf(parseType("(string | int)?"))).isTrue();
    }

    @Test
    void parseProgramGenericSignatureWithTokenType() {
        final IProgramFragment program = parseProgram(
                "extern func typeFilter<U, T>(_ records: stream<U>, _ member: tag<U, T>) -> stream<T>");
        final IFunctionDeclarationFragment declaration = (IFunctionDeclarationFragment)program.statements().get(0);
        assertThat(declaration.parameters().get(1).type())
                .isEqualTo(new ITagType(new IGenericType("U", false), new IGenericType("T", false)));
        // the type arguments of a reference fill in the token type
        assertThat(IGenericType.substitute(ImmutableMap.of("U", parseType(STORE_RECORD), "T", RESTAURANT),
                declaration.parameters().get(1).type()))
                .isEqualTo(new ITagType(parseType(STORE_RECORD), RESTAURANT));
        assertThat(declaration.resultType()).isEqualTo(new IStreamType(new IGenericType("T", false)));
    }

    @Test
    void parseProgramUnionTypeThroughAliases() {
        final IProgramFragment program = parseProgram("""
                typealias storeType = enum<Restaurant, Review>
                typealias storeRecord = union<storeType> { .Restaurant: record<id: int>, .Review: record<rating: int> }
                extern func f(_ r: storeRecord) -> void""");
        final IFunctionDeclarationFragment declaration = (IFunctionDeclarationFragment)program.statements().get(2);
        assertThat(declaration.parameters().get(0).type()).isEqualTo(parseType(STORE_RECORD));
    }

    @Test
    void parseProgramUnionTagAndTagsStayNames() {
        assertThat(parseProgram("""
                let union = 1
                let tag = union
                let tags = tag""").statements()).hasSize(3);
    }

    @Test
    void unionTypeIsNotCascadesType() {
        assertThatThrownBy(() -> CascadesTypeConverter.toCascades(parseType("int | string")))
                .hasMessageContaining("union types and the token types of unions are not Cascades types");
    }

    @Test
    void linkProgramWithUnionTypesLinks() {
        assertThat(ExecutableProgram.link(Resolution.resolve(Lowering.lower(parseProgram("""
                let m = #meta<int | string>()
                let u = #union<int | string, int>(5)
                let i = u as int""")))).program().statements()).isNotEmpty();
    }

    @Test
    void parseProgramRecordWithUnionFieldFails() {
        // every record type is a Cascades type, and a union type is not one
        assertThatThrownBy(() -> parseProgram("let p = (name: \"x\", item: #union<int | string, int>(5))"))
                .hasMessage("a field of a record cannot be of a union type or of a token type of a union, also not as "
                        + "the element type of an array, so that every record type is a Cascades type");
    }

    @Nonnull
    private static IType record(@Nonnull final String field, @Nonnull final IType type) {
        return new IRecordType(false, ImmutableList.of(new IRecordType.Field(type, Optional.of(field), Optional.empty())));
    }
}
