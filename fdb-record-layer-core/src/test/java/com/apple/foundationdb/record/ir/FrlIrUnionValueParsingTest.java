/*
 * FrlIrUnionValueParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.INarrowingFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.ITagConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.ITagsConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IUnionConstructorFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static com.apple.foundationdb.record.ir.FrlIrParsing.referencedFunction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the values of union types: the tokens of their members, {@code #tag} and {@code #tags}, the union values,
 * {@code #union}, the narrowings, {@code as} and {@code by}, and a type filter that learns its result type from a token.
 */
class FrlIrUnionValueParsingTest {
    /**
     * A tagged union of the records of a store, a stream of it, a stream of a regular union, and the overloaded type
     * filter with its variants for a token of one member and of several members.
     */
    private static final String STORE = """
            typealias storeType = enum<Restaurant, Review>
            typealias restaurantType = record<id: int>
            typealias reviewType = record<rating: int>
            typealias storeRecord = union<storeType> { .Restaurant: restaurantType, .Review: reviewType }
            extern func all() -> stream<storeRecord>
            extern func mixed() -> stream<int | string>
            overloaded func typeFilter<A, B>(_ records: A, _ members: B)
            extern variant<U, T> func typeFilter<stream<U>, tag<U, T>>(_ records: stream<U>, _ members: tag<U, T>)
                    -> stream<T>
            extern variant<U, S> func typeFilter<stream<U>, tags<U, S>>(_ records: stream<U>, _ members: tags<U, S>)
                    -> stream<S>
            """;
    private static final IType STORE_RECORD = parseType(
            "union<enum<Restaurant, Review>> { .Restaurant: record<id: int>, .Review: record<rating: int> }");
    private static final IType RESTAURANT = parseType("record<id: int>");
    private static final IType REVIEW = parseType("record<rating: int>");

    @Test
    void parseProgramTagOfTaggedUnionHasMemberType() {
        final ILetFragment let = let(parseProgram(STORE + "let t = #tag<storeRecord>(.Restaurant)"), "t");
        assertThat(let.type()).isEqualTo(new ITagType(STORE_RECORD, RESTAURANT));
        assertThat(let.expression()).isInstanceOfSatisfying(ITagConstructorFragment.class,
                token -> assertThat(token.tag().orElseThrow().name()).isEqualTo("Restaurant"));
    }

    @Test
    void parseProgramTagOfRegularUnionNamesMemberType() {
        final ILetFragment let = let(parseProgram("let t = #tag<int | string, int>()"), "t");
        assertThat(let.type()).isEqualTo(new ITagType(parseType("int | string"), parseType("int")));
        assertThat(((ITagConstructorFragment)let.expression()).tag()).isEmpty();
    }

    @Test
    void parseProgramTagsHaveSubUnion() {
        final ILetFragment tagged = let(parseProgram(STORE + "let t = #tags<storeRecord>(.Review)"), "t");
        assertThat(tagged.type()).isEqualTo(new ITagsType(STORE_RECORD,
                parseType("union<enum<Restaurant, Review>> { .Review: record<rating: int> }")));
        assertThat(((ITagsConstructorFragment)tagged.expression()).tags()).hasSize(1);
        final ILetFragment regular = let(parseProgram("let t = #tags<int | string | bigint, int | string>()"), "t");
        assertThat(regular.type()).isEqualTo(new ITagsType(parseType("int | string | bigint"),
                parseType("int | string")));
    }

    @Test
    void parseProgramTypeFilterGetsMemberTypeFromToken() {
        final IProgramFragment program = parseProgram(STORE + """
                let r = typeFilter(all(), #tag<storeRecord>(.Restaurant))
                let s = typeFilter(all(), #tag(.Review))
                let i = typeFilter(mixed(), #tag<int | string, int>())""");
        assertThat(let(program, "r").type()).isEqualTo(new IStreamType(RESTAURANT));
        // without type arguments, the token takes its union from the stream, through the choice of the variant
        assertThat(let(program, "s").type()).isEqualTo(new IStreamType(REVIEW));
        assertThat(let(program, "i").type()).isEqualTo(new IStreamType(parseType("int")));
        assertThat(referencedFunction(program, callee(let(program, "r"))).variant().orElseThrow().typeArguments()
                .get(1)).isInstanceOf(ITagType.class);
    }

    @Test
    void parseProgramTypeFilterOfSeveralMembersGivesSubUnion() {
        final IProgramFragment program = parseProgram(STORE + """
                let b = typeFilter(all(), #tags(.Restaurant, .Review))
                let r = typeFilter(all(), #tags<storeRecord>(.Restaurant))""");
        assertThat(let(program, "b").type()).isEqualTo(new IStreamType(STORE_RECORD));
        assertThat(let(program, "r").type()).isEqualTo(new IStreamType(
                parseType("union<enum<Restaurant, Review>> { .Restaurant: record<id: int> }")));
        assertThat(referencedFunction(program, callee(let(program, "b"))).variant().orElseThrow().typeArguments()
                .get(1)).isInstanceOf(ITagsType.class);
    }

    @Test
    void parseProgramUnionValueHasUnionType() {
        final IProgramFragment program = parseProgram(STORE + """
                let u = #union<storeRecord>(.Restaurant, (id: 5))
                let v = #union<int | string, int>(5)
                let w: storeRecord? = #union<storeRecord>(.Review, (rating: 2))""");
        assertThat(let(program, "u").type()).isEqualTo(STORE_RECORD);
        assertThat(let(program, "u").expression()).isInstanceOf(IUnionConstructorFragment.class);
        assertThat(let(program, "v").type()).isEqualTo(parseType("int | string"));
        assertThat(let(program, "w").type()).isEqualTo(STORE_RECORD.withNullability(true));
    }

    @Test
    void parseProgramUnionValueAcceptsSubtypeOfMemberType() {
        // a value with a type of its own can be of a subtype of the member type; a constructor takes its type from
        // its context instead
        final IProgramFragment program = parseProgram("""
                let r: record<x: int> = (x: 1)
                let u = #union<union<enum<A>> { .A: record<x: int?> }>(.A, r)""");
        assertThat(let(program, "u").type()).isEqualTo(parseType("union<enum<A>> { .A: record<x: int?> }"));
    }

    @Test
    void parseProgramNarrowingHasNullableMemberType() {
        final IProgramFragment program = parseProgram(STORE + """
                let u = #union<storeRecord>(.Restaurant, (id: 5))
                let r = u by .Restaurant
                let m = #tag<storeRecord>(.Review)
                let x = u by m
                let v = #union<int | string, int>(5)
                let i = v as int
                let s = u by #tags<storeRecord>(.Restaurant)""");
        assertThat(let(program, "r").type()).isEqualTo(RESTAURANT.withNullability(true));
        assertThat(let(program, "r").expression()).isInstanceOf(INarrowingFragment.class);
        assertThat(let(program, "x").type()).isEqualTo(REVIEW.withNullability(true));
        assertThat(let(program, "i").type()).isEqualTo(parseType("int?"));
        assertThat(let(program, "s").type()).isEqualTo(
                parseType("union<enum<Restaurant, Review>> { .Restaurant: record<id: int> }?"));
    }

    @Test
    void parseProgramNarrowingInIfLet() {
        // the narrowing is an expression, so an if let needs no change for it
        final IProgramFragment program = parseProgram(STORE + """
                extern func touch(_ x: int)
                let u = #union<storeRecord>(.Restaurant, (id: 5))
                if let r = u by .Restaurant {
                    touch(r.id)
                }
                let v: (int | string)? = null
                if let i = v as int {
                    touch(i)
                }""");
        assertThat(program.statements()).isNotEmpty();
    }

    @Test
    void parseProgramFrlIrTypeFilterNarrowsByTokenOfEitherKind() {
        // the body narrows by the token value, so it is an ordinary generic function, checked once, for both kinds
        final IProgramFragment program = parseProgram(STORE + """
                overloaded func filtered<A, B>(_ records: A, _ members: B)
                variant<U, T> func filtered<stream<U>, tag<U, T>>(_ records: stream<U>, _ members: tag<U, T>)
                        -> stream<T> {
                    stream {
                        consume records {
                            case .value(r):
                                if let m = r by members {
                                    yield m
                                }
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }
                variant<U, S> func filtered<stream<U>, tags<U, S>>(_ records: stream<U>, _ members: tags<U, S>)
                        -> stream<S> {
                    stream {
                        consume records {
                            case .value(r):
                                if let s = r by members {
                                    yield s
                                }
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }
                let r = filtered(all(), #tag(.Restaurant))
                let b = filtered(all(), #tags(.Restaurant, .Review))
                let i = filtered(mixed(), #tag<int | string, int>())""");
        assertThat(let(program, "r").type()).isEqualTo(new IStreamType(RESTAURANT));
        assertThat(let(program, "b").type()).isEqualTo(new IStreamType(STORE_RECORD));
        assertThat(let(program, "i").type()).isEqualTo(new IStreamType(parseType("int")));
        assertThat(referencedFunction(program, callee(let(program, "r"))))
                .isInstanceOfSatisfying(IFunctionDefinitionFragment.class,
                        variant -> assertThat(variant.typeParameters()).hasSize(2));
        // lowering substitutes the types of the reference into the body, and resolution resolves it
        assertThat(Resolution.resolve(Lowering.lower(program)).statements()).isNotEmpty();
    }

    @Test
    void parseProgramNarrowingLeavesNullabilityOfValueAsItIs() {
        // in a stream block, the statements share one inference, so the nullability of l is open at the narrowing;
        // the narrowing must not make it nullable, since the if let gives l a type that is not nullable
        final IProgramFragment program = parseProgram(STORE + """
                extern func plus(_ a: int, _ b: int) -> int
                let t = stream {
                    let last: (int | string)? = #union<int | string, int>(3)
                    if let l = last {
                        if let i = l as int {
                            yield plus(i, 100)
                        }
                    }
                }""");
        assertThat(Resolution.resolve(Lowering.lower(program)).statements()).isNotEmpty();
    }

    @Test
    void parseProgramInvalidTokensFail() {
        assertThatThrownBy(() -> parseProgram(STORE + "let t = #tag<storeRecord>(.Chef)"))
                .hasMessage("a tag of a token must be a tag of its union, which is a tagged union");
        assertThatThrownBy(() -> parseProgram(STORE + "let t = #tag<storeRecord, restaurantType>()"))
                .hasMessageStartingWith("a token with two type arguments names a member type or a sub-union");
        assertThatThrownBy(() -> parseProgram("let t = #tag<int | string>(.A)"))
                .hasMessageStartingWith("a token with one type argument names tags of a tagged union");
        assertThatThrownBy(() -> parseProgram("let t = #tag<int | string, bigint>()"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> parseProgram("let t = #tag()"))
                .hasMessageStartingWith("a token without type arguments names the tags of a tagged union");
        // the union of a token without type arguments must come from the context
        assertThatThrownBy(() -> parseProgram(STORE + "let t = #tag(.Restaurant)"))
                .hasMessage("the union of a token without type arguments must be known from its context by the end "
                        + "of the statement");
        assertThatThrownBy(() -> parseProgram(STORE + "let t = #tags<storeRecord>(.Review, .Review)"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramInvalidUnionValuesAndNarrowingsFail() {
        assertThatThrownBy(() -> parseProgram(STORE + "let u = #union<storeRecord>(.Restaurant, (rating: 5))"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> parseProgram(STORE + """
                let u = #union<storeRecord>(.Restaurant, (id: 5))
                let x = u as restaurantType"""))
                .hasMessageStartingWith("a narrowing with as names a member type of a regular union");
        assertThatThrownBy(() -> parseProgram("""
                let v = #union<int | string, int>(5)
                let x = v by .A"""))
                .hasMessageStartingWith("a narrowing by a tag needs a tagged union");
        assertThatThrownBy(() -> parseProgram("let x = 5 as int"))
                .hasMessageStartingWith("a narrowing by a tag or a type needs a value whose union type is known");
        // a token of another union
        assertThatThrownBy(() -> parseProgram(STORE + """
                let u = #union<storeRecord>(.Restaurant, (id: 5))
                let x = u by #tag<int | string, int>()"""))
                .hasMessage("the value of a narrowing must be of the union of its token");
    }

    @Test
    void parseProgramByAndTokenNamesStayNames() {
        assertThat(parseProgram("""
                let by = 1
                let x = by""").statements()).hasSize(2);
    }

    @Nonnull
    private static ILetFragment let(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        return program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(let -> let.name().equals(name))
                .findFirst()
                .orElseThrow();
    }

    @Nonnull
    private static IFunctionReferenceFragment callee(@Nonnull final ILetFragment let) {
        return (IFunctionReferenceFragment)((IFunctionCallFragment)let.expression()).callee();
    }
}
