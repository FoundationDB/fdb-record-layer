/*
 * FrlIrInferredMemberResultTypeParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for members of modules and variants of overloaded functions that do not state their result type. Each member
 * of the block of a module and each variant of the block of an overloaded function can refer to each other one, also
 * to one after it. So a reference can need the result type of a function whose body the checker has not checked yet:
 * the checker then checks that body first. A cycle of functions that need each other's result types is an error.
 */
class FrlIrInferredMemberResultTypeParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    private static final String RECURSIVE = "the result type that the checker infers for a function or a template "
            + "instance cannot depend on itself: one of the functions must state its result type";

    @Test
    void parseProgramMemberInfersResultType() {
        final IProgramFragment program = parseProgram("module m {\n    func one() { return 1 }\n}\nlet x = m.one()");
        assertThat(member(program, 0, 0).resultType()).isEqualTo(INT);
        assertThat(valueOf(program, "x").type()).isEqualTo(INT);
    }

    @Test
    void parseProgramMemberGetsResultTypeOfLaterMember() {
        // the body of two needs the result type of one, which comes after it, so the checker checks one first; step 2
        // then keeps that definition
        final IProgramFragment program = parseProgram("""
                module m {
                    func two() { return one() }
                    func one() { return 1 }
                }
                let x = m.two()""");
        assertThat(member(program, 0, 0).resultType()).isEqualTo(INT);
        assertThat(member(program, 0, 1).resultType()).isEqualTo(INT);
        assertThat(valueOf(program, "x").type()).isEqualTo(INT);
    }

    @Test
    void parseProgramStatedResultTypeBreaksCycle() {
        // isEven states its result type, so the result type of isOdd follows from it
        final IProgramFragment program = parseProgram("""
                module m {
                    func isEven(_ n: int) -> boolean { return isOdd(n) }
                    func isOdd(_ n: int) { return isEven(n) }
                }
                let b = m.isOdd(1)""");
        assertThat(valueOf(program, "b").type()).isEqualTo(BOOLEAN);
    }

    @Test
    void parseProgramGenericMemberThatIsNoTemplate() {
        // a generic member without a dependent call is checked once, with a result type over its type parameter
        final IProgramFragment program = parseProgram("module m {\n    func id<T>(_ x: T) { return x }\n}\n"
                + "let s = m.id(\"a\")");
        assertThat(member(program, 0, 0).resultType()).isEqualTo(parseType("T", ImmutableSet.of("T")));
        assertThat(valueOf(program, "s").type()).isEqualTo(STRING);
    }

    @Test
    void parseProgramTemplateMember() {
        // a template of a module infers the result type of each template instance, at a call by its qualified name
        final IProgramFragment program = parseProgram("""
                module m {
                    overloaded func equals<A, B>(_ a: A, _ b: B) {
                        extern variant <int, int> -> boolean
                    }
                    func same<T>(_ a: T, _ b: T) { return equals(a, b) }
                }
                let b = m.same(1, 2)""");
        assertThat(valueOf(program, "b").type()).isEqualTo(BOOLEAN);
    }

    @Test
    void parseProgramVariantsInferResultTypes() {
        // a concrete variant and a pattern variant that is not a template are checked once
        final IProgramFragment program = parseProgram("""
                overloaded func f<A>(_ x: A) {
                    variant <int> { return x }
                    variant <string> { return 1 }
                    variant<T> <[T]> { return x[0] }
                }
                let a = f(1)
                let b = f("x")
                let c = f([true])""");
        assertThat(valueOf(program, "a").type()).isEqualTo(INT);
        assertThat(valueOf(program, "b").type()).isEqualTo(INT);
        assertThat(valueOf(program, "c").type()).isEqualTo(BOOLEAN);
        assertThat(((IOverloadedFunctionBlockFragment)program.statements().get(0)).variants().get(2).resultType())
                .isEqualTo(parseType("T", ImmutableSet.of("T")));
    }

    @Test
    void parseProgramVariantGetsResultTypeOfLaterVariant() {
        // the variant for a string calls the one for an int, which comes after it; the variant for an int calls the
        // one for a boolean, so no variant needs its own result type
        final IProgramFragment program = parseProgram("""
                overloaded func f<A>(_ x: A) {
                    variant <string> { return f(1) }
                    variant <int> { return f(true) }
                    variant <boolean> { return 0 }
                }
                let y = f("a")""");
        assertThat(valueOf(program, "y").type()).isEqualTo(INT);
    }

    @Test
    void parseProgramFlattenWithVariantsWithoutResultTypes() {
        // the flatten of records to a stream, whose variants state no result type
        final IProgramFragment program = parseProgram("""
                overloaded func flatten<A>(_ x: A) {
                    variant <int> {
                        return stream {
                            yield x
                        }
                    }
                    variant<each F> <record<repeat each F>> {
                        return stream {
                            for field in repeat each x {
                                consume flatten(field) {
                                    case .value(leaf):
                                        yield leaf
                                    case .stopped(reason):
                                        yield break reason
                                }
                            }
                        }
                    }
                }
                let s = flatten((a: 1, b: (c: 2, d: 3)))""");
        assertThat(valueOf(program, "s").type()).isEqualTo(new IStreamType(INT));
    }

    @Test
    void parseProgramChoiceByKeyAlsoForVariantWithResultType() {
        // a call of an overloaded function with a variant that does not state its result type has no context, also
        // when the key chooses a variant that states its result type: the literal 1 is an int, and type arguments
        // choose the variant for a bigint
        final String g = """
                overloaded func g<A>(_ x: A) {
                    variant <int> { return 1 }
                    variant <bigint> -> bigint { return x }
                }
                """;
        assertThatThrownBy(() -> parseProgram(g + "let y: bigint = g(1)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the expression of a let must be of the type stated for the variable or of a subtype of it");
        assertThat(valueOf(parseProgram(g + "let y = g<bigint>(1)"), "y").type()).isEqualTo(BIGINT);
    }

    @Nonnull
    static Stream<Arguments> cycles() {
        return Stream.of(
                // two members that need each other's result types
                Arguments.of("module m {\n    func isEven(_ n: int) { return isOdd(n) }\n"
                        + "    func isOdd(_ n: int) { return isEven(n) }\n}", RECURSIVE + " (in the body of isOdd(_:))"),
                // a member that needs its own result type
                Arguments.of("module m {\n    func f(_ n: int) { return f(n) }\n}", RECURSIVE),
                // two variants that need each other's result types
                Arguments.of("overloaded func f<A>(_ x: A) {\n    variant <int> { return f(\"x\") }\n"
                        + "    variant <string> { return f(1) }\n}",
                        RECURSIVE + " (in the body of the variant of f(_:) for string)"),
                // a variant that needs its own result type
                Arguments.of("overloaded func f<A>(_ x: A) {\n    variant <int> { return f(x) }\n}", RECURSIVE));
    }

    @ParameterizedTest
    @MethodSource("cycles")
    void parseProgramCycleOfInferredResultTypesFails(@Nonnull final String text, @Nonnull final String message) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    /**
     * Returns a member of a module block of a checked program, which must be a function definition.
     *
     * @param block the position of the module block among the statements
     * @param position the position of the member in the block
     */
    @Nonnull
    private static IFunctionDefinitionFragment member(@Nonnull final IProgramFragment program, final int block,
                                                      final int position) {
        return (IFunctionDefinitionFragment)((IModuleBlockFragment)program.statements().get(block)).members()
                .get(position);
    }

    /**
     * Returns the expression of the let of a name at the top level of a checked program.
     */
    @Nonnull
    private static IExpressionFragment valueOf(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        return program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(let -> let.name().equals(name))
                .findFirst()
                .orElseThrow()
                .expression();
    }
}
