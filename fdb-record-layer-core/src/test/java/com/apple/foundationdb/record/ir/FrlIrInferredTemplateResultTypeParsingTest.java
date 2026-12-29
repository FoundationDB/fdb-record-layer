/*
 * FrlIrInferredTemplateResultTypeParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.referencedFunction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for templates and pattern variants that do not state their result type. The checker infers the result type
 * of each template instance from its body, at the call that needs the template instance. The call has an inference of
 * its own: its arguments alone give the type arguments, and the context of the call cannot change them.
 */
class FrlIrInferredTemplateResultTypeParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    /**
     * A template that does not state its result type: its call of {@code equals} depends on {@code T}.
     */
    private static final String SAME = """
            overloaded func equals<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> boolean
                extern variant <string, string> -> boolean
            }
            func same<T>(_ a: T, _ b: T) { return equals(a, b) }
            """;
    /**
     * A template whose template instances have different result types: the variant of {@code describe} decides.
     */
    private static final String TWICE = """
            overloaded func describe<A>(_ a: A) {
                extern variant <int> -> string
                extern variant <string> -> int
            }
            func twice<T>(_ x: T) { return describe(x) }
            """;
    /**
     * A template whose type argument comes from its argument: the variant of {@code pick} has the type of it.
     */
    private static final String FIRST = """
            overloaded func pick<A>(_ a: A) {
                extern variant <int> -> int
                extern variant <bigint> -> bigint
            }
            func first<T>(_ x: T) { return pick(x) }
            """;
    /**
     * The flatten of records nested to any depth to a stream, whose variant for a record does not state its result
     * type: each template instance gives a stream of ints.
     */
    private static final String FLATTEN = """
            overloaded func flatten<A>(_ x: A) {
                variant <int> -> stream<int> {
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
            """;
    private static final String LET_MISMATCH = "the expression of a let must be of the type stated for the variable or of "
            + "a subtype of it";
    private static final String REFERENCE = "a template that does not state its result type, or an overloaded function "
            + "with such a variant, can only be called, because the checker infers the result type of a template "
            + "instance at its call";
    private static final String RECURSIVE = "the result type of a template instance that the checker infers cannot "
            + "depend on that template instance itself: one of the functions must state its result type";
    private static final String SEPARATE_CALL_VALUE = "a call of a template that does not state its result type can "
            + "use a value of the statement around the call only once its type is known";
    private static final String VARIANT = "a variant that is not a template states its result type, and -> void if it "
            + "gives no value: the checker does not infer the result type of such a variant yet";

    @Test
    void parseProgramTemplateInfersResultTypeOfEachInstance() {
        // the template instance for int calls describe<int>, a string, and the one for string calls describe<string>
        final IProgramFragment program = parseProgram(TWICE + "let a = twice(1)\nlet b = twice(\"x\")");
        assertThat(program.statements().get(1)).isInstanceOfSatisfying(IFunctionTemplateFragment.class,
                template -> assertThat(template.infersResultType()).isTrue());
        assertThat(valueOf(program, "a").type()).isEqualTo(STRING);
        assertThat(valueOf(program, "b").type()).isEqualTo(INT);
        assertThat(calledBy(program, "a").resultType()).isEqualTo(STRING);
        assertThat(calledBy(program, "b").resultType()).isEqualTo(INT);
    }

    @Test
    void parseProgramTemplateCallTakesTypeArgumentsFromArguments() {
        // the arguments alone give the type arguments: the literal 1 is an int, and the context of the call does not
        // make it a bigint, but type arguments and an argument of another type do
        assertThatThrownBy(() -> parseProgram(FIRST + "let y: bigint = first(1)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(LET_MISMATCH);
        assertThat(valueOf(parseProgram(FIRST + "let z: bigint = first<bigint>(1)"), "z").type()).isEqualTo(BIGINT);
        assertThat(valueOf(parseProgram(FIRST + "let b: bigint = 1\nlet w = first(b)"), "w").type()).isEqualTo(BIGINT);
    }

    @Test
    void parseProgramTemplateWithPackInfersResultType() {
        // a function with a parameter pack is a template, and each template instance has the fields of its pack
        final IProgramFragment program = parseProgram("func whole<each F>(_ r: record<repeat each F>) { return r }\n"
                + "let x = whole((a: 1, b: \"x\"))");
        assertThat(valueOf(program, "x").type()).isEqualTo(FrlIrParsing.parseType("record<a: int, b: string>"));
    }

    @Test
    void parseProgramTemplateCallsTemplate() {
        // the template instance of sameTwice for int needs the template instance of same for int, at its call
        final IProgramFragment program = parseProgram(SAME + "func sameTwice<U>(_ a: U) { return same(a, a) }\n"
                + "let x = sameTwice(7)");
        assertThat(valueOf(program, "x").type()).isEqualTo(BOOLEAN);
        final IFunctionDefinitionFragment instance = (IFunctionDefinitionFragment)calledBy(program, "x");
        final IFunctionCallFragment inner = (IFunctionCallFragment)FrlIrParsing.returnedValue(instance);
        assertThat(referencedFunction(program, (IFunctionReferenceFragment)inner.callee()).resultType())
                .isEqualTo(BOOLEAN);
    }

    @Test
    void parseProgramTemplateWithResultTypeCallsTemplateWithoutOne() {
        // a template that states its result type is checked after the statement, and its body can call one that does
        // not state it
        final IProgramFragment program = parseProgram(SAME + "func check<U>(_ a: U) -> boolean { return same(a, a) }\n"
                + "let x = check(7)");
        assertThat(valueOf(program, "x").type()).isEqualTo(BOOLEAN);
    }

    @Test
    void parseProgramDotCallAndOperatorOfTemplate() {
        // a dot call and an operator are calls too, and the receiver gives the call a copy of its type
        assertThat(valueOf(parseProgram(SAME + "let x = 1\nlet b = x.same(2)"), "b").type()).isEqualTo(BOOLEAN);
        assertThat(valueOf(parseProgram("""
                overloaded func concat<A, B>(_ a: A, _ b: B) {
                    extern variant <string, string> -> string
                }
                @infix("+") func plus<T>(_ a: T, _ b: T) { return concat(a, b) }
                let s = "a" + "b\""""), "s").type()).isEqualTo(STRING);
    }

    @Test
    void parseProgramPatternVariantInfersResultTypeOfEachInstance() {
        // the variant for a record states no result type, and each of its template instances gives a stream of ints
        final IProgramFragment program = parseProgram(FLATTEN + "let s = flatten((a: 1, b: (c: 2, d: 3)))");
        assertThat(valueOf(program, "s").type()).isEqualTo(new IStreamType(INT));
        assertThat(calledBy(program, "s").resultType()).isEqualTo(new IStreamType(INT));
    }

    @Test
    void parseProgramChoiceOfVariantByKeyAlone() {
        // a call of an overloaded function with a variant that does not state its result type has no context, so the
        // result type cannot choose between two variants that the key does not tell apart; type arguments can
        final String convert = """
                overloaded func size<A>(_ x: A) {
                    extern variant <[int]> -> int
                }
                overloaded func convert<A, R>(_ x: A) {
                    extern variant <int, double> -> double
                    extern variant <int, float> -> float
                    variant<T> <[T], int> { return size(x) }
                }
                """;
        assertThatThrownBy(() -> parseProgram(convert + "let d: double = convert(1)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("more than one variant of the overloaded function fits");
        assertThat(valueOf(parseProgram(convert + "let d = convert<int, double>(1)"), "d").type())
                .isEqualTo(new IPrimitiveType(IPrimitiveType.Kind.DOUBLE, false));
    }

    @Test
    void printerShowsTemplateWithoutResultType() {
        assertThat(FrlIrPrinter.print(parseProgram(SAME)))
                .contains("func same<T>(_ a: T, _ b: T)\n")
                .doesNotContain("the result type of each template instance");
    }

    @Nonnull
    static Stream<Arguments> invalidTemplates() {
        return Stream.of(
                // a template that does not state its result type can only be called
                Arguments.of(SAME + "let f = same", REFERENCE),
                Arguments.of(FLATTEN + "let f = flatten", REFERENCE),
                // an error in a template instance names the template instance
                Arguments.of(SAME + "let z = same(1.5, 2.5)", "no variant of the overloaded function fits the types of "
                        + "the call or the reference (in the template instance of same(_:_:) for double)"),
                // the call has an inference of its own, so a variable of the statement around it needs a known type
                Arguments.of(SAME + "let f = { x in same(x, 1) }", SEPARATE_CALL_VALUE),
                // a template instance cannot need its own result type
                Arguments.of("overloaded func f<A>(_ x: A) {\n    variant<T> <[T]> { return f(x) }\n}\nlet y = f([1])",
                        RECURSIVE + " (in the template instance of f(_:) for int)"),
                // a pattern variant that is not a template states its result type
                Arguments.of("overloaded func g<A>(_ a: A) {\n    variant<T> <[T]> { return a }\n}", VARIANT));
    }

    @ParameterizedTest
    @MethodSource("invalidTemplates")
    void parseProgramInvalidTemplateFails(@Nonnull final String text, @Nonnull final String message) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    @Test
    void parseProgramNestingOfTemplateInstancesHasLimit() {
        // the template instance for T needs the one for [T], which needs the one for [[T]], and so on, inside each other
        assertThatThrownBy(() -> parseProgram("overloaded func grow<A>(_ x: A) {\n"
                + "    variant<T> <[T]> { return grow([x]) }\n}\nlet y = grow([1])"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("the template instances are nested more than 64 levels deep, and the check of "
                        + "each one needs the next one: grow(_:) for int; grow(_:) for [int]");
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

    /**
     * Returns the function that the call of the let of a name calls: for a template, its template instance.
     */
    @Nonnull
    private static IFunctionFragment calledBy(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        final IFunctionCallFragment call = (IFunctionCallFragment)valueOf(program, name);
        return referencedFunction(program, (IFunctionReferenceFragment)call.callee());
    }
}
