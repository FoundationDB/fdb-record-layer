/*
 * FrlIrInferredResultTypeParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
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
import static com.apple.foundationdb.record.ir.FrlIrParsing.returnedValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for functions that do not state their result type. A function at the top level of a program can leave out
 * {@code -> type}, and the checker infers the result type from the values of its returns: the values with a type of
 * their own give the common type, a {@code null} makes it nullable, and the other values take the result type as
 * their context. Without a value with a type of its own, the types of the other values without a context give it.
 */
class FrlIrInferredResultTypeParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    /**
     * The type parameters that the expected types of the generic functions name.
     */
    private static final ImmutableSet<String> TYPE_PARAMETERS = ImmutableSet.of("T");
    private static final String LESS = "@infix(\"<\") extern func lt(_ a: int, _ b: int) -> boolean\n";
    private static final String EQUALS = """
            overloaded func equals<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> boolean
                extern variant <string, string> -> boolean
            }
            """;
    private static final String NEEDS_VALUE = "a function that does not state its result type gives a value with "
            + "return, and a function that gives no value states -> void";
    private static final String VALUE_NEEDS_RETURN = "a function gives its value with return, also if its body is a "
            + "single expression";
    private static final String BODY_NEEDS_VALUE = "the body of a function must give a value of its result type with "
            + "return on every path unless that is void, and it must not yield or consume";
    private static final String NO_COMMON_TYPE = "the values of the returns of a function that does not state its "
            + "result type must have a common type";
    private static final String RETURN_MISMATCH = "the value of a return must be of the result type of its function "
            + "or closure, or of a subtype of that type";
    private static final String RETURN_NEEDS_VALUE = "a return needs a value unless the result type of its function or "
            + "closure is void";
    private static final String NOT_INFERRED = "the checker infers the result type of a function from the values of "
            + "its returns, and no value of a return has a type without a context: the function must state its result "
            + "type";
    private static final String NESTED = "a function in a block states its result type, and -> void if it gives no "
            + "value";
    private static final String TEMPLATE = "a template states its result type: the checker does not infer the result "
            + "type of a template yet";
    private static final String MEMBER = "a member of a module states its result type, and -> void if it gives no "
            + "value: the checker does not infer the result type of a member of a module yet";
    private static final String VARIANT = "a variant states its result type, and -> void if it gives no value: the "
            + "checker does not infer the result type of a variant yet";
    private static final String EXTERN = "an extern function and an extern variant state their result type, and "
            + "-> void if they give no value";

    @Nonnull
    static Stream<Arguments> inferredResultTypes() {
        return Stream.of(
                // a value with a type of its own gives the result type: a name, a field access, a call, a subscript,
                // an operation, and a nullable conversion
                Arguments.of("func f(x: int) { return x }", "int"),
                Arguments.of("func f(r: record<name: string?>) { return r.name }", "string?"),
                Arguments.of("extern func g() -> bigint\nfunc f() { return g() }", "bigint"),
                Arguments.of("func f(xs: [int]) { return xs[0] }", "int"),
                Arguments.of(LESS + "func f(x: int, y: int) { return x < y }", "boolean"),
                Arguments.of("func f(x: int) { return #nullable(x) }", "int?"),
                // the common type of the values with a type of their own is nullable where one of them is nullable
                Arguments.of("func f(c: boolean, x: int, y: int?) {\n    if c {\n        return x\n    }\n    return y\n}",
                        "int?"),
                Arguments.of("func f(c: boolean, a: record<n: int>, b: record<n: int?>) {\n    if c {\n        return a\n"
                        + "    }\n    return b\n}", "record<n: int?>"),
                // a null makes the result type nullable
                Arguments.of("func f(c: boolean, x: int) {\n    if c {\n        return null\n    }\n    return x\n}",
                        "int?"),
                // the other values take the result type as their context: a literal, an enum value, a constructor
                Arguments.of("func f(c: boolean, x: bigint) {\n    if c {\n        return x\n    }\n    return 0\n}",
                        "bigint"),
                Arguments.of("typealias color = enum<RED = 0, GREEN = 1>\nfunc f(c: boolean, x: color) {\n    if c {\n"
                        + "        return .RED\n    }\n    return x\n}", "enum<RED = 0, GREEN = 1>"),
                Arguments.of("func f(c: boolean, r: record<n: bigint?>) {\n    if c {\n        return (n: 1)\n    }\n"
                        + "    return r\n}", "record<n: bigint?>"),
                // without a value with a type of its own, the types of the other values without a context give it
                Arguments.of("func f() { return 1 }", "int"),
                Arguments.of("func f(c: boolean) {\n    if c {\n        return 1\n    }\n    return 2\n}", "int"),
                Arguments.of("func f(c: boolean) {\n    if c {\n        return null\n    }\n    return 1\n}", "int?"),
                Arguments.of("func f() { return (a: 1, b: \"x\") }", "record<a: int, b: string>"),
                Arguments.of("func f() { return stream { yield 1 } }", "stream<int>"),
                Arguments.of("func f() { return { (x: int) -> int in x } }", "(int) -> int"),
                // a generic function that is not a template has one result type, over its type parameters
                Arguments.of("func f<T>(x: T) { return x }", "T"),
                Arguments.of("func f<T>(c: boolean, xs: [T], y: T?) {\n    if c {\n        return xs[0]\n    }\n"
                        + "    return y\n}", "T?"));
    }

    @ParameterizedTest
    @MethodSource("inferredResultTypes")
    void parseProgramInfersResultTypeFromReturns(@Nonnull final String text, @Nonnull final String expected) {
        assertThat(resultTypeOf(parseProgram(text), "f")).isEqualTo(parseType(expected, TYPE_PARAMETERS));
    }

    @Test
    void parseProgramChecksBodyWithInferredResultType() {
        // the value of the variable decides the result type, and the literal of the second return takes it as its
        // context, as for a result type that the function states
        final IFunctionDefinitionFragment f = (IFunctionDefinitionFragment)parseProgram("""
                func f(c: boolean, x: bigint) {
                    if c {
                        return x
                    }
                    return 0
                }""").statements().get(0);
        assertThat(f.resultType()).isEqualTo(BIGINT);
        assertThat(returnedValue(f)).isEqualTo(new ILiteralFragment(0L, BIGINT));
    }

    @Test
    void parseProgramCallHasInferredResultType() {
        // the definition fixes the result type, so a later call has it, and the context of the call does not change it
        final IProgramFragment program = parseProgram("func one() { return 1 }\nlet x = one()");
        assertThat(((ILetFragment)program.statements().get(1)).expression().type()).isEqualTo(INT);
        assertThatThrownBy(() -> parseProgram("func one() { return 1 }\nlet x: bigint = one()"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the expression of a let must be of the type stated for the variable or of a subtype of it");
    }

    @Test
    void parseProgramCallOfGenericFunctionWithInferredResultType() {
        // the result type is a type over the type parameter, and a call has it with the type argument in place
        final IProgramFragment program = parseProgram("func id<T>(x: T) { return x }\nlet s = id(x: \"a\")");
        assertThat(resultTypeOf(program, "id")).isEqualTo(parseType("T", TYPE_PARAMETERS));
        assertThat(((ILetFragment)program.statements().get(1)).expression().type()).isEqualTo(STRING);
    }

    @Test
    void printerShowsInferredResultType() {
        assertThat(FrlIrPrinter.print(parseProgram("func one() { return 1 }"))).contains("func one() -> int");
    }

    @Nonnull
    static Stream<Arguments> invalidInferredResultTypes() {
        return Stream.of(
                // a function that does not state its result type gives a value with return
                Arguments.of("func f() { }", NEEDS_VALUE),
                Arguments.of("func f() { return }", NEEDS_VALUE),
                Arguments.of("func f() { 1 }", VALUE_NEEDS_RETURN),
                Arguments.of("func f(c: boolean) {\n    if c {\n        return 1\n    }\n}", BODY_NEEDS_VALUE),
                // the values of the returns have a common type, and the body checks with it
                Arguments.of("func f(c: boolean, x: int, y: bigint) {\n    if c {\n        return x\n    }\n"
                        + "    return y\n}", NO_COMMON_TYPE),
                Arguments.of("func f(c: boolean) {\n    if c {\n        return 1\n    }\n    return 2.5\n}",
                        NO_COMMON_TYPE),
                Arguments.of("func f(c: boolean, x: int) {\n    if c {\n        return x\n    }\n    return \"a\"\n}",
                        RETURN_MISMATCH),
                Arguments.of("func f(c: boolean, x: int) {\n    if c {\n        return x\n    }\n    return\n}",
                        RETURN_NEEDS_VALUE),
                // a value of a return has a type without a context, and a null makes the result type nullable
                Arguments.of("func f() { return null }", NOT_INFERRED),
                Arguments.of("func f(c: boolean) {\n    if c {\n        return null\n    }\n"
                        + "    return stream { yield 1 }\n}", "a stream type cannot be nullable"),
                // only a function at the top level of a program can leave out its result type
                Arguments.of("func f() -> void {\n    func g() { return 1 }\n}", NESTED),
                Arguments.of("let h = { () -> int in\n    func g() { return 1 }\n    return g()\n}", NESTED),
                Arguments.of("let c = true\nif c {\n    func g() { return 1 }\n}", NESTED),
                // a template, a member of a module, a variant, and an extern function state their result type
                Arguments.of(EQUALS + "func same<T>(_ a: T, _ b: T) { return equals(a, b) }", TEMPLATE),
                Arguments.of("func f<each F>(_ r: record<repeat each F>) { return r }", TEMPLATE),
                Arguments.of("module m {\n    func f() { return 1 }\n}", MEMBER),
                Arguments.of("overloaded func g<A>(_ a: A) {\n    variant <int> { return a }\n}", VARIANT),
                Arguments.of("extern func f()", EXTERN),
                Arguments.of("overloaded func g<A>(_ a: A) {\n    extern variant <int>\n}", EXTERN));
    }

    @ParameterizedTest
    @MethodSource("invalidInferredResultTypes")
    void parseProgramInvalidInferredResultTypeFails(@Nonnull final String text, @Nonnull final String message) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    /**
     * Returns the result type of the function of a name at the top level of a checked program.
     */
    @Nonnull
    private static IType resultTypeOf(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        return program.statements()
                .stream()
                .filter(IFunctionDefinitionFragment.class::isInstance)
                .map(IFunctionDefinitionFragment.class::cast)
                .filter(function -> function.name().equals(name))
                .findFirst()
                .orElseThrow()
                .resultType();
    }
}
