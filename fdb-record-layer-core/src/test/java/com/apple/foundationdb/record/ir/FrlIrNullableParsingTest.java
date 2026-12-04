/*
 * FrlIrNullableParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IAnnotationFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for parsing FRL-IR nullable conversions: {@code #nullable(x)}, which makes a value of a type that is not
 * nullable a value of the nullable version of the type, and the substitution at a call that writes its type
 * arguments, where an argument of a type that is not nullable stands for a parameter of the nullable version of the
 * type. Both give an {@link INullableFragment}.
 */
class FrlIrNullableParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    private static final IType NULLABLE_INT = INT.withNullability(true);
    private static final IType NULLABLE_BOOLEAN = BOOLEAN.withNullability(true);
    private static final IType RECORD_OF_A = new IRecordType(false, ImmutableList.of(IRecordType.Field.of(INT, "a")));
    private static final IGenericType A = new IGenericType("A", false);
    private static final IGenericType B = new IGenericType("B", false);
    private static final IGenericType T = new IGenericType("T", false);

    /**
     * Two overloaded functions of operators, each with a variant for operands that are not nullable and one for
     * nullable operands, as the module Logic of the sketch has them, a generic function with a nullable parameter,
     * and a function without type parameters with a nullable parameter.
     */
    private static final String DECLARATIONS = """
            @infix("<") overloaded func lt<A, B>(_ a: A, _ b: B)
            extern variant func lt<int, int>(_ a: int, _ b: int) -> boolean
            extern variant func lt<int?, int?>(_ a: int?, _ b: int?) -> boolean?
            @infix("+") overloaded func add<A, B>(_ a: A, _ b: B)
            extern variant func add<int, int>(_ a: int, _ b: int) -> int
            extern variant func add<int?, int?>(_ a: int?, _ b: int?) -> int?
            extern func orElse<T>(_ x: T?, _ d: T) -> T
            extern func h(_ a: int?) -> boolean
            let x: int = 5
            let y: int? = null
            let r: record<a: int> = (a: 1)
            """;
    private static final IOverloadedFunctionFragment LT = binaryOperator("lt", "<");
    private static final IOverloadedFunctionFragment ADD = binaryOperator("add", "+");
    private static final IFunctionDeclarationFragment LT_OF_NULLABLE_INTS =
            variant(LT, NULLABLE_INT, NULLABLE_BOOLEAN);
    private static final IFunctionDeclarationFragment ADD_OF_INTS = variant(ADD, INT, INT);
    private static final IFunctionDeclarationFragment OR_ELSE = new IFunctionDeclarationFragment("orElse",
            ImmutableList.of(T), ImmutableList.of(unlabeled("x", T.withNullability(true)), unlabeled("d", T)), T);
    private static final IFunctionDeclarationFragment H = new IFunctionDeclarationFragment("h", ImmutableList.of(),
            ImmutableList.of(unlabeled("a", NULLABLE_INT)), BOOLEAN);
    private static final IVariableReferenceFragment X = new IVariableReferenceFragment("x", INT);
    private static final IVariableReferenceFragment Y = new IVariableReferenceFragment("y", NULLABLE_INT);
    private static final IFieldAccessFragment R_A = new IFieldAccessFragment(new IVariableReferenceFragment("r",
            RECORD_OF_A), 0);

    @Nonnull
    static Stream<Arguments> nullableConversions() {
        return Stream.of(
                Arguments.of("let e = #nullable(x)", new INullableFragment(X)),
                // the context gives the value its type without the nullability
                Arguments.of("let e: int? = #nullable(5)", new INullableFragment(new ILiteralFragment(5, INT))),
                Arguments.of("let e: bigint? = #nullable(5)",
                        new INullableFragment(new ILiteralFragment(5L, BIGINT))),
                // without a context, the literal has its default type
                Arguments.of("let e = #nullable(5)", new INullableFragment(new ILiteralFragment(5, INT))),
                Arguments.of("let e = #nullable(r.a)", new INullableFragment(R_A)),
                // a line break may follow the ( and precede the )
                Arguments.of("let e = #nullable(\n    x\n)", new INullableFragment(X)),
                // a function without type parameters takes a value of a nullable type only by a conversion
                Arguments.of("let e = h(#nullable(x))", call(H, ImmutableList.of(new INullableFragment(X)))));
    }

    @ParameterizedTest
    @MethodSource("nullableConversions")
    void parseProgramNullableConversionMakesValueNullable(@Nonnull final String text,
                                                          @Nonnull final IExpressionFragment expected) {
        assertThat(lastExpression(DECLARATIONS + text)).isEqualTo(expected);
    }

    @Test
    void parseProgramNullableConversionOfTypeParameterIsNullableTypeParameter() {
        final List<IStatementFragment> statements =
                parseProgram("func f<T>(_ v: T) -> T? { #nullable(v) }").statements();
        final IFunctionDefinitionFragment f = (IFunctionDefinitionFragment)statements.get(0);
        assertThat(f.body().statements()).containsExactly(
                new INullableFragment(new IVariableReferenceFragment("v", T)));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the context is not nullable, or it is of another type
            "let e: int = #nullable(x)",
            "let e: bigint? = #nullable(x)",
            // the value cannot be nullable
            "extern func g()\nlet e = #nullable(g())",
            "let e = #nullable(stream { yield 1 })",
            "let e = #nullable(#meta<int>())",
            // null is nullable already
            "let e: int? = #nullable(null)",
            // the syntax: one value between parentheses, no type arguments, one token, no line break before the (
            "let e = #nullable x",
            "let e = #nullable()",
            "let e = #nullable(x, x)",
            "let e = #nullable<int>(x)",
            "let e = # nullable(x)",
            "let e = #nullable\n(x)",
    })
    void parseProgramIllFormedNullableConversionFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(DECLARATIONS + text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramNullableConversionOfNullableValueFails() {
        assertThatThrownBy(() -> parseProgram(DECLARATIONS + "let e = #nullable(y)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a nullable conversion needs a value whose type is not nullable");
        assertThatThrownBy(() -> parseProgram(DECLARATIONS + "let e: int? = #nullable(y)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the value of #nullable must have the type that its context requires, without the "
                        + "nullability");
    }

    @Nonnull
    static Stream<Arguments> substitutedArguments() {
        return Stream.of(
                // the type arguments fix the parameters as int?, so the int x stands for an int? parameter
                Arguments.of("let e = x <<int?, int?> y",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(new INullableFragment(X), Y))),
                Arguments.of("let e = y <<int?, int?> x",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(Y, new INullableFragment(X)))),
                Arguments.of("let e = x <<int?, int?> x", call(LT_OF_NULLABLE_INTS,
                        ImmutableList.of(new INullableFragment(X), new INullableFragment(X)))),
                // the call form and the dot call substitute in the same way, the operand of the dot call included
                Arguments.of("let e = lt<int?, int?>(x, y)",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(new INullableFragment(X), Y))),
                Arguments.of("let e = x.lt<int?, int?>(y)",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(new INullableFragment(X), Y))),
                // an argument of the parameter type needs no substitution
                Arguments.of("let e = y <<int?, int?> y", call(LT_OF_NULLABLE_INTS, ImmutableList.of(Y, Y))),
                // a literal becomes nullable itself
                Arguments.of("let e = 3 <<int?, int?> y", call(LT_OF_NULLABLE_INTS,
                        ImmutableList.of(new ILiteralFragment(3, NULLABLE_INT), Y))),
                // parentheses, a field access, and a conversion of its own are arguments with a type of their own
                Arguments.of("let e = (x) <<int?, int?> y",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(new INullableFragment(X), Y))),
                Arguments.of("let e = r.a <<int?, int?> y",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(new INullableFragment(R_A), Y))),
                Arguments.of("let e = #nullable(x) <<int?, int?> y",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(new INullableFragment(X), Y))),
                // the sum takes its variant from its own operands, and the conversion makes the sum an int?
                Arguments.of("let e = x + x <<int?, int?> y", call(LT_OF_NULLABLE_INTS,
                        ImmutableList.of(new INullableFragment(call(ADD_OF_INTS, ImmutableList.of(X, X))), Y))),
                // a generic function with its type arguments
                Arguments.of("let e = orElse<int>(x, 0)", new IFunctionCallFragment(
                        new IFunctionReferenceFragment(OR_ELSE, ImmutableList.of(INT),
                                new IFunctionType(false, ImmutableList.of(NULLABLE_INT, INT), INT)),
                        ImmutableList.of(new INullableFragment(X), new ILiteralFragment(0, INT)))));
    }

    @ParameterizedTest
    @MethodSource("substitutedArguments")
    void parseProgramCallWithTypeArgumentsSubstitutesArgument(@Nonnull final String text,
                                                             @Nonnull final IExpressionFragment expected) {
        assertThat(lastExpression(DECLARATIONS + text)).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // without type arguments, there is no substitution, and no variant takes an int and an int?
            "let e = x < y",
            "let e = lt(x, y)",
            "let e = x.lt(y)",
            "let e = orElse(x, 0)",
            // a function without type parameters, an assignment, and a return do not substitute
            "let e = h(x)",
            "let e: int? = x",
            "func f() -> int? { x }",
            // a nullable value does not stand for a parameter that is not nullable
            "let e = y <<int, int> x",
            // the substitution applies only to the nullability of the type itself
            "extern func all<T>(_ xs: [T?]) -> boolean\nlet xs: [int] = [1]\nlet e = all<int>(xs)",
            // a closure is never nullable, so a nullable parameter of a function type needs a conversion
            "extern func call<T>(_ f: ((T) -> T)?, _ v: T) -> T?\nlet e = call<int>({ v in v }, 1)",
    })
    void parseProgramArgumentWithoutSubstitutionFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(DECLARATIONS + text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramClosureForNullableParameterTakesConversion() {
        final IFunctionCallFragment call = (IFunctionCallFragment)lastExpression(DECLARATIONS
                + "extern func call<T>(_ f: ((T) -> T)?, _ v: T) -> T?\nlet e = call<int>(#nullable({ v in v }), 1)");
        // the conversion gives the closure its type without the nullability, so the closure gets its context
        final IExpressionFragment closure = call.arguments().get(0);
        assertThat(closure).isInstanceOf(INullableFragment.class);
        assertThat(((INullableFragment)closure).expression()).isInstanceOf(IClosureFragment.class);
        assertThat(closure.type()).isEqualTo(new IFunctionType(true, ImmutableList.of(INT), INT));
    }

    @Test
    void parseProgramTypeArgumentOfParameterWithNullableTypeParameterSubstitutes() {
        // with T = int, the parameter T? is an int?, so the int x stands for it, and the parameter T is an int
        final String foo = DECLARATIONS + "extern func foo<T>(_ x: T?, _ y: T) -> boolean\n";
        final IFunctionDeclarationFragment fooDeclaration = new IFunctionDeclarationFragment("foo",
                ImmutableList.of(T), ImmutableList.of(unlabeled("x", T.withNullability(true)), unlabeled("y", T)),
                BOOLEAN);
        assertThat(lastExpression(foo + "let e = foo<int>(x, x)")).isEqualTo(new IFunctionCallFragment(
                new IFunctionReferenceFragment(fooDeclaration, ImmutableList.of(INT),
                        new IFunctionType(false, ImmutableList.of(NULLABLE_INT, INT), BOOLEAN)),
                ImmutableList.of(new INullableFragment(X), X)));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the type parameter occurs as T?, which a nullable type argument would make nullable twice: in a call,
            // in a reference without a call, in the result type, within an array type, within a function type, and
            // in a parameter of an overloaded function
            "extern func foo<T>(_ x: T?, _ y: T) -> boolean\nlet e = foo<int?>(x, x)",
            "extern func foo<T>(_ x: T?, _ y: T) -> boolean\nlet e = foo<int?>",
            "extern func some<T>(_ v: T) -> T?\nlet e = some<int?>(y)",
            "extern func all<T>(_ xs: [T?]) -> boolean\nlet e = all<int?>([])",
            "extern func apply<T>(_ f: (T?) -> int, _ v: T) -> int\nlet e = apply<int?>",
            "overloaded func pick<A>(_ v: A?)\nextern variant func pick<int>(_ v: int?) -> int\nlet e = pick<int?>(y)",
            // the inference finds the nullable type argument: null leaves T open, and y makes it an int?
            "extern func foo<T>(_ x: T?, _ y: T) -> boolean\nlet e = foo(null, y)",
            "extern func bar<T>(_ y: T, _ x: T?) -> boolean\nlet e = bar(y, null)",
            "extern func bar<T>(_ y: T, _ x: T?) -> boolean\nlet e: (int?, int?) -> boolean = bar",
            // the key of a variant
            "overloaded func pick<A>(_ v: A?)\nextern variant func pick<int?>(_ v: int?) -> int",
            "overloaded func pick<A>(_ v: A?)\nvariant func pick<int?>(_ v: int?) -> int { 1 }",
    })
    void parseProgramNullableTypeArgumentForTypeParameterAsNullableFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(DECLARATIONS + text)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a type argument cannot be nullable where its type parameter occurs as T? in the types of "
                        + "the function, since that type would be nullable twice");
    }

    @Test
    void parseProgramNullableTypeArgumentForTypeParameterWithoutQuestionMarkIsNullable() {
        // a type parameter that occurs without the ? takes a nullable type argument, also within a nullable array
        final IExpressionFragment id =
                lastExpression(DECLARATIONS + "extern func id<T>(_ v: T) -> T\nlet e = id<int?>(y)");
        assertThat(id.type()).isEqualTo(NULLABLE_INT);
        assertThat(((IFunctionCallFragment)id).arguments()).containsExactly(Y);
        final IExpressionFragment first = lastExpression(DECLARATIONS
                + "extern func first<T>(_ xs: [T]?) -> T\nlet e = first<int?>(null)");
        assertThat(first.type()).isEqualTo(NULLABLE_INT);
        // the inference makes T an int where it occurs as T? with an int?, so the call needs no nullable T
        final IExpressionFragment foo =
                lastExpression(DECLARATIONS + "extern func foo<T>(_ x: T?, _ y: T) -> boolean\nlet e = foo(y, x)");
        assertThat(((IFunctionCallFragment)foo).arguments()).containsExactly(Y, X);
    }

    /**
     * Returns the expression of the last statement of a program, which is an assignment or an expression.
     */
    @Nonnull
    private static IExpressionFragment lastExpression(@Nonnull final String text) {
        final List<IStatementFragment> statements = parseProgram(text).statements();
        final IStatementFragment last = statements.get(statements.size() - 1);
        return last instanceof IAssignmentFragment assignment ? assignment.expression() : (IExpressionFragment)last;
    }

    /**
     * Returns a call of a function that has no type parameters, such as a variant.
     */
    @Nonnull
    private static IFunctionCallFragment call(@Nonnull final IFunctionFragment function,
                                              @Nonnull final List<IExpressionFragment> arguments) {
        return new IFunctionCallFragment(new IFunctionReferenceFragment(function, ImmutableList.of(), function.type()),
                arguments);
    }

    /**
     * Returns the overloaded function of a binary operator, {@code @infix(symbol) overloaded func name<A, B>(_ a: A,
     * _ b: B)}.
     */
    @Nonnull
    private static IOverloadedFunctionFragment binaryOperator(@Nonnull final String name,
                                                              @Nonnull final String symbol) {
        return new IOverloadedFunctionFragment(name, ImmutableList.of(A, B),
                ImmutableList.of(unlabeled("a", A), unlabeled("b", B)), ImmutableList.of(new IAnnotationFragment(
                        "infix", ImmutableList.of(new IAnnotationFragment.Argument(null, symbol)))));
    }

    /**
     * Returns the variant of a binary operator whose two operands have the given type.
     */
    @Nonnull
    private static IFunctionDeclarationFragment variant(@Nonnull final IOverloadedFunctionFragment function,
                                                        @Nonnull final IType operandType,
                                                        @Nonnull final IType resultType) {
        return new IFunctionDeclarationFragment(function.name(), ImmutableList.of(),
                ImmutableList.of(unlabeled("a", operandType), unlabeled("b", operandType)), resultType,
                ImmutableList.of(), null, new IOverloadedFunctionFragment.Variant(function,
                        ImmutableList.of(operandType, operandType)));
    }

    @Nonnull
    private static IFunctionDefinitionFragment.Parameter unlabeled(@Nonnull final String name,
                                                                   @Nonnull final IType type) {
        return new IFunctionDefinitionFragment.Parameter(null, name, type);
    }
}
