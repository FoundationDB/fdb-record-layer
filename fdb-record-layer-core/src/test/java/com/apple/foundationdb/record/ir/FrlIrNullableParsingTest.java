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
import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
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
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.ISubscriptFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for parsing FRL-IR nullable conversions, {@code #nullable(x)}, which state the nullable version of the type of
 * a value and give an {@link INullableFragment}, and for the subtype rule: a value of a type that is not nullable is
 * also a value of the nullable version of the type, at every depth of a type, so the checker accepts it wherever a
 * program expects the nullable version. The tests also check the rule that decides the open nullabilities of a
 * statement, as Swift does: the fewest nullability differences, then the fewest nullable types.
 */
class FrlIrNullableParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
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
            @infix("<") overloaded func lt<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> boolean
                extern variant <int?, int?> -> boolean?
            }
            @infix("+") overloaded func add<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> int
                extern variant <int?, int?> -> int?
            }
            extern func orElse<T>(_ x: T?, _ d: T) -> T
            extern func h(_ a: int?) -> boolean
            let x: int = 5
            let y: int? = null
            let r: record<a: int> = (a: 1)
            """;

    /**
     * The declarations of the examples that the tests compare with Swift: generic functions that take one, two, and
     * three values of the type {@code T}, a function with a nullable parameter, a generic function that applies a
     * function, an int {@code k}, and an int? {@code j}. For each example, Swift 6.4 infers the type that the test
     * expects.
     */
    private static final String SWIFT_DECLARATIONS = DECLARATIONS + """
            extern func id<T>(_ v: T) -> T
            extern func pick<T>(_ a: T, _ b: T) -> T
            extern func pick3<T>(_ a: T, _ b: T, _ c: T) -> T
            extern func f(_ a: int?) -> string
            extern func apply<T, U>(_ fn: (T) -> U, _ v: T) -> U
            let k: int = 1
            let j: int? = null
            """;

    /**
     * The declarations of the examples for the choice of variants: the prefix operator {@code !} with the variants
     * of the module Logic, variant sets with one shape that equalities and fixed nullabilities can express ({@code n},
     * {@code p}, {@code q}, {@code outer}) or cannot express ({@code m}, {@code w}, {@code inner}), a variant set with
     * two shapes ({@code either}), and a boolean {@code c}.
     */
    private static final String VARIANT_DECLARATIONS = DECLARATIONS + """
            @prefix("!") overloaded func not<A>(_ x: A) {
                extern variant <boolean> -> boolean
                extern variant <boolean?> -> boolean?
            }
            overloaded func n<A, B>(_ a: A, _ b: B) {
                extern variant <int?, int?> -> int
                extern variant <int?, int> -> int
            }
            overloaded func m<A, B>(_ a: A, _ b: B) {
                extern variant <int?, int> -> int
                extern variant <int, int?> -> int
            }
            overloaded func p<A>(_ a: A) {
                extern variant <int> -> int
                extern variant <int?> -> int
            }
            overloaded func q<A, B>(_ a: A, _ b: B) {
                extern variant <int?, int> -> int
                extern variant <int?, int?> -> int
            }
            overloaded func w<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> int
                extern variant <int?, int> -> int
                extern variant <int?, int?> -> int
            }
            overloaded func inner<A>(_ a: A) {
                extern variant <int> -> int?
                extern variant <int?> -> int
            }
            overloaded func outer<A>(_ a: A) {
                extern variant <int> -> int
                extern variant <int?> -> int
            }
            overloaded func either<A>(_ a: A) {
                extern variant <int> -> int
                extern variant <bigint> -> int
            }
            let c: boolean = true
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
                // a nullable conversion is still allowed where the program accepts the value without one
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
                parseProgram("func f<T>(_ v: T) -> T? { return #nullable(v) }").statements();
        final IFunctionDefinitionFragment f = (IFunctionDefinitionFragment)statements.get(0);
        assertThat(f.body().statements()).containsExactly(
                new IReturnFragment(new INullableFragment(new IVariableReferenceFragment("v", T))));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the context is not nullable, or it is of another type
            "let e: int = #nullable(x)",
            "let e: bigint? = #nullable(x)",
            // the value cannot be nullable
            "extern func g() -> void\nlet e = #nullable(g())",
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
        // the context gives the value the shape int, y makes its nullability "nullable", and the fragment rejects a
        // nullable value
        assertThatThrownBy(() -> parseProgram(DECLARATIONS + "let e: int? = #nullable(y)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a nullable conversion needs a value whose type is not nullable");
    }

    @Nonnull
    static Stream<Arguments> argumentsOfSubtypes() {
        return Stream.of(
                // the type arguments fix the parameters as int?, and the int x is a valid argument for them as it is
                Arguments.of("let e = x <<int?, int?> y", call(LT_OF_NULLABLE_INTS, ImmutableList.of(X, Y))),
                Arguments.of("let e = y <<int?, int?> x", call(LT_OF_NULLABLE_INTS, ImmutableList.of(Y, X))),
                Arguments.of("let e = x <<int?, int?> x", call(LT_OF_NULLABLE_INTS, ImmutableList.of(X, X))),
                // the call form and the dot call pass the arguments in the same way, the operand of the dot call
                // included
                Arguments.of("let e = lt<int?, int?>(x, y)", call(LT_OF_NULLABLE_INTS, ImmutableList.of(X, Y))),
                Arguments.of("let e = x.lt<int?, int?>(y)", call(LT_OF_NULLABLE_INTS, ImmutableList.of(X, Y))),
                Arguments.of("let e = y <<int?, int?> y", call(LT_OF_NULLABLE_INTS, ImmutableList.of(Y, Y))),
                // a literal takes the type of its parameter, so it becomes nullable itself
                Arguments.of("let e = 3 <<int?, int?> y", call(LT_OF_NULLABLE_INTS,
                        ImmutableList.of(new ILiteralFragment(3, NULLABLE_INT), Y))),
                // parentheses and a field access are arguments with a type of their own; a nullable conversion in the
                // argument stays
                Arguments.of("let e = (x) <<int?, int?> y", call(LT_OF_NULLABLE_INTS, ImmutableList.of(X, Y))),
                Arguments.of("let e = r.a <<int?, int?> y", call(LT_OF_NULLABLE_INTS, ImmutableList.of(R_A, Y))),
                Arguments.of("let e = #nullable(x) <<int?, int?> y",
                        call(LT_OF_NULLABLE_INTS, ImmutableList.of(new INullableFragment(X), Y))),
                // the sum gets its variant from its own operands, and the int sum is a valid argument for the int?
                // parameter
                Arguments.of("let e = x + x <<int?, int?> y", call(LT_OF_NULLABLE_INTS,
                        ImmutableList.of(call(ADD_OF_INTS, ImmutableList.of(X, X)), Y))),
                // a generic function with its type arguments
                Arguments.of("let e = orElse<int>(x, 0)", new IFunctionCallFragment(
                        new IFunctionReferenceFragment(OR_ELSE, ImmutableList.of(INT),
                                new IFunctionType(false, ImmutableList.of(NULLABLE_INT, INT), INT)),
                        ImmutableList.of(X, new ILiteralFragment(0, INT)))));
    }

    @ParameterizedTest
    @MethodSource("argumentsOfSubtypes")
    void parseProgramCallWithTypeArgumentsPassesArgumentOfSubtype(@Nonnull final String text,
                                                                 @Nonnull final IExpressionFragment expected) {
        assertThat(lastExpression(DECLARATIONS + text)).isEqualTo(expected);
    }

    @Test
    void parseProgramValueOfTypeThatIsNotNullableIsAcceptedForNullableType() {
        // a function without type parameters, a generic function without type arguments, a let, and a return
        // accept the int x where they expect an int?
        assertThat(lastExpression(DECLARATIONS + "let e = h(x)")).isEqualTo(call(H, ImmutableList.of(X)));
        assertThat(lastExpression(DECLARATIONS + "let e = orElse(x, 0)")).isEqualTo(new IFunctionCallFragment(
                new IFunctionReferenceFragment(OR_ELSE, ImmutableList.of(INT),
                        new IFunctionType(false, ImmutableList.of(NULLABLE_INT, INT), INT)),
                ImmutableList.of(X, new ILiteralFragment(0, INT))));
        final List<IStatementFragment> lets = parseProgram(DECLARATIONS + "let e: int? = x").statements();
        assertThat(lets.get(lets.size() - 1)).isEqualTo(new ILetFragment("e", NULLABLE_INT, X));
        final List<IStatementFragment> function =
                parseProgram(DECLARATIONS + "func f() -> int? { return x }").statements();
        assertThat(((IFunctionDefinitionFragment)function.get(function.size() - 1)).body().statements())
                .containsExactly(new IReturnFragment(X));
        // the rule applies at every depth: an [int] is a valid argument for an [int?]
        final IFunctionCallFragment all = (IFunctionCallFragment)lastExpression(DECLARATIONS
                + "extern func all<T>(_ xs: [T?]) -> boolean\nlet xs: [int] = [1]\nlet e = all<int>(xs)");
        assertThat(all.arguments())
                .containsExactly(new IVariableReferenceFragment("xs", new IArrayType(false, INT)));
        // a closure, which is never null, is a valid argument for a nullable parameter of a function type
        final IFunctionCallFragment withClosure = (IFunctionCallFragment)lastExpression(DECLARATIONS
                + "extern func call<T>(_ f: ((T) -> T)?, _ v: T) -> T?\nlet e = call<int>({ v in v }, 1)");
        assertThat(withClosure.arguments().get(0)).isInstanceOf(IClosureFragment.class);
        assertThat(withClosure.arguments().get(0).type())
                .isEqualTo(new IFunctionType(false, ImmutableList.of(INT), INT));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a nullable value is not accepted where a program expects a type that is not nullable
            "let e = y <<int, int> x",
            "let e: int = y",
            "func f() -> int { return y }",
            // a meta type is a subtype of itself only, also for a token
            "let e: meta<int?> = #meta<int>()",
    })
    void parseProgramValueOfSupertypeFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(DECLARATIONS + text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Nonnull
    static Stream<Arguments> swiftExamples() {
        return Stream.of(
                // the type of k must be a subtype of T, and T = int gives no nullability difference
                Arguments.of("let e = id(k)", INT),
                // the types of the elements must be subtypes of the element type: an int element type gives no
                // nullability difference for two ints, and the int? j makes the element type an int?, which gives one
                // nullability difference, for k
                Arguments.of("let e = [k, k]", new IArrayType(false, INT)),
                Arguments.of("let e = [k, j]", new IArrayType(false, NULLABLE_INT)),
                Arguments.of("let e = pick(k, j)", NULLABLE_INT),
                // the type of x must be a subtype of int?: an int? x gives no nullability difference, and an int x
                // gives one
                Arguments.of("let e = { x in f(x) }", new IFunctionType(false, ImmutableList.of(NULLABLE_INT), STRING)),
                // T = int gives no nullability difference for k, and v = int gives none for v
                Arguments.of("let e = { v in pick(v, k) }", new IFunctionType(false, ImmutableList.of(INT), INT)),
                // the int? j makes T an int?, so an int? v gives no nullability difference, and an int v gives one
                Arguments.of("let e = { v in pick(v, j) }",
                        new IFunctionType(false, ImmutableList.of(NULLABLE_INT), NULLABLE_INT)),
                // k gives a nullability difference in each case, and an int? v gives no other one
                Arguments.of("let e = { v in pick3(v, k, j) }",
                        new IFunctionType(false, ImmutableList.of(NULLABLE_INT), NULLABLE_INT)),
                // a literal of a nullable type costs nothing in the inference of a type argument: T = int? gives no
                // nullability difference, and T = int gives one for the result
                Arguments.of("let e: int? = id(42)", NULLABLE_INT),
                Arguments.of("let e: int? = pick(42, 43)", NULLABLE_INT),
                Arguments.of("let e: [int]? = id([1])", parseType("[int]?")),
                Arguments.of("let e: string? = id(\"a\")", parseType("string?")),
                // a variable, a record constructor, and a closure count: each value of T gives one nullability
                // difference, and on this tie T is not nullable
                Arguments.of("let e: int? = id(k)", INT),
                Arguments.of("let e: record<int, int>? = id((1, 2))", parseType("record<int, int>")),
                Arguments.of("let e: ((int) -> int)? = id({ (y: int) -> int in y })", parseType("(int) -> int")));
    }

    @ParameterizedTest
    @MethodSource("swiftExamples")
    void parseProgramOpenNullabilitiesGiveFewestNullabilityDifferences(@Nonnull final String text,
                                                                       @Nonnull final IType expected) {
        assertThat(lastExpression(SWIFT_DECLARATIONS + text).type()).isEqualTo(expected);
    }

    @Test
    void parseProgramOpenNullabilitiesGiveFewestNullableTypesOnTie() {
        // the literal 42 gets the type T, so only v can give a nullability difference, and T = int? gives none
        assertThat(typeArgumentsOfCall(SWIFT_DECLARATIONS + "let e = apply({ v in f(v) }, 42)"))
                .containsExactly(NULLABLE_INT, STRING);
        // T = int gives a nullability difference for v, and T = int? gives one for k: on this tie, T is not nullable
        assertThat(typeArgumentsOfCall(SWIFT_DECLARATIONS + "let e = apply({ v in f(v) }, k)"))
                .containsExactly(INT, STRING);
    }

    /**
     * Choices of variants that the Swift compiler 6.4.2 makes in the same way, each with two variants of an overloaded
     * function: a literal or an array constructor that a variant makes nullable counts before all nullability
     * differences, as one literal against five variables shows.
     */
    @Nonnull
    static Stream<Arguments> swiftVariantChoices() {
        return Stream.of(
                Arguments.of("A, B, C", "<int?, int?, int>", "<int, int, int?>", "over(1, 2, k)",
                        ImmutableList.of("int", "int", "int?")),
                Arguments.of("A, B", "<int?, int>", "<int, int?>", "over(1, k)", ImmutableList.of("int", "int?")),
                Arguments.of("A, B, C", "<int?, int, int>", "<int, int?, int?>", "over(1, k, k)",
                        ImmutableList.of("int", "int?", "int?")),
                Arguments.of("A, B, C, D, E, F", "<int?, int, int, int, int, int>",
                        "<int, int?, int?, int?, int?, int?>", "over(1, k, k, k, k, k)",
                        ImmutableList.of("int", "int?", "int?", "int?", "int?", "int?")),
                Arguments.of("A, B", "<[int]?, int>", "<[int], int?>", "over([1], k)",
                        ImmutableList.of("[int]", "int?")),
                Arguments.of("A, B", "<[int?], int>", "<[int], int?>", "over([1], k)",
                        ImmutableList.of("[int]", "int?")),
                Arguments.of("A, B", "<string?, int>", "<string, int?>", "over(\"x\", k)",
                        ImmutableList.of("string", "int?")),
                Arguments.of("A, B", "<int?, int>", "<int, int?>", "over(1, id(k))", ImmutableList.of("int", "int?")));
    }

    @ParameterizedTest
    @MethodSource("swiftVariantChoices")
    void parseProgramVariantChoiceCountsNullableLiteralsBeforeDifferences(@Nonnull final String typeParameters,
                                                                         @Nonnull final String firstKey,
                                                                         @Nonnull final String secondKey,
                                                                         @Nonnull final String call,
                                                                         @Nonnull final List<String> expectedKey) {
        final String text = overloaded(typeParameters, firstKey, secondKey) + "let e = " + call;
        assertThat(variantKey(lastExpression(SWIFT_DECLARATIONS + text)))
                .isEqualTo(expectedKey.stream().map(FrlIrParsing::parseType).collect(ImmutableList.toImmutableList()));
    }

    /**
     * Ties that the Swift compiler 6.4.2 reports as ambiguous too: two nullable literals, and one nullable value of a
     * record constructor, a closure, or an array constructor against another value of the same kind of cost.
     */
    @Nonnull
    static Stream<Arguments> swiftAmbiguousChoices() {
        return Stream.of(
                Arguments.of("A, B", "<int?, int>", "<int, int?>", "over(1, 2)"),
                Arguments.of("A, B", "<record<int, int>?, int>", "<record<int, int>, int?>", "over((1, 2), k)"),
                Arguments.of("A, B", "<((int) -> int)?, int>", "<(int) -> int, int?>",
                        "over({ (x: int) -> int in x }, k)"),
                Arguments.of("A, B", "<int?, [int]>", "<int, [int]?>", "over(1, [2])"));
    }

    @ParameterizedTest
    @MethodSource("swiftAmbiguousChoices")
    void parseProgramVariantChoiceOfSwiftTieFails(@Nonnull final String typeParameters, @Nonnull final String firstKey,
                                                  @Nonnull final String secondKey, @Nonnull final String call) {
        final String text = overloaded(typeParameters, firstKey, secondKey) + "let e = " + call;
        assertThatThrownBy(() -> parseProgram(SWIFT_DECLARATIONS + text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("more than one variant of the overloaded function fits the call");
    }

    /**
     * Returns the declaration of the overloaded function {@code over} with two variants that return an {@code int}.
     */
    @Nonnull
    private static String overloaded(@Nonnull final String typeParameters, @Nonnull final String firstKey,
                                     @Nonnull final String secondKey) {
        final String parameters = Stream.of(typeParameters.split(", "))
                .map(name -> "_ " + name.toLowerCase(Locale.ROOT) + ": " + name)
                .collect(Collectors.joining(", "));
        return "overloaded func over<" + typeParameters + ">(" + parameters + ") {\n"
                + "    extern variant " + firstKey + " -> int\n"
                + "    extern variant " + secondKey + " -> int\n"
                + "}\n";
    }

    @Nonnull
    static Stream<Arguments> subtypes() {
        return Stream.of(
                // the element of an array, the field of a record, and the element of a stream
                Arguments.of("[int]", "[int?]"),
                Arguments.of("record<a: int>", "record<a: int?>"),
                Arguments.of("stream<int>", "stream<int?>"),
                // the type itself, and parts at every depth
                Arguments.of("[int]", "[int]?"),
                Arguments.of("record<a: record<b: [int]>>", "record<a: record<b: [int?]?>?>?"),
                // a function of a subtype takes each value that a parameter of the supertype takes, and its result is
                // a value of the result of the supertype
                Arguments.of("(int?) -> int", "(int) -> int?"),
                Arguments.of("(int?) -> int", "((int) -> int?)?"),
                // the parameter of a parameter is in the direction of a result again
                Arguments.of("((int) -> int?) -> [int]", "((int?) -> int) -> [int?]"),
                // a meta type is a subtype of itself only
                Arguments.of("meta<int?>", "meta<int?>"));
    }

    @ParameterizedTest
    @MethodSource("subtypes")
    void parseProgramValueOfSubtypeIsAcceptedForSupertype(@Nonnull final String subtype,
                                                          @Nonnull final String supertype) {
        final ILetFragment let = (ILetFragment)lastStatement(
                "extern func v() -> " + subtype + "\nlet e: " + supertype + " = v()");
        assertThat(let.type()).isEqualTo(parseType(supertype));
        assertThat(let.expression().type()).isEqualTo(parseType(subtype));
    }

    @Nonnull
    static Stream<Arguments> typesThatAreNotSubtypes() {
        return Stream.of(
                // the reverse of a subtype
                Arguments.of("[int?]", "[int]"),
                Arguments.of("[int]?", "[int]"),
                Arguments.of("record<a: int?>", "record<a: int>"),
                Arguments.of("stream<int?>", "stream<int>"),
                // the shapes are different: another field name, another kind, another number of parameters
                Arguments.of("record<a: int>", "record<b: int?>"),
                Arguments.of("[int]", "[bigint?]"),
                Arguments.of("(int) -> int", "(int, int) -> int"),
                // a parameter that takes fewer values, a result that gives more values, and a parameter of a
                // parameter that gives more values
                Arguments.of("(int) -> int", "(int?) -> int"),
                Arguments.of("(int) -> int?", "(int) -> int"),
                Arguments.of("((int?) -> int) -> int", "((int) -> int) -> int"),
                // the type of a meta type takes an equation
                Arguments.of("meta<int>", "meta<int?>"));
    }

    @ParameterizedTest
    @MethodSource("typesThatAreNotSubtypes")
    void parseProgramValueOfTypeThatIsNotSubtypeFails(@Nonnull final String type, @Nonnull final String expected) {
        assertThatThrownBy(() -> parseProgram("extern func v() -> " + type + "\nlet e: " + expected + " = v()"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramValueOfSubtypeIsAcceptedWhereverSupertypeIsExpected() {
        // the element of a stream block, the field of a record constructor, which then has the stated type, and the
        // element of an array constructor
        assertThat(lastExpression(DECLARATIONS + "let e: stream<int?> = stream { yield x }")).isEqualTo(
                new IStreamBlockFragment(NULLABLE_INT, new ICheckedBlockFragment(ImmutableList.of(
                        new IYieldFragment(X)))));
        assertThat(lastExpression(DECLARATIONS + "let e: record<a: int?> = (a: x)")).isEqualTo(
                new IRecordConstructorFragment((IRecordType)parseType("record<a: int?>"),
                        ImmutableList.of(IRecordConstructorFragment.Field.of(X, "a"))));
        assertThat(lastExpression(DECLARATIONS + "let e: [int?] = [x, y]")).isEqualTo(
                new IArrayConstructorFragment(new IArrayType(false, NULLABLE_INT), ImmutableList.of(X, Y)));
        // without a context, the types of the yielded values must be subtypes of the element type, which the int? y
        // makes nullable
        assertThat(lastExpression(DECLARATIONS + "let e = stream { yield x; yield y }").type())
                .isEqualTo(new IStreamType(NULLABLE_INT));
        // a field access, a subscript, and the operand of a dot call
        assertThat(lastStatement(DECLARATIONS + "let e: int? = r.a")).isEqualTo(
                new ILetFragment("e", NULLABLE_INT, R_A));
        assertThat(lastStatement(DECLARATIONS + "let xs: [int] = [1]\nlet e: int? = xs[0]")).isEqualTo(
                new ILetFragment("e", NULLABLE_INT, new ISubscriptFragment(
                        new IVariableReferenceFragment("xs", new IArrayType(false, INT)),
                        new ILiteralFragment(0, INT))));
        assertThat(lastExpression(DECLARATIONS + "let e = x.h()")).isEqualTo(call(H, ImmutableList.of(X)));
        // a return, the result of a closure, and the argument of a call of a closure
        final IFunctionDefinitionFragment function =
                (IFunctionDefinitionFragment)lastStatement(DECLARATIONS + "func g() -> int? { return x }");
        assertThat(function.body().statements()).containsExactly(new IReturnFragment(X));
        assertThat(lastExpression(DECLARATIONS + "let e: () -> int? = { x }")).isEqualTo(new IClosureFragment(
                ImmutableList.of(), NULLABLE_INT, new ICheckedBlockFragment(ImmutableList.of(X))));
        final IFunctionType closureType = new IFunctionType(false, ImmutableList.of(NULLABLE_INT), NULLABLE_INT);
        assertThat(lastExpression(DECLARATIONS + "let g = { (p: int?) -> int? in p }\nlet e = g(x)")).isEqualTo(
                new IFunctionCallFragment(new IVariableReferenceFragment("g", closureType), ImmutableList.of(X)));
    }

    @Test
    void parseProgramArgumentOfOverloadedFunctionTakesValueOfSubtype() {
        // the int x is a valid argument for the int? parameter of the variant, also without type arguments
        final String pick = DECLARATIONS + """
                overloaded func pick<A>(_ a: A, _ b: int?) {
                    extern variant <int> -> int
                }
                """;
        final IExpressionFragment call = lastExpression(pick + "let e = pick(1, x)");
        assertThat(variantKey(call)).containsExactly(INT);
        assertThat(((IFunctionCallFragment)call).arguments()).containsExactly(new ILiteralFragment(1, INT), X);
    }

    @Nonnull
    static Stream<Arguments> variantChoices() {
        return Stream.of(
                // two ints give no nullability difference with lt<int, int>, and two with lt<int?, int?>
                Arguments.of("let e = x < x", ImmutableList.of(INT, INT), BOOLEAN),
                // y is nullable, so only lt<int?, int?> fits, in each form of the call
                Arguments.of("let e = x < y", ImmutableList.of(NULLABLE_INT, NULLABLE_INT), NULLABLE_BOOLEAN),
                Arguments.of("let e = y < x", ImmutableList.of(NULLABLE_INT, NULLABLE_INT), NULLABLE_BOOLEAN),
                Arguments.of("let e = lt(x, y)", ImmutableList.of(NULLABLE_INT, NULLABLE_INT), NULLABLE_BOOLEAN),
                Arguments.of("let e = x.lt(y)", ImmutableList.of(NULLABLE_INT, NULLABLE_INT), NULLABLE_BOOLEAN),
                // a nullable context: lt<int, int> gives one nullability difference, at the result, and lt<int?, int?>
                // gives two, at the arguments
                Arguments.of("let e: boolean? = x < x", ImmutableList.of(INT, INT), BOOLEAN),
                // a tie, one nullability difference each: not<boolean> is nullable nowhere
                Arguments.of("let e: boolean? = !c", ImmutableList.of(BOOLEAN), BOOLEAN),
                // n<int?, int> gives one nullability difference, and n<int?, int?> gives two
                Arguments.of("let e = n(x, x)", ImmutableList.of(NULLABLE_INT, INT), INT),
                // the first parameter is nullable in each variant, so only the second one decides
                Arguments.of("let e = q(x, x)", ImmutableList.of(NULLABLE_INT, INT), INT));
    }

    @ParameterizedTest
    @MethodSource("variantChoices")
    void parseProgramVariantHasFewestNullabilityDifferences(@Nonnull final String text,
                                                            @Nonnull final List<IType> key,
                                                            @Nonnull final IType type) {
        final IExpressionFragment call = lastExpression(VARIANT_DECLARATIONS + text);
        assertThat(variantKey(call)).isEqualTo(key);
        assertThat(call.type()).isEqualTo(type);
    }

    @Test
    void parseProgramVariantsOfStatementHaveFewestNullabilityDifferencesTogether() {
        // the sum of two ints is an int, and the nullable y makes lt<int?, int?> the only variant that fits
        final IFunctionCallFragment sumLessThan = (IFunctionCallFragment)lastExpression(VARIANT_DECLARATIONS
                + "let e = x + x < y");
        assertThat(variantKey(sumLessThan)).containsExactly(NULLABLE_INT, NULLABLE_INT);
        assertThat(variantKey(sumLessThan.arguments().get(0))).containsExactly(INT, INT);
        // the nullable y makes the sum nullable, and so the comparison
        final IFunctionCallFragment nullableSum = (IFunctionCallFragment)lastExpression(VARIANT_DECLARATIONS
                + "let e = (x + y) < x");
        assertThat(variantKey(nullableSum)).containsExactly(NULLABLE_INT, NULLABLE_INT);
        assertThat(variantKey(nullableSum.arguments().get(0))).containsExactly(NULLABLE_INT, NULLABLE_INT);
        // inner<int> gives no nullability difference, and its result int? makes outer<int?> the only variant that
        // fits; inner<int?> gives one, for x. Swift chooses the same variants.
        final IFunctionCallFragment nested =
                (IFunctionCallFragment)lastExpression(VARIANT_DECLARATIONS + "let e = outer(inner(x))");
        assertThat(variantKey(nested)).containsExactly(NULLABLE_INT);
        assertThat(variantKey(nested.arguments().get(0))).containsExactly(INT);
    }

    @Nonnull
    static Stream<Arguments> closuresWithVariantChoices() {
        return Stream.of(
                // lt<int, int> gives no nullability difference for x, and lt<int?, int?> gives one
                Arguments.of("let e = { v in v < x }", new IFunctionType(false, ImmutableList.of(INT), BOOLEAN)),
                // only lt<int?, int?> takes y, and v gives no nullability difference as an int?
                Arguments.of("let e = { v in v < y }",
                        new IFunctionType(false, ImmutableList.of(NULLABLE_INT), NULLABLE_BOOLEAN)),
                // ties without a nullability difference, in which p<int> and q<int?, int> are nullable only where the
                // other variant is nullable
                Arguments.of("let e = { v in p(v) }", new IFunctionType(false, ImmutableList.of(INT), INT)),
                Arguments.of("let e = { v in q(y, v) }", new IFunctionType(false, ImmutableList.of(INT), INT)),
                // equalities cannot express the three variants of w, so a search compares them: w<int, int> and
                // w<int?, int?> give no nullability difference, and w<int, int> is nullable nowhere
                Arguments.of("let e = { v in w(v, v) }", new IFunctionType(false, ImmutableList.of(INT), INT)));
    }

    @ParameterizedTest
    @MethodSource("closuresWithVariantChoices")
    void parseProgramClosureParameterTakesTypeOfLeastVariant(@Nonnull final String text,
                                                            @Nonnull final IType type) {
        assertThat(lastExpression(VARIANT_DECLARATIONS + text).type()).isEqualTo(type);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // one nullability difference each, and each variant is nullable where the other one is not
            "let e = m(x, x)",
            // no nullability difference for either variant, and the shapes of the variants differ
            "let e = { v in either(v) }",
    })
    void parseProgramVariantsWithoutLeastSolutionFail(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(VARIANT_DECLARATIONS + text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("more than one variant of the overloaded function fits the call or the "
                        + "reference with the fewest literals whose kind is not their default kind, then the fewest "
                        + "nullable literals, and then the fewest nullability differences, and these variants differ "
                        + "in their shapes, or each of them is nullable where another one is not; type arguments "
                        + "select one");
    }

    @Test
    void parseProgramVariantWithResultOfSupertypeFails() {
        // only lt<int?, int?> takes y, and its result boolean? is not a valid value for a boolean
        assertThatThrownBy(() -> parseProgram(VARIANT_DECLARATIONS + "let e: boolean = x < y"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no variant of the overloaded function fits the types of the call or the reference");
    }

    @Test
    void parseProgramTypeThatCannotBeNullableIsNotSubtypeOfNullableTypeParameter() {
        // a stream type cannot be nullable, so T? cannot be a stream type, and the stream is not a valid argument
        assertThatThrownBy(() -> parseProgram(DECLARATIONS
                + "extern func g<T>(_ x: T?) -> boolean\nextern func s() -> stream<int>\nlet e = g(s())"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a call must call a function that is not nullable with arguments of the types of its "
                        + "parameters or of subtypes of them");
    }

    @Test
    void parseProgramVariantForTypeThatCannotBeNullableDoesNotFitNullableTypeParameter() {
        // the type of v must be a subtype of T?, so the variant of pick for a stream does not fit, and the one for an
        // int does
        final IExpressionFragment closure = lastExpression(DECLARATIONS + """
                overloaded func pick<A>(_ a: A) {
                    extern variant <stream<int>> -> int
                    extern variant <int> -> int
                }
                extern func g<T>(_ x: T?) -> boolean
                let e = { v in
                    g(v)
                    return pick(v)
                }""");
        assertThat(closure.type()).isEqualTo(new IFunctionType(false, ImmutableList.of(INT), INT));
    }

    @Test
    void parseProgramClosureForNullableParameterTakesConversion() {
        final IFunctionCallFragment call = (IFunctionCallFragment)lastExpression(DECLARATIONS
                + "extern func call<T>(_ f: ((T) -> T)?, _ v: T) -> T?\nlet e = call<int>(#nullable({ v in v }), 1)");
        // the nullable conversion gives the closure its type without the nullability, so the closure gets its context
        final IExpressionFragment closure = call.arguments().get(0);
        assertThat(closure).isInstanceOf(INullableFragment.class);
        assertThat(((INullableFragment)closure).expression()).isInstanceOf(IClosureFragment.class);
        assertThat(closure.type()).isEqualTo(new IFunctionType(true, ImmutableList.of(INT), INT));
    }

    @Test
    void parseProgramTypeArgumentOfParameterWithNullableTypeParameterTakesValueOfSubtype() {
        // with T = int, the parameter T? is an int?, so the int x is a valid argument for it, and the parameter T is an
        // int
        final String foo = DECLARATIONS + "extern func foo<T>(_ x: T?, _ y: T) -> boolean\n";
        final IFunctionDeclarationFragment fooDeclaration = new IFunctionDeclarationFragment("foo",
                ImmutableList.of(T), ImmutableList.of(unlabeled("x", T.withNullability(true)), unlabeled("y", T)),
                BOOLEAN);
        assertThat(lastExpression(foo + "let e = foo<int>(x, x)")).isEqualTo(new IFunctionCallFragment(
                new IFunctionReferenceFragment(fooDeclaration, ImmutableList.of(INT),
                        new IFunctionType(false, ImmutableList.of(NULLABLE_INT, INT), BOOLEAN)),
                ImmutableList.of(X, X)));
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
            "overloaded func pick<A>(_ v: A?) {\n    extern variant <int> -> int\n}\nlet e = pick<int?>(y)",
            // the inference finds the nullable type argument: null leaves T open, and y makes it an int?
            "extern func foo<T>(_ x: T?, _ y: T) -> boolean\nlet e = foo(null, y)",
            "extern func bar<T>(_ y: T, _ x: T?) -> boolean\nlet e = bar(y, null)",
            "extern func bar<T>(_ y: T, _ x: T?) -> boolean\nlet e: (int?, int?) -> boolean = bar",
            // the key of a variant
            "overloaded func pick<A>(_ v: A?) {\n    extern variant <int?> -> int\n}",
            "overloaded func pick<A>(_ v: A?) {\n    variant <int?> -> int { return 1 }\n}",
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
     * Returns the last statement of a program.
     */
    @Nonnull
    private static IStatementFragment lastStatement(@Nonnull final String text) {
        final List<IStatementFragment> statements = parseProgram(text).statements();
        return statements.get(statements.size() - 1);
    }

    /**
     * Returns the expression of the last statement of a program, which is a let or an expression.
     */
    @Nonnull
    private static IExpressionFragment lastExpression(@Nonnull final String text) {
        final IStatementFragment last = lastStatement(text);
        return last instanceof ILetFragment let ? let.expression() : (IExpressionFragment)last;
    }

    /**
     * Returns the key of the variant that a call of an overloaded function calls: its type arguments.
     */
    @Nonnull
    private static List<IType> variantKey(@Nonnull final IExpressionFragment call) {
        final IFunctionFragment function =
                ((IFunctionReferenceFragment)((IFunctionCallFragment)call).callee()).function().orElseThrow();
        return function.variant().orElseThrow().typeArguments();
    }

    /**
     * Returns the type arguments of the reference that the call of the last statement of a program calls.
     */
    @Nonnull
    private static List<IType> typeArgumentsOfCall(@Nonnull final String text) {
        final IFunctionCallFragment call = (IFunctionCallFragment)lastExpression(text);
        return ((IFunctionReferenceFragment)call.callee()).typeArguments();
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
