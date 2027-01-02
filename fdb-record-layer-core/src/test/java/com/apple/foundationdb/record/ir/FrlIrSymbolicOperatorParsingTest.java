/*
 * FrlIrSymbolicOperatorParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExternType;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeDeclarationFragment;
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
 * Tests for parsing FRL-IR operators and overloaded functions: an operator calls the function that an
 * {@code @infix} or a {@code @prefix} annotation in scope gives it, and a call or a reference of an overloaded function
 * calls the one variant whose key and result type fit. The tests also cover explicit type arguments, the precedence of
 * the operators, and the line breaks around them.
 */
class FrlIrSymbolicOperatorParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType FLOAT = new IPrimitiveType(IPrimitiveType.Kind.FLOAT, false);
    private static final IType DOUBLE = new IPrimitiveType(IPrimitiveType.Kind.DOUBLE, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IType NULLABLE_INT = INT.withNullability(true);
    private static final IType NULLABLE_BIGINT = BIGINT.withNullability(true);
    private static final IGenericType A = new IGenericType("A", false);
    private static final IGenericType B = new IGenericType("B", false);
    private static final IGenericType R = new IGenericType("R", false);

    /**
     * The overloaded function of {@code +} with the three variants of the agreed table.
     */
    private static final String ADD = """
            @infix("+") overloaded func add<A, B>(a: A, b: B) {
                extern variant <int, int> -> int
                extern variant <bigint, bigint> -> bigint
                extern variant <bigint, int?> -> bigint?
            }
            let i: int = 7
            let j: int = 8
            let b: bigint = 9
            let n: int? = null
            """;
    private static final IOverloadedFunctionFragment ADD_FUNCTION = new IOverloadedFunctionFragment("add",
            ImmutableList.of(A, B), ImmutableList.of(parameter("a", A), parameter("b", B)),
            ImmutableList.of(infixAnnotation("+")));
    private static final IFunctionDeclarationFragment ADD_INT_INT = addVariant(INT, INT, INT);
    private static final IFunctionDeclarationFragment ADD_BIGINT_BIGINT = addVariant(BIGINT, BIGINT, BIGINT);
    private static final IFunctionDeclarationFragment ADD_BIGINT_NULLABLE_INT =
            addVariant(BIGINT, NULLABLE_INT, NULLABLE_BIGINT);

    /**
     * Operators of ints and booleans, each the operator of a plain function without labels.
     */
    private static final String OPERATORS = """
            @infix("+") extern func plus(_ x: int, _ y: int) -> int
            @infix("-") extern func minus(_ x: int, _ y: int) -> int
            @infix("*") extern func times(_ x: int, _ y: int) -> int
            @prefix("-") extern func negate(_ x: int) -> int
            @infix("<") extern func less(_ x: int, _ y: int) -> boolean
            @infix("==") extern func equal(_ x: int, _ y: int) -> boolean
            @prefix("!") extern func not(_ x: boolean) -> boolean
            extern func inc(_ x: int) -> int
            let a: int = 1
            let b: int = 2
            let c: int = 3
            let t: boolean = true
            """;
    private static final IFunctionDeclarationFragment PLUS = binary("plus", "+", INT);
    private static final IFunctionDeclarationFragment MINUS = binary("minus", "-", INT);
    private static final IFunctionDeclarationFragment TIMES = binary("times", "*", INT);
    private static final IFunctionDeclarationFragment LESS = binary("less", "<", BOOLEAN);
    private static final IFunctionDeclarationFragment EQUAL = binary("equal", "==", BOOLEAN);
    private static final IFunctionDeclarationFragment NEGATE = new IFunctionDeclarationFragment("negate",
            ImmutableList.of(), ImmutableList.of(unlabeled("x", INT)), INT, ImmutableList.of(prefixAnnotation("-")),
            null);
    private static final IFunctionDeclarationFragment NOT = new IFunctionDeclarationFragment("not",
            ImmutableList.of(), ImmutableList.of(unlabeled("x", BOOLEAN)), BOOLEAN,
            ImmutableList.of(prefixAnnotation("!")), null);
    private static final IFunctionDeclarationFragment INC = new IFunctionDeclarationFragment("inc",
            ImmutableList.of(), ImmutableList.of(unlabeled("x", INT)), INT);
    private static final IVariableReferenceFragment VAR_A = new IVariableReferenceFragment("a", INT);
    private static final IVariableReferenceFragment VAR_B = new IVariableReferenceFragment("b", INT);
    private static final IVariableReferenceFragment VAR_C = new IVariableReferenceFragment("c", INT);
    private static final IVariableReferenceFragment VAR_T = new IVariableReferenceFragment("t", BOOLEAN);

    /**
     * The overloaded function of {@code <} with two variants of the same type, which the other comparisons extend.
     */
    private static final String OVERLOADED_LESS = """
            @infix("<") overloaded func less<A, B>(x: A, y: B) {
                extern variant <int, int> -> boolean
                extern variant <bigint, bigint> -> boolean
            }
            """;
    private static final String OVERLOADED_COMPARISONS = OVERLOADED_LESS + """
            @infix(">") overloaded func greater<A, B>(x: A, y: B) {
                extern variant <int, int> -> boolean
            }
            @infix("<=") overloaded func atMost<A, B>(x: A, y: B) {
                extern variant <int, int> -> boolean
            }
            @infix(">=") overloaded func atLeast<A, B>(x: A, y: B) {
                extern variant <int, int> -> boolean
            }
            """;
    private static final IOverloadedFunctionFragment LESS_FUNCTION = comparison("less", "<");
    /**
     * Functions for the tests of the cost of solutions: {@code big} takes only a {@code bigint}, {@code pass} gives
     * back its argument as an {@code int} or a {@code bigint}, and {@code first} and {@code first2} have one or two
     * predicates over the elements of an array.
     */
    private static final String BIGINT_ONLY = """
            overloaded func big<A>(_ x: A) {
                extern variant <bigint> -> boolean
                extern variant <bigint?> -> boolean
            }
            overloaded func pass<A>(_ x: A) {
                extern variant <int> -> int
                extern variant <bigint> -> bigint
            }
            extern func first<T>(_ a: [T], _ p: (T) -> boolean) -> T
            extern func first2<T>(_ a: [T], _ p: (T) -> boolean, _ q: (T) -> boolean) -> T
            """;
    private static final IOverloadedFunctionFragment GREATER_FUNCTION = comparison("greater", ">");
    private static final IOverloadedFunctionFragment AT_MOST_FUNCTION = comparison("atMost", "<=");
    private static final IOverloadedFunctionFragment AT_LEAST_FUNCTION = comparison("atLeast", ">=");
    /**
     * The start of the block of an overloaded function {@code add}, for the invalid declarations.
     */
    private static final String ADD_BLOCK_START = "overloaded func add<A, B>(a: A, b: B) {\n";
    /**
     * An overloaded function {@code add} with one variant, for the invalid declarations.
     */
    private static final String ADD_WITH_ONE_VARIANT = ADD_BLOCK_START + "    extern variant <int, int> -> int\n}\n";

    @Nonnull
    static Stream<Arguments> selectedVariants() {
        final IVariableReferenceFragment i = new IVariableReferenceFragment("i", INT);
        final IVariableReferenceFragment j = new IVariableReferenceFragment("j", INT);
        final IVariableReferenceFragment b = new IVariableReferenceFragment("b", BIGINT);
        final IVariableReferenceFragment n = new IVariableReferenceFragment("n", NULLABLE_INT);
        return Stream.of(
                // the fixed types of the operands select the variant
                Arguments.of("let e = i + j", call(ADD_INT_INT, ImmutableList.of(i, j))),
                Arguments.of("let e = b + n", call(ADD_BIGINT_NULLABLE_INT, ImmutableList.of(b, n))),
                // a literal fits every variant whose parameter type it can have, so only the int operand decides here
                Arguments.of("let e = i + 1", call(ADD_INT_INT, ImmutableList.of(i, new ILiteralFragment(1, INT)))),
                // with add<bigint, int?>, the literal is an int?, of its default kind int; with add<bigint, bigint>, it
                // is a bigint, of another kind
                Arguments.of("let e = b + 1", call(ADD_BIGINT_NULLABLE_INT,
                        ImmutableList.of(b, new ILiteralFragment(1, NULLABLE_INT)))),
                // the context decides: only one variant returns int
                Arguments.of("let e: int = 1 + 2", call(ADD_INT_INT,
                        ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)))),
                // all three variants fit two literals, and the default types of the literals decide: only the
                // variant <int, int> takes two ints
                Arguments.of("let e = 1 + 2", call(ADD_INT_INT,
                        ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)))),
                // the context decides before the default types do
                Arguments.of("let e: bigint = 1 + 2", call(ADD_BIGINT_BIGINT,
                        ImmutableList.of(new ILiteralFragment(1L, BIGINT), new ILiteralFragment(2L, BIGINT)))),
                // type arguments select a variant, and the literals get its parameter types
                Arguments.of("let e = 5 +<bigint, int?> 3", call(ADD_BIGINT_NULLABLE_INT,
                        ImmutableList.of(new ILiteralFragment(5L, BIGINT), new ILiteralFragment(3, NULLABLE_INT)))),
                Arguments.of("let e = add<bigint, bigint>(a: 1, b: 2)", call(ADD_BIGINT_BIGINT,
                        ImmutableList.of(new ILiteralFragment(1L, BIGINT), new ILiteralFragment(2L, BIGINT)))),
                // the call form has the labels of the overloaded function
                Arguments.of("let e = add(a: i, b: j)", call(ADD_INT_INT, ImmutableList.of(i, j))),
                // a reference without a call takes its variant from its context
                Arguments.of("let e: (bigint, bigint) -> bigint = add", reference(ADD_BIGINT_BIGINT)),
                // an operation is an operand like any other: the inner one selects its variant first
                Arguments.of("let e = i + j + i", call(ADD_INT_INT,
                        ImmutableList.of(call(ADD_INT_INT, ImmutableList.of(i, j)), i))));
    }

    @ParameterizedTest
    @MethodSource("selectedVariants")
    void parseProgramOperatorOrCallSelectsFittingVariant(@Nonnull final String text,
                                                          @Nonnull final IExpressionFragment expected) {
        assertThat(lastExpression(ADD + text)).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a reference without a context has no literal whose default type could decide
            "let e = add",
            // no variant fits
            "let e = i + b",
            "let e = n + i",
            "let e = \"a\" + \"b\"",
            "let e: string = i + j",
            "let e = i +<string, string> j",
            // type arguments are one for each type parameter
            "let e = i +<int> j",
            "let e = add<int, int, int>(a: i, b: j)",
            // the call form has the labels of the overloaded function, the operator form has none, and a dot call
            // calls only a function whose first parameter has no label
            "let e = add(i, j)",
            "let e = add(b: j, a: i)",
            "let e = i.add(b: j)",
            // no function is the function of these operators
            "let e = i - j",
            "let e = -i",
            "let e = i * j",
    })
    void parseProgramAmbiguousOrUnfitVariantFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(ADD + text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramCallSeesOverloadedFunctionAfterItsBlock() {
        // at the top level, a statement sees only the declarations before it, so a call before the block fails
        assertThatThrownBy(() -> parseProgram("""
                let e = 1 + 2
                @infix("+") overloaded func add<A, B>(a: A, b: B) {
                    extern variant <int, int> -> int
                }"""))
                .isInstanceOf(IllegalArgumentException.class);
        // a call after the block sees all variants of the block, and the literals keep their default kind
        final List<IStatementFragment> statements = parseProgram("""
                @infix("+") overloaded func add<A, B>(a: A, b: B) {
                    extern variant <int, int> -> int
                    extern variant <bigint, bigint> -> bigint
                }
                let e = 1 + 2""").statements();
        assertThat(statements.get(1)).isEqualTo(new ILetFragment("e", call(ADD_INT_INT,
                ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)))));
    }

    @Test
    void parseProgramResultTypeOfContextSelectsVariant() {
        final String convert = """
                overloaded func convert<A, R>(x: A) {
                    extern variant <int, double> -> double
                    extern variant <int, float> -> float
                }
                let i: int = 1
                """;
        final IOverloadedFunctionFragment convertFunction = new IOverloadedFunctionFragment("convert",
                ImmutableList.of(A, R), ImmutableList.of(parameter("x", A)), ImmutableList.of());
        final IFunctionDeclarationFragment toDouble = new IFunctionDeclarationFragment("convert", ImmutableList.of(),
                ImmutableList.of(parameter("x", INT)), DOUBLE, ImmutableList.of(), null,
                new IOverloadedFunctionFragment.Variant(convertFunction, ImmutableList.of(INT, DOUBLE)));
        final IFunctionDeclarationFragment toFloat = new IFunctionDeclarationFragment("convert", ImmutableList.of(),
                ImmutableList.of(parameter("x", INT)), FLOAT, ImmutableList.of(), null,
                new IOverloadedFunctionFragment.Variant(convertFunction, ImmutableList.of(INT, FLOAT)));
        final IVariableReferenceFragment i = new IVariableReferenceFragment("i", INT);
        // the two variants take the same argument; the key holds the result type, so the context decides
        assertThat(lastExpression(convert + "let e: double = convert(x: i)"))
                .isEqualTo(call(toDouble, ImmutableList.of(i)));
        assertThat(lastExpression(convert + "let e = convert<int, float>(x: i)"))
                .isEqualTo(call(toFloat, ImmutableList.of(i)));
        assertThatThrownBy(() -> parseProgram(convert + "let e = convert(x: i)"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramVariantDefinitionIsCalledByItsKey() {
        final List<IStatementFragment> statements = parseProgram("""
                @infix("+") overloaded func add<A, B>(a: A, b: B) {
                    variant <int, int> -> int { return a }
                }
                @infix("<") func less(_ x: int, _ y: int) -> boolean { return true }
                let e = 1 +<int, int> 2 < 3""").statements();
        final IFunctionDefinitionFragment addIntInt = new IFunctionDefinitionFragment("add", ImmutableList.of(),
                ImmutableList.of(parameter("a", INT), parameter("b", INT)), INT,
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("a", INT)))),
                ImmutableList.of(),
                new IOverloadedFunctionFragment.Variant(ADD_FUNCTION, ImmutableList.of(INT, INT)));
        assertThat(statements.get(0))
                .isEqualTo(new IOverloadedFunctionBlockFragment(ADD_FUNCTION, ImmutableList.of(addIntInt)));
        // + binds more strongly than <, and an @infix can be on a function with a body; the reference names the
        // variant by its identity
        final IFunctionDefinitionFragment parsedAddIntInt =
                (IFunctionDefinitionFragment)((IOverloadedFunctionBlockFragment)statements.get(0)).variants().get(0);
        final IFunctionDefinitionFragment less = (IFunctionDefinitionFragment)statements.get(1);
        assertThat(statements.get(2)).isEqualTo(new ILetFragment("e", call(less, ImmutableList.of(
                call(parsedAddIntInt, ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT))),
                new ILiteralFragment(3, INT)))));
    }

    @Nonnull
    static Stream<Arguments> operations() {
        return Stream.of(
                // the operators of a level apply from left to right
                Arguments.of("a - b - c", call(MINUS, ImmutableList.of(call(MINUS, ImmutableList.of(VAR_A, VAR_B)),
                        VAR_C))),
                Arguments.of("a - b + c", call(PLUS, ImmutableList.of(call(MINUS, ImmutableList.of(VAR_A, VAR_B)),
                        VAR_C))),
                // * binds more strongly than + and -, which bind more strongly than the comparisons
                Arguments.of("a + b * c", call(PLUS, ImmutableList.of(VAR_A, call(TIMES,
                        ImmutableList.of(VAR_B, VAR_C))))),
                Arguments.of("a * b + c", call(PLUS, ImmutableList.of(call(TIMES, ImmutableList.of(VAR_A, VAR_B)),
                        VAR_C))),
                Arguments.of("a + b < c * a", call(LESS, ImmutableList.of(call(PLUS, ImmutableList.of(VAR_A, VAR_B)),
                        call(TIMES, ImmutableList.of(VAR_C, VAR_A))))),
                Arguments.of("a == b", call(EQUAL, ImmutableList.of(VAR_A, VAR_B))),
                // the prefix operators bind most strongly, a postfix more strongly still
                Arguments.of("-a * b", call(TIMES, ImmutableList.of(call(NEGATE, ImmutableList.of(VAR_A)), VAR_B))),
                Arguments.of("-a.inc()", call(NEGATE, ImmutableList.of(call(INC, ImmutableList.of(VAR_A))))),
                Arguments.of("!t", call(NOT, ImmutableList.of(VAR_T))),
                Arguments.of("!!t", call(NOT, ImmutableList.of(call(NOT, ImmutableList.of(VAR_T))))),
                Arguments.of("-a < b", call(LESS, ImmutableList.of(call(NEGATE, ImmutableList.of(VAR_A)), VAR_B))),
                // the sign of a literal belongs to the literal
                Arguments.of("-1", new ILiteralFragment(-1, INT)),
                Arguments.of("-1 * b", call(TIMES, ImmutableList.of(new ILiteralFragment(-1, INT), VAR_B))),
                Arguments.of("a - -1", call(MINUS, ImmutableList.of(VAR_A, new ILiteralFragment(-1, INT)))),
                Arguments.of("a-1", call(MINUS, ImmutableList.of(VAR_A, new ILiteralFragment(1, INT)))),
                Arguments.of("- a", call(NEGATE, ImmutableList.of(VAR_A))),
                // the operator form ignores labels
                Arguments.of("inc(a) + b", call(PLUS, ImmutableList.of(call(INC, ImmutableList.of(VAR_A)), VAR_B))),
                // a line break can follow an operator
                Arguments.of("a +\n    b", call(PLUS, ImmutableList.of(VAR_A, VAR_B))),
                // an operator with a space after it can start a line, also after a blank line and a comment
                Arguments.of("a\n    - b", call(MINUS, ImmutableList.of(VAR_A, VAR_B))),
                Arguments.of("a\n\n    // and then\n    + b\n    * c", call(PLUS, ImmutableList.of(VAR_A,
                        call(TIMES, ImmutableList.of(VAR_B, VAR_C))))),
                Arguments.of("a\n    /* less */ < b", call(LESS, ImmutableList.of(VAR_A, VAR_B))),
                Arguments.of("a\n\t== b", call(EQUAL, ImmutableList.of(VAR_A, VAR_B))),
                // parentheses group, so they override the precedence and the order of the operators
                Arguments.of("(a + b) * c", call(TIMES, ImmutableList.of(call(PLUS, ImmutableList.of(VAR_A, VAR_B)),
                        VAR_C))),
                Arguments.of("a - (b - c)", call(MINUS, ImmutableList.of(VAR_A, call(MINUS,
                        ImmutableList.of(VAR_B, VAR_C))))),
                Arguments.of("-(a + b)", call(NEGATE, ImmutableList.of(call(PLUS, ImmutableList.of(VAR_A, VAR_B))))),
                Arguments.of("!(a < b)", call(NOT, ImmutableList.of(call(LESS, ImmutableList.of(VAR_A, VAR_B))))),
                // a postfix applies to the value in the parentheses
                Arguments.of("(a + b).inc()", call(INC, ImmutableList.of(call(PLUS, ImmutableList.of(VAR_A, VAR_B))))),
                // the sign of a literal belongs to the literal only without parentheses
                Arguments.of("-(1)", call(NEGATE, ImmutableList.of(new ILiteralFragment(1, INT)))),
                // in the parentheses, the line breaks follow the rules of other expressions
                Arguments.of("(a\n    - b)", call(MINUS, ImmutableList.of(VAR_A, VAR_B))),
                Arguments.of("(\n    a + b\n) * c", call(TIMES, ImmutableList.of(call(PLUS,
                        ImmutableList.of(VAR_A, VAR_B)), VAR_C))));
    }

    @ParameterizedTest
    @MethodSource("operations")
    void parseProgramOperationIsCallOfFunctionOfOperator(@Nonnull final String expression,
                                                         @Nonnull final IExpressionFragment expected) {
        assertThat(lastExpression(OPERATORS + "let e = " + expression)).isEqualTo(expected);
    }

    @Test
    void parseProgramOperatorAttachedToOperandStartsStatement() {
        // -b starts a statement of its own, a negation, because the minus is attached to b
        final List<IStatementFragment> statements = parseProgram(OPERATORS + "let e = a\n-b").statements();
        final int count = statements.size();
        assertThat(statements.get(count - 2)).isEqualTo(new ILetFragment("e", VAR_A));
        assertThat(statements.get(count - 1)).isEqualTo(call(NEGATE, ImmutableList.of(VAR_B)));
        // !t too, since ! is only a prefix operator
        final List<IStatementFragment> withNot = parseProgram(OPERATORS + "let e = t\n    !t").statements();
        assertThat(withNot.get(withNot.size() - 1)).isEqualTo(call(NOT, ImmutableList.of(VAR_T)));
        // after an operator at the end of a line, !t is the operand
        assertThat(lastExpression(OPERATORS + "@infix(\"!=\") extern func differ(_ x: boolean, _ y: boolean) -> "
                + "boolean\nlet e = t !=\n    !t")).isEqualTo(call(new IFunctionDeclarationFragment("differ",
                ImmutableList.of(), ImmutableList.of(unlabeled("x", BOOLEAN), unlabeled("y", BOOLEAN)), BOOLEAN,
                ImmutableList.of(infixAnnotation("!=")), null), ImmutableList.of(VAR_T,
                call(NOT, ImmutableList.of(VAR_T)))));
    }

    @Test
    void parseProgramOperatorInCommentDoesNotContinueLine() {
        // a line comment ends at its line break, so an operator in its text does not continue the line before, and the
        // statement after the comments is a statement of its own
        final List<IStatementFragment> statements = parseProgram(OPERATORS
                + "let e = a\n// a - b is a comment\n    // - b and + c too\nlet f = b").statements();
        final int count = statements.size();
        assertThat(statements.get(count - 2)).isEqualTo(new ILetFragment("e", VAR_A));
        assertThat(statements.get(count - 1)).isEqualTo(new ILetFragment("f", VAR_B));
        // after the comments, an operator at the start of a line still continues the line before
        assertThat(lastExpression(OPERATORS + "let e = a\n    // a - b\n    - b"))
                .isEqualTo(call(MINUS, ImmutableList.of(VAR_A, VAR_B)));
    }

    @Test
    void parseProgramGreaterThanAtStartOfLineKeepsStatementsApart() {
        // a > at the start of a line that a line break follows does not continue the line before: the line break
        // after it ends the declaration
        final List<IStatementFragment> statements =
                parseProgram("extern func r() -> record<\n    a: int\n>\nlet e = 1").statements();
        assertThat(statements).hasSize(2);
    }

    @Test
    void parseProgramOperatorInConditionIsCall() {
        final List<IStatementFragment> statements = parseProgram(OPERATORS
                + "func f() -> void {\n    if !t { }\n    if a < b { }\n    if (!t) { }\n}").statements();
        final List<IStatementFragment> body =
                ((IFunctionDefinitionFragment)statements.get(statements.size() - 1)).body().statements();
        final IBlockFragment empty = new ICheckedBlockFragment(ImmutableList.of());
        // a condition in parentheses, as in the sketch, is the same condition
        assertThat(body).containsExactly(new IIfFragment(call(NOT, ImmutableList.of(VAR_T)), empty, null),
                new IIfFragment(call(LESS, ImmutableList.of(VAR_A, VAR_B)), empty, null),
                new IIfFragment(call(NOT, ImmutableList.of(VAR_T)), empty, null));
    }

    @Test
    void parseProgramComparisonInParenthesesIsOperandOfComparison() {
        // the comparisons do not chain, but a comparison in parentheses is a primary expression, so it can be an
        // operand of a comparison, also in front of a block
        final String text = """
                @infix("<") extern func less(_ x: int, _ y: int) -> boolean
                @infix("==") extern func same(_ x: boolean, _ y: boolean) -> boolean
                let a: int = 1
                let b: int = 2
                let t: boolean = true
                func f() -> void {
                    if (a < b) == t { }
                }
                let e = (a < b) == t""";
        final IFunctionDeclarationFragment same = new IFunctionDeclarationFragment("same", ImmutableList.of(),
                ImmutableList.of(unlabeled("x", BOOLEAN), unlabeled("y", BOOLEAN)), BOOLEAN,
                ImmutableList.of(infixAnnotation("==")), null);
        final IFunctionCallFragment comparison =
                call(same, ImmutableList.of(call(LESS, ImmutableList.of(VAR_A, VAR_B)), VAR_T));
        final List<IStatementFragment> statements = parseProgram(text).statements();
        final int count = statements.size();
        assertThat(((IFunctionDefinitionFragment)statements.get(count - 2)).body().statements())
                .containsExactly(new IIfFragment(comparison, new ICheckedBlockFragment(ImmutableList.of()), null));
        assertThat(statements.get(count - 1)).isEqualTo(new ILetFragment("e", comparison));
    }

    @Test
    void parseProgramTypeArgumentsBeforeParenthesisAreTypeArguments() {
        // as in C# and Swift, `<` after a name starts type arguments where the text after it can be type arguments:
        // here `a` and `b` are extern types and variables at the same time, since types and values have separate
        // namespaces
        final String text = """
                @infix("<") extern func less(_ x: int, _ y: int) -> boolean
                @infix(">") extern func greater(_ x: int, _ y: int) -> boolean
                extern type a
                extern type b
                extern func f<T, U>(_ x: int) -> int
                extern func g(_ x: int) -> int
                let a: int = 1
                let b: int = 2
                let e = g(f < a, b > (3))""";
        final IType typeA = new IExternType(new ITypeDeclarationFragment("a", ImmutableList.of(), null), false);
        final IType typeB = new IExternType(new ITypeDeclarationFragment("b", ImmutableList.of(), null), false);
        final IGenericType t = new IGenericType("T", false);
        final IGenericType u = new IGenericType("U", false);
        final IFunctionDeclarationFragment f = new IFunctionDeclarationFragment("f", ImmutableList.of(t, u),
                ImmutableList.of(unlabeled("x", INT)), INT);
        final IFunctionDeclarationFragment g = new IFunctionDeclarationFragment("g", ImmutableList.of(),
                ImmutableList.of(unlabeled("x", INT)), INT);
        final IFunctionType intToInt = new IFunctionType(false, ImmutableList.of(INT), INT);
        assertThat(lastExpression(text)).isEqualTo(call(g, ImmutableList.of(new IFunctionCallFragment(
                new IFunctionReferenceFragment(f, ImmutableList.of(typeA, typeB), intToInt),
                ImmutableList.of(new ILiteralFragment(3, INT))))));
    }

    @Test
    void parseProgramTypeArgumentsFixTypeParametersOfGenericFunction() {
        final IGenericType t = new IGenericType("T", false);
        final IFunctionDeclarationFragment id = new IFunctionDeclarationFragment("id", ImmutableList.of(t),
                ImmutableList.of(unlabeled("x", t)), t);
        final IFunctionType bigintToBigint = new IFunctionType(false, ImmutableList.of(BIGINT), BIGINT);
        assertThat(lastExpression("extern func id<T>(_ x: T) -> T\nlet e = id<bigint>(42)")).isEqualTo(
                new IFunctionCallFragment(new IFunctionReferenceFragment(id, ImmutableList.of(BIGINT), bigintToBigint),
                        ImmutableList.of(new ILiteralFragment(42L, BIGINT))));
        // a reference with type arguments needs no context
        assertThat(lastExpression("extern func id<T>(_ x: T) -> T\nlet e = id<bigint>"))
                .isEqualTo(new IFunctionReferenceFragment(id, ImmutableList.of(BIGINT), bigintToBigint));
        // and a dot call can take them too
        assertThat(lastExpression("extern func id<T>(_ x: T) -> T\nlet e = 42.id<bigint>()")).isEqualTo(
                new IFunctionCallFragment(new IFunctionReferenceFragment(id, ImmutableList.of(BIGINT), bigintToBigint),
                        ImmutableList.of(new ILiteralFragment(42L, BIGINT))));
    }

    @Test
    void parseProgramInnerOperatorHidesOuterOne() {
        final List<IStatementFragment> statements = parseProgram("""
                @infix("+") extern func plus(_ x: int, _ y: int) -> int
                func f(a: int) -> bigint {
                    @infix("+") extern func join(_ x: int, _ y: int) -> bigint
                    return a + a
                }""").statements();
        final List<IStatementFragment> body = ((IFunctionDefinitionFragment)statements.get(1)).body().statements();
        final IFunctionDeclarationFragment join = (IFunctionDeclarationFragment)body.get(0);
        final IVariableReferenceFragment a = new IVariableReferenceFragment("a", INT);
        assertThat(body.get(1)).isEqualTo(new IReturnFragment(call(join, ImmutableList.of(a, a))));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // comparisons do not chain
            "let e = a < b < c",
            "let e = a < b == t",
            "func f() -> void {\n    if a < b < c { }\n}",
            "func f() -> void {\n    if a < b == t { }\n}",
            // there is no prefix +, and an operator attached to its operand does not continue the line before
            "let e = +a",
            "let e = a\n    +b",
            // a line break before an operator ends the statement unless whitespace follows the operator
            "let e = a\n+b",
            // in parentheses too, an operator attached to its operand starts no continuation
            "let e = (a\n-b)",
            // the operand of a prefix operator stays on its line
            "let e = -\na",
            // the operands must have the types of the parameters
            "let e = a + t",
            "let e = !a",
            "let e: int = a < b",
            // a plain function takes no type arguments, and a variable takes none either
            "let e = a +<int, int> b",
            "let e = inc<int>(a)",
            "let e = a<int>",
            // an operator with type arguments continues an expression only at the end of a line
            "@infix(\"*\") overloaded func mul<A>(x: A, y: A) {\n    extern variant <int> -> int\n}\n"
                    + "let e = a\n    *<int> b",
            // `>=` is one token, so a generic type right before `=` needs a space
            "extern func xs() -> [int]\nlet e: array<int>= xs()",
    })
    void parseProgramInvalidOperationFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(OPERATORS + text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramGenericTypeBeforeEqualsWithSpaceParses() {
        assertThat(lastExpression("extern func xs() -> [int]\nlet e: array<int> = xs()").type())
                .isEqualTo(new IArrayType(false, INT));
    }

    @Test
    void parseProgramOperatorWithTypeArgumentsAtEndOfLineContinues() {
        assertThat(lastExpression(ADD + "let e = i +<int, int>\n    j")).isEqualTo(call(ADD_INT_INT,
                ImmutableList.of(new IVariableReferenceFragment("i", INT), new IVariableReferenceFragment("j", INT))));
    }

    @Nonnull
    static Stream<Arguments> comparisonsWithTypeArguments() {
        final ILiteralFragment one = new ILiteralFragment(1, INT);
        final ILiteralFragment two = new ILiteralFragment(2, INT);
        final IFunctionDeclarationFragment lessOfInts = comparisonVariant(LESS_FUNCTION, INT);
        return Stream.of(
                // the type arguments follow the operator: there is no << token, so `<<` is the operator and the `<`
                // of its type arguments, and a space between them is allowed
                Arguments.of("1 <<int, int> 2", call(lessOfInts, ImmutableList.of(one, two))),
                Arguments.of("1 < <int, int> 2", call(lessOfInts, ImmutableList.of(one, two))),
                Arguments.of("1 <<bigint, bigint> 2", call(comparisonVariant(LESS_FUNCTION, BIGINT),
                        ImmutableList.of(new ILiteralFragment(1L, BIGINT), new ILiteralFragment(2L, BIGINT)))),
                Arguments.of("1 ><int, int> 2", call(comparisonVariant(GREATER_FUNCTION, INT),
                        ImmutableList.of(one, two))),
                Arguments.of("1 <=<int, int> 2", call(comparisonVariant(AT_MOST_FUNCTION, INT),
                        ImmutableList.of(one, two))),
                Arguments.of("1 >=<int, int> 2", call(comparisonVariant(AT_LEAST_FUNCTION, INT),
                        ImmutableList.of(one, two))),
                // the call form selects the same variant
                Arguments.of("less<int, int>(x: 1, y: 2)", call(lessOfInts, ImmutableList.of(one, two))),
                // at the end of a line, the operator with its type arguments continues the expression
                Arguments.of("1 <<int, int>\n    2", call(lessOfInts, ImmutableList.of(one, two))));
    }

    @ParameterizedTest
    @MethodSource("comparisonsWithTypeArguments")
    void parseProgramComparisonWithTypeArgumentsSelectsVariant(@Nonnull final String expression,
                                                               @Nonnull final IExpressionFragment expected) {
        assertThat(lastExpression(OVERLOADED_COMPARISONS + "let e = " + expression)).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // an operator with type arguments at the start of a line starts a statement, which cannot start with <
            "let e = 1\n    <<int, int> 2",
    })
    void parseProgramComparisonWithoutFittingTypeArgumentsFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(OVERLOADED_COMPARISONS + text))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramLiteralAfterIntSelectsVariantOfInt() {
        final IFunctionDeclarationFragment lessOfInts = comparisonVariant(LESS_FUNCTION, INT);
        final IVariableReferenceFragment x = new IVariableReferenceFragment("x", INT);
        final ILiteralFragment one = new ILiteralFragment(1, INT);
        final IFunctionCallFragment xLessThanOne = call(lessOfInts, ImmutableList.of(x, one));
        // a statement of a program has its own inference, so x is an int, which only the variant <int, int> takes
        assertThat(lastExpression(OVERLOADED_LESS + "let x = 5\nlet e = x < 1")).isEqualTo(xLessThanOne);
        // with a variant <int, int?> besides, type arguments or an operand of a fixed type select the variant, as the
        // default type of the literal does, see parseProgramLiteralAfterIntFitsSeveralVariantsTakesDefaultType
        final String withNullableVariant = lessWith("extern variant <int, int?> -> boolean") + "let x = 5\n";
        assertThat(lastExpression(withNullableVariant + "let e = x <<int, int> 1")).isEqualTo(xLessThanOne);
        assertThat(lastExpression(withNullableVariant + "let one: int = 1\nlet e = x < one"))
                .isEqualTo(call(lessOfInts, ImmutableList.of(x, new IVariableReferenceFragment("one", INT))));
        // a statement of a function body has its own inference too
        final List<IStatementFragment> statements = parseProgram(OVERLOADED_LESS
                + "func f() -> boolean {\n    let x = 5\n    return x < 1\n}").statements();
        assertThat(((IFunctionDefinitionFragment)statements.get(statements.size() - 1)).body().statements().get(1))
                .isEqualTo(new IReturnFragment(xLessThanOne));
        // in a closure, the statements share one inference, and the stated type of x decides
        final IExpressionFragment closure = lastExpression(OVERLOADED_LESS
                + "let e = { () -> boolean in\n    let x: int = 5\n    return x < 1\n}");
        assertThat(((IClosureFragment)closure).body().statements()).containsExactly(
                new ILetFragment("x", new ILiteralFragment(5, INT)), new IReturnFragment(xLessThanOne));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a variant that takes an int first and another type second makes the literal fit two variants, and the
            // default type of the literal, int, selects the variant <int, int>
            "extern variant <int, bigint> -> boolean",
            // the default type of a literal is not nullable
            "extern variant <int, int?> -> boolean",
    })
    void parseProgramLiteralAfterIntFitsSeveralVariantsTakesDefaultType(@Nonnull final String variant) {
        assertThat(lastExpression(lessWith(variant) + "let x = 5\nlet e = x < 1"))
                .isEqualTo(call(comparisonVariant(LESS_FUNCTION, INT),
                ImmutableList.of(new IVariableReferenceFragment("x", INT), new ILiteralFragment(1, INT))));
    }

    @Test
    void parseProgramLiteralsInClosureTakeDefaultTypes() {
        // in a closure, 5 and 1 are both still literals when the variant is chosen, so both get their default type
        final IExpressionFragment closure = lastExpression(OVERLOADED_LESS
                + "let e = { () -> boolean in\n    let x = 5\n    return x < 1\n}");
        assertThat(((IClosureFragment)closure).body().statements()).containsExactly(
                new ILetFragment("x", new ILiteralFragment(5, INT)),
                new IReturnFragment(call(comparisonVariant(LESS_FUNCTION, INT),
                        ImmutableList.of(new IVariableReferenceFragment("x", INT), new ILiteralFragment(1, INT)))));
    }

    @Test
    void parseProgramLiteralsOutsideTermsOfChoiceTakeDefaultTypes() {
        // only deferred subtype requirements relate the type of the operand x of < to the literals 1, 4, and 2; the
        // variants less<int, int> and less<bigint, int> fit, and only the first leaves each literal at its default kind
        final IExpressionFragment first = lastExpression(lessWith("extern variant <bigint, int> -> boolean") + """
                extern func first<T>(_ a: [T], _ p: (T) -> boolean) -> T
                let e = first([1, 4, 2], { x in x < 3 })""");
        assertThat(calleeInBody(((IFunctionCallFragment)first).arguments().get(1)))
                .isEqualTo(comparisonVariant(LESS_FUNCTION, INT));
    }

    @Test
    void parseProgramLiteralsTakeAnotherKindThatAnotherCallNeeds() {
        // big takes only a bigint, so no solution leaves the literals 1, 4, and 2 at their default kind; of the
        // solutions, the one with less<bigint, int> has three literals of another kind, and the one with
        // less<bigint, bigint> has four
        final IExpressionFragment first =
                lastExpression(lessWith("extern variant <bigint, int> -> boolean") + BIGINT_ONLY + """
                let e = first2([1, 4, 2], { x in x < 3 }, { y in big(y) })""");
        final List<IExpressionFragment> arguments = ((IFunctionCallFragment)first).arguments();
        assertThat(key(calleeInBody(arguments.get(1)))).isEqualTo(ImmutableList.of(BIGINT, INT));
        assertThat(key(calleeInBody(arguments.get(2)))).isEqualTo(ImmutableList.of(BIGINT));
    }

    @Test
    void parseProgramLiteralTakesKindThatOuterCallNeeds() {
        // pass<int> would leave 1 at its default kind, but no variant of big then fits; the trial with each literal at
        // its default kind fails, and the search over all solutions takes pass<bigint>
        final IExpressionFragment call = lastExpression(BIGINT_ONLY + "let e = big(pass(1))");
        assertThat(key(callee(call))).isEqualTo(ImmutableList.of(BIGINT));
        assertThat(key(callee(((IFunctionCallFragment)call).arguments().get(0)))).isEqualTo(ImmutableList.of(BIGINT));
    }

    @Test
    void parseProgramCostCountsEachLiteral() {
        // f<bigint, int> makes the two literals of the array bigints, and f<int, bigint> makes only 3 a bigint
        final IExpressionFragment call = lastExpression("""
                overloaded func f<A, B>(_ a: [A], _ b: B) {
                    extern variant <bigint, int> -> int
                    extern variant <int, bigint> -> int
                }
                let e = f([1, 2], 3)""");
        assertThat(key(callee(call))).isEqualTo(ImmutableList.of(INT, BIGINT));
    }

    @Test
    void parseProgramLiteralsKeepTheirOwnDefaultKinds() {
        // the default kind of a literal comes from the literal itself: 3.14 is a double, and the elements stay ints
        final IExpressionFragment first = lastExpression("""
                @infix("<") overloaded func less<A, B>(x: A, y: B) {
                    extern variant <int, double> -> boolean
                    extern variant <double, double> -> boolean
                }
                extern func first<T>(_ a: [T], _ p: (T) -> boolean) -> T
                let e = first([1, 4, 2], { x in x < 3.14 })""");
        assertThat(key(calleeInBody(((IFunctionCallFragment)first).arguments().get(1))))
                .isEqualTo(ImmutableList.of(INT, DOUBLE));
    }

    @Nonnull
    static Stream<Arguments> variantsSelectedByDefaultTypes() {
        final IOverloadedFunctionFragment show = overloaded("show", ImmutableList.of(parameter("x", A)));
        final IOverloadedFunctionFragment pick =
                overloaded("pick", ImmutableList.of(parameter("a", A), parameter("b", B)));
        final IOverloadedFunctionFragment size = overloaded("size", ImmutableList.of(parameter("r", A)));
        final IType pairOfInts = new IRecordType(false, ImmutableList.of(IRecordType.Field.unnamedOf(INT),
                IRecordType.Field.unnamedOf(INT)));
        return Stream.of(
                // two literals, and only the variant <int, int> takes two ints
                Arguments.of(OVERLOADED_LESS + "let e = 1 < 2", call(comparisonVariant(LESS_FUNCTION, INT),
                        ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)))),
                // a floating-point literal is a double, and an integer literal an int
                Arguments.of("""
                        @infix("<") overloaded func less<A, B>(x: A, y: B) {
                            extern variant <double, double> -> boolean
                            extern variant <double, int> -> boolean
                            extern variant <float, float> -> boolean
                        }
                        let e = 1.5 < 2""", call(lessVariant(DOUBLE, INT),
                        ImmutableList.of(new ILiteralFragment(1.5, DOUBLE), new ILiteralFragment(2, INT)))),
                // the inner choice takes its variant by the default types, and that decides the outer choice
                Arguments.of(ADD + """
                        overloaded func show<A>(x: A) {
                            extern variant <int> -> string
                            extern variant <bigint> -> string
                        }
                        let e = show(x: 1 + 2)""", call(variant(show, ImmutableList.of(INT), STRING),
                        ImmutableList.of(call(ADD_INT_INT,
                                ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)))))),
                // null has no default type, but it does not stop the integer literal from deciding
                Arguments.of("""
                        overloaded func pick<A, B>(a: A, b: B) {
                            extern variant <int?, int> -> int
                            extern variant <int?, bigint> -> int
                        }
                        let e = pick(a: null, b: 1)""", call(variant(pick, ImmutableList.of(NULLABLE_INT, INT), INT),
                        ImmutableList.of(new ILiteralFragment(null, NULLABLE_INT), new ILiteralFragment(1, INT)))),
                // a string literal is a string that is not nullable
                Arguments.of("""
                        overloaded func show<A>(x: A) {
                            extern variant <string> -> string
                            extern variant <string?> -> string
                        }
                        let e = show(x: "a")""", call(variant(show, ImmutableList.of(STRING), STRING),
                        ImmutableList.of(new ILiteralFragment("a", STRING)))),
                // a record constructor is its record, not nullable, and its fields are literals too
                Arguments.of("""
                        overloaded func size<A>(r: A) {
                            extern variant <record<int, int>> -> int
                            extern variant <record<int, int>?> -> int
                            extern variant <record<bigint, bigint>> -> int
                        }
                        let e = size(r: (1, 2))""", reference(variant(size, ImmutableList.of(pairOfInts), INT))));
    }

    @ParameterizedTest
    @MethodSource("variantsSelectedByDefaultTypes")
    void parseProgramDefaultTypesOfLiteralsSelectVariant(@Nonnull final String text,
                                                         @Nonnull final IExpressionFragment expected) {
        final IExpressionFragment expression = lastExpression(text);
        if (expected instanceof IFunctionReferenceFragment reference) {
            // only the variant counts here, not how the arguments are written
            assertThat(((IFunctionCallFragment)expression).callee()).isEqualTo(reference);
        } else {
            assertThat(expression).isEqualTo(expected);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // each variant makes the literal of another kind, a bigint or a float, so both have the same cost
            """
            @infix("<") overloaded func less<A, B>(x: A, y: B) {
                extern variant <int, bigint> -> boolean
                extern variant <int, float> -> boolean
            }
            let x = 5
            let e = x < 1""",
            // null has no default kind, so it does not count, and both variants have the same cost
            """
            overloaded func show<A>(x: A) {
                extern variant <int?> -> string
                extern variant <bigint?> -> string
            }
            let e = show(x: null)""",
            // both variants take an int, and only the context could decide between their result types
            """
            overloaded func convert<A, R>(x: A) {
                extern variant <int, double> -> double
                extern variant <int, float> -> float
            }
            let e = convert(x: 1)""",
    })
    void parseProgramDefaultTypesOfLiteralsDoNotSelectVariantFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("more than one variant of the overloaded function fits the call or the "
                        + "reference with the fewest literals whose kind is not their default kind, then the fewest "
                        + "nullable literals, and then the fewest nullability differences, and these variants differ "
                        + "in their shapes, or each of them is nullable where another one is not; type arguments "
                        + "select one");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a variant is in the block of its overloaded function, and the block has one variant at least
            "extern variant <int, int> -> int",
            "overloaded func add<A, B>(a: A, b: B)",
            "overloaded func add<A, B>(a: A, b: B) { }",
            ADD_WITH_ONE_VARIANT + "extern variant <bigint, bigint> -> bigint",
            ADD_WITH_ONE_VARIANT + "func f() -> void {\n    extern variant <bigint, bigint> -> bigint\n}",
            // the overloaded function gives the name and the parameters of each variant
            ADD_BLOCK_START + "    extern variant func add<int, int>(a: int, b: int) -> int\n}",
            ADD_BLOCK_START + "    extern variant <int, int>(a: int, b: int) -> int\n}",
            // an overloaded function has type parameters, and its name is taken in its scope
            "overloaded func add(a: int, b: int) {\n    extern variant <int> -> int\n}",
            ADD_WITH_ONE_VARIANT + "let add = 1",
            ADD_WITH_ONE_VARIANT + "extern func add(a: int, b: int) -> int",
            "extern func add(a: int, b: int) -> int\n" + ADD_WITH_ONE_VARIANT,
            ADD_WITH_ONE_VARIANT + ADD_WITH_ONE_VARIANT,
            // a variant has one concrete type argument for each type parameter, and the type parameters of the
            // overloaded function are not in scope in the block
            ADD_BLOCK_START + "    extern variant <int> -> int\n}",
            ADD_BLOCK_START + "    extern variant <int, void> -> int\n}",
            ADD_BLOCK_START + "    extern variant <A, B> -> int\n}",
            // no two variants have the same key
            ADD_BLOCK_START + "    extern variant <int, int> -> int\n    extern variant <int, int> -> bigint\n}",
            // the body of a variant must have its result type
            ADD_BLOCK_START + "    variant <int, int> -> bigint { return a }\n}",
            // an @infix or @prefix annotation is on a function that is not a variant, with one operator of its kind,
            // and the function has one parameter for each operand
            "@infix(\"+\") extern type range",
            "@infix(\"+\") package p",
            ADD_BLOCK_START + "    @infix(\"+\") extern variant <int, int> -> int\n}",
            "@infix(\"+\") extern func f(x: int) -> int",
            "@infix(\"-\") extern func f(x: int) -> int",
            "@prefix(\"-\") extern func f(x: int, y: int) -> int",
            "@prefix(\"!\") extern func f(x: int, y: int) -> int",
            "@infix(\"!\") extern func f(x: boolean, y: boolean) -> boolean",
            "@prefix(\"+\") extern func f(x: int) -> int",
            "@infix(\"&&\") extern func f(x: boolean, y: boolean) -> boolean",
            "@infix(\"**\") extern func f(x: int, y: int) -> int",
            "@infix(\"+\", \"-\") extern func f(x: int, y: int) -> int",
            "@infix(symbol: \"+\") extern func f(x: int, y: int) -> int",
            "@infix extern func f(x: int, y: int) -> int",
            // the old spelling of @infix is an annotation that FRL-IR keeps but does not read, so + has no function
            "@operator(\"+\") extern func plus(_ x: int, _ y: int) -> int\nlet e = 1 + 2",
            // a scope declares an operator once at most
            "@infix(\"+\") extern func f(x: int, y: int) -> int\n"
                    + "@infix(\"+\") extern func g(x: int, y: int) -> int",
    })
    void parseProgramInvalidOverloadedFunctionOrOperatorFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramVariantKeepsParameterWithoutTypeParameter() {
        // a parameter whose type has no type parameter is the same in every variant
        final List<IStatementFragment> statements = parseProgram("""
                overloaded func round<A>(value: A, digits: int) {
                    extern variant <double> -> double
                    extern variant <float> -> float
                }
                let e: float = round(value: 1.5, digits: 2)""").statements();
        final IOverloadedFunctionBlockFragment block = (IOverloadedFunctionBlockFragment)statements.get(0);
        assertThat(block.function().parameters()).containsExactly(parameter("value", A), parameter("digits", INT));
        final IFunctionFragment toFloat = block.variants().get(1);
        assertThat(toFloat.variant().map(IOverloadedFunctionFragment.Variant::typeArguments))
                .contains(ImmutableList.of(FLOAT));
        assertThat(toFloat.parameters()).containsExactly(parameter("value", FLOAT), parameter("digits", INT));
        assertThat(statements.get(1)).isEqualTo(new ILetFragment("e", call(toFloat,
                ImmutableList.of(new ILiteralFragment(1.5f, FLOAT), new ILiteralFragment(2, INT)))));
    }

    /**
     * Returns the expression of the last statement of a program, which is a let or an expression.
     */
    @Nonnull
    private static IExpressionFragment lastExpression(@Nonnull final String text) {
        final List<IStatementFragment> statements = parseProgram(text).statements();
        final IStatementFragment last = statements.get(statements.size() - 1);
        return last instanceof ILetFragment let ? let.expression() : (IExpressionFragment)last;
    }

    /**
     * Returns {@link #OVERLOADED_LESS} with one more variant at the end of the block of {@code less}.
     *
     * @param variant the declaration of the variant, on one line
     * @return the text of the overloaded function and its variants
     */
    @Nonnull
    private static String lessWith(@Nonnull final String variant) {
        return OVERLOADED_LESS.substring(0, OVERLOADED_LESS.lastIndexOf('}')) + "    " + variant + "\n}\n";
    }

    /**
     * Returns a call of a function that has no type parameters, such as a variant.
     */
    @Nonnull
    private static IFunctionCallFragment call(@Nonnull final IFunctionFragment function,
                                              @Nonnull final List<IExpressionFragment> arguments) {
        return new IFunctionCallFragment(reference(function), arguments);
    }

    /**
     * Returns a reference to a function without type arguments: by its identity for a function that references name
     * by its identity, see {@link IFunctionIdentityFragment#isNamedByIdentity}, and by its fragment otherwise.
     */
    @Nonnull
    private static IFunctionReferenceFragment reference(@Nonnull final IFunctionFragment function) {
        if (IFunctionIdentityFragment.isNamedByIdentity(function)) {
            return new IFunctionReferenceFragment(IFunctionIdentityFragment.of(function), function.typeParameters(),
                    function.parameters(), function.resultType(), ImmutableList.of(), function.type());
        }
        return new IFunctionReferenceFragment(function, ImmutableList.of(), function.type());
    }

    /**
     * Returns the variant of {@code add} for the given key, as {@code extern variant <a, b> -> resultType} in the
     * block of {@code add} declares it.
     */
    @Nonnull
    private static IFunctionDeclarationFragment addVariant(@Nonnull final IType a, @Nonnull final IType b,
                                                           @Nonnull final IType resultType) {
        return new IFunctionDeclarationFragment("add", ImmutableList.of(),
                ImmutableList.of(parameter("a", a), parameter("b", b)), resultType, ImmutableList.of(), null,
                new IOverloadedFunctionFragment.Variant(ADD_FUNCTION, ImmutableList.of(a, b)));
    }

    /**
     * Returns the declaration of a binary operator of ints, {@code @infix(symbol) extern func name(_ x: int,
     * _ y: int) -> resultType}.
     */
    @Nonnull
    private static IFunctionDeclarationFragment binary(@Nonnull final String name, @Nonnull final String symbol,
                                                       @Nonnull final IType resultType) {
        return new IFunctionDeclarationFragment(name, ImmutableList.of(),
                ImmutableList.of(unlabeled("x", INT), unlabeled("y", INT)), resultType,
                ImmutableList.of(infixAnnotation(symbol)), null);
    }

    /**
     * Returns the overloaded function of a comparison,
     * {@code @infix(symbol) overloaded func name<A, B>(x: A, y: B)}.
     */
    @Nonnull
    private static IOverloadedFunctionFragment comparison(@Nonnull final String name, @Nonnull final String symbol) {
        return new IOverloadedFunctionFragment(name, ImmutableList.of(A, B),
                ImmutableList.of(parameter("x", A), parameter("y", B)), ImmutableList.of(infixAnnotation(symbol)));
    }

    /**
     * Returns the variant of a comparison whose two operands have the given type, as
     * {@code extern variant <type, type> -> boolean} in the block of the comparison declares it.
     */
    @Nonnull
    private static IFunctionDeclarationFragment comparisonVariant(@Nonnull final IOverloadedFunctionFragment comparison,
                                                                  @Nonnull final IType type) {
        return new IFunctionDeclarationFragment(comparison.name(), ImmutableList.of(),
                ImmutableList.of(parameter("x", type), parameter("y", type)), BOOLEAN, ImmutableList.of(), null,
                new IOverloadedFunctionFragment.Variant(comparison, ImmutableList.of(type, type)));
    }

    /**
     * Returns the variant of {@code less} with the key {@code <x, y>}, whose parameters {@code x} and {@code y} have
     * the two types of the key.
     */
    @Nonnull
    private static IFunctionDeclarationFragment lessVariant(@Nonnull final IType x, @Nonnull final IType y) {
        return variant(LESS_FUNCTION, ImmutableList.of(x, y), BOOLEAN);
    }

    /**
     * Returns an overloaded function without annotations whose parameters have the type parameters {@code A} and
     * {@code B} as their types, in this order.
     */
    @Nonnull
    private static IOverloadedFunctionFragment overloaded(
            @Nonnull final String name, @Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters) {
        return new IOverloadedFunctionFragment(name, ImmutableList.of(A, B).subList(0, parameters.size()), parameters,
                ImmutableList.of());
    }

    /**
     * Returns the function that a call calls.
     */
    @Nonnull
    private static IFunctionFragment callee(@Nonnull final IExpressionFragment call) {
        return ((IFunctionReferenceFragment)((IFunctionCallFragment)call).callee()).function().orElseThrow();
    }

    /**
     * Returns the function that the call in the body of a closure calls, where the body is a single expression.
     */
    @Nonnull
    private static IFunctionFragment calleeInBody(@Nonnull final IExpressionFragment closure) {
        final IStatementFragment body = ((IClosureFragment)closure).body().statements().get(0);
        return callee(body instanceof IReturnFragment returned
                ? returned.value().orElseThrow()
                : (IExpressionFragment)body);
    }

    /**
     * Returns the key of a variant: its type arguments.
     */
    @Nonnull
    private static List<IType> key(@Nonnull final IFunctionFragment variant) {
        return variant.variant().orElseThrow().typeArguments();
    }

    /**
     * Returns the variant of an overloaded function for a key, as {@code extern variant <key> -> resultType} in the
     * block of the function declares it. Each parameter of the function has one type parameter as its type, in the
     * order of the type parameters, so the variant has the parameters of the function with the types of the key, and
     * the same names and labels.
     */
    @Nonnull
    private static IFunctionDeclarationFragment variant(@Nonnull final IOverloadedFunctionFragment function,
                                                        @Nonnull final List<IType> key,
                                                        @Nonnull final IType resultType) {
        final ImmutableList.Builder<IFunctionDefinitionFragment.Parameter> parameters = ImmutableList.builder();
        for (int i = 0; i < key.size(); i++) {
            final IFunctionDefinitionFragment.Parameter parameter = function.parameters().get(i);
            parameters.add(new IFunctionDefinitionFragment.Parameter(parameter.label().orElse(null), parameter.name(),
                    key.get(i)));
        }
        return new IFunctionDeclarationFragment(function.name(), ImmutableList.of(), parameters.build(), resultType,
                ImmutableList.of(), null, new IOverloadedFunctionFragment.Variant(function, key));
    }

    @Nonnull
    private static IAnnotationFragment infixAnnotation(@Nonnull final String symbol) {
        return new IAnnotationFragment("infix", ImmutableList.of(new IAnnotationFragment.Argument(null, symbol)));
    }

    @Nonnull
    private static IAnnotationFragment prefixAnnotation(@Nonnull final String symbol) {
        return new IAnnotationFragment("prefix", ImmutableList.of(new IAnnotationFragment.Argument(null, symbol)));
    }

    @Nonnull
    private static IFunctionDefinitionFragment.Parameter parameter(@Nonnull final String name,
                                                                   @Nonnull final IType type) {
        return new IFunctionDefinitionFragment.Parameter(name, type);
    }

    @Nonnull
    private static IFunctionDefinitionFragment.Parameter unlabeled(@Nonnull final String name,
                                                                   @Nonnull final IType type) {
        return new IFunctionDefinitionFragment.Parameter(null, name, type);
    }
}
