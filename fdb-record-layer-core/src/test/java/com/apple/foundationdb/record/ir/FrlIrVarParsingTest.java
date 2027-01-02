/*
 * FrlIrVarParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueLoopFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IWhileFragment;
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
 * Tests for vars, assignments, while loops, and the break and the continue without a value, as checking gives them.
 * A var is a variable that an assignment can give a new value. Its rules are tested here: only the body that declares
 * a var can use it, and its type has no function type and no stream type in it.
 */
class FrlIrVarParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType NULLABLE_INT = INT.withNullability(true);

    /**
     * Externs that the programs of the tests call.
     */
    private static final String EXTERNS = """
            extern func plus(_ a: int, _ b: int) -> int
            extern func isPositive(_ x: int) -> boolean
            extern func numbers() -> stream<int>
            """;

    private static final String VAR_OF_ENCLOSING_BODY =
            "a closure, a stream block, or a function cannot use a var of the body around it";
    private static final String LOOP_CONTROL_PLACE = "a break or a continue without a value must be in a while loop, "
            + "a for loop, or the value case of a consume, and not in a function, a closure, or a stream block within "
            + "it";

    @Test
    void parseProgramVarAndAssignment() {
        // a var has the type of its initial value, and an assignment gives it a value of that type
        final List<IStatementFragment> statements = parseProgram("""
                var x = 1
                x = 2
                x""").statements();
        assertThat(statements).containsExactly(
                new IVarFragment("x", INT, new ILiteralFragment(1, INT)),
                new IAssignmentFragment("x", INT, new ILiteralFragment(2, INT)),
                new IVariableReferenceFragment("x", INT));
    }

    @Test
    void parseProgramVarWithStatedTypeKeepsItsType() {
        // the stated type is how null gets a type, and a later assignment can give a value of a subtype of it
        final List<IStatementFragment> statements = parseProgram(EXTERNS + """
                var x: int? = null
                x = plus(1, 2)""").statements();
        final IVarFragment var = (IVarFragment)statements.get(statements.size() - 2);
        assertThat(var.type()).isEqualTo(NULLABLE_INT);
        final IAssignmentFragment assignment = (IAssignmentFragment)statements.get(statements.size() - 1);
        assertThat(assignment.type()).isEqualTo(NULLABLE_INT);
        assertThat(assignment.expression().type()).isEqualTo(INT);
    }

    @Test
    void parseProgramWhileLoopWithBreakAndContinue() {
        final List<IStatementFragment> statements = parseProgram(EXTERNS + """
                var i = 3
                while isPositive(i) {
                    i = plus(i, -1)
                    if isPositive(plus(i, -1)) {
                        continue
                    }
                    break
                }""").statements();
        final IWhileFragment loop = (IWhileFragment)statements.get(statements.size() - 1);
        assertThat(loop.condition()).isInstanceOf(IFunctionCallFragment.class);
        assertThat(loop.body().statements()).hasSize(3);
        assertThat(((IIfFragment)loop.body().statements().get(1)).thenBlock().statements())
                .containsExactly(new IContinueLoopFragment());
        assertThat(loop.body().statements().get(2)).isEqualTo(new IBreakFragment());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a break and a continue belong to the innermost loop: a while loop, a for loop, or the value case of a
            // consume without a state
            "while true { break }",
            "while true { continue }",
            "for x in [1, 2] { if isPositive(x) { continue } else { break } }",
            "let s = stream { consume numbers() { case .value(x): if isPositive(x) { break }; yield x; "
                    + "case .stopped(r): yield break r } }",
            "let s = stream { consume numbers() { case .value(x): if isPositive(x) { continue }; yield x; "
                    + "case .stopped(r): yield break r } }",
            // a loop in a function or a closure is the loop of the break, also with a return in it
            "func f() -> int { var i = 0; while true { i = plus(i, 1); if isPositive(plus(i, -3)) { break } }; "
                    + "return i }",
            "let f = { (n: int) -> int in var total = 0; for x in [n, n] { total = plus(total, x) }; return total }",
            // a closure, a stream block, and a function can have vars of their own
            "let f = { (n: int) -> int in var m = n; m = plus(m, 1); return m }",
            "let s = stream { var last = 0; consume numbers() { case .value(x): last = x; yield last; "
                    + "case .stopped(r): yield break r } }",
            "func g() -> int { var a = 1; a = 2; return a }",
            // a let can read a var, and a closure can use that let
            "var x = 1\nlet y = x\nlet f = { (n: int) -> int in plus(n, y) }",
            // a consume with a break completes normally, so a statement can follow it
            "let s = stream { consume numbers() { case .value(x): break; case .end: yield break; "
                    + "case .stopped(r): yield break r }; yield 1 }",
    })
    void parseProgramValidVarsAndLoops(@Nonnull final String text) {
        assertThat(parseProgram(EXTERNS + text).statements()).isNotEmpty();
    }

    @Nonnull
    static Stream<Arguments> invalidPrograms() {
        return Stream.of(
                // only a var can get a new value
                Arguments.of("let x = 1\nx = 2", "only the variable of a var can get a new value"),
                Arguments.of("y = 2", "unknown name"),
                Arguments.of("func f() -> int { return 1 }\nf = 2", "only the variable of a var can get a new value"),
                // the value has the type of the variable or a subtype of it
                Arguments.of("var x = 1\nx = \"a\"",
                        "the value of an assignment must be of the type of its variable or of a subtype of it"),
                Arguments.of("var x = 1\nx = null",
                        "the value of an assignment must be of the type of its variable or of a subtype of it"),
                // a closure, a stream block, or a function cannot use a var of the body around it
                Arguments.of("var x = 1\nlet f = { (n: int) -> int in plus(n, x) }", VAR_OF_ENCLOSING_BODY),
                Arguments.of("var x = 1\nlet f = { (n: int) -> int in x = n; return n }", VAR_OF_ENCLOSING_BODY),
                Arguments.of("var x = 1\nlet s = stream { yield x }", VAR_OF_ENCLOSING_BODY),
                Arguments.of("var x = 1\nfunc f() -> int { return x }", VAR_OF_ENCLOSING_BODY),
                Arguments.of("let s = stream { var x = 1; let t = stream { yield x }; yield 1 }",
                        VAR_OF_ENCLOSING_BODY),
                // the type of a var has no function type and no stream type in it
                Arguments.of("var f = { (n: int) -> int in n }",
                        "the type of a var cannot be or hold a function type or a stream type, since a continuation "
                                + "holds the value of the var"),
                Arguments.of("var s = numbers()",
                        "the type of a var cannot be or hold a function type or a stream type, since a continuation "
                                + "holds the value of the var"),
                Arguments.of("var fs = [{ (n: int) -> int in n }]",
                        "the type of a var cannot be or hold a function type or a stream type, since a continuation "
                                + "holds the value of the var"),
                // a break and a continue without a value are in a loop, and not in a body inside the loop
                Arguments.of("break", LOOP_CONTROL_PLACE),
                Arguments.of("continue", LOOP_CONTROL_PLACE),
                Arguments.of("func f() -> void { break }", LOOP_CONTROL_PLACE),
                Arguments.of("while true { let f = { (n: int) -> int in break } }", LOOP_CONTROL_PLACE),
                Arguments.of("while true { let s = stream { continue } }", LOOP_CONTROL_PLACE),
                Arguments.of("let s = stream { consume numbers() { case .value(x): yield x; case .end: break; "
                        + "case .stopped(r): yield break r } }", LOOP_CONTROL_PLACE),
                Arguments.of("let s = stream { consume numbers() { case .value(x): yield x; "
                        + "case .stopped(r): continue } }", LOOP_CONTROL_PLACE),
                // the value case of a consume with a state needs the next state, and a loop has no state
                Arguments.of("let s = stream { consume numbers() with n = 0 { case .value(x): continue; "
                        + "case .stopped(r): yield break r } }",
                        "a continue in the value case of a consume with a state needs a value, the next state"),
                Arguments.of("let s = stream { consume numbers() with n = 0 { case .value(x): "
                        + "while true { continue x }; continue n; case .stopped(r): yield break r } }",
                        "a continue with a value must be in the value case of a consume with a state, and not in a "
                                + "for loop, a while loop, a function, a closure, or a stream block within it"),
                // no statement can follow a break or a continue
                Arguments.of("while true { break; let x = 1 }",
                        "no statement can follow a statement that does not complete normally, such as a return"),
                Arguments.of("while true { continue; let x = 1 }",
                        "no statement can follow a statement that does not complete normally, such as a return"),
                // the condition of a while loop is a boolean that is not nullable
                Arguments.of("while 1 { }", "the condition of a while loop must be a boolean"));
    }

    @ParameterizedTest
    @MethodSource("invalidPrograms")
    void parseProgramInvalidVarsAndLoopsFail(@Nonnull final String text, @Nonnull final String message) {
        assertThatThrownBy(() -> parseProgram(EXTERNS + text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    @ParameterizedTest
    @ValueSource(strings = {"let var = 1", "let while = 1", "func var() -> void { }", "extern func while() -> void"})
    void parseProgramVarAndWhileAreKeywords(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }
}
