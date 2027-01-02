/*
 * FrlIrSubscriptParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.ISubscriptFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the subscript, {@code xs[i]}, which reads the element at a position of an array.
 */
class FrlIrSubscriptParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType INTS = new IArrayType(false, INT);

    @Test
    void parseProgramSubscriptHasElementTypeOfArray() {
        final List<IStatementFragment> statements = parseProgram("""
                extern func xs() -> [int]
                extern func entries() -> [int?]
                extern func xss() -> [[int]]
                let a = xs()[0]
                let b = entries()[1]
                let c = xss()[0][1]""").statements();
        final ISubscriptFragment a = (ISubscriptFragment)value(statements.get(3));
        assertThat(a.index()).isEqualTo(new ILiteralFragment(0, INT));
        assertThat(a.type()).isEqualTo(INT);
        // the subscript of an array of a nullable type is nullable, and a subscript of a subscript reads a nested array
        assertThat(value(statements.get(4)).type()).isEqualTo(INT.withNullability(true));
        final ISubscriptFragment c = (ISubscriptFragment)value(statements.get(5));
        assertThat(c.type()).isEqualTo(INT);
        assertThat(c.array()).isInstanceOf(ISubscriptFragment.class);
    }

    @Test
    void parseProgramSubscriptWithIndexOfVariable() {
        final List<IStatementFragment> statements = parseProgram("""
                func f(xs: [int], i: int) -> int {
                    return xs[i]
                }""").statements();
        assertThat(((IFunctionDefinitionFragment)statements.get(0)).body().statements()).containsExactly(
                new IReturnFragment(new ISubscriptFragment(new IVariableReferenceFragment("xs", INTS),
                        new IVariableReferenceFragment("i", INT))));
    }

    @Test
    void parseProgramSubscriptGivesContextToArray() {
        // the context of the subscript is the element type of the array, which gives the elements of an array
        // constructor their type, and an array whose type is not known yet becomes an array of that type
        final List<IStatementFragment> statements = parseProgram("""
                extern func h(_ x: bigint) -> void
                let a: bigint = [1, 2][0]
                let g = { xs in h(xs[0]) }""").statements();
        final ISubscriptFragment a = (ISubscriptFragment)value(statements.get(1));
        assertThat(((IArrayConstructorFragment)a.array()).elements())
                .containsExactly(new ILiteralFragment(1L, BIGINT), new ILiteralFragment(2L, BIGINT));
        final IClosureFragment g = (IClosureFragment)value(statements.get(2));
        assertThat(g.parameters().get(0).type()).isEqualTo(new IArrayType(false, BIGINT));
    }

    @Test
    void parseProgramSubscriptInConditionsAndIfLet() {
        final List<IStatementFragment> statements = parseProgram("""
                func f(flags: [boolean], xss: [[int]], entries: [int?]) -> int {
                    if flags[0] {
                    }
                    for x in xss[0] {
                    }
                    if let e = entries[0] {
                        return e
                    }
                    return 0
                }""").statements();
        final List<IStatementFragment> body = ((IFunctionDefinitionFragment)statements.get(0)).body().statements();
        assertThat(((IIfFragment)body.get(0)).condition()).isInstanceOf(ISubscriptFragment.class);
        assertThat(((IForFragment)body.get(1)).sequence()).isInstanceOf(ISubscriptFragment.class);
        assertThat(((IIfLetFragment)body.get(2)).variableType()).isEqualTo(INT);
    }

    @Test
    void parseProgramBracketOnNextLineStartsArrayConstructor() {
        // a line that starts with [ starts an array constructor, so the [ of a subscript stays on the line of the array
        final List<IStatementFragment> statements = parseProgram("let xs = [1]\nlet a = xs\n[0]").statements();
        assertThat(value(statements.get(1))).isEqualTo(new IVariableReferenceFragment("xs", INTS));
        assertThat(statements.get(2)).isInstanceOf(IArrayConstructorFragment.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a subscript reads an array that is not nullable
            "let a = 1\nlet b = a[0]",
            "extern func n() -> [int]?\nlet a = n()[0]",
            // its index is an int
            "let xs = [1, 2]\nlet a = xs[\"a\"]",
            "let xs = [1, 2]\nlet b: bigint = 0\nlet a = xs[b]",
            "let xs = [1, 2]\nlet i: int? = 0\nlet a = xs[i]",
            // a subscript has one index
            "let xs = [1, 2]\nlet a = xs[]",
            "let xs = [1, 2]\nlet a = xs[0, 1]",
            // its type is the element type of the array
            "let xs = [1, 2]\nlet a: string = xs[0]",
    })
    void parseProgramInvalidSubscriptFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Returns the value of a let.
     */
    @Nonnull
    private static IExpressionFragment value(@Nonnull final IStatementFragment let) {
        return ((ILetFragment)let).expression();
    }
}
