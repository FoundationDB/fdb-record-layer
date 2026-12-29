/*
 * FrlIrIfLetParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the optional binding, {@code if let x = e { … } else { … }}, which gives the then block the value of a
 * nullable expression with the type without the nullability.
 */
class FrlIrIfLetParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType NULLABLE_INT = INT.withNullability(true);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);

    @Test
    void parseProgramIfLetBindsValueWithoutNullability() {
        final List<IStatementFragment> statements = parseProgram("""
                extern func find() -> record<id: bigint, name: string?>?
                extern func use(_ id: bigint) -> void
                func f() -> void {
                    if let r = find() {
                        use(r.id)
                    }
                }""").statements();
        final IIfLetFragment binding = (IIfLetFragment)body(statements.get(2)).get(0);
        final IRecordType row = new IRecordType(false, ImmutableList.of(IRecordType.Field.of(BIGINT, "id"),
                IRecordType.Field.of(new IPrimitiveType(IPrimitiveType.Kind.STRING, true), "name")));
        // the variable is the record that is not nullable, so the then block can access its field
        assertThat(binding.variable()).isEqualTo("r");
        assertThat(binding.value().type()).isEqualTo(row.withNullability(true));
        assertThat(binding.variableType()).isEqualTo(row);
        assertThat(((IFunctionCallFragment)binding.thenBlock().statements().get(0)).arguments())
                .containsExactly(new IFieldAccessFragment(new IVariableReferenceFragment("r", row), 0));
        assertThat(binding.elseBlock()).isEmpty();
    }

    @Test
    void parseProgramIfLetWithElseIfLetAndElse() {
        final List<IStatementFragment> statements = parseProgram("""
                func f(a: int?, b: int?) -> int {
                    if let x = a {
                        return x
                    } else if let y = b {
                        return y
                    } else {
                        return 0
                    }
                }""").statements();
        // every path returns, so the body of the function does not complete normally
        assertThat(body(statements.get(0))).containsExactly(new IIfLetFragment("x",
                new IVariableReferenceFragment("a", NULLABLE_INT),
                block(new IReturnFragment(new IVariableReferenceFragment("x", INT))),
                block(new IIfLetFragment("y", new IVariableReferenceFragment("b", NULLABLE_INT),
                        block(new IReturnFragment(new IVariableReferenceFragment("y", INT))),
                        block(new IReturnFragment(new ILiteralFragment(0, INT)))))));
    }

    @Test
    void parseProgramIfLetVariableCanHideValue() {
        // as in Swift, the variable can have the name of the value, which it hides in the then block
        final List<IStatementFragment> statements = parseProgram("""
                extern func h(_ x: int) -> void
                func f(a: int?) -> void {
                    if let a = a {
                        h(a)
                    }
                }""").statements();
        final IIfLetFragment binding = (IIfLetFragment)body(statements.get(1)).get(0);
        assertThat(((IFunctionCallFragment)binding.thenBlock().statements().get(0)).arguments())
                .containsExactly(new IVariableReferenceFragment("a", INT));
    }

    @Test
    void parseProgramIfLetInClosureJoinsInferenceOfClosure() {
        // in a closure, the variable has a term of the inference of the closure, so the call in the then block decides
        // the type of the parameter of the closure
        final List<IStatementFragment> statements = parseProgram("""
                extern func h(_ x: bigint) -> void
                let g = { a in if let x = a { h(x) } }""").statements();
        final IClosureFragment closure = (IClosureFragment)((ILetFragment)statements.get(1)).expression();
        assertThat(closure.parameters().get(0).type()).isEqualTo(BIGINT.withNullability(true));
        assertThat(((IIfLetFragment)closure.body().statements().get(0)).variableType()).isEqualTo(BIGINT);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the value of an if let has a nullable type of its own, which a literal and a constructor do not have
            "func f() -> void {\n    if let x = 5 { }\n}",
            "func f() -> void {\n    if let x = null { }\n}",
            "func f() -> void {\n    if let x = (a: 1, b: 2) { }\n}",
            "func f(a: int) -> void {\n    if let x = a { }\n}",
            // the variable is only in the then block
            "extern func h(_ x: int) -> void\nfunc f(a: int?) -> void {\n    if let x = a { } else { h(x) }\n}",
            "extern func h(_ x: int) -> void\nfunc f(a: int?) -> void {\n    if let x = a { }\n    h(x)\n}",
            // an if let has a name, no type for it, a value, and a block
            "func f(a: int?) -> void {\n    if let x: int = a { }\n}",
            "func f(a: int?) -> void {\n    if let = a { }\n}",
            "func f(a: int?) -> void {\n    if let x = a\n}",
            "func f(a: int?) -> void {\n    if let x { }\n}",
    })
    void parseProgramInvalidIfLetFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Returns the statements of the body of a function definition.
     */
    @Nonnull
    private static List<IStatementFragment> body(@Nonnull final IStatementFragment function) {
        return ((IFunctionDefinitionFragment)function).body().statements();
    }

    /**
     * Returns a block of one statement.
     */
    @Nonnull
    private static IBlockFragment block(@Nonnull final IStatementFragment statement) {
        return new ICheckedBlockFragment(ImmutableList.of(statement));
    }
}
