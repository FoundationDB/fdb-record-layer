/*
 * FrlIrNullableFieldAccessParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFieldAccessFragment;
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
 * Tests for the nullable field access, {@code x?.name} and {@code x?.0}, which reads a field of a nullable record and
 * gives null if the record is null.
 */
class FrlIrNullableFieldAccessParsingTest {
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType NULLABLE_STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, true);

    /**
     * {@code record<count: bigint, name: string?>}, the record that the tests access.
     */
    private static final IRecordType ROW = new IRecordType(false, ImmutableList.of(
            IRecordType.Field.of(BIGINT, "count"), IRecordType.Field.of(NULLABLE_STRING, "name")));

    /**
     * A function {@code find} that gives the record of the tests or null.
     */
    private static final String FIND = "extern func find() -> record<count: bigint, name: string?>?\n";

    @Test
    void parseProgramNullableFieldAccessGivesTypeOfFieldMadeNullable() {
        final List<IStatementFragment> statements = parseProgram(FIND + """
                let a = find()?.count
                let b = find()?.0
                let c = find()?.name""").statements();
        // by name and by ordinal, the access reads the field at the same ordinal; a field that is nullable already
        // keeps its type
        final INullableFieldAccessFragment byName = (INullableFieldAccessFragment)value(statements.get(1));
        assertThat(byName.ordinal()).isZero();
        assertThat(byName.record().type()).isEqualTo(ROW.withNullability(true));
        assertThat(byName.type()).isEqualTo(BIGINT.withNullability(true));
        assertThat(value(statements.get(2))).isEqualTo(byName);
        assertThat(value(statements.get(3)).type()).isEqualTo(NULLABLE_STRING);
    }

    @Test
    void parseProgramNullableFieldAccessChainsWithItsOwnStepEach() {
        final List<IStatementFragment> statements = parseProgram("""
                extern func find() -> record<inner: record<count: bigint>>?
                let a = find()?.0?.0
                let b = find()
                    ?.inner
                    ?.count""").statements();
        // the value of the first step is nullable, so the second step takes ?. too, also at the start of a line
        final INullableFieldAccessFragment chain = (INullableFieldAccessFragment)value(statements.get(1));
        assertThat(chain.type()).isEqualTo(BIGINT.withNullability(true));
        assertThat(chain.record()).isInstanceOf(INullableFieldAccessFragment.class);
        assertThat(value(statements.get(2))).isEqualTo(chain);
    }

    @Test
    void parseProgramNullableFieldAccessInConditionOfIfLet() {
        final List<IStatementFragment> statements = parseProgram(FIND + """
                func f() -> bigint {
                    if let n = find()?.count {
                        return n
                    }
                    return 0
                }""").statements();
        final IIfLetFragment binding =
                (IIfLetFragment)((IFunctionDefinitionFragment)statements.get(1)).body().statements().get(0);
        assertThat(binding.value()).isInstanceOf(INullableFieldAccessFragment.class);
        assertThat(binding.variableType()).isEqualTo(BIGINT);
    }

    @Test
    void parseProgramNullableFieldAccessOfVariable() {
        final List<IStatementFragment> statements =
                parseProgram("func f(r: record<count: bigint, name: string?>?) -> bigint? {\n    return r?.count\n}")
                        .statements();
        assertThat(((IFunctionDefinitionFragment)statements.get(0)).body().statements()).containsExactly(
                new IReturnFragment(new INullableFieldAccessFragment(
                        new IVariableReferenceFragment("r", ROW.withNullability(true)), 0)));
    }

    @Test
    void parseProgramNullableFieldAccessOfConstructedRecordMadeNullable() {
        // the function makes the constructed record nullable, as onEmpty does after a closure that constructs it: the
        // constructor makes a record that is not null, so the access reads a field of that record made nullable
        final List<IStatementFragment> statements = parseProgram("""
                extern func pass<T>(_ x: T) -> T?
                let a = pass((count: 1))?.count""").statements();
        final INullableFieldAccessFragment access = (INullableFieldAccessFragment)value(statements.get(1));
        assertThat(access.record().type()).isEqualTo(new IRecordType(true, ImmutableList.of(IRecordType.Field.of(
                new IPrimitiveType(IPrimitiveType.Kind.INT, false), "count"))));
        assertThat(access.type()).isEqualTo(new IPrimitiveType(IPrimitiveType.Kind.INT, true));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a nullable field access needs a nullable record, and a record that is not nullable takes a field access
            "extern func row() -> record<count: bigint>\nlet a = row()?.count",
            "extern func n() -> int?\nlet a = n()?.count",
            // the record type is known at the access
            "let g = { r in r?.count }",
            // a record constructor without a nullable context makes a record that is not nullable
            "let a = (count: 1, name: \"a\")?.count",
            // the value of the first step is nullable, so a field access cannot follow it without ?.
            FIND + "extern func g() -> record<inner: record<count: bigint>>?\nlet a = g()?.inner.count",
            FIND + "extern func g() -> record<record<bigint>>?\nlet a = g()?.0.0",
            // the access needs a field of the record
            FIND + "let a = find()?.nothing",
            FIND + "let a = find()?.2",
            // ?. is one token, and it gives no dot call
            FIND + "let a = find()? .count",
            FIND + "extern func h(_ r: record<count: bigint, name: string?>) -> int\nlet a = find()?.h()",
    })
    void parseProgramInvalidNullableFieldAccessFails(@Nonnull final String text) {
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
