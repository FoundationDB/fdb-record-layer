/*
 * FrlIrNameAfterDotParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExternType;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.ITypeDeclarationFragment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the names after a dot, which can be keywords without backticks, as in Swift: the parts of a qualified
 * name after the first, the names of field accesses and dot calls, enum values, and the cases of a switch.
 */
class FrlIrNameAfterDotParsingTest {

    @Test
    void parseProgramPackageNameHasKeywordsAfterDots() {
        final List<IStatementFragment> statements =
                parseProgram("package com.apple.foundationdb.record.in").statements();
        assertThat(((IPackageStatementFragment)statements.get(0)).name())
                .containsExactly("com", "apple", "foundationdb", "record", "in");
    }

    @Test
    void parseProgramMemberWithKeywordNameIsNamedAfterDots() {
        final List<IStatementFragment> statements = parseProgram("""
                package com.record
                module scan {
                    extern func `default`() -> int
                }
                let a = scan.default()
                let b = com.record.scan.default()
                import com.record.scan.default
                let c = `default`()""").statements();
        final IFunctionFragment function =
                (IFunctionFragment)((IModuleBlockFragment)statements.get(1)).members().get(0);
        assertThat(function.name()).isEqualTo("default");
        // the name of the member after the module, after the package and the module, and after an import of it
        assertThat(calledFunction(statements.get(2))).isEqualTo(function);
        assertThat(calledFunction(statements.get(3))).isEqualTo(function);
        assertThat(calledFunction(statements.get(5))).isEqualTo(function);
    }

    @Test
    void parseProgramQualifiedTypeHasKeywordMemberName() {
        final List<IStatementFragment> statements = parseProgram("""
                module scan {
                    extern type `record`
                }
                extern func f(r: scan.record) -> scan.record""").statements();
        final IExternType record = new IExternType(
                (ITypeDeclarationFragment)((IModuleBlockFragment)statements.get(0)).members().get(0), false);
        final IFunctionDeclarationFragment f = (IFunctionDeclarationFragment)statements.get(1);
        assertThat(f.parameters().get(0).type()).isEqualTo(record);
        assertThat(f.resultType()).isEqualTo(record);
    }

    @Test
    void parseProgramFieldAccessAndDotCallHaveKeywordNames() {
        final List<IStatementFragment> statements = parseProgram("""
                extern func `in`(_ x: int, _ y: int) -> boolean
                let r = (other: 1, `default`: 2)
                let a = r.default
                let x = 1
                let b = x.in(2)""").statements();
        assertThat(((IFieldAccessFragment)value(statements.get(2))).ordinal()).isEqualTo(1);
        assertThat(calledFunction(statements.get(4))).isEqualTo(statements.get(0));
    }

    @Test
    void parseProgramConditionHasKeywordNamesAfterDots() {
        final List<IStatementFragment> statements = parseProgram("""
                extern func `in`(_ x: int, _ y: int) -> boolean
                func f(r: record<`for`: [int]>, x: int) -> void {
                    for t in r.for {
                    }
                    if x.in(2) {
                    }
                }""").statements();
        final List<IStatementFragment> body = ((IFunctionDefinitionFragment)statements.get(1)).body().statements();
        assertThat(((IFieldAccessFragment)((IForFragment)body.get(0)).sequence()).ordinal()).isEqualTo(0);
        assertThat(((IFunctionReferenceFragment)((IFunctionCallFragment)((IIfFragment)body.get(1)).condition())
                .callee()).function().orElseThrow()).isEqualTo(statements.get(0));
    }

    @Test
    void parseProgramEnumValueAndSwitchCaseHaveKeywordNames() {
        final List<IStatementFragment> statements = parseProgram("""
                typealias choice = enum<`default` = 0, `in` = 1>
                func f(c: choice) -> int {
                    switch c {
                    case .default: return 0
                    case .in: return 1
                    }
                }
                let d: choice = .default""").statements();
        assertThat(((ILiteralFragment)value(statements.get(2))).value()).isEqualTo(new IEnumType.Value("default", 0));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the first part of a qualified name is not after a dot
            "package record.apple",
            "let x = record.f()",
            // the names of declarations, variables, parameters, labels, and aliases are not after a dot
            "extern func default() -> int",
            "module default",
            "let in = 1",
            "func f(default: int) -> void { }",
            "let r = (default: 1)",
            "module scan {\n    extern func f() -> void\n}\nimport scan.f as default",
            // a keyword after a dot is a name, so it names a member, a field, or an enum value like any other name
            "module scan {\n    extern func f() -> void\n}\nlet x = scan.default()",
            "let r = (a: 1)\nlet x = r.default",
    })
    void parseProgramKeywordThatIsNotNameAfterDotFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Returns the value of a let.
     */
    @Nonnull
    private static IExpressionFragment value(@Nonnull final IStatementFragment let) {
        return ((ILetFragment)let).expression();
    }

    /**
     * Returns the function that the value of a let calls.
     */
    @Nonnull
    private static IFunctionFragment calledFunction(@Nonnull final IStatementFragment let) {
        return ((IFunctionReferenceFragment)((IFunctionCallFragment)value(let)).callee()).function().orElseThrow();
    }
}
