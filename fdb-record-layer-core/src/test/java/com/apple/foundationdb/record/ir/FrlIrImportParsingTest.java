/*
 * FrlIrImportParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExternType;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IImportFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IOperatorBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOperatorFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeDeclarationFragment;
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
 * Tests for parsing the imports of FRL-IR programs, which make the members of an operator available by their simple
 * names, and the fragments that {@link FrlIrFragmentVisitor} builds from them. The operators themselves are tested in
 * {@link FrlIrOperatorParsingTest}.
 */
class FrlIrImportParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IPackageStatementFragment APPLE =
            new IPackageStatementFragment(ImmutableList.of("com", "apple"), ImmutableList.of());
    private static final IOperatorFragment SCAN_OPERATOR = new IOperatorFragment("scan", ImmutableList.of(), APPLE);

    /**
     * An operator in {@code package com.apple} with a type and a function of the same name, another function, and a
     * function with a symbolic operator. The next statement of a program that starts with it has the index 2.
     */
    private static final String SCAN = """
            package com.apple
            operator scan {
                extern type range
                extern func range(low: int, high: int) -> range
                extern func count(r: range) -> int
                @infix("+") extern func plus(_ a: range, _ b: range) -> range
            }
            """;

    @Test
    void parseProgramImportOfMemberBringsTypeAndFunctionOfName() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                import com.apple.scan.range
                extern func first(r: range) -> range
                let r = range(low: 1, high: 2)""").statements();
        final IExternType range = rangeType(statements);
        assertThat(statements.get(2)).isEqualTo(new IImportFragment(SCAN_OPERATOR, "range", false, null));
        // the simple name is the type in a type, and the function in an expression
        assertThat(((IFunctionFragment)statements.get(3)).type())
                .isEqualTo(new IFunctionType(false, ImmutableList.of(range), range));
        assertThat(statements.get(4)).isEqualTo(new IAssignmentFragment("r", rangeCall(statements)));
    }

    @Test
    void parseProgramImportCanRenameMember() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                import com.apple.scan.range as interval
                extern func first(r: interval) -> interval
                let r = interval(low: 1, high: 2)""").statements();
        final IExternType range = rangeType(statements);
        assertThat(statements.get(2)).isEqualTo(new IImportFragment(SCAN_OPERATOR, "range", false, "interval"));
        // the other name names the same members
        assertThat(((IFunctionFragment)statements.get(3)).type())
                .isEqualTo(new IFunctionType(false, ImmutableList.of(range), range));
        assertThat(statements.get(4)).isEqualTo(new IAssignmentFragment("r", rangeCall(statements)));
    }

    @Test
    void parseProgramImportCanBreakLineAfterAs() {
        // the statement cannot end after as, so a line break can follow it; in backticks, as is a name
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                import com.apple.scan.range as
                    `as`
                let r = `as`(low: 1, high: 2)""").statements();
        assertThat(statements.get(2)).isEqualTo(new IImportFragment(SCAN_OPERATOR, "range", false, "as"));
        assertThat(statements.get(3)).isEqualTo(new IAssignmentFragment("r", rangeCall(statements)));
    }

    @Test
    void parseProgramImportOfAllMembersTakesMembersAtImport() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                import com.apple.scan.*
                extern func scan.later() -> int
                let n = count(r: range(low: 1, high: 2))
                let m = scan.later()""").statements();
        assertThat(statements.get(2)).isEqualTo(new IImportFragment(SCAN_OPERATOR, null, true, null));
        assertThat(statements.get(4)).isEqualTo(new IAssignmentFragment("n",
                call(member(statements, "count"), ImmutableList.of(rangeCall(statements)))));
        // a member that the operator gets after the import has only its qualified name
        assertThat(statements.get(5)).isEqualTo(new IAssignmentFragment("m",
                call((IFunctionFragment)statements.get(3), ImmutableList.of())));
    }

    @Test
    void parseProgramImportOfFunctionBringsItsSymbolicOperator() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                import com.apple.scan.plus as add
                let r = scan.range(low: 1, high: 2) + add(scan.range(low: 3, high: 4), scan.range(low: 5, high: 6))""")
                .statements();
        final IFunctionFragment range = member(statements, "range");
        final IFunctionFragment plus = member(statements, "plus");
        // the symbolic operator keeps its symbol, also if the function has another name
        assertThat(statements.get(3)).isEqualTo(new IAssignmentFragment("r", call(plus, ImmutableList.of(
                call(range, ImmutableList.of(literal(1), literal(2))),
                call(plus, ImmutableList.of(call(range, ImmutableList.of(literal(3), literal(4))),
                        call(range, ImmutableList.of(literal(5), literal(6)))))))));
    }

    @Test
    void parseProgramImportOfOperatorGivesItAnotherName() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                import com.apple.scan
                import com.apple.scan as s
                extern func first(r: s.range) -> scan.range
                let n = s.count(r: s.range(low: 1, high: 2))""").statements();
        final IExternType range = rangeType(statements);
        // the operator is in scope by its own name already, so the first import changes nothing
        assertThat(statements.subList(2, 4)).containsExactly(new IImportFragment(SCAN_OPERATOR, null, false, null),
                new IImportFragment(SCAN_OPERATOR, null, false, "s"));
        assertThat(((IFunctionFragment)statements.get(4)).type())
                .isEqualTo(new IFunctionType(false, ImmutableList.of(range), range));
        assertThat(statements.get(5)).isEqualTo(new IAssignmentFragment("n",
                call(member(statements, "count"), ImmutableList.of(rangeCall(statements)))));
    }

    @Test
    void parseProgramImportWithoutPackageNamesOperatorFirst() {
        final List<IStatementFragment> statements = parseProgram("""
                operator math {
                    @infix("+") extern func plus(_ a: int, _ b: int) -> int
                }
                import math.plus
                let e = 1 + 2""").statements();
        final IOperatorBlockFragment math = (IOperatorBlockFragment)statements.get(0);
        assertThat(statements.get(1)).isEqualTo(new IImportFragment(math.operator(), "plus", false, null));
        assertThat(statements.get(2)).isEqualTo(new IAssignmentFragment("e",
                call((IFunctionFragment)math.members().get(0), ImmutableList.of(literal(1), literal(2)))));
    }

    @Test
    void parseProgramOperatorBlockSeesImportsBeforeIt() {
        final List<IStatementFragment> statements = parseProgram("""
                operator a {
                    extern type range
                }
                import a.range
                operator b {
                    extern func f(r: range)
                }""").statements();
        final IExternType range = new IExternType(
                (ITypeDeclarationFragment)((IOperatorBlockFragment)statements.get(0)).members().get(0), false);
        final IFunctionFragment f = (IFunctionFragment)((IOperatorBlockFragment)statements.get(2)).members().get(0);
        assertThat(f.parameters().get(0).type()).isEqualTo(range);
    }

    @Test
    void parseProgramImportedOverloadedFunctionSeesLaterVariants() {
        final List<IStatementFragment> statements = parseProgram("""
                operator math {
                    overloaded func add<A, B>(a: A, b: B)
                }
                import math.add
                extern variant func math.add<int, int>(a: int, b: int) -> int
                let e = add(a: 1, b: 2)""").statements();
        // the import holds the overloaded function itself, so a call through it sees the variant that the operator
        // gets after the import
        assertThat(statements.get(3)).isEqualTo(new IAssignmentFragment("e",
                call((IFunctionFragment)statements.get(2), ImmutableList.of(literal(1), literal(2)))));
    }

    @Test
    void parseProgramNestedScopeCanHideImportedName() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                import com.apple.scan.count
                func f() -> int {
                    let count = 1
                    return count
                }""").statements();
        assertThat(((IFunctionDefinitionFragment)statements.get(3)).body().statements().get(1))
                .isEqualTo(new IReturnFragment(new IVariableReferenceFragment("count", INT)));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // an import is a statement of a program
            SCAN + "func f() {\n    import com.apple.scan.range\n}",
            SCAN + "let e = { import com.apple.scan.range }",
            SCAN + "operator other {\n    import com.apple.scan.range\n}",
            // an import names an operator that the program declares before it, by its fully qualified name
            SCAN + "import scan.range",
            SCAN + "import com.apple.other.range",
            SCAN + "import com.apple",
            SCAN + "import com.apple.scan.range.low",
            SCAN + "import com.apple.scan.nothing",
            SCAN + "import com.apple.scan.*.range",
            "import scan.range\noperator scan {\n    extern type range\n}",
            "package com.apple\nimport com.apple.scan.range\noperator scan {\n    extern type range\n}",
            // an import gives another name with as, and an import of every member cannot
            SCAN + "import com.apple.scan.range is interval",
            SCAN + "import com.apple.scan.* as s",
            SCAN + "import com.apple.scan.range as",
            // an imported name is in scope from the next statement on, and only by the name that the import gives it
            SCAN + "extern func f(r: range)\nimport com.apple.scan.range",
            SCAN + "import com.apple.scan.range as interval\nlet r = range(low: 1, high: 2)",
            SCAN + "import com.apple.scan.range\nlet n = count(r: range(low: 1, high: 2))",
            // an import of every member takes the members at the import
            SCAN + "import com.apple.scan.*\nextern func scan.later() -> int\nlet n = later()",
            // a block before an import does not see what it imports
            "operator a {\n    extern type range\n}\noperator b {\n    extern func f(r: range)\n}\nimport a.range",
            // an imported name is a name of the top level, so it clashes with a declaration of the name, before or
            // after it, with another import of the name, and with an operator of the name
            SCAN + "extern type range\nimport com.apple.scan.range",
            SCAN + "func range() { }\nimport com.apple.scan.range",
            SCAN + "import com.apple.scan.range\nlet range = 1",
            SCAN + "import com.apple.scan.range\nimport com.apple.scan.range",
            SCAN + "extern func count()\nimport com.apple.scan.*",
            SCAN + "operator count { }\nimport com.apple.scan.count",
            SCAN + "import com.apple.scan.count\noperator count { }",
            "operator scan {\n    extern func scan()\n}\nimport scan.scan",
            // two imports of the same symbolic operator clash, also under other names
            "operator a {\n    @infix(\"+\") extern func plus(_ x: int, _ y: int) -> int\n}\n"
                    + "operator b {\n    @infix(\"+\") extern func add(_ x: int, _ y: int) -> int\n}\n"
                    + "import a.plus\nimport b.add as other",
            // the other name of an operator names it in a qualified name, but not after the name of the package, and
            // not in a declaration
            SCAN + "import com.apple.scan as s\nlet r = com.apple.s.range(low: 1, high: 2)",
            SCAN + "import com.apple.scan as s\nextern func f(r: com.apple.s.range)",
            SCAN + "import com.apple.scan as s\nextern func s.later() -> int",
            SCAN + "import com.apple.scan as s\noperator s",
            SCAN + "import com.apple.scan as s\nlet s = 1",
            SCAN + "let s = 1\nimport com.apple.scan as s",
            // a variant is a member of the operator of its overloaded function, also of an imported one
            "operator math {\n    overloaded func add<A, B>(a: A, b: B)\n}\nimport math.add\n"
                    + "extern variant func add<int, int>(a: int, b: int) -> int",
            // import and as are keywords
            "let import = 1",
            "let as = 1",
            "extern func f(as: int)",
            // a line break cannot be part of the name of an import, and as stays on the line of the name
            SCAN + "import com.apple\n.scan.range",
            SCAN + "import com.apple.scan.range\nas interval",
    })
    void parseProgramInvalidImportFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Returns the type {@code range} of the operator {@code scan} of a program that starts with {@link #SCAN}.
     */
    @Nonnull
    private static IExternType rangeType(@Nonnull final List<IStatementFragment> statements) {
        return new IExternType(
                (ITypeDeclarationFragment)((IOperatorBlockFragment)statements.get(1)).members().get(0), false);
    }

    /**
     * Returns the call {@code range(low: 1, high: 2)} of the function {@code range} of the operator {@code scan} of a
     * program that starts with {@link #SCAN}.
     */
    @Nonnull
    private static IFunctionCallFragment rangeCall(@Nonnull final List<IStatementFragment> statements) {
        return call(member(statements, "range"), ImmutableList.of(literal(1), literal(2)));
    }

    /**
     * Returns the function of the given name in the first operator block of a program.
     */
    @Nonnull
    private static IFunctionFragment member(@Nonnull final List<IStatementFragment> statements,
                                            @Nonnull final String name) {
        return statements.stream()
                .filter(IOperatorBlockFragment.class::isInstance)
                .map(IOperatorBlockFragment.class::cast)
                .findFirst()
                .orElseThrow()
                .members()
                .stream()
                .filter(member -> member instanceof IFunctionFragment function && function.name().equals(name))
                .map(IFunctionFragment.class::cast)
                .findFirst()
                .orElseThrow();
    }

    /**
     * Returns a call of a function that has no type parameters.
     */
    @Nonnull
    private static IFunctionCallFragment call(@Nonnull final IFunctionFragment function,
                                              @Nonnull final List<IExpressionFragment> arguments) {
        return new IFunctionCallFragment(new IFunctionReferenceFragment(function, ImmutableList.of(), function.type()),
                arguments);
    }

    @Nonnull
    private static ILiteralFragment literal(final int value) {
        return new ILiteralFragment(value, INT);
    }
}
