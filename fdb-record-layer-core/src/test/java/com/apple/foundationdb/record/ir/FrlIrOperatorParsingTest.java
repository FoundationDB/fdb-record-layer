/*
 * FrlIrOperatorParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExternType;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IOperatorBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOperatorFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeAliasFragment;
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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for parsing the operators of FRL-IR programs: operators with and without a block, the declarations of members
 * by qualified names, and the qualified names of types, and the fragments that {@link FrlIrFragmentVisitor} builds from
 * them. The symbolic operators, such as {@code +}, are tested in {@link FrlIrSymbolicOperatorParsingTest}.
 */
class FrlIrOperatorParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType VOID = new IPrimitiveType(IPrimitiveType.Kind.VOID, false);
    private static final IGenericType T = new IGenericType("T", false);
    private static final IPackageStatementFragment APPLE =
            new IPackageStatementFragment(ImmutableList.of("com", "apple"), ImmutableList.of());

    /**
     * The members of the operator {@code scan} in {@code package com.apple}, one of each kind, as a block of the
     * operator states them. {@link #QUALIFIED_MEMBERS} states the same members with qualified names.
     */
    private static final String BLOCK_MEMBERS = """
            package com.apple
            operator scan {
                extern type range
                typealias key = record<id: bigint>
                extern func everything() -> range
                func count(r: range) -> bigint { 42 }
                overloaded func id<T>(x: T)
                extern variant func id<int>(x: int) -> int
                variant func id<bigint>(x: bigint) -> bigint { x }
            }""";

    /**
     * The members of {@link #BLOCK_MEMBERS}, declared by qualified names. A declaration is in the scope of its
     * operator, so it names the members before it by their simple names, as in the block.
     */
    private static final String QUALIFIED_MEMBERS = """
            package com.apple
            extern type scan.range
            typealias scan.key = record<id: bigint>
            extern func scan.everything() -> range
            func scan.count(r: range) -> bigint { 42 }
            overloaded func scan.id<T>(x: T)
            extern variant func scan.id<int>(x: int) -> int
            variant func scan.id<bigint>(x: bigint) -> bigint { x }""";

    /**
     * An operator with functions, whose qualified names the tests of expressions use, in {@code package com.apple}.
     * The next statement of a program that starts with it has the index 2.
     */
    private static final String SCAN = """
            package com.apple
            operator scan {
                extern type range
                extern func range(low: int, high: int) -> range
                extern func count(r: range) -> bigint
                extern func everything() -> range
                extern func id<T>(x: T) -> T
                extern func apply(f: (int) -> int) -> int
                extern func ready() -> boolean
            }
            """;

    @Test
    void parseProgramOperatorBlockDeclaresMembersOfEachKind() {
        final IOperatorFragment scan = new IOperatorFragment("scan", ImmutableList.of(), APPLE);
        final ITypeDeclarationFragment range = new ITypeDeclarationFragment("range", ImmutableList.of(), APPLE, scan);
        final IExternType rangeType = new IExternType(range, false);
        final IOverloadedFunctionFragment id = new IOverloadedFunctionFragment("id", ImmutableList.of(T),
                ImmutableList.of(parameter("x", T)), ImmutableList.of(), scan);
        // each member records the operator, and the members name the members before them by their simple names
        assertThat(parseProgram(BLOCK_MEMBERS).statements()).containsExactly(APPLE,
                new IOperatorBlockFragment(scan, ImmutableList.of(range,
                        new ITypeAliasFragment("key",
                                new IRecordType(false, ImmutableList.of(IRecordType.Field.of(BIGINT, "id"))), scan),
                        new IFunctionDeclarationFragment("everything", ImmutableList.of(), ImmutableList.of(),
                                rangeType, ImmutableList.of(), APPLE, null, scan),
                        new IFunctionDefinitionFragment("count", ImmutableList.of(),
                                ImmutableList.of(parameter("r", rangeType)), BIGINT,
                                block(new ILiteralFragment(42L, BIGINT)), ImmutableList.of(), null, scan),
                        id,
                        new IFunctionDeclarationFragment("id", ImmutableList.of(),
                                ImmutableList.of(parameter("x", INT)), INT, ImmutableList.of(), APPLE,
                                new IOverloadedFunctionFragment.Variant(id, ImmutableList.of(INT)), scan),
                        new IFunctionDefinitionFragment("id", ImmutableList.of(),
                                ImmutableList.of(parameter("x", BIGINT)), BIGINT,
                                block(new IVariableReferenceFragment("x", BIGINT)), ImmutableList.of(),
                                new IOverloadedFunctionFragment.Variant(id, ImmutableList.of(BIGINT)), scan))));
    }

    @Test
    void parseProgramQualifiedNamesDeclareMembersOfBlock() {
        // a declaration with a qualified name declares the member that the same declaration in the block declares, so
        // the block is a shorter way to write the members
        final List<IStatementFragment> qualified = parseProgram(QUALIFIED_MEMBERS).statements();
        final IOperatorBlockFragment block = (IOperatorBlockFragment)parseProgram(BLOCK_MEMBERS).statements().get(1);
        assertThat(qualified.get(0)).isEqualTo(APPLE);
        assertThat(qualified.subList(1, qualified.size())).isEqualTo(block.members());
    }

    @Test
    void parseProgramOperatorWithoutBlockDeclaresOperator() {
        // an operator without a block has no members, and it can be split across lines after its keyword
        assertThat(parseProgram("operator scan").statements())
                .containsExactly(new IOperatorFragment("scan", ImmutableList.of(), null));
        assertThat(parseProgram("""
                @java(class: "com.apple.foundationdb.record.ir.Scans")
                operator
                    scan""").statements()).containsExactly(new IOperatorFragment("scan",
                ImmutableList.of(new IAnnotationFragment("java", ImmutableList.of(new IAnnotationFragment.Argument(
                        "class", "com.apple.foundationdb.record.ir.Scans")))), null));
        // a block can be empty, and its name can be between backticks
        assertThat(parseProgram("operator `scan-operator` {\n}").statements()).containsExactly(
                new IOperatorBlockFragment(new IOperatorFragment("scan-operator", ImmutableList.of(), null),
                        ImmutableList.of()));
    }

    @Test
    void parseProgramQualifiedDeclarationDeclaresItsOperator() {
        // if no statement before it declares the operator, the first member declares it, without annotations
        assertThat(parseProgram("extern type scan.range").statements()).containsExactly(new ITypeDeclarationFragment(
                "range", ImmutableList.of(), null, new IOperatorFragment("scan", ImmutableList.of(), null)));
    }

    @Test
    void parseProgramQualifiedDeclarationAddsMemberToItsOperator() {
        final List<IStatementFragment> statements = parseProgram("""
                @java(class: "a.Scans") operator scan
                extern type scan.range
                operator other {
                    extern type range
                }
                extern func scan.count(r: range) -> bigint
                extern func other.count(r: range) -> bigint""").statements();
        final IOperatorFragment scan = (IOperatorFragment)statements.get(0);
        final ITypeDeclarationFragment rangeOfScan = new ITypeDeclarationFragment("range", ImmutableList.of(), null,
                scan);
        final IOperatorBlockFragment other = (IOperatorBlockFragment)statements.get(2);
        // a member records the operator with its annotations, also after a block of another operator; each count
        // takes the range of its own operator
        assertThat(statements.get(1)).isEqualTo(rangeOfScan);
        assertThat(statements.get(3)).isEqualTo(new IFunctionDeclarationFragment("count", ImmutableList.of(),
                ImmutableList.of(parameter("r", new IExternType(rangeOfScan, false))), BIGINT, ImmutableList.of(),
                null, null, scan));
        assertThat(statements.get(4)).isEqualTo(new IFunctionDeclarationFragment("count", ImmutableList.of(),
                ImmutableList.of(parameter("r", new IExternType((ITypeDeclarationFragment)other.members().get(0),
                        false))), BIGINT, ImmutableList.of(), null, null, other.operator()));
        assertThat(statements.get(3)).isNotEqualTo(statements.get(4));
    }

    @Test
    void parseProgramMemberHidesTypeOfProgramOnlyInItsOperator() {
        final List<IStatementFragment> statements = parseProgram("""
                extern type range
                operator scan {
                    extern func before(r: range)
                    extern type range
                    extern func after(r: range)
                }
                extern func outside(r: range)""").statements();
        final IExternType range = new IExternType((ITypeDeclarationFragment)statements.get(0), false);
        final List<IStatementFragment> members = ((IOperatorBlockFragment)statements.get(1)).members();
        final IExternType rangeOfScan = new IExternType((ITypeDeclarationFragment)members.get(1), false);
        // a block sees the declarations of the program before it, and a member is in scope from the next member on,
        // where it hides the type of the program; outside of the operator, the simple name is the type of the program
        assertThat(parameterType(members.get(0))).isEqualTo(range);
        assertThat(parameterType(members.get(2))).isEqualTo(rangeOfScan);
        assertThat(parameterType(statements.get(2))).isEqualTo(range);
    }

    @Test
    void parseProgramQualifiedTypeNamesMemberOfOperator() {
        final List<IStatementFragment> statements = parseProgram("""
                package com.apple
                operator scan {
                    extern type range
                    extern func next(r: scan.range) -> com.apple.scan.range
                }
                extern func first(r: scan.range) -> com.apple.scan.range?""").statements();
        final List<IStatementFragment> members = ((IOperatorBlockFragment)statements.get(1)).members();
        final IExternType rangeOfScan = new IExternType((ITypeDeclarationFragment)members.get(0), false);
        // the name of the operator, alone or after the name of the package, names a member, also in its operator
        final IFunctionDeclarationFragment next = (IFunctionDeclarationFragment)members.get(1);
        assertThat(next.type()).isEqualTo(new IFunctionType(false, ImmutableList.of(rangeOfScan), rangeOfScan));
        final IFunctionDeclarationFragment first = (IFunctionDeclarationFragment)statements.get(2);
        assertThat(first.type()).isEqualTo(new IFunctionType(false, ImmutableList.of(rangeOfScan),
                rangeOfScan.withNullability(true)));
    }

    @Test
    void toStringMemberTypeHasNameOfItsOperator() {
        final List<IStatementFragment> statements = parseProgram("""
                extern type range
                operator scan {
                    extern type range
                    extern func inner(r: range)
                }
                operator `scan-operator` {
                    extern type `the range`
                }
                extern func outer(a: scan.range?, b: `scan-operator`.`the range`, c: range)""").statements();
        final IFunctionDeclarationFragment inner =
                (IFunctionDeclarationFragment)((IOperatorBlockFragment)statements.get(1)).members().get(1);
        final List<IFunctionDefinitionFragment.Parameter> outer =
                ((IFunctionDeclarationFragment)statements.get(3)).parameters();
        // a member type prints with the name of its operator, which names the same type in and outside of the
        // operator; a type that is no member prints with its name alone
        assertThat(inner.parameters().get(0).type()).hasToString("scan.range")
                .isEqualTo(outer.get(0).type().withNullability(false));
        assertThat(outer.get(0).type()).hasToString("scan.range?");
        assertThat(outer.get(1).type()).hasToString("`scan-operator`.`the range`");
        assertThat(outer.get(2).type()).hasToString("range");
    }

    @Test
    void parseProgramOperatorHidesPackageOfItsName() {
        final List<IStatementFragment> statements = parseProgram("""
                package scan
                operator scan {
                    extern type range
                }
                extern func first(r: scan.range)""").statements();
        // as in Java, the name of an operator hides the name of a package
        final List<IStatementFragment> members = ((IOperatorBlockFragment)statements.get(1)).members();
        assertThat(parameterType(statements.get(2)))
                .isEqualTo(new IExternType((ITypeDeclarationFragment)members.get(0), false));
    }

    @Test
    void parseProgramQualifiedTypeIsTypeArgument() {
        final List<IStatementFragment> statements = parseProgram("""
                operator scan {
                    extern type range
                }
                extern func id<T>(x: T) -> T
                extern func everything() -> scan.range
                let r = id<scan.range>(x: everything())""").statements();
        final IExternType rangeOfScan = new IExternType(
                (ITypeDeclarationFragment)((IOperatorBlockFragment)statements.get(0)).members().get(0), false);
        final IFunctionFragment id = (IFunctionFragment)statements.get(1);
        final IFunctionFragment everything = (IFunctionFragment)statements.get(2);
        assertThat(statements.get(3)).isEqualTo(new IAssignmentFragment("r", new IFunctionCallFragment(
                new IFunctionReferenceFragment(id, ImmutableList.of(rangeOfScan),
                        new IFunctionType(false, ImmutableList.of(rangeOfScan), rangeOfScan)),
                ImmutableList.of(new IFunctionCallFragment(new IFunctionReferenceFragment(everything,
                        ImmutableList.of(), everything.type()), ImmutableList.of())))));
    }

    @Test
    void parseProgramFunctionInBodyOfMemberIsNoMember() {
        final IOperatorBlockFragment scan = (IOperatorBlockFragment)parseProgram("""
                operator scan {
                    func f() -> int {
                        func g() -> int { 1 }
                        return g()
                    }
                }""").statements().get(0);
        // the body of a member is not in the scope of the operator, so a function that it defines is local to it
        final IFunctionDefinitionFragment g = new IFunctionDefinitionFragment("g", ImmutableList.of(),
                ImmutableList.of(), INT, block(new ILiteralFragment(1, INT)));
        assertThat(scan.members()).containsExactly(new IFunctionDefinitionFragment("f", ImmutableList.of(),
                ImmutableList.of(), INT, new IBlockFragment(ImmutableList.of(g, new IReturnFragment(
                        new IFunctionCallFragment(new IFunctionReferenceFragment(g, ImmutableList.of(), g.type()),
                                ImmutableList.of())))), ImmutableList.of(), null, scan.operator()));
    }

    @Test
    void parseProgramSymbolicOperatorOfMemberIsInScopeInItsOperator() {
        final IOperatorBlockFragment math = (IOperatorBlockFragment)parseProgram("""
                operator math {
                    @infix("+") extern func plus(_ a: int, _ b: int) -> int
                    func twice(x: int) -> int { x + x }
                }""").statements().get(0);
        final IFunctionFragment plus = (IFunctionFragment)math.members().get(0);
        final IVariableReferenceFragment x = new IVariableReferenceFragment("x", INT);
        assertThat(((IFunctionDefinitionFragment)math.members().get(1)).body()).isEqualTo(block(
                new IFunctionCallFragment(new IFunctionReferenceFragment(plus, ImmutableList.of(), plus.type()),
                        ImmutableList.of(x, x))));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // an operator is a statement of a program
            "func f() {\n    operator scan\n}",
            "let e = { operator scan }",
            "if true {\n    operator scan\n}",
            "operator scan {\n    operator inner\n}",
            // a program declares an operator once, and the first member with a qualified name declares it if no
            // statement before it does
            "operator scan\noperator scan",
            "operator scan { }\noperator scan { }",
            "extern type scan.range\noperator scan",
            "extern type scan.range\noperator scan { }",
            // the block of an operator contains only declarations and definitions of types and functions
            "operator scan {\n    let x = 1\n}",
            "operator scan {\n    42\n}",
            "extern func g()\noperator scan {\n    g()\n}",
            "package abc\noperator scan {\n    package abc\n}",
            "operator scan {\n    if true { }\n}",
            "operator scan {\n    return\n}",
            "operator scan {\n    yield 1\n}",
            // a member has a simple name in the block, and only a statement of a program has a qualified name
            "operator scan {\n    extern type scan.range\n}",
            "operator scan { }\noperator other {\n    extern type scan.range\n}",
            "func f() {\n    extern type scan.range\n}",
            "let e = { extern func scan.f() }",
            // a qualified declaration name has two parts: the package of a member is the package of the program
            "package com.apple\nextern type com.apple.scan.range",
            "extern func a.b.f()",
            "typealias a.b.key = int",
            "operator scan {\n    extern type a.b.c\n}",
            // a variant is a member of the operator of its overloaded function
            "operator scan {\n    overloaded func id<T>(x: T)\n}\nextern variant func id<int>(x: int) -> int",
            "overloaded func id<T>(x: T)\noperator scan {\n    extern variant func id<int>(x: int) -> int\n}",
            "overloaded func id<T>(x: T)\nextern variant func scan.id<int>(x: int) -> int",
            "overloaded func scan.id<T>(x: T)\noperator other {\n    extern variant func id<int>(x: int) -> int\n}",
            // an operator declares a name once among its types and once among its functions
            "operator scan {\n    extern type range\n    extern type range\n}",
            "operator scan {\n    extern type range\n}\ntypealias scan.range = int",
            "operator scan {\n    extern func f()\n    func f() { }\n}",
            // at the top level, an operator and a type, a function, or a variable cannot have the same name, in either
            // order of declaration, also if a declaration with a qualified name declares the operator
            "extern type scan\noperator scan { }",
            "operator scan { }\nextern type scan",
            "typealias scan = int\noperator scan",
            "operator scan\ntypealias scan = int",
            "func scan() { }\noperator scan",
            "operator scan\nextern func scan()",
            "overloaded func scan<T>(x: T)\noperator scan",
            "let scan = 1\noperator scan",
            "operator scan\nlet scan = 1",
            "extern type scan\nextern type scan.range",
            // FRL-IR declares the alias stopReason at the top level
            "operator stopReason",
            // an @infix or @prefix annotation is on a function
            "@infix(\"+\") operator scan",
            "@prefix(\"-\") operator scan { }",
            // outside of its operator, a member has only its qualified name, and its symbolic operator is not in scope
            "operator scan {\n    extern type range\n}\nextern func f(r: range)",
            "operator scan {\n    extern func f() -> int\n}\nlet e = f()",
            "operator math {\n    @infix(\"+\") extern func plus(_ a: int, _ b: int) -> int\n}\nlet e = 1 + 2",
            // a member is in scope from the next member on, and an operator from the next statement on
            "operator scan {\n    extern func f(r: range)\n    extern type range\n}",
            "extern func f(r: scan.range)\noperator scan {\n    extern type range\n}",
            "operator a {\n    extern func f(r: b.range)\n}\noperator b {\n    extern type range\n}",
            // a qualified type names a type of an operator of the package of the program
            "operator scan { }\nextern func f(r: scan.range)",
            "extern func f(r: scan.range)",
            "operator scan {\n    extern func range()\n}\nextern func f(r: scan.range)",
            "package com.apple\noperator scan {\n    extern type range\n}\nextern func f(r: com.scan.range)",
            "package com.apple\noperator scan {\n    extern type range\n}\nextern func f(r: apple.scan.range)",
            "operator scan {\n    extern type range\n}\nextern func f(r: scan.range.x)",
            // as in Java, an operator hides the package of its name, so its fully qualified name is not in scope
            "package scan\noperator scan {\n    extern type range\n}\nextern func f(r: scan.scan.range)",
            // a line break cannot be part of a qualified name
            "operator scan {\n    extern type range\n}\nextern func f(r: scan\n.range)",
            "extern type scan\n.range",
            // the `{` of a block stays on the line of the name: on the next line, it starts a closure, so the operator
            // has no members
            "operator scan\n{\n    extern type range\n}\nextern func f(r: scan.range)",
            // an operator has a name, which is not a keyword
            "operator",
            "operator { }",
            "operator func { }",
            "let operator = 1",
    })
    void parseProgramInvalidOperatorFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramTypeOfSameNameDoesNotHideOperator() {
        final List<IStatementFragment> statements = parseProgram("""
                operator T {
                    extern type range
                }
                func f<T>(x: T.range, y: T) {
                    typealias T = int
                    let z: T.range? = nil
                }""").statements();
        final IExternType range = new IExternType(
                (ITypeDeclarationFragment)((IOperatorBlockFragment)statements.get(0)).members().get(0), false);
        final IFunctionDefinitionFragment f = (IFunctionDefinitionFragment)statements.get(1);
        // below the top level, a type can have the name of an operator, and it does not hide the operator: the first
        // part of a qualified type name is never a type, because a type has no members
        assertThat(f.parameters()).containsExactly(parameter("x", range), parameter("y", T));
        assertThat(f.body().statements().get(1))
                .isEqualTo(new IAssignmentFragment("z", new ILiteralFragment(null, range.withNullability(true))));
    }

    @Test
    void parseProgramMemberCanHaveNameOfItsOperator() {
        final IOperatorBlockFragment scan = (IOperatorBlockFragment)parseProgram("""
                operator scan {
                    extern type scan
                    extern func scan(s: scan) -> scan
                }""").statements().get(0);
        // a member is not a name of the top level, so it can have the name of an operator
        final IExternType scanType = new IExternType((ITypeDeclarationFragment)scan.members().get(0), false);
        assertThat(((IFunctionDeclarationFragment)scan.members().get(1)).type())
                .isEqualTo(new IFunctionType(false, ImmutableList.of(scanType), scanType));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // below the top level, a variable, a function, or a type can have the name of an operator
            "operator scan { }\nfunc f(scan: int) { }",
            "operator scan { }\nfunc f() {\n    let scan = 1\n}",
            "operator scan { }\nfunc f() {\n    func scan() { }\n}",
            "operator scan { }\nfunc f() {\n    extern type scan\n}",
            "operator scan { }\nlet e = { (scan: int) in scan }",
            // a package of the name of an operator is not a name of the top level
            "package scan\noperator scan { }",
    })
    void parseProgramNameOfOperatorBelowTopLevelSucceeds(@Nonnull final String text) {
        assertThatCode(() -> parseProgram(text)).doesNotThrowAnyException();
    }

    @Test
    void parseProgramTypeAndFunctionOfOperatorShareName() {
        // as at the top level, types and values have separate namespaces, so an operator can have a type and a
        // function of the same name
        final IOperatorBlockFragment scan = (IOperatorBlockFragment)parseProgram("""
                operator scan {
                    extern type range
                    extern func range(low: int, high: int) -> range
                }""").statements().get(0);
        final ITypeDeclarationFragment range = (ITypeDeclarationFragment)scan.members().get(0);
        assertThat(((IFunctionDeclarationFragment)scan.members().get(1)).resultType())
                .isEqualTo(new IExternType(range, false));
    }

    @Test
    void parseProgramOperatorStandsAnywhereAtTopLevel() {
        final List<IStatementFragment> statements = parseProgram("""
                extern type a
                operator scan { }
                extern type b""").statements();
        assertThat(statements).containsExactly(new ITypeDeclarationFragment("a", ImmutableList.of(), null),
                new IOperatorBlockFragment(new IOperatorFragment("scan", ImmutableList.of(), null), ImmutableList.of()),
                new ITypeDeclarationFragment("b", ImmutableList.of(), null));
    }

    @Test
    void parseProgramQualifiedNameCallsFunctionOfOperator() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                let r = scan.range(low: 1, high: 2)
                let s = com.apple.scan.range(low: 1, high: 2)
                let t = scan
                    .range(low: 1, high: 2)""").statements();
        final IFunctionCallFragment rangeCall = call(member(statements, "range"),
                ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)));
        // a name relative to the package and a name with the package call the same function with the labels of its
        // parameters, so the call is not a dot call; as a dot call, the postfix can start a line
        assertThat(statements.subList(2, 5)).containsExactly(new IAssignmentFragment("r", rangeCall),
                new IAssignmentFragment("s", rangeCall), new IAssignmentFragment("t", rangeCall));
    }

    @Test
    void parseProgramQualifiedNameRefersToFunctionOfOperator() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                let c = scan.count
                let d: (scan.range) -> bigint = com.apple.scan.count
                let e: (int) -> int = scan.id""").statements();
        final IFunctionFragment count = member(statements, "count");
        // without a call, the name refers to the function, and the context gives the type arguments of a generic one
        assertThat(statements.subList(2, 5)).containsExactly(new IAssignmentFragment("c", reference(count)),
                new IAssignmentFragment("d", reference(count)),
                new IAssignmentFragment("e", new IFunctionReferenceFragment(member(statements, "id"),
                        ImmutableList.of(INT), new IFunctionType(false, ImmutableList.of(INT), INT))));
    }

    @Test
    void parseProgramQualifiedCallTakesTypeArgumentsAndTrailingClosure() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                let x = scan.id<bigint>(x: 1)
                let y = scan.apply { z in z }""").statements();
        assertThat(statements.get(2)).isEqualTo(new IAssignmentFragment("x", new IFunctionCallFragment(
                new IFunctionReferenceFragment(member(statements, "id"), ImmutableList.of(BIGINT),
                        new IFunctionType(false, ImmutableList.of(BIGINT), BIGINT)),
                ImmutableList.of(new ILiteralFragment(1L, BIGINT)))));
        assertThat(statements.get(3)).isEqualTo(new IAssignmentFragment("y", call(member(statements, "apply"),
                ImmutableList.of(new IClosureFragment(ImmutableList.of(new IClosureFragment.Parameter("z", INT)), INT,
                        block(new IVariableReferenceFragment("z", INT)))))));
    }

    @Test
    void parseProgramPostfixAfterFunctionOfOperatorAppliesAsUsual() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                extern func size(r: scan.range) -> int
                let n = scan.everything().size()""").statements();
        // after the function, a dot call calls a function that its simple name names, with the call as its receiver
        assertThat(statements.get(3)).isEqualTo(new IAssignmentFragment("n", call((IFunctionFragment)statements.get(2),
                ImmutableList.of(call(member(statements, "everything"), ImmutableList.of())))));
    }

    @Test
    void parseProgramFunctionDoesNotHideOperatorInQualifiedName() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                extern func twice(f: () -> int) -> int
                func f() -> bigint {
                    func scan() -> int { 1 }
                    let one = scan()
                    let two = (scan).twice()
                    return scan.count(r: scan.everything())
                }""").statements();
        final List<IStatementFragment> body = ((IFunctionDefinitionFragment)statements.get(3)).body().statements();
        final IFunctionFragment localScan = (IFunctionFragment)body.get(0);
        // the name alone is the local function, and so is the name in parentheses, so (scan).twice() is a dot call;
        // a qualified name starts with the operator
        assertThat(body.subList(1, 4)).containsExactly(
                new IAssignmentFragment("one", call(localScan, ImmutableList.of())),
                new IAssignmentFragment("two", call((IFunctionFragment)statements.get(2),
                        ImmutableList.of(reference(localScan)))),
                new IReturnFragment(call(member(statements, "count"),
                        ImmutableList.of(call(member(statements, "everything"), ImmutableList.of())))));
    }

    @Test
    void parseProgramMemberFunctionDoesNotHideOperatorInQualifiedName() {
        final List<IStatementFragment> statements = parseProgram("""
                operator scan {
                    extern type range
                    extern func range(low: int, high: int) -> range
                }
                operator other {
                    extern func scan(x: int) -> int
                    func first() -> scan.range { scan.range(low: 1, high: 2) }
                }""").statements();
        final IFunctionDefinitionFragment first =
                (IFunctionDefinitionFragment)((IOperatorBlockFragment)statements.get(1)).members().get(1);
        // the function scan of the operator other does not hide the operator scan
        assertThat(first.body()).isEqualTo(block(call(member(statements, "range"),
                ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)))));
    }

    @Test
    void parseProgramVariableHidesOperatorInQualifiedName() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                extern func count(x: int) -> int
                func f(scan: int) -> int {
                    return scan.count()
                }""").statements();
        // as in Java, the parameter hides the operator, so .count() is a dot call of the function of the program
        assertThat(((IFunctionDefinitionFragment)statements.get(3)).body()).isEqualTo(block(new IReturnFragment(
                call((IFunctionFragment)statements.get(2), ImmutableList.of(new IVariableReferenceFragment("scan",
                        INT))))));
    }

    @Test
    void parseProgramQualifiedNameInConditionAndInItsOwnOperator() {
        final List<IStatementFragment> statements = parseProgram(SCAN + "if scan.ready() { }").statements();
        assertThat(statements.get(2)).isEqualTo(new IIfFragment(call(member(statements, "ready"), ImmutableList.of()),
                new IBlockFragment(ImmutableList.of()), null));
        final IOperatorBlockFragment scan = (IOperatorBlockFragment)parseProgram("""
                operator scan {
                    extern func one() -> int
                    func two() -> int { scan.one() }
                }""").statements().get(0);
        // in its operator, a function also has its qualified name
        assertThat(((IFunctionDefinitionFragment)scan.members().get(1)).body())
                .isEqualTo(block(call((IFunctionFragment)scan.members().get(0), ImmutableList.of())));
    }

    @Test
    void parseProgramQualifiedNameWithPackageOfOnePart() {
        final List<IStatementFragment> statements = parseProgram("""
                package com
                operator scan {
                    extern func one() -> int
                }
                let x = com.scan.one()""").statements();
        assertThat(statements.get(2))
                .isEqualTo(new IAssignmentFragment("x", call(member(statements, "one"), ImmutableList.of())));
        // as in Java, an operator hides a package of its name
        final List<IStatementFragment> hidden = parseProgram("""
                package scan
                operator scan {
                    extern func one() -> int
                }
                let x = scan.one()""").statements();
        assertThat(hidden.get(2))
                .isEqualTo(new IAssignmentFragment("x", call(member(hidden, "one"), ImmutableList.of())));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // an operator is not a value
            SCAN + "let x = scan",
            SCAN + "let x = scan(1)",
            SCAN + "let x = scan.0",
            SCAN + "let x = com.apple.scan",
            SCAN + "let x = com.apple.scan(1)",
            // a qualified name names a function of its operator
            SCAN + "let x = scan.nothing()",
            SCAN + "let x = scan.nothing",
            "operator scan {\n    extern type range\n}\nlet x = scan.range",
            SCAN + "let x = com.apple.scan.scan.everything()",
            "package scan\noperator scan {\n    extern func one() -> int\n}\nlet x = scan.scan.one()",
            // a name that starts with the package spells out the package, then names an operator of the program
            SCAN + "let x = com.scan.everything()",
            SCAN + "let x = com.apple.other.everything()",
            SCAN + "let x = com.apple.everything()",
            SCAN + "let x = com.apple",
            // a call of a function of an operator is checked as a call of a function by its simple name
            SCAN + "let x = scan.range(1, 2)",
            SCAN + "let x = scan.count(r: 1)",
            SCAN + "let x = scan.id<int, int>(x: 1)",
            // a field access takes no type arguments, so a reference to a function of an operator takes none
            SCAN + "let f = scan.id<int>",
            // the parameter hides the operator, so .everything() is a dot call of a function that the program lacks
            SCAN + "func f(scan: int) {\n    let x = scan.everything()\n}",
            // a dot call names its function by a simple name only
            SCAN + "let y = (a: 1)\nlet x = y.scan.everything()",
    })
    void parseProgramInvalidQualifiedNameFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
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
        return new IFunctionCallFragment(reference(function), arguments);
    }

    /**
     * Returns a reference to a function that has no type parameters.
     */
    @Nonnull
    private static IFunctionReferenceFragment reference(@Nonnull final IFunctionFragment function) {
        return new IFunctionReferenceFragment(function, ImmutableList.of(), function.type());
    }

    /**
     * Returns the type of the only parameter of a function that returns {@code void}.
     */
    @Nonnull
    private static IType parameterType(@Nonnull final IStatementFragment function) {
        final IFunctionFragment declaration = (IFunctionFragment)function;
        assertThat(declaration.resultType()).isEqualTo(VOID);
        return declaration.parameters().get(0).type();
    }

    @Nonnull
    private static IFunctionDefinitionFragment.Parameter parameter(@Nonnull final String name,
                                                                   @Nonnull final IType type) {
        return new IFunctionDefinitionFragment.Parameter(name, type);
    }

    @Nonnull
    private static IBlockFragment block(@Nonnull final IStatementFragment statement) {
        return new IBlockFragment(ImmutableList.of(statement));
    }
}
