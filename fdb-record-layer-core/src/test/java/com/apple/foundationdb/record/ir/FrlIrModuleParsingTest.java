/*
 * FrlIrModuleParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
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
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleFragment;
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
 * Tests for parsing the modules of FRL-IR programs: modules with and without a block, the declarations of members
 * by qualified names, and the qualified names of types, and the fragments that {@link FrlIrFragmentVisitor} builds from
 * them. The symbolic operators, such as {@code +}, are tested in {@link FrlIrSymbolicOperatorParsingTest}.
 */
class FrlIrModuleParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType VOID = new IPrimitiveType(IPrimitiveType.Kind.VOID, false);
    private static final IGenericType T = new IGenericType("T", false);
    private static final IPackageStatementFragment APPLE =
            new IPackageStatementFragment(ImmutableList.of("com", "apple"), ImmutableList.of());

    /**
     * The members of the module {@code scan} in {@code package com.apple}, one of each kind, as a block of the
     * module states them. {@link #QUALIFIED_MEMBERS} states the same members with qualified names.
     */
    private static final String BLOCK_MEMBERS = """
            package com.apple
            module scan {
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
     * module, so it names the members before it by their simple names, as in the block.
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
     * A module with functions, whose qualified names the tests of expressions use, in {@code package com.apple}.
     * The next statement of a program that starts with it has the index 2.
     */
    private static final String SCAN = """
            package com.apple
            module scan {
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
    void parseProgramModuleBlockDeclaresMembersOfEachKind() {
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), APPLE);
        final ITypeDeclarationFragment range = new ITypeDeclarationFragment("range", ImmutableList.of(), APPLE, scan);
        final IExternType rangeType = new IExternType(range, false);
        final IOverloadedFunctionFragment id = new IOverloadedFunctionFragment("id", ImmutableList.of(T),
                ImmutableList.of(parameter("x", T)), ImmutableList.of(), scan);
        // each member records the module, and the members name the members before them by their simple names
        assertThat(parseProgram(BLOCK_MEMBERS).statements()).containsExactly(APPLE,
                new IModuleBlockFragment(scan, ImmutableList.of(range,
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
        final IModuleBlockFragment block = (IModuleBlockFragment)parseProgram(BLOCK_MEMBERS).statements().get(1);
        assertThat(qualified.get(0)).isEqualTo(APPLE);
        assertThat(qualified.subList(1, qualified.size())).isEqualTo(block.members());
    }

    @Test
    void parseProgramModuleWithoutBlockDeclaresModule() {
        // a module without a block has no members, and it can be split across lines after its keyword
        assertThat(parseProgram("module scan").statements())
                .containsExactly(new IModuleFragment("scan", ImmutableList.of(), null));
        assertThat(parseProgram("""
                @java(class: "com.apple.foundationdb.record.ir.Scans")
                module
                    scan""").statements()).containsExactly(new IModuleFragment("scan",
                ImmutableList.of(new IAnnotationFragment("java", ImmutableList.of(new IAnnotationFragment.Argument(
                        "class", "com.apple.foundationdb.record.ir.Scans")))), null));
        // a block can be empty, and its name can be between backticks
        assertThat(parseProgram("module `scan-module` {\n}").statements()).containsExactly(
                new IModuleBlockFragment(new IModuleFragment("scan-module", ImmutableList.of(), null),
                        ImmutableList.of()));
    }

    @Test
    void parseProgramQualifiedDeclarationDeclaresItsModule() {
        // if no statement before it declares the module, the first member declares it, without annotations
        assertThat(parseProgram("extern type scan.range").statements()).containsExactly(new ITypeDeclarationFragment(
                "range", ImmutableList.of(), null, new IModuleFragment("scan", ImmutableList.of(), null)));
    }

    @Test
    void parseProgramQualifiedDeclarationAddsMemberToItsModule() {
        final List<IStatementFragment> statements = parseProgram("""
                @java(class: "a.Scans") module scan
                extern type scan.range
                module other {
                    extern type range
                }
                extern func scan.count(r: range) -> bigint
                extern func other.count(r: range) -> bigint""").statements();
        final IModuleFragment scan = (IModuleFragment)statements.get(0);
        final ITypeDeclarationFragment rangeOfScan = new ITypeDeclarationFragment("range", ImmutableList.of(), null,
                scan);
        final IModuleBlockFragment other = (IModuleBlockFragment)statements.get(2);
        // a member records the module with its annotations, also after a block of another module; each count
        // takes the range of its own module
        assertThat(statements.get(1)).isEqualTo(rangeOfScan);
        assertThat(statements.get(3)).isEqualTo(new IFunctionDeclarationFragment("count", ImmutableList.of(),
                ImmutableList.of(parameter("r", new IExternType(rangeOfScan, false))), BIGINT, ImmutableList.of(),
                null, null, scan));
        assertThat(statements.get(4)).isEqualTo(new IFunctionDeclarationFragment("count", ImmutableList.of(),
                ImmutableList.of(parameter("r", new IExternType((ITypeDeclarationFragment)other.members().get(0),
                        false))), BIGINT, ImmutableList.of(), null, null, other.module()));
        assertThat(statements.get(3)).isNotEqualTo(statements.get(4));
    }

    @Test
    void parseProgramMemberHidesTypeOfProgramOnlyInItsModule() {
        final List<IStatementFragment> statements = parseProgram("""
                extern type range
                module scan {
                    extern func before(r: range)
                    extern type range
                    extern func after(r: range)
                }
                extern func outside(r: range)""").statements();
        final IExternType range = new IExternType((ITypeDeclarationFragment)statements.get(0), false);
        final List<IStatementFragment> members = ((IModuleBlockFragment)statements.get(1)).members();
        final IExternType rangeOfScan = new IExternType((ITypeDeclarationFragment)members.get(1), false);
        // a block sees the declarations of the program before it, and a member is in scope from the next member on,
        // where it hides the type of the program; outside of the module, the simple name is the type of the program
        assertThat(parameterType(members.get(0))).isEqualTo(range);
        assertThat(parameterType(members.get(2))).isEqualTo(rangeOfScan);
        assertThat(parameterType(statements.get(2))).isEqualTo(range);
    }

    @Test
    void parseProgramQualifiedTypeNamesMemberOfModule() {
        final List<IStatementFragment> statements = parseProgram("""
                package com.apple
                module scan {
                    extern type range
                    extern func next(r: scan.range) -> com.apple.scan.range
                }
                extern func first(r: scan.range) -> com.apple.scan.range?""").statements();
        final List<IStatementFragment> members = ((IModuleBlockFragment)statements.get(1)).members();
        final IExternType rangeOfScan = new IExternType((ITypeDeclarationFragment)members.get(0), false);
        // the name of the module, alone or after the name of the package, names a member, also in its module
        final IFunctionDeclarationFragment next = (IFunctionDeclarationFragment)members.get(1);
        assertThat(next.type()).isEqualTo(new IFunctionType(false, ImmutableList.of(rangeOfScan), rangeOfScan));
        final IFunctionDeclarationFragment first = (IFunctionDeclarationFragment)statements.get(2);
        assertThat(first.type()).isEqualTo(new IFunctionType(false, ImmutableList.of(rangeOfScan),
                rangeOfScan.withNullability(true)));
    }

    @Test
    void toStringMemberTypeHasNameOfItsModule() {
        final List<IStatementFragment> statements = parseProgram("""
                extern type range
                module scan {
                    extern type range
                    extern func inner(r: range)
                }
                module `scan-module` {
                    extern type `the range`
                }
                extern func outer(a: scan.range?, b: `scan-module`.`the range`, c: range)""").statements();
        final IFunctionDeclarationFragment inner =
                (IFunctionDeclarationFragment)((IModuleBlockFragment)statements.get(1)).members().get(1);
        final List<IFunctionDefinitionFragment.Parameter> outer =
                ((IFunctionDeclarationFragment)statements.get(3)).parameters();
        // a member type prints with the name of its module, which names the same type in and outside of the
        // module; a type that is no member prints with its name alone
        assertThat(inner.parameters().get(0).type()).hasToString("scan.range")
                .isEqualTo(outer.get(0).type().withNullability(false));
        assertThat(outer.get(0).type()).hasToString("scan.range?");
        assertThat(outer.get(1).type()).hasToString("`scan-module`.`the range`");
        assertThat(outer.get(2).type()).hasToString("range");
    }

    @Test
    void parseProgramModuleHidesPackageOfItsName() {
        final List<IStatementFragment> statements = parseProgram("""
                package scan
                module scan {
                    extern type range
                }
                extern func first(r: scan.range)""").statements();
        // as in Java, the name of a module hides the name of a package
        final List<IStatementFragment> members = ((IModuleBlockFragment)statements.get(1)).members();
        assertThat(parameterType(statements.get(2)))
                .isEqualTo(new IExternType((ITypeDeclarationFragment)members.get(0), false));
    }

    @Test
    void parseProgramQualifiedTypeIsTypeArgument() {
        final List<IStatementFragment> statements = parseProgram("""
                module scan {
                    extern type range
                }
                extern func id<T>(x: T) -> T
                extern func everything() -> scan.range
                let r = id<scan.range>(x: everything())""").statements();
        final IExternType rangeOfScan = new IExternType(
                (ITypeDeclarationFragment)((IModuleBlockFragment)statements.get(0)).members().get(0), false);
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
        final IModuleBlockFragment scan = (IModuleBlockFragment)parseProgram("""
                module scan {
                    func f() -> int {
                        func g() -> int { 1 }
                        return g()
                    }
                }""").statements().get(0);
        // the body of a member is not in the scope of the module, so a function that it defines is local to it
        final IFunctionDefinitionFragment g = new IFunctionDefinitionFragment("g", ImmutableList.of(),
                ImmutableList.of(), INT, block(new ILiteralFragment(1, INT)));
        assertThat(scan.members()).containsExactly(new IFunctionDefinitionFragment("f", ImmutableList.of(),
                ImmutableList.of(), INT, new ICheckedBlockFragment(ImmutableList.of(g, new IReturnFragment(
                        new IFunctionCallFragment(new IFunctionReferenceFragment(g, ImmutableList.of(), g.type()),
                                ImmutableList.of())))), ImmutableList.of(), null, scan.module()));
    }

    @Test
    void parseProgramSymbolicOperatorOfMemberIsInScopeInItsModule() {
        final IModuleBlockFragment math = (IModuleBlockFragment)parseProgram("""
                module math {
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
            // a module is a statement of a program
            "func f() {\n    module scan\n}",
            "let e = { module scan }",
            "if true {\n    module scan\n}",
            "module scan {\n    module inner\n}",
            // a program declares a module once, and the first member with a qualified name declares it if no
            // statement before it does
            "module scan\nmodule scan",
            "module scan { }\nmodule scan { }",
            "extern type scan.range\nmodule scan",
            "extern type scan.range\nmodule scan { }",
            // the block of a module contains only declarations and definitions of types and functions
            "module scan {\n    let x = 1\n}",
            "module scan {\n    42\n}",
            "extern func g()\nmodule scan {\n    g()\n}",
            "package abc\nmodule scan {\n    package abc\n}",
            "module scan {\n    if true { }\n}",
            "module scan {\n    return\n}",
            "module scan {\n    yield 1\n}",
            // a member has a simple name in the block, and only a statement of a program has a qualified name
            "module scan {\n    extern type scan.range\n}",
            "module scan { }\nmodule other {\n    extern type scan.range\n}",
            "func f() {\n    extern type scan.range\n}",
            "let e = { extern func scan.f() }",
            // a qualified declaration name has two parts: the package of a member is the package of the program
            "package com.apple\nextern type com.apple.scan.range",
            "extern func a.b.f()",
            "typealias a.b.key = int",
            "module scan {\n    extern type a.b.c\n}",
            // a variant is a member of the module of its overloaded function
            "module scan {\n    overloaded func id<T>(x: T)\n}\nextern variant func id<int>(x: int) -> int",
            "overloaded func id<T>(x: T)\nmodule scan {\n    extern variant func id<int>(x: int) -> int\n}",
            "overloaded func id<T>(x: T)\nextern variant func scan.id<int>(x: int) -> int",
            "overloaded func scan.id<T>(x: T)\nmodule other {\n    extern variant func id<int>(x: int) -> int\n}",
            // a module declares a name once among its types and once among its functions
            "module scan {\n    extern type range\n    extern type range\n}",
            "module scan {\n    extern type range\n}\ntypealias scan.range = int",
            "module scan {\n    extern func f()\n    func f() { }\n}",
            // at the top level, a module and a type, a function, or a variable cannot have the same name, in either
            // order of declaration, also if a declaration with a qualified name declares the module
            "extern type scan\nmodule scan { }",
            "module scan { }\nextern type scan",
            "typealias scan = int\nmodule scan",
            "module scan\ntypealias scan = int",
            "func scan() { }\nmodule scan",
            "module scan\nextern func scan()",
            "overloaded func scan<T>(x: T)\nmodule scan",
            "let scan = 1\nmodule scan",
            "module scan\nlet scan = 1",
            "extern type scan\nextern type scan.range",
            // FRL-IR declares the alias stopReason at the top level
            "module stopReason",
            // an @infix or @prefix annotation is on a function
            "@infix(\"+\") module scan",
            "@prefix(\"-\") module scan { }",
            // outside of its module, a member has only its qualified name, and its symbolic operator is not in scope
            "module scan {\n    extern type range\n}\nextern func f(r: range)",
            "module scan {\n    extern func f() -> int\n}\nlet e = f()",
            "module math {\n    @infix(\"+\") extern func plus(_ a: int, _ b: int) -> int\n}\nlet e = 1 + 2",
            // a member is in scope from the next member on, and a module from the next statement on
            "module scan {\n    extern func f(r: range)\n    extern type range\n}",
            "extern func f(r: scan.range)\nmodule scan {\n    extern type range\n}",
            "module a {\n    extern func f(r: b.range)\n}\nmodule b {\n    extern type range\n}",
            // a qualified type names a type of a module of the package of the program
            "module scan { }\nextern func f(r: scan.range)",
            "extern func f(r: scan.range)",
            "module scan {\n    extern func range()\n}\nextern func f(r: scan.range)",
            "package com.apple\nmodule scan {\n    extern type range\n}\nextern func f(r: com.scan.range)",
            "package com.apple\nmodule scan {\n    extern type range\n}\nextern func f(r: apple.scan.range)",
            "module scan {\n    extern type range\n}\nextern func f(r: scan.range.x)",
            // as in Java, a module hides the package of its name, so its fully qualified name is not in scope
            "package scan\nmodule scan {\n    extern type range\n}\nextern func f(r: scan.scan.range)",
            // a line break cannot be part of a qualified name
            "module scan {\n    extern type range\n}\nextern func f(r: scan\n.range)",
            "extern type scan\n.range",
            // the `{` of a block stays on the line of the name: on the next line, it starts a closure, so the module
            // has no members
            "module scan\n{\n    extern type range\n}\nextern func f(r: scan.range)",
            // a module has a name, which is not a keyword
            "module",
            "module { }",
            "module func { }",
            "let module = 1",
    })
    void parseProgramInvalidModuleFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseProgramTypeOfSameNameDoesNotHideModule() {
        final List<IStatementFragment> statements = parseProgram("""
                module T {
                    extern type range
                }
                func f<T>(x: T.range, y: T) {
                    typealias T = int
                    let z: T.range? = null
                }""").statements();
        final IExternType range = new IExternType(
                (ITypeDeclarationFragment)((IModuleBlockFragment)statements.get(0)).members().get(0), false);
        final IFunctionDefinitionFragment f = (IFunctionDefinitionFragment)statements.get(1);
        // below the top level, a type can have the name of a module, and it does not hide the module: the first
        // part of a qualified type name is never a type, because a type has no members
        assertThat(f.parameters()).containsExactly(parameter("x", range), parameter("y", T));
        assertThat(f.body().statements().get(1))
                .isEqualTo(new IAssignmentFragment("z", new ILiteralFragment(null, range.withNullability(true))));
    }

    @Test
    void parseProgramMemberCanHaveNameOfItsModule() {
        final IModuleBlockFragment scan = (IModuleBlockFragment)parseProgram("""
                module scan {
                    extern type scan
                    extern func scan(s: scan) -> scan
                }""").statements().get(0);
        // a member is not a name of the top level, so it can have the name of a module
        final IExternType scanType = new IExternType((ITypeDeclarationFragment)scan.members().get(0), false);
        assertThat(((IFunctionDeclarationFragment)scan.members().get(1)).type())
                .isEqualTo(new IFunctionType(false, ImmutableList.of(scanType), scanType));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // below the top level, a variable, a function, or a type can have the name of a module
            "module scan { }\nfunc f(scan: int) { }",
            "module scan { }\nfunc f() {\n    let scan = 1\n}",
            "module scan { }\nfunc f() {\n    func scan() { }\n}",
            "module scan { }\nfunc f() {\n    extern type scan\n}",
            "module scan { }\nlet e = { (scan: int) in scan }",
            // a package of the name of a module is not a name of the top level
            "package scan\nmodule scan { }",
    })
    void parseProgramNameOfModuleBelowTopLevelSucceeds(@Nonnull final String text) {
        assertThatCode(() -> parseProgram(text)).doesNotThrowAnyException();
    }

    @Test
    void parseProgramTypeAndFunctionOfModuleShareName() {
        // as at the top level, types and values have separate namespaces, so a module can have a type and a
        // function of the same name
        final IModuleBlockFragment scan = (IModuleBlockFragment)parseProgram("""
                module scan {
                    extern type range
                    extern func range(low: int, high: int) -> range
                }""").statements().get(0);
        final ITypeDeclarationFragment range = (ITypeDeclarationFragment)scan.members().get(0);
        assertThat(((IFunctionDeclarationFragment)scan.members().get(1)).resultType())
                .isEqualTo(new IExternType(range, false));
    }

    @Test
    void parseProgramModuleStandsAnywhereAtTopLevel() {
        final List<IStatementFragment> statements = parseProgram("""
                extern type a
                module scan { }
                extern type b""").statements();
        assertThat(statements).containsExactly(new ITypeDeclarationFragment("a", ImmutableList.of(), null),
                new IModuleBlockFragment(new IModuleFragment("scan", ImmutableList.of(), null), ImmutableList.of()),
                new ITypeDeclarationFragment("b", ImmutableList.of(), null));
    }

    @Test
    void parseProgramQualifiedNameCallsFunctionOfModule() {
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
    void parseProgramQualifiedNameRefersToFunctionOfModule() {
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
    void parseProgramPostfixAfterFunctionOfModuleAppliesAsUsual() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                extern func size(r: scan.range) -> int
                let n = scan.everything().size()""").statements();
        // after the function, a dot call calls a function that its simple name names, with the call as its receiver
        assertThat(statements.get(3)).isEqualTo(new IAssignmentFragment("n", call((IFunctionFragment)statements.get(2),
                ImmutableList.of(call(member(statements, "everything"), ImmutableList.of())))));
    }

    @Test
    void parseProgramFunctionDoesNotHideModuleInQualifiedName() {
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
        // a qualified name starts with the module
        assertThat(body.subList(1, 4)).containsExactly(
                new IAssignmentFragment("one", call(localScan, ImmutableList.of())),
                new IAssignmentFragment("two", call((IFunctionFragment)statements.get(2),
                        ImmutableList.of(reference(localScan)))),
                new IReturnFragment(call(member(statements, "count"),
                        ImmutableList.of(call(member(statements, "everything"), ImmutableList.of())))));
    }

    @Test
    void parseProgramMemberFunctionDoesNotHideModuleInQualifiedName() {
        final List<IStatementFragment> statements = parseProgram("""
                module scan {
                    extern type range
                    extern func range(low: int, high: int) -> range
                }
                module other {
                    extern func scan(x: int) -> int
                    func first() -> scan.range { scan.range(low: 1, high: 2) }
                }""").statements();
        final IFunctionDefinitionFragment first =
                (IFunctionDefinitionFragment)((IModuleBlockFragment)statements.get(1)).members().get(1);
        // the function scan of the module other does not hide the module scan
        assertThat(first.body()).isEqualTo(block(call(member(statements, "range"),
                ImmutableList.of(new ILiteralFragment(1, INT), new ILiteralFragment(2, INT)))));
    }

    @Test
    void parseProgramVariableHidesModuleInQualifiedName() {
        final List<IStatementFragment> statements = parseProgram(SCAN + """
                extern func count(x: int) -> int
                func f(scan: int) -> int {
                    return scan.count()
                }""").statements();
        // as in Java, the parameter hides the module, so .count() is a dot call of the function of the program
        assertThat(((IFunctionDefinitionFragment)statements.get(3)).body()).isEqualTo(block(new IReturnFragment(
                call((IFunctionFragment)statements.get(2), ImmutableList.of(new IVariableReferenceFragment("scan",
                        INT))))));
    }

    @Test
    void parseProgramQualifiedNameInConditionAndInItsOwnModule() {
        final List<IStatementFragment> statements = parseProgram(SCAN + "if scan.ready() { }").statements();
        assertThat(statements.get(2)).isEqualTo(new IIfFragment(call(member(statements, "ready"), ImmutableList.of()),
                new ICheckedBlockFragment(ImmutableList.of()), null));
        final IModuleBlockFragment scan = (IModuleBlockFragment)parseProgram("""
                module scan {
                    extern func one() -> int
                    func two() -> int { scan.one() }
                }""").statements().get(0);
        // in its module, a function also has its qualified name
        assertThat(((IFunctionDefinitionFragment)scan.members().get(1)).body())
                .isEqualTo(block(call((IFunctionFragment)scan.members().get(0), ImmutableList.of())));
    }

    @Test
    void parseProgramQualifiedNameWithPackageOfOnePart() {
        final List<IStatementFragment> statements = parseProgram("""
                package com
                module scan {
                    extern func one() -> int
                }
                let x = com.scan.one()""").statements();
        assertThat(statements.get(2))
                .isEqualTo(new IAssignmentFragment("x", call(member(statements, "one"), ImmutableList.of())));
        // as in Java, a module hides a package of its name
        final List<IStatementFragment> hidden = parseProgram("""
                package scan
                module scan {
                    extern func one() -> int
                }
                let x = scan.one()""").statements();
        assertThat(hidden.get(2))
                .isEqualTo(new IAssignmentFragment("x", call(member(hidden, "one"), ImmutableList.of())));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a module is not a value
            SCAN + "let x = scan",
            SCAN + "let x = scan(1)",
            SCAN + "let x = scan.0",
            SCAN + "let x = com.apple.scan",
            SCAN + "let x = com.apple.scan(1)",
            // a qualified name names a function of its module
            SCAN + "let x = scan.nothing()",
            SCAN + "let x = scan.nothing",
            "module scan {\n    extern type range\n}\nlet x = scan.range",
            SCAN + "let x = com.apple.scan.scan.everything()",
            "package scan\nmodule scan {\n    extern func one() -> int\n}\nlet x = scan.scan.one()",
            // a name that starts with the package spells out the package, then names a module of the program
            SCAN + "let x = com.scan.everything()",
            SCAN + "let x = com.apple.other.everything()",
            SCAN + "let x = com.apple.everything()",
            SCAN + "let x = com.apple",
            // a call of a function of a module is checked as a call of a function by its simple name
            SCAN + "let x = scan.range(1, 2)",
            SCAN + "let x = scan.count(r: 1)",
            SCAN + "let x = scan.id<int, int>(x: 1)",
            // a field access takes no type arguments, so a reference to a function of a module takes none
            SCAN + "let f = scan.id<int>",
            // the parameter hides the module, so .everything() is a dot call of a function that the program lacks
            SCAN + "func f(scan: int) {\n    let x = scan.everything()\n}",
            // a dot call names its function by a simple name only
            SCAN + "let y = (a: 1)\nlet x = y.scan.everything()",
    })
    void parseProgramInvalidQualifiedNameFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Returns the function of the given name in the first module block of a program.
     */
    @Nonnull
    private static IFunctionFragment member(@Nonnull final List<IStatementFragment> statements,
                                            @Nonnull final String name) {
        return statements.stream()
                .filter(IModuleBlockFragment.class::isInstance)
                .map(IModuleBlockFragment.class::cast)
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
        return new ICheckedBlockFragment(ImmutableList.of(statement));
    }
}
