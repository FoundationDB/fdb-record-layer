/*
 * FrlIrFunctionIdentityParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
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
 * Tests for references by identity: a reference to a function that FRL-IR defines and that is a member of a module,
 * a variant, or a template instance names the function by its identity, see {@link IFunctionIdentityFragment}, and the
 * table of definitions of the program has the definition. The identity is a value of the module, the name, the key,
 * and the type arguments. These parts identify a function because only the top level of a program and a module can
 * declare an overloaded function, a variant, or a template.
 */
class FrlIrFunctionIdentityParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final String OVERLOADED_FUNCTION_PLACE = "only the top level of a program and a module can declare "
            + "an overloaded function and its variants";
    private static final String TEMPLATE_PLACE = "only the top level of a program and a module can declare a generic "
            + "function with a call that depends on its type parameters";

    /**
     * Equality on ints, which the body of a template calls with values of its type parameters.
     */
    private static final String EQ = """
            overloaded func eq<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> boolean
            }
            """;

    @Test
    void parseProgramReferenceToModuleMemberNamesItsIdentity() {
        final IProgramFragment program = parseProgram("""
                package com.apple
                module scan {
                    func inc(_ x: int) -> int { return x }
                    func twice(_ x: int) -> int { return inc(inc(x)) }
                }
                let y = scan.twice(1)""");
        final IFunctionReferenceFragment twice = callee(let(program, "y"));
        assertThat(twice.function()).isEmpty();
        final IFunctionIdentityFragment identity = twice.identity().orElseThrow();
        assertThat(identity.module()).contains(ImmutableList.of("com", "apple", "scan"));
        assertThat(identity.name()).isEqualTo("twice");
        assertThat(identity.key()).isEmpty();
        assertThat(identity.isInstance()).isFalse();
        // the table has twice and the function that twice refers to, the definitions of the module; the collector
        // finds the reference to inc first, in the body of twice in the block of the module
        final List<IStatementFragment> members = ((IModuleBlockFragment)program.statements().get(1)).members();
        assertThat(program.definitions().keySet()).containsExactly(
                IFunctionIdentityFragment.of((IFunctionDefinitionFragment)members.get(0)), identity);
        assertThat(program.definitions().values()).satisfiesExactly(
                inc -> assertThat(inc).isSameAs(members.get(0)),
                definition -> assertThat(definition).isSameAs(members.get(1)));
    }

    @Test
    void parseProgramTableHasDefinitionsThatDefinedFunctionsReferTo() {
        // lowering lowers f where it is defined, so the table has inc, which no statement calls
        final IProgramFragment program = parseProgram("""
                package com.apple
                module scan {
                    func inc(_ x: int) -> int { return x }
                }
                func f(_ x: int) -> int { return scan.inc(x) }""");
        final List<IStatementFragment> members = ((IModuleBlockFragment)program.statements().get(1)).members();
        assertThat(program.definitions().keySet())
                .containsExactly(IFunctionIdentityFragment.of((IFunctionDefinitionFragment)members.get(0)));
    }

    @Test
    void parseProgramReferenceToVariantOutsideModuleNamesOverloadedFunctionAndKey() {
        final IProgramFragment program = parseProgram("""
                overloaded func size<A>(_ a: A) {
                    variant <int> -> int { return a }
                }
                let n = size(1)""");
        final IFunctionIdentityFragment identity = callee(let(program, "n")).identity().orElseThrow();
        // outside a module: no module, the name of the overloaded function, and the key of the variant
        assertThat(identity.module()).isEmpty();
        final IOverloadedFunctionBlockFragment size = (IOverloadedFunctionBlockFragment)program.statements().get(0);
        assertThat(identity.name()).isEqualTo(size.function().name());
        assertThat(identity.key()).containsExactly(INT);
        assertThat(program.definition(identity)).isSameAs(size.variants().get(0));
    }

    @Test
    void parseProgramReferenceToTemplateOutsideModuleNamesTemplateAndTypeArguments() {
        final IProgramFragment program = parseProgram(EQ + """
                func same<T>(_ a: T, _ b: T) -> boolean { return eq(a, b) }
                let x = same(1, 2)
                let z = same(3, 4)""");
        final IFunctionReferenceFragment x = callee(let(program, "x"));
        final IFunctionIdentityFragment identity = x.identity().orElseThrow();
        assertThat(identity.module()).isEmpty();
        assertThat(identity.name()).isEqualTo(((IFunctionTemplateFragment)program.statements().get(1)).name());
        assertThat(identity.key()).isEmpty();
        assertThat(identity.typeArguments()).containsExactly(INT);
        assertThat(x.typeArguments()).isEmpty();
        // the same type arguments give the same template instance, which the table has once
        assertThat(callee(let(program, "z")).identity()).contains(identity);
        assertThat(program.definitions()).containsOnlyKeys(identity);
        assertThat(program.definition(identity).typeParameters()).isEmpty();
    }

    @Test
    void parseProgramTemplateInstanceThatRefersToItselfChecks() {
        // q has no variant for int, and an int is an int?, so the template instance of q<T?> for int calls itself; its
        // body names the template instance by its identity, so the check of the template instance does not start again
        final IProgramFragment program = parseProgram("""
                overloaded func q<A>(_ x: A) {
                    variant<T> <T?> -> int {
                        if let v = x {
                            return q(v)
                        }
                        return 0
                    }
                }
                let k: int? = 5
                let early = q(k)""");
        final IFunctionIdentityFragment identity = callee(let(program, "early")).identity().orElseThrow();
        // the key is the pattern key of the variant, and the type argument is the type of T
        assertThat(identity.name()).isEqualTo("q");
        final IOverloadedFunctionBlockFragment q = (IOverloadedFunctionBlockFragment)program.statements().get(0);
        assertThat(identity.key()).isEqualTo(q.variants().get(0).variant().orElseThrow().typeArguments());
        assertThat(identity.typeArguments()).containsExactly(INT);
        final IFunctionDefinitionFragment instance = program.definition(identity);
        final IIfLetFragment ifLet = (IIfLetFragment)instance.body().statements().get(0);
        final IReturnFragment inner = (IReturnFragment)ifLet.thenBlock().statements().get(0);
        final IFunctionCallFragment call = (IFunctionCallFragment)inner.value().orElseThrow();
        assertThat(((IFunctionReferenceFragment)call.callee()).identity()).contains(identity);
        assertThat(program.definitions()).containsOnlyKeys(identity);
    }

    @Test
    void parseProgramTwiceGivesEqualProgramsWithEqualIdentities() {
        // two checks of one text build different objects: the identities, the definitions, and the programs are equal,
        // and the identity from one program finds the definition in the table of the other program
        final String text = """
                package com.apple
                module scan {
                    func inc(_ x: int) -> int { return x }
                }
                """ + EQ + """
                overloaded func size<A>(_ a: A) {
                    variant <int> -> int { return a }
                }
                func same<T>(_ a: T, _ b: T) -> boolean { return eq(a, b) }
                let n = scan.inc(size(1))
                let x = same(1, 2)""";
        final IProgramFragment first = parseProgram(text);
        final IProgramFragment second = parseProgram(text);
        // a member of a module, a variant outside a module, and a template instance outside a module
        final List<IFunctionIdentityFragment> identities = ImmutableList.copyOf(first.definitions().keySet());
        final List<IFunctionIdentityFragment> copies = ImmutableList.copyOf(second.definitions().keySet());
        assertThat(identities).hasSize(3);
        for (int i = 0; i < identities.size(); i++) {
            final IFunctionIdentityFragment identity = identities.get(i);
            final IFunctionIdentityFragment copy = copies.get(i);
            assertThat(copy).isNotSameAs(identity).isEqualTo(identity).hasSameHashCodeAs(identity);
            assertThat(second.definition(copy)).isNotSameAs(first.definition(identity))
                    .isEqualTo(first.definition(identity));
            assertThat(first.definition(copy)).isSameAs(first.definition(identity));
        }
        assertThat(second).isNotSameAs(first).isEqualTo(first).hasSameHashCodeAs(first);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the body of a function
            """
            func f() -> int {
                overloaded func q<A>(_ x: A) {
                    extern variant <int> -> int
                }
                return 1
            }""",
            // a block at the top level
            """
            let c = true
            if c {
                overloaded func q<A>(_ x: A) {
                    extern variant <int> -> int
                }
            }""",
            // the body of a closure
            """
            extern func apply(_ g: () -> int) -> int
            let a = apply({ () -> int in
                overloaded func q<A>(_ x: A) {
                    extern variant <int> -> int
                }
                return 1
            })""",
            // the block of a pack loop, which the checker checks once for each field
            """
            let r = (a: 1, b: 2)
            for x in repeat each r {
                overloaded func q<A>(_ v: A) {
                    extern variant <int> -> int
                }
            }""",
            // the body of a member of a module
            """
            package com.apple
            module scan {
                func f() -> int {
                    overloaded func q<A>(_ x: A) {
                        extern variant <int> -> int
                    }
                    return 1
                }
            }"""})
    void parseProgramOverloadedFunctionInBlockFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(OVERLOADED_FUNCTION_PLACE);
    }

    @Test
    void parseProgramVariantInBlockFails() {
        // a variant is in the block of its overloaded function, so a variant in another block is a syntax error
        assertThatThrownBy(() -> parseProgram("""
                overloaded func q<A>(_ x: A) {
                    extern variant <int> -> int
                }
                func f() -> int {
                    variant <bigint> -> int { return 1 }
                    return q(5)
                }"""))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // the body of a function
            """
            func f() -> boolean {
                func same<T>(_ a: T, _ b: T) -> boolean { return eq(a, b) }
                return same(1, 2)
            }""",
            // a block at the top level
            """
            let c = true
            if c {
                func same<T>(_ a: T, _ b: T) -> boolean { return eq(a, b) }
            }""",
            // a function with a parameter pack, which is always a template
            """
            func f() -> int {
                func count<each F>(_ r: record<repeat each F>) -> int { return 0 }
                return 1
            }"""})
    void parseProgramTemplateInBlockFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(EQ + text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TEMPLATE_PLACE);
    }

    @Test
    void parseProgramGenericFunctionInBlockThatIsNoTemplateChecks() {
        // the body of id has no call that depends on T, so the checker checks it once, and the reference to id
        // contains its fragment: the program has no identity
        final IProgramFragment program = parseProgram("""
                func f() -> int {
                    func id<T>(_ x: T) -> T { return x }
                    return id(1)
                }
                let y = f()""");
        assertThat(program.definitions()).isEmpty();
    }

    @Test
    void parseProgramTemplateInBodyOfTemplateFailsWithFirstInstance() {
        // the checker checks the body of a template for each template instance, so the function same in it is a
        // template only when the checker checks the template instance of outer for int
        final String outer = EQ + """
                func outer<T>(_ x: T) -> boolean {
                    func same<U>(_ a: U, _ b: U) -> boolean { return eq(a, b) }
                    return eq(x, x)
                }
                """;
        assertThat(parseProgram(outer).definitions()).isEmpty();
        assertThatThrownBy(() -> parseProgram(outer + "let y = outer(1)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TEMPLATE_PLACE + " (in the template instance of outer(_:) for int)");
    }

    @Nonnull
    private static ILetFragment let(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        return program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(let -> let.name().equals(name))
                .findFirst()
                .orElseThrow();
    }

    @Nonnull
    private static IFunctionReferenceFragment callee(@Nonnull final ILetFragment let) {
        return (IFunctionReferenceFragment)((IFunctionCallFragment)let.expression()).callee();
    }
}
