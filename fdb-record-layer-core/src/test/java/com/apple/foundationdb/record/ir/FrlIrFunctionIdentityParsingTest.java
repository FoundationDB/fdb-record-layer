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
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for references by identity: a reference to a function that FRL-IR defines and that is a member of a module,
 * a variant, or a template instance names the function by its identity, see {@link IFunctionIdentityFragment}, and the
 * table of definitions of the program has the definition.
 */
class FrlIrFunctionIdentityParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);

    @Test
    void parseProgramReferenceToModuleMemberNamesItsIdentity() {
        final IProgramFragment program = parseProgram("""
                package com.apple
                module scan {
                    func inc(_ x: int) -> int { x }
                    func twice(_ x: int) -> int { inc(inc(x)) }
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
                    func inc(_ x: int) -> int { x }
                }
                func f(_ x: int) -> int { scan.inc(x) }""");
        final List<IStatementFragment> members = ((IModuleBlockFragment)program.statements().get(1)).members();
        assertThat(program.definitions().keySet())
                .containsExactly(IFunctionIdentityFragment.of((IFunctionDefinitionFragment)members.get(0)));
    }

    @Test
    void parseProgramReferenceToVariantOutsideModuleNamesOverloadedFunctionAndKey() {
        final IProgramFragment program = parseProgram("""
                overloaded func size<A>(_ a: A)
                variant func size<int>(_ a: int) -> int { a }
                let n = size(1)""");
        final IFunctionIdentityFragment identity = callee(let(program, "n")).identity().orElseThrow();
        // the overloaded function of the program, as the same object, and the key of the variant
        assertThat(identity.overloadedFunction())
                .containsSame((IOverloadedFunctionFragment)program.statements().get(0));
        assertThat(identity.module()).isEmpty();
        assertThat(identity.key()).containsExactly(INT);
        assertThat(program.definition(identity)).isSameAs(program.statements().get(1));
    }

    @Test
    void parseProgramReferenceToTemplateOutsideModuleNamesTemplateAndTypeArguments() {
        final IProgramFragment program = parseProgram("""
                overloaded func eq<A, B>(_ a: A, _ b: B)
                extern variant func eq<int, int>(_ a: int, _ b: int) -> boolean
                func same<T>(_ a: T, _ b: T) -> boolean { eq(a, b) }
                let x = same(1, 2)
                let z = same(3, 4)""");
        final IFunctionReferenceFragment x = callee(let(program, "x"));
        final IFunctionIdentityFragment identity = x.identity().orElseThrow();
        assertThat(identity.template()).containsSame((IFunctionTemplateFragment)program.statements().get(2));
        assertThat(identity.typeArguments()).containsExactly(INT);
        assertThat(x.typeArguments()).isEmpty();
        // the same type arguments give the same instance, which the table has once
        assertThat(callee(let(program, "z")).identity()).contains(identity);
        assertThat(program.definitions()).containsOnlyKeys(identity);
        assertThat(program.definition(identity).typeParameters()).isEmpty();
    }

    @Test
    void parseProgramTemplateInstanceThatRefersToItselfChecks() {
        // the first reference comes before q<int>, so the instance of q<T?> for int calls itself; its body names the
        // instance by its identity, so the check of the instance does not start again
        final IProgramFragment program = parseProgram("""
                overloaded func q<A>(_ x: A)
                variant<T> func q<T?>(_ x: T?) -> int {
                    if let v = x {
                        return q(v)
                    }
                    return 0
                }
                let k: int? = 5
                let early = q(k)
                variant func q<int>(_ x: int) -> int {
                    1
                }""");
        final IFunctionIdentityFragment identity = callee(let(program, "early")).identity().orElseThrow();
        assertThat(identity.overloadedFunction())
                .containsSame((IOverloadedFunctionFragment)program.statements().get(0));
        assertThat(identity.typeArguments()).containsExactly(INT);
        final IFunctionDefinitionFragment instance = program.definition(identity);
        final IIfLetFragment ifLet = (IIfLetFragment)instance.body().statements().get(0);
        final IReturnFragment inner = (IReturnFragment)ifLet.thenBlock().statements().get(0);
        final IFunctionCallFragment call = (IFunctionCallFragment)inner.value().orElseThrow();
        assertThat(((IFunctionReferenceFragment)call.callee()).identity()).contains(identity);
        assertThat(program.definitions()).containsOnlyKeys(identity);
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
