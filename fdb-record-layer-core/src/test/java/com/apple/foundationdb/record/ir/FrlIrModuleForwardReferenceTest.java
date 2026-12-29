/*
 * FrlIrModuleForwardReferenceTest.java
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
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for references to later members of a module: the checker declares the signatures of all members of the block
 * of a module first, and then checks the bodies in the order of the text, so each member can refer to each other
 * member of the block.
 */
class FrlIrModuleForwardReferenceTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final String RECURSION_END = " cannot be lowered: lowering inlines each call, and FRL-IR has no "
            + "real calls yet";

    @Test
    void parseProgramMemberCallsLaterMember() {
        final IProgramFragment program = parseProgram("""
                package com.apple
                module m {
                    func f(_ x: int) -> int { return g(x) }
                    func g(_ x: int) -> int { return x }
                }
                let y = m.f(1)""");
        // the body of f names g by its identity, before the checker has checked the body of g
        final List<IStatementFragment> members = members(program);
        final IFunctionReferenceFragment g = callee(value((IFunctionDefinitionFragment)members.get(0)));
        assertThat(g.identity()).contains(IFunctionIdentityFragment.of((IFunctionDefinitionFragment)members.get(1)));
        assertThat(program.definition(g.identity().orElseThrow())).isSameAs(members.get(1));
        assertThat(Lowering.lower(program).statements()).isNotEmpty();
    }

    @Test
    void parseProgramMemberUsesLaterTypeAlias() {
        final IProgramFragment program = parseProgram("""
                module m {
                    func amountOf(_ x: money) -> bigint { return x.amount }
                    typealias money = record<amount: bigint, currency: string>
                }""");
        final IFunctionDefinitionFragment amountOf = (IFunctionDefinitionFragment)members(program).get(0);
        assertThat(amountOf.parameters().get(0).type()).isInstanceOfSatisfying(IRecordType.class,
                record -> assertThat(record.fields().get(0).type()).isEqualTo(BIGINT));
    }

    @Test
    void parseProgramTypeAliasCycleFails() {
        // the type of a reads b, whose type reads a again
        assertThatThrownBy(() -> parseProgram("""
                module m {
                    typealias a = [b]
                    typealias b = [a]
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a type alias cannot contain itself, also not through other aliases");
        assertThatThrownBy(() -> parseProgram("""
                module m {
                    typealias a = [a]
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a type alias cannot contain itself, also not through other aliases");
    }

    @Test
    void parseProgramMemberUsesOperatorOfLaterMember() {
        // step 1 declares the symbolic operator of plus, so the body of twice can use it
        final IProgramFragment program = parseProgram("""
                module m {
                    func twice(_ a: int) -> int { return a + a }
                    @infix("+") extern func plus(_ a: int, _ b: int) -> int
                }""");
        final IFunctionReferenceFragment plus = callee(value((IFunctionDefinitionFragment)members(program).get(0)));
        assertThat(plus.name()).isEqualTo("plus");
    }

    @Test
    void parseProgramGenericFunctionsThatCallEachOtherAreTemplates() {
        // the probe of a needs the probe of b, whose body refers to a while the probe of a runs: so a counts as a
        // template there, and both are templates
        final String module = """
                module m {
                    func a<T>(_ x: T) -> int { return b(x) }
                    func b<T>(_ x: T) -> int { return a(x) }
                }
                """;
        assertThat(members(parseProgram(module))).allMatch(IFunctionTemplateFragment.class::isInstance);
        // their template instances for int need each other, which checks, but lowering cannot inline the recursion
        final IProgramFragment program = parseProgram(module + "let n = m.a(1)");
        assertThatThrownBy(() -> Lowering.lower(program))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the recursion a(_:) for int calls b(_:) for int calls a(_:) for int" + RECURSION_END);
    }

    @Test
    void parseProgramMutualReferencesWithoutCycleOfInstancesLower() {
        // as compare on nested records: depth for an array calls inner for the element type, which calls depth for
        // that type, down to the variant for int; each template instance has other type arguments, so the chain ends
        final IProgramFragment program = parseProgram("""
                module m {
                    overloaded func depth<A>(_ x: A) {
                        variant <int> -> int { return 0 }
                        variant<T> <[T]> -> int { return inner(x[0]) }
                    }
                    func inner<T>(_ x: T) -> int { return depth(x) }
                }
                let d = m.depth([[1]])""");
        assertThat(program.definitions().keySet().stream().filter(IFunctionIdentityFragment::isInstance))
                .extracting(IFunctionIdentityFragment::name)
                .containsExactly("depth", "inner", "depth", "inner");
        assertThat(Lowering.lower(program).statements()).isNotEmpty();
    }

    @Test
    void parseProgramConcreteVariantCallsLaterVariant() {
        // F1 case A: in a module, a variant sees each other variant of its overloaded function
        final IProgramFragment program = parseProgram("""
                module m {
                    overloaded func h<A>(_ x: A) {
                        variant <int> -> bigint {
                            let b: bigint = 1
                            return h(b)
                        }
                        variant <bigint> -> bigint { return x }
                    }
                }""");
        final IOverloadedFunctionBlockFragment h = (IOverloadedFunctionBlockFragment)members(program).get(0);
        final IFunctionDefinitionFragment hOfInt = (IFunctionDefinitionFragment)h.variants().get(0);
        final IReturnFragment aReturn = (IReturnFragment)hOfInt.body().statements().get(1);
        final IFunctionReferenceFragment hOfBigint =
                (IFunctionReferenceFragment)((IFunctionCallFragment)aReturn.value().orElseThrow()).callee();
        assertThat(hOfBigint.identity().orElseThrow().key()).containsExactly(BIGINT);
    }

    @Test
    void parseProgramTemplateInstanceInModuleChoosesLaterVariant() {
        // F1 case G in a module: the template instance of q<T?> for int, which early needs, is checked when the module
        // is complete, so q(v) chooses the variant q<int> and not the template instance itself
        final IProgramFragment program = parseProgram("""
                module m {
                    overloaded func q<A>(_ x: A) {
                        variant<T> <T?> -> int {
                            if let v = x {
                                return q(v)
                            }
                            return 0
                        }
                        variant <int> -> int { return 1 }
                    }
                    func early(_ k: int?) -> int { return q(k) }
                }""");
        assertThat(program.definitions().keySet())
                .filteredOn(IFunctionIdentityFragment::isInstance)
                .singleElement()
                .satisfies(instance -> assertThat(instance.typeArguments()).containsExactly(INT));
        assertThat(program.definitions().keySet())
                .anySatisfy(identity -> assertThat(identity.key()).containsExactly(INT));
        assertThat(Lowering.lower(program).statements()).isNotEmpty();
    }

    @Test
    void parseProgramErrorInBodyThatReferenceProbesNamesFunction() {
        // the reference in the body of f probes the body of g, which fails during the check of f
        assertThatThrownBy(() -> parseProgram("""
                module m {
                    func f(_ x: int) -> int { return g(x) }
                    func g<T>(_ x: T) -> int {
                        let n: int = "text"
                        return n
                    }
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the expression of a let must be of the type stated for the variable or of a subtype of it "
                        + "(in the body of g(_:))");
    }

    @Test
    void parseProgramCallCycleOfMembersFailsInLowering() {
        // in a module, a member can call itself and a later member; the program checks, but lowering inlines each call
        final IProgramFragment cycle = parseProgram("""
                module m {
                    func f(_ x: int) -> int { return g(x) }
                    func g(_ x: int) -> int { return f(x) }
                }
                let y = m.f(1)""");
        assertThatThrownBy(() -> Lowering.lower(cycle))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the recursion f(_:) calls g(_:) calls f(_:)" + RECURSION_END);
        final IProgramFragment itself = parseProgram("""
                module m {
                    func f(_ x: int) -> int { return f(x) }
                }""");
        assertThatThrownBy(() -> Lowering.lower(itself))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the recursion f(_:) calls f(_:)" + RECURSION_END);
    }

    @Nonnull
    private static List<IStatementFragment> members(@Nonnull final IProgramFragment program) {
        return program.statements()
                .stream()
                .filter(IModuleBlockFragment.class::isInstance)
                .map(IModuleBlockFragment.class::cast)
                .findFirst()
                .orElseThrow()
                .members();
    }

    /**
     * Returns the value of the return of a body that is a single return.
     */
    @Nonnull
    private static IFunctionCallFragment value(@Nonnull final IFunctionDefinitionFragment function) {
        return (IFunctionCallFragment)FrlIrParsing.returnedValue(function);
    }

    @Nonnull
    private static IFunctionReferenceFragment callee(@Nonnull final IFunctionCallFragment call) {
        return (IFunctionReferenceFragment)call.callee();
    }
}
