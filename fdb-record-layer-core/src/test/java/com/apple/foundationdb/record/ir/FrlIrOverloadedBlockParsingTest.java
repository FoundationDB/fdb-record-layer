/*
 * FrlIrOverloadedBlockParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.MoreCollectors;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the block of an overloaded function. One statement holds the overloaded function and all of its variants.
 * The block is complete at its closing brace. So each variant sees each other variant of the block, also at the top
 * level of a program, and each statement after the block sees all of them.
 */
class FrlIrOverloadedBlockParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final String RECURSION_END = " cannot be lowered: lowering inlines each call, and FRL-IR has no "
            + "real calls yet";

    @Test
    void parseProgramBlockHoldsOverloadedFunctionAndItsVariants() {
        // the variants are in the order of the block, and the variant part of each one refers to the overloaded
        // function of the block
        final IProgramFragment program = parseProgram("""
                overloaded func size<A>(_ a: A) {
                    extern variant <int> -> int
                    variant <string> -> int { return 1 }
                }""");
        assertThat(program.statements()).singleElement().isInstanceOf(IOverloadedFunctionBlockFragment.class);
        final IOverloadedFunctionBlockFragment size = (IOverloadedFunctionBlockFragment)program.statements().get(0);
        assertThat(size.variants()).satisfiesExactly(
                ofInt -> assertThat(ofInt).isInstanceOf(IFunctionDeclarationFragment.class),
                ofString -> assertThat(ofString).isInstanceOf(IFunctionDefinitionFragment.class));
        assertThat(size.variants()).allSatisfy(variant ->
                assertThat(variant.variant().orElseThrow().overloadedFunction()).isEqualTo(size.function()));
        assertThat(size.variants()).extracting(variant -> variant.variant().orElseThrow().typeArguments())
                .containsExactly(ImmutableList.of(INT), ImmutableList.of(STRING));
        // the parameters of a variant are those of the overloaded function, with the key in place of A
        assertThat(size.variants().get(1).parameters())
                .containsExactly(new IFunctionDefinitionFragment.Parameter(null, "a", STRING));
    }

    @Test
    void parseProgramVariantCallsLaterVariantOfBlockAtTopLevel() {
        // F1 case A at the top level: the variant for int calls the variant for bigint, which comes after it
        final IProgramFragment program = parseProgram("""
                overloaded func h<A>(_ x: A) {
                    variant <int> -> bigint {
                        let b: bigint = 1
                        return h(b)
                    }
                    variant <bigint> -> bigint { return x }
                }
                let y = h(1)""");
        final IOverloadedFunctionBlockFragment h = (IOverloadedFunctionBlockFragment)program.statements().get(0);
        final IFunctionDefinitionFragment hOfInt = (IFunctionDefinitionFragment)h.variants().get(0);
        final IReturnFragment aReturn = (IReturnFragment)hOfInt.body().statements().get(1);
        final IFunctionIdentityFragment hOfBigint = calleeIdentity(aReturn);
        assertThat(hOfBigint.key()).containsExactly(BIGINT);
        assertThat(program.definition(hOfBigint)).isSameAs(h.variants().get(1));
        assertThat(Lowering.lower(program).statements()).isNotEmpty();
    }

    @Test
    void parseProgramOperatorInVariantCallsLaterVariant() {
        // the operator of the overloaded function is in scope in the block, so x + x calls the later variant
        final IProgramFragment program = parseProgram("""
                @infix("+") overloaded func add<A, B>(a: A, b: B) {
                    variant <int, int> -> bigint {
                        let x: bigint = 1
                        return x + x
                    }
                    variant <bigint, bigint> -> bigint { return a }
                }""");
        final IOverloadedFunctionBlockFragment add = (IOverloadedFunctionBlockFragment)program.statements().get(0);
        final IFunctionDefinitionFragment addOfInts = (IFunctionDefinitionFragment)add.variants().get(0);
        assertThat(calleeIdentity((IReturnFragment)addOfInts.body().statements().get(1)).key())
                .containsExactly(BIGINT, BIGINT);
    }

    @Test
    void parseProgramVariantsOfBlockThatCallEachOtherFailInLowering() {
        // the checker accepts the recursion, but lowering inlines each call; the variants have one name, so the
        // message names each one with its key
        final IProgramFragment program = parseProgram("""
                overloaded func h<A>(_ x: A) {
                    variant <int> -> int {
                        let b: bigint = 1
                        return h(b)
                    }
                    variant <bigint> -> int { return h(1) }
                }
                let y = h(1)""");
        assertThatThrownBy(() -> Lowering.lower(program))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the recursion h<int>(_:) calls h<bigint>(_:) calls h<int>(_:)" + RECURSION_END);
    }

    @Test
    void parseProgramTemplateInstanceChoosesVariantOfBlockAtTopLevel() {
        // F1 case G at the top level: the block is complete before the checker checks the template instance of q<T?>
        // for int, so q(v) chooses the variant q<int>, and the template instance does not call itself
        final IProgramFragment program = parseProgram("""
                overloaded func q<A>(_ x: A) {
                    variant<T> <T?> -> int {
                        if let v = x {
                            return q(v)
                        }
                        return 0
                    }
                    variant <int> -> int { return 1 }
                }
                let k: int? = 5
                let early = q(k)""");
        final IFunctionIdentityFragment instance = program.definitions()
                .keySet()
                .stream()
                .filter(IFunctionIdentityFragment::isInstance)
                .collect(MoreCollectors.onlyElement());
        assertThat(instance.typeArguments()).containsExactly(INT);
        final IIfLetFragment ifLet = (IIfLetFragment)program.definition(instance).body().statements().get(0);
        final IFunctionIdentityFragment callee = calleeIdentity((IReturnFragment)ifLet.thenBlock().statements().get(0));
        assertThat(callee.isInstance()).isFalse();
        assertThat(callee.key()).containsExactly(INT);
        assertThat(Lowering.lower(program).statements()).isNotEmpty();
    }

    /**
     * Returns the identity of the function that the call of a return calls.
     */
    @Nonnull
    private static IFunctionIdentityFragment calleeIdentity(@Nonnull final IReturnFragment aReturn) {
        final IFunctionCallFragment call = (IFunctionCallFragment)aReturn.value().orElseThrow();
        return ((IFunctionReferenceFragment)call.callee()).identity().orElseThrow();
    }
}
