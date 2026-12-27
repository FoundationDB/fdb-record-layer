/*
 * FrlIrVariantSearchLimitTest.java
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
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.annotation.Nonnull;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static com.apple.foundationdb.record.ir.FrlIrParsing.referencedFunction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the limit of the variant search, see {@link FrlIrOptions#maxVariantSearchNodes()}. The search tries the
 * combinations of the variants of the choices that the minimum cut cannot make, and each call of the search method is
 * one node.
 */
class FrlIrVariantSearchLimitTest {
    /**
     * Three variants whose nullabilities form two groups: the minimum cut cannot express three combinations of two
     * groups, so the choice needs the search. The search tries the three variants, so it needs four nodes: one for the
     * choice and one for each variant. Each variant fits {@code m(k, k)}, and {@code m<int, int>} has no nullability
     * difference, so the search takes it.
     */
    private static final String THREE_VARIANTS = """
            overloaded func m<A, B>(_ a: A, _ b: B)
            extern variant func m<int?, int?>(_ a: int?, _ b: int?) -> int
            extern variant func m<int, int?>(_ a: int, _ b: int?) -> int
            extern variant func m<int, int>(_ a: int, _ b: int) -> int
            let k = 1
            let r = m(k, k)
            """;

    @Test
    void searchWithinLimitChoosesVariant() {
        final IProgramFragment program = parseProgram(THREE_VARIANTS,
                FrlIrOptions.newBuilder().setMaxVariantSearchNodes(4).build());
        assertThat(chosenKey(program, "r")).isEqualTo(ImmutableList.of(parseType("int"), parseType("int")));
    }

    @Test
    void searchAboveLimitFails() {
        assertThatThrownBy(() -> parseProgram(THREE_VARIANTS,
                FrlIrOptions.newBuilder().setMaxVariantSearchNodes(3).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TypeInference.SEARCH_LIMIT_START + 3 + TypeInference.SEARCH_LIMIT_END);
    }

    /**
     * Two variants that tie for each of 24 calls in one statement: without a limit, the search tries all 2^24
     * combinations before it reports the ambiguity. With the default limit, the check stops after 1,024 nodes.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void searchOfManyAmbiguousCallsStopsAtDefaultLimit() {
        final String calls = String.join(", ", Collections.nCopies(24, "m(k, k)"));
        assertThatThrownBy(() -> parseProgram("""
                overloaded func m<A, B>(_ a: A, _ b: B)
                extern variant func m<int?, int>(_ a: int?, _ b: int) -> int
                extern variant func m<int, int?>(_ a: int, _ b: int?) -> int
                let k = 1
                let r = [""" + calls + "]"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TypeInference.SEARCH_LIMIT_START + FrlIrOptions.DEFAULT_MAX_VARIANT_SEARCH_NODES
                        + TypeInference.SEARCH_LIMIT_END);
    }

    /**
     * Returns the key of the variant that the call in the {@code let} of the given name calls.
     */
    @Nonnull
    private static List<IType> chosenKey(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        final ILetFragment let = program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(candidate -> candidate.name().equals(name))
                .findFirst()
                .orElseThrow();
        final IFunctionReferenceFragment callee =
                (IFunctionReferenceFragment)((IFunctionCallFragment)let.expression()).callee();
        final IOverloadedFunctionFragment.Variant variant = referencedFunction(program, callee).variant().orElseThrow();
        return variant.typeArguments();
    }
}
