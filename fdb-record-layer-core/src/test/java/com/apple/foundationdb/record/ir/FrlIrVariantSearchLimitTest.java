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
 * Tests the components of a statement and the limit of the searches of the checker, see
 * {@link FrlIrOptions#maxVariantSearchNodes()}. The checker splits a statement into components, and it searches each
 * component alone: the variants of its choices, and the values of its open nullabilities. Each search is a recursive
 * method, and the limit holds for the number of calls of each search.
 */
class FrlIrVariantSearchLimitTest {
    /**
     * Three variants of one overloaded function. The search tries the three variants, so the search method needs four
     * calls: one without a variant and one for each variant. Each variant fits {@code m(k, k)}, and {@code m<int, int>}
     * has no nullability difference, so the search takes it.
     */
    private static final String THREE_VARIANTS = """
            overloaded func m<A, B>(_ a: A, _ b: B) {
                extern variant <int?, int?> -> int
                extern variant <int, int?> -> int
                extern variant <int, int> -> int
            }
            let k = 1
            let r = m(k, k)
            """;

    /**
     * An overloaded function with three variants, for the tests of the components of a statement.
     */
    private static final String IF_NULL = """
            overloaded func ifNull<A, B>(_ value: A, _ otherwise: B) {
                extern variant <int, int> -> int
                extern variant <int?, int> -> int
                extern variant <int?, int?> -> int?
            }
            """;

    /**
     * A generic function and two values, for the tests of the search for the values of nullabilities.
     */
    private static final String ID = """
            extern func id<T>(_ x: T) -> T
            let k: int = 1
            let j: int? = null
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
     * combinations before it reports the ambiguity. With the default limit, the check stops after 1,024 calls of the
     * search method.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void searchOfManyAmbiguousCallsStopsAtDefaultLimit() {
        final String calls = String.join(", ", Collections.nCopies(24, "m(k, k)"));
        assertThatThrownBy(() -> parseProgram("""
                overloaded func m<A, B>(_ a: A, _ b: B) {
                    extern variant <int?, int> -> int
                    extern variant <int, int?> -> int
                }
                let k = 1
                let r = [""" + calls + "]"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TypeInference.SEARCH_LIMIT_START + FrlIrOptions.DEFAULT_MAX_VARIANT_SEARCH_NODES
                        + TypeInference.SEARCH_LIMIT_END);
    }

    /**
     * Two calls that share no variable are two components. Each component has one choice with three fitting variants,
     * so its search needs four calls of the search method, and a limit of four suffices. One search over both choices
     * would need seven calls of the search method: one without a variant, one for the first variant of the first
     * choice, three for the variants of the second choice after it, and two for the other variants of the first choice,
     * which stop at their nullable literals.
     */
    @Test
    void searchOfIndependentCallsSearchesEachComponentAlone() {
        final IProgramFragment program = parseProgram(IF_NULL + "let r = #record(a: ifNull(1, 0), b: ifNull(1, 0))",
                FrlIrOptions.newBuilder().setMaxVariantSearchNodes(4).build());
        assertThat(FrlIrPrinter.print(program)).contains("a: ifNull<int, int>(1, 0), b: ifNull<int, int>(1, 0)");
    }

    /**
     * The result of the inner call is the first argument of the outer call, so the two choices are one component, and
     * the search tries their combinations together. Four calls of the search method do not suffice for that.
     */
    @Test
    void searchOfNestedCallsSearchesOneComponent() {
        assertThatThrownBy(() -> parseProgram(IF_NULL + "let r = ifNull(ifNull(1, 0), 0)",
                FrlIrOptions.newBuilder().setMaxVariantSearchNodes(4).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TypeInference.SEARCH_LIMIT_START + 4 + TypeInference.SEARCH_LIMIT_END);
        assertThat(FrlIrPrinter.print(parseProgram(IF_NULL + "let r = ifNull(ifNull(1, 0), 0)")))
                .contains("ifNull<int, int>(ifNull<int, int>(1, 0), 0)");
    }

    /**
     * The limit also holds for the search for the values of open nullabilities. The statement has no overloaded
     * function, but the nullability of the type argument of {@code id} is open: "not nullable" gives a difference with
     * the element type, which {@code j} makes nullable, and "nullable" gives a difference with the type of {@code k}.
     * The search method needs three calls: one for the open nullability and one for each of its two values.
     */
    @Test
    void nullabilitySearchAboveLimitFails() {
        assertThatThrownBy(() -> parseProgram(ID + "let r = [id(k), j]",
                FrlIrOptions.newBuilder().setMaxVariantSearchNodes(2).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(TypeInference.SEARCH_LIMIT_START + 2 + TypeInference.SEARCH_LIMIT_END);
        assertThat(FrlIrPrinter.print(parseProgram(ID + "let r = [id(k), j]",
                FrlIrOptions.newBuilder().setMaxVariantSearchNodes(3).build())))
                .contains("id<int>(k)");
    }

    /**
     * Each call {@code id(k)} has two values for its type argument, and each value gives one difference. Swift takes
     * {@code Int} for each call in {@code [id(k), id(k), j]} with {@code k: Int} and {@code j: Int?}, as the Swift
     * compiler 6.4.2 shows. The checker takes the same for 100 calls, because the search tries "not nullable" first and
     * keeps no other values of the same cost.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void nullabilitySearchOfEqualCostsTakesNotNullable() {
        final String calls = String.join(", ", Collections.nCopies(100, "id(k)"));
        assertThat(FrlIrPrinter.print(parseProgram(ID + "let r = [" + calls + ", j]")))
                .contains("id<int>(k)")
                .doesNotContain("id<int?>");
    }

    /**
     * The parameter of the closure is an argument of 100 calls in one array with the element {@code j: int?}, so the
     * nullabilities of the parameter and of the 100 type arguments are one component. With a nullable parameter, all
     * type arguments are nullable, and the statement has no difference. Swift infers {@code (Int?) -> [Int?]} for the
     * closure {@code { v in [id(v), id(v), id(v), j] }}, as the Swift compiler 6.4.2 shows.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void nullabilitySearchOfClosureParameterTakesFewestDifferences() {
        final String calls = String.join(", ", Collections.nCopies(100, "id(v)"));
        assertThat(FrlIrPrinter.print(parseProgram(ID + "let e = { v in [" + calls + ", j] }")))
                .contains("(v: int?)")
                .contains("id<int?>(v)")
                .doesNotContain("id<int>(v)");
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
