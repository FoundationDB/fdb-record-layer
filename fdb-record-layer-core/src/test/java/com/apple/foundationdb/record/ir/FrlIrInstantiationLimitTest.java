/*
 * FrlIrInstantiationLimitTest.java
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

import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the limit of the nesting of template instances, see {@link FrlIrOptions#maxInstantiationDepth()}. The
 * checker checks the template instances that a statement needs after the statement, level by level, so a chain of
 * template instances that does not end fails at the limit instead of without end.
 */
class FrlIrInstantiationLimitTest {
    /**
     * A variant whose template instance for {@code T} needs the template instance for {@code [T]}, so the chain of
     * template instances does not end.
     */
    private static final String GROW = """
            overloaded func grow<A>(_ x: A) {
                variant<T> <T> -> int { return grow([x]) }
            }
            """;

    /**
     * Variants whose template instance for an array needs the template instance for the element type, down to the
     * concrete variant for {@code int}: a call with {@code [[[1]]]} needs three nested template instances.
     */
    private static final String DEPTH = """
            overloaded func depth<A>(_ x: A) {
                variant <int> -> int { return 0 }
                variant<T> <[T]> -> int { return depth(x[0]) }
            }
            let d = depth([[[1]]])""";

    private static final String LIMIT_START = "the template instances are nested more than ";
    private static final String LIMIT_END = " levels deep, and the check of each one needs the next one: ";

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void parseProgramChainOfInstancesWithoutEndFailsAtLimit() {
        // the message names the first template instances of the chain
        assertThatThrownBy(() -> parseProgram(GROW + "let n = grow(1)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(LIMIT_START + FrlIrOptions.DEFAULT_MAX_INSTANTIATION_DEPTH + LIMIT_END
                        + "grow(_:) for int; grow(_:) for [int]; grow(_:) for [[int]]; …");
    }

    @Test
    void parseProgramChainOfInstancesWithinLimitChecks() {
        // the three template instances are nested three levels deep, which a limit of 3 allows; the table also has the
        // concrete variant for int, which is no template instance
        final IProgramFragment program =
                parseProgram(DEPTH, FrlIrOptions.newBuilder().setMaxInstantiationDepth(3).build());
        assertThat(program.definitions().keySet().stream()
                .filter(IFunctionIdentityFragment::isInstance)
                .map(IFunctionIdentityFragment::typeArguments)
                .map(List::toString)
                .collect(Collectors.toList()))
                .containsExactly("[[[int]]]", "[[int]]", "[int]");
    }

    @Test
    void parseProgramChainOfInstancesAboveLimitFails() {
        // the chain has three template instances, the two that the limit allows and the one above it, and the message
        // names all of them
        assertThatThrownBy(() -> parseProgram(DEPTH, FrlIrOptions.newBuilder().setMaxInstantiationDepth(2).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(LIMIT_START + 2 + LIMIT_END
                        + "depth(_:) for [[int]]; depth(_:) for [int]; depth(_:) for int");
    }

    @Test
    void parseProgramErrorInNeededInstanceNamesInstancesThatNeedIt() {
        // the template instance of same for double is checked after the template instance of both for double, which
        // needs it, and not inside that check; the message names both template instances, the inner one first
        assertThatThrownBy(() -> parseProgram("""
                overloaded func eq<A, B>(_ a: A, _ b: B) {
                    extern variant <int, int> -> boolean
                }
                func same<T>(_ a: T, _ b: T) -> boolean { return eq(a, b) }
                func both<T>(_ a: T, _ b: T) -> boolean { return same(a, b) }
                let x = both(1.5, 2.5)"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no variant of the overloaded function fits the types of the call or the reference "
                        + "(in the template instance of same(_:_:) for double) "
                        + "(in the template instance of both(_:_:) for double)");
    }

    @Test
    void parseProgramErrorOfStatementComesBeforeErrorOfInstance() {
        // the statement binds the value of a function without a result, which fails before the check of the template
        // instance that the statement needs, whose pack loop needs two records of the same length
        assertThatThrownBy(() -> parseProgram("""
                func pairs<each A, each B>(_ a: record<repeat each A>, _ b: record<repeat each B>) -> void {
                    for (x, y) in repeat (each a, each b) {
                    }
                }
                let p = pairs((a: 1, b: 2), (c: 3))"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("void is only a result type");
    }
}
