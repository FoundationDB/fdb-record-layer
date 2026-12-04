/*
 * ResolutionTest.java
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

package com.apple.foundationdb.record.ir.resolution;

import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.ICaptureReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.ILocalReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.resolution.Resolution.resolve;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link Resolution}: the addresses of references to variables, and the captures of closures and stream
 * blocks.
 */
class ResolutionTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType INT_TO_INT = new IFunctionType(false, ImmutableList.of(INT), INT);

    /**
     * A stream block with a consume that has a state, and whose cases bind the element and the reason.
     */
    static final String CONSUME_WITH_STATE = """
            extern func next(_ n: bigint, _ v: int) -> bigint
            extern func ints() -> stream<int>
            let s = ints()
            let t = stream {
                consume s with total: bigint = 0 {
                    case .value(v):
                        continue next(total, v)
                    case .end:
                        yield total
                    case .stopped(reason):
                        yield break reason
                }
            }""";

    @Test
    void resolveClosureCapturesVariableOfProgramAndLoopVariableHidesIt() {
        final IProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                extern func applyTwice(_ f: (int) -> int, _ x: int) -> int
                let a = 1
                let f = { (x: int) -> int in plus(x, a) }
                for a in [10, 20] {
                    let b = applyTwice(f, a)
                }
                plus(a, 2)"""));
        // the closure copies a from slot 0 of the program, and its body reads its parameter x at slot 0 and a as its
        // capture 0
        final IClosureFragment closure = (IClosureFragment)value(program.statements().get(3));
        assertThat(closure.captures()).contains(ImmutableList.of(local("a", 0, 0)));
        assertThat(arguments(closure.body().statements().get(0))).containsExactly(local("x", 0, 0), capture("a", 0));
        // in the body of the loop, f is in the program, one block out, and the loop variable a hides the a of the
        // program
        final IForFragment loop = (IForFragment)program.statements().get(4);
        assertThat(arguments(value(loop.body().statements().get(0))))
                .containsExactly(new ILocalReferenceFragment("f", INT_TO_INT, 1, 1), local("a", 0, 0));
        // after the loop, a is the a of the program again
        assertThat(arguments(program.statements().get(5)))
                .containsExactly(local("a", 0, 0), new ILiteralFragment(2, INT));
    }

    @Test
    void resolveInnerClosureCopiesCaptureOfOuterClosure() {
        final IProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let a = 1
                let f = { (x: int) in { (y: int) in plus(plus(x, y), a) } }"""));
        // a is a capture of both closures: the outer closure copies it from the program, and the inner closure copies
        // it from the captures of the outer closure, after the parameter x of the outer closure
        final IClosureFragment outer = (IClosureFragment)value(program.statements().get(2));
        assertThat(outer.captures()).contains(ImmutableList.of(local("a", 0, 0)));
        final IClosureFragment inner = (IClosureFragment)outer.body().statements().get(0);
        assertThat(inner.captures()).contains(ImmutableList.of(local("x", 0, 0), capture("a", 0)));
        final List<IExpressionFragment> arguments = arguments(inner.body().statements().get(0));
        assertThat(arguments(arguments.get(0))).containsExactly(capture("x", 0), local("y", 0, 0));
        assertThat(arguments.get(1)).isEqualTo(capture("a", 1));
    }

    @Test
    void resolveVariableOfBodyHidesCaptureFromNextStatementOn() {
        final IProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let a = 1
                let f = { () -> int in
                    let y = a
                    let a = 2
                    return plus(a, y)
                }"""));
        // before its let, a names the a of the program, which the closure captures; after its let, a names the
        // variable of the body, at slot 1 after y
        final IClosureFragment closure = (IClosureFragment)value(program.statements().get(2));
        assertThat(closure.captures()).contains(ImmutableList.of(local("a", 0, 0)));
        final List<IStatementFragment> body = closure.body().statements();
        assertThat(value(body.get(0))).isEqualTo(capture("a", 0));
        assertThat(arguments(((IReturnFragment)body.get(2)).value().orElseThrow()))
                .containsExactly(local("a", 0, 1), local("y", 0, 0));
    }

    @Test
    void resolveVariableOfBodyWithNameOfParameterTakesNextSlot() {
        final IProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let f = { (x: int) -> int in
                    let y = x
                    let x = 2
                    return plus(x, y)
                }"""));
        // the parameter x is at slot 0 and y at slot 1; the x of the body is at slot 2 and hides the parameter
        final IClosureFragment closure = (IClosureFragment)value(program.statements().get(1));
        assertThat(closure.captures()).contains(ImmutableList.of());
        final List<IStatementFragment> body = closure.body().statements();
        assertThat(value(body.get(0))).isEqualTo(local("x", 0, 0));
        assertThat(arguments(((IReturnFragment)body.get(2)).value().orElseThrow()))
                .containsExactly(local("x", 0, 2), local("y", 0, 1));
    }

    @Test
    void resolveDepthCountsBlocksWithTheirBoundVariables() {
        final IProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                extern func maybe() -> int?
                let a = 1
                for x in [1] {
                    if let n = maybe() {
                        let b = plus(n, plus(x, a))
                    }
                }"""));
        // the variable of the if let is in the then block, the loop variable in the body of the loop, one block out,
        // and a in the program, two blocks out
        final IForFragment loop = (IForFragment)program.statements().get(3);
        final IIfLetFragment ifLet = (IIfLetFragment)loop.body().statements().get(0);
        final List<IExpressionFragment> arguments = arguments(value(ifLet.thenBlock().statements().get(0)));
        assertThat(arguments.get(0)).isEqualTo(local("n", 0, 0));
        assertThat(arguments(arguments.get(1))).containsExactly(local("x", 1, 0), local("a", 2, 0));
    }

    @Test
    void resolveCasesOfConsumeHaveStateThenBinding() {
        final IProgramFragment program = resolve(parseProgram(CONSUME_WITH_STATE));
        // the stream block captures s; in each case, the state is at slot 0 and the binding of the case at slot 1
        final IStreamBlockFragment streamBlock = (IStreamBlockFragment)value(program.statements().get(3));
        final IType ints = new IStreamType(INT);
        assertThat(streamBlock.captures()).contains(ImmutableList.of(new ILocalReferenceFragment("s", ints, 0, 0)));
        final IConsumeFragment consume = (IConsumeFragment)streamBlock.body().statements().get(0);
        assertThat(consume.stream()).isEqualTo(new ICaptureReferenceFragment("s", ints, 0));
        final ILocalReferenceFragment total = new ILocalReferenceFragment("total", BIGINT, 0, 0);
        assertThat(arguments(((IContinueFragment)consume.valueCase().body().statements().get(0)).value()))
                .containsExactly(total, local("v", 0, 1));
        assertThat(((IYieldFragment)consume.endCase().orElseThrow().body().statements().get(0)).value())
                .isEqualTo(total);
        assertThat(((IYieldBreakFragment)consume.stoppedCase().body().statements().get(0)).reason())
                .contains(new ILocalReferenceFragment("reason", IConsumeFragment.STOP_REASON_TYPE, 0, 1));
    }

    @Test
    void resolveKeepsStatementWithoutReferenceAndGivesEveryClosureCaptures() {
        final IProgramFragment checked = parseProgram("""
                let a = 1
                let f = { (x: int) -> int in x }""");
        final IProgramFragment program = resolve(checked);
        assertThat(program.statements().get(0)).isSameAs(checked.statements().get(0));
        // the closure captures nothing, which differs from a closure before resolution
        assertThat(((IClosureFragment)value(program.statements().get(1))).captures()).contains(ImmutableList.of());
    }

    @Test
    void resolveIllFormedOrResolvedProgramFails() {
        // a reference must name a variable in scope, and it must have the type of the variable
        assertThatThrownBy(() -> resolve(new IProgramFragment(ImmutableList.of(
                new IAssignmentFragment("b", new IVariableReferenceFragment("a", INT))))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> resolve(new IProgramFragment(ImmutableList.of(
                new IAssignmentFragment("a", new ILiteralFragment(1, INT)),
                new IAssignmentFragment("b", new IVariableReferenceFragment("a", BIGINT))))))
                .isInstanceOf(IllegalArgumentException.class);
        // resolution resolves a program once
        final IProgramFragment resolved = resolve(parseProgram("let a = 1\nlet b = a"));
        assertThatThrownBy(() -> resolve(resolved)).isInstanceOf(IllegalArgumentException.class);
        final IProgramFragment closure = resolve(parseProgram("let f = { (x: int) -> int in x }"));
        assertThatThrownBy(() -> resolve(closure)).isInstanceOf(IllegalArgumentException.class);
    }

    @Nonnull
    private static ILocalReferenceFragment local(@Nonnull final String name, final int depth, final int slot) {
        return new ILocalReferenceFragment(name, INT, depth, slot);
    }

    @Nonnull
    private static ICaptureReferenceFragment capture(@Nonnull final String name, final int index) {
        return new ICaptureReferenceFragment(name, INT, index);
    }

    @Nonnull
    private static IExpressionFragment value(@Nonnull final IStatementFragment assignment) {
        return ((IAssignmentFragment)assignment).expression();
    }

    @Nonnull
    private static List<IExpressionFragment> arguments(@Nonnull final IStatementFragment call) {
        return ((IFunctionCallFragment)call).arguments();
    }
}
