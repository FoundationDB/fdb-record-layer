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
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedCaptureReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedForFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLocalReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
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
 * Tests for {@link Resolution}: the addresses of references to variables, the numbers of slots of blocks and of the
 * program, the captures of closures and stream blocks, and the declarations that resolution drops. The resolved
 * program has no declarations, so the index of a statement in a resolved program does not count the declarations of
 * the text.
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
        final IResolvedProgramFragment program = resolve(parseProgram("""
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
        final IResolvedClosureFragment closure = (IResolvedClosureFragment)value(program.statements().get(1));
        assertThat(closure.captures()).containsExactly(local(0, 0));
        assertThat(arguments(closure.body().statements().get(0))).containsExactly(local(0, 0), capture(0));
        // in the body of the loop, f is in the program, one block out, and the loop variable a hides the a of the
        // program
        final IResolvedForFragment loop = (IResolvedForFragment)program.statements().get(2);
        assertThat(arguments(value(loop.body().statements().get(0))))
                .containsExactly(new IResolvedLocalReferenceFragment(INT_TO_INT, 1, 1), local(0, 0));
        // after the loop, a is the a of the program again
        assertThat(arguments(program.statements().get(3))).containsExactly(local(0, 0), new ILiteralFragment(2, INT));
    }

    @Test
    void resolveInnerClosureCopiesCaptureOfOuterClosure() {
        final IResolvedProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let a = 1
                let f = { (x: int) in { (y: int) in plus(plus(x, y), a) } }"""));
        // a is a capture of both closures: the outer closure copies it from the program, and the inner closure copies
        // it from the captures of the outer closure, after the parameter x of the outer closure
        final IResolvedClosureFragment outer = (IResolvedClosureFragment)value(program.statements().get(1));
        assertThat(outer.captures()).containsExactly(local(0, 0));
        final IResolvedClosureFragment inner = (IResolvedClosureFragment)outer.body().statements().get(0);
        assertThat(inner.captures()).containsExactly(local(0, 0), capture(0));
        final List<IExpressionFragment> arguments = arguments(inner.body().statements().get(0));
        assertThat(arguments(arguments.get(0))).containsExactly(capture(0), local(0, 0));
        assertThat(arguments.get(1)).isEqualTo(capture(1));
    }

    @Test
    void resolveVariableOfBodyHidesCaptureFromNextStatementOn() {
        final IResolvedProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let a = 1
                let f = { () -> int in
                    let y = a
                    let a = 2
                    return plus(a, y)
                }"""));
        // before its let, a names the a of the program, which the closure captures; after its let, a names the
        // variable of the body, at slot 1 after y
        final IResolvedClosureFragment closure = (IResolvedClosureFragment)value(program.statements().get(1));
        assertThat(closure.captures()).containsExactly(local(0, 0));
        final List<IStatementFragment> body = closure.body().statements();
        assertThat(value(body.get(0))).isEqualTo(capture(0));
        assertThat(arguments(((IReturnFragment)body.get(2)).value().orElseThrow()))
                .containsExactly(local(0, 1), local(0, 0));
    }

    @Test
    void resolveVariableOfBodyWithNameOfParameterTakesNextSlot() {
        final IResolvedProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let f = { (x: int) -> int in
                    let y = x
                    let x = 2
                    return plus(x, y)
                }"""));
        // the parameter x is at slot 0 and y at slot 1; the x of the body is at slot 2 and hides the parameter
        final IResolvedClosureFragment closure = (IResolvedClosureFragment)value(program.statements().get(0));
        assertThat(closure.captures()).isEmpty();
        final List<IStatementFragment> body = closure.body().statements();
        assertThat(value(body.get(0))).isEqualTo(local(0, 0));
        assertThat(arguments(((IReturnFragment)body.get(2)).value().orElseThrow()))
                .containsExactly(local(0, 2), local(0, 1));
    }

    @Test
    void resolveDepthCountsBlocksWithTheirBoundVariables() {
        final IResolvedProgramFragment program = resolve(parseProgram("""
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
        final IResolvedForFragment loop = (IResolvedForFragment)program.statements().get(1);
        final IResolvedIfLetFragment ifLet = (IResolvedIfLetFragment)loop.body().statements().get(0);
        final List<IExpressionFragment> arguments = arguments(value(ifLet.thenBlock().statements().get(0)));
        assertThat(arguments.get(0)).isEqualTo(local(0, 0));
        assertThat(arguments(arguments.get(1))).containsExactly(local(1, 0), local(2, 0));
    }

    @Test
    void resolveCasesOfConsumeHaveStateThenBinding() {
        final IResolvedProgramFragment program = resolve(parseProgram(CONSUME_WITH_STATE));
        // the stream block captures s; in each case, the state is at slot 0 and the binding of the case at slot 1
        final IResolvedStreamBlockFragment streamBlock =
                (IResolvedStreamBlockFragment)value(program.statements().get(1));
        final IType ints = new IStreamType(INT);
        assertThat(streamBlock.captures()).containsExactly(new IResolvedLocalReferenceFragment(ints, 0, 0));
        final IResolvedConsumeFragment consume = (IResolvedConsumeFragment)streamBlock.body().statements().get(0);
        assertThat(consume.stream()).isEqualTo(new IResolvedCaptureReferenceFragment(ints, 0));
        final IResolvedLocalReferenceFragment total = new IResolvedLocalReferenceFragment(BIGINT, 0, 0);
        assertThat(arguments(((IContinueFragment)consume.valueCase().statements().get(0)).value()))
                .containsExactly(total, local(0, 1));
        assertThat(((IYieldFragment)consume.endCase().orElseThrow().statements().get(0)).value()).isEqualTo(total);
        assertThat(((IYieldBreakFragment)consume.stoppedCase().statements().get(0)).reason())
                .contains(new IResolvedLocalReferenceFragment(IConsumeFragment.STOP_REASON_TYPE, 0, 1));
    }

    @Test
    void resolveKeepsExpressionWithoutReferenceAndResolvesEveryClosure() {
        final IProgramFragment checked = parseProgram("""
                let a = 1
                let f = { (x: int) -> int in x }""");
        final IResolvedProgramFragment program = resolve(checked);
        assertThat(value(program.statements().get(0)))
                .isSameAs(((IAssignmentFragment)checked.statements().get(0)).expression());
        // the closure captures nothing, but it is a resolved closure, with its captures
        assertThat(((IResolvedClosureFragment)value(program.statements().get(1))).captures()).isEmpty();
    }

    @Test
    void resolveDropsDeclarationsOfProgramAndOfBlocks() {
        // a declaration does not run, so the resolved program has only its code: the lets of the program, and in the
        // closure the let and the return, without the definition of g
        final IResolvedProgramFragment program = resolve(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                typealias number = int
                let a: number = 1
                let f = { (x: int) -> int in
                    func g() -> int { plus(x, a) }
                    let y = x
                    return y
                }"""));
        assertThat(program.statements()).hasSize(2).allMatch(IResolvedAssignmentFragment.class::isInstance);
        final IResolvedClosureFragment closure = (IResolvedClosureFragment)value(program.statements().get(1));
        assertThat(closure.body().statements())
                .containsExactly(new IResolvedAssignmentFragment(local(0, 0)), new IReturnFragment(local(0, 1)));
        assertThat(closure.captures()).isEmpty();
    }

    @Test
    void resolveGivesProgramAndEachBlockItsNumberOfSlots() {
        // a block has a slot for each variable that its construct binds and one for each of its lets; the let in the
        // if has a block of its own, so it has no slot in the program, and the same holds for the loop variable
        final IResolvedProgramFragment program = resolve(parseProgram("""
                extern func isPositive(_ x: int) -> boolean
                let a = 1
                if isPositive(a) {
                    let b = 2
                }
                let c = 3
                for x in [1] {
                    let y = x
                    let z = y
                }
                let f = { (p: int, q: int) -> int in
                    let r = p
                    return q
                }"""));
        assertThat(program.slotCount()).isEqualTo(3);
        assertThat(((IResolvedBlockFragment)((IIfFragment)program.statements().get(1)).thenBlock()).slotCount())
                .isEqualTo(1);
        assertThat(((IResolvedForFragment)program.statements().get(3)).body().slotCount()).isEqualTo(3);
        assertThat(((IResolvedClosureFragment)value(program.statements().get(4))).body().slotCount()).isEqualTo(3);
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
        // resolution resolves a program once, so the statements of a resolved program cannot be resolved again
        final IResolvedProgramFragment resolved = resolve(parseProgram("let a = 1\nlet b = a"));
        assertThatThrownBy(() -> resolve(new IProgramFragment(resolved.statements())))
                .isInstanceOf(IllegalArgumentException.class);
        // a resolved closure and a resolved stream block cannot be resolved again either, also outside of a let
        final IResolvedProgramFragment closure = resolve(parseProgram("let f = { (x: int) -> int in 1 }"));
        assertThatThrownBy(() -> resolve(new IProgramFragment(ImmutableList.of(value(closure.statements().get(0))))))
                .isInstanceOf(IllegalArgumentException.class);
        final IResolvedProgramFragment streamBlock = resolve(parseProgram("let s = stream {\n    yield 1\n}"));
        assertThatThrownBy(() -> resolve(new IProgramFragment(
                ImmutableList.of(value(streamBlock.statements().get(0)))))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void resolveGivesVariableAndStateTheirOwnTypes() {
        // a variable and a state can have a supertype of the type of their value, and a reference to them has their
        // type; resolution declares their slots with that type, so the references resolve. Checking cannot make such
        // a program before a value of a type that is not nullable can stand for a nullable value, so the test builds
        // the fragments of
        //     let a = 1
        //     let s = stream { yield 1 }
        //     let x: int? = a
        //     let y = x
        //     stream { consume s with n: int? = a { case .value(v): continue n case .stopped(reason): yield break } }
        final IType nullableInt = INT.withNullability(true);
        final IVariableReferenceFragment a = new IVariableReferenceFragment("a", INT);
        final IConsumeFragment consume = new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(INT)),
                new IConsumeFragment.State("n", nullableInt, a),
                new IConsumeFragment.Case("v", new ICheckedBlockFragment(ImmutableList.of(
                        new IContinueFragment(new IVariableReferenceFragment("n", nullableInt))))),
                null,
                new IConsumeFragment.Case("reason",
                        new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)))));
        final IResolvedProgramFragment program = resolve(new IProgramFragment(ImmutableList.of(
                new IAssignmentFragment("a", new ILiteralFragment(1, INT)),
                new IAssignmentFragment("s", new IStreamBlockFragment(INT,
                        new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(new ILiteralFragment(1, INT)))))),
                new IAssignmentFragment("x", nullableInt, a),
                new IAssignmentFragment("y", new IVariableReferenceFragment("x", nullableInt)),
                new IStreamBlockFragment(INT, new ICheckedBlockFragment(ImmutableList.of(consume))))));
        assertThat(value(program.statements().get(2)).type()).isEqualTo(INT);
        assertThat(value(program.statements().get(3))).isEqualTo(new IResolvedLocalReferenceFragment(nullableInt, 0, 2));
        final IResolvedConsumeFragment resolvedConsume = (IResolvedConsumeFragment)
                ((IResolvedStreamBlockFragment)program.statements().get(4)).body().statements().get(0);
        assertThat(resolvedConsume.stateType()).contains(nullableInt);
        assertThat(resolvedConsume.initialState().orElseThrow().type()).isEqualTo(INT);
        assertThat(resolvedConsume.valueCase().statements())
                .containsExactly(new IContinueFragment(new IResolvedLocalReferenceFragment(nullableInt, 0, 0)));
        // a reference of the type of the value, not of the variable, does not resolve
        assertThatThrownBy(() -> resolve(new IProgramFragment(ImmutableList.of(
                new IAssignmentFragment("a", new ILiteralFragment(1, INT)),
                new IAssignmentFragment("x", nullableInt, a),
                new IAssignmentFragment("y", new IVariableReferenceFragment("x", INT))))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Nonnull
    private static IResolvedLocalReferenceFragment local(final int depth, final int slot) {
        return new IResolvedLocalReferenceFragment(INT, depth, slot);
    }

    @Nonnull
    private static IResolvedCaptureReferenceFragment capture(final int index) {
        return new IResolvedCaptureReferenceFragment(INT, index);
    }

    @Nonnull
    private static IExpressionFragment value(@Nonnull final IStatementFragment assignment) {
        return ((IResolvedAssignmentFragment)assignment).expression();
    }

    @Nonnull
    private static List<IExpressionFragment> arguments(@Nonnull final IStatementFragment call) {
        return ((IFunctionCallFragment)call).arguments();
    }
}
