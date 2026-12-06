/*
 * LoweringTest.java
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

package com.apple.foundationdb.record.ir.lowering;

import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link Lowering}: the new names of the variables, and the closures that replace the references to
 * functions that FRL-IR defines.
 */
class LoweringTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IFunctionType INT_TO_INT = new IFunctionType(false, ImmutableList.of(INT), INT);

    @Test
    void lowerGivesEachVariableNameWithNumberOfItsWrittenName() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let x = 1
                for x in [10, 20] {
                    let y = plus(x, 1)
                }
                plus(x, 2)"""));
        // the variable of the loop hides the first x only in the body of the loop
        assertThat(((IAssignmentFragment)program.statements().get(1)).name()).isEqualTo("x#1");
        final IForFragment loop = (IForFragment)program.statements().get(2);
        assertThat(loop.variable()).isEqualTo("x#2");
        final IAssignmentFragment y = (IAssignmentFragment)loop.body().statements().get(0);
        assertThat(y.name()).isEqualTo("y#1");
        assertThat(arguments(y.expression())).containsExactly(reference("x#2"), literal(1));
        assertThat(arguments((IExpressionFragment)program.statements().get(3)))
                .containsExactly(reference("x#1"), literal(2));
    }

    @Test
    void lowerGivesStateOfConsumeOneNameInAllCases() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func next(_ n: bigint, _ v: int) -> bigint
                extern func ints() -> stream<int>
                let t = stream {
                    consume ints() with total: bigint = 0 {
                        case .value(v):
                            continue next(total, v)
                        case .end:
                            yield total
                        case .stopped(reason):
                            yield break reason
                    }
                }"""));
        final IStreamBlockFragment streamBlock =
                (IStreamBlockFragment)((IAssignmentFragment)program.statements().get(2)).expression();
        final IConsumeFragment consume = (IConsumeFragment)streamBlock.body().statements().get(0);
        assertThat(consume.state().orElseThrow().name()).isEqualTo("total#1");
        assertThat(consume.valueCase().binding()).contains("v#1");
        assertThat(consume.stoppedCase().binding()).contains("reason#1");
        final IVariableReferenceFragment total = new IVariableReferenceFragment("total#1", BIGINT);
        assertThat(arguments(((IContinueFragment)consume.valueCase().body().statements().get(0)).value()))
                .containsExactly(total, reference("v#1"));
        assertThat(((IYieldFragment)consume.endCase().orElseThrow().body().statements().get(0)).value())
                .isEqualTo(total);
    }

    @Test
    void lowerReplacesCallOfFunctionWithCallOfClosureOfItsBody() {
        final IProgramFragment checked = parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func addOne(x: int) -> int {
                    let one = 1
                    return plus(x, one)
                }
                let y = addOne(x: 5)""");
        final IProgramFragment program = Lowering.lower(checked);
        // the definition does not run, so it stays as it is
        assertThat(program.statements().get(1)).isSameAs(checked.statements().get(1));
        final IFunctionCallFragment call =
                (IFunctionCallFragment)((IAssignmentFragment)program.statements().get(2)).expression();
        assertThat(call.arguments()).containsExactly(literal(5));
        final IClosureFragment closure = (IClosureFragment)call.callee();
        assertThat(closure.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
        assertThat(closure.resultType()).isEqualTo(INT);
        final List<IStatementFragment> body = closure.body().statements();
        assertThat(body.get(0)).isEqualTo(new IAssignmentFragment("one#1", literal(1)));
        // the call of the extern function in the body stays a call of its declaration
        final IFunctionCallFragment plus = (IFunctionCallFragment)((IReturnFragment)body.get(1)).value().orElseThrow();
        assertThat(((IFunctionReferenceFragment)plus.callee()).function()).isSameAs(checked.statements().get(0));
        assertThat(plus.arguments()).containsExactly(reference("x#1"), reference("one#1"));
    }

    @Test
    void lowerPutsTypeArgumentsOfReferenceInPlaceOfTypeParameters() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                func id<T>(x: T) -> T { x }
                let a = id(x: 5)
                let b = id(x: "b")"""));
        assertThat(callee(program.statements().get(1))).isEqualTo(new IClosureFragment(
                ImmutableList.of(new IClosureFragment.Parameter("x#1", INT)), INT,
                new ICheckedBlockFragment(ImmutableList.of(new IVariableReferenceFragment("x#1", INT)))));
        assertThat(callee(program.statements().get(2))).isEqualTo(new IClosureFragment(
                ImmutableList.of(new IClosureFragment.Parameter("x#1", STRING)), STRING,
                new ICheckedBlockFragment(ImmutableList.of(new IVariableReferenceFragment("x#1", STRING)))));
    }

    @Test
    void lowerSubstitutesTypeArgumentsInCopiesOfFunctionsThatGenericFunctionCalls() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                func id<T>(x: T) -> T { x }
                func pair<U>(y: U) -> [U] { [id(x: y), id(x: y)] }
                let z = pair(y: 7)"""));
        final IClosureFragment pair = (IClosureFragment)callee(program.statements().get(2));
        assertThat(pair.type()).isEqualTo(new IFunctionType(false, ImmutableList.of(INT), new IArrayType(false, INT)));
        // each call of id in the copy of pair calls a copy of id for int
        final IArrayConstructorFragment array = (IArrayConstructorFragment)pair.body().statements().get(0);
        assertThat(array.elements())
                .allSatisfy(element -> assertThat(((IFunctionCallFragment)element).callee().type())
                        .isEqualTo(INT_TO_INT));
    }

    @Test
    void lowerKeepsVariableOfFunctionWhereCallHasVariableOfSameName() {
        // the body of f names the x of the program; in the loop, the x of the loop hides the written name, but not
        // the new name
        final IProgramFragment program = Lowering.lower(parseProgram("""
                let x = 1
                func f() -> int { x }
                for x in [10, 20] {
                    let y = f()
                }"""));
        final IForFragment loop = (IForFragment)program.statements().get(2);
        assertThat(loop.variable()).isEqualTo("x#2");
        final IClosureFragment closure = (IClosureFragment)callee(loop.body().statements().get(0));
        assertThat(closure.body().statements()).containsExactly(reference("x#1"));
    }

    @Test
    void lowerNestedFunctionUsesVariableOfEnclosingClosure() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let f = { (x: int) -> int in
                    func g() -> int { plus(x, 1) }
                    return g()
                }"""));
        final IClosureFragment f = (IClosureFragment)((IAssignmentFragment)program.statements().get(1)).expression();
        assertThat(f.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
        final IReturnFragment aReturn = (IReturnFragment)f.body().statements().get(1);
        final IClosureFragment g = (IClosureFragment)((IFunctionCallFragment)aReturn.value().orElseThrow()).callee();
        assertThat(arguments((IExpressionFragment)g.body().statements().get(0)))
                .containsExactly(reference("x#1"), literal(1));
    }

    @Test
    void lowerReplacesFunctionAsValueWithClosure() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func twice(x: int) -> int { plus(x, x) }
                let g = twice
                let y = g(2)"""));
        final IClosureFragment closure =
                (IClosureFragment)((IAssignmentFragment)program.statements().get(2)).expression();
        assertThat(closure.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
        // a call of the variable stays a call of the variable
        assertThat(callee(program.statements().get(3))).isEqualTo(new IVariableReferenceFragment("g#1", INT_TO_INT));
    }

    @Test
    void lowerGenericFunctionOfStreamsGivesStreamBlockOfTypesOfReference() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                extern func ints() -> stream<int>
                func mapAll<T, R>(upstream: stream<T>, result: (T) -> R) -> stream<R> {
                    stream {
                        consume upstream {
                            case .value(next):
                                yield result(next)
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }
                let s = mapAll(upstream: ints(), result: { x in plus(x, 1) })"""));
        final IClosureFragment mapAll = (IClosureFragment)callee(program.statements().get(3));
        final IStreamBlockFragment streamBlock = (IStreamBlockFragment)mapAll.body().statements().get(0);
        assertThat(streamBlock.elementType()).isEqualTo(INT);
        final IConsumeFragment consume = (IConsumeFragment)streamBlock.body().statements().get(0);
        assertThat(consume.stream()).isEqualTo(new IVariableReferenceFragment("upstream#1", new IStreamType(INT)));
        assertThat(consume.valueCase().binding()).contains("next#1");
        // the closure argument is a closure of the program, so its parameter gets a new name as well
        final IClosureFragment result = (IClosureFragment)((IFunctionCallFragment)((IAssignmentFragment)program
                .statements().get(3)).expression()).arguments().get(1);
        assertThat(result.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
    }

    @Test
    void lowerProgramWithResolvedFragmentsFails() {
        final IProgramFragment resolved =
                new IProgramFragment(Resolution.resolve(parseProgram("let a = 1\nlet b = a")).statements());
        assertThatThrownBy(() -> Lowering.lower(resolved)).isInstanceOf(IllegalArgumentException.class);
    }

    @Nonnull
    private static IExpressionFragment callee(@Nonnull final IStatementFragment assignment) {
        return ((IFunctionCallFragment)((IAssignmentFragment)assignment).expression()).callee();
    }

    @Nonnull
    private static List<IExpressionFragment> arguments(@Nonnull final IExpressionFragment call) {
        return ((IFunctionCallFragment)call).arguments();
    }

    @Nonnull
    private static IVariableReferenceFragment reference(@Nonnull final String name) {
        return new IVariableReferenceFragment(name, INT);
    }

    @Nonnull
    private static ILiteralFragment literal(final int value) {
        return new ILiteralFragment(value, INT);
    }
}
