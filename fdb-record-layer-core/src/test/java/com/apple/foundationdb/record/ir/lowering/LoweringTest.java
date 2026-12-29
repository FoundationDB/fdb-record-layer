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

import com.apple.foundationdb.record.ir.FrlIrOptions;
import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IWhileFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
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
import java.util.regex.Pattern;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.returnedValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link Lowering} and its steps: the new names of the variables, the closures that replace the references
 * to functions that FRL-IR defines, the statements of the calls, see {@link Linearization}, and the statements of the
 * closures in place of their calls, see {@link Inlining}.
 */
class LoweringTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType BIGINT = new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    private static final IFunctionType INT_TO_INT = new IFunctionType(false, ImmutableList.of(INT), INT);

    /**
     * A chain of three functions that FRL-IR defines: the top level calls f, f calls g, g calls h, and h calls an
     * extern function, whose call is inside three inlined bodies.
     */
    private static final String CHAIN = """
            extern func plus(_ a: int, _ b: int) -> int
            func h(_ x: int) -> int { return plus(x, 1) }
            func g(_ x: int) -> int { return h(x) }
            func f(_ x: int) -> int { return g(x) }
            let y = f(1)""";

    @Test
    void replaceFunctionsChainAtInliningLimitLowers() {
        // the lets of the hoisted closures come before the statements, so the program has more statements than the text
        assertThat(Lowering.replaceFunctions(parseProgram(CHAIN),
                FrlIrOptions.newBuilder().setMaxInliningDepth(3).build()).statements()).hasSizeGreaterThan(5);
    }

    @Test
    void replaceFunctionsChainAboveInliningLimitFails() {
        // the reference of the top level to f has the chain f, g, h
        assertThatThrownBy(() -> Lowering.replaceFunctions(parseProgram(CHAIN),
                FrlIrOptions.newBuilder().setMaxInliningDepth(2).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(Lowering.INLINING_LIMIT_START + 2 + Lowering.INLINING_LIMIT_END
                        + "f(_:) calls g(_:) calls h(_:)");
    }

    @Test
    void replaceFunctionsLongChainAboveInliningLimitStartsWithFunctionOfReference() {
        // the reference in the body of h1 to h2 has the chain h2, h3, h4, h5, which is longer than 3; the message
        // starts with h1, whose body has the reference, and names the first four functions
        final IProgramFragment program = parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func h5(_ x: int) -> int { return plus(x, 1) }
                func h4(_ x: int) -> int { return h5(x) }
                func h3(_ x: int) -> int { return h4(x) }
                func h2(_ x: int) -> int { return h3(x) }
                func h1(_ x: int) -> int { return h2(x) }""");
        assertThatThrownBy(() -> Lowering.replaceFunctions(program,
                FrlIrOptions.newBuilder().setMaxInliningDepth(3).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(Lowering.INLINING_LIMIT_START + 3 + Lowering.INLINING_LIMIT_END
                        + "h1(_:) calls h2(_:) calls h3(_:) calls h4(_:) calls …");
    }

    @Test
    void replaceFunctionsTemplateInstanceThatCallsItselfFails() {
        // q has no variant for int, and an int is an int?, so the template instance of q<T?> for int calls itself; the
        // checker accepts the recursion, but lowering inlines each call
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
        assertThatThrownBy(() -> Lowering.replaceFunctions(program))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(Lowering.RECURSION_START + "q(_:) for int calls q(_:) for int" + Lowering.RECURSION_END);
    }

    @Test
    void replaceFunctionsRecursionThroughTwoTemplateInstancesFails() {
        // the template instance of p for int calls the template instance of q for int, which calls the template
        // instance of p for int again; a member of a module can refer to a later member, so the variant of p can call q
        final IProgramFragment program = parseProgram("""
                module m {
                    overloaded func p<A>(_ x: A) {
                        variant<T> <T?> -> int { return q(x) }
                    }
                    overloaded func q<A>(_ x: A) {
                        variant<T> <T?> -> int { return p(x) }
                    }
                }
                let k: int? = 5
                let a = m.p(k)""");
        assertThatThrownBy(() -> Lowering.replaceFunctions(program))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(Lowering.RECURSION_START + "p(_:) for int calls q(_:) for int calls p(_:) for int"
                        + Lowering.RECURSION_END);
    }

    @Test
    void lowerGivesEachVariableNameWithNumberOfItsWrittenName() {
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let x = 1
                for x in [10, 20] {
                    let y = plus(x, 1)
                }
                plus(x, 2)"""));
        // the variable of the loop hides the first x only in the body of the loop
        assertThat(((ILetFragment)program.statements().get(1)).name()).isEqualTo("x#1");
        final IForFragment loop = (IForFragment)program.statements().get(2);
        assertThat(loop.variable()).isEqualTo("x#2");
        final ILetFragment y = (ILetFragment)loop.body().statements().get(0);
        assertThat(y.name()).isEqualTo("y#1");
        assertThat(arguments(y.expression())).containsExactly(reference("x#2"), literal(1));
        assertThat(arguments((IExpressionFragment)program.statements().get(3)))
                .containsExactly(reference("x#1"), literal(2));
    }

    @Test
    void lowerGivesStateOfConsumeOneNameInAllCases() {
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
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
                (IStreamBlockFragment)((ILetFragment)program.statements().get(2)).expression();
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
        final IProgramFragment program = Lowering.replaceFunctions(checked);
        // the definition does not run, so it stays as it is
        assertThat(program.statements().get(1)).isSameAs(checked.statements().get(1));
        final IFunctionCallFragment call = (IFunctionCallFragment)let(program, "y").expression();
        assertThat(call.arguments()).containsExactly(literal(5));
        final IClosureFragment closure = hoistedClosure(program, call.callee());
        assertThat(closure.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
        assertThat(closure.resultType()).isEqualTo(INT);
        final List<IStatementFragment> body = closure.body().statements();
        assertThat(body.get(0)).isEqualTo(new ILetFragment("one#1", literal(1)));
        // the call of the extern function in the body stays a call of its declaration
        final IFunctionCallFragment plus = (IFunctionCallFragment)((IReturnFragment)body.get(1)).value().orElseThrow();
        assertThat(((IFunctionReferenceFragment)plus.callee()).function().orElseThrow())
                .isSameAs(checked.statements().get(0));
        assertThat(plus.arguments()).containsExactly(reference("x#1"), reference("one#1"));
    }

    @Test
    void lowerPutsTypeArgumentsOfReferenceInPlaceOfTypeParameters() {
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                func id<T>(x: T) -> T { return x }
                let a = id(x: 5)
                let b = id(x: "b")"""));
        assertThat(hoistedClosure(program, callee(let(program, "a")))).isEqualTo(new IClosureFragment(
                ImmutableList.of(new IClosureFragment.Parameter("x#1", INT)), INT,
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x#1", INT))))));
        assertThat(hoistedClosure(program, callee(let(program, "b")))).isEqualTo(new IClosureFragment(
                ImmutableList.of(new IClosureFragment.Parameter("x#1", STRING)), STRING,
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x#1", STRING))))));
    }

    @Test
    void lowerSubstitutesTypeArgumentsInCopiesOfFunctionsThatGenericFunctionCalls() {
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                func id<T>(x: T) -> T { return x }
                func pair<U>(y: U) -> [U] { return [id(x: y), id(x: y)] }
                let z = pair(y: 7)"""));
        final IClosureFragment pair = hoistedClosure(program, callee(let(program, "z")));
        assertThat(pair.type()).isEqualTo(new IFunctionType(false, ImmutableList.of(INT), new IArrayType(false, INT)));
        // each call of id in the copy of pair calls a copy of id for int
        final IArrayConstructorFragment array = (IArrayConstructorFragment)returnedValue(pair.body());
        assertThat(array.elements())
                .allSatisfy(element -> assertThat(((IFunctionCallFragment)element).callee().type())
                        .isEqualTo(INT_TO_INT));
    }

    @Test
    void typeSubstitutionReplacesTypeParametersInTypesOfVariablesStatesAndRecordConstructors() {
        // a variable, a state, and a record constructor can have a type of their own, a supertype of the type of their
        // value, and that type can name a type parameter of the function too
        final IGenericType t = new IGenericType("T", false);
        final IType nullableInt = INT.withNullability(true);
        final TypeSubstitution substitution = TypeSubstitution.of(ImmutableList.of(t), ImmutableList.of(INT));
        final IVariableReferenceFragment v = new IVariableReferenceFragment("v", t);
        final ILetFragment let = (ILetFragment)substitution.rewriteLet(
                new ILetFragment("x", t.withNullability(true), v));
        assertThat(let.type()).isEqualTo(nullableInt);
        assertThat(let.expression()).isEqualTo(new IVariableReferenceFragment("v", INT));
        final IConsumeFragment.State state =
                substitution.rewriteConsumeState(new IConsumeFragment.State("n", t.withNullability(true), v));
        assertThat(state.type()).isEqualTo(nullableInt);
        assertThat(state.initialValue()).isEqualTo(new IVariableReferenceFragment("v", INT));
        final IRecordConstructorFragment record = (IRecordConstructorFragment)substitution.rewriteExpression(
                new IRecordConstructorFragment(
                        new IRecordType(false, ImmutableList.of(IRecordType.Field.of(t.withNullability(true), "id"))),
                        ImmutableList.of(IRecordConstructorFragment.Field.of(v, "id"))));
        assertThat(record.type())
                .isEqualTo(new IRecordType(false, ImmutableList.of(IRecordType.Field.of(nullableInt, "id"))));
        assertThat(record.fields().get(0).value()).isEqualTo(new IVariableReferenceFragment("v", INT));
        // a record constructor of the record type of its fields keeps that form
        final IRecordConstructorFragment ofFields = (IRecordConstructorFragment)substitution.rewriteExpression(
                new IRecordConstructorFragment(false, ImmutableList.of(IRecordConstructorFragment.Field.of(v, "id"))));
        assertThat(ofFields).isEqualTo(new IRecordConstructorFragment(false,
                ImmutableList.of(IRecordConstructorFragment.Field.of(new IVariableReferenceFragment("v", INT), "id"))));
    }

    @Test
    void lowerGivesLetOfParameterTypeOfParameterWhereArgumentIsOfSubtype() {
        // an argument can be of a subtype of the type of its parameter. The let of the parameter has the type of the
        // parameter, which the references in the body have, so the let is no copy of its argument, and the program
        // still resolves. The test builds the fragments, so that it tests lowering without the checker:
        //     let a = 1
        //     let y = { (p: int?) -> int? in p }(a)
        final IType nullableInt = INT.withNullability(true);
        final IClosureFragment closure = new IClosureFragment(
                ImmutableList.of(new IClosureFragment.Parameter("p", nullableInt)), nullableInt,
                new ICheckedBlockFragment(ImmutableList.of(new IVariableReferenceFragment("p", nullableInt))));
        final IProgramFragment lowered = Lowering.lower(new IProgramFragment(ImmutableList.of(
                new ILetFragment("a", literal(1)),
                new ILetFragment("y", new IFunctionCallFragment(closure, ImmutableList.of(reference("a")))))));
        final ILetFragment parameter = (ILetFragment)lowered.statements().get(1);
        assertThat(parameter.type()).isEqualTo(nullableInt);
        assertThat(parameter.expression().type()).isEqualTo(INT);
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        assertThat(((IResolvedLetFragment)resolved.statements().get(2)).expression().type())
                .isEqualTo(nullableInt);
    }

    @Test
    void lowerKeepsVariableOfFunctionWhereCallHasVariableOfSameName() {
        // the body of f names the x of the program; in the loop, the x of the loop hides the written name, but not
        // the new name
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                let x = 1
                func f() -> int { return x }
                for x in [10, 20] {
                    let y = f()
                }"""));
        final IForFragment loop = (IForFragment)program.statements().get(2);
        assertThat(loop.variable()).isEqualTo("x#2");
        final IClosureFragment closure = (IClosureFragment)callee(loop.body().statements().get(0));
        assertThat(closure.body().statements()).containsExactly(new IReturnFragment(reference("x#1")));
    }

    @Test
    void lowerNestedFunctionUsesVariableOfEnclosingClosure() {
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let f = { (x: int) -> int in
                    func g() -> int { return plus(x, 1) }
                    return g()
                }"""));
        final IClosureFragment f = (IClosureFragment)((ILetFragment)program.statements().get(1)).expression();
        assertThat(f.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
        final IReturnFragment aReturn = (IReturnFragment)f.body().statements().get(1);
        final IClosureFragment g = (IClosureFragment)((IFunctionCallFragment)aReturn.value().orElseThrow()).callee();
        assertThat(arguments(returnedValue(g.body())))
                .containsExactly(reference("x#1"), literal(1));
    }

    @Test
    void lowerReplacesFunctionAsValueWithClosure() {
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func twice(x: int) -> int { return plus(x, x) }
                let g = twice
                let y = g(2)"""));
        final IClosureFragment closure = hoistedClosure(program, let(program, "g").expression());
        assertThat(closure.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
        // a call of the variable stays a call of the variable
        assertThat(callee(let(program, "y"))).isEqualTo(new IVariableReferenceFragment("g#1", INT_TO_INT));
    }

    @Test
    void lowerGenericFunctionOfStreamsGivesStreamBlockOfTypesOfReference() {
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                extern func ints() -> stream<int>
                func mapAll<T, R>(upstream: stream<T>, result: (T) -> R) -> stream<R> {
                    return stream {
                        consume upstream {
                            case .value(next):
                                yield result(next)
                            case .stopped(reason):
                                yield break reason
                        }
                    }
                }
                let s = mapAll(upstream: ints(), result: { x in plus(x, 1) })"""));
        final IClosureFragment mapAll = hoistedClosure(program, callee(let(program, "s")));
        final IStreamBlockFragment streamBlock = (IStreamBlockFragment)returnedValue(mapAll.body());
        assertThat(streamBlock.elementType()).isEqualTo(INT);
        final IConsumeFragment consume = (IConsumeFragment)streamBlock.body().statements().get(0);
        assertThat(consume.stream()).isEqualTo(new IVariableReferenceFragment("upstream#1", new IStreamType(INT)));
        assertThat(consume.valueCase().binding()).contains("next#1");
        // the closure argument is a closure of the program, so its parameter gets a new name as well
        final IClosureFragment result =
                (IClosureFragment)((IFunctionCallFragment)let(program, "s").expression()).arguments().get(1);
        assertThat(result.parameters()).containsExactly(new IClosureFragment.Parameter("x#1", INT));
    }

    @Test
    void lowerProgramWithResolvedFragmentsFails() {
        final IProgramFragment resolved =
                new IProgramFragment(Resolution.resolve(parseProgram("let a = 1\nlet b = a")).statements());
        assertThatThrownBy(() -> Lowering.replaceFunctions(resolved)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void linearizeMovesEachCallToLetBeforeItsStatementInOrderOfEvaluation() {
        final IProgramFragment program = Linearization.linearize(Lowering.replaceFunctions(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                extern func isPositive(_ x: int) -> boolean
                let x = plus(plus(1, 2), plus(3, 4))
                if isPositive(plus(x, 5)) {
                    let y = 1
                }""")));
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.subList(2, 7)).containsExactly(
                new ILetFragment("#1", plus(statements, literal(1), literal(2))),
                new ILetFragment("#2", plus(statements, literal(3), literal(4))),
                new ILetFragment("x#1", plus(statements, reference("#1"), reference("#2"))),
                new ILetFragment("#3", plus(statements, reference("x#1"), literal(5))),
                new ILetFragment("#4", new IFunctionCallFragment(functionReference(statements, 1),
                        ImmutableList.of(reference("#3")))));
        // the condition of the if is the reference to the let of its call
        assertThat(((IIfFragment)statements.get(7)).condition())
                .isEqualTo(new IVariableReferenceFragment("#4", BOOLEAN));
    }

    @Test
    void linearizeGivesClosureOfOneExpressionReturnOfItsValue() {
        final IProgramFragment program = Linearization.linearize(Lowering.replaceFunctions(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let f = { (x: int) -> int in plus(plus(x, 1), 2) }""")));
        final IClosureFragment f = (IClosureFragment)((ILetFragment)program.statements().get(1)).expression();
        assertThat(f.body().statements()).containsExactly(
                new ILetFragment("#1", plus(program.statements(), reference("x#1"), literal(1))),
                new IReturnFragment(plus(program.statements(), reference("#1"), literal(2))));
    }

    @Test
    void lowerGivesSameProgramForInferredAndStatedResultType() {
        // a function whose result type the checker infers is the same function as one that states that result type
        final String inferred = "extern func plus(_ a: int, _ b: int) -> int\n"
                + "func addOne(x: int) { return plus(x, 1) }\nlet y = addOne(x: 5)";
        final String stated = "extern func plus(_ a: int, _ b: int) -> int\n"
                + "func addOne(x: int) -> int { return plus(x, 1) }\nlet y = addOne(x: 5)";
        assertThat(Lowering.lower(parseProgram(inferred))).isEqualTo(Lowering.lower(parseProgram(stated)));
    }

    @Test
    void lowerGivesSameInstanceForTemplateWithInferredAndStatedResultType() {
        // a template instance whose result type the checker infers is the same function as the template instance of a
        // template that states that result type, so the lowered programs differ only in the templates, which do not run
        final String equals = "overloaded func equals<A, B>(_ a: A, _ b: B) {\n"
                + "    extern variant <int, int> -> boolean\n}\n";
        final IProgramFragment inferred = Lowering.lower(parseProgram(equals
                + "func same<T>(_ a: T, _ b: T) { return equals(a, b) }\nlet x = same(1, 2)"));
        final IProgramFragment stated = Lowering.lower(parseProgram(equals
                + "func same<T>(_ a: T, _ b: T) -> boolean { return equals(a, b) }\nlet x = same(1, 2)"));
        assertThat(withoutTemplates(inferred)).isEqualTo(withoutTemplates(stated));
    }

    @Test
    void lowerInlinesCallOfFunctionInBlockOfCall() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func addOne(x: int) -> int {
                    let one = 1
                    return plus(x, one)
                }
                let y = addOne(x: 5)"""));
        final List<IStatementFragment> statements = program.statements();
        // the argument for the parameter, the statements of the body, and the value of its return; a call that is the
        // whole value of a return gets no let in linearization, so the let of y gets the call of the copy
        assertThat(statements.subList(2, statements.size())).containsExactly(
                new ILetFragment("x#1@1", literal(5)),
                new ILetFragment("one#1@1", literal(1)),
                new ILetFragment("y#1", plus(statements, reference("x#1@1"), reference("one#1@1"))));
    }

    @Test
    void lowerGivesEachCopyOfBodyNamesOfItsOwn() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func addOne(x: int) -> int { return plus(x, 1) }
                let z = plus(addOne(x: 1), addOne(x: 2))"""));
        final List<IStatementFragment> statements = program.statements();
        // both copies are in the block of the let, so each copy has a parameter of its own
        assertThat(statements.subList(2, statements.size())).containsExactly(
                new ILetFragment("x#1@1", literal(1)),
                new ILetFragment("#1", plus(statements, reference("x#1@1"), literal(1))),
                new ILetFragment("x#1@2", literal(2)),
                new ILetFragment("#2", plus(statements, reference("x#1@2"), literal(1))),
                new ILetFragment("z#1", plus(statements, reference("#1"), reference("#2"))));
    }

    @Test
    void lowerKeepsCallOfFunctionThatReturnsEarly() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                func pick(c: boolean, a: int, b: int) -> int {
                    if c {
                        return a
                    }
                    return b
                }
                let p = pick(c: true, a: 1, b: 2)"""));
        // the return in the if cannot leave the block of the call, so the call stays a call of the variable of the
        // let of the closure, which therefore stays
        assertThat(hoistedClosure(program, callee(let(program, "p")))).isInstanceOf(IClosureFragment.class);
    }

    @Test
    void lowerSharesClosureOfFunctionThatReturnsEarly() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                func pick(c: boolean, a: int, b: int) -> int {
                    if c {
                        return a
                    }
                    return b
                }
                let p = pick(c: true, a: 1, b: 2)
                let q = pick(c: false, a: 3, b: 4)"""));
        // both calls call the variable of one let, which comes before the first call
        assertThat(callee(let(program, "q"))).isEqualTo(callee(let(program, "p")));
        assertThat(hoistedLets(program)).hasSize(1);
        assertThat(program.statements().indexOf(hoistedLets(program).get(0)))
                .isLessThan(program.statements().indexOf(let(program, "p")));
    }

    @Test
    void lowerSharesInstancesOfTemplateForNestedRecords() {
        // the template instance for record<l: P, r: P> calls the template instance for P twice; both return early, so
        // both calls stay calls of one shared closure each, and the body of P is not copied into the outer template
        // instance
        final IProgramFragment program = Lowering.lower(parseProgram("""
                overloaded func eq<A, B>(_ a: A, _ b: B) {
                    extern variant <int, int> -> boolean
                    variant<each F> <record<repeat each F>, record<repeat each F>> -> boolean {
                        for (x, y) in repeat (each a, each b) {
                            if eq(x, y) {
                            } else {
                                return false
                            }
                        }
                        return true
                    }
                }
                let p = (x: 1, y: 2)
                let same = eq((l: p, r: p), (l: p, r: p))"""));
        final List<ILetFragment> lets = hoistedLets(program);
        assertThat(lets).hasSize(2);
        // the let of the template instance for P comes first, since the closure of the outer template instance names
        // its variable
        assertThat(lets.get(1).expression().toString()).contains(lets.get(0).name());
    }

    @Test
    void lowerPutsStatementsOfBlockStatementsInEnclosingBlock() {
        // the checker unrolls the pack loop into block statements, which lowering flattens, since the names of their
        // variables are unique after the first step
        final IProgramFragment program = Lowering.lowerWithoutInlining(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func sum<each F>(_ r: record<repeat each F>) -> int {
                    var total = 0
                    for x in repeat each r {
                        let y = plus(total, x)
                        total = y
                    }
                    return total
                }
                let s = sum((a: 1, b: 2, c: 3))"""));
        final List<IStatementFragment> body = hoistedClosure(program, callee(let(program, "s"))).body().statements();
        assertThat(body).noneMatch(IBlockStatementFragment.class::isInstance);
        // the var, then a let of the field, a let of the sum, and an assignment for each of the three fields, and the
        // return
        assertThat(body).hasSize(1 + 3 * 3 + 1);
        assertThat(body.subList(1, 4)).extracting(statement -> statement.getClass().getSimpleName())
                .containsExactly("ILetFragment", "ILetFragment", "IAssignmentFragment");
    }

    @Test
    void lowerDropsLetOfFunctionWhoseCallsAreInlined() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func addOne(x: int) -> int { return plus(x, 1) }
                let y = addOne(x: 5)
                let z = addOne(x: 6)"""));
        assertThat(hoistedLets(program)).isEmpty();
    }

    @Test
    void lowerGivesLetOfFunctionTheSameNameEachTime() {
        final String text = """
                func pick(c: boolean, a: int, b: int) -> int {
                    if c {
                        return a
                    }
                    return b
                }
                let p = pick(c: true, a: 1, b: 2)""";
        assertThat(hoistedLets(Lowering.lower(parseProgram(text))).get(0).name())
                .isEqualTo(hoistedLets(Lowering.lower(parseProgram(text))).get(0).name())
                .startsWith("pick#fn");
    }

    @Test
    void lowerCopiesFunctionThatUsesVariableOfProgram() {
        // the closure of near uses the variable limit of the program, so it cannot be the value of a let before the
        // statement of its first reference; each reference gets a copy, as before
        final IProgramFragment program = Lowering.replaceFunctions(parseProgram("""
                extern func greater(_ a: int, _ b: int) -> boolean
                let limit = 3
                func near(x: int) -> boolean { return greater(limit, x) }
                let n = near(x: 2)"""));
        assertThat(callee(let(program, "n"))).isInstanceOf(IClosureFragment.class);
        assertThat(hoistedLets(program)).isEmpty();
    }

    @Test
    void lowerInlinesCallInBodyOfClosureAndKeepsValueOfClosure() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func addOne(x: int) -> int { return plus(x, 1) }
                let f = { (y: int) -> int in addOne(x: y) }"""));
        final IClosureFragment f = (IClosureFragment)((ILetFragment)program.statements().get(2)).expression();
        // the body of one expression gets the statements of addOne, so the value of f is the value of a return; the
        // let of the parameter x only copies y, so the return reads y, and the let goes
        assertThat(f.body().statements()).containsExactly(
                new IReturnFragment(plus(program.statements(), reference("y#1"), literal(1))));
    }

    @Test
    void lowerInlinesCallThatIsValueOfReturnOfClosure() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func addOne(x: int) -> int { return plus(x, 1) }
                let f = { (y: int) -> int in addOne(x: plus(y, 2)) }"""));
        final IClosureFragment f = (IClosureFragment)((ILetFragment)program.statements().get(2)).expression();
        // the call of plus in the argument gets a let, so the call of addOne becomes the value of a return; the copy of
        // the body of addOne takes the place of the return, and the return gets the value of the copy; the let of the
        // parameter x only copies #1, so the return reads #1, and the let goes
        assertThat(f.body().statements()).containsExactly(
                new ILetFragment("#1", plus(program.statements(), reference("y#1"), literal(2))),
                new IReturnFragment(plus(program.statements(), reference("#1"), literal(1))));
    }

    @Test
    void lowerGivesLetToLastValueOfInlinedBodyOfFunctionWithoutValue() {
        // the program ends with a call without a value, so it has no value; the last statement of the inlined body is
        // an expression with a value, which would give the program a value, so it gets a let
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func discard(x: int) -> void { plus(x, 1) }
                discard(x: 2)"""));
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.get(statements.size() - 1))
                .isEqualTo(new ILetFragment("#@1", plus(statements, reference("x#1@1"), literal(1))));
    }

    @Test
    void lowerInlinesCallOfVariableOfClosureAndDropsLetOfClosure() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let one = 1
                let addOne = { (x: int) -> int in plus(x, one) }
                let y = addOne(5)"""));
        final List<IStatementFragment> statements = program.statements();
        // the statements of the closure take the place of the call; then nothing names addOne, so its let goes
        assertThat(statements.subList(1, statements.size())).containsExactly(
                new ILetFragment("one#1", literal(1)),
                new ILetFragment("x#1@1", literal(5)),
                new ILetFragment("y#1", plus(statements, reference("x#1@1"), reference("one#1"))));
    }

    @Test
    void lowerInlinesClosureThatIsArgumentOfInlinedFunction() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func applyTo(f: (int) -> int, x: int) -> int { return f(x) }
                let y = applyTo(f: { (z: int) -> int in plus(z, 1) }, x: 5)"""));
        final List<IStatementFragment> statements = program.statements();
        // the let of the parameter f in the copy of applyTo binds f to the closure, so the statements of the closure
        // take the place of the call of f, and the let of f goes; the let of the parameter z of the closure only copies
        // x, so it goes too
        assertThat(statements.subList(2, statements.size())).containsExactly(
                new ILetFragment("x#1@1", literal(5)),
                new ILetFragment("y#1", plus(statements, reference("x#1@1"), literal(1))));
    }

    @Test
    void lowerInlinesClosureOfVariableThatIsArgumentOfInlinedFunction() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func applyTo(f: (int) -> int, x: int) -> int { return f(x) }
                let addOne = { (z: int) -> int in plus(z, 1) }
                let y = applyTo(f: addOne, x: 5)"""));
        final List<IStatementFragment> statements = program.statements();
        // the let of the parameter f reads addOne, so it binds f to the closure of addOne; after the inlining of the
        // call of f, nothing names f, and then nothing names addOne, so both lets go, as does the copy of x in z
        assertThat(statements.subList(2, statements.size())).containsExactly(
                new ILetFragment("x#1@1", literal(5)),
                new ILetFragment("y#1", plus(statements, reference("x#1@1"), literal(1))));
    }

    @Test
    void lowerKeepsLetOfClosureThatNothingNamesOnlyIfItIsLastStatement() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let unused = { (x: int) -> int in plus(x, 1) }
                let y = 5
                let last = { (x: int) -> int in plus(x, 2) }"""));
        // nothing names either closure; the value of a program can depend on its last statement, so that let stays
        assertThat(program.statements().subList(1, program.statements().size()))
                .extracting(statement -> ((ILetFragment)statement).name())
                .containsExactly("y#1", "last#1");
    }

    @Test
    void lowerGivesReferencesToVariableOfCopyLetNameOfVariableThatItReads() {
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                let a = 1
                let b = a
                let c = b
                let f = { (x: int) -> int in plus(x, c) }"""));
        final List<IStatementFragment> statements = program.statements();
        // c copies b, which copies a, so the closure reads a; then nothing names b and c, so their lets go
        assertThat(statements.subList(1, statements.size()))
                .extracting(statement -> ((ILetFragment)statement).name())
                .containsExactly("a#1", "f#1");
        final IClosureFragment f = (IClosureFragment)((ILetFragment)statements.get(2)).expression();
        assertThat(f.body().statements()).containsExactly(plus(statements, reference("x#1"), reference("a#1")));
    }

    @Test
    void lowerKeepsLetThatReadsVar() {
        // previous reads the var after, which then gets a new value. The let is not a copy: previous keeps the old
        // value, so the closure must read previous and not after.
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                var after = 1
                let previous = after
                after = 2
                let f = { (x: int) -> int in plus(x, previous) }"""));
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.get(2)).isEqualTo(new ILetFragment("previous#1", reference("after#1")));
        final IClosureFragment f = (IClosureFragment)((ILetFragment)statements.get(4)).expression();
        assertThat(f.body().statements()).containsExactly(plus(statements, reference("x#1"), reference("previous#1")));
    }

    @Test
    void linearizeMovesCallsOfWhileConditionIntoBody() {
        // the condition runs before each run of the body, so its call cannot move before the loop
        final IProgramFragment program = Linearization.linearize(Lowering.replaceFunctions(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                extern func isPositive(_ x: int) -> boolean
                var i = 3
                while isPositive(i) {
                    i = plus(i, -1)
                }""")));
        final List<IStatementFragment> statements = program.statements();
        final IWhileFragment loop = (IWhileFragment)statements.get(statements.size() - 1);
        assertThat(loop.condition()).isEqualTo(new ILiteralFragment(true, BOOLEAN));
        final List<IStatementFragment> body = loop.body().statements();
        assertThat(body).hasSize(3);
        assertThat(body.get(0)).isEqualTo(new ILetFragment("#1", new IFunctionCallFragment(
                functionReference(statements, 1), ImmutableList.of(reference("i#1")))));
        assertThat(body.get(1)).isInstanceOfSatisfying(IIfFragment.class, exit -> {
            assertThat(exit.condition()).isEqualTo(new IVariableReferenceFragment("#1", BOOLEAN));
            assertThat(exit.thenBlock().statements()).isEmpty();
            assertThat(exit.elseBlock().orElseThrow().statements()).containsExactly(new IBreakFragment());
        });
        // the value of the assignment is a call of an extern function, which stays whole
        assertThat(body.get(2)).isEqualTo(new IAssignmentFragment("i#1", INT,
                plus(statements, reference("i#1"), literal(-1))));
    }

    @Test
    void lowerKeepsCallOfExternInVarAndInlinesCallOfFunction() {
        // a resume takes the value of a var from the continuation, so the extern call stays in the var and a resume
        // does not call it again; a call of a function that FRL-IR defines moves to a let, which inlining replaces
        final IProgramFragment program = Lowering.lower(parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func twice(_ x: int) -> int { return plus(x, x) }
                var a = plus(1, 2)
                var b = twice(3)"""));
        final List<IVarFragment> vars = program.statements()
                .stream()
                .filter(IVarFragment.class::isInstance)
                .map(IVarFragment.class::cast)
                .collect(ImmutableList.toImmutableList());
        assertThat(vars).hasSize(2);
        assertThat(vars.get(0).expression()).isEqualTo(plus(program.statements(), literal(1), literal(2)));
        assertThat(vars.get(1).expression()).isInstanceOf(IVariableReferenceFragment.class);
    }

    /**
     * Returns a call of the extern function plus, which the first statement of a program declares.
     */
    @Nonnull
    private static IFunctionCallFragment plus(@Nonnull final List<IStatementFragment> statements,
                                              @Nonnull final IExpressionFragment first,
                                              @Nonnull final IExpressionFragment second) {
        return new IFunctionCallFragment(functionReference(statements, 0), ImmutableList.of(first, second));
    }

    /**
     * Returns a reference to the extern function that a statement of a program declares.
     */
    @Nonnull
    private static IFunctionReferenceFragment functionReference(@Nonnull final List<IStatementFragment> statements,
                                                                final int statement) {
        final IFunctionDeclarationFragment declaration = (IFunctionDeclarationFragment)statements.get(statement);
        return new IFunctionReferenceFragment(declaration, ImmutableList.of(), declaration.type());
    }

    @Nonnull
    private static IExpressionFragment callee(@Nonnull final IStatementFragment let) {
        return ((IFunctionCallFragment)((ILetFragment)let).expression()).callee();
    }

    /**
     * Returns the statements of a program without its templates, which do not run.
     */
    @Nonnull
    private static List<IStatementFragment> withoutTemplates(@Nonnull final IProgramFragment program) {
        return program.statements()
                .stream()
                .filter(statement -> !(statement instanceof IFunctionTemplateFragment))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the let of the program whose variable has the given written name: lowering names it with the written
     * name, {@code #}, and a number.
     */
    @Nonnull
    private static ILetFragment let(@Nonnull final IProgramFragment program, @Nonnull final String writtenName) {
        return program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(let -> let.name().matches(Pattern.quote(writtenName) + "#[0-9]+"))
                .findFirst()
                .orElseThrow();
    }

    /**
     * Returns the lets of the program that lowering puts for functions, whose variables have names with {@code #fn}.
     */
    @Nonnull
    private static List<ILetFragment> hoistedLets(@Nonnull final IProgramFragment program) {
        return program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(let -> let.name().contains("#fn"))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the closure of the let of a function that a reference to its variable names.
     */
    @Nonnull
    private static IClosureFragment hoistedClosure(@Nonnull final IProgramFragment program,
                                                   @Nonnull final IExpressionFragment reference) {
        final String name = ((IVariableReferenceFragment)reference).name();
        return (IClosureFragment)hoistedLets(program)
                .stream()
                .filter(let -> let.name().equals(name))
                .findFirst()
                .orElseThrow()
                .expression();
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
