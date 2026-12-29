/*
 * LinkingTest.java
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

package com.apple.foundationdb.record.ir.runtime;

import com.apple.foundationdb.record.ir.cascades.CascadesTypeConverter;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for linking, see {@link ExecutableProgram#link}: the call sites of the specializations of extern functions,
 * the type repository of a program, and the programs that linking rejects. Linking needs no record store. Resolution
 * drops the package statement and the declarations, so the index of a statement of a linked program does not count
 * them.
 */
class LinkingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);

    /**
     * The package of the test programs: its {@code @java} annotation makes {@link TestExterns} the class of the
     * extern functions of the program.
     */
    private static final String PACKAGE = "@java(\"com.apple.foundationdb.record.ir.runtime\") package test.TestExterns\n";

    @Test
    void linkRunsInitializerOncePerSpecialization() {
        final int before = TestExterns.countedInitializations();
        final ExecutableProgram program = link(PACKAGE + """
                extern func counted(_ x: int) -> int
                let a = counted(1)
                let b = counted(a)""");
        // both calls are of the same specialization, so they share one call site
        assertThat(TestExterns.countedInitializations() - before).isEqualTo(1);
        assertThat(program.callSites()).hasSize(1);
        final TestExterns.Named callSite = (TestExterns.Named)program.callSite(callee(program, 0));
        assertThat(callSite.initializer()).isEqualTo("counted");
        assertThat(program.callSite(callee(program, 1))).isSameAs(callSite);
    }

    @Test
    void linkGenericExternGetsCallSitePerTypeArgument() {
        final ExecutableProgram program = link(PACKAGE + """
                extern func identity<T>(_ x: T) -> T
                let a = identity(1)
                let b = identity("b")
                let c = identity(2)""");
        // the calls with an int share a call site, and the call with a string has its own
        assertThat(program.callSites()).hasSize(2);
        final TestExterns.Named ofInt = (TestExterns.Named)program.callSite(callee(program, 0));
        assertThat(ofInt.specialization().reference().typeArguments()).containsExactly(INT);
        assertThat(((TestExterns.Named)program.callSite(callee(program, 1))).specialization().reference()
                .typeArguments()).containsExactly(STRING);
        assertThat(program.callSite(callee(program, 2))).isSameAs(ofInt);
    }

    @Test
    void linkVariantNamesItsOwnInitializer() {
        final ExecutableProgram program = link(PACKAGE + """
                overloaded func size<A>(_ a: A) {
                    @java(method: "sizeOfInt") extern variant <int> -> int
                    @java(method: "sizeOfString") extern variant <string> -> int
                }
                let a = size(1)
                let b = size("b")""");
        assertThat(((TestExterns.Named)program.callSite(callee(program, 0))).initializer()).isEqualTo("sizeOfInt");
        assertThat(((TestExterns.Named)program.callSite(callee(program, 1))).initializer())
                .isEqualTo("sizeOfString");
    }

    @Test
    void linkFunctionsOfOneNameWithOwnMethodsCallTheirMethods() {
        // two functions of one name differ in their labels, and each names its own Java method
        final ExecutableProgram program = link(PACKAGE + """
                @java(method: "sizeOfInt") extern func size(_ a: int) -> int
                @java(method: "sizeOfString") extern func size(text a: string) -> int
                let a = size(1)
                let b = size(text: "b")""");
        assertThat(((TestExterns.Named)program.callSite(callee(program, 0))).initializer()).isEqualTo("sizeOfInt");
        assertThat(((TestExterns.Named)program.callSite(callee(program, 1))).initializer())
                .isEqualTo("sizeOfString");
    }

    @Test
    void linkFunctionsOfOneNameWithOneMethodFails() {
        // without @java(method: …), both functions of the name size call the Java method size; the variants of one
        // overloaded function share their method, see linkVariantNamesItsOwnInitializer
        assertThatThrownBy(() -> link(PACKAGE + """
                extern func size(_ a: int) -> int
                extern func size(text a: string) -> int
                let a = size(1)
                let b = size(text: "b")"""))
                .isInstanceOf(FrlIrLinkingException.class)
                .hasMessageStartingWith("two extern functions that are not variants of one overloaded function call "
                        + "the same Java method; @java(method: …) names a method for each of them");
    }

    @Test
    void linkRegistersRecordAndEnumTypes() {
        final ExecutableProgram program = link("""
                typealias color = enum<RED = 0, GREEN = 1>
                let r = (id: 1, name: "a")
                let c: color = .RED""");
        final IResolvedProgramFragment resolved = program.program();
        assertThat(program.typeRepository().getMessageDescriptor(
                CascadesTypeConverter.toCascades(value(resolved, 0).type()))).isNotNull();
        assertThat(program.typeRepository().getEnumDescriptor(
                CascadesTypeConverter.toCascades(value(resolved, 1).type()))).isNotNull();
    }

    @Test
    void linkExternWithoutInitializerFails() {
        // no @java annotation names a class
        assertThatThrownBy(() -> link("extern func lonely(_ x: int) -> int\nlet a = lonely(1)"))
                .isInstanceOf(FrlIrLinkingException.class);
        // the class must exist, and it must have a public static method of the name that takes a specialization and
        // returns a call site
        assertThatThrownBy(() -> link("""
                @java(class: "com.apple.foundationdb.record.ir.runtime.NoSuchClass")
                extern func missing(_ x: int) -> int
                let a = missing(1)""")).isInstanceOf(FrlIrLinkingException.class);
        assertThatThrownBy(() -> link(PACKAGE + "extern func noSuchMethod(_ x: int) -> int\nlet a = noSuchMethod(1)"))
                .isInstanceOf(FrlIrLinkingException.class);
        assertThatThrownBy(() -> link(PACKAGE + "extern func notStatic(_ x: int) -> int\nlet a = notStatic(1)"))
                .isInstanceOf(FrlIrLinkingException.class);
        assertThatThrownBy(() -> link(PACKAGE + "extern func wrongResult(_ x: int) -> int\nlet a = wrongResult(1)"))
                .isInstanceOf(FrlIrLinkingException.class);
    }

    @Test
    void linkInitializerThatRejectsSpecializationFails() {
        assertThatThrownBy(() -> link(PACKAGE + "extern func rejecting(_ x: int) -> int\nlet a = rejecting(1)"))
                .isInstanceOf(FrlIrLinkingException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void linkProgramThatCannotRunFails() {
        // without lowering, a call of a function that FRL-IR defines reaches linking
        assertThatThrownBy(() -> ExecutableProgram.link(Resolution.resolve(
                parseProgram("func k(x: int) -> int {\n    return x\n}\nlet a = k(x: 1)"))))
                .isInstanceOf(FrlIrLinkingException.class);
        // a half has no representation at run time outside of a vector
        assertThatThrownBy(() -> link(PACKAGE + "extern func smallFloat() -> half\nlet a = smallFloat()"))
                .isInstanceOf(FrlIrLinkingException.class);
        // linking needs a resolved program, also if the statements of a resolved program are those of checking: a let
        // with a name, a checked block, a reference by name, a checked closure, and a checked stream block; and it has
        // no declarations, which resolution drops
        assertThatThrownBy(() -> linkStatementsOf("let a = 1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkStatementsOf("if true {\n}")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkValueOf("let a = 1\nlet b = a", 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkValueOf("let f = { (x: int) -> int in 1 }", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkValueOf("let s = stream {\n    yield 1\n}", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkStatementsOf("typealias number = int"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void linkStreamProgramThatCannotResumeFails() {
        // a continuation holds the state of a consume in its tuple form, which a function has not
        assertThatThrownBy(() -> link(PACKAGE + """
                extern func ints() -> stream<int>
                let t = stream {
                    consume ints() with f: (int) -> int = { (x: int) -> int in x } {
                        case .value(v):
                            yield f(v)
                            continue f
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""")).isInstanceOf(FrlIrLinkingException.class);
        // a resume computes the results of the calls again, so a call site must be deterministic
        assertThatThrownBy(() -> link(PACKAGE + """
                extern func random() -> int
                let r = random()
                let t = stream {
                    yield r
                }
                t""")).isInstanceOf(FrlIrLinkingException.class);
        // a program whose value is not a stream gives no continuation, so it can call such a function
        assertThat(link(PACKAGE + "extern func random() -> int\nrandom()").callSites()).hasSize(1);
    }

    @Test
    void linkConsumeWhoseContinuationHoldsElementWithoutTupleFormFails() {
        // A continuation of a place before the end of a value case holds the element in its tuple form. The elements
        // here are functions, which have no tuple form. A result after which the case continues is such a place: a
        // yield before another statement, and a yield in a for loop or in a consume, which continue after it.
        final List<String> holdingCases = ImmutableList.of(
                "yield f(1)\nyield f(2)",
                "for x in [1, 2] {\n    yield f(x)\n}",
                "consume ints() {\ncase .value(x):\n    yield f(x)\ncase .stopped(reason):\n    yield break reason\n}",
                "if true {\n    yield f(1)\n}\nyield f(2)");
        for (final String valueCase : holdingCases) {
            assertThatThrownBy(() -> link(consumeOfFunctions(valueCase)))
                    .as(valueCase)
                    .isInstanceOf(FrlIrLinkingException.class);
        }
        // the place after a yield at the end of the value case, also in a block of an if at the end, is the place
        // before the next element, so a continuation there holds no element
        for (final String valueCase : ImmutableList.of("yield f(1)", "if true {\n    yield f(1)\n}")) {
            assertThat(link(consumeOfFunctions(valueCase)).program()).as(valueCase).isNotNull();
        }
    }

    @Nonnull
    private static ExecutableProgram link(@Nonnull final String text) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(parseProgram(text))));
    }

    /**
     * Returns a program whose value is a stream block that consumes a stream of functions, with the given statements
     * of the value case, which bind the element to {@code f}.
     */
    @Nonnull
    private static String consumeOfFunctions(@Nonnull final String valueCase) {
        return PACKAGE + """
                extern func plus(_ a: int, _ b: int) -> int
                extern func ints() -> stream<int>
                let fs = stream {
                    yield { (x: int) -> int in plus(x, 1) }
                }
                let t = stream {
                    consume fs {
                        case .value(f):
                %s
                        case .stopped(reason):
                            yield break reason
                    }
                }
                t""".formatted(valueCase.indent(12).stripTrailing());
    }

    /**
     * Links the statements of a checked program as if they were resolved, with enough slots for the program.
     */
    @Nonnull
    private static ExecutableProgram linkStatementsOf(@Nonnull final String text) {
        return ExecutableProgram.link(new IResolvedProgramFragment(parseProgram(text).statements(), 2));
    }

    @Test
    void linkRegistersTypeOfStateThatNoExpressionHas() {
        // a state can have a supertype of the type of its initial value, and a resume decodes the state in its own
        // type, so linking registers that type also if no expression has it. The test builds the fragments, because
        // checking would give the record constructors the type of the state, which would then be the type of an
        // expression:
        //     let s = stream { yield 1 }
        //     stream {
        //         consume s with n: record<id: int?> = (id: 1) {
        //             case .value(v): continue (id: v)
        //             case .stopped(reason): yield break
        //         }
        //     }
        final IRecordType stateType =
                new IRecordType(false, ImmutableList.of(IRecordType.Field.of(INT.withNullability(true), "id")));
        final IConsumeFragment consume = new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(INT)),
                new IConsumeFragment.State("n", stateType, recordOfId(new ILiteralFragment(1, INT))),
                new IConsumeFragment.Case("v", new ICheckedBlockFragment(ImmutableList.of(
                        new IContinueFragment(recordOfId(new IVariableReferenceFragment("v", INT)))))),
                null,
                new IConsumeFragment.Case("reason",
                        new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)))));
        final ExecutableProgram program = ExecutableProgram.link(Resolution.resolve(new IProgramFragment(
                ImmutableList.of(
                        new ILetFragment("s", new IStreamBlockFragment(INT, new ICheckedBlockFragment(
                                ImmutableList.of(new IYieldFragment(new ILiteralFragment(1, INT)))))),
                        new IStreamBlockFragment(INT, new ICheckedBlockFragment(ImmutableList.of(consume)))))));
        assertThat(program.cascadesRecordType(stateType).getFields()).hasSize(1);
    }

    /**
     * Returns {@code (id: value)}, a record constructor of the record type of its field.
     */
    @Nonnull
    private static IRecordConstructorFragment recordOfId(@Nonnull final IExpressionFragment value) {
        return new IRecordConstructorFragment(false, ImmutableList.of(IRecordConstructorFragment.Field.of(value, "id")));
    }

    /**
     * Links the value of a let of a checked program as the only statement of a resolved program.
     */
    @Nonnull
    private static ExecutableProgram linkValueOf(@Nonnull final String text, final int statement) {
        final IExpressionFragment value = ((ILetFragment)parseProgram(text).statements().get(statement))
                .expression();
        return ExecutableProgram.link(new IResolvedProgramFragment(ImmutableList.of(value), 2));
    }

    @Nonnull
    private static IFunctionReferenceFragment callee(@Nonnull final ExecutableProgram program, final int statement) {
        return (IFunctionReferenceFragment)((IFunctionCallFragment)value(program.program(), statement)).callee();
    }

    @Nonnull
    private static IExpressionFragment value(@Nonnull final IResolvedProgramFragment program, final int statement) {
        return ((IResolvedLetFragment)program.statements().get(statement)).expression();
    }
}
