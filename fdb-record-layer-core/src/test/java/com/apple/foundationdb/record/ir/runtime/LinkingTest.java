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
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for linking, see {@link ExecutableProgram#link}: the call sites of the specializations of extern functions,
 * the type repository of a program, and the programs that linking rejects. Linking needs no record store.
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
        final TestExterns.Named callSite = (TestExterns.Named)program.callSite(callee(program, 2));
        assertThat(callSite.initializer()).isEqualTo("counted");
        assertThat(program.callSite(callee(program, 3))).isSameAs(callSite);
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
        final TestExterns.Named ofInt = (TestExterns.Named)program.callSite(callee(program, 2));
        assertThat(ofInt.specialization().reference().typeArguments()).containsExactly(INT);
        assertThat(((TestExterns.Named)program.callSite(callee(program, 3))).specialization().reference()
                .typeArguments()).containsExactly(STRING);
        assertThat(program.callSite(callee(program, 4))).isSameAs(ofInt);
    }

    @Test
    void linkVariantNamesItsOwnInitializer() {
        final ExecutableProgram program = link(PACKAGE + """
                overloaded func size<A>(_ a: A)
                @java(method: "sizeOfInt") extern variant func size<int>(_ a: int) -> int
                @java(method: "sizeOfString") extern variant func size<string>(_ a: string) -> int
                let a = size(1)
                let b = size("b")""");
        assertThat(((TestExterns.Named)program.callSite(callee(program, 4))).initializer()).isEqualTo("sizeOfInt");
        assertThat(((TestExterns.Named)program.callSite(callee(program, 5))).initializer())
                .isEqualTo("sizeOfString");
    }

    @Test
    void linkRegistersRecordAndEnumTypes() {
        final ExecutableProgram program = link("""
                typealias color = enum<RED = 0, GREEN = 1>
                let r = (id: 1, name: "a")
                let c: color = .RED""");
        final IResolvedProgramFragment resolved = program.program();
        assertThat(program.typeRepository().getMessageDescriptor(
                CascadesTypeConverter.toCascades(value(resolved, 1).type()))).isNotNull();
        assertThat(program.typeRepository().getEnumDescriptor(
                CascadesTypeConverter.toCascades(value(resolved, 2).type()))).isNotNull();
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
                parseProgram("func k(x: int) -> int {\n    x\n}\nlet a = k(x: 1)"))))
                .isInstanceOf(FrlIrLinkingException.class);
        // a half has no representation at run time outside of a vector
        assertThatThrownBy(() -> link(PACKAGE + "extern func smallFloat() -> half\nlet a = smallFloat()"))
                .isInstanceOf(FrlIrLinkingException.class);
        // linking needs a resolved program, also if the statements of a resolved program are those of checking: a
        // reference by name, a checked block, a checked closure, and a checked stream block
        assertThatThrownBy(() -> linkStatementsOf("let a = 1\nlet b = a"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkStatementsOf("if true {\n}")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkStatementsOf("let f = { (x: int) -> int in 1 }"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> linkStatementsOf("let s = stream {\n    yield 1\n}"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Nonnull
    private static ExecutableProgram link(@Nonnull final String text) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(parseProgram(text))));
    }

    /**
     * Links the statements of a checked program as if they were resolved, with enough slots for the program.
     */
    @Nonnull
    private static ExecutableProgram linkStatementsOf(@Nonnull final String text) {
        return ExecutableProgram.link(new IResolvedProgramFragment(parseProgram(text).statements(), 2));
    }

    @Nonnull
    private static IFunctionReferenceFragment callee(@Nonnull final ExecutableProgram program, final int statement) {
        return (IFunctionReferenceFragment)((IFunctionCallFragment)value(program.program(), statement)).callee();
    }

    @Nonnull
    private static IExpressionFragment value(@Nonnull final IResolvedProgramFragment program, final int statement) {
        return ((IAssignmentFragment)program.statements().get(statement)).expression();
    }
}
