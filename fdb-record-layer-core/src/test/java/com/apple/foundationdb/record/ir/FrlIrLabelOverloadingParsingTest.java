/*
 * FrlIrLabelOverloadingParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for functions of one name that differ in their labels, as in Swift. A call chooses one of them by its labels
 * and the number of its arguments, before the types of its arguments are known. A name of several functions names one
 * of them as a value by its full name, {@code f(x:)}. A dot call calls only a function whose first parameter has no
 * label.
 */
class FrlIrLabelOverloadingParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);

    /**
     * Two functions of the name {@code f}, which differ in the label of their parameter and in their result types.
     */
    private static final String TWO_FS = """
            extern func f(x: int) -> int
            extern func f(y: int) -> string
            """;
    private static final String NO_FUNCTION_FITS = "the labels and the number of the arguments fit no function of the "
            + "name of the call: ";
    private static final String DOT_CALL_LABEL = "a dot call calls only a function whose first parameter has no "
            + "label, since the value before the dot is the first argument, without a label";

    @Test
    void parseProgramCallChoosesFunctionByLabels() {
        final IProgramFragment program = parseProgram(TWO_FS + """
                let a = f(x: 1)
                let b = f(y: 1)""");
        assertThat(callee(program, "a").fullName()).isEqualTo("f(x:)");
        assertThat(type(program, "a")).isEqualTo(INT);
        assertThat(callee(program, "b").fullName()).isEqualTo("f(y:)");
        assertThat(type(program, "b")).isEqualTo(STRING);
    }

    @Test
    void parseProgramCallChoosesFunctionByNumberOfArguments() {
        final IProgramFragment program = parseProgram("""
                extern func f(_ x: int) -> int
                extern func f(_ x: int, _ y: int) -> string
                extern func f() -> boolean
                let a = f(1)
                let b = f(1, 2)
                let c = f()""");
        assertThat(callee(program, "a").fullName()).isEqualTo("f(_:)");
        assertThat(callee(program, "b").fullName()).isEqualTo("f(_:_:)");
        assertThat(callee(program, "c").fullName()).isEqualTo("f()");
        assertThat(type(program, "c")).isEqualTo(BOOLEAN);
    }

    @Test
    void parseProgramCallThatFitsNoFunctionFails() {
        // the message names the functions of the name by their full names
        assertThatThrownBy(() -> parseProgram(TWO_FS + "let a = f(z: 1)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(NO_FUNCTION_FITS + "f(x:), f(y:)");
        assertThatThrownBy(() -> parseProgram(TWO_FS + "let a = f(x: 1, y: 2)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(NO_FUNCTION_FITS + "f(x:), f(y:)");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a scope declares a full name once, also for a function and an overloaded function
            "extern func f(x: int) -> int\nextern func f(x: bigint) -> int",
            "func f(x: int) -> int { return x }\nextern func f(x: string) -> int",
            "extern func f(x: int) -> int\noverloaded func f<A>(x: A) {\n    extern variant <bigint> -> int\n}",
            "module m {\n    extern func f(x: int) -> int\n    extern func f(x: bigint) -> int\n}",
    })
    void parseProgramFunctionOfSameFullNameTwiceFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a scope can declare a function of a name and of labels only once");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a name is a variable or functions in one scope, as in Swift
            "let f = 1\nextern func f(x: int) -> int",
            "extern func f(x: int) -> int\nlet f = 1",
            "func g() -> void {\n    let f = 1\n    func f(x: int) -> int { return x }\n}",
    })
    void parseProgramVariableAndFunctionOfSameNameFail(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a name can be declared only once in a scope");
    }

    @Test
    void parseProgramInnerFunctionsHideOuterFunctionsOfName() {
        // the nearest scope that declares functions of the name gives all of them, as an inner variable hides an
        // outer one
        final String outer = """
                func f(x: int) -> int { return x }
                func g() -> int {
                    func f(y: int) -> int { return y }
                    return f(%s: 1)
                }""";
        assertThat(parseProgram(String.format(outer, "y")).statements()).hasSize(2);
        assertThatThrownBy(() -> parseProgram(String.format(outer, "x")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("an argument must have the label of its parameter, and no label if the parameter has none");
    }

    @Test
    void parseProgramFullNameNamesOneFunctionAsValue() {
        final IProgramFragment program = parseProgram(TWO_FS + """
                let g = f(x:)
                let h: (int) -> string = f(y:)
                let a = f(x:)(1)""");
        assertThat(referenced(program, (IFunctionReferenceFragment)value(program, "g")).fullName()).isEqualTo("f(x:)");
        assertThat(referenced(program, (IFunctionReferenceFragment)value(program, "h")).fullName()).isEqualTo("f(y:)");
        // the full name is a function value, whose call has no labels
        assertThat(type(program, "a")).isEqualTo(INT);
    }

    @Test
    void parseProgramFullNameTakesTypeArgumentsAndNamesFunctionOfModule() {
        final IProgramFragment program = parseProgram("""
                extern func id<T>(_ x: T) -> T
                extern func id<T>(first x: T, _ y: T) -> T
                module m {
                    extern func next(after x: int) -> int
                    extern func next(before x: int) -> int
                }
                let g = id<bigint>(_:)
                let h = m.next(after:)""");
        final IFunctionReferenceFragment g = (IFunctionReferenceFragment)value(program, "g");
        assertThat(g.function().orElseThrow().fullName()).isEqualTo("id(_:)");
        assertThat(g.typeArguments()).containsExactly(new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false));
        assertThat(((IFunctionReferenceFragment)value(program, "h")).function().orElseThrow().fullName())
                .isEqualTo("next(after:)");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a name of several functions needs the full name of one, also for a function of a module; a name in
            // parentheses is a value, so it names one function
            "let g = f",
            "let g: (int) -> int = f",
            "let g = (f)(x: 1)",
            "module m {\n    extern func next(after x: int) -> int\n    extern func next(before x: int) -> int\n}\n"
                    + "let g = m.next",
    })
    void parseProgramNameOfSeveralFunctionsAsValueFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(TWO_FS + text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("more than one function has the name of the reference, so its full name must "
                        + "name one: ");
    }

    @Test
    void parseProgramFullNameOfNoFunctionFails() {
        assertThatThrownBy(() -> parseProgram(TWO_FS + "let g = f(z:)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no function has the full name f(z:); the functions of its name are f(x:), f(y:)");
        // `_` stands for no label, and `_` in backticks is the label _
        assertThatThrownBy(() -> parseProgram(TWO_FS + "let g = f(_:)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no function has the full name f(_:); the functions of its name are f(x:), f(y:)");
        final IProgramFragment program = parseProgram("""
                extern func f(_ x: int) -> int
                extern func f(`_` x: int) -> string
                let a = f(1)
                let b = f(`_`: 1)
                let g = f(`_`:)""");
        assertThat(callee(program, "a").fullName()).isEqualTo("f(_:)");
        assertThat(callee(program, "b").fullName()).isEqualTo("f(`_`:)");
        assertThat(((IFunctionReferenceFragment)value(program, "g")).function().orElseThrow().fullName())
                .isEqualTo("f(`_`:)");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // labels without arguments follow only the name of a function: not a value, not a dot call
            "let v = { (x: int) in x }\nlet e = v(x:)",
            "extern func inc(x: int) -> int\nlet e = (inc)(x:)",
            "extern func inc(_ x: int) -> int\nlet e = 1.inc(x:)",
            "let e = f(x: 1)(x:)",
    })
    void parseProgramLabelsWithoutArgumentsAfterOtherExpressionFail(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(TWO_FS + text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("only the name of a function takes its labels without arguments, as f(x:) does; a dot "
                        + "call and a call of a value have arguments");
    }

    @Test
    void parseProgramTrailingClosureFitsLastParameterOfFunctionType() {
        // the trailing closure fits the last parameter whatever its label, but only one of a function type
        final IProgramFragment program = parseProgram("""
                extern func f(x: int, y: int) -> int
                extern func f(x: int, g: (int) -> int) -> string
                let a = f(x: 1) { v in v }
                let b = f(x: 1, y: 2)""");
        assertThat(callee(program, "a").fullName()).isEqualTo("f(x:g:)");
        assertThat(callee(program, "b").fullName()).isEqualTo("f(x:y:)");
        assertThatThrownBy(() -> parseProgram("""
                extern func f(x: int, g: (int) -> int) -> int
                extern func f(x: int, h: (int) -> int) -> string
                let a = f(x: 1) { v in v }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the labels and the number of the arguments fit more than one function of the name of the "
                        + "call: f(x:g:), f(x:h:)");
    }

    @Test
    void parseProgramDotCallChoosesFunctionByLabelsAfterFirstArgument() {
        final IProgramFragment program = parseProgram("""
                extern func f(_ x: int, y: int) -> int
                extern func f(_ x: int, z: int) -> string
                extern func f(x: int) -> boolean
                let a = 1.f(y: 2)
                let b = 1.f(z: 2)""");
        assertThat(callee(program, "a").fullName()).isEqualTo("f(_:y:)");
        assertThat(callee(program, "b").fullName()).isEqualTo("f(_:z:)");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a dot call calls only a function whose first parameter has no label, also among several of a name
            "extern func inc(x: int) -> int\nlet e = 1.inc()",
            "extern func f(x: int) -> int\nextern func f(_ x: int, y: int) -> int\nlet e = 1.f()",
            "overloaded func add<A, B>(a: A, b: B) {\n    extern variant <int, int> -> int\n}\nlet e = 1.add(b: 2)",
    })
    void parseProgramDotCallOfFunctionWithLabelledFirstParameterFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(DOT_CALL_LABEL);
    }

    @Test
    void parseProgramOverloadedAndPlainFunctionShareName() {
        // an overloaded function and a plain function of one name differ in their labels; the call chooses by the
        // labels first, and then the variant by the types
        final IProgramFragment program = parseProgram("""
                overloaded func add<A, B>(a: A, b: B) {
                    extern variant <int, int> -> int
                    extern variant <string, string> -> string
                }
                extern func add(_ x: int, _ y: int) -> boolean
                let a = add(a: 1, b: 2)
                let b = add(a: "x", b: "y")
                let c = add(1, 2)""");
        assertThat(type(program, "a")).isEqualTo(INT);
        assertThat(type(program, "b")).isEqualTo(STRING);
        assertThat(type(program, "c")).isEqualTo(BOOLEAN);
    }

    @Test
    void parseProgramMembersOfModuleOfOneNameHaveOwnIdentities() {
        // two members of one name differ in their labels, so their identities differ, and lowering inlines each
        final IProgramFragment program = parseProgram("""
                module m {
                    func f(x: int) -> int { return x }
                    func f(y: int) -> string { return "y" }
                }
                let a = m.f(x: 1)
                let b = m.f(y: 2)""");
        assertThat(program.definitions().keySet())
                .extracting(IFunctionIdentityFragment::fullName)
                .containsExactly("f(x:)", "f(y:)");
        assertThat(type(program, "b")).isEqualTo(STRING);
        assertThat(Lowering.lower(program).statements()).isNotEmpty();
    }

    @Test
    void parseProgramImportOfNameImportsAllItsFunctions() {
        final String module = """
                module m {
                    extern func f(x: int) -> int
                    extern func f(y: int) -> string
                }
                """;
        final IProgramFragment imported = parseProgram(module + """
                import m.f
                let a = f(x: 1)
                let b = f(y: 1)""");
        assertThat(type(imported, "b")).isEqualTo(STRING);
        // the other name keeps the labels, and the functions of the top level join those of the import
        final IProgramFragment renamed = parseProgram(module + """
                extern func g(z: int) -> boolean
                import m.f as g
                let a = g(x: 1)
                let c = g(z: 1)""");
        assertThat(callee(renamed, "a").fullName()).isEqualTo("f(x:)");
        assertThat(type(renamed, "c")).isEqualTo(BOOLEAN);
        // a function of the top level and an imported one cannot have the same full name
        assertThatThrownBy(() -> parseProgram(module + "extern func f(x: int) -> bigint\nimport m.f"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a scope can declare a function of a name and of labels only once");
    }

    @Test
    void parseProgramOperatorCallsAnnotatedFunctionOfName() {
        // an operator names one function, also if the name has several
        final IProgramFragment program = parseProgram("""
                @infix("+") extern func plus(_ a: int, _ b: int) -> int
                extern func plus(a: int, b: int) -> string
                let a = 1 + 2
                let b = plus(a: 1, b: 2)""");
        assertThat(callee(program, "a").fullName()).isEqualTo("plus(_:_:)");
        assertThat(type(program, "b")).isEqualTo(STRING);
    }

    /**
     * Returns the expression of the let of the given name.
     */
    @Nonnull
    private static IExpressionFragment value(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        return program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(let -> let.name().equals(name))
                .findFirst()
                .orElseThrow()
                .expression();
    }

    /**
     * Returns the type of the expression of the let of the given name.
     */
    @Nonnull
    private static IType type(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        return value(program, name).type();
    }

    /**
     * Returns the function that the call in the let of the given name calls.
     */
    @Nonnull
    private static IFunctionFragment callee(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        final IFunctionCallFragment call = (IFunctionCallFragment)value(program, name);
        return referenced(program, (IFunctionReferenceFragment)call.callee());
    }

    /**
     * Returns the function that a reference names: the function that it holds, or the definition of its identity.
     */
    @Nonnull
    private static IFunctionFragment referenced(@Nonnull final IProgramFragment program,
                                                @Nonnull final IFunctionReferenceFragment reference) {
        return reference.function().orElseGet(() -> program.definition(reference.identity().orElseThrow()));
    }
}
