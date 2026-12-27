/*
 * FrlIrTemplateParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.referencedFunction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for templates: generic functions whose bodies have a call that depends on their type parameters, as a call of
 * an overloaded function on a value of a type parameter. The checker checks such a body for each list of concrete
 * type arguments that a reference gives, as a compiler of C++ checks a template, and the reference refers to that
 * instance.
 */
class FrlIrTemplateParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);

    /**
     * An overloaded function with variants for ints and strings, and a template that calls it on values of its type
     * parameter.
     */
    private static final String SAME = """
            overloaded func equals<A, B>(_ a: A, _ b: B)
            extern variant func equals<int, int>(_ a: int, _ b: int) -> boolean
            extern variant func equals<string, string>(_ a: string, _ b: string) -> boolean
            func same<T>(_ a: T, _ b: T) -> boolean {
                equals(a, b)
            }
            """;

    @Test
    void parseProgramGenericFunctionWithDependentCallIsTemplate() {
        // the call equals(a, b) depends on T, so no variant fits it before T is concrete
        final List<IStatementFragment> statements = parseProgram(SAME).statements();
        assertThat(statements.get(statements.size() - 1)).isInstanceOfSatisfying(IFunctionTemplateFragment.class,
                template -> {
                    assertThat(template.name()).isEqualTo("same");
                    assertThat(template.typeParameters()).hasSize(1);
                    assertThat(template.resultType()).isEqualTo(BOOLEAN);
                });
    }

    @Test
    void parseProgramReferenceToTemplateRefersToInstance() {
        // each list of type arguments has one instance, which the checker checks for the concrete types
        final IProgramFragment program = parseProgram(SAME + """
                let x = same(1, 2)
                let y = same("a", "b")
                let z = same(3, 4)""");
        final IFunctionDefinitionFragment forInts = calledFunction(program, "x");
        final IFunctionDefinitionFragment forStrings = calledFunction(program, "y");
        assertThat(forInts.typeParameters()).isEmpty();
        assertThat(forInts.parameters()).extracting(IFunctionDefinitionFragment.Parameter::type)
                .containsExactly(INT, INT);
        assertThat(forStrings.parameters()).extracting(IFunctionDefinitionFragment.Parameter::type)
                .containsExactly(STRING, STRING);
        // the instance calls the variant for its types
        final IFunctionCallFragment call = (IFunctionCallFragment)forInts.body().statements().get(0);
        assertThat(referencedFunction(program, (IFunctionReferenceFragment)call.callee()).variant().orElseThrow()
                .typeArguments()).containsExactly(INT, INT);
        // the same type arguments give the same instance
        assertThat(calledFunction(program, "z")).isSameAs(forInts);
    }

    @Test
    void parseProgramTemplateIsCheckedForEachInstance() {
        // no variant takes two doubles, which the instance shows, with the template and its types
        assertThatThrownBy(() -> parseProgram(SAME + "let x = same(1.5, 2.5)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no variant of the overloaded function fits the types of the call or the reference "
                        + "(in the instance of same for double)");
    }

    @Test
    void parseProgramTemplateWithoutReferenceHasNoInstance() {
        // a template that no reference instantiates is not checked for any type; here, no variant would fit a record
        final List<IStatementFragment> statements = parseProgram(SAME + """
                func sameRecord<T>(_ a: T) -> boolean {
                    equals(#record(value: a), #record(value: a))
                }""").statements();
        assertThat(statements.get(statements.size() - 1)).isInstanceOf(IFunctionTemplateFragment.class);
    }

    @Test
    void parseProgramTemplateChecksPartsThatDoNotDependOnTypeParameters() {
        // the let does not depend on T, so its error comes from the definition, without an instance
        assertThatThrownBy(() -> parseProgram(SAME + """
                func wrong<T>(_ a: T) -> boolean {
                    let n: int = "not an int"
                    return equals(a, a)
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the expression of a let must be of the type stated for the variable or of a subtype of it");
    }

    @Test
    void parseProgramDependentValuesFlowThroughLetsAndConditions() {
        // the value of a dependent call is dependent, so a let of it and an if on it are checked in each instance
        final IProgramFragment program = parseProgram(SAME + """
                func count<T>(_ a: T, _ b: T) -> int {
                    let isSame = equals(a, b)
                    if isSame {
                        return 1
                    }
                    return 0
                }
                let n = count("a", "a")""");
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.get(statements.size() - 2)).isInstanceOf(IFunctionTemplateFragment.class);
        assertThat(calledFunction(program, "n").parameters())
                .extracting(IFunctionDefinitionFragment.Parameter::type)
                .containsExactly(STRING, STRING);
    }

    @Test
    void parseProgramGenericFunctionThatCallsTemplateGenericallyIsTemplate() {
        // same(a, a) has type arguments that depend on U, so the instance of twice instantiates same in turn
        final IProgramFragment program = parseProgram(SAME + """
                func twice<U>(_ a: U) -> boolean {
                    same(a, a)
                }
                let x = twice(7)""");
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.get(statements.size() - 2)).isInstanceOf(IFunctionTemplateFragment.class);
        final IFunctionDefinitionFragment twiceForInts = calledFunction(program, "x");
        final IFunctionCallFragment inner = (IFunctionCallFragment)twiceForInts.body().statements().get(0);
        final IFunctionDefinitionFragment sameForInts =
                (IFunctionDefinitionFragment)referencedFunction(program, (IFunctionReferenceFragment)inner.callee());
        assertThat(sameForInts.parameters()).extracting(IFunctionDefinitionFragment.Parameter::type)
                .containsExactly(INT, INT);
    }

    @Test
    void parseProgramGenericFunctionWithoutDependentCallStaysGeneric() {
        // a generic function whose calls do not depend on its type parameters is checked once, as before
        final List<IStatementFragment> statements = parseProgram("""
                func identity<T>(_ a: T) -> T {
                    a
                }""").statements();
        assertThat(statements.get(0)).isInstanceOfSatisfying(IFunctionDefinitionFragment.class,
                definition -> assertThat(definition.typeParameters()).hasSize(1));
    }

    @Test
    void parseProgramTemplateCannotUseVariableOfBodyAroundIt() {
        assertThatThrownBy(() -> parseProgram(SAME + """
                let limit = 3
                func atLimit<T>(_ a: T, _ b: T) -> int {
                    if equals(a, b) {
                        return limit
                    }
                    return 0
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a generic function with a call that depends on its type parameters cannot use a variable "
                        + "of the body around it, only its parameters, functions, and types");
    }

    /**
     * Returns the function that the call in the let of the given name refers to.
     */
    @Nonnull
    private static IFunctionDefinitionFragment calledFunction(@Nonnull final IProgramFragment program,
                                                              @Nonnull final String letName) {
        final ILetFragment let = program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(candidate -> candidate.name().equals(letName))
                .findFirst()
                .orElseThrow();
        final IFunctionCallFragment call = (IFunctionCallFragment)let.expression();
        return (IFunctionDefinitionFragment)referencedFunction(program, (IFunctionReferenceFragment)call.callee());
    }
}
