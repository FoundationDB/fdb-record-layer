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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.referencedFunction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for templates: generic functions whose bodies have a call that depends on their type parameters, as a call of
 * an overloaded function on a value of a type parameter. The checker checks such a body for each list of concrete
 * type arguments that a reference gives, as a compiler of C++ checks a template, and the reference refers to that
 * template instance.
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
            overloaded func equals<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> boolean
                extern variant <string, string> -> boolean
            }
            func same<T>(_ a: T, _ b: T) -> boolean {
                return equals(a, b)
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
        // each list of type arguments has one template instance, which the checker checks for the concrete types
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
        // the template instance calls the variant for its types
        final IFunctionCallFragment call = (IFunctionCallFragment)FrlIrParsing.returnedValue(forInts);
        assertThat(referencedFunction(program, (IFunctionReferenceFragment)call.callee()).variant().orElseThrow()
                .typeArguments()).containsExactly(INT, INT);
        // the same type arguments give the same template instance
        assertThat(calledFunction(program, "z")).isSameAs(forInts);
    }

    @Test
    void parseProgramTemplateIsCheckedForEachInstance() {
        // no variant takes two doubles, which the template instance shows, with the template and its types
        assertThatThrownBy(() -> parseProgram(SAME + "let x = same(1.5, 2.5)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no variant of the overloaded function fits the types of the call or the reference "
                        + "(in the template instance of same(_:_:) for double)");
    }

    @Test
    void parseProgramTemplateWithoutReferenceHasNoInstance() {
        // a template that no reference instantiates is not checked for any type; here, no variant would fit a record
        final List<IStatementFragment> statements = parseProgram(SAME + """
                func sameRecord<T>(_ a: T) -> boolean {
                    return equals(#record(value: a), #record(value: a))
                }""").statements();
        assertThat(statements.get(statements.size() - 1)).isInstanceOf(IFunctionTemplateFragment.class);
    }

    @Test
    void parseProgramTemplateChecksPartsThatDoNotDependOnTypeParameters() {
        // the let does not depend on T, so its error comes from the definition, without a template instance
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
        // the value of a dependent call is dependent, so a let of it and an if on it are checked in each template
        // instance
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
        // same(a, a) has type arguments that depend on U, so the template instance of twice instantiates same in turn
        final IProgramFragment program = parseProgram(SAME + """
                func twice<U>(_ a: U) -> boolean {
                    return same(a, a)
                }
                let x = twice(7)""");
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.get(statements.size() - 2)).isInstanceOf(IFunctionTemplateFragment.class);
        final IFunctionDefinitionFragment twiceForInts = calledFunction(program, "x");
        final IFunctionCallFragment inner = (IFunctionCallFragment)FrlIrParsing.returnedValue(twiceForInts);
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
                    return a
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

    @ParameterizedTest
    @ValueSource(strings = {
            // a statement after a dependent call
            """
            func g<T>(_ x: T) -> int {
                let e = equals(x, x)
                return later(1)
            }""",
            // the closure of a dependent call
            """
            overloaded func apply<A, B>(_ x: A, _ f: B) {
                extern variant <int, (int) -> int> -> int
            }
            func g<T>(_ x: T) -> int { return apply(x, { y in later(y) }) }""",
            // a switch, an if let, a for, and a consume on a dependent value
            """
            typealias ordering = enum<LESS = -1, EQUAL, GREATER>
            overloaded func cmp<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> ordering
            }
            func g<T>(_ x: T) -> int {
                switch cmp(x, x) {
                    case .LESS:
                        return later(1)
                    default:
                        return 0
                }
            }""",
            """
            overloaded func opt<A>(_ a: A) {
                extern variant <int> -> int?
            }
            func g<T>(_ x: T) -> int {
                if let v = opt(x) {
                    return later(v)
                }
                return 0
            }""",
            """
            overloaded func arr<A>(_ a: A) {
                extern variant <int> -> [int]
            }
            func g<T>(_ x: T) -> int {
                for v in arr(x) {
                    let w = later(v)
                }
                return 0
            }""",
            """
            overloaded func src<A>(_ a: A) {
                extern variant <int> -> stream<int>
            }
            func g<T>(_ x: T) -> stream<int> {
                return stream {
                    consume src(x) {
                        case .value(v):
                            yield later(v)
                        case .stopped(reason):
                            yield break reason
                    }
                }
            }""",
            // a pack loop, whose block the probe checks once, with variables of the dependent type
            """
            func g<each F>(_ r: record<repeat each F>) -> int {
                for x in repeat each r {
                    let w = later(1)
                }
                return 0
            }"""})
    void parseProgramTemplateCannotCallLaterFunction(@Nonnull final String template) {
        // at its definition, the probe of a template resolves every name of the body, also in the parts that depend on
        // a type parameter; so a template instance, which the checker checks later, sees no declaration after the
        // template
        assertThatThrownBy(() -> parseProgram(SAME + template + "\nfunc later(_ v: int) -> int { return v }"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("unknown name");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // only the dependent result of max, the last argument, makes the call of min dependent
            "func clamp<T>(_ x: T, _ lo: T) -> T { return min(3, max(x, lo)) }\nlet r = clamp(5, 1)",
            // only the last argument makes the call of min dependent, and before it, no variant gives a T
            "func lower<T>(_ x: T) -> T { return min(max(1, 2), x) }\nlet r = lower(5)",
            // only the last argument makes the call of min dependent, and before it, one variant gives an int
            "func lower<T>(_ x: T) -> int { return min(max(1, 2), x) }\nlet r = lower(5)"})
    void parseProgramCallWithDependentArgumentIsDependent(@Nonnull final String template) {
        // the template instance for int calls the variant of min for ints
        final IProgramFragment program = parseProgram("""
                overloaded func min<A, B>(_ a: A, _ b: B) {
                    extern variant <int, int> -> int
                    extern variant <double, double> -> double
                }
                overloaded func max<A, B>(_ a: A, _ b: B) {
                    extern variant <int, int> -> int
                    extern variant <double, double> -> double
                }
                """ + template);
        final IFunctionCallFragment call =
                (IFunctionCallFragment)FrlIrParsing.returnedValue(calledFunction(program, "r"));
        assertThat(referencedFunction(program, (IFunctionReferenceFragment)call.callee()).variant().orElseThrow()
                .typeArguments()).containsExactly(INT, INT);
    }

    @Test
    void parseProgramCallWhoseArgumentALaterCallMakesDependentIsDependent() {
        // when the call one(v) ends, the parameter v of the closure has no type yet; the later call same(v, x) makes
        // it a T, so one(v) is dependent, f is a template, and its template instance for int checks
        final IProgramFragment program = parseProgram("""
                overloaded func one<A>(_ a: A) {
                    extern variant <int> -> int
                }
                extern func same<U>(_ a: U, _ b: U) -> U
                func f<T>(_ x: T) -> int {
                    let g = { v in #record(a: one(v), b: same(v, x)) }
                    return 0
                }
                let r = f(5)""");
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.get(statements.size() - 2)).isInstanceOf(IFunctionTemplateFragment.class);
        assertThat(calledFunction(program, "r").parameters()).extracting(IFunctionDefinitionFragment.Parameter::type)
                .containsExactly(INT);
    }

    @Test
    void parseProgramFieldAccessOfCallWithLiteralArgumentInGenericBodyChecks() {
        // the literal 1 gives its kinds to the type argument of mk, so no later part of the statement can make the call
        // dependent; rule 1 decides the call at once in the generic body, so the record is known at the field access
        final IProgramFragment program = parseProgram("""
                overloaded func mk<A>(_ a: A) {
                    extern variant <int> -> record<name: string>
                    extern variant <string> -> record<id: int>
                }
                func f<T>(_ x: T) -> string {
                    return mk(1).name
                }
                let r = f(5)""");
        final List<IStatementFragment> statements = program.statements();
        assertThat(statements.get(statements.size() - 2)).isNotInstanceOf(IFunctionTemplateFragment.class);
    }

    @Test
    void parseProgramFieldAccessOfCallWithOpenArgumentInGenericBodyFails() {
        // the type of the closure parameter v is open, and a later part of the statement could make it a T; so in the
        // generic body, rule 1 does not decide mk(v) before the end of the statement, and the record is not known at
        // the field access
        assertThatThrownBy(() -> parseProgram("""
                overloaded func mk<A>(_ a: A) {
                    extern variant <int> -> record<name: string>
                }
                func f<T>(_ x: T) -> int {
                    let g = { v in mk(v).name }
                    return 0
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the type of a record must be known where a field of it is accessed");
    }

    @Test
    void parseProgramFieldAccessOfCallWithOpenArgumentOutsideGenericBodyChecks() {
        // outside a generic body, no call can be dependent, so rule 1 decides mk(v) at once
        assertThatCode(() -> parseProgram("""
                overloaded func mk<A>(_ a: A) {
                    extern variant <int> -> record<name: string>
                }
                func f(_ x: int) -> int {
                    let g = { v in mk(v).name }
                    return 0
                }""")).doesNotThrowAnyException();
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
