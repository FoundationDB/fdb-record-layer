/*
 * FrlIrPatternVariantParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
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
 * Tests for variants with pattern keys: a variant with type parameters of its own, such as
 * {@code variant<T> <[T]> -> int} in the block of {@code size}, whose key a call fits if the type parameters can stand
 * for types that make the key the type arguments of the call. A reference to such a variant has these types as its
 * type arguments.
 */
class FrlIrPatternVariantParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType NULLABLE_STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, true);
    private static final IType BOOLEAN = new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);

    /**
     * An overloaded function with an extern variant for every array that is not nullable.
     */
    private static final String SIZE = """
            overloaded func size<A>(_ a: A) {
                extern variant<T> <[T]> -> int
            }
            """;

    /**
     * An overloaded function with variants for ints and strings, and a variant for two arrays of the same element type
     * that compares the first elements, with a call that depends on its type parameter.
     */
    private static final String EQ = """
            overloaded func eq<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> boolean
                extern variant <string, string> -> boolean
                variant<T> <[T], [T]> -> boolean {
                    return eq(a[0], b[0])
                }
            }
            """;

    @Test
    void parseProgramCallBindsTypeParameterOfPatternKey() {
        final IProgramFragment program = parseProgram(SIZE + """
                let xs: [int] = [1, 2]
                let n = size(xs)""");
        final IFunctionReferenceFragment reference = reference(program, "n");
        assertThat(reference.function().orElseThrow()).isInstanceOfSatisfying(IFunctionDeclarationFragment.class,
                declaration -> assertThat(declaration.typeParameters()).hasSize(1));
        assertThat(reference.typeArguments()).containsExactly(INT);
    }

    @Test
    void parseProgramTypeParameterOfPatternKeyCanStandForNullableType() {
        final IProgramFragment program = parseProgram(SIZE + """
                let xs: [string?] = ["a", null]
                let n = size(xs)""");
        assertThat(reference(program, "n").typeArguments()).containsExactly(NULLABLE_STRING);
    }

    @Test
    void parseProgramPatternKeyWithExplicitTypeArguments() {
        final IProgramFragment program = parseProgram(SIZE + """
                let xs: [string?] = ["a"]
                let n = size<[string?]>(xs)""");
        assertThat(reference(program, "n").typeArguments()).containsExactly(NULLABLE_STRING);
    }

    @Test
    void parseProgramPatternVariantWithDependentCallIsTemplate() {
        // eq(a[0], b[0]) depends on T, so the variant is a template, and a call refers to the template instance for its
        // types
        final IProgramFragment program = parseProgram(EQ + """
                let xs: [int] = [1, 2]
                let b = eq(xs, xs)""");
        final IOverloadedFunctionBlockFragment eq = (IOverloadedFunctionBlockFragment)program.statements().get(0);
        assertThat(eq.variants().get(2)).isInstanceOfSatisfying(IFunctionTemplateFragment.class,
                template -> assertThat(template.variant().orElseThrow().typeParameters()).hasSize(1));
        final IFunctionDefinitionFragment instance =
                (IFunctionDefinitionFragment)referencedFunction(program, reference(program, "b"));
        assertThat(instance.typeParameters()).isEmpty();
        assertThat(instance.resultType()).isEqualTo(BOOLEAN);
        // the template instance is the variant with the concrete key of its types
        assertThat(instance.variant().orElseThrow().typeArguments())
                .containsExactly(new IArrayType(false, INT), new IArrayType(false, INT));
        final IFunctionCallFragment inner = (IFunctionCallFragment)FrlIrParsing.returnedValue(instance);
        assertThat(referencedFunction(program, (IFunctionReferenceFragment)inner.callee()).variant().orElseThrow()
                .typeArguments()).containsExactly(INT, INT);
    }

    @Test
    void parseProgramInstanceOfPatternVariantCallsAnotherInstance() {
        // for arrays of arrays, the template instance for T = [int] calls eq on two [int], which is the template
        // instance for T = int
        final IProgramFragment program = parseProgram(EQ + """
                let xs: [[int]] = [[1], [2]]
                let b = eq(xs, xs)""");
        final IFunctionDefinitionFragment outer =
                (IFunctionDefinitionFragment)referencedFunction(program, reference(program, "b"));
        final IFunctionCallFragment call = (IFunctionCallFragment)FrlIrParsing.returnedValue(outer);
        final IFunctionDefinitionFragment inner =
                (IFunctionDefinitionFragment)referencedFunction(program, (IFunctionReferenceFragment)call.callee());
        assertThat(inner.variant().orElseThrow().typeArguments())
                .containsExactly(new IArrayType(false, INT), new IArrayType(false, INT));
    }

    @Test
    void parseProgramPatternVariantInstanceIsCheckedForItsTypes() {
        // no variant of eq takes two doubles, which only the template instance for T = double shows
        assertThatThrownBy(() -> parseProgram(EQ + """
                let xs: [double] = [1.5]
                let b = eq(xs, xs)"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no variant of the overloaded function fits the types of the call or the reference "
                        + "(in the template instance of eq(_:_:) for double)");
    }

    @Test
    void parseProgramNullableAndNotNullablePatternsCoexist() {
        // <[T]> and <[T]?> do not overlap; a call with [int] fits both, and the fewest nullability differences decide
        final String sizes = """
                overloaded func size<A>(_ a: A) {
                    extern variant<T> <[T]> -> int
                    extern variant<T> <[T]?> -> bigint
                }
                """;
        final IProgramFragment program = parseProgram(sizes + """
                let xs: [int] = [1]
                let ys: [int]? = null
                let m = size(xs)
                let n = size(ys)""");
        assertThat(referencedFunction(program, reference(program, "m")).variant().orElseThrow().typeArguments())
                .containsExactly(new IArrayType(false, new IGenericType("T", false)));
        assertThat(reference(program, "m").typeArguments()).containsExactly(INT);
        assertThat(referencedFunction(program, reference(program, "n")).variant().orElseThrow().typeArguments())
                .containsExactly(new IArrayType(true, new IGenericType("T", false)));
        assertThat(reference(program, "n").typeArguments()).containsExactly(INT);
    }

    @Test
    void parseProgramPatternKeyCannotOverlapConcreteKey() {
        assertThatThrownBy(() -> parseProgram("""
                overloaded func size<A>(_ a: A) {
                    extern variant<T> <[T]> -> int
                    extern variant <[int]> -> int
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no list of type arguments can fit the keys of two variants of an overloaded function");
        assertThatThrownBy(() -> parseProgram("""
                overloaded func size<A>(_ a: A) {
                    extern variant <[int?]> -> int
                    extern variant<T> <[T]> -> int
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no list of type arguments can fit the keys of two variants of an overloaded function");
    }

    @Test
    void parseProgramPatternKeysOverlapWhenOneTypeFitsBoth() {
        // T fits every type, and T? every nullable type, so int? fits both
        assertThatThrownBy(() -> parseProgram("""
                overloaded func pick<A>(_ a: A) {
                    extern variant<T> <T> -> int
                    extern variant<T> <T?> -> int
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("no list of type arguments can fit the keys of two variants of an overloaded function");
    }

    @Test
    void parseProgramPatternKeysThatNoTypeFitsDoNotOverlap() {
        // <T, [T]> and <[U], U> would need T = [U] and U = [T], which no type is
        final List<IStatementFragment> statements = parseProgram("""
                overloaded func pair<A, B>(_ a: A, _ b: B) {
                    extern variant<T> <T, [T]> -> int
                    extern variant<U> <[U], U> -> int
                }""").statements();
        assertThat(statements).singleElement()
                .isInstanceOfSatisfying(IOverloadedFunctionBlockFragment.class,
                        block -> assertThat(block.variants()).hasSize(2));
    }

    @Test
    void parseProgramTypeParameterOfVariantMustOccurInKey() {
        assertThatThrownBy(() -> parseProgram("""
                overloaded func size<A>(_ a: A) {
                    extern variant<T, U> <[T]> -> int
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("each type parameter of a variant must occur in its type arguments");
    }

    /**
     * Returns the reference that the call in the let of the given name calls.
     */
    @Nonnull
    private static IFunctionReferenceFragment reference(@Nonnull final IProgramFragment program,
                                                        @Nonnull final String letName) {
        final ILetFragment let = program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(candidate -> candidate.name().equals(letName))
                .findFirst()
                .orElseThrow();
        return (IFunctionReferenceFragment)((IFunctionCallFragment)let.expression()).callee();
    }
}
