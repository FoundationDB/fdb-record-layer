/*
 * FrlIrPackParsingTest.java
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

import com.apple.foundationdb.record.ir.fragments.IBlockStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Optional;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.referencedFunction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for parameter packs: {@code each F} stands for the fields of a record, {@code record<repeat each F>} expands
 * them, a pack loop runs a block once for each field, and a record constructor can expand records. A function or a
 * variant with a pack is a template, and the checker unrolls its pack loops in each template instance.
 */
class FrlIrPackParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);

    /**
     * A generic function that counts the fields of a record with a pack loop.
     */
    private static final String COUNT = """
            extern func plus(_ a: int, _ b: int) -> int
            func count<each F>(_ r: record<repeat each F>) -> int {
                var n = 0
                for x in repeat each r {
                    n = plus(n, 1)
                }
                return n
            }
            """;

    /**
     * Equality on ints and strings, and on any two records of the same fields, which compares the fields pair by pair
     * and calls the variant for the types of each pair, also the variant for records on nested records.
     */
    private static final String EQ = """
            overloaded func eq<A, B>(_ a: A, _ b: B) {
                extern variant <int, int> -> boolean
                extern variant <string, string> -> boolean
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
            """;

    /**
     * A generic function that concatenates two records, with a result type that expands two packs.
     */
    private static final String CONCAT = """
            func concat<each A, each B>(_ a: record<repeat each A>, _ b: record<repeat each B>)
                    -> record<repeat each A, repeat each B> {
                return #record(repeat each a, repeat each b)
            }
            """;

    /**
     * An overloaded function with a variant for a record of one record, and a variant for a record of two records
     * whose result type concatenates the packs of both records.
     */
    private static final String GROUPS = """
            overloaded func flatten<A>(_ x: A) {
                variant<each F> <record<record<repeat each F>>> -> record<repeat each F> {
                    let first = x.0
                    return #record(repeat each first)
                }
                variant<each F, each G> <record<record<repeat each F>, record<repeat each G>>>
                        -> record<repeat each F, repeat each G> {
                    let first = x.0
                    let second = x.1
                    return #record(repeat each first, repeat each second)
                }
            }
            """;

    @Test
    void parseProgramFunctionWithPackIsTemplate() {
        final List<IStatementFragment> statements = parseProgram(COUNT).statements();
        assertThat(statements.get(1)).isInstanceOfSatisfying(IFunctionTemplateFragment.class,
                template -> assertThat(template.typeParameters().get(0).isPack()).isTrue());
    }

    @Test
    void parseProgramCallBindsPackToFieldsOfRecord() {
        final IProgramFragment program = parseProgram(COUNT + "let c = count((a: 1, b: \"x\"))");
        final IFunctionDefinitionFragment instance = calledFunction(program, "c");
        assertThat(instance.typeParameters()).isEmpty();
        assertThat(instance.parameters().get(0).type()).isEqualTo(new IRecordType(false, ImmutableList.of(
                new IRecordType.Field(INT, Optional.of("a"), Optional.empty()),
                new IRecordType.Field(STRING, Optional.of("b"), Optional.empty()))));
    }

    @Test
    void parseProgramPackLoopIsUnrolledOncePerField() {
        // the loop becomes a block statement around one block statement for each field, each with the let of its field
        final IProgramFragment program = parseProgram(COUNT + "let c = count((a: 1, b: \"x\", c: 2))");
        final IFunctionDefinitionFragment instance = calledFunction(program, "c");
        final IBlockStatementFragment loop = (IBlockStatementFragment)instance.body().statements().get(1);
        assertThat(loop.block().statements()).hasSize(3);
        final IBlockStatementFragment second = (IBlockStatementFragment)loop.block().statements().get(1);
        assertThat(second.block().statements().get(0)).isInstanceOfSatisfying(ILetFragment.class,
                let -> assertThat(let.type()).isEqualTo(STRING));
    }

    @Test
    void parseProgramPackLoopWhoseBodyAlwaysReturnsHasOneCopy() {
        // the copies after the first one could never run, and no statement can follow a return
        final IProgramFragment program = parseProgram("""
                func first<each F>(_ r: record<repeat each F>) -> int {
                    for x in repeat each r {
                        return x
                    }
                }
                let f = first((a: 7, b: 8))""");
        final IBlockStatementFragment loop =
                (IBlockStatementFragment)calledFunction(program, "f").body().statements().get(0);
        assertThat(loop.block().statements()).hasSize(1);
    }

    @Test
    void parseProgramPackLoopOverRecordWithoutFields() {
        final IProgramFragment program = parseProgram(COUNT + "let c = count(#record())");
        final IBlockStatementFragment loop =
                (IBlockStatementFragment)calledFunction(program, "c").body().statements().get(1);
        assertThat(loop.block().statements()).isEmpty();
    }

    @Test
    void parseProgramRecordVariantCallsVariantOfEachPair() {
        // the template instance for record<a: int, b: string> calls eq<int, int> and eq<string, string>
        final IProgramFragment program = parseProgram(EQ + "let same = eq((a: 1, b: \"x\"), (a: 1, b: \"y\"))");
        final IFunctionDefinitionFragment instance = calledFunction(program, "same");
        assertThat(instance.variant().orElseThrow().typeParameters()).isEmpty();
        final IBlockStatementFragment loop = (IBlockStatementFragment)instance.body().statements().get(0);
        assertThat(loop.block().statements()).hasSize(2);
    }

    @Test
    void parseProgramRecordVariantOnNestedRecordsCallsItself() {
        // a field that is a record calls the template instance of the record variant for the record of that field
        parseProgram(EQ + "let same = eq((a: 1, b: (c: \"x\", d: 2)), (a: 1, b: (c: \"x\", d: 3)))");
    }

    @Test
    void parseProgramPrimitiveCallDoesNotFitRecordPattern() {
        // a pack stands for a record, so eq(1, 2) fits only eq<int, int>, also if the record variant comes first
        final IProgramFragment program = parseProgram("""
                overloaded func eq<A, B>(_ a: A, _ b: B) {
                    extern variant<each F> <record<repeat each F>, record<repeat each F>> -> boolean
                    extern variant <int, int> -> boolean
                }
                let same = eq(1, 2)""");
        final IFunctionCallFragment call = (IFunctionCallFragment)let(program, "same").expression();
        assertThat(referencedFunction(program, (IFunctionReferenceFragment)call.callee()).variant().orElseThrow()
                .typeArguments()).containsExactly(INT, INT);
    }

    @Test
    void parseProgramExternVariantWithPackGetsRecordAsTypeArgument() {
        final IProgramFragment program = parseProgram("""
                overloaded func size<A>(_ a: A) {
                    extern variant<each F> <record<repeat each F>> -> int
                }
                let n = size((a: 1, b: "x"))""");
        final IFunctionCallFragment call = (IFunctionCallFragment)let(program, "n").expression();
        assertThat(((IFunctionReferenceFragment)call.callee()).typeArguments())
                .containsExactly(new IRecordType(false, ImmutableList.of(
                        new IRecordType.Field(INT, Optional.of("a"), Optional.empty()),
                        new IRecordType.Field(STRING, Optional.of("b"), Optional.empty()))));
    }

    @Test
    void parseProgramRecordPatternCanBeNextToPrimitiveKeys() {
        assertThat(parseProgram(EQ).statements()).singleElement()
                .isInstanceOfSatisfying(IOverloadedFunctionBlockFragment.class,
                        block -> assertThat(block.variants()).hasSize(3));
    }

    @Test
    void parseProgramZipNeedsRecordsOfSameLength() {
        assertThatThrownBy(() -> parseProgram("""
                func pairs<each A, each B>(_ a: record<repeat each A>, _ b: record<repeat each B>) -> void {
                    for (x, y) in repeat (each a, each b) {
                    }
                }
                pairs((a: 1, b: 2), (c: 3))"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the records of a pack loop must have the same number of fields (in the template "
                        + "instance of pairs(_:_:) for record<a: int, b: int>, record<c: int>)");
    }

    @Test
    void parseProgramConcatenationHasFieldsOfBothPacks() {
        final IProgramFragment program = parseProgram(CONCAT + "let r = concat((x: 1), (y: \"s\"))");
        assertThat(letType(program, "r")).isEqualTo(new IRecordType(false, ImmutableList.of(
                new IRecordType.Field(INT, Optional.of("x"), Optional.empty()),
                new IRecordType.Field(STRING, Optional.of("y"), Optional.empty()))));
    }

    @Test
    void parseProgramConcatenationRejectsDuplicateNames() {
        assertThatThrownBy(() -> parseProgram(CONCAT + "let r = concat((x: 1), (x: 2))"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the fields of a record that expands packs must have distinct names and field numbers");
    }

    @Test
    void parseProgramVariantNextToVariantWithConcatenation() {
        // the call takes the variant for one record; the pattern instance of the other variant has a concatenation
        // whose packs no choice binds, and the choice removes it, so that it does not stay deferred
        final IProgramFragment program = parseProgram(GROUPS + "let r = flatten(#record((a: 1)))");
        assertThat(letType(program, "r")).isEqualTo(new IRecordType(false, ImmutableList.of(
                new IRecordType.Field(INT, Optional.of("a"), Optional.empty()))));
    }

    @Test
    void parseProgramVariantWithConcatenationIsChosen() {
        final IProgramFragment program = parseProgram(GROUPS + "let r = flatten(((a: 1), (b: \"s\")))");
        assertThat(letType(program, "r")).isEqualTo(new IRecordType(false, ImmutableList.of(
                new IRecordType.Field(INT, Optional.of("a"), Optional.empty()),
                new IRecordType.Field(STRING, Optional.of("b"), Optional.empty()))));
    }

    @Test
    void parseProgramDependentCallOfVariantWithConcatenation() {
        // in the probe of the template, the call depends on F and G, so its choice gets no variant, and the
        // concatenations of the pattern instances of both variants are removed
        final IProgramFragment program = parseProgram(GROUPS + """
                func pairs<each F, each G>(_ x: record<record<repeat each F>, record<repeat each G>>)
                        -> record<repeat each F, repeat each G> {
                    return flatten(x)
                }
                let r = pairs(((a: 1), (b: 2)))""");
        assertThat(letType(program, "r")).isEqualTo(new IRecordType(false, ImmutableList.of(
                new IRecordType.Field(INT, Optional.of("a"), Optional.empty()),
                new IRecordType.Field(INT, Optional.of("b"), Optional.empty()))));
    }

    @Test
    void parseProgramPackLoopOverKnownRecordOutsideTemplate() {
        final IProgramFragment program = parseProgram(COUNT + """
                let r = (a: 1, b: 2)
                var total = 0
                for x in repeat each r {
                    total = plus(total, x)
                }""");
        assertThat(program.statements().get(program.statements().size() - 1))
                .isInstanceOf(IBlockStatementFragment.class);
    }

    @Test
    void parseProgramTemplateWithPackChecksOtherPartsAtDefinition() {
        assertThatThrownBy(() -> parseProgram("""
                func wrong<each F>(_ r: record<repeat each F>) -> int {
                    let n: int = "not an int"
                    return 0
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the expression of a let must be of the type stated for the variable or of a subtype of it");
    }

    @Test
    void parseProgramPackMustBeBoundByParameter() {
        assertThatThrownBy(() -> parseProgram("func f<each F>(_ x: int) -> int { return x }"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("each parameter pack must occur in a parameter, or in the key of a variant, as the only "
                        + "field of a record, as in record<repeat each F>");
    }

    @Test
    void parseProgramPackIsNotType() {
        assertThatThrownBy(() -> parseProgram("func f<each F>(_ r: record<repeat each F>, _ y: F) -> void { }"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a parameter pack is a type only where it is expanded, as in record<repeat each F>");
    }

    @Test
    void parseProgramPackLoopCannotBreak() {
        assertThatThrownBy(() -> parseProgram("""
                func f<each F>(_ r: record<repeat each F>) -> void {
                    for x in repeat each r {
                        break
                    }
                }"""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("a break or a continue without a value must be in a while loop");
    }

    @Test
    void parseProgramTypeAliasCannotHavePack() {
        assertThatThrownBy(() -> parseProgram("typealias all<each F> = record<repeat each F>"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a type alias cannot have a parameter pack");
    }

    @Test
    void parseProgramEachAndRepeatStayNames() {
        assertThat(parseProgram("""
                let each = 1
                let repeat = each""").statements()).hasSize(2);
    }

    /**
     * Returns the type of the let of the given name.
     */
    @Nonnull
    private static IType letType(@Nonnull final IProgramFragment program, @Nonnull final String letName) {
        return let(program, letName).type();
    }

    /**
     * Returns the function that the call in the let of the given name refers to.
     */
    @Nonnull
    private static IFunctionDefinitionFragment calledFunction(@Nonnull final IProgramFragment program,
                                                              @Nonnull final String letName) {
        final IFunctionCallFragment call = (IFunctionCallFragment)let(program, letName).expression();
        return (IFunctionDefinitionFragment)referencedFunction(program, (IFunctionReferenceFragment)call.callee());
    }

    @Nonnull
    private static ILetFragment let(@Nonnull final IProgramFragment program, @Nonnull final String letName) {
        return program.statements()
                .stream()
                .filter(ILetFragment.class::isInstance)
                .map(ILetFragment.class::cast)
                .filter(candidate -> candidate.name().equals(letName))
                .findFirst()
                .orElseThrow();
    }
}
