/*
 * FrlIrPackExpansionParsingTest.java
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
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConcatenationFragment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static com.apple.foundationdb.record.ir.FrlIrParsing.referencedFunction;
import static com.apple.foundationdb.record.ir.FrlIrParsing.returnedValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the expansions of a record constructor with an expression: {@code repeat each e} adds the fields of each
 * record that a copy of {@code e} gives, and another value as one field, and {@code repeat e} adds the value of each
 * copy as one field. {@code each x} in {@code e} is the current field of the record {@code x}. An expansion keeps the
 * names and the numbers of the fields that it adds from a record, also {@code repeat each a}.
 */
class FrlIrPackExpansionParsingTest {
    /**
     * The flatten of records nested to any depth to one record: each field that is a record adds the fields of its
     * flatten.
     */
    private static final String FLATTEN = """
            overloaded func flatten<A>(_ x: A) {
                variant <int> { return x }
                variant<each F> <record<repeat each F>> {
                    return #record(repeat each flatten(each x))
                }
            }
            """;
    /**
     * A function that wraps each field of a record in a record of one field.
     */
    private static final String WRAP = """
            func wrap<T>(_ v: T) { return (value: v) }
            func wrapAll<each F>(_ x: record<repeat each F>) { return #record(repeat wrap(each x)) }
            """;
    /**
     * A function that pairs the fields of two records at the same positions.
     */
    private static final String ZIP = """
            func pair<T, U>(_ x: T, _ y: U) { return (x, y) }
            func zip<each A, each B>(_ a: record<repeat each A>, _ b: record<repeat each B>) {
                return #record(repeat pair(each a, each b))
            }
            """;

    @Test
    void parseProgramMapGivesOneFieldForEachField() {
        // repeat e keeps the shape of the record: one field for each field, with its name, also if the value is a
        // record
        final IProgramFragment program = parseProgram(WRAP + "let r = wrapAll((a: 1, b: \"x\"))");
        assertThat(valueOf(program, "r").type())
                .isEqualTo(parseType("record<a: record<value: int>, b: record<value: string>>"));
    }

    @Test
    void parseProgramSpliceAddsFieldsOfRecords() {
        // repeat each e adds the fields of each record that flatten gives, and an int as the field of its name
        final IProgramFragment program = parseProgram(FLATTEN + "let r = flatten((a: 1, b: (c: 2, d: (e: 3)), f: 4))");
        assertThat(valueOf(program, "r").type()).isEqualTo(parseType("record<a: int, c: int, e: int, f: int>"));
        // the template instance for the outer record computes flatten(x.1) once, as a part whose fields it adds
        final IFunctionDefinitionFragment instance = (IFunctionDefinitionFragment)calledBy(program, "r");
        assertThat(returnedValue(instance)).isInstanceOfSatisfying(IRecordConcatenationFragment.class,
                concatenation -> assertThat(concatenation.parts())
                        .extracting(IRecordConcatenationFragment.Part::addsFields)
                        .containsExactly(false, true, false));
    }

    @Test
    void parseProgramSpliceKeepsFieldsWithoutNames() {
        assertThat(valueOf(parseProgram(FLATTEN + "let r = flatten((1, (2, 3)))"), "r").type())
                .isEqualTo(parseType("record<int, int, int>"));
    }

    @Test
    void parseProgramExpansionOverSeveralRecords() {
        // the fields at the same position, pair by pair, with the names of the fields of the first record
        final IProgramFragment program = parseProgram(ZIP + "let z = zip((a: 1, b: \"x\"), (c: true, d: 2))");
        assertThat(valueOf(program, "z").type())
                .isEqualTo(parseType("record<a: record<int, boolean>, b: record<string, int>>"));
    }

    @Test
    void parseProgramMapOfPatternThatStartsWithField() {
        // a pattern that starts with the current field is in parentheses, since repeat each takes the value whose
        // fields it adds
        final IProgramFragment program = parseProgram("""
                func names<each F>(_ x: record<repeat each F>) { return #record(repeat (each x).name) }
                let n = names((p: (name: "a"), q: (name: "b")))""");
        assertThat(valueOf(program, "n").type()).isEqualTo(parseType("record<p: string, q: string>"));
    }

    @Test
    void parseProgramExpansionOutsideOfTemplate() {
        // the record has a known type, so the function is checked once, and the constructor of one field takes the
        // current field as its value
        final IProgramFragment program = parseProgram("""
                func wrapped(_ x: record<a: int, b: string>) { return #record(repeat (value: each x)) }
                let w = wrapped((a: 1, b: "x"))""");
        assertThat(valueOf(program, "w").type())
                .isEqualTo(parseType("record<a: record<value: int>, b: record<value: string>>"));
    }

    @Test
    void parseProgramSpliceOfOneRecordWithoutPack() {
        // repeat each without each adds the fields of the record that the expression gives, computed once
        final IProgramFragment program = parseProgram("""
                func pairOf() { return (a: 1, b: 2) }
                let r = #record(repeat each pairOf(), c: 3)""");
        assertThat(valueOf(program, "r").type()).isEqualTo(parseType("record<a: int, b: int, c: int>"));
        assertThat(valueOf(program, "r")).isInstanceOfSatisfying(IRecordConcatenationFragment.class,
                concatenation -> assertThat(concatenation.parts()).hasSize(2));
        assertThat(FrlIrPrinter.print(program)).contains("#record(repeat each ");
    }

    @Test
    void parseProgramSpliceOfEachRecord() {
        // the flatten of one level for any number of inner records: each x is an inner record, whose fields the
        // expansion adds
        final IProgramFragment program = parseProgram("""
                func flattenOne<each R>(_ x: record<repeat each R>) { return #record(repeat each each x) }
                let r = flattenOne(((a: 1, b: 2), (c: 3), (d: 4, e: 5)))""");
        assertThat(valueOf(program, "r").type()).isEqualTo(parseType("record<a: int, b: int, c: int, d: int, e: int>"));
    }

    @Test
    void parseProgramExpansionKeepsFieldNumbers() {
        // repeat each a adds the fields of a with their numbers, so the stated result type fits
        final IProgramFragment named = parseProgram("""
                func f(_ a: record<x(1): int>) -> record<x(1): int> { return #record(repeat each a) }""");
        assertThat(function(named, 0).resultType()).isEqualTo(parseType("record<x(1): int>"));
        // the fields of a record that an expression computes keep their numbers too, and a field of its own has none
        final IProgramFragment computed = parseProgram("""
                func g(_ a: record<x(1): int>) { return #record(repeat each (a), y: 2) }""");
        assertThat(function(computed, 0).resultType()).isEqualTo(parseType("record<x(1): int, y: int>"));
        // in a constructor with an expansion of an expression, repeat each a adds the fields of a with their numbers
        final IProgramFragment mixed = parseProgram("""
                func h(_ a: record<x(1): int>, _ b: record<p: int, q: int>) {
                    return #record(repeat each a, repeat (value: each b))
                }""");
        assertThat(function(mixed, 0).resultType())
                .isEqualTo(parseType("record<x(1): int, p: record<value: int>, q: record<value: int>>"));
    }

    @Nonnull
    static Stream<Arguments> invalidExpansions() {
        return Stream.of(
                // the fields of the record have distinct names and distinct field numbers
                Arguments.of(FLATTEN + "let r = flatten((a: 1, b: (a: 2)))",
                        "the fields of a record must have distinct names"),
                Arguments.of("func f(_ x: record<p: record<a(1): int>, q: record<b(1): int>>) {\n"
                        + "    return #record(repeat each each x)\n}", "the fields of a record must have distinct field "
                        + "numbers"),
                Arguments.of("func f(_ a: record<x(1): int>, _ b: record<y(1): int>) {\n"
                        + "    return #record(repeat each a, repeat each b)\n}", "the fields of a record must have "
                        + "distinct field numbers"),
                // the records of an expansion have the same number of fields
                Arguments.of(ZIP + "let z = zip((a: 1), (c: true, d: 2))",
                        "the records of an expansion must have the same number of fields"),
                // each is only in an expansion, and repeat needs it
                Arguments.of("func f(_ x: record<a: int>) { return each x }", "each names the current field of a "
                        + "record only in an expansion of a record constructor, repeat each … or repeat …"),
                Arguments.of("func f(_ x: record<a: int>) { return #record(repeat x) }",
                        "the expression of repeat names the current field of a record with each"),
                // the body of another function is not in the expansion, also if the checker checks it inside a copy,
                // because the copy needs its result type: g comes after f, so the checker checks it at the call
                Arguments.of("module m {\n    func f(_ x: record<a: int>) { return #record(repeat g(each x)) }\n"
                        + "    func g(_ x: int) { return each x }\n}", "each names the current field of a record only "
                        + "in an expansion of a record constructor, repeat each … or repeat …"),
                Arguments.of("module m {\n    func f(_ x: record<a: int>) { return #record(repeat g(each x)) }\n"
                        + "    func g<T>(_ x: T) { return each x }\n}", "each names the current field of a record "
                        + "only in an expansion of a record constructor, repeat each … or repeat …"),
                // repeat each without each needs a record
                Arguments.of("let r = #record(repeat each 1)", "repeat each without each adds the fields of a record "
                        + "that is not nullable, whose fields are known"),
                // type arguments state the fields, so an expansion cannot add more
                Arguments.of("func f(_ x: record<a: int>) { return #record<int>(repeat (each x)) }",
                        "a record constructor with type arguments cannot expand a record"));
    }

    @ParameterizedTest
    @MethodSource("invalidExpansions")
    void parseProgramInvalidExpansionFails(@Nonnull final String text, @Nonnull final String message) {
        assertThatThrownBy(() -> parseProgram(text))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith(message);
    }

    /**
     * Returns the expression of the let of a name at the top level of a checked program.
     */
    @Nonnull
    private static IExpressionFragment valueOf(@Nonnull final IProgramFragment program, @Nonnull final String name) {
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
     * Returns a statement at the top level of a checked program, which must be a function definition.
     *
     * @param position the position of the statement
     */
    @Nonnull
    private static IFunctionDefinitionFragment function(@Nonnull final IProgramFragment program, final int position) {
        return (IFunctionDefinitionFragment)program.statements().get(position);
    }

    /**
     * Returns the function that the call of the let of a name calls: for a template, its template instance.
     */
    @Nonnull
    private static Object calledBy(@Nonnull final IProgramFragment program, @Nonnull final String name) {
        final IFunctionCallFragment call = (IFunctionCallFragment)valueOf(program, name);
        return referencedFunction(program, (IFunctionReferenceFragment)call.callee());
    }
}
