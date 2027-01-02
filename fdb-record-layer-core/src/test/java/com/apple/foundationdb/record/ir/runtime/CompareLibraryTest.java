/*
 * CompareLibraryTest.java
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

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.record.ir.FrlIrPrinter;
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Descriptors;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the module Compare of the runtime library, a total order of values written in FRL-IR with templates,
 * pattern keys, and parameter packs. The tests compare records of many levels, with nullable fields, nullable nested
 * records, and fields of several primitive types, and they print the lowered and the resolved program, which show the
 * instances that the checker builds and the closures that lowering shares.
 */
@Tag(Tags.RequiresFDB)
class CompareLibraryTest extends FDBRecordStoreTestBase {
    /**
     * The start of each script: its package and the import of the functions of Compare.
     */
    private static final String START = """
            package test.compare

            import com.apple.foundationdb.record.runtime.frlir.Compare.*

            """;

    /**
     * Record types of five levels, with nullable fields and nullable nested records, and values of them that differ
     * at one place each.
     */
    private static final String ORDERS = """
            typealias money = record<amount: bigint, currency: string>
            typealias address = record<street: string, number: int?, zip: string?>
            typealias tags = record<vip: boolean, score: double?>
            typealias person = record<name: string, age: int?, home: address?, tags: tags>
            typealias deep = record<c: int, d: record<e: string?, f: record<g: bigint?, h: boolean>?>>
            typealias order = record<id: bigint, buyer: person, seller: person?, total: money, deep: deep>

            let alice: person = (name: "alice", age: 30, home: (street: "main", number: 1, zip: null),
                    tags: (vip: true, score: 1.5))
            let bob: person = (name: "bob", age: null, home: null, tags: (vip: false, score: null))
            let money100: money = (amount: 100, currency: "USD")
            // the reference order
            let o1: order = (id: 1, buyer: alice, seller: bob, total: money100,
                    deep: (c: 1, d: (e: "x", f: (g: 7, h: true))))
            // false instead of true in deep.d.f.h, five levels down
            let o2: order = (id: 1, buyer: alice, seller: bob, total: money100,
                    deep: (c: 1, d: (e: "x", f: (g: 7, h: false))))
            // no seller: a nullable nested record that is null
            let o3: order = (id: 1, buyer: alice, seller: null, total: money100,
                    deep: (c: 1, d: (e: "x", f: (g: 7, h: true))))
            // null instead of the record in deep.d.f
            let o4: order = (id: 1, buyer: alice, seller: bob, total: money100, deep: (c: 1, d: (e: "x", f: null)))
            // null instead of "x" in deep.d.e
            let o5: order = (id: 1, buyer: alice, seller: bob, total: money100,
                    deep: (c: 1, d: (e: null, f: (g: 7, h: true))))
            // a bigger amount: the field total comes before deep, so it decides first
            let o6: order = (id: 1, buyer: alice, seller: bob, total: (amount: 200, currency: "USD"),
                    deep: (c: 0, d: (e: null, f: null)))
            // the seller is alice instead of bob: "alice" is less than "bob"
            let o7: order = (id: 1, buyer: alice, seller: alice, total: money100,
                    deep: (c: 1, d: (e: "x", f: (g: 7, h: true))))
            """;

    @Test
    void compareDeeplyNestedRecords(@TempDir final Path scripts) throws Exception {
        final ExecutableProgram program = link(scripts, "orders", START + ORDERS + """
                stream {
                    yield equal(o1, o1)
                    yield equal(o1, o2)
                    yield notEqual(o1, o2)
                    yield greater(o1, o2)
                    yield less(o2, o1)
                    yield less(o3, o1)
                    yield greater(o3, o1)
                    yield less(o4, o1)
                    yield less(o5, o1)
                    yield greater(o6, o1)
                    yield less(o7, o1)
                    yield lessOrEqual(o1, o1)
                    yield greaterOrEqual(o1, o1)
                    yield lessOrEqual(o1, o2)
                    yield less(alice, bob)
                    yield equal(bob, bob)
                }""");
        assertThat(elements(program)).containsExactly(
                true,   // equal(o1, o1)
                false,  // equal(o1, o2): deep.d.f.h differs
                true,   // notEqual(o1, o2)
                true,   // greater(o1, o2): true is greater than false
                true,   // less(o2, o1)
                true,   // less(o3, o1): a null seller comes first
                false,  // greater(o3, o1)
                true,   // less(o4, o1): a null deep.d.f comes first
                true,   // less(o5, o1): a null deep.d.e comes first
                true,   // greater(o6, o1): total decides before deep
                true,   // less(o7, o1): the seller alice is less than bob
                true,   // lessOrEqual(o1, o1)
                true,   // greaterOrEqual(o1, o1)
                false,  // lessOrEqual(o1, o2)
                true,   // less(alice, bob)
                true);  // equal(bob, bob)
    }

    @Test
    void comparePrimitivesAndNullables(@TempDir final Path scripts) throws Exception {
        // a call with an int and an int? binds T to int?, so the variant for nullable types orders the null first
        final ExecutableProgram program = link(scripts, "primitives", START + """
                let none: int? = null
                let some: int? = 5
                let noName: string? = null
                let big: bigint = 10000000000
                let smaller: bigint = 9999999999
                stream {
                    yield less(1, 2)
                    yield greater("b", "a")
                    yield equal(true, true)
                    yield less(false, true)
                    yield less(none, 0)
                    yield equal(none, none)
                    yield greater(some, none)
                    yield equal(some, 5)
                    yield less(noName, "a")
                    yield lessOrEqual(2.5, 2.5)
                    yield greaterOrEqual(big, smaller)
                }""");
        assertThat(elements(program)).containsExactly(true, true, true, true, true, true, true, true, true, true,
                true);
    }

    @Test
    void compareRecordsNestedTenLevelsDeep(@TempDir final Path scripts) throws Exception {
        // each level of the records needs one more template instance of compare, and lowering inlines a chain of calls
        // of about the same length; both stay below their limits, see FrlIrOptions
        final ExecutableProgram program = link(scripts, "tenLevels", START + """
                let a = (n: (n: (n: (n: (n: (n: (n: (n: (n: (v: 1))))))))))
                let b = (n: (n: (n: (n: (n: (n: (n: (n: (n: (v: 2))))))))))
                stream {
                    yield less(a, b)
                    yield equal(a, a)
                    yield greater(a, b)
                }""");
        assertThat(elements(program)).containsExactly(true, true, false);
    }

    @Test
    void compareGivesOrderingWithNumbersOfJava(@TempDir final Path scripts) throws Exception {
        // the values of ordering have the numbers -1, 0, and 1, as the result of a comparison in Java
        final ExecutableProgram program = link(scripts, "orderings", START + """
                stream {
                    yield compare(1, 2)
                    yield compare("a", "a")
                    yield compare((x: 2, y: "b"), (x: 2, y: "a"))
                }""");
        assertThat(elements(program))
                .extracting(element -> ((Descriptors.EnumValueDescriptor)element).getNumber())
                .containsExactly(-1, 0, 1);
    }

    @Test
    void compareFloatingPointNumbersInTheOrderOfJava(@TempDir final Path scripts) throws Exception {
        // NaN equals NaN and is greater than every other value, and -0.0 is less than 0.0, as with Double.compare; the
        // operators of Logic would make NaN equal to every value and -0.0 equal to 0.0
        final ExecutableProgram program = link(scripts, "test/TestExterns", "floats", """
                @java("com.apple.foundationdb.record.ir.runtime") package test.TestExterns

                import com.apple.foundationdb.record.runtime.frlir.Compare.*

                extern func doubleNaN() -> double
                extern func floatNaN() -> float
                extern func doubleInfinity() -> double

                let nan = doubleNaN()
                let infinity = doubleInfinity()
                let negativeZero: double = -0.0
                let zero: double = 0.0
                let one: double = 1.0
                let floatNan = floatNaN()
                let floatNegativeZero: float = -0.0
                let floatZero: float = 0.0
                let floatOne: float = 1.0
                let maybeNan: double? = nan
                let noDouble: double? = null
                stream {
                    yield equal(nan, nan)
                    yield greater(nan, infinity)
                    yield greater(nan, one)
                    yield less(one, nan)
                    yield notEqual(nan, one)
                    yield less(negativeZero, zero)
                    yield notEqual(negativeZero, zero)
                    yield equal(zero, zero)
                    yield equal(floatNan, floatNan)
                    yield greater(floatNan, floatOne)
                    yield less(floatNegativeZero, floatZero)
                    yield less(noDouble, maybeNan)
                    yield equal((x: nan, y: negativeZero), (x: nan, y: negativeZero))
                    yield less((x: nan, y: negativeZero), (x: nan, y: zero))
                }""");
        assertThat(elements(program)).containsExactly(true, true, true, true, true, true, true, true, true, true, true,
                true, true, true);
    }

    /**
     * Checks a script with the runtime library, lowers and resolves it, prints both forms, and links it.
     */
    @Nonnull
    private static ExecutableProgram link(@Nonnull final Path scripts, @Nonnull final String name,
                                          @Nonnull final String text) throws Exception {
        return link(scripts, "test/compare", name, text);
    }

    /**
     * Checks a script in the directory of its package, see {@link #link(Path, String, String)}.
     *
     * @param directory the directory of the package of the script, relative to the root of the scripts
     */
    @Nonnull
    private static ExecutableProgram link(@Nonnull final Path scripts, @Nonnull final String directory,
                                          @Nonnull final String name, @Nonnull final String text) throws Exception {
        final Path script = scripts.resolve(directory).resolve(name + ".frlir");
        Files.createDirectories(script.getParent());
        Files.writeString(script, text);
        final IProgramFragment checked = FrlIrResources.runtimeLibrary()
                .checkScripts(scripts)
                .get(Path.of(directory, name + ".frlir"));
        final IProgramFragment lowered = Lowering.lower(checked);
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("// ---- lowered program of " + name + " ----");
        System.out.println(FrlIrPrinter.print(lowered));
        System.out.println("// ---- resolved program of " + name + " ----");
        System.out.println(FrlIrPrinter.print(resolved));
        return ExecutableProgram.link(resolved);
    }

    /**
     * Runs a program whose value is a stream, and gives its elements.
     */
    @Nonnull
    private List<Object> elements(@Nonnull final ExecutableProgram program) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE, null)) {
                final ImmutableList.Builder<Object> elements = ImmutableList.builder();
                RecordCursorResult<QueryResult> result =
                        context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.onNext());
                while (result.hasNext()) {
                    elements.add(Objects.requireNonNull(result.get()).getDatum());
                    result = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.onNext());
                }
                return elements.build();
            }
        }
    }
}
