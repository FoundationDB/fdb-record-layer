/*
 * FlattenArraysTest.java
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

package com.apple.foundationdb.record.runtime.frlir;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.ir.FrlIrLibraryException;
import com.apple.foundationdb.record.ir.FrlIrPrinter;
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static com.apple.foundationdb.record.ir.FrlIrResources.RUNTIME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs the example script {@code flattenArrays.frlir}: a flatten of records and arrays that are nested in each other
 * to any depth, which gives the int values as a stream. The key {@code [T]} of the variant for an array binds
 * {@code T} to the element type, so the checker checks a template instance for each array type of the nesting, as
 * for each record type, and no function calls itself at run time. The test prints the program after lowering and
 * after resolution. The other tests show arrays of arrays, arrays of records in a record, a resume after each value,
 * and the errors for elements of another type and for nullable elements.
 */
@Tag(Tags.RequiresFDB)
class FlattenArraysTest extends FDBRecordStoreTestBase {
    /**
     * The example script, relative to the root of the scripts.
     */
    private static final String FLATTEN_ARRAYS = RUNTIME + "examples/flattenArrays.frlir";

    @Test
    void flattenArraysGivesValuesInOrder() throws Exception {
        final IProgramFragment lowered = Lowering.lower(script());
        System.out.println("==== flattenArrays.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("==== flattenArrays.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        assertThat(results(ExecutableProgram.link(resolved), null)).containsExactly(1, 2, 3, 4);
    }

    @Test
    void flattenArraysTakesArraysOfArrays(@TempDir final Path scripts) throws Exception {
        // the statement after the result of the example is the result of the script now; the key [T] binds T to [int]
        // for the outer array, and to int for the inner arrays; an empty array gives no values
        final IProgramFragment checked = check(scripts, "flatten([[1, 2], [3], []])");
        assertThat(results(link(checked), null)).containsExactly(1, 2, 3);
    }

    @Test
    void flattenArraysTakesArrayOfRecordsInRecord(@TempDir final Path scripts) throws Exception {
        // the variant for a record calls the variant for an array for the field a, which calls the variant for a record
        // for each element
        final IProgramFragment checked = check(scripts, "flatten((a: [(b: 1), (b: 2)], c: 3))");
        assertThat(results(link(checked), null)).containsExactly(1, 2, 3);
    }

    @Test
    void flattenArraysResumesAfterEveryValue() throws Exception {
        // a continuation after a value of the field b has a position in the stream block of the outer array, of the
        // record, and of the inner array, and a resume continues with the next value
        final ExecutableProgram program = link(script());
        final List<Object> all = results(program, null);
        for (int result = 0; result < all.size(); result++) {
            final List<Object> resumed = new ArrayList<>(all.subList(0, result + 1));
            resumed.addAll(results(program, continuationAfter(program, result)));
            assertThat(resumed).as("a resume after result %d", result).isEqualTo(all);
        }
    }

    @Test
    void flattenArraysRejectsElementOfOtherType(@TempDir final Path scripts) {
        // the key [T] fits an array of strings with T = string, and the template instance for string calls flatten with
        // a string, which no variant takes
        assertThatThrownBy(() -> check(scripts, "let s = flatten([\"x\"])"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference "
                                + "(in the template instance of flatten(_:) for string)"));
    }

    @Test
    void flattenArraysRejectsNullableElements(@TempDir final Path scripts) {
        // the elements of [1, null] are of the type int?, and an int? is not an int, so no variant takes an element
        assertThatThrownBy(() -> check(scripts, "let n = flatten([1, null])"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference "
                                + "(in the template instance of flatten(_:) for int?)"));
    }

    /**
     * Returns the example script, checked with the other scripts.
     */
    @Nonnull
    private static IProgramFragment script() throws Exception {
        return Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(FLATTEN_ARRAYS)));
    }

    /**
     * Checks the example script with one more statement at its end, in a tree of scripts of its own, so that no other
     * script can fail first.
     *
     * @param scripts the root of the tree of scripts
     * @param statement the statement after the last statement of the example
     * @return the checked script
     */
    @Nonnull
    private static IProgramFragment check(@Nonnull final Path scripts, @Nonnull final String statement)
            throws Exception {
        final Path script = scripts.resolve(FLATTEN_ARRAYS);
        Files.createDirectories(script.getParent());
        Files.writeString(script,
                Files.readString(FrlIrResources.scriptsRoot().resolve(FLATTEN_ARRAYS)) + statement + "\n");
        return Objects.requireNonNull(
                FrlIrResources.runtimeLibrary().checkScripts(scripts).get(Path.of(FLATTEN_ARRAYS)));
    }

    /**
     * Lowers, resolves, and links a checked script.
     */
    @Nonnull
    private static ExecutableProgram link(@Nonnull final IProgramFragment checked) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(checked)));
    }

    /**
     * Runs a program whose value is a stream, in a transaction of its own, from a continuation, and gives its
     * elements.
     *
     * @param continuation the continuation to resume from, or {@code null} to start at the beginning
     */
    @Nonnull
    private List<Object> results(@Nonnull final ExecutableProgram program, @Nullable final byte[] continuation)
            throws Exception {
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE, continuation)) {
                return context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.asList())
                        .stream()
                        .map(result -> Objects.requireNonNull(result.getDatum()))
                        .collect(ImmutableList.toImmutableList());
            }
        }
    }

    /**
     * Runs a program up to a result, and gives the continuation after that result.
     *
     * @param result the position of the result, from 0
     */
    @Nonnull
    private byte[] continuationAfter(@Nonnull final ExecutableProgram program, final int result) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE, null)) {
                RecordCursorResult<QueryResult> next = null;
                for (int i = 0; i <= result; i++) {
                    next = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.onNext());
                }
                return Objects.requireNonNull(Objects.requireNonNull(next).getContinuation().toBytes());
            }
        }
    }
}
