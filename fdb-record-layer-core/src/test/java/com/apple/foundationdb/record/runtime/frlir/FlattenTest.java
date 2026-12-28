/*
 * FlattenTest.java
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
 * Runs the example script {@code flatten.frlir}: a flatten of records that are nested to any depth, which gives the
 * leaves of a record as a stream. The variant for a record is a template with a pack loop, so the checker checks a
 * template instance for each record type of the nesting, and no function calls itself at run time. The test prints
 * the program after lowering and after resolution. The other tests show records with empty records as fields, a
 * resume after each leaf, and the error for a leaf that is not an int.
 */
@Tag(Tags.RequiresFDB)
class FlattenTest extends FDBRecordStoreTestBase {
    /**
     * The example script, relative to the root of the scripts.
     */
    private static final String FLATTEN = RUNTIME + "examples/flatten.frlir";

    @Test
    void flattenGivesLeavesInOrderOfRecord() throws Exception {
        final IProgramFragment lowered = Lowering.lower(script());
        System.out.println("==== flatten.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("==== flatten.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        assertThat(results(ExecutableProgram.link(resolved), null)).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    void flattenOfEmptyRecordsGivesNoLeaves(@TempDir final Path scripts) throws Exception {
        // the statement after the result of the example is the result of the script now; an empty record has no
        // fields, so the pack loop of its template instance has no copy of its block
        final IProgramFragment checked =
                check(scripts, "flatten((a: #record(), b: 1, c: (d: #record(), e: 2), f: #record()))");
        assertThat(results(link(checked), null)).containsExactly(1, 2);
    }

    @Test
    void flattenResumesAfterEveryLeaf() throws Exception {
        // a continuation after a leaf of the innermost record has a position in each of the three stream blocks of
        // the nesting, and a resume continues with the next leaf
        final ExecutableProgram program = link(script());
        final List<Object> all = results(program, null);
        for (int result = 0; result < all.size(); result++) {
            final List<Object> resumed = new ArrayList<>(all.subList(0, result + 1));
            resumed.addAll(results(program, continuationAfter(program, result)));
            assertThat(resumed).as("a resume after result %d", result).isEqualTo(all);
        }
    }

    @Test
    void flattenRejectsLeafOfOtherType(@TempDir final Path scripts) {
        // no variant of flatten takes a string; the message names each template instance of the chain, the inner one
        // first
        assertThatThrownBy(() -> check(scripts, "let leaves = flatten((a: 1, b: (c: \"x\")))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference "
                                + "(in the template instance of flatten(_:) for record<c: string>) "
                                + "(in the template instance of flatten(_:) for record<a: int, b: record<c: string>>)"));
    }

    /**
     * Returns the example script, checked with the other scripts.
     */
    @Nonnull
    private static IProgramFragment script() throws Exception {
        return Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(FLATTEN)));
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
        final Path script = scripts.resolve(FLATTEN);
        Files.createDirectories(script.getParent());
        Files.writeString(script, Files.readString(FrlIrResources.scriptsRoot().resolve(FLATTEN)) + statement + "\n");
        return Objects.requireNonNull(FrlIrResources.runtimeLibrary().checkScripts(scripts).get(Path.of(FLATTEN)));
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
