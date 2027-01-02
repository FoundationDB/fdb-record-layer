/*
 * FlattenNestedToRecordTest.java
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
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

import static com.apple.foundationdb.record.ir.FrlIrResources.RUNTIME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs the example script {@code flattenNestedToRecord.frlir}: a flatten that gives one record with the ints of a
 * record whose records are nested to any depth. The variant for a record expands its pack through a call,
 * {@code #record(repeat each flatten(each x))}, and no variant states its result type: the checker infers the result
 * type of each template instance. The test prints the program after lowering and after resolution. The other tests
 * show fields without names, a deeper nesting, and the errors for fields with the same name and for a leaf of another
 * type.
 */
@Tag(Tags.RequiresFDB)
class FlattenNestedToRecordTest extends FDBRecordStoreTestBase {
    /**
     * The example script, relative to the root of the scripts.
     */
    private static final String FLATTEN_NESTED_TO_RECORD = RUNTIME + "examples/flattenNestedToRecord.frlir";

    @Test
    void flattenNestedToRecordGivesIntsInOrder() throws Exception {
        final IProgramFragment checked = Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(FLATTEN_NESTED_TO_RECORD)));
        final IProgramFragment lowered = Lowering.lower(checked);
        System.out.println("==== flattenNestedToRecord.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("==== flattenNestedToRecord.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        final List<Message> results = results(ExecutableProgram.link(resolved));
        assertThat(results).hasSize(1);
        assertThat(fieldNames(results.get(0))).containsExactly("a", "c", "e", "f", "g");
        assertThat(values(results.get(0))).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    void flattenNestedToRecordKeepsFieldsWithoutNames(@TempDir final Path scripts) throws Exception {
        // the statement after the result of the example is the result of the script now; the fields of the result
        // have no names, as the fields of the records in the argument
        final List<Message> results = results(link(check(scripts, "explode([flatten((1, (2, 3)))])")));
        assertThat(results).hasSize(1);
        assertThat(values(results.get(0))).containsExactly(1, 2, 3);
    }

    @Test
    void flattenNestedToRecordTakesAnyDepth(@TempDir final Path scripts) throws Exception {
        // the checker makes one template instance for each of the five record types of the nesting
        final List<Message> results = results(link(check(scripts,
                "explode([flatten((a: (b: (c: (d: (e: 1)))), f: 2))])")));
        assertThat(results).hasSize(1);
        assertThat(fieldNames(results.get(0))).containsExactly("e", "f");
        assertThat(values(results.get(0))).containsExactly(1, 2);
    }

    @Test
    void flattenNestedToRecordRejectsFieldsWithSameName(@TempDir final Path scripts) {
        // the record constructor of the template instance for the outer record gets the field a of the outer record
        // and the field a of the inner record
        assertThatThrownBy(() -> check(scripts, "let r = flatten((a: 1, b: (a: 2)))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "the fields of a record must have distinct names "
                                + "(in the template instance of flatten(_:) for record<a: int, b: record<a: int>>)"));
    }

    @Test
    void flattenNestedToRecordRejectsLeafOfOtherType(@TempDir final Path scripts) {
        // the template instance for the record calls flatten with a string, which no variant takes
        assertThatThrownBy(() -> check(scripts, "let r = flatten((a: 1, b: \"x\"))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference "
                                + "(in the template instance of flatten(_:) for record<a: int, b: string>)"));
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
        final Path script = scripts.resolve(FLATTEN_NESTED_TO_RECORD);
        Files.createDirectories(script.getParent());
        Files.writeString(script,
                Files.readString(FrlIrResources.scriptsRoot().resolve(FLATTEN_NESTED_TO_RECORD)) + statement + "\n");
        return Objects.requireNonNull(
                FrlIrResources.runtimeLibrary().checkScripts(scripts).get(Path.of(FLATTEN_NESTED_TO_RECORD)));
    }

    /**
     * Lowers, resolves, and links a checked script.
     */
    @Nonnull
    private static ExecutableProgram link(@Nonnull final IProgramFragment checked) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(checked)));
    }

    /**
     * Runs a program whose value is a stream of records, and gives its elements.
     */
    @Nonnull
    private List<Message> results(@Nonnull final ExecutableProgram program) throws Exception {
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE, null)) {
                return context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.asList())
                        .stream()
                        .map(result -> (Message)Objects.requireNonNull(result.getDatum()))
                        .collect(ImmutableList.toImmutableList());
            }
        }
    }

    /**
     * Returns the names of the fields of a record, in order.
     */
    @Nonnull
    private static List<String> fieldNames(@Nonnull final Message message) {
        return message.getDescriptorForType()
                .getFields()
                .stream()
                .map(Descriptors.FieldDescriptor::getName)
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the values of the fields of a record, in order. A field without a name in FRL-IR has a generated name
     * in its message, so the values come from the positions of the fields.
     */
    @Nonnull
    private static List<Object> values(@Nonnull final Message message) {
        return message.getDescriptorForType()
                .getFields()
                .stream()
                .map(message::getField)
                .collect(ImmutableList.toImmutableList());
    }
}
