/*
 * FlattenToRecordTest.java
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
 * Runs the example script {@code flattenToRecord.frlir}: a flatten that gives one record with the fields of the inner
 * records of a record. Each variant binds one pack to the fields of each inner record, and its result type
 * concatenates the packs, so the function has one variant for each number of inner records. The test prints the
 * program after lowering and after resolution. The other tests show that an inner record keeps the records in it,
 * and the errors for fields with the same name and for a number of inner records without a variant.
 */
@Tag(Tags.RequiresFDB)
class FlattenToRecordTest extends FDBRecordStoreTestBase {
    /**
     * The example script, relative to the root of the scripts.
     */
    private static final String FLATTEN_TO_RECORD = RUNTIME + "examples/flattenToRecord.frlir";

    @Test
    void flattenToRecordGivesFieldsOfInnerRecordsInOrder() throws Exception {
        final IProgramFragment checked = Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(FLATTEN_TO_RECORD)));
        final IProgramFragment lowered = Lowering.lower(checked);
        System.out.println("==== flattenToRecord.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("==== flattenToRecord.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        final List<Message> results = results(ExecutableProgram.link(resolved));
        assertThat(results).hasSize(1);
        final Message result = results.get(0);
        assertThat(fieldNames(result)).containsExactly("a", "b", "c", "d", "e");
        assertThat(ImmutableList.of(field(result, "a"), field(result, "b"), field(result, "c"), field(result, "d"),
                field(result, "e"))).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    void flattenToRecordFlattensOneLevel(@TempDir final Path scripts) throws Exception {
        // the statement after the result of the example is the result of the script now; the field a of the first
        // inner record is a record, which the result keeps as a field
        final IProgramFragment checked = check(scripts, "explode([flatten(((a: (b: 1)), (c: 2)))])");
        final List<Message> results = results(ExecutableProgram.link(Resolution.resolve(Lowering.lower(checked))));
        assertThat(results).hasSize(1);
        final Message result = results.get(0);
        assertThat(fieldNames(result)).containsExactly("a", "c");
        assertThat(field((Message)field(result, "a"), "b")).isEqualTo(1);
        assertThat(field(result, "c")).isEqualTo(2);
    }

    @Test
    void flattenToRecordRejectsFieldsWithSameName(@TempDir final Path scripts) {
        // the trial of the variant for two inner records concatenates their fields, and two fields named a make the
        // trial fail, so the variant does not fit the call
        assertThatThrownBy(() -> check(scripts, "let r = flatten(((a: 1), (a: 2)))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference"));
    }

    @Test
    void flattenToRecordRejectsFourInnerRecords(@TempDir final Path scripts) {
        // the function has variants for one, two, and three inner records
        assertThatThrownBy(() -> check(scripts, "let r = flatten(((a: 1), (b: 2), (c: 3), (d: 4)))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference"));
    }

    @Test
    void flattenToRecordRejectsInnerRecordsWithNames(@TempDir final Path scripts) {
        // a key matches the fields of the outer record by their names, and the fields of the keys have no names
        assertThatThrownBy(() -> check(scripts, "let r = flatten((g: (a: 1), h: (b: 2)))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference"));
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
        final Path script = scripts.resolve(FLATTEN_TO_RECORD);
        Files.createDirectories(script.getParent());
        Files.writeString(script,
                Files.readString(FrlIrResources.scriptsRoot().resolve(FLATTEN_TO_RECORD)) + statement + "\n");
        return Objects.requireNonNull(
                FrlIrResources.runtimeLibrary().checkScripts(scripts).get(Path.of(FLATTEN_TO_RECORD)));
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
     * Returns the value of a field of a record.
     */
    @Nonnull
    private static Object field(@Nonnull final Message message, @Nonnull final String name) {
        return message.getField(Objects.requireNonNull(message.getDescriptorForType().findFieldByName(name)));
    }
}
