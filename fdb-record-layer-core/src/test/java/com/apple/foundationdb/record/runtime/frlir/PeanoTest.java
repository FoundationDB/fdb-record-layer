/*
 * PeanoTest.java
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
import com.apple.foundationdb.record.ir.FrlIrLibrary;
import com.apple.foundationdb.record.ir.FrlIrLibraryException;
import com.apple.foundationdb.record.ir.FrlIrOptions;
import com.apple.foundationdb.record.ir.FrlIrPrinter;
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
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
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static com.apple.foundationdb.record.ir.FrlIrResources.RUNTIME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs the example script {@code peano.frlir}: Peano numbers as types, and functions on them that follow the structure
 * of the numbers, with a variant for zero and a pattern variant for a successor. The checker checks a template
 * instance for each number that a call needs, and lowering inlines the chains of calls, so the program has no
 * recursion at run time. A sum and a product are numbers, whose types depend on the types of the arguments, so the
 * variants of sum and product do not state their result types. The test prints the program after lowering and after
 * resolution. The other tests show the errors for what is not a Peano number, and the limit of the nesting of
 * template instances.
 */
@Tag(Tags.RequiresFDB)
class PeanoTest extends FDBRecordStoreTestBase {
    /**
     * The example script, relative to the root of the scripts.
     */
    private static final String PEANO = RUNTIME + "examples/peano.frlir";

    @Test
    void peanoGivesResultsOfDefinitionsByRecursion() throws Exception {
        final IProgramFragment checked = Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(PEANO)));
        final IProgramFragment lowered = Lowering.lower(checked);
        System.out.println("==== peano.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("==== peano.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        // the checker infers the type of each sum and each product: the number with that many successors
        assertThat(valueOf(checked, "five").type()).isEqualTo(number(5));
        assertThat(valueOf(checked, "six").type()).isEqualTo(number(6));
        final List<Message> results = results(ExecutableProgram.link(resolved));
        assertThat(results).hasSize(1);
        final Message result = results.get(0);
        assertThat(field(result, "four")).isEqualTo(4);
        assertThat(field(result, "twoPlusThree")).isEqualTo(5);
        assertThat(field(result, "twoTimesThree")).isEqualTo(6);
        assertThat(field(result, "twoPlusThreeIsFive")).isEqualTo(true);
        assertThat(field(result, "predecessorOfThree")).isEqualTo(2);
        assertThat(field(result, "threeIsEven")).isEqualTo(false);
        assertThat(field(result, "fourIsEven")).isEqualTo(true);
        assertThat(field(result, "twoIsTwo")).isEqualTo(true);
        assertThat(field(result, "twoIsThree")).isEqualTo(false);
        assertThat(field(result, "twoIsLessThanThree")).isEqualTo(true);
        assertThat(field(result, "threeIsLessThanTwo")).isEqualTo(false);
    }

    @Test
    void peanoNeedsFourNestedTemplateInstances(@TempDir final Path scripts) throws Exception {
        // isEven(four) needs the template instance of isEven for the predecessor three, which needs the one of isOdd
        // for two, which needs the one of isEven for one, which needs the one of isOdd for zero: four levels. The
        // template instance of a variant for a successor has the predecessor as its type argument M.
        assertThat(check(scripts, library(4), "")).isNotNull();
        assertThatThrownBy(() -> check(scripts, library(3), ""))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "the template instances are nested more than 3 levels deep, and the check of each one "
                                + "needs the next one: isEven(_:) for record<pred: record<pred: record<pred: "
                                + "record<>>>>; isOdd(_:) for record<pred: record<pred: record<>>>; isEven(_:) for "
                                + "record<pred: record<>>; …"));
    }

    @Test
    void peanoRejectsPredecessorOfZero(@TempDir final Path scripts) {
        // zero is the successor of no number: the empty record is not a record<pred: N>
        assertThatThrownBy(() -> check(scripts, FrlIrResources.runtimeLibrary(), "let p = predecessor(zero)"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "a call must call a function that is not nullable with arguments of the types of its "
                                + "parameters or of subtypes of them"));
    }

    @Test
    void peanoRejectsSuccessorOfInt(@TempDir final Path scripts) {
        // successor(1) is a record<pred: int>, which the pattern record<pred: M> of toInt fits with M = int; the
        // template instance for int calls toInt with an int, and no variant of toInt takes an int
        assertThatThrownBy(() -> check(scripts, FrlIrResources.runtimeLibrary(), "let n = toInt(successor(1))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference "
                                + "(in the template instance of toInt(_:) for int)"));
    }

    @Test
    void peanoRejectsIntValueOfSumWithInt(@TempDir final Path scripts) throws Exception {
        // the variant of sum for zero takes any value as b, as the definition 0 + b = b does, so sum(two, 1) checks and
        // gives (pred: (pred: 1)); toInt of it needs the template instances of toInt for record<pred: int> and for int,
        // and the one for int calls toInt with an int; the message names each template instance of the chain, the
        // inner one first
        assertThat(valueOf(check(scripts, FrlIrResources.runtimeLibrary(), "let s = sum(two, 1)\nexplode([s])"), "s")
                .type()).isEqualTo(parseType("record<pred: record<pred: int>>"));
        assertThatThrownBy(() -> check(scripts, FrlIrResources.runtimeLibrary(), "let s = toInt(sum(two, 1))"))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> assertThat(e.getReason()).isEqualTo(
                        "no variant of the overloaded function fits the types of the call or the reference "
                                + "(in the template instance of toInt(_:) for int) "
                                + "(in the template instance of toInt(_:) for record<pred: int>)"));
    }

    /**
     * Returns the type of the Peano number with the given number of successors: {@code record<>} for zero, and
     * {@code record<pred: N>} for the successor of a number of the type {@code N}.
     */
    @Nonnull
    private static IType number(final int successors) {
        return parseType("record<pred: ".repeat(successors) + "record<>" + ">".repeat(successors));
    }

    /**
     * Returns the expression of the let of a name at the top level of a checked script.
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
     * Returns a runtime library whose checks allow the given nesting of template instances, see
     * {@link FrlIrOptions#maxInstantiationDepth()}.
     */
    @Nonnull
    private static FrlIrLibrary library(final int maxInstantiationDepth) throws Exception {
        return FrlIrLibrary.load(FrlIrResources.runtimeLibraryRoot(),
                FrlIrOptions.newBuilder().setMaxInstantiationDepth(maxInstantiationDepth).build());
    }

    /**
     * Checks the example script with one more statement at its end, in a tree of scripts of its own, so that no other
     * script can fail first.
     *
     * @param scripts the root of the tree of scripts
     * @param library the runtime library, with the options of the check
     * @param statement the statement after the last statement of the example, or an empty string for none
     * @return the checked script
     */
    @Nonnull
    private static IProgramFragment check(@Nonnull final Path scripts, @Nonnull final FrlIrLibrary library,
                                          @Nonnull final String statement) throws Exception {
        final Path script = scripts.resolve(PEANO);
        Files.createDirectories(script.getParent());
        Files.writeString(script, Files.readString(FrlIrResources.scriptsRoot().resolve(PEANO)) + statement + "\n");
        return Objects.requireNonNull(library.checkScripts(scripts).get(Path.of(PEANO)));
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
     * Returns the value of a field of a record.
     */
    @Nonnull
    private static Object field(@Nonnull final Message message, @Nonnull final String name) {
        return message.getField(Objects.requireNonNull(message.getDescriptorForType().findFieldByName(name)));
    }
}
