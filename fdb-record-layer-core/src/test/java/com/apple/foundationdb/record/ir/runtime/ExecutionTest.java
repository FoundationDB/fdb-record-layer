/*
 * ExecutionTest.java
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
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.test.Tags;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for execution, see {@link ExecutableProgram#execute}: programs that call only extern functions and closures,
 * compiled by resolution and linking, run against a record store. The extern functions are in {@link TestExterns}.
 */
@Tag(Tags.RequiresFDB)
class ExecutionTest extends FDBRecordStoreTestBase {
    /**
     * The package and the extern functions of the test programs. Linking creates call sites only for the extern
     * functions that a program uses.
     */
    private static final String EXTERNS = """
            @java("com.apple.foundationdb.record.ir.runtime") package test.TestExterns
            extern func plus(_ a: int, _ b: int) -> int
            extern func applyTwice(_ f: (int) -> int, _ x: int) -> int
            extern func isPositive(_ x: int) -> boolean
            extern func maybe(_ x: int) -> int?
            extern func later(_ x: int) -> int
            extern func countPresent(_ xs: [int?]) -> int
            extern func typeOf<T>(_ t: meta<T>) -> string
            extern func ints() -> stream<int>
            extern func touch(_ x: int)
            extern func failing(_ x: int) -> int
            extern func flowed() -> record<id: int>
            extern func primaryKeyOf<T>(_ value: T) -> bigint?
            @java(class: "com.apple.foundationdb.record.runtime.frlir.Streams")
            extern func withComputed<T, R>(_ element: T, _ computed: R) -> R
            """;

    @Test
    void executeProgramOfDesignExampleGivesThree() throws Exception {
        // the example of the design: the loop variable a hides the a of the program only in the body of the loop
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) -> int in plus(x, a) }
                for a in [10, 20] {
                    let b = applyTwice(f, a)
                }
                plus(a, 2)""")).isEqualTo(3);
    }

    @Test
    void executeExternCallsClosureBack() throws Exception {
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) -> int in plus(x, a) }
                applyTwice(f, 10)""")).isEqualTo(12);
    }

    @Test
    void executeClosureReadsItsCapturesNotVariablesOfCaller() throws Exception {
        // the a of f is the a of the program, not the parameter a of g, which calls f
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) -> int in plus(x, a) }
                let g = { (a: int) -> int in f(a) }
                g(10)""")).isEqualTo(11);
    }

    @Test
    void executeInnerClosureCopiesCapturesOfOuterClosure() throws Exception {
        assertThat(run(EXTERNS + """
                let a = 1
                let f = { (x: int) in { (y: int) in plus(plus(x, y), a) } }
                let g = f(10)
                g(100)""")).isEqualTo(111);
    }

    @Test
    void executeIfRunsBlockOfCondition() throws Exception {
        assertThat(run(EXTERNS + """
                let sign = { (x: int) -> int in
                    if isPositive(x) {
                        return 1
                    } else {
                        return 0
                    }
                }
                plus(sign(5), plus(sign(-5), sign(7)))""")).isEqualTo(2);
    }

    @Test
    void executeForRunsBodyForEachElementInOrder() throws Exception {
        assertThat(run(EXTERNS + """
                let firstPositive = { (xs: [int]) -> int in
                    for x in xs {
                        if isPositive(x) {
                            return x
                        }
                    }
                    return 0
                }
                plus(firstPositive([-1, -2, 3, 4]), firstPositive([]))""")).isEqualTo(3);
    }

    @Test
    void executeIfLetBindsValueThatIsNotNull() throws Exception {
        assertThat(run(EXTERNS + """
                let orZero = { (x: int?) -> int in
                    if let y = x {
                        return y
                    } else {
                        return 0
                    }
                }
                plus(orZero(maybe(5)), orZero(maybe(-5)))""")).isEqualTo(5);
    }

    @Test
    void executeSwitchRunsCaseOfValueOrDefault() throws Exception {
        assertThat(run(EXTERNS + """
                typealias color = enum<RED = 0, GREEN = 1, BLUE = 2>
                let code = { (c: color) -> int in
                    switch c {
                    case .RED:
                        return 1
                    case .GREEN:
                        return 2
                    default:
                        return 3
                    }
                }
                plus(code(.RED), plus(code(.GREEN), code(.BLUE)))""")).isEqualTo(6);
    }

    @Test
    void executeVariableOfBodyHidesParameterFromNextStatementOn() throws Exception {
        assertThat(run(EXTERNS + """
                let f = { (x: int) -> int in
                    let y = x
                    let x = 2
                    return plus(x, y)
                }
                f(5)""")).isEqualTo(7);
    }

    @Test
    void executeFieldAccessReadsFieldOfRecord() throws Exception {
        assertThat(run(EXTERNS + """
                let r = (id: 1, name: "a", inner: (count: 2))
                plus(r.id, r.inner.count)""")).isEqualTo(3);
        assertThat(run(EXTERNS + "let r = (id: 1, name: \"a\")\nr.name")).isEqualTo("a");
        // a nullable field access gives null for a null record
        assertThat(run(EXTERNS + "let r = #nullable((id: 1))\nr?.id")).isEqualTo(1);
        assertThat(run(EXTERNS + "let r: record<id: int>? = null\nr?.id")).isNull();
    }

    @Test
    void executeRecordThatCameWithQueryResultIsReadAsItsMessage() throws Exception {
        // a field access and a record constructor take the message out of the query result, also in an array
        assertThat(run(EXTERNS + "flowed().id")).isEqualTo(7);
        assertThat(run(EXTERNS + "#nullable(flowed())?.id")).isEqualTo(7);
        assertThat(run(EXTERNS + "(inner: flowed()).inner.id")).isEqualTo(7);
        assertThat(run(EXTERNS + "(items: [flowed(), flowed()]).items[1].id")).isEqualTo(7);
    }

    @Test
    void executeWithComputedKeepsPrimaryKeyOfElement() throws Exception {
        // a projection keeps the primary key of the record that it was computed from, as RecordQueryMapPlan does
        assertThat(run(EXTERNS + """
                let r = flowed()
                let projected = r.withComputed((name: "x"))
                primaryKeyOf(projected)""")).isEqualTo(42L);
        assertThat(run(EXTERNS + "flowed().withComputed((name: \"x\")).name")).isEqualTo("x");
        // a value that did not come from a stream has no parts to keep
        assertThat(run(EXTERNS + "primaryKeyOf(withComputed(3, 4))")).isNull();
    }

    @Test
    void executeArrayHoldsNullElements() throws Exception {
        assertThat(run(EXTERNS + "let xs: [int?] = [1, null, 3]\ncountPresent(xs)")).isEqualTo(2);
        assertThat(run(EXTERNS + "let xs: [int?] = [1, null, 3]\nxs[1]")).isNull();
        assertThat(run(EXTERNS + "let xs: [int?] = [1, null, 3]\nxs[2]")).isEqualTo(3);
    }

    @Test
    void executeSubscriptOutsideOfArrayFails() {
        assertThatThrownBy(() -> run(EXTERNS + "let xs = [1, 2]\nxs[2]")).isInstanceOf(RecordCoreException.class);
    }

    @Test
    void executeMetaTokenIsItsType() throws Exception {
        assertThat(run(EXTERNS + "typeOf(#meta<record<id: int>>())"))
                .isEqualTo(parseType("record<id: int>").toString());
    }

    @Test
    void executeWaitsForFutureThatCompletesLater() throws Exception {
        // later gives its value on another thread, so the run continues in a callback, also in the closure
        assertThat(run(EXTERNS + """
                let a = later(1)
                let f = { (x: int) -> int in plus(later(x), a) }
                f(later(2))""")).isEqualTo(3);
    }

    @Test
    void executeReferenceToFunctionIsItsCallSite() throws Exception {
        assertThat(run(EXTERNS + "let p = plus\np(2, 3)")).isEqualTo(5);
    }

    @Test
    void executeCallOfVoidFunctionGivesNoValue() throws Exception {
        assertThat(run(EXTERNS + "touch(1)")).isNull();
    }

    @Test
    void executeFailingExternFailsRun() {
        assertThatThrownBy(() -> run(EXTERNS + "let a = failing(1)\nplus(a, 1)"))
                .isInstanceOf(RecordCoreException.class)
                .hasMessageContaining("the extern function fails");
    }

    @Test
    void executeStreamOpensNewCursorForEachConsume() throws Exception {
        final ExecutableProgram program = link(EXTERNS + "ints()");
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            final StreamValue stream = (StreamValue)context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                    program.execute(recordStore, EvaluationContext.empty(), ExecuteProperties.SERIAL_EXECUTE));
            final Execution execution =
                    new Execution(program, recordStore, EvaluationContext.empty(), ExecuteProperties.SERIAL_EXECUTE);
            // a stream can be consumed twice, and each consume reads all of its elements
            for (int i = 0; i < 2; i++) {
                final List<QueryResult> results = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        stream.open(execution).asList());
                assertThat(results).extracting(QueryResult::getDatum).containsExactly(1, 2, 3);
            }
        }
    }

    @Nullable
    private Object run(@Nonnull final String text) throws Exception {
        final ExecutableProgram program = link(text);
        try (FDBRecordContext context = openContext()) {
            openSimpleRecordStore(context);
            return context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                    program.execute(recordStore, EvaluationContext.empty(), ExecuteProperties.SERIAL_EXECUTE));
        }
    }

    @Nonnull
    private static ExecutableProgram link(@Nonnull final String text) {
        return ExecutableProgram.link(Resolution.resolve(parseProgram(text)));
    }
}
