/*
 * FrlIrPrinterTest.java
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

import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import org.junit.jupiter.api.Test;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link FrlIrPrinter}: a checked program prints as the text writes it, and a resolved program prints with
 * the addresses of its variables instead of their names.
 */
class FrlIrPrinterTest {
    /**
     * A program with a closure that captures a variable, a stream block, a guarded consume with a state, and a for loop
     * in a case of the consume. An extern function calls the closure, so inlining keeps the closure.
     */
    private static final String PROGRAM = """
            extern func apply(_ f: (int) -> int, _ x: int) -> int
            extern func ints() -> stream<int>
            extern func plus(_ a: int, _ b: int) -> int
            let one = 1
            let addOne = { (x: int) -> int in plus(x, one) }
            stream {
                guarded consume ints() with total: int = 0 {
                    case .value(v):
                        for w in [v] {
                            yield apply(addOne, w)
                        }
                        continue plus(total, v)
                    case .stopped(reason):
                        yield break reason
                }
            }""";

    @Test
    void printWritesCheckedProgramAsTextWritesIt() {
        // only the declarations and the body of the closure differ from the text
        assertThat(FrlIrPrinter.print(parseProgram(PROGRAM))).isEqualTo("""
                // extern func apply(_ f: (int) -> int, _ x: int) -> int
                // extern func ints() -> stream<int>
                // extern func plus(_ a: int, _ b: int) -> int
                let one = 1
                let addOne = { (x: int) -> int in
                    plus(x, one)
                }
                stream {
                    guarded consume ints() with total: int = 0 {
                        case .value(v):
                            for w in [v] {
                                yield apply(addOne, w)
                            }
                            continue plus(total, v)
                        case .stopped(reason):
                            yield break reason
                    }
                }
                """);
    }

    @Test
    void printWritesAddressesOfVariablesOfResolvedProgram() {
        final IResolvedProgramFragment program = Resolution.resolve(Lowering.lower(parseProgram(PROGRAM)));
        // resolution drops the declarations and the names; the closure reads one, and the stream block reads addOne,
        // through a capture; the state of the consume takes slot 0 of each case, and the binding of the case slot 1
        assertThat(FrlIrPrinter.print(program)).isEqualTo("""
                // program: 2 slots
                let {0} = 1
                let {1} = { ({0}: int) -> int in  // 1 slot, captures: {0:0}
                    plus({0:0}, {c0})
                }
                stream {  // 1 slot, captures: {0:1}
                    let {0} = ints()
                    guarded consume {0:0} with {0}: int = 0 {
                        case .value({1}):  // 3 slots
                            for {0} in [{0:1}] {  // 2 slots
                                let {1} = apply({c0}, {0:0})
                                yield {0:1}
                            }
                            let {2} = plus({0:0}, {0:1})
                            continue {0:2}
                        case .stopped({1}):  // 2 slots
                            yield break {0:1}
                    }
                }
                """);
    }
}
