/*
 * FrlIrCompilerTest.java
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


package com.apple.foundationdb.record.ir.compiler;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.ir.FrlIrLibrary;
import com.apple.foundationdb.record.ir.FrlIrOptions;
import com.apple.foundationdb.record.ir.FrlIrParsing;
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ForkJoinPool;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the main entry point of the compiler of FRL-IR, {@link FrlIrCompiler}: it loads the runtime library, checks a
 * script against it, compiles the script, and runs it. The script reads no records, so the run uses a record store that
 * gives only an executor.
 */
class FrlIrCompilerTest {
    private static final String SCRIPT = """
            package tests

            import com.apple.foundationdb.record.runtime.frlir.Logic.*
            import com.apple.foundationdb.record.runtime.frlir.Streams.*

            let numbers: [int] = [1, 4, 2]
            explode(numbers).filter { x in x < 3 }
            """;

    @TempDir
    Path scripts;

    @Test
    void compileScriptGivesProgramThatRuns() throws IOException {
        final FrlIrCompiler compiler = new FrlIrCompiler(FrlIrOptions.DEFAULT);
        final FrlIrLibrary library = compiler.loadLibrary(FrlIrResources.runtimeLibraryRoot());
        final Path script = writeScript("tests/numbers.frlir", SCRIPT);
        assertThat(results(compiler.compileScript(library, scripts, script))).containsExactly(1, 2);
    }

    @Test
    void compileScriptOfFilterOverArrayOfLiteralsRuns() throws IOException {
        // the operand of < has the element type of the array, which only the literals of the array determine; of the
        // variants of lt that fit, only lt<int, int> leaves each literal at its default kind
        final FrlIrCompiler compiler = new FrlIrCompiler(FrlIrOptions.DEFAULT);
        final FrlIrLibrary library = compiler.loadLibrary(FrlIrResources.runtimeLibraryRoot());
        final Path script = writeScript("tests/literals.frlir", """
                package tests

                import com.apple.foundationdb.record.runtime.frlir.Logic.*
                import com.apple.foundationdb.record.runtime.frlir.Streams.*

                explode([1, 4, 2]).filter { x in x < 3 }
                """);
        assertThat(results(compiler.compileScript(library, scripts, script))).containsExactly(1, 2);
    }

    @Test
    void compileUsesLimitOfInliningDepthOfCompiler() {
        // the top level calls f, f calls g, and g calls h: a chain of three inlined calls, more than the limit of 2
        final FrlIrCompiler compiler = new FrlIrCompiler(FrlIrOptions.newBuilder().setMaxInliningDepth(2).build());
        assertThatThrownBy(() -> compiler.compile(FrlIrParsing.parseProgram("""
                extern func plus(_ a: int, _ b: int) -> int
                func h(_ x: int) -> int { return plus(x, 1) }
                func g(_ x: int) -> int { return h(x) }
                func f(_ x: int) -> int { return g(x) }
                let y = f(1)""")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("the inlined calls are nested more than 2 levels deep");
    }

    @Test
    void loadLibraryUsesOptionsOfCompiler() throws IOException {
        final FrlIrOptions options = FrlIrOptions.newBuilder().setMaxVariantSearchNodes(100).build();
        final FrlIrCompiler compiler = new FrlIrCompiler(options);
        assertThat(compiler.options()).isEqualTo(options);
        assertThat(compiler.loadLibrary(FrlIrResources.runtimeLibraryRoot()).options()).isEqualTo(options);
    }

    @Test
    void checkScriptsRejectsLibraryWithOtherOptions() throws IOException {
        final FrlIrLibrary library = FrlIrLibrary.load(FrlIrResources.runtimeLibraryRoot());
        assertThat(library.options()).isEqualTo(FrlIrOptions.DEFAULT);
        final FrlIrCompiler compiler = new FrlIrCompiler(FrlIrOptions.newBuilder().setMaxInliningDepth(8).build());
        assertThatThrownBy(() -> compiler.checkScripts(library, scripts))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the compiler checks the scripts of a library that has the options of the compiler");
    }

    @Test
    void compileScriptRejectsPathWithoutScript() throws IOException {
        final FrlIrCompiler compiler = new FrlIrCompiler(FrlIrOptions.DEFAULT);
        final FrlIrLibrary library = compiler.loadLibrary(FrlIrResources.runtimeLibraryRoot());
        writeScript("tests/numbers.frlir", SCRIPT);
        assertThatThrownBy(() -> compiler.compileScript(library, scripts, Path.of("tests/other.frlir")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the tree of the scripts has no script at the path");
    }

    /**
     * Writes a script into the tree of the scripts, and returns its path relative to the root of the tree.
     */
    @Nonnull
    private Path writeScript(@Nonnull final String path, @Nonnull final String text) throws IOException {
        final Path file = scripts.resolve(path);
        Files.createDirectories(file.getParent());
        Files.writeString(file, text);
        return scripts.relativize(file);
    }

    /**
     * Runs a program whose value is a stream, and gives the data of its results.
     */
    @Nonnull
    private static List<Object> results(@Nonnull final ExecutableProgram program) {
        try (RecordCursor<QueryResult> cursor = program.executeStream(storeWithoutRecords(), EvaluationContext.empty(),
                ExecuteProperties.SERIAL_EXECUTE)) {
            return cursor.asList()
                    .join()
                    .stream()
                    .map(QueryResult::getDatum)
                    .collect(ImmutableList.toImmutableList());
        }
    }

    /**
     * Returns a record store that gives only an executor. A program that reads no records needs nothing else.
     */
    @Nonnull
    private static FDBRecordStoreBase<?> storeWithoutRecords() {
        return (FDBRecordStoreBase<?>)Proxy.newProxyInstance(FrlIrCompilerTest.class.getClassLoader(),
                new Class<?>[] {FDBRecordStoreBase.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "getExecutor" -> ForkJoinPool.commonPool();
                    case "toString" -> "a record store without records";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == arguments[0];
                    default -> throw new UnsupportedOperationException(
                            "the test runs without a record store, so it cannot call " + method.getName());
                });
    }
}
