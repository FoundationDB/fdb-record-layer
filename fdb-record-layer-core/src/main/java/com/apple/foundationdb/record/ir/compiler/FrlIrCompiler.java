/*
 * FrlIrCompiler.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.FrlIrLibrary;
import com.apple.foundationdb.record.ir.FrlIrOptions;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Objects;

/**
 * The compiler of FRL-IR: it runs the phases of the compilation with one set of options. The phases are:
 * <ol>
 *     <li>loading, which checks the files of a library, see {@link FrlIrLibrary#load(Path, FrlIrOptions)};</li>
 *     <li>the check of the scripts that use the library, see {@link FrlIrLibrary#checkScripts};</li>
 *     <li>lowering, see {@link Lowering#lower};</li>
 *     <li>resolution, see {@link Resolution#resolve};</li>
 *     <li>linking, which gives the executable program, see {@link ExecutableProgram#link}.</li>
 * </ol>
 * The options give the limits of the phases, see {@link FrlIrOptions}. A library keeps the options with which it was
 * loaded, and it checks its scripts with them. So this compiler accepts only a library that it loaded with its own
 * options, or with equal ones.
 */
@API(API.Status.EXPERIMENTAL)
public final class FrlIrCompiler {
    @Nonnull
    private final FrlIrOptions options;

    /**
     * Creates a compiler.
     *
     * @param options the options of the compiler
     */
    public FrlIrCompiler(@Nonnull final FrlIrOptions options) {
        this.options = Objects.requireNonNull(options);
    }

    /**
     * Returns the options of this compiler.
     *
     * @return the options
     */
    @Nonnull
    public FrlIrOptions options() {
        return options;
    }

    /**
     * Loads and checks the files of a library with the options of this compiler, see
     * {@link FrlIrLibrary#load(Path, FrlIrOptions)}.
     *
     * @param root the root of the tree of the files of the library
     * @return the library
     * @throws IOException if a file cannot be read
     */
    @Nonnull
    public FrlIrLibrary loadLibrary(@Nonnull final Path root) throws IOException {
        return FrlIrLibrary.load(root, options);
    }

    /**
     * Checks the scripts of a tree against a library, see {@link FrlIrLibrary#checkScripts}.
     *
     * @param library the library, which this compiler loaded, or which has options equal to those of this compiler
     * @param root the root of the tree of the scripts
     * @return the checked programs of the scripts, by the paths of their files relative to the root
     * @throws IOException if a script cannot be read
     * @throws IllegalArgumentException if the library has other options than this compiler
     */
    @Nonnull
    public ImmutableMap<Path, IProgramFragment> checkScripts(@Nonnull final FrlIrLibrary library,
                                                             @Nonnull final Path root) throws IOException {
        Preconditions.checkArgument(library.options().equals(options),
                "the compiler checks the scripts of a library that has the options of the compiler");
        return library.checkScripts(root);
    }

    /**
     * Compiles a checked program: it lowers, resolves, and links it.
     *
     * @param program the checked program
     * @return the executable program
     */
    @Nonnull
    public ExecutableProgram compile(@Nonnull final IProgramFragment program) {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(program, options)));
    }

    /**
     * Checks the scripts of a tree against a library, and compiles one of them, see {@link #checkScripts} and
     * {@link #compile}.
     *
     * @param library the library, which this compiler loaded, or which has options equal to those of this compiler
     * @param root the root of the tree of the scripts
     * @param script the path of the script, relative to the root
     * @return the executable program of the script
     * @throws IOException if a script cannot be read
     * @throws IllegalArgumentException if the library has other options than this compiler, or if the tree has no
     *         script at the path
     */
    @Nonnull
    public ExecutableProgram compileScript(@Nonnull final FrlIrLibrary library, @Nonnull final Path root,
                                           @Nonnull final Path script) throws IOException {
        final IProgramFragment program = checkScripts(library, root).get(script);
        if (program == null) {
            throw new IllegalArgumentException("the tree of the scripts has no script at the path");
        }
        return compile(program);
    }
}
