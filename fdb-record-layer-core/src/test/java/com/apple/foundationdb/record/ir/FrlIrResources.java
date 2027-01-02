/*
 * FrlIrResources.java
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

import javax.annotation.Nonnull;
import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.util.Objects;

/**
 * Finds the trees of FRL-IR files on the class path of the tests. There are two trees:
 * <ul>
 *     <li>The runtime library: the files in {@code src/main/frlir}, which the build adds to the resources of the main
 *     source set.</li>
 *     <li>The scripts that use the runtime library: the files in {@code src/run/frlir}, which the build adds to the
 *     resources of the test source set.</li>
 * </ul>
 * The package directory of the runtime library is in more than one tree on the class path, also in the tree of the
 * compiled classes. So a directory does not tell the trees apart. This class finds each tree through a file that only
 * that tree has, and no other class names these files. It finds a tree only in a directory, not in a jar.
 */
public final class FrlIrResources {
    /**
     * The package of the runtime library, as a path relative to the root of a tree.
     */
    public static final String RUNTIME = "com/apple/foundationdb/record/runtime/frlir/";
    /**
     * The file through which this class finds the root of the runtime library. Each file of the library would do.
     */
    private static final String LIBRARY_FILE = RUNTIME + "Streams.frlir";
    /**
     * The file through which this class finds the root of the scripts. Each script would do.
     */
    private static final String SCRIPT_FILE = RUNTIME + "examples/scanRestaurants.frlir";

    private FrlIrResources() {
    }

    /**
     * Returns the root of the runtime library: the directory of the files of the empty package, as
     * {@link FrlIrLibrary#load} needs it.
     *
     * @return the root of the runtime library
     */
    @Nonnull
    public static Path runtimeLibraryRoot() {
        return root(LIBRARY_FILE);
    }

    /**
     * Loads the runtime library, see {@link FrlIrLibrary#load}. Each call loads and checks the files again.
     *
     * @return the runtime library
     * @throws IOException if a file of the library cannot be read
     */
    @Nonnull
    public static FrlIrLibrary runtimeLibrary() throws IOException {
        return FrlIrLibrary.load(runtimeLibraryRoot());
    }

    /**
     * Returns the root of the scripts that use the runtime library, as {@link FrlIrLibrary#checkScripts} needs it.
     *
     * @return the root of the scripts
     */
    @Nonnull
    public static Path scriptsRoot() {
        return root(SCRIPT_FILE);
    }

    /**
     * Returns the root of the tree that has a file: the directory on the class path that the path of the file starts
     * at.
     */
    @Nonnull
    private static Path root(@Nonnull final String file) {
        final URL url = Objects.requireNonNull(FrlIrResources.class.getClassLoader().getResource(file));
        Path root;
        try {
            root = Path.of(url.toURI());
        } catch (final URISyntaxException e) {
            throw new IllegalStateException("the class loader gives the URL of a file as a URI", e);
        }
        for (int i = 0; i < Path.of(file).getNameCount(); i++) {
            root = root.getParent();
        }
        return root;
    }
}
