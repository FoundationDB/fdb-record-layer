/*
 * FrlIrRuntimeLibraryTest.java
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

import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the runtime library of FRL-IR, the files in {@code src/main/frlir}, and the scripts that use it, the
 * files in {@code src/run/frlir}, pass the checks of {@link FrlIrLibrary}. Both trees are resources, so the test
 * finds their roots on the class path.
 */
class FrlIrRuntimeLibraryTest {
    /**
     * The package of the runtime library, as a path.
     */
    private static final String RUNTIME = "com/apple/foundationdb/record/runtime/frlir/";

    /**
     * A script of the run tree, the plan of a scan of restaurants and their reviews.
     */
    private static final String SCAN_RESTAURANTS = RUNTIME + "examples/scanRestaurants.frlir";

    /**
     * A script of the run tree, a streaming aggregation of the reviews of each restaurant.
     */
    private static final String RATINGS_BY_RESTAURANT = RUNTIME + "examples/ratingsByRestaurant.frlir";

    /**
     * A script of the run tree, a streaming aggregation of all restaurants, with ON EMPTY NULL and a coalesce.
     */
    private static final String COUNT_RESTAURANTS = RUNTIME + "examples/countRestaurants.frlir";

    /**
     * A script of the run tree, the set operations on scans of ranges of the primary key of the restaurants.
     */
    private static final String RESTAURANT_SETS = RUNTIME + "examples/restaurantSets.frlir";

    @Test
    void loadChecksRuntimeLibrary() throws IOException, URISyntaxException {
        final FrlIrLibrary library = FrlIrLibrary.load(resourceRoot(RUNTIME + "Logic.frlir"));
        assertThat(library.programs()).containsKeys(Path.of(RUNTIME + "Aggregates.frlir"),
                Path.of(RUNTIME + "Comparisons.frlir"), Path.of(RUNTIME + "Functions.frlir"),
                Path.of(RUNTIME + "Logic.frlir"), Path.of(RUNTIME + "Scan.frlir"), Path.of(RUNTIME + "Sets.frlir"),
                Path.of(RUNTIME + "Streams.frlir"));
    }

    @Test
    void checkScriptsChecksRunScriptsAgainstRuntimeLibrary() throws IOException, URISyntaxException {
        final FrlIrLibrary library = FrlIrLibrary.load(resourceRoot(RUNTIME + "Logic.frlir"));
        final ImmutableMap<Path, IProgramFragment> scripts = library.checkScripts(resourceRoot(SCAN_RESTAURANTS));
        // the result of each plan: the name of each restaurant with the rating of each of its bad reviews, the number
        // of reviews and their average rating for each restaurant, the number of restaurants, and the restaurants of
        // a union of two scans
        assertThat(resultType(scripts, SCAN_RESTAURANTS)).isEqualTo(parseType("stream<record<string?, int>>"));
        assertThat(resultType(scripts, RATINGS_BY_RESTAURANT))
                .isEqualTo(parseType("stream<record<record<id: int>, record<bigint, double?>>>"));
        assertThat(resultType(scripts, COUNT_RESTAURANTS)).isEqualTo(parseType("stream<record<bigint>>"));
        assertThat(resultType(scripts, RESTAURANT_SETS)).isEqualTo(parseType(
                "stream<record<id: int, name: string?, reviews: array<record<rating: int, opinion: string>>>>"));
        // the multi-intersection gives the RETURN value, here the id from one leg and the name from the other one
        final List<IStatementFragment> sets = scripts.get(Path.of(RESTAURANT_SETS)).statements();
        assertThat(sets.stream()
                .filter(IAssignmentFragment.class::isInstance)
                .map(IAssignmentFragment.class::cast)
                .filter(assignment -> assignment.name().equals("names"))
                .map(assignment -> assignment.expression().type()))
                .containsExactly(parseType("stream<record<int, string?>>"));
    }

    /**
     * Returns the type of the result of a script, the type of its last statement.
     */
    @Nonnull
    private static IType resultType(@Nonnull final Map<Path, IProgramFragment> scripts, @Nonnull final String script) {
        assertThat(scripts).containsKey(Path.of(script));
        final List<IStatementFragment> statements = scripts.get(Path.of(script)).statements();
        return ((IExpressionFragment)statements.get(statements.size() - 1)).type();
    }

    /**
     * Returns the root of the tree that has a resource of the given path: the directory on the class path that the
     * path of the resource starts at.
     *
     * @param resource the path of a resource in the tree, relative to its root
     */
    @Nonnull
    private static Path resourceRoot(@Nonnull final String resource) throws URISyntaxException {
        final URL url = FrlIrRuntimeLibraryTest.class.getClassLoader().getResource(resource);
        assertThat(url).as("resource %s", resource).isNotNull();
        Path root = Path.of(url.toURI());
        for (int i = 0; i < Path.of(resource).getNameCount(); i++) {
            root = root.getParent();
        }
        return root;
    }
}
