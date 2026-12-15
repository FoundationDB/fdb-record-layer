/*
 * IndexScanRestaurantsTest.java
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
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.RecordTypeBuilder;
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
import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.ir.FrlIrResources.RUNTIME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs the example scripts of the runtime library that scan the index {@code restaurantsByName}, a value index on the
 * name of a restaurant, see {@link ValueIndex}: namesByIndex.frlir, a covering index scan, and badReviewsByName.frlir,
 * which fetches the records of the entries by their primary keys, see {@link Fetch}. It also loads records by primary
 * keys that have no record, to show how the outcomes of the module {@code Try} let a plan decide what a missing record
 * means.
 *
 * <p>The primary key of a restaurant is its record type key, 10, and then its id, so the key of an index entry is the
 * name, the record type key, and the id.</p>
 */
@Tag(Tags.RequiresFDB)
class IndexScanRestaurantsTest extends FDBRecordStoreTestBase {
    private static final String NAMES_BY_INDEX = RUNTIME + "examples/namesByIndex.frlir";
    private static final String BAD_REVIEWS_BY_NAME = RUNTIME + "examples/badReviewsByName.frlir";
    private static final List<FrlIrRestaurantsProto.Restaurant> RESTAURANTS = ImmutableList.of(
            restaurant(3, "Pasta Palace", ImmutableList.of(review(2, "bland"), review(5, "great"))),
            restaurant(5, "Burger Barn", ImmutableList.of(review(1, "cold"), review(4, "tasty"), review(2, "slow"))),
            restaurant(6, "Sushi Spot", ImmutableList.of(review(5, "fresh"))),
            restaurant(7, "Taco Town", ImmutableList.of(review(2, "soggy"))),
            restaurant(9, "Curry Corner", ImmutableList.of()),
            restaurant(11, "Noodle Nook", ImmutableList.of(review(1, "rude"))));

    /**
     * A script that loads the restaurants of three primary keys, of which the second has no record, and gives the id
     * and the name of each. The argument of the format is the function of the module {@code Try} that decides what a
     * missing record means.
     */
    private static final String LOAD_BY_KEYS = """
            package test.fetch

            import com.apple.foundationdb.record.runtime.frlir.Fetch.*
            import com.apple.foundationdb.record.runtime.frlir.Streams.*
            import com.apple.foundationdb.record.runtime.frlir.Try.*

            typealias restaurantType = record<id: int, name: string?,
                                              reviews: array<record<rating: int, opinion: string>>>

            explode([(10, 5), (10, 99), (10, 7)])
                    .fetch(shape: #meta<restaurantType>())
                    .%s()
                    .map { restaurant in (restaurant.id, restaurant.name) }""";

    @Test
    void namesByIndexGivesIdAndNameOfEntriesInRange() throws Exception {
        saveRestaurants();
        final ExecutableProgram program = script(NAMES_BY_INDEX);
        timer.reset();
        // the names from B up to P, in the order of the names; each entry holds the id, so the scan covers the plan,
        // and the run loads no record
        assertThat(results(program, null))
                .containsExactly("(5, Burger Barn)", "(9, Curry Corner)", "(11, Noodle Nook)");
        assertThat(timer.getCount(FDBStoreTimer.Events.LOAD_RECORD)).isZero();
    }

    @Test
    void badReviewsByNameFetchesRecordsOfEntries() throws Exception {
        saveRestaurants();
        final ExecutableProgram program = script(BAD_REVIEWS_BY_NAME);
        timer.reset();
        // all restaurants in the order of their names, and of their reviews those with a rating below 3; the run loads
        // the record of each of the six entries
        assertThat(results(program, null)).containsExactly("(Burger Barn, 1)", "(Burger Barn, 2)",
                "(Noodle Nook, 1)", "(Pasta Palace, 2)", "(Taco Town, 2)");
        assertThat(timer.getCount(FDBStoreTimer.Events.LOAD_RECORD)).isEqualTo(RESTAURANTS.size());
    }

    @Test
    void indexScansResumeAfterEveryResult() throws Exception {
        saveRestaurants();
        // a continuation holds the continuation of the index scan, in the continuations of the stream blocks of map,
        // and for the fetch also of values, flatmap, filter, and explode
        for (final String path : ImmutableList.of(NAMES_BY_INDEX, BAD_REVIEWS_BY_NAME)) {
            final ExecutableProgram program = script(path);
            final List<String> all = results(program, null);
            for (int result = 0; result < all.size(); result++) {
                final List<String> resumed = new ArrayList<>(all.subList(0, result + 1));
                resumed.addAll(results(program, continuationAfter(program, result)));
                assertThat(resumed).as("%s, a resume after result %d", path, result).isEqualTo(all);
            }
        }
    }

    @Test
    void fetchOfPrimaryKeyWithoutRecordGivesFailure(@TempDir final Path scripts) throws Exception {
        saveRestaurants();
        // successes drops the primary key that has no record, as RecordQueryLoadByKeysPlan drops it
        assertThat(results(loadByKeys(scripts, "successes"), null))
                .containsExactly("(5, Burger Barn)", "(7, Taco Town)");
        // values fails the run at that primary key, as the fetch of an index entry without a record does in Cascades;
        // the exception holds the primary key in its log information
        final ExecutableProgram values = loadByKeys(scripts, "values");
        assertThatThrownBy(() -> results(values, null))
                .isInstanceOf(RecordCoreException.class)
                .hasMessage("an outcome is a failure")
                .satisfies(e -> assertThat(((RecordCoreException)e).getLogInfo())
                        .containsEntry(LogMessageKeys.PRIMARY_KEY.toString(), "(10, 99)"));
    }

    @Nonnull
    private static ExecutableProgram script(@Nonnull final String path) throws IOException {
        final IProgramFragment program = Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(path)));
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(program)));
    }

    /**
     * Writes the script that loads restaurants by their primary keys, with a function of {@code Try}, into a
     * directory of scripts, and checks and links it.
     */
    @Nonnull
    private static ExecutableProgram loadByKeys(@Nonnull final Path scripts, @Nonnull final String function)
            throws IOException {
        final Path script = scripts.resolve(function).resolve("test").resolve("fetch").resolve("loadByKeys.frlir");
        Files.createDirectories(script.getParent());
        Files.writeString(script, LOAD_BY_KEYS.formatted(function));
        final IProgramFragment program = Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(scripts.resolve(function))
                .get(Path.of("test/fetch/loadByKeys.frlir")));
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(program)));
    }

    private void saveRestaurants() {
        try (FDBRecordContext context = openContext()) {
            openRestaurantStore(context);
            RESTAURANTS.forEach(recordStore::saveRecord);
            commit(context);
        }
    }

    private void openRestaurantStore(@Nonnull final FDBRecordContext context) {
        final RecordMetaDataBuilder builder =
                RecordMetaData.newBuilder().setRecords(FrlIrRestaurantsProto.getDescriptor());
        final RecordTypeBuilder restaurant = builder.getRecordType("Restaurant");
        restaurant.setRecordTypeKey(10);
        restaurant.setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")));
        builder.addIndex(restaurant, new Index("restaurantsByName", Key.Expressions.field("name")));
        createOrOpenRecordStore(context, builder.getRecordMetaData());
    }

    /**
     * Runs the program in a transaction of its own, from a continuation, and gives each result as its fields between
     * parentheses.
     */
    @Nonnull
    private List<String> results(@Nonnull final ExecutableProgram program, @Nullable final byte[] continuation) {
        try (FDBRecordContext context = openContext()) {
            openRestaurantStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE, continuation)) {
                final List<String> results = new ArrayList<>();
                for (final QueryResult result : context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        cursor.asList())) {
                    final Message datum = (Message)Objects.requireNonNull(result.getDatum());
                    results.add(datum.getDescriptorForType()
                            .getFields()
                            .stream()
                            .map((Descriptors.FieldDescriptor field) -> String.valueOf(datum.getField(field)))
                            .collect(Collectors.joining(", ", "(", ")")));
                }
                return results;
            }
        }
    }

    @Nonnull
    private byte[] continuationAfter(@Nonnull final ExecutableProgram program, final int result) {
        try (FDBRecordContext context = openContext()) {
            openRestaurantStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE)) {
                RecordCursorResult<QueryResult> next = null;
                for (int i = 0; i <= result; i++) {
                    next = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY, cursor.onNext());
                }
                return Objects.requireNonNull(Objects.requireNonNull(next).getContinuation().toBytes());
            }
        }
    }

    @Nonnull
    private static FrlIrRestaurantsProto.Restaurant restaurant(
            final int id, @Nonnull final String name, @Nonnull final List<FrlIrRestaurantsProto.Review> reviews) {
        return FrlIrRestaurantsProto.Restaurant.newBuilder().setId(id).setName(name).addAllReviews(reviews).build();
    }

    @Nonnull
    private static FrlIrRestaurantsProto.Review review(final int rating, @Nonnull final String opinion) {
        return FrlIrRestaurantsProto.Review.newBuilder().setRating(rating).setOpinion(opinion).build();
    }
}
