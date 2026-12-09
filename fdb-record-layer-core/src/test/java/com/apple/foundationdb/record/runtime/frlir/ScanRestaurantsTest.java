/*
 * ScanRestaurantsTest.java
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
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.ir.FrlIrPrinter;
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.RecordTypeBuilder;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static com.apple.foundationdb.record.ir.FrlIrResources.RUNTIME;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the example scanRestaurants.frlir of the runtime library against restaurants in a record store: the scan of the
 * restaurants, the explode of their reviews, the filter of the bad reviews, and the map to the name of the restaurant
 * and the rating. The scan uses the Java sides of the modules {@code Comparisons}, {@code Scan}, {@code Logic}, and
 * {@code Streams}. The test is also a demo, so it prints the lowered program, the resolved program, and the results.
 * The resolved program has the addresses of the variables instead of their names, see {@link FrlIrPrinter}.
 *
 * <p>The comparisons of the script are an equality with 10 on the first field of the primary key and the range from 5
 * to 10 on the second field. So the primary key of a restaurant is its record type key, 10, and then its id, and the
 * scan reads the restaurants with the ids from 5 to 9.</p>
 */
@Tag(Tags.RequiresFDB)
class ScanRestaurantsTest extends FDBRecordStoreTestBase {
    private static final String SCAN_RESTAURANTS = RUNTIME + "examples/scanRestaurants.frlir";
    private static final List<FrlIrRestaurantsProto.Restaurant> RESTAURANTS = ImmutableList.of(
            restaurant(3, "Pasta Palace", ImmutableList.of(review(2, "bland"), review(5, "great"))),
            restaurant(5, "Burger Barn", ImmutableList.of(review(1, "cold"), review(4, "tasty"), review(2, "slow"))),
            restaurant(6, "Sushi Spot", ImmutableList.of(review(5, "fresh"))),
            restaurant(7, "Taco Town", ImmutableList.of(review(2, "soggy"))),
            restaurant(9, "Curry Corner", ImmutableList.of()),
            restaurant(11, "Noodle Nook", ImmutableList.of(review(1, "rude"))));

    @Test
    void scanRestaurantsGivesNameAndRatingOfEachBadReview() throws Exception {
        saveRestaurants();
        final IProgramFragment lowered = Lowering.lower(script());
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        final List<String> results = results(ExecutableProgram.link(resolved), null);
        System.out.println("==== scanRestaurants.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        System.out.println("==== scanRestaurants.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        System.out.println("==== results ====");
        results.forEach(System.out::println);
        // the ids from 5 to 9, and of their reviews those with a rating below 3
        assertThat(results).containsExactly("(Burger Barn, 1)", "(Burger Barn, 2)", "(Taco Town, 2)");
    }

    @Test
    void scanRestaurantsResumesAfterEveryResult() throws Exception {
        saveRestaurants();
        final ExecutableProgram program = ExecutableProgram.link(Resolution.resolve(Lowering.lower(script())));
        final List<String> all = results(program, null);
        // a continuation holds the continuation of the scan of the record layer, in the continuations of the stream
        // blocks of flatmap, map, filter, and explode
        for (int result = 0; result < all.size(); result++) {
            final List<String> resumed = new ArrayList<>(all.subList(0, result + 1));
            resumed.addAll(results(program, continuationAfter(program, result)));
            assertThat(resumed).as("a resume after result %d", result).isEqualTo(all);
        }
    }

    @Test
    void scanRestaurantsDropsRestOfReviewsOfDeletedRestaurant() throws Exception {
        // The outer consume of flatmap is guarded. A continuation after the first bad review of Burger Barn holds the
        // restaurant. Burger Barn is then deleted. The resume reads the restaurant at its old place again, and finds
        // Sushi Spot there. So the comparison fails, and the resume drops the rest of the reviews of Burger Barn.
        // Without the guard, the second bad review of Burger Barn would come from the old copy of the restaurant.
        saveRestaurants();
        final ExecutableProgram program = ExecutableProgram.link(Resolution.resolve(Lowering.lower(script())));
        final byte[] continuation = continuationAfter(program, 0);
        try (FDBRecordContext context = openContext()) {
            openRestaurantStore(context);
            assertThat(recordStore.deleteRecord(Tuple.from(10, 5))).isTrue();
            commit(context);
        }
        assertThat(results(program, continuation)).containsExactly("(Taco Town, 2)");
    }

    @Nonnull
    private static IProgramFragment script() throws Exception {
        return Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(SCAN_RESTAURANTS)));
    }

    private void saveRestaurants() {
        try (FDBRecordContext context = openContext()) {
            openRestaurantStore(context);
            RESTAURANTS.forEach(recordStore::saveRecord);
            commit(context);
        }
    }

    private void openRestaurantStore(@Nonnull final FDBRecordContext context) {
        final RecordMetaDataBuilder builder = RecordMetaData.newBuilder().setRecords(FrlIrRestaurantsProto.getDescriptor());
        final RecordTypeBuilder restaurant = builder.getRecordType("Restaurant");
        restaurant.setRecordTypeKey(10);
        restaurant.setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")));
        createOrOpenRecordStore(context, builder.getRecordMetaData());
    }

    /**
     * Runs the program in a transaction of its own, from a continuation, and gives each result as the name of the
     * restaurant and the rating.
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
                    results.add("(" + datum.getField(datum.getDescriptorForType().getFields().get(0)) + ", "
                            + datum.getField(datum.getDescriptorForType().getFields().get(1)) + ")");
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
    private static FrlIrRestaurantsProto.Restaurant restaurant(final int id, @Nonnull final String name,
                                                              @Nonnull final List<FrlIrRestaurantsProto.Review> reviews) {
        return FrlIrRestaurantsProto.Restaurant.newBuilder().setId(id).setName(name).addAllReviews(reviews).build();
    }

    @Nonnull
    private static FrlIrRestaurantsProto.Review review(final int rating, @Nonnull final String opinion) {
        return FrlIrRestaurantsProto.Review.newBuilder().setRating(rating).setOpinion(opinion).build();
    }
}
