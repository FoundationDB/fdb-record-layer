/*
 * CompareRestaurantsTest.java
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
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Descriptors;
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
 * Runs the example script {@code compareRestaurants.frlir}, which uses the module Compare on the restaurants: the best
 * review of each restaurant by the order of records, and two comparisons of records with nullable parts. The test
 * prints the program after lowering and after resolution, before it links it.
 */
@Tag(Tags.RequiresFDB)
class CompareRestaurantsTest extends FDBRecordStoreTestBase {
    private static final String COMPARE_RESTAURANTS = RUNTIME + "examples/compareRestaurants.frlir";
    private static final List<FrlIrRestaurantsProto.Restaurant> RESTAURANTS = ImmutableList.of(
            restaurant(3, "Pasta Palace", ImmutableList.of(review(2, "bland"), review(5, "great"))),
            restaurant(5, "Burger Barn", ImmutableList.of(review(1, "cold"), review(4, "tasty"), review(2, "slow"))),
            restaurant(6, "Sushi Spot", ImmutableList.of(review(5, "fresh"))),
            restaurant(7, "Taco Town", ImmutableList.of(review(2, "soggy"))),
            restaurant(9, "Curry Corner", ImmutableList.of()),
            restaurant(11, "Noodle Nook", ImmutableList.of(review(1, "rude"))),
            // two reviews with the same rating: the opinion decides, and "perfect" is greater than "amazing"
            restaurant(12, "Grill House", ImmutableList.of(review(5, "amazing"), review(5, "perfect"))),
            // a restaurant without a name, whose name is less than "M", since null comes first
            FrlIrRestaurantsProto.Restaurant.newBuilder().setId(13).addReviews(review(3, "ok")).build());

    @Test
    void compareRestaurantsGivesBestReviewAndComparisonsOfEachRestaurant() throws Exception {
        saveRestaurants();
        final IProgramFragment lowered = Lowering.lower(script());
        System.out.println("==== compareRestaurants.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("==== compareRestaurants.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        final ExecutableProgram program = ExecutableProgram.link(resolved);
        final List<String> results = results(program, null);
        System.out.println("==== results ====");
        results.forEach(System.out::println);
        // (name, best review, nameBefore, good), in the order of the id
        assertThat(results).containsExactly(
                "(Pasta Palace, (5, great), false, true)",
                "(Burger Barn, (4, tasty), true, true)",
                "(Sushi Spot, (5, fresh), false, true)",
                "(Taco Town, (2, soggy), false, false)",
                "(Curry Corner, null, true, false)",
                "(Noodle Nook, (1, rude), false, false)",
                "(Grill House, (5, perfect), true, true)",
                "(null, (3, ok), true, false)");
    }

    @Test
    void compareRestaurantsResumesAfterEveryResult() throws Exception {
        saveRestaurants();
        final ExecutableProgram program = ExecutableProgram.link(Resolution.resolve(Lowering.lower(script())));
        final List<String> all = results(program, null);
        for (int result = 0; result < all.size(); result++) {
            final List<String> resumed = new ArrayList<>(all.subList(0, result + 1));
            resumed.addAll(results(program, continuationAfter(program, result)));
            assertThat(resumed).as("a resume after result %d", result).isEqualTo(all);
        }
    }

    @Nonnull
    private static IProgramFragment script() throws Exception {
        return Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(COMPARE_RESTAURANTS)));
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
     * Runs the program in a transaction of its own, from a continuation, and gives each result as text: the name, the
     * best review as its rating and its opinion, and the two comparisons.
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
                    final Object best = field(datum, "best");
                    results.add("(" + field(datum, "name") + ", "
                            + (best == null ? "null" : "(" + field((Message)best, "rating") + ", "
                                    + field((Message)best, "opinion") + ")")
                            + ", " + field(datum, "nameBefore") + ", " + field(datum, "good") + ")");
                }
                return results;
            }
        }
    }

    /**
     * Returns the value of a field of a message, or {@code null} if the field is not set.
     */
    @Nullable
    private static Object field(@Nonnull final Message message, @Nonnull final String name) {
        final Descriptors.FieldDescriptor field =
                Objects.requireNonNull(message.getDescriptorForType().findFieldByName(name));
        return message.hasField(field) ? message.getField(field) : null;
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
