/*
 * ChefRestaurantsTest.java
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
 * Runs the example script {@code chefRestaurants.frlir} on a store with restaurants and chefs: a scan of the union of
 * both record types, a type filter that keeps the chefs, and a nested loop join that reads the restaurant of each chef
 * by its primary key. The test prints the program after lowering and after resolution, before it links it.
 */
@Tag(Tags.RequiresFDB)
class ChefRestaurantsTest extends FDBRecordStoreTestBase {
    private static final String CHEF_RESTAURANTS = RUNTIME + "examples/chefRestaurants.frlir";
    private static final List<FrlIrRestaurantsProto.Restaurant> RESTAURANTS = ImmutableList.of(
            restaurant(3, "Pasta Palace"),
            restaurant(5, "Burger Barn"),
            restaurant(6, "Sushi Spot"));
    private static final List<FrlIrRestaurantsProto.Chef> CHEFS = ImmutableList.of(
            chef(1, "Ana", 3),
            chef(2, "Ben", 5),
            chef(4, "Cy", 6),
            // a chef whose restaurant is not in the store: the inner scan is empty, so the chef gives no result
            chef(7, "Eve", 9),
            chef(8, "Dee", 3));

    @Test
    void chefRestaurantsGivesEachChefWithNameOfRestaurant() throws Exception {
        saveRecords();
        final IProgramFragment lowered = Lowering.lower(script());
        System.out.println("==== chefRestaurants.frlir, lowered ====");
        System.out.println(FrlIrPrinter.print(lowered));
        final IResolvedProgramFragment resolved = Resolution.resolve(lowered);
        System.out.println("==== chefRestaurants.frlir, resolved ====");
        System.out.println(FrlIrPrinter.print(resolved));
        final ExecutableProgram program = ExecutableProgram.link(resolved);
        final List<String> results = results(program, null);
        System.out.println("==== results ====");
        results.forEach(System.out::println);
        // (chef, restaurant), in the order of the ids of the chefs, without Eve
        assertThat(results).containsExactly(
                "(Ana, Pasta Palace)", "(Ben, Burger Barn)", "(Cy, Sushi Spot)", "(Dee, Pasta Palace)");
    }

    @Test
    void chefRestaurantsResumesAfterEveryResult() throws Exception {
        saveRecords();
        final ExecutableProgram program = ExecutableProgram.link(Resolution.resolve(Lowering.lower(script())));
        final List<String> all = results(program, null);
        // a continuation holds the continuation of the scan of the union in the continuations of the stream blocks
        // of typeFilter and flatmap, and, inside the inner stream of the chef, the chef and the continuation of the
        // scan of the restaurant
        for (int result = 0; result < all.size(); result++) {
            final List<String> resumed = new ArrayList<>(all.subList(0, result + 1));
            resumed.addAll(results(program, continuationAfter(program, result)));
            assertThat(resumed).as("a resume after result %d", result).isEqualTo(all);
        }
    }

    @Test
    void chefRestaurantsContinuesWithNextChefAfterChefIsDeleted() throws Exception {
        // The outer consume of flatmap is guarded. A continuation after the result of Ana holds Ana. Ana is then
        // deleted. The resume reads the chef at the old place of Ana again, through the type filter over the scan of
        // the union, and finds Ben there. So the comparison fails, and the resume drops the rest of the results of
        // Ana, of which there are none, since a chef has one restaurant at most. The resume then continues with Ben.
        saveRecords();
        final ExecutableProgram program = ExecutableProgram.link(Resolution.resolve(Lowering.lower(script())));
        final byte[] continuation = continuationAfter(program, 0);
        try (FDBRecordContext context = openContext()) {
            openStore(context);
            assertThat(recordStore.deleteRecord(Tuple.from(20, 1))).isTrue();
            commit(context);
        }
        assertThat(results(program, continuation))
                .containsExactly("(Ben, Burger Barn)", "(Cy, Sushi Spot)", "(Dee, Pasta Palace)");
    }

    @Nonnull
    private static IProgramFragment script() throws Exception {
        return Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(FrlIrResources.scriptsRoot())
                .get(Path.of(CHEF_RESTAURANTS)));
    }

    private void saveRecords() {
        try (FDBRecordContext context = openContext()) {
            openStore(context);
            RESTAURANTS.forEach(recordStore::saveRecord);
            CHEFS.forEach(recordStore::saveRecord);
            commit(context);
        }
    }

    /**
     * Opens the store. The primary key of each record type starts with its record type key, 10 for restaurants and 20
     * for chefs, so the restaurants come before the chefs in a scan of all records.
     */
    private void openStore(@Nonnull final FDBRecordContext context) {
        final RecordMetaDataBuilder builder = RecordMetaData.newBuilder().setRecords(FrlIrRestaurantsProto.getDescriptor());
        final RecordTypeBuilder restaurant = builder.getRecordType("Restaurant");
        restaurant.setRecordTypeKey(10);
        restaurant.setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")));
        final RecordTypeBuilder chef = builder.getRecordType("Chef");
        chef.setRecordTypeKey(20);
        chef.setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")));
        createOrOpenRecordStore(context, builder.getRecordMetaData());
    }

    /**
     * Runs the program in a transaction of its own, from a continuation, and gives each result as the name of the
     * chef and the name of the restaurant.
     */
    @Nonnull
    private List<String> results(@Nonnull final ExecutableProgram program, @Nullable final byte[] continuation) {
        try (FDBRecordContext context = openContext()) {
            openStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE, continuation)) {
                final List<String> results = new ArrayList<>();
                for (final QueryResult result : context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        cursor.asList())) {
                    final Message datum = (Message)Objects.requireNonNull(result.getDatum());
                    results.add("(" + datum.getField(datum.getDescriptorForType().findFieldByName("chef")) + ", "
                            + datum.getField(datum.getDescriptorForType().findFieldByName("restaurant")) + ")");
                }
                return results;
            }
        }
    }

    @Nonnull
    private byte[] continuationAfter(@Nonnull final ExecutableProgram program, final int result) {
        try (FDBRecordContext context = openContext()) {
            openStore(context);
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
    private static FrlIrRestaurantsProto.Restaurant restaurant(final int id, @Nonnull final String name) {
        return FrlIrRestaurantsProto.Restaurant.newBuilder().setId(id).setName(name).build();
    }

    @Nonnull
    private static FrlIrRestaurantsProto.Chef chef(final int id, @Nonnull final String name, final int restaurantId) {
        return FrlIrRestaurantsProto.Chef.newBuilder().setId(id).setName(name).setRestaurantId(restaurantId).build();
    }
}
