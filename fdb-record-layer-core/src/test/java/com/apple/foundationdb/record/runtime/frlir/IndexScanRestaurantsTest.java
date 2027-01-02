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
import com.apple.foundationdb.record.metadata.IndexOptions;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.RecordTypeBuilder;
import com.apple.foundationdb.record.metadata.expressions.GroupingKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.metadata.expressions.VersionKeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreTestBase;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.test.Tags;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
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
 * name of a restaurant, see {@link IndexScan}: namesByIndex.frlir, a covering index scan, and badReviewsByName.frlir,
 * which fetches the records of the entries by their primary keys, see {@link Fetch}. It also loads records by primary
 * keys that have no record, to show how the outcomes of the module {@code Try} let a plan decide what a missing record
 * means, and scans the other index types of {@code IndexScan.byValue} and {@code IndexScan.byGroup}.
 *
 * <p>The primary key of a restaurant is its record type key, 10, and then its id, so the key of an entry of
 * {@code restaurantsByName} is the name, the record type key, and the id.</p>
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

    /**
     * The start of the scripts that scan the other indexes of the store. The argument of the format is the plan.
     */
    private static final String SCAN = """
            package test.scans

            import com.apple.foundationdb.record.runtime.frlir.Comparisons
            import com.apple.foundationdb.record.runtime.frlir.IndexScan
            import com.apple.foundationdb.record.runtime.frlir.Streams.*

            %s""";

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

    @Test
    void byValueScansVersionAndPermutedIndexes(@TempDir final Path scripts) throws Exception {
        saveRestaurants();
        // a version index orders the records by their versions, here the order in which one transaction saved them;
        // the key holds the version, and then the primary key
        final String byVersion = """
                IndexScan.byValue(index: "restaurantsByVersion", comparisons: Comparisons.of(equals: [], inequals: []),
                                  reverse: %s,
                                  shape: #meta<record<key: record<rowVersion: version, recordType: bigint, id: int>,
                                                      value: record<>>>())
                        .map { entry in (id: entry.key.id) }""";
        assertThat(results(scan(scripts, "byVersion", byVersion.formatted("false")), null))
                .containsExactly("(3)", "(5)", "(6)", "(7)", "(9)", "(11)");
        assertThat(results(scan(scripts, "byVersionReversed", byVersion.formatted("true")), null))
                .containsExactly("(11)", "(9)", "(7)", "(6)", "(5)", "(3)");
        // the BY_VALUE side of a permuted index has an entry for each rating of each restaurant: the name, the rating,
        // and the primary key; an equality comparison selects the entries of one name
        assertThat(results(scan(scripts, "permutedByValue", """
                IndexScan.byValue(index: "maxRatingByName",
                                  comparisons: Comparisons.of(equals: [Comparisons.eq("Burger Barn")], inequals: []),
                                  reverse: false,
                                  shape: #meta<record<key: record<name: string?, rating: int, recordType: bigint,
                                                                  id: int>,
                                                      value: record<>>>())
                        .map { entry in (entry.key.name, entry.key.rating) }"""), null))
                .containsExactly("(Burger Barn, 1)", "(Burger Barn, 2)", "(Burger Barn, 4)");
    }

    @Test
    void byGroupScansAggregateIndexes(@TempDir final Path scripts) throws Exception {
        saveRestaurants();
        // a count index has an entry for each group, the rating, with the number of reviews of that rating
        assertThat(results(scan(scripts, "count", """
                IndexScan.byGroup(index: "reviewsByRating", comparisons: Comparisons.of(equals: [], inequals: []),
                                  reverse: false,
                                  shape: #meta<record<key: record<rating: int>, value: record<count: bigint>>>())
                        .map { entry in (entry.key.rating, entry.value.count) }"""), null))
                .containsExactly("(1, 2)", "(2, 3)", "(4, 1)", "(5, 2)");
        // a sum index has an entry for each name with the sum of the ratings; Curry Corner has no reviews, so it has no
        // entry, and the comparison keeps the names before Q
        assertThat(results(scan(scripts, "sum", """
                IndexScan.byGroup(index: "ratingSumByName",
                                  comparisons: Comparisons.of(equals: [], inequals: [Comparisons.lt("Q")]),
                                  reverse: false,
                                  shape: #meta<record<key: record<name: string?>, value: record<sum: bigint>>>())
                        .map { entry in (entry.key.name, entry.value.sum) }"""), null))
                .containsExactly("(Burger Barn, 7)", "(Noodle Nook, 1)", "(Pasta Palace, 7)");
        // the BY_GROUP side of a permuted max index has an entry for each name, with the highest rating before the
        // permuted name, so the entries are in the order of the highest ratings
        assertThat(results(scan(scripts, "permutedByGroup", """
                IndexScan.byGroup(index: "maxRatingByName", comparisons: Comparisons.of(equals: [], inequals: []),
                                  reverse: false,
                                  shape: #meta<record<key: record<rating: int, name: string?>, value: record<>>>())
                        .map { entry in (entry.key.rating, entry.key.name) }"""), null))
                .containsExactly("(1, Noodle Nook)", "(2, Taco Town)", "(4, Burger Barn)", "(5, Pasta Palace)",
                        "(5, Sushi Spot)");
    }

    @Test
    void byGroupScansBitmapIndex(@TempDir final Path scripts) throws Exception {
        saveRestaurants();
        // the bitmap index has buckets of 16 positions, the ids; position i of a bucket is bit i % 8 of byte i / 8, so
        // the ids 3, 5, 6, 7 give the byte 0xE8, and the ids 9 and 11 the byte 0x0A
        final String bitmaps = """
                IndexScan.byGroup(index: "idBitmap", comparisons: Comparisons.of(equals: [], inequals: [%s]),
                                  reverse: false,
                                  shape: #meta<record<key: record<start: bigint>, value: record<bitmap: bytes>>>())
                        .map { entry in (start: entry.key.start, bitmap: entry.value.bitmap) }""";
        assertThat(bitmaps(scan(scripts, "allBitmaps", bitmaps.formatted(""))))
                .containsExactly(ImmutableList.of(0L, ByteString.copyFrom(new byte[] {(byte)0xE8, 0x0A})));
        // a range of positions trims the bitmap: from position 5 up to 10, the ids 5, 6, 7, and 9 are bits 0, 1, 2,
        // and 4 of a bitmap that starts at 5
        assertThat(bitmaps(scan(scripts, "trimmedBitmap",
                bitmaps.formatted("Comparisons.gte(5), Comparisons.lt(10)"))))
                .containsExactly(ImmutableList.of(5L, ByteString.copyFrom(new byte[] {0x17})));
    }

    @Test
    void indexScanOfIndexOfOtherTypeFails(@TempDir final Path scripts) throws Exception {
        saveRestaurants();
        // a count index has no BY_VALUE scan, and a value index has no BY_GROUP scan
        final ExecutableProgram byValueOfCount = scan(scripts, "byValueOfCount", """
                IndexScan.byValue(index: "reviewsByRating", comparisons: Comparisons.of(equals: [], inequals: []),
                                  reverse: false,
                                  shape: #meta<record<key: record<rating: int>, value: record<count: bigint>>>())""");
        final ExecutableProgram byGroupOfValue = scan(scripts, "byGroupOfValue", """
                IndexScan.byGroup(index: "restaurantsByName", comparisons: Comparisons.of(equals: [], inequals: []),
                                  reverse: false,
                                  shape: #meta<record<key: record<name: string?, recordType: bigint, id: int>,
                                                      value: record<>>>())""");
        for (final ExecutableProgram program : ImmutableList.of(byValueOfCount, byGroupOfValue)) {
            assertThatThrownBy(() -> results(program, null))
                    .isInstanceOf(RecordCoreException.class)
                    .hasMessage("the scan type of an index scan must fit the type of the index");
        }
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

    /**
     * Writes a script that scans an index of the store into a directory of scripts, and checks and links it.
     *
     * @param name the name of the script, which is also the name of its own directory of scripts
     * @param plan the plan, which the script states after its imports
     */
    @Nonnull
    private static ExecutableProgram scan(@Nonnull final Path scripts, @Nonnull final String name,
                                          @Nonnull final String plan) throws IOException {
        final Path script = scripts.resolve(name).resolve("test").resolve("scans").resolve(name + ".frlir");
        Files.createDirectories(script.getParent());
        Files.writeString(script, SCAN.formatted(plan));
        final IProgramFragment program = Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(scripts.resolve(name))
                .get(Path.of("test/scans/" + name + ".frlir")));
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(program)));
    }

    /**
     * Runs a program whose results are records of a start position and a bitmap, and gives the fields of each result.
     */
    @Nonnull
    private List<List<Object>> bitmaps(@Nonnull final ExecutableProgram program) {
        try (FDBRecordContext context = openContext()) {
            openRestaurantStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE)) {
                final List<List<Object>> bitmaps = new ArrayList<>();
                for (final QueryResult result : context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        cursor.asList())) {
                    final Message datum = (Message)Objects.requireNonNull(result.getDatum());
                    final List<Descriptors.FieldDescriptor> fields = datum.getDescriptorForType().getFields();
                    bitmaps.add(ImmutableList.of(datum.getField(fields.get(0)), datum.getField(fields.get(1))));
                }
                return bitmaps;
            }
        }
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
        builder.setStoreRecordVersions(true);
        builder.addIndex(restaurant, new Index("restaurantsByName", Key.Expressions.field("name")));
        builder.addIndex(restaurant,
                new Index("restaurantsByVersion", VersionKeyExpression.VERSION, IndexTypes.VERSION));
        final KeyExpression ratings = Key.Expressions.field("reviews", KeyExpression.FanType.FanOut).nest("rating");
        // the rating of each review, grouped by the name of the restaurant
        final GroupingKeyExpression ratingsByName =
                new GroupingKeyExpression(Key.Expressions.concat(Key.Expressions.field("name"), ratings), 1);
        builder.addIndex(restaurant, new Index("maxRatingByName", ratingsByName, IndexTypes.PERMUTED_MAX,
                ImmutableMap.of(IndexOptions.PERMUTED_SIZE_OPTION, "1")));
        builder.addIndex(restaurant, new Index("reviewsByRating", new GroupingKeyExpression(ratings, 0),
                IndexTypes.COUNT));
        builder.addIndex(restaurant, new Index("ratingSumByName", ratingsByName, IndexTypes.SUM));
        builder.addIndex(restaurant, new Index("idBitmap", new GroupingKeyExpression(Key.Expressions.field("id"), 1),
                IndexTypes.BITMAP_VALUE, ImmutableMap.of(IndexOptions.BITMAP_VALUE_ENTRY_SIZE_OPTION, "16")));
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
