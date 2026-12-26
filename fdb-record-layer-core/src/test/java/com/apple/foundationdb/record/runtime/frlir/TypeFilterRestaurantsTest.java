/*
 * TypeFilterRestaurantsTest.java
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
import com.apple.foundationdb.record.ir.FrlIrResources;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.lowering.Lowering;
import com.apple.foundationdb.record.ir.resolution.Resolution;
import com.apple.foundationdb.record.ir.runtime.ExecutableProgram;
import com.apple.foundationdb.record.ir.runtime.FrlIrLinkingException;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the scan of a union of record types and the two versions of {@code typeFilter}: the version of the module
 * {@code Streams}, which is written in FRL-IR, and the Java version, {@link ExternStreams}. A store holds restaurants
 * and chefs. Each test of {@code typeFilter} runs with both versions and expects the same results, so the tests also
 * show that the versions agree.
 */
@Tag(Tags.RequiresFDB)
class TypeFilterRestaurantsTest extends FDBRecordStoreTestBase {
    /**
     * The start of each program: the imports, the module of the Java version, and the types of the records of the
     * store. A union of record types has the names of the record types as its tags.
     */
    private static final String PRELUDE = """
            package tests

            import com.apple.foundationdb.record.runtime.frlir.Comparisons
            import com.apple.foundationdb.record.runtime.frlir.Scan.*
            import com.apple.foundationdb.record.runtime.frlir.Streams
            import com.apple.foundationdb.record.runtime.frlir.Streams.map

            @java(class: "com.apple.foundationdb.record.runtime.frlir.ExternStreams")
            module ExternStreams {
                overloaded func typeFilter<A, B>(_ upstream: A, _ members: B)
                extern variant<U, T> func typeFilter<stream<U>, tag<U, T>>(_ upstream: stream<U>,
                        _ members: tag<U, T>) -> stream<T>
                extern variant<U, S> func typeFilter<stream<U>, tags<U, S>>(_ upstream: stream<U>,
                        _ members: tags<U, S>) -> stream<S>
            }

            typealias restaurantType = record<id: int, name: string?, reviews: array<record<rating: int, opinion: string>>>
            typealias chefType = record<id: int, name: string?, restaurant_id: int>
            typealias storeType = enum<Restaurant, Chef>
            typealias storeRecord = union<storeType> { .Restaurant: restaurantType, .Chef: chefType }

            func all<R>(_ shape: meta<R>) -> stream<R> {
                scan(comparisons: Comparisons.of(equals: [], inequals: []), reverse: false, shape: shape)
            }

            """;

    private static final List<FrlIrRestaurantsProto.Restaurant> RESTAURANTS = ImmutableList.of(
            restaurant(3, "Pasta Palace"),
            restaurant(5, "Burger Barn"),
            restaurant(6, "Sushi Spot"));
    private static final List<FrlIrRestaurantsProto.Chef> CHEFS = ImmutableList.of(
            chef(1, "Ana", 3),
            chef(2, "Ben", 5),
            chef(4, "Cy", 6),
            chef(8, "Dee", 3));

    /**
     * The two versions of {@code typeFilter}, by the module that a program calls it from.
     */
    enum Version {
        FRL_IR("Streams"),
        JAVA("ExternStreams");

        @Nonnull
        private final String module;

        Version(@Nonnull final String module) {
            this.module = module;
        }
    }

    @TempDir
    Path scripts;

    @Test
    void scanOfUnionGivesEachRecordAsMemberOfItsRecordType() throws Exception {
        saveRecords();
        // the record type key of restaurants is less than that of chefs, so the restaurants come first
        assertThat(results(link("""
                all(#meta<storeRecord>()).map { r in ((r by .Restaurant)?.name, (r by .Chef)?.name) }""")))
                .containsExactly("(Pasta Palace, null)", "(Burger Barn, null)", "(Sushi Spot, null)",
                        "(null, Ana)", "(null, Ben)", "(null, Cy)", "(null, Dee)");
    }

    @Test
    void scanOfUnionSkipsRecordTypeThatUnionDoesNotName() throws Exception {
        saveRecords();
        assertThat(results(link("""
                typealias chefOnly = union<enum<Chef>> { .Chef: chefType }
                all(#meta<chefOnly>()).map { r in ((r by .Chef)?.name, (r by .Chef)?.restaurant_id) }""")))
                .containsExactly("(Ana, 3)", "(Ben, 5)", "(Cy, 6)", "(Dee, 3)");
    }

    @Test
    void scanOfRegularUnionFailsLinking() throws Exception {
        final IProgramFragment program = check("""
                all(#meta<restaurantType | chefType>())""");
        assertThatThrownBy(() -> ExecutableProgram.link(Resolution.resolve(Lowering.lower(program))))
                .isInstanceOf(FrlIrLinkingException.class)
                .hasMessageContaining("rejected its specialization")
                .cause()
                .hasMessageContaining("tagged by the names of record types");
    }

    @ParameterizedTest
    @EnumSource(Version.class)
    void typeFilterOfOneMemberGivesMemberValues(@Nonnull final Version version) throws Exception {
        saveRecords();
        assertThat(results(link(version.module + """
                .typeFilter(all(#meta<storeRecord>()), #tag(.Chef)).map { c in (c.name, c.restaurant_id) }""")))
                .containsExactly("(Ana, 3)", "(Ben, 5)", "(Cy, 6)", "(Dee, 3)");
    }

    @ParameterizedTest
    @EnumSource(Version.class)
    void typeFilterOfOneMemberKeepsPartsOfQueryResult(@Nonnull final Version version) throws Exception {
        saveRecords();
        final ExecutableProgram program = link(version.module + """
                .typeFilter(all(#meta<storeRecord>()), #tag(.Restaurant))""");
        try (FDBRecordContext context = openContext()) {
            openStore(context);
            try (RecordCursor<QueryResult> cursor = program.executeStream(recordStore, EvaluationContext.empty(),
                    ExecuteProperties.SERIAL_EXECUTE)) {
                final List<QueryResult> results = context.asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                        cursor.asList());
                // the member value is the record, which keeps the queried record and the primary key of the scan
                assertThat(results).hasSize(RESTAURANTS.size());
                assertThat(results).allSatisfy(result -> {
                    assertThat(result.getQueriedRecord()).isNotNull();
                    assertThat((Object)result.getPrimaryKey()).isNotNull();
                    assertThat(result.getDatum()).isInstanceOf(Message.class);
                });
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Version.class)
    void typeFilterOfSeveralMembersGivesUnionValuesOfSmallerUnion(@Nonnull final Version version) throws Exception {
        saveRecords();
        // the token of a subset of the members gives a stream of the union of these members, whose values still
        // narrow by their tags
        assertThat(results(link(version.module + """
                .typeFilter(all(#meta<storeRecord>()), #tags<storeRecord>(.Chef))
                        .map { r in ((r by .Chef)?.name, (r by .Chef)?.id) }""")))
                .containsExactly("(Ana, 1)", "(Ben, 2)", "(Cy, 4)", "(Dee, 8)");
        assertThat(results(link(version.module + """
                .typeFilter(all(#meta<storeRecord>()), #tags(.Restaurant, .Chef))
                        .map { r in ((r by .Restaurant)?.name, (r by .Chef)?.name) }""")))
                .hasSize(RESTAURANTS.size() + CHEFS.size());
    }

    @ParameterizedTest
    @EnumSource(Version.class)
    void typeFilterResumesAfterEveryResult(@Nonnull final Version version) throws Exception {
        saveRecords();
        final ExecutableProgram program = link(version.module + """
                .typeFilter(all(#meta<storeRecord>()), #tag(.Chef)).map { c in (c.name, c.restaurant_id) }""");
        final List<String> all = results(program, null);
        assertThat(all).hasSize(CHEFS.size());
        for (int result = 0; result < all.size(); result++) {
            final List<String> resumed = new ArrayList<>(all.subList(0, result + 1));
            resumed.addAll(results(program, continuationAfter(program, result)));
            assertThat(resumed).as("a resume after result %d", result).isEqualTo(all);
        }
    }

    /**
     * Checks a program: the prelude and the given statements, in a script of its own.
     */
    @Nonnull
    private IProgramFragment check(@Nonnull final String statements) throws IOException {
        final Path directory = Files.createDirectories(scripts.resolve("tests"));
        final Path script = Files.writeString(directory.resolve("program.frlir"), PRELUDE + statements + "\n");
        return Objects.requireNonNull(FrlIrResources.runtimeLibrary()
                .checkScripts(scripts)
                .get(scripts.relativize(script)));
    }

    @Nonnull
    private ExecutableProgram link(@Nonnull final String statements) throws IOException {
        return ExecutableProgram.link(Resolution.resolve(Lowering.lower(check(statements))));
    }

    private void saveRecords() {
        try (FDBRecordContext context = openContext()) {
            openStore(context);
            RESTAURANTS.forEach(recordStore::saveRecord);
            CHEFS.forEach(recordStore::saveRecord);
            commit(context);
        }
    }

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

    @Nonnull
    private List<String> results(@Nonnull final ExecutableProgram program) {
        return results(program, null);
    }

    /**
     * Runs the program in a transaction of its own, from a continuation, and gives each result as the list of its
     * fields, with {@code null} for a field that is not set.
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
                    results.add(fields((Message)Objects.requireNonNull(result.getDatum())));
                }
                return results;
            }
        }
    }

    @Nonnull
    private static String fields(@Nonnull final Message datum) {
        return datum.getDescriptorForType()
                .getFields()
                .stream()
                .map(field -> fieldValue(datum, field))
                .collect(Collectors.joining(", ", "(", ")"));
    }

    @Nonnull
    private static String fieldValue(@Nonnull final Message datum, @Nonnull final Descriptors.FieldDescriptor field) {
        return datum.hasField(field) ? String.valueOf(datum.getField(field)) : "null";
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
