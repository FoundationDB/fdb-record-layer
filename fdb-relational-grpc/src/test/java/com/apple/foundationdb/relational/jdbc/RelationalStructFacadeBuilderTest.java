/*
 * RelationalStructFacadeBuilderTest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2024 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.jdbc;


import com.apple.foundationdb.relational.api.RelationalStructBuilder;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Types;
import java.util.UUID;
import java.util.stream.Stream;

public class RelationalStructFacadeBuilderTest {
    @Test
    public void testGetZeroBasedIndex() throws SQLException {
        // Have to cast up because the return from #newBuilder is the RelationalStructBuilder Interface.
        RelationalStructFacade.RelationalStructFacadeBuilder builder =
                (RelationalStructFacade.RelationalStructFacadeBuilder) RelationalStructFacade.newBuilder();
        Assertions.assertEquals(-1, builder.getZeroBasedOffset("WHAT?"));
    }

    @Test
    public void testGetZeroBasedOffsetThrows() {
        RelationalStructFacade.RelationalStructFacadeBuilder builder =
                (RelationalStructFacade.RelationalStructFacadeBuilder) RelationalStructFacade.newBuilder();
        SQLException thrown = Assertions.assertThrows(SQLException.class,
                () -> builder.getZeroBasedOffsetOrThrow("NO SUCH FIELD"));
        Assertions.assertTrue(thrown.getMessage().contains("Unknown"));
    }

    @Test
    public void testGetZeroBasedOffsetOfKnownFields() throws SQLException {
        RelationalStructFacade.RelationalStructFacadeBuilder builder =
                (RelationalStructFacade.RelationalStructFacadeBuilder) RelationalStructFacade.newBuilder();
        builder.addLong("field1", 1L).addString("field2", "hello");
        Assertions.assertEquals(0, builder.getZeroBasedOffset("field1"));
        Assertions.assertEquals(1, builder.getZeroBasedOffset("field2"));
        Assertions.assertEquals(1, builder.getZeroBasedOffsetOrThrow("field2"));
        Assertions.assertEquals(-1, builder.getZeroBasedOffset("field3"));
    }

    @Test
    public void testOverwriteField() throws SQLException {
        var relationalStruct = RelationalStructFacade.newBuilder()
                .addLong("field1", 1L)
                .addString("field2", "hello")
                .addLong("field1", 2L)
                .addBoolean("field3", true)
                .addInt("field2", 5)
                .build();

        var metaData = relationalStruct.getMetaData();
        Assertions.assertEquals(3, metaData.getColumnCount());
        Assertions.assertEquals("field1", metaData.getColumnName(1));
        Assertions.assertEquals(Types.BIGINT, metaData.getColumnType(1));
        Assertions.assertEquals("field2", metaData.getColumnName(2));
        Assertions.assertEquals(Types.INTEGER, metaData.getColumnType(2));
        Assertions.assertEquals("field3", metaData.getColumnName(3));
        Assertions.assertEquals(Types.BOOLEAN, metaData.getColumnType(3));

        Assertions.assertEquals(2L, relationalStruct.getLong("field1"));
        Assertions.assertEquals(5, relationalStruct.getInt("field2"));
        Assertions.assertTrue(relationalStruct.getBoolean("field3"));
    }

    @ParameterizedTest
    @MethodSource("fieldAdders")
    public void testOverwriteMatchesSingleAdd(FieldAdder adder) throws SQLException {
        var expectedBuilder = RelationalStructFacade.newBuilder().addLong("before", 1L);
        adder.add(expectedBuilder, "field");
        var expected = (RelationalStructFacade) expectedBuilder.addLong("after", 2L).build();

        var overwrittenBuilder = RelationalStructFacade.newBuilder()
                .addLong("before", 1L)
                .addString("field", "original")
                .addLong("after", 2L);
        adder.add(overwrittenBuilder, "field");
        var overwritten = (RelationalStructFacade) overwrittenBuilder.build();

        Assertions.assertEquals(expected.getDelegateMetadata(), overwritten.getDelegateMetadata());
        Assertions.assertEquals(expected.getDelegate(), overwritten.getDelegate());
    }

    static Stream<Named<FieldAdder>> fieldAdders() {
        return Stream.of(
                Named.of("addBoolean", (builder, fieldName) -> builder.addBoolean(fieldName, true)),
                Named.of("addLong", (builder, fieldName) -> builder.addLong(fieldName, 3L)),
                Named.of("addDouble", (builder, fieldName) -> builder.addDouble(fieldName, 1.5)),
                Named.of("addBytes", (builder, fieldName) -> builder.addBytes(fieldName, "bytes".getBytes(StandardCharsets.UTF_8))),
                Named.of("addString", (builder, fieldName) -> builder.addString(fieldName, "hello")),
                Named.of("addUuid", (builder, fieldName) -> builder.addUuid(fieldName, new UUID(1L, 2L))),
                Named.of("addUuid with null", (builder, fieldName) -> builder.addUuid(fieldName, null)),
                Named.of("addStruct", (builder, fieldName) -> builder.addStruct(fieldName,
                        RelationalStructFacade.newBuilder().addInt("nested", 4).build())),
                Named.of("addArray", (builder, fieldName) -> builder.addArray(fieldName,
                        RelationalArrayFacade.newBuilder().addStruct(RelationalStructFacade.newBuilder().addInt("nested", 5).build()).build())),
                Named.of("addInt", (builder, fieldName) -> builder.addInt(fieldName, 6)));
    }

    @FunctionalInterface
    interface FieldAdder {
        void add(RelationalStructBuilder builder, String fieldName) throws SQLException;
    }
}
