/*
 * SchemaTemplateSerDeTests.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2025 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.recordlayer.metadata;

import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordStoreState;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.RecordTypeBuilder;
import com.apple.foundationdb.record.metadata.UnnestedRecordType;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.IndexMaintainerFactoryRegistryImpl;
import com.apple.foundationdb.record.query.plan.cascades.RawSqlFunction;
import com.apple.foundationdb.record.query.plan.cascades.UserDefinedFunction;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.util.ProtoUtils;
import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.ddl.NoOpQueryFactory;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.exceptions.UncheckedRelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.recordlayer.Utils;
import com.apple.foundationdb.relational.recordlayer.ddl.NoOpMetadataOperationsFactory;
import com.apple.foundationdb.relational.recordlayer.metadata.serde.RecordMetadataDeserializer;
import com.apple.foundationdb.relational.recordlayer.query.Literals;
import com.apple.foundationdb.relational.recordlayer.query.PlanContext;
import com.apple.foundationdb.relational.recordlayer.query.PlanGenerator;
import com.apple.foundationdb.relational.recordlayer.query.PlannerConfiguration;
import com.apple.foundationdb.relational.recordlayer.query.cache.NoOpMetricCollector;
import com.apple.foundationdb.relational.recordlayer.query.functions.CompiledSqlFunction;
import com.apple.foundationdb.relational.util.Assert;
import com.apple.test.BooleanSource;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.net.URI;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Contains a number of tests for serializing and deserializing {@link RecordLayerSchemaTemplate}.
 */
class SchemaTemplateSerDeTests {

    @BeforeAll
    public static void setup() {
        Utils.enableCascadesDebugger();
    }

    @Nonnull
    private static RecordLayerSchemaTemplate basicTestTemplate() {
        return RecordLayerSchemaTemplate.newBuilder().setName("TestSchemaTemplate")
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("t1")
                        .addColumn(
                                RecordLayerColumn
                                        .newBuilder()
                                        .setName("col1")
                                        .setDataType(DataType.Primitives.INTEGER.type())
                                        .build())
                        .addIndex(
                                RecordLayerIndex
                                        .newBuilder()
                                        .setName("i1")
                                        .setTableName("t1")
                                        .setIndexType(IndexTypes.VALUE)
                                        .setKeyExpression(Key.Expressions.field("col1", KeyExpression.FanType.None))
                                        .build())
                        .addIndex(
                                RecordLayerIndex
                                        .newBuilder()
                                        .setName("i2")
                                        .setTableName("t1")
                                        .setIndexType(IndexTypes.VALUE)
                                        .setKeyExpression(Key.Expressions.field("col1", KeyExpression.FanType.None))
                                        .build())
                        .addIndex(
                                RecordLayerIndex
                                        .newBuilder()
                                        .setName("i3")
                                        .setTableName("t1")
                                        .setIndexType(IndexTypes.VALUE)
                                        .setKeyExpression(Key.Expressions.field("col1", KeyExpression.FanType.None))
                                        .build())
                        .addIndex(
                                RecordLayerIndex
                                        .newBuilder()
                                        .setName("i4")
                                        .setTableName("t1")
                                        .setIndexType(IndexTypes.VALUE)
                                        .setKeyExpression(Key.Expressions.field("col1", KeyExpression.FanType.None))
                                        .build())
                        .build())
                .build();
    }

    private static RecordLayerSchemaTemplate getTestRecordLayerSchemaTemplate(@Nonnull Map<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>> template) {
        final var builder = RecordLayerSchemaTemplate.newBuilder().setName("TestSchemaTemplate");
        for (var entry : template.entrySet()) {
            final var tableBuilder = RecordLayerTable.newBuilder(false)
                    .setName(entry.getKey())
                    .addColumn(RecordLayerColumn.newBuilder()
                            .setName(entry.getKey() + "_C")
                            .setDataType(DataType.Primitives.STRING.type())
                            .build());
            for (var generation : entry.getValue()) {
                tableBuilder.addGeneration(generation.getLeft(), generation.getRight());
            }
            builder.addTable(tableBuilder.build());
        }
        return builder.build();
    }

    @Test
    void testGoodSchemaTemplate() {
        var testcase = new HashMap<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>>();
        testcase.put("T1", List.of());
        testcase.put("T2", List.of());

        var template = getTestRecordLayerSchemaTemplate(testcase);
        var recordMetadataProto = template.toRecordMetadata().toProto();

        final var maybeUnionDesc = recordMetadataProto.getRecords().getMessageTypeList().stream()
                .filter(m -> "RecordTypeUnion".equals(m.getName()))
                .findFirst();
        Assertions.assertTrue(maybeUnionDesc.isPresent());
        final var unionDesc = maybeUnionDesc.get();

        // Check if all tables are part of union descriptor.
        final var expectedTableNameSet = Set.of("T1", "T2");
        Assertions.assertTrue(unionDesc.getFieldList().stream().allMatch(e -> expectedTableNameSet.contains(e.getTypeName())));

        // Check if the number of fields in union descriptor are equal to the tables in the template.
        final var expectedNumUnionFields = testcase.size();
        Assertions.assertEquals(expectedNumUnionFields, unionDesc.getFieldList().size());

        // Check if field numbers are assigned sequentially from [1, n]
        final var actualFieldNumbers = new HashSet<>();
        unionDesc.getFieldList().forEach(e -> actualFieldNumbers.add(e.getNumber()));
        for (var fieldNumber = 1; fieldNumber <= expectedNumUnionFields; fieldNumber++) {
            Assertions.assertTrue(actualFieldNumbers.contains(fieldNumber));
        }
    }

    /**
     * Stored tables get their record type keys in table order, and adding an index has always moved its table last, so
     * the same definitions keep getting the same keys.
     */
    @Test
    void addIndexOnStoredTableMovesItLast() {
        final var tableA = tableWithId("A", "x", DataType.Primitives.LONG.type());
        final var tableB = tableWithId("B", "x", DataType.Primitives.LONG.type());
        final var template = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .addTable(tableA)
                .addTable(tableB)
                .addIndex(valueIndex("A", "a_idx", Key.Expressions.field("id")))
                .build();

        final var tables = List.copyOf(template.getTables());
        Assertions.assertEquals(List.of("B", "A"), tables.stream().map(RecordLayerTable::getName).collect(Collectors.toList()));
        final var metaData = template.toRecordMetadata();
        Assertions.assertEquals(List.of(0L, 1L), tables.stream()
                .map(table -> ((Number)metaData.getRecordType(table.getType().getStorageName()).getRecordTypeKey()).longValue())
                .collect(Collectors.toList()));
    }

    @ParameterizedTest(name = "testEnableLongRows[enableLongRows-{0}]")
    @ValueSource(booleans = {false, true})
    void testEnableLongRows(boolean enableLongRows) {
        RecordLayerSchemaTemplate schemaTemplate = basicTestTemplate().toBuilder()
                .setVersion(42)
                .setEnableLongRows(enableLongRows)
                .build();
        Assertions.assertEquals(enableLongRows, schemaTemplate.isEnableLongRows());

        // Validate the schema template option is included in the final meta-data
        RecordMetaData metaData = schemaTemplate.toRecordMetadata();
        Assertions.assertEquals(enableLongRows, metaData.isSplitLongRecords());

        // Validate that when wrapping a met
        RecordLayerSchemaTemplate wrappedMetaData = RecordLayerSchemaTemplate.fromRecordMetadata(metaData, schemaTemplate.getName(), schemaTemplate.getVersion());
        Assertions.assertEquals(enableLongRows, wrappedMetaData.isEnableLongRows());
        Assertions.assertEquals(schemaTemplate.getVersion(), wrappedMetaData.getVersion());
    }

    @ParameterizedTest(name = "testStoreRowVersions[storeRowVersions-{0}]")
    @ValueSource(booleans = {false, true})
    void testStoreRowVersions(boolean storeRowVersions) {
        RecordLayerSchemaTemplate schemaTemplate = basicTestTemplate().toBuilder()
                .setVersion(42)
                .setStoreRowVersions(storeRowVersions)
                .build();
        Assertions.assertEquals(storeRowVersions, schemaTemplate.isStoreRowVersions());
        Assertions.assertEquals(storeRowVersions, schemaTemplate.toRecordMetadata().isStoreRecordVersions());

        RecordMetaData metaData = schemaTemplate.toRecordMetadata();
        RecordLayerSchemaTemplate wrappedMetaData = RecordLayerSchemaTemplate.fromRecordMetadata(metaData, schemaTemplate.getName(), schemaTemplate.getVersion());
        Assertions.assertEquals(storeRowVersions, wrappedMetaData.isStoreRowVersions());
        Assertions.assertEquals(schemaTemplate.getVersion(), wrappedMetaData.getVersion());
    }

    @Test
    void testGoodSchemaTemplateWithGenerations() {
        final var fieldOptions1 = DescriptorProtos.FieldOptions.newBuilder().setDeprecated(true).build();
        final var fieldOptions2 = DescriptorProtos.FieldOptions.newBuilder().setDeprecated(false).build();
        var testcase = new HashMap<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>>();
        testcase.put("T1", List.of(NonnullPair.of(1, fieldOptions1), NonnullPair.of(2, fieldOptions2)));
        testcase.put("T2", List.of(NonnullPair.of(3, fieldOptions2), NonnullPair.of(4, fieldOptions1)));

        var template = getTestRecordLayerSchemaTemplate(testcase);
        var recordMetadataProto = template.toRecordMetadata().toProto();

        final var maybeUnionDesc = recordMetadataProto.getRecords().getMessageTypeList().stream()
                .filter(m -> "RecordTypeUnion".equals(m.getName()))
                .findFirst();
        Assertions.assertTrue(maybeUnionDesc.isPresent());
        final var unionDesc = maybeUnionDesc.get();

        // Check if the number of fields in union descriptor are equal to total number of generations across all tables.
        final var expectedUnionFields = testcase.values().stream().mapToInt(List::size).sum();
        Assertions.assertEquals(expectedUnionFields, unionDesc.getFieldList().size());

        // Check if all generations are present in union descriptor
        for (final var unionField : unionDesc.getFieldList()) {
            final var typeName = unionField.getTypeName();
            Assertions.assertTrue(testcase.containsKey(typeName));
            final var expectedGenerations = testcase.get(typeName);
            Assertions.assertTrue(expectedGenerations.contains(NonnullPair.of(unionField.getNumber(), unionField.getOptions())));
        }
    }

    @Test
    void readableIndexBitsetWorksCorrectly() throws RelationalException {
        final var template = basicTestTemplate();
        // we have table "t1" with four indexes "i1, i2, i3, i4".
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00000001}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i1"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00000010}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i2"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00000100}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i3"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00001000}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i4"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00000110}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i2", "i3"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00000110}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i3", "i2"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00000101}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i1", "i3"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00001110}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i4", "i2", "i3"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00001110}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i2", "i4", "i3"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00001110}), template.getIndexEntriesAsBitset(Optional.of(Set.of("i2", "i3", "i4"))));
        Assertions.assertEquals(BitSet.valueOf(new long[]{0b00001111}), template.getIndexEntriesAsBitset(Optional.empty()));
    }

    @Nonnull
    static Stream<Arguments> badSchemaTemplateGenerationsTestcaseProvider() {
        final var fieldOptions1 = DescriptorProtos.FieldOptions.newBuilder().setDeprecated(true).build();
        final var fieldOptions2 = DescriptorProtos.FieldOptions.newBuilder().setDeprecated(false).build();

        // SchemaTemplate with field number 0
        var testcase1 = new TreeMap<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>>();
        testcase1.put("T1", List.of(NonnullPair.of(0, fieldOptions1), NonnullPair.of(2, fieldOptions2)));
        // SchemaTemplate with duplicated field number
        var testcase2 = new TreeMap<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>>();
        testcase2.put("T1", List.of(NonnullPair.of(1, fieldOptions1), NonnullPair.of(1, fieldOptions2)));
        // SchemaTemplate with duplicated fieldOptions
        var testcase3 = new TreeMap<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>>();
        testcase3.put("T1", List.of(NonnullPair.of(1, fieldOptions2), NonnullPair.of(2, fieldOptions2)));
        // SchemaTemplate with duplicated field numbers across tables
        var testcase4 = new TreeMap<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>>();
        testcase4.put("T1", List.of(NonnullPair.of(1, fieldOptions2), NonnullPair.of(2, fieldOptions1)));
        testcase4.put("T2", List.of(NonnullPair.of(2, fieldOptions2), NonnullPair.of(3, fieldOptions1)));

        return Stream.of(
                Arguments.of(testcase1, UncheckedRelationalException.class, "Field numbers must be positive integers"),
                Arguments.of(testcase2, UncheckedRelationalException.class, "Duplicate field number 1 for generation of Table T1"),
                Arguments.of(testcase3, UncheckedRelationalException.class, "Duplicated options for different generations of Table T1"),
                Arguments.of(testcase4, UncheckedRelationalException.class, "Field number 2 has already been used")
        );
    }

    @ParameterizedTest
    @MethodSource("badSchemaTemplateGenerationsTestcaseProvider")
    void testBadSchemaTemplateGenerations(Map<String, List<NonnullPair<Integer, DescriptorProtos.FieldOptions>>> testcase,
                                                 Class<? extends Exception> exceptionClass, String message) {
        final var thrown = Assertions.assertThrows(exceptionClass, () -> {
            final var schemaTemplate = getTestRecordLayerSchemaTemplate(testcase);
            schemaTemplate.toRecordMetadata();
        });
        MatcherAssert.assertThat(thrown.getMessage(), Matchers.containsString(message));
    }

    @Test
    void deserializationAuxiliaryTypesPreservesNamesCorrectly() {
        final var subtype = DataType.StructType.from(
                "Subtype",
                List.of(DataType.StructType.Field.from("field1", DataType.ArrayType.from(DataType.Primitives.INTEGER.type(), false), 1)),
                true);
        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addAuxiliaryType(subtype)
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(subtype)
                                        .build())
                                .build())
                .build();
        final var proto = sampleRecordSchemaTemplate.toRecordMetadata();
        final var deserializedSchemaTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(proto, "TestSchemaTemplate", 42);
        final var deserializedTableType = deserializedSchemaTemplate.findTableByName("T1");
        Assertions.assertTrue(deserializedTableType.isPresent());
        final var column = deserializedTableType.get().getColumns().stream().findFirst();
        Assertions.assertTrue(column.isPresent());
        final var auxiliaryType = deserializedSchemaTemplate.findTypeByName(subtype.getName());
        Assertions.assertTrue(auxiliaryType.isPresent());
        Assertions.assertEquals(subtype, auxiliaryType.get());
        Assertions.assertEquals(subtype, column.get().getDataType());
    }

    @Test
    void deserializationAllAuxiliaryTypesArePreservedCorrectly() {
        final var subtype = DataType.StructType.from(
                "Subtype",
                List.of(DataType.StructType.Field.from("field1", DataType.ArrayType.from(DataType.Primitives.INTEGER.type(), false), 1)),
                true);
        final var subtype1 = DataType.StructType.from(
                "Subtype1",
                List.of(DataType.StructType.Field.from("field1", DataType.ArrayType.from(DataType.Primitives.INTEGER.type(), true), 1)),
                true);
        final var subtype2 = DataType.StructType.from(
                "Subtype2",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type().withNullable(true), 1)),
                true);
        final var subtype3 = DataType.EnumType.from(
                "Subtype3",
                List.of(
                        DataType.EnumType.EnumValue.of("Red", 1),
                        DataType.EnumType.EnumValue.of("Green", 2)),
                true);
        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addAuxiliaryType(subtype)
                .addAuxiliaryType(subtype1)
                .addAuxiliaryType(subtype2)
                .addAuxiliaryType(subtype3)
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(subtype2)
                                        .build())
                                .build())
                .build();
        final var proto = sampleRecordSchemaTemplate.toRecordMetadata();
        final var deserializedSchemaTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(proto, "TestSchemaTemplate", 42);
        final var deserializedTableType = deserializedSchemaTemplate.findTableByName("T1");
        Assertions.assertTrue(deserializedTableType.isPresent());
        final var deserializedAuxiliaryTypes = deserializedSchemaTemplate.getAuxiliaryTypeSuppliers();
        for (final var auxiliaryType : sampleRecordSchemaTemplate.getAuxiliaryTypeSuppliers().entrySet()) {
            Assertions.assertEquals(deserializedAuxiliaryTypes.get(auxiliaryType.getKey()).get(), auxiliaryType.getValue().get());
        }
    }

    @Test
    void auxiliaryTypesSuppliersAreOnlyEvaluatedWhenNeeded() {
        final var exceptionMessage = "this should not be called";
        final Supplier<DataType.Named> subtypeSupplier = () -> {
            throw new RuntimeException(exceptionMessage);
        };
        final var subtype2 = DataType.StructType.from(
                "Subtype2",
                List.of(DataType.StructType.Field.from("field1", DataType.ArrayType.from(DataType.Primitives.INTEGER.type(), false), 1)),
                true);

        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addResolvedAuxiliaryTypeSupplier("Subtype", subtypeSupplier)
                .addAuxiliaryType(subtype2)
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(DataType.UnresolvedType.of(subtype2.getName(), true))
                                        .build())
                                .build())
                .build();

        final DataType.StructType t1 = DataType.StructType.from(
                "T1",
                List.of(DataType.StructType.Field.from("COL1", DataType.UnresolvedType.of(subtype2.getName(), true), 1)),
                true
        );
        checkTypesAllResolved(List.of(subtype2), List.of(t1), sampleRecordSchemaTemplate);

        Assertions.assertThrows(RuntimeException.class,
                () -> sampleRecordSchemaTemplate.findTypeByName("Subtype"),
                exceptionMessage);
        Assertions.assertThrows(RuntimeException.class,
                sampleRecordSchemaTemplate::toRecordMetadata,
                exceptionMessage);
        Assertions.assertDoesNotThrow(() -> sampleRecordSchemaTemplate.findTypeByName("Subtype2"));
    }

    @Test
    void auxiliaryTypeSuppliersAreOnlyInvokedOnce() {
        final AtomicInteger childTypeCalledCount = new AtomicInteger();
        final DataType.StructType childType = DataType.StructType.from(
                "ChildType",
                List.of(
                        DataType.StructType.Field.from("a", DataType.Primitives.NULLABLE_LONG.type(), 1),
                        DataType.StructType.Field.from("b", DataType.Primitives.NULLABLE_STRING.type(), 2)),
                true
        );
        final Supplier<DataType.Named> childTypeSupplier = () -> {
            childTypeCalledCount.incrementAndGet();
            return childType;
        };

        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addResolvedAuxiliaryTypeSupplier("ChildType", childTypeSupplier)
                // Add two types, each of which have a field of type ChildType
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(DataType.UnresolvedType.of("ChildType", true))
                                        .build())
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL2")
                                        .setDataType(DataType.UnresolvedType.of("ChildType", true))
                                        .build())
                                .build())
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T2")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(DataType.UnresolvedType.of("ChildType", false))
                                        .build())
                                .build())
                .build();

        Assertions.assertEquals(1, childTypeCalledCount.get());

        final DataType.StructType t1 = DataType.StructType.from(
                "T1",
                List.of(
                        DataType.StructType.Field.from("COL1", DataType.UnresolvedType.of(childType.getName(), true), 1),
                        DataType.StructType.Field.from("COL2", DataType.UnresolvedType.of(childType.getName(), true), 2)
                ),
                true
        );
        final DataType.StructType t2 = DataType.StructType.from(
                "T2",
                List.of(DataType.StructType.Field.from("COL1", DataType.UnresolvedType.of(childType.getName(), false), 1)),
                true
        );
        checkTypesAllResolved(List.of(childType), List.of(t1, t2), sampleRecordSchemaTemplate);
    }

    @Test
    void serializedAndDeserializedTypesAreResolvedCorrectly() {
        final DataType.StructType subtype = DataType.StructType.from(
                "Subtype",
                List.of(DataType.StructType.Field.from("field1", DataType.ArrayType.from(DataType.Primitives.INTEGER.type(), true), 1)),
                true);
        final Supplier<DataType.Named> subtypeSupplier = () -> subtype;
        final var subtype2 = DataType.StructType.from(
                "Subtype2",
                List.of(DataType.StructType.Field.from("field1", DataType.ArrayType.from(DataType.Primitives.INTEGER.type(), false), 1)),
                true);
        final var subtype3 = DataType.StructType.from(
                "Subtype3",
                List.of(DataType.StructType.Field.from("field1", DataType.UnresolvedType.of(subtype.getName(), true), 1)),
                true);

        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addResolvedAuxiliaryTypeSupplier("Subtype", subtypeSupplier)
                .addAuxiliaryType(subtype2)
                .addAuxiliaryType(subtype3)
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(DataType.UnresolvedType.of(subtype.getName(), true))
                                        .build())
                                .build())
                .build();
        final DataType.StructType t1 = DataType.StructType.from(
                "T1",
                List.of(DataType.StructType.Field.from("COL1", DataType.UnresolvedType.of(subtype.getName(), true), 1)),
                true
        );
        checkTypesAllResolved(List.of(subtype, subtype2), List.of(subtype3, t1), sampleRecordSchemaTemplate);

        final var proto = sampleRecordSchemaTemplate.toRecordMetadata();
        final var deserializedSchemaTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(proto, "TestSchemaTemplate", 42);
        checkTypesAllResolved(List.of(subtype, subtype2), List.of(subtype3, t1), deserializedSchemaTemplate);
    }

    @Test
    void deserializationTranslatesUserDefinedNameCorrectly() {
        final var recordsDescriptor = createEscapedRecordTypesDescriptor();
        final var metaDataBuilder = RecordMetaData.newBuilder();
        metaDataBuilder.setRecords(recordsDescriptor);
        RecordTypeBuilder typeBuilder = metaDataBuilder.getRecordType("Foo__0Bar__1Baz__2End");
        final var primaryKey = Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id"));
        typeBuilder.setPrimaryKey(primaryKey);
        typeBuilder.setRecordTypeKey(1L);
        metaDataBuilder.addIndex(typeBuilder, new Index("Foo__Bar$Baz.End$$a__b$c.d", "a__0b__1c__2d"));
        final RecordMetaData metaData = metaDataBuilder.build();
        final var actualSchemaTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(metaData, "TestSchemaTemplate", metaData.getVersion());

        // the RecordLayerSchemaTemplate deserializer translates proto fields to user-defined names.
        final var expectedTableName = "Foo__Bar$Baz.End";
        Assertions.assertEquals(1, actualSchemaTemplate.getTables().size());
        final var tableMaybe = actualSchemaTemplate.findTableByName(expectedTableName);
        Assertions.assertTrue(tableMaybe.isPresent());
        final var actualTable = tableMaybe.get();
        final var actualRecordTable = Assertions.assertInstanceOf(RecordLayerTable.class, actualTable);
        Assertions.assertEquals("Foo__0Bar__1Baz__2End", actualRecordTable.getType().getStorageName());

        final var expectedTable = RecordLayerTable.newBuilder(false)
                .setName(expectedTableName)
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("id")
                        .setDataType(DataType.Primitives.NULLABLE_LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("a__b$c.d")
                        .setDataType(DataType.Primitives.NULLABLE_LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("otherField")
                        .setDataType(DataType.Primitives.NULLABLE_STRING.type())
                        .build())
                .setPrimaryKey(primaryKey)
                .build();
        Assertions.assertEquals(expectedTable.getName(), actualRecordTable.getName());
        Assertions.assertEquals(expectedTable.getColumns(), actualRecordTable.getColumns());
        Assertions.assertEquals(expectedTable.getPrimaryKey(), actualRecordTable.getPrimaryKey());

        final var expectedSubtype = DataType.StructType.from(
                "Sub__Type$1",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.LONG.type().withNullable(true), 1)),
                true);
        final var subtype1Maybe = actualSchemaTemplate.findTypeByName(recordsDescriptor.getPackage() + "." + expectedSubtype.getName());
        Assertions.assertTrue(subtype1Maybe.isPresent());
        Assertions.assertEquals(expectedSubtype, subtype1Maybe.get());

        final var actualIndexes = actualTable.getIndexes();
        Assertions.assertEquals(1, actualIndexes.size(), () -> "actual indexes: " + actualIndexes + " should have size 1");
        final var actualIndex = Iterables.getOnlyElement(actualIndexes);
        Assertions.assertEquals("Foo__Bar$Baz.End$$a__b$c.d", actualIndex.getName());
        Assertions.assertEquals(expectedTableName, actualIndex.getTableName());
        Assertions.assertInstanceOf(RecordLayerIndex.class, actualIndex);
        final var actualRecordLayerIndex = (RecordLayerIndex) actualIndex;
        Assertions.assertEquals(Key.Expressions.field("a__0b__1c__2d"), actualRecordLayerIndex.getKeyExpression());
        Assertions.assertEquals("Foo__0Bar__1Baz__2End", actualRecordLayerIndex.getTableStorageName());
    }

    @Test
    void deserializeTemplateWithMalformedNamesCorrectly() {
        final var metaDataBuilder = RecordMetaData.newBuilder();
        metaDataBuilder.setRecords(createRecordTypesDescriptorWithMalformedEscaping());
        RecordTypeBuilder typeBuilder = metaDataBuilder.getRecordType("_Foo__Bar__1Baz");
        final var primaryKey = Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id"));
        typeBuilder.setPrimaryKey(primaryKey);
        typeBuilder.setRecordTypeKey(1L);
        metaDataBuilder.addIndex(typeBuilder, new Index("_Foo__Bar__1Baz$a__b$c.d", "a__b__1c__2d"));
        final RecordMetaData metaData = metaDataBuilder.build();
        final var actualSchemaTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(metaData, "TestSchemaTemplate", metaData.getVersion());

        // the RecordLayerSchemaTemplate deserializer translates proto fields to user-defined names as best it can.
        // Note that if we went back the other way, the table name we'd have gotten back would have a type name of
        // "Foo__0Bar__1Baz"
        final var expectedTableName = "_Foo__Bar$Baz";
        Assertions.assertEquals(1, actualSchemaTemplate.getTables().size());
        final var tableMaybe = actualSchemaTemplate.findTableByName(expectedTableName);
        Assertions.assertTrue(tableMaybe.isPresent());
        final var actualTable = tableMaybe.get();
        final var actualRecordTable = Assertions.assertInstanceOf(RecordLayerTable.class, actualTable);
        Assertions.assertEquals("_Foo__Bar__1Baz", actualRecordTable.getType().getStorageName());

        final var expectedTable = RecordLayerTable.newBuilder(false)
                .setName(expectedTableName)
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("id")
                        .setDataType(DataType.Primitives.NULLABLE_LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("a__b$c.d")
                        .setDataType(DataType.Primitives.NULLABLE_LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("otherField")
                        .setDataType(DataType.Primitives.NULLABLE_STRING.type())
                        .build())
                .setPrimaryKey(primaryKey)
                .build();
        Assertions.assertEquals(expectedTable.getName(), actualRecordTable.getName());
        Assertions.assertEquals(expectedTable.getColumns(), actualRecordTable.getColumns());
        Assertions.assertEquals(expectedTable.getPrimaryKey(), actualRecordTable.getPrimaryKey());

        final var actualIndexes = actualTable.getIndexes();
        Assertions.assertEquals(1, actualIndexes.size(), () -> "actual indexes: " + actualIndexes + " should have size 1");
        final var actualIndex = Iterables.getOnlyElement(actualIndexes);
        Assertions.assertEquals("_Foo__Bar__1Baz$a__b$c.d", actualIndex.getName());
        Assertions.assertEquals(expectedTableName, actualIndex.getTableName());
        Assertions.assertInstanceOf(RecordLayerIndex.class, actualIndex);
        final var actualRecordLayerIndex = (RecordLayerIndex) actualIndex;
        Assertions.assertEquals(Key.Expressions.field("a__b__1c__2d"), actualRecordLayerIndex.getKeyExpression());
        Assertions.assertEquals("_Foo__Bar__1Baz", actualRecordLayerIndex.getTableStorageName());
    }

    @Test
    void deserializeTemplateWithAuxiliaryTypes() {
        final var metaDataBuilder = RecordMetaData.newBuilder();
        final var recordsDescriptor = createRecordTypesDescriptorWithAuxiliaryTypes();
        metaDataBuilder.setRecords(recordsDescriptor);
        RecordTypeBuilder typeBuilder = metaDataBuilder.getRecordType("T1");
        final var primaryKey = Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id"));
        typeBuilder.setPrimaryKey(primaryKey);
        typeBuilder.setRecordTypeKey(1L);
        final var expectedSubtype1 = DataType.StructType.from(
                "Subtype1",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.LONG.type().withNullable(true), 1)),
                true);
        final var expectedSubtype2 = DataType.StructType.from(
                "Subtype2",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.LONG.type().withNullable(true), 1)),
                true);
        final var expectedSuitEnum = DataType.EnumType.from(
                "Suit",
                List.of(DataType.EnumType.EnumValue.of("UNSET", 0), DataType.EnumType.EnumValue.of("SPADES", 1), DataType.EnumType.EnumValue.of("HEARTS", 2), DataType.EnumType.EnumValue.of("CLUBS", 3), DataType.EnumType.EnumValue.of("DIAMONDS", 4)),
                true);
        final var expectedTable = RecordLayerTable.newBuilder(false)
                .setName("T1")
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("id")
                        .setDataType(DataType.Primitives.NULLABLE_LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("field1")
                        .setDataType(expectedSubtype1)
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("field2")
                        .setDataType(DataType.Primitives.NULLABLE_STRING.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("field3")
                        .setDataType(expectedSuitEnum)
                        .build())
                .setPrimaryKey(primaryKey)
                .build();

        final RecordMetaData metaData = metaDataBuilder.build();
        final var actualSchemaTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(
                metaData,
                "TestSchemaTemplate",
                metaData.getVersion());

        final var tableMaybe = actualSchemaTemplate.findTableByName("T1");
        Assertions.assertTrue(tableMaybe.isPresent());
        final var actualTable = tableMaybe.get();
        final var actualRecordTable = Assertions.assertInstanceOf(RecordLayerTable.class, actualTable);
        Assertions.assertEquals(expectedTable.getName(), actualRecordTable.getName());
        Assertions.assertEquals(expectedTable.getColumns(), actualRecordTable.getColumns());
        Assertions.assertEquals(expectedTable.getPrimaryKey(), actualRecordTable.getPrimaryKey());

        final var subtype1Maybe = actualSchemaTemplate.findTypeByName(recordsDescriptor.getPackage() + ".Subtype1");
        Assertions.assertTrue(subtype1Maybe.isPresent());
        Assertions.assertEquals(expectedSubtype1, subtype1Maybe.get());

        final var subtype2Maybe = actualSchemaTemplate.findTypeByName(recordsDescriptor.getPackage() + ".Subtype2");
        Assertions.assertTrue(subtype2Maybe.isPresent());
        Assertions.assertEquals(expectedSubtype2, subtype2Maybe.get());

        final var suitEnumMaybe = actualSchemaTemplate.findTypeByName(recordsDescriptor.getPackage() + ".Suit");
        Assertions.assertTrue(suitEnumMaybe.isPresent());
        Assertions.assertEquals(expectedSuitEnum, suitEnumMaybe.get());

        final var nullableArrayTypeMaybe = actualSchemaTemplate.findTypeByName(recordsDescriptor.getPackage() + ".NullableArrayType");
        Assertions.assertFalse(nullableArrayTypeMaybe.isPresent());
    }

    @Test
    void resolveComplicatedGraph() {
        // Create a multi-layer graph of types that need to be resolved. It still forms a DAG.

        // CREATE TYPE c1 AS STRUCT (field1 bigint not null, field2 string)
        final DataType.StructType c1 = DataType.StructType.from(
                "c1",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.LONG.type(), 1), DataType.StructType.Field.from("field2", DataType.Primitives.NULLABLE_STRING.type(), 2)),
                true
        );
        // CREATE TYPE c2 AS STRUCT (field1 bigint, field2 string not null)
        final DataType.StructType c2 = DataType.StructType.from(
                "c2",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.NULLABLE_LONG.type(), 1), DataType.StructType.Field.from("field2", DataType.Primitives.STRING.type(), 2)),
                true
        );
        // CREATE TYPE e1 AS ENUM (A, B, C, D)
        final DataType.EnumType e1 = DataType.EnumType.from(
                "e1",
                List.of(DataType.EnumType.EnumValue.of("A", 0), DataType.EnumType.EnumValue.of("B", 1), DataType.EnumType.EnumValue.of("C", 2), DataType.EnumType.EnumValue.of("D", 3)),
                true
        );

        // CREATE TYPE c3 AS STRUCT (field1 c1, field2 c2 not null, field3 e1)
        final DataType.StructType c3 = DataType.StructType.from(
                "c3",
                List.of(
                        DataType.StructType.Field.from("field1", DataType.UnresolvedType.of(c1.getName(), true), 1),
                        DataType.StructType.Field.from("field2", DataType.UnresolvedType.of(c2.getName(), false), 2),
                        DataType.StructType.Field.from("field3", DataType.UnresolvedType.of(e1.getName(), true), 3)
                ),
                true
        );
        // CREATE TYPE c4 AS STRUCT (field1 c1 not null, field2 c2, field3 e1 not null)
        final DataType.StructType c4 = DataType.StructType.from(
                "c4",
                List.of(
                        DataType.StructType.Field.from("field1", DataType.UnresolvedType.of(c1.getName(), false), 1),
                        DataType.StructType.Field.from("field2", DataType.UnresolvedType.of(c2.getName(), true), 2),
                        DataType.StructType.Field.from("field3", DataType.UnresolvedType.of(e1.getName(), false), 3)
                ),
                true
        );

        // Resolve the types during schema template building
        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addAuxiliaryType(c1)
                .addAuxiliaryType(c2)
                .addAuxiliaryType(c3)
                .addAuxiliaryType(c4)
                .addAuxiliaryType(e1)
                // CREATE TABLE t1 (id bigint, field1 c3 not null, field2 c4, field3 e1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("t1")
                        .addColumn(RecordLayerColumn.newBuilder().setName("id").setDataType(DataType.Primitives.NULLABLE_LONG.type()).build())
                        .addColumn(RecordLayerColumn.newBuilder().setName("field1").setDataType(DataType.UnresolvedType.of(c3.getName(), false)).build())
                        .addColumn(RecordLayerColumn.newBuilder().setName("field2").setDataType(DataType.UnresolvedType.of(c4.getName(), true)).build())
                        .addColumn(RecordLayerColumn.newBuilder().setName("field3").setDataType(DataType.UnresolvedType.of(e1.getName(), true)).build())
                        .setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")))
                        .build())
                // CREATE TABLE t2 (id bigint, field1 c3, field2 c4 not null, field3 e1 not null)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("t2")
                        .addColumn(RecordLayerColumn.newBuilder().setName("id").setDataType(DataType.Primitives.NULLABLE_LONG.type()).build())
                        .addColumn(RecordLayerColumn.newBuilder().setName("field1").setDataType(DataType.UnresolvedType.of(c3.getName(), true)).build())
                        .addColumn(RecordLayerColumn.newBuilder().setName("field2").setDataType(DataType.UnresolvedType.of(c4.getName(), false)).build())
                        .addColumn(RecordLayerColumn.newBuilder().setName("field3").setDataType(DataType.UnresolvedType.of(e1.getName(), false)).build())
                        .setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")))
                        .build())
                .build();

        final DataType.StructType t1 = DataType.StructType.from(
                "t1",
                List.of(
                        DataType.StructType.Field.from("id", DataType.Primitives.NULLABLE_LONG.type(), 1),
                        DataType.StructType.Field.from("field1", DataType.UnresolvedType.of(c3.getName(), false), 2),
                        DataType.StructType.Field.from("field2", DataType.UnresolvedType.of(c4.getName(), true), 3),
                        DataType.StructType.Field.from("field3", DataType.UnresolvedType.of(e1.getName(), true), 4)
                ),
                true
        );
        final DataType.StructType t2 = DataType.StructType.from(
                "t2",
                List.of(
                        DataType.StructType.Field.from("id", DataType.Primitives.NULLABLE_LONG.type(), 1),
                        DataType.StructType.Field.from("field1", DataType.UnresolvedType.of(c3.getName(), true), 2),
                        DataType.StructType.Field.from("field2", DataType.UnresolvedType.of(c4.getName(), false), 3),
                        DataType.StructType.Field.from("field3", DataType.UnresolvedType.of(e1.getName(), false), 4)
                ),
                true
        );
        checkTypesAllResolved(List.of(c1, c2, e1), List.of(c3, c4, t1, t2), sampleRecordSchemaTemplate);
    }

    /**
     * Validate that all the unresolved types are resolved in the schema template. For this to work, the {@code unresolvedTypes}
     * list must already be in a topologically sorted order. This will validate that each one has been resolved
     * in the schema template by making sure their fields are all pointing to the correct type with appropriate
     * nullability.
     *
     * @param baseTypes the base set of resolved types
     * @param unresolvedTypes the set of unresolved types that schema template construction should have led to
     * @param schemaTemplate the schema template with resolved types
     */
    private void checkTypesAllResolved(@Nonnull List<DataType> baseTypes, @Nonnull List<DataType.StructType> unresolvedTypes, @Nonnull RecordLayerSchemaTemplate schemaTemplate) {
        // Validate that the resolved types are present and have not been changed
        final Map<String, DataType> typeNameMap = new HashMap<>();
        for (DataType baseType : baseTypes) {
            if (baseType instanceof DataType.Named namedType) {
                Assertions.assertEquals(namedType, schemaTemplate.findTypeByName(namedType.getName()).get());
                typeNameMap.put(namedType.getName(), baseType);
            }
        }

        // Check that all the unresolved types have been resolved and that they are the same as the unresolved
        // type except that all unresolved fields are now substituted with the correct resolved type.
        for (DataType.StructType unresolvedType : unresolvedTypes) {
            Optional<DataType> maybeResolved = schemaTemplate.findTypeByName(unresolvedType.getName());
            Assertions.assertTrue(maybeResolved.isPresent());
            Assertions.assertInstanceOf(DataType.StructType.class, maybeResolved.get());
            DataType.StructType resolvedType = (DataType.StructType) maybeResolved.get();
            Assertions.assertEquals(unresolvedType.getFields().size(), resolvedType.getFields().size());
            Assertions.assertTrue(resolvedType.isResolved());

            for (int i = 0; i < unresolvedType.getFields().size(); i++) {
                final DataType.StructType.Field unresolvedField = unresolvedType.getFields().get(i);
                final DataType.StructType.Field resolvedField = resolvedType.getFields().get(i);
                Assertions.assertEquals(unresolvedField.getName(), resolvedField.getName());
                Assertions.assertEquals(unresolvedField.getIndex(), resolvedField.getIndex());

                final DataType unresolvedFieldType = unresolvedField.getType();
                final DataType resolvedFieldType = resolvedField.getType();
                Assertions.assertEquals(unresolvedFieldType.isNullable(), resolvedFieldType.isNullable());
                if (unresolvedFieldType.isResolved()) {
                    Assertions.assertEquals(unresolvedFieldType, resolvedFieldType);
                } else {
                    Assertions.assertInstanceOf(DataType.Named.class, unresolvedFieldType);
                    String fieldTypeName = ((DataType.Named) unresolvedFieldType).getName();
                    DataType typeFromResolvedMap = typeNameMap.get(fieldTypeName);
                    Assertions.assertNotNull(typeFromResolvedMap);
                    Assertions.assertEquals(typeFromResolvedMap.withNullable(unresolvedFieldType.isNullable()), resolvedFieldType);
                }
            }
            // Add the resolved version to the map for resolving future types
            typeNameMap.put(unresolvedType.getName(), resolvedType);
        }
    }

    @Test
    void findTableByNameWorksCorrectly() {
        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addAuxiliaryType(DataType.StructType.from(
                        "Subtype",
                        List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type(), 0)),
                        true))
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(
                                                DataType.StructType.from(
                                                        "Subtype",
                                                        List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type(), 1)),
                                                        true))
                                        .build())
                                .build())
                .build();
        final var foundTableMaybe = sampleRecordSchemaTemplate.findTableByName("T1");
        Assertions.assertTrue(foundTableMaybe.isPresent());
        Assertions.assertEquals("T1", foundTableMaybe.get().getName());
        Assertions.assertDoesNotThrow(() -> sampleRecordSchemaTemplate.findTableByName("BLA"));
        final var nonExisting = sampleRecordSchemaTemplate.findTableByName("BLA");
        Assertions.assertFalse(nonExisting.isPresent());
    }

    /** The first synthetic table, in registration order, the given function finds something in is the one it returns. */
    @Test
    void findSyntheticTableFindsFirstMatchInRegistrationOrder() {
        final var first = employeesSyntheticTable("__unnested_employees_1", "ranks");
        final var left = joinableTable("L", "x", DataType.Primitives.LONG.type());
        final var right = joinableTable("R", "y", DataType.Primitives.LONG.type());
        final var joined = joinedTable("__joined_1", List.of(constituent("a", left), constituent("b", right)),
                List.of(joinOn("a", "x", "b", "y")), List.of());
        final var second = employeesSyntheticTable("__unnested_employees_2", "scores");
        final var third = employeesSyntheticTable("__unnested_employees_3", "scores");
        final var builder = RecordLayerSchemaTemplate.newBuilder()
                .addSyntheticTable(first)
                .addSyntheticTable(joined)
                .addSyntheticTable(second)
                .addSyntheticTable(third);

        // second and third both unnest scores, and second was added first
        final var scores = arrayElementsExpression("scores", true);
        final RecordLayerSyntheticTable matching = builder.findSyntheticTable(existing ->
                existing instanceof RecordLayerUnnestedSyntheticTable unnested
                && unnested.getConstituents().get(0).getNestingExpression().equals(scores)
                ? existing : null);
        Assertions.assertSame(second, matching);
        final RecordLayerSyntheticTable anyJoined = builder.findSyntheticTable(existing ->
                existing instanceof RecordLayerJoinedSyntheticTable ? existing : null);
        Assertions.assertSame(joined, anyJoined);
        final RecordLayerSyntheticTable none = builder.findSyntheticTable(existing -> null);
        Assertions.assertNull(none);
        final RecordLayerSyntheticTable inEmptyBuilder = RecordLayerSchemaTemplate.newBuilder()
                .findSyntheticTable(existing -> existing);
        Assertions.assertNull(inEmptyBuilder);
    }

    @Test
    void sqlFunctionsAreLazilyParsed() throws Exception {
        final var peekingDeserializer = recMetadataSampleWithFunctions(
                "CREATE FUNCTION SqlFunction1(IN Q BIGINT) AS SELECT * FROM T1 WHERE COL1 < Q");
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction1"));

        final var planGenerator = peekingDeserializer.getPlanGenerator();
        var plan = planGenerator.getPlan("select * from SqlFunction1(100)");
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertNotNull(plan);

        plan = planGenerator.getPlan("select * from SqlFunction1(200)");
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertNotNull(plan);
    }

    @Test
    void nestedSqlFunctionsAreLazilyParsed() throws Exception {
        final var peekingDeserializer = recMetadataSampleWithFunctions(
                "CREATE FUNCTION SqlFunction1(IN Q BIGINT) AS SELECT * FROM T1 WHERE COL1 < Q",
                "CREATE FUNCTION SqlFunction2(IN Q BIGINT) AS SELECT * FROM SqlFunction1(100) WHERE COL1 < Q");
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction2"));

        final var planGenerator = peekingDeserializer.getPlanGenerator();
        Assertions.assertDoesNotThrow(() -> planGenerator.getPlan("select * from SqlFunction1(100)"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction2"));

        Assertions.assertDoesNotThrow(() -> planGenerator.getPlan("select * from SqlFunction2(200)"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction2"));

        Assertions.assertDoesNotThrow(() -> planGenerator.getPlan("select * from SqlFunction2(200) where COL1 < 300"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction2"));
    }

    @Test
    void onlyQueriedSqlFunctionsAreCompiled() throws Exception {
        final var peekingDeserializer = recMetadataSampleWithFunctions(
                "CREATE FUNCTION SqlFunction1(IN Q BIGINT) AS SELECT * FROM T1 WHERE COL1 < Q",
                "CREATE FUNCTION SqlFunction2(IN Q BIGINT) AS SELECT * FROM SqlFunction1(100) WHERE COL1 < Q",
                "CREATE FUNCTION SqlFunction3() AS SELECT * FROM T1");
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction2"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction3"));

        final var planGenerator = peekingDeserializer.getPlanGenerator();
        Assertions.assertDoesNotThrow(() -> planGenerator.getPlan("select * from SqlFunction1(100)"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction2"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction3"));

        planGenerator.getPlan("select * from SqlFunction2(200)");

        Assertions.assertDoesNotThrow(() -> planGenerator.getPlan("select * from SqlFunction2(200)"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction2"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction3"));

        Assertions.assertDoesNotThrow(() -> planGenerator.getPlan("select * from SqlFunction2(200) where COL1 < 300"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction2"));
        Assertions.assertTrue(peekingDeserializer.hasNoCompilationRequestsFor("SqlFunction4"));

        Assertions.assertDoesNotThrow(() -> planGenerator.getPlan("select * from SqlFunction3() where COL1 < 300"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction1"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction2"));
        Assertions.assertTrue(peekingDeserializer.hasOneCompilationRequestFor("SqlFunction3"));
    }

    @ParameterizedTest(name = "schema template builder preserving intermingledTables flag set to {0}")
    @ValueSource(booleans = {true, false})
    void schemaTemplateToBuilderPreservesIntermingledTablesFlag(boolean intermingleTables) {
        var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addAuxiliaryType(DataType.StructType.from(
                        "Subtype",
                        List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type(), 0)),
                        true))
                .setIntermingleTables(intermingleTables)
                .addTable(
                        RecordLayerTable.newBuilder(intermingleTables)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(
                                                DataType.StructType.from(
                                                        "Subtype",
                                                        List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type(), 1)),
                                                        true))
                                        .build())
                                .build())
                .build();

        // make sure the intermingleTables flag is preserved after creating the invoked routine in the builder
        // as well as in the built schema template.
        var builder = sampleRecordSchemaTemplate.toBuilder();
        Assertions.assertEquals(intermingleTables, builder.isIntermingleTables());
        sampleRecordSchemaTemplate = builder.build();
        Assertions.assertEquals(intermingleTables, sampleRecordSchemaTemplate.isIntermingleTables());

        final var funcName = "SqlFunction1";
        final var funcDescription = "CREATE FUNCTION SqlFunction1(IN Q BIGINT) AS SELECT * FROM T1 WHERE col1 < Q";
        // add temporary invoked routine.
        builder.addInvokedRoutine(RecordLayerInvokedRoutine.newBuilder()
                .setName(funcName)
                .setDescription(funcDescription)
                .setTemporary(true)
                .withUserDefinedFunctionProvider(ignored -> new CompiledFunctionStub())
                .withSerializableFunction(new RawSqlFunction(funcName, funcDescription))
                .build());

        // build the schema template
        final var newSchemaTemplate = builder.build();

        // make sure the intermingleTables flag is preserved after creating the invoked routine in the builder
        // as well as the built schema template.
        builder = newSchemaTemplate.toBuilder();
        Assertions.assertEquals(intermingleTables, builder.isIntermingleTables());
        sampleRecordSchemaTemplate = builder.build();
        Assertions.assertEquals(intermingleTables, sampleRecordSchemaTemplate.isIntermingleTables());
    }

    @Test
    void schemaTemplateToBuilderPreservesAuxiliaryTypes() {
        final var subtype = DataType.StructType.from(
                "Subtype",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type().withNullable(true), 1)),
                true);
        final var subtype1 = DataType.StructType.from(
                "Subtype1",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type().withNullable(true), 1)),
                true);
        final var subtype2 = DataType.StructType.from(
                "Subtype2",
                List.of(DataType.StructType.Field.from("field1", DataType.Primitives.INTEGER.type().withNullable(true), 1)),
                true);
        final var suitEnum = DataType.EnumType.from(
                "Suit",
                List.of(DataType.EnumType.EnumValue.of("UNSET", 0), DataType.EnumType.EnumValue.of("SPADES", 1), DataType.EnumType.EnumValue.of("HEARTS", 2), DataType.EnumType.EnumValue.of("CLUBS", 3), DataType.EnumType.EnumValue.of("DIAMONDS", 4)),
                true);
        final var sampleRecordSchemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addAuxiliaryType(subtype)
                .addAuxiliaryType(subtype1)
                .addAuxiliaryType(suitEnum)
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(subtype)
                                        .build())
                                .build())
                .build();
        final var proto = sampleRecordSchemaTemplate.toRecordMetadata();
        final var deserializedSchemaTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(proto, "TestSchemaTemplate", 42);
        final var deserializedTableType = deserializedSchemaTemplate.findTableByName("T1");
        Assertions.assertTrue(deserializedTableType.isPresent());
        final var schemaTemplateFromBuilder = deserializedSchemaTemplate.toBuilder()
                .addAuxiliaryType(subtype2)
                .build();
        for (final var expectedType : ImmutableList.of(subtype, subtype1, subtype2, suitEnum)) {
            final var actualTypeMaybe = schemaTemplateFromBuilder.findTypeByName(expectedType.getName());
            Assertions.assertTrue(actualTypeMaybe.isPresent());
            Assertions.assertEquals(expectedType, actualTypeMaybe.get());
        }
    }

    @Nonnull
    private static RecordMetadataDeserializerWithPeekingFunctionSupplier recMetadataSampleWithFunctions(@Nonnull final String... functions) {
        final var schemaTemplateBuilder = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addTable(
                        RecordLayerTable.newBuilder(false)
                                .setName("T1")
                                .addColumn(RecordLayerColumn.newBuilder()
                                        .setName("COL1")
                                        .setDataType(DataType.Primitives.INTEGER.type())
                                        .build())
                                .build());
        final var pattern = Pattern.compile("CREATE FUNCTION (\\w+)\\(");
        final var expectedFunctionMapBuilder = ImmutableMap.<String, String>builder();
        for (final var function : functions) {
            Matcher matcher = pattern.matcher(function);
            Assert.thatUnchecked(matcher.find());
            final var functionName = matcher.group(1);
            expectedFunctionMapBuilder.put(functionName, function);
        }

        final var expectedFunctionMap = expectedFunctionMapBuilder.build();
        for (final var entry : expectedFunctionMap.entrySet()) {
            final var functionName = entry.getKey();
            final var functionDescription = entry.getValue();
            schemaTemplateBuilder.addInvokedRoutine(RecordLayerInvokedRoutine.newBuilder()
                    .setName(functionName)
                    .setDescription(functionDescription)
                    .withUserDefinedFunctionProvider(igored -> new CompiledFunctionStub())
                    .withSerializableFunction(new RawSqlFunction(functionName, functionDescription))
                    .build());
        }

        final var recordMetadata = schemaTemplateBuilder.build().toRecordMetadata();
        final var invokedRoutines = recordMetadata.getUserDefinedFunctionMap();
        final var actualFunctionMap = invokedRoutines.entrySet().stream().collect(Collectors.toMap(
                Map.Entry::getKey, e -> ((RawSqlFunction)e.getValue()).getDefinition()));

        // Verify that the provided functions match the ones we just deserialized
        Assertions.assertEquals(expectedFunctionMap, actualFunctionMap);
        for (final var entry : expectedFunctionMap.entrySet()) {
            final var functionName = entry.getKey();
            final var functionDescription = entry.getValue();
            Assertions.assertTrue(invokedRoutines.containsKey(functionName));
            final var function = invokedRoutines.get(functionName);
            Assertions.assertInstanceOf(RawSqlFunction.class, function);
            final var rawSqlFunction = (RawSqlFunction)function;
            Assertions.assertEquals(functionName, rawSqlFunction.getFunctionName());
            Assertions.assertEquals(functionDescription, rawSqlFunction.getDefinition());
        }

        // let's verify now that _no_ compilation is invoked when deserializing the record metadata.
        // for that, we use a deserializer with peeking supplier to the function compilation logic.
        final var deserializerWithPeekingCompilationSupplier = new RecordMetadataDeserializerWithPeekingFunctionSupplier(recordMetadata);
        for (final var functionName : expectedFunctionMap.keySet()) {
            Assertions.assertTrue(deserializerWithPeekingCompilationSupplier.hasNoCompilationRequestsFor(functionName));
        }
        deserializerWithPeekingCompilationSupplier.getSchemaTemplate("schemaUnderTest", 42);
        for (final var functionName : expectedFunctionMap.keySet()) {
            Assertions.assertTrue(deserializerWithPeekingCompilationSupplier.hasNoCompilationRequestsFor(functionName));
        }
        return deserializerWithPeekingCompilationSupplier;
    }

    private static final class CompiledFunctionStub extends CompiledSqlFunction {
        @SuppressWarnings("DataFlowIssue") // only for test.
        CompiledFunctionStub() {
            super("something", List.of(), List.of(), List.of(),
                    Optional.empty(), null, Literals.empty());
        }
    }

    @Test
    void testViewCreationInSchemaTemplate() {
        // Create a schema template with a table and a view
        final var schemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("employees")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("salary")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("high_salary_view")
                        .setDescription("SELECT * FROM employees WHERE salary > 50000")
                        .setViewCompiler(ignored -> null)  // Stub for now, view expansion not implemented
                        .build())
                .build();

        // Verify the view was added
        Assertions.assertEquals(1, schemaTemplate.getViews().size());
        final var viewOpt = schemaTemplate.findViewByName("high_salary_view");
        Assertions.assertTrue(viewOpt.isPresent());
        Assertions.assertEquals("high_salary_view", viewOpt.get().getName());
        Assertions.assertEquals("SELECT * FROM employees WHERE salary > 50000", viewOpt.get().getDescription());
    }

    @Test
    void testMultipleViewsInSchemaTemplate() {
        // Create a schema template with multiple views
        final var schemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("employees")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("view1")
                        .setDescription("SELECT * FROM employees")
                        .setViewCompiler(ignored -> null)
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("view2")
                        .setDescription("SELECT id FROM employees")
                        .setViewCompiler(ignored -> null)
                        .build())
                .build();

        // Verify both views exist
        Assertions.assertEquals(2, schemaTemplate.getViews().size());
        Assertions.assertTrue(schemaTemplate.findViewByName("view1").isPresent());
        Assertions.assertTrue(schemaTemplate.findViewByName("view2").isPresent());
    }

    @Test
    void testReplaceViewInSchemaTemplate() {
        // Create initial schema template with a view
        final var initialTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("employees")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("test_view")
                        .setDescription("SELECT * FROM employees WHERE id > 10")
                        .setViewCompiler(ignored -> null)
                        .build())
                .build();

        // Replace the view with a new definition
        final var updatedTemplate = initialTemplate.toBuilder()
                .replaceView(RecordLayerView.newBuilder()
                        .setName("test_view")
                        .setDescription("SELECT * FROM employees WHERE id > 100")
                        .setViewCompiler(ignored -> null)
                        .build())
                .build();

        // Verify the view was replaced
        Assertions.assertEquals(1, updatedTemplate.getViews().size());
        final var viewOpt = updatedTemplate.findViewByName("test_view");
        Assertions.assertTrue(viewOpt.isPresent());
        Assertions.assertEquals("SELECT * FROM employees WHERE id > 100", viewOpt.get().getDescription());
    }

    @Test
    void testRemoveViewFromSchemaTemplate() {
        // Create schema template with a view
        final var schemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("employees")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("test_view")
                        .setDescription("SELECT * FROM employees")
                        .setViewCompiler(ignored -> null)
                        .build())
                .build();

        Assertions.assertEquals(1, schemaTemplate.getViews().size());

        // Remove the view
        final var updatedTemplate = schemaTemplate.toBuilder()
                .removeView("test_view")
                .build();

        // Verify the view was removed
        Assertions.assertEquals(0, updatedTemplate.getViews().size());
        Assertions.assertFalse(updatedTemplate.findViewByName("test_view").isPresent());
    }

    @Test
    void removeNonExistentInvokedRoutineFails() {
        final var builder = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(1);
        final var thrown = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                builder.removeInvokedRoutine("no_such_function"));
        Assertions.assertEquals(ErrorCode.UNDEFINED_FUNCTION, thrown.unwrap().getErrorCode());
    }

    /**
     * Navigates to an array's elements, the way the DDL layer does: a nullable array is stored wrapped as
     * {@code { repeated T values; }}, a non-nullable one is a plain repeated field.
     */
    @Nonnull
    private static KeyExpression arrayElementsExpression(final String arrayFieldName, final boolean nullableArray) {
        return nullableArray
                ? Key.Expressions.field(arrayFieldName)
                       .nest(Key.Expressions.field("values", KeyExpression.FanType.FanOut))
                : Key.Expressions.field(arrayFieldName, KeyExpression.FanType.FanOut);
    }

    @Nonnull
    private static KeyExpression constituentField(final String alias, final String fieldName) {
        return Key.Expressions.field(alias, KeyExpression.FanType.None).nest(fieldName);
    }

    @Nonnull
    private static DataType.StructType struct(final String name, final DataType.StructType.Field... fields) {
        return DataType.StructType.from(name, List.of(fields), false);
    }

    @Nonnull
    private static DataType.StructType.Field structField(final String name, final DataType type, final int number) {
        return DataType.StructType.Field.from(name, type, number);
    }

    /** A table with a {@code bigint id} primary key plus the one column the unnested synthetic table unnests through. */
    @Nonnull
    private static RecordLayerTable tableWithId(final String tableName, final String columnName,
                                               final DataType columnType) {
        return RecordLayerTable.newBuilder(false)
                .setName(tableName)
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("id")
                        .setDataType(DataType.Primitives.LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName(columnName)
                        .setDataType(columnType)
                        .build())
                .setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")))
                .build();
    }

    @Nonnull
    private static RecordLayerUnnestedSyntheticTable syntheticTable(
            final String syntheticName, final RecordLayerTable parentTable, final String indexName,
            final KeyExpression keyExpression,
            final RecordLayerUnnestedSyntheticTable.NestedConstituent... constituents) {
        final var syntheticType = syntheticRecord(syntheticName, parentTable.getDatatype());
        final var builder = RecordLayerUnnestedSyntheticTable.newBuilder(syntheticType)
                .setAlias("row")
                .setParentTableType(parentTable.getType());
        for (final var constituent : constituents) {
            builder.addConstituent(constituent);
        }
        return builder.addIndex(RecordLayerIndex.newBuilder()
                        .setName(indexName)
                        // both names come from the synthetic type, as the generator does it, so that they stay consistent
                        // when the declared name is not a legal protobuf identifier
                        .setTableType(syntheticType)
                        .setIndexType(IndexTypes.VALUE)
                        .setKeyExpression(keyExpression)
                        .build())
                .build();
    }

    /**
     * An unnested synthetic table over {@code employees} carrying {@code score_idx}, with one constituent {@code SQ}
     * unnesting the elements of the given array column.
     */
    @Nonnull
    private static RecordLayerUnnestedSyntheticTable employeesSyntheticTable(final String syntheticName,
                                                                             final String arrayColumnName) {
        final var scoreType = struct("score",
                structField("label", DataType.Primitives.STRING.type(), 1),
                structField("value", DataType.Primitives.LONG.type(), 2));
        final var table = tableWithId("employees", arrayColumnName, DataType.ArrayType.from(scoreType, true));
        return syntheticTable(syntheticName, table, "score_idx",
                Key.Expressions.concat(constituentField("SQ", "label"), constituentField("row", "id")),
                new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                        arrayElementsExpression(arrayColumnName, true)));
    }

    /** A value index on the table of the given name, which is also its storage name. */
    @Nonnull
    private static RecordLayerIndex valueIndex(final String tableName, final String indexName,
                                               final KeyExpression keyExpression) {
        return RecordLayerIndex.newBuilder()
                .setName(indexName)
                .setTableName(tableName)
                .setTableStorageName(tableName)
                .setIndexType(IndexTypes.VALUE)
                .setKeyExpression(keyExpression)
                .build();
    }

    /**
     * The record type of the synthetic table itself, whose first field is the parent constituent carrying the stored
     * table's type, as {@code RecordLayerUnnestedSyntheticTableGenerator} builds it. The fields for the nested
     * constituents are left off: a {@link RecordLayerUnnestedSyntheticTable.NestedConstituent} carries only an alias and
     * a nesting expression, not the element type the field would need, and nothing in this file reads the synthetic
     * type. Once it is read -- by an accessor, by {@code equals}, or by serialization -- these tests need the real
     * element types instead.
     */
    @Nonnull
    private static Type.Record syntheticRecord(final String syntheticName, final DataType.StructType parentType) {
        return (Type.Record)DataTypeUtils.toRecordLayerType(
                struct(syntheticName, structField("row", parentType, 1)));
    }

    /**
     * The joined record: one field per constituent, named by the alias the index key references it by and carrying the
     * stored table's type, as {@code RecordLayerJoinedSyntheticTableGenerator} builds it.
     */
    @Nonnull
    private static Type.Record joinedSyntheticRecord(final String syntheticName,
                                                     final List<NonnullPair<String, RecordLayerTable>> constituents) {
        final var fields = new ArrayList<DataType.StructType.Field>();
        for (final var constituent : constituents) {
            fields.add(structField(constituent.getLeft(), constituent.getRight().getDatatype(), fields.size() + 1));
        }
        return (Type.Record)DataTypeUtils.toRecordLayerType(DataType.StructType.from(syntheticName, fields, false));
    }

    @Nonnull
    private static RecordLayerSchemaTemplate templateWith(final RecordLayerTable table,
                                                          final RecordLayerUnnestedSyntheticTable syntheticTable,
                                                          final DataType.Named... auxiliaryTypes) {
        final var builder = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42);
        for (final var auxiliaryType : auxiliaryTypes) {
            builder.addAuxiliaryType(auxiliaryType);
        }
        return builder.addTable(table).addSyntheticTable(syntheticTable).build();
    }

    /** Serializes, asserting the synthetic table reaches the metadata rather than being silently dropped. */
    @Nonnull
    private static RecordMetaData serializeWithSyntheticType(final RecordLayerSchemaTemplate template,
                                                             final String syntheticName) {
        final var recordMetaData = template.toRecordMetadata();
        Assertions.assertTrue(recordMetaData.getSyntheticRecordTypes().containsKey(syntheticName),
                () -> "synthetic table missing from serialized metadata, got "
                        + recordMetaData.getSyntheticRecordTypes().keySet());
        return recordMetaData;
    }

    /** The sole non-parent constituent of a serialized synthetic table. */
    @Nonnull
    private static UnnestedRecordType.NestedConstituent serializedConstituent(final RecordMetaData recordMetaData,
                                                                             final String syntheticName) {
        final var unnestedRecordType = (UnnestedRecordType) recordMetaData.getSyntheticRecordTypes().get(syntheticName);
        return unnestedRecordType.getConstituents().stream()
                .filter(candidate -> !candidate.isParent()).findFirst().orElseThrow();
    }

    @Nonnull
    private static RecordLayerUnnestedSyntheticTable deserializeSyntheticTable(final RecordMetaData recordMetaData) {
        final var syntheticTables = RecordLayerSchemaTemplate
                .fromRecordMetadata(recordMetaData, "TestSchemaTemplate", 42)
                .getUnnestedSyntheticTables();
        Assertions.assertEquals(1, syntheticTables.size());
        return syntheticTables.stream().findFirst().orElseThrow();
    }

    /**
     * Round trips an unnested synthetic table over a struct array in both storage forms: a nullable array is stored wrapped as
     * {@code { repeated T values; }}, a non-nullable one as a plain repeated field, and the serializer picks the
     * constituent descriptor and nesting expression differently for each.
     */
    @ParameterizedTest(name = "nullableArray = {0}")
    @BooleanSource
    void testUnnestedSyntheticTableSerializationAndDeserialization(final boolean nullableArray) {
        final var syntheticName = "__unnested_employees_score_idx";
        final var scoreType = struct("score",
                structField("label", DataType.Primitives.STRING.type(), 1),
                structField("value", DataType.Primitives.LONG.type(), 2));
        final var table = tableWithId("employees", "scores", DataType.ArrayType.from(scoreType, nullableArray));
        final var keyExpression = Key.Expressions.concat(
                constituentField("SQ", "label"),
                constituentField("row", "id"),
                constituentField("SQ", "value"));
        final var originalTemplate = templateWith(table,
                syntheticTable(syntheticName, table, "score_idx", keyExpression,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                                arrayElementsExpression("scores", nullableArray))),
                scoreType);

        // The nesting expression says how to reach the array elements, and it depends on the storage form: a
        // non-nullable array is a plain repeated field, a nullable one is wrapped in a holder message.
        final var recordMetaData = serializeWithSyntheticType(originalTemplate, syntheticName);
        Assertions.assertEquals(arrayElementsExpression("scores", nullableArray),
                serializedConstituent(recordMetaData, syntheticName).getNestingExpression());

        final var deserialized = deserializeSyntheticTable(recordMetaData);
        Assertions.assertEquals(syntheticName, deserialized.getName());
        Assertions.assertEquals(Set.of("employees"), deserialized.getUnderlyingTableNames());
        Assertions.assertEquals("row", deserialized.getAlias());

        final var constituent = Iterables.getOnlyElement(deserialized.getConstituents());
        Assertions.assertEquals("SQ", constituent.getAlias());
        Assertions.assertEquals("row", constituent.getParentAlias());
        Assertions.assertEquals(arrayElementsExpression("scores", nullableArray), constituent.getNestingExpression());

        final var index = Iterables.getOnlyElement(deserialized.getIndexes());
        Assertions.assertEquals("score_idx", index.getName());
        Assertions.assertEquals(IndexTypes.VALUE, index.getIndexType());
        Assertions.assertEquals(keyExpression, KeyExpression.fromProto(index.getKeyExpression().toKeyExpression()));
        // the index has to name the table it is defined on, or nothing ties the two together once reloaded
        Assertions.assertEquals(deserialized.getName(), index.getTableName());
    }

    /**
     * Round trips a synthetic table whose declared name is not a legal protobuf identifier. The name is composed from the
     * index name, which is a user identifier, so it need not be one -- and the descriptor can only hold the escaped form.
     * Every name the deserializer hands back has to be the declared one again, including the table name the index carries,
     * which is what lets a reloaded table and its index still refer to each other.
     */
    @Test
    void testUnnestedSyntheticTableWithNonProtoCompliantNameSerializationAndDeserialization() {
        final var syntheticName = "__unnested_employees_score.idx";
        final var storageName = ProtoUtils.toProtoBufCompliantName(syntheticName);
        // the dot cannot survive into a proto identifier, so the two forms really do differ here
        Assertions.assertNotEquals(syntheticName, storageName);

        final var scoreType = struct("score",
                structField("label", DataType.Primitives.STRING.type(), 1),
                structField("value", DataType.Primitives.LONG.type(), 2));
        final var table = tableWithId("employees", "scores", DataType.ArrayType.from(scoreType, true));
        final var keyExpression = Key.Expressions.concat(
                constituentField("SQ", "label"),
                constituentField("row", "id"),
                constituentField("SQ", "value"));
        final var originalTemplate = templateWith(table,
                syntheticTable(syntheticName, table, "score.idx", keyExpression,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                                arrayElementsExpression("scores", true))),
                scoreType);

        // the descriptor is keyed by the escaped form, which is what serializeWithSyntheticType looks it up by
        final var recordMetaData = serializeWithSyntheticType(originalTemplate, storageName);

        final var deserialized = deserializeSyntheticTable(recordMetaData);
        Assertions.assertEquals(syntheticName, deserialized.getName());
        Assertions.assertEquals(storageName, deserialized.getType().getStorageName());

        final var index = Iterables.getOnlyElement(deserialized.getIndexes());
        Assertions.assertEquals("score.idx", index.getName());
        Assertions.assertEquals(syntheticName, index.getTableName());
        Assertions.assertEquals(storageName, index.getTableStorageName());
    }

    /**
     * Indexes on an unnested synthetic table are reachable through the table-index mapping, attributed to the stored table
     * they are maintained from. They were previously absent while {@code getIndexes()} listed them, so the two
     * views of the same metadata disagreed.
     */
    @Test
    void tableIndexMappingIncludesSyntheticTableIndexes() throws RelationalException {
        final var scoreType = struct("score",
                structField("label", DataType.Primitives.STRING.type(), 1),
                structField("value", DataType.Primitives.LONG.type(), 2));
        final var table = tableWithId("employees", "scores", DataType.ArrayType.from(scoreType, true));
        final var key = Key.Expressions.concat(constituentField("SQ", "label"), constituentField("row", "id"));
        final var template = templateWith(table,
                syntheticTable("__unnested_employees_score_idx", table, "score_idx", key,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                                arrayElementsExpression("scores", true))),
                scoreType);

        // Attributed to the stored table the index is maintained from, not to the synthetic table, which is not
        // itself a stored table and does not appear in getTables()/findTableByName.
        final var mapping = template.getTableIndexMapping();
        Assertions.assertEquals(Set.of("score_idx"), Set.copyOf(mapping.get("employees")));
        Assertions.assertFalse(mapping.keySet().contains("__unnested_employees_score_idx"),
                () -> "synthetic table leaked into a table-keyed mapping: " + mapping.keySet());
        Assertions.assertTrue(template.getIndexes().contains("score_idx"));
    }

    /** An index added by the name of a synthetic table is defined on it, after the indexes it already carries. */
    @Test
    void addIndexDefinesIndexOnSyntheticTable() {
        final var syntheticTable = employeesSyntheticTable("__unnested_employees_score_idx", "scores");
        final var builder = RecordLayerSchemaTemplate.newBuilder()
                .addSyntheticTable(syntheticTable)
                .addIndex(valueIndex(syntheticTable.getName(), "label_idx", constituentField("SQ", "label")));

        final Set<RecordLayerIndex> indexes = builder.findSyntheticTable(RecordLayerSyntheticTable::getIndexes);
        Assertions.assertEquals(List.of("score_idx", "label_idx"),
                indexes.stream().map(RecordLayerIndex::getName).collect(Collectors.toList()));
    }

    @Test
    void addIndexOnUnknownTableFails() {
        final var builder = RecordLayerSchemaTemplate.newBuilder();
        final var thrown = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                builder.addIndex(valueIndex("__unnested_unknown", "label_idx", Key.Expressions.field("id"))));
        Assertions.assertEquals(ErrorCode.UNDEFINED_TABLE, thrown.unwrap().getErrorCode());
    }

    /**
     * A constituent's nesting expression has to be a path of fields, since that path is what the serializer follows to
     * reach the element descriptor. Anything else describes a navigation nothing downstream can walk, and is rejected as
     * the constituent is created.
     */
    @Test
    void constituentNestingExpressionMustBeAPathOfFields() {
        final var thrown = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                        Key.Expressions.field("scores").nest(Key.Expressions.concatenateFields("a", "b"))));
        MatcherAssert.assertThat(thrown.getMessage(), Matchers.containsString("unsupported nesting expression"));
        MatcherAssert.assertThat(thrown.getMessage(), Matchers.containsString("'SQ'"));
    }

    /**
     * Aliases name the records a synthetic record is composed of, so a duplicate -- or a parent alias naming
     * nothing -- describes no well-formed type. Rejected at build time rather than left for a consumer to trip over.
     */
    @Test
    void duplicateConstituentAliasIsRejected() {
        final var innerType = struct("inner", structField("y", DataType.Primitives.STRING.type(), 1));
        final var outerType = struct("outer",
                structField("x", DataType.Primitives.STRING.type(), 1),
                structField("q", DataType.ArrayType.from(innerType, true), 2));
        final var table = tableWithId("dupes", "p", DataType.ArrayType.from(outerType, true));
        final var key = Key.Expressions.concat(constituentField("SQ", "x"), constituentField("row", "id"));
        // Rejected where the type is built, so no consumer downstream has to cope with a malformed one.
        final var thrown = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                syntheticTable("__unnested_dupes_idx", table, "dupe_idx", key,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                                arrayElementsExpression("p", true)),
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "SQ",
                                arrayElementsExpression("q", true))));
        Assertions.assertTrue(thrown.getMessage().contains("duplicate constituent alias"),
                () -> "unexpected message: " + thrown.getMessage());

        // A parent alias that names nothing is equally malformed.
        final var danglingParent = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                syntheticTable("__unnested_dupes_idx", table, "dupe_idx", key,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "nobody",
                                arrayElementsExpression("p", true))));
        Assertions.assertTrue(danglingParent.getMessage().contains("is not a known alias"),
                () -> "unexpected message: " + danglingParent.getMessage());

        // Two constituents naming each other as parent describe a cycle, not a tree. Both aliases exist, so validating
        // against the complete set would accept this; the parent has to be known when the constituent is declared.
        final var cycle = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                syntheticTable("__unnested_dupes_idx", table, "dupe_idx", key,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "INNER",
                                arrayElementsExpression("p", true)),
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("INNER", "SQ",
                                arrayElementsExpression("q", true))));
        Assertions.assertTrue(cycle.getMessage().contains("is not a known alias"),
                () -> "unexpected message: " + cycle.getMessage());

        // The same shape ordered the other way is a forward reference: legal as a set, but the record layer types each
        // constituent against its parent's descriptor, so the parent must come first.
        final var forwardReference = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                syntheticTable("__unnested_dupes_idx", table, "dupe_idx", key,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("INNER", "SQ",
                                arrayElementsExpression("q", true)),
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                                arrayElementsExpression("p", true))));
        Assertions.assertTrue(forwardReference.getMessage().contains("is not a known alias"),
                () -> "unexpected message: " + forwardReference.getMessage());
    }

    /**
     * {@code toBuilder()} routes synthetic tables and views through the collection-taking builder methods, so a
     * template must survive the round trip with both intact -- a synthetic table dropped here would take its
     * indexes with it.
     */
    @Test
    void toBuilderPreservesSyntheticTablesAndViews() {
        final var scoreType = struct("score",
                structField("label", DataType.Primitives.STRING.type(), 1),
                structField("value", DataType.Primitives.LONG.type(), 2));
        final var table = tableWithId("employees", "scores", DataType.ArrayType.from(scoreType, true));
        final var key = Key.Expressions.concat(constituentField("SQ", "label"), constituentField("row", "id"));
        final var synthetic = syntheticTable("__unnested_employees_score_idx", table, "score_idx", key,
                new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                        arrayElementsExpression("scores", true)));
        final var original = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addAuxiliaryType(scoreType)
                .addTable(table)
                .addSyntheticTable(synthetic)
                .addView(RecordLayerView.newBuilder()
                        .setName("v1")
                        .setDescription("SELECT id FROM employees")
                        .setViewCompiler(ignored -> null)
                        .build())
                .build();

        final var rebuilt = original.toBuilder().build();
        Assertions.assertEquals(original.getSyntheticTables(), rebuilt.getSyntheticTables());
        Assertions.assertEquals(1, rebuilt.getUnnestedSyntheticTables().size());
        Assertions.assertEquals(Set.of("v1"),
                rebuilt.getViews().stream().map(RecordLayerView::getName).collect(Collectors.toSet()));
        // the synthetic table's index survives too, and is still attributed to the stored table
        Assertions.assertEquals(Set.of("score_idx"),
                Set.copyOf(rebuilt.getTableIndexMapping().get("employees")));
    }

    /**
     * Synthetic tables are held in a {@code Set}, so they need value semantics: two structurally identical
     * instances must compare equal and collapse in a set, and a difference in any component must not.
     */
    @Test
    void unnestedSyntheticTableHasValueSemantics() {
        final var scoreType = struct("score",
                structField("label", DataType.Primitives.STRING.type(), 1),
                structField("value", DataType.Primitives.LONG.type(), 2));
        final var table = tableWithId("employees", "scores", DataType.ArrayType.from(scoreType, true));
        final var key = Key.Expressions.concat(constituentField("SQ", "label"), constituentField("row", "id"));
        final java.util.function.Supplier<RecordLayerUnnestedSyntheticTable> build = () ->
                syntheticTable("__unnested_employees_score_idx", table, "score_idx", key,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                                arrayElementsExpression("scores", true)));

        Assertions.assertEquals(build.get(), build.get());
        Assertions.assertEquals(build.get().hashCode(), build.get().hashCode());
        // Set.copyOf collapses duplicates, unlike Set.of which rejects them.
        Assertions.assertEquals(1, Set.copyOf(List.of(build.get(), build.get())).size());

        // A differing constituent must break equality — otherwise the set would silently collapse distinct types.
        final var differentConstituent = syntheticTable("__unnested_employees_score_idx", table, "score_idx", key,
                new RecordLayerUnnestedSyntheticTable.NestedConstituent("OTHER", "row",
                        arrayElementsExpression("scores", true)));
        Assertions.assertNotEquals(build.get(), differentConstituent);

        final var differentName = syntheticTable("__unnested_employees_other_idx", table, "score_idx", key,
                new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                        arrayElementsExpression("scores", true)));
        Assertions.assertNotEquals(build.get(), differentName);

        // Guards of equals() that no round-trip exercises: neither the table nor a constituent may equal null or an
        // object of another class, or a set of them could collapse entries that are not in fact equal. The subject has
        // to come first, since assertNotEquals compares via Objects.equals on its first argument.
        final var constituent = new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                arrayElementsExpression("scores", true));
        Assertions.assertNotEquals(build.get(), null);
        Assertions.assertNotEquals(build.get(), "__unnested_employees_score_idx");
        Assertions.assertNotEquals(constituent, null);
        Assertions.assertNotEquals(constituent, "SQ");
    }

    /** Indexes are kept in the order they are added, which is the order the record layer numbers them in. */
    @Test
    void syntheticTableWithIndexKeepsIndexOrder() {
        final var syntheticTable = employeesSyntheticTable("__unnested_employees_score_idx", "scores");
        final var withIndexes = syntheticTable
                .withIndex(valueIndex(syntheticTable.getName(), "value_idx", constituentField("SQ", "value")))
                .withIndex(valueIndex(syntheticTable.getName(), "label_idx", constituentField("SQ", "label")));

        Assertions.assertEquals(List.of("score_idx", "value_idx", "label_idx"),
                withIndexes.getIndexes().stream().map(RecordLayerIndex::getName).collect(Collectors.toList()));
    }

    @Test
    void syntheticTableWithIndexOfExistingNameFails() {
        final var syntheticTable = employeesSyntheticTable("__unnested_employees_score_idx", "scores");
        final var thrown = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                syntheticTable.withIndex(valueIndex(syntheticTable.getName(), "score_idx", constituentField("SQ", "value"))));
        Assertions.assertEquals(ErrorCode.INDEX_ALREADY_EXISTS, thrown.unwrap().getErrorCode());
    }

    /**
     * Both of the parent's names come from the parent's type and are kept apart: the declared name is what a schema
     * template lookup uses, while the storage name is what the record layer's descriptor is keyed by. They differ
     * whenever the declared name is not a legal protobuf identifier.
     */
    @Test
    void unnestedSyntheticTableKeepsParentDeclaredAndStorageNamesApart() {
        final var parentType = struct("employee.records", structField("id", DataType.Primitives.LONG.type(), 1));
        final var table = RecordLayerUnnestedSyntheticTable.newBuilder(
                        syntheticRecord("__unnested_employees_score_idx", parentType))
                .setAlias("row")
                .setParentTableType((Type.Record)DataTypeUtils.toRecordLayerType(parentType))
                .addConstituent(new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                        arrayElementsExpression("scores", true)))
                .build();
        Assertions.assertEquals(Set.of("employee.records"), table.getUnderlyingTableNames());
        Assertions.assertEquals(ProtoUtils.toProtoBufCompliantName("employee.records"),
                table.getParentTableStorageName());
        // the dot cannot survive into a proto identifier, so the storage name is not simply the table name
        Assertions.assertFalse(table.getUnderlyingTableNames().contains(table.getParentTableStorageName()));
    }

    /**
     * Round trips an unnested synthetic table with two chained constituents, where the second unnests an array that lives on
     * the element type of the first.
     */
    @Test
    void testChainedUnnestedSyntheticTableSerializationAndDeserialization() {
        final var syntheticName = "__unnested_nested_employees_chained_idx";
        final var innerType = struct("inner", structField("y", DataType.Primitives.STRING.type(), 1));
        final var outerType = struct("outer",
                structField("x", DataType.Primitives.STRING.type(), 1),
                structField("q", DataType.ArrayType.from(innerType, true), 2));
        final var table = tableWithId("nested_employees", "p", DataType.ArrayType.from(outerType, true));
        final var keyExpression = Key.Expressions.concat(
                constituentField("P_C", "x"),
                constituentField("row", "id"),
                constituentField("Q_C", "y"));
        final var originalTemplate = templateWith(table,
                syntheticTable(syntheticName, table, "chained_idx", keyExpression,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("P_C", "row",
                                arrayElementsExpression("p", true)),
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("Q_C", "P_C",
                                arrayElementsExpression("q", true))),
                innerType, outerType);

        final var deserialized =
                deserializeSyntheticTable(serializeWithSyntheticType(originalTemplate, syntheticName));
        Assertions.assertEquals(syntheticName, deserialized.getName());
        Assertions.assertEquals(Set.of("nested_employees"), deserialized.getUnderlyingTableNames());
        Assertions.assertEquals("row", deserialized.getAlias());

        // Both constituents must come back with the parent link and array field they went in with; the inner one
        // hangs off the outer constituent, not off the parent table.
        Assertions.assertEquals(List.of("P_C", "Q_C"), deserialized.getConstituents().stream()
                .map(RecordLayerUnnestedSyntheticTable.NestedConstituent::getAlias)
                .collect(Collectors.toList()));
        Assertions.assertEquals(List.of("row", "P_C"), deserialized.getConstituents().stream()
                .map(RecordLayerUnnestedSyntheticTable.NestedConstituent::getParentAlias)
                .collect(Collectors.toList()));
        Assertions.assertEquals(List.of(List.of("p", "values"), List.of("q", "values")),
                deserialized.getConstituents().stream()
                        .map(RecordLayerUnnestedSyntheticTable.NestedConstituent::getFieldPath)
                        .collect(Collectors.toList()));

        final var index = Iterables.getOnlyElement(deserialized.getIndexes());
        Assertions.assertEquals("chained_idx", index.getName());
        Assertions.assertEquals(keyExpression, KeyExpression.fromProto(index.getKeyExpression().toKeyExpression()));
    }

    /**
     * Round trips a constituent whose array is reached through two meaningful hops, {@code map.entry} — the shape
     * the record layer's own unnested record types use. Neither hop can be dropped and neither is the {@code values}
     * wrapper, so this is only representable because the nesting expression is stored rather than a field name.
     */
    @Test
    void testUnnestedSyntheticTableOverTwoHopPathSerializationAndDeserialization() {
        final var syntheticName = "__unnested_map_records_map_idx";
        final var entryType = struct("entryType",
                structField("k", DataType.Primitives.STRING.type(), 1),
                structField("v", DataType.Primitives.LONG.type(), 2));
        // A non-nullable array, so `entry` is a plain repeated field rather than a `values` wrapper.
        final var mapHolderType = struct("mapHolder",
                structField("entry", DataType.ArrayType.from(entryType, false), 1));
        final var table = tableWithId("map_records", "map", mapHolderType);
        final var nestingExpression = Key.Expressions.field("map")
                .nest(Key.Expressions.field("entry", KeyExpression.FanType.FanOut));
        final var keyExpression = Key.Expressions.concat(
                constituentField("SQ", "k"),
                constituentField("row", "id"),
                constituentField("SQ", "v"));
        final var originalTemplate = templateWith(table,
                syntheticTable(syntheticName, table, "map_idx", keyExpression,
                        new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                                nestingExpression)),
                entryType, mapHolderType);

        final var recordMetaData = serializeWithSyntheticType(originalTemplate, syntheticName);
        final var nested = serializedConstituent(recordMetaData, syntheticName);
        Assertions.assertEquals(nestingExpression, nested.getNestingExpression());
        // The constituent has to be the element type, which is only reachable by walking both hops. Stopping at
        // `map` would yield the holder message, whose only field is `entry`.
        Assertions.assertEquals(List.of("k", "v"), nested.getRecordType().getDescriptor().getFields().stream()
                .map(Descriptors.FieldDescriptor::getName)
                .collect(Collectors.toList()));

        final var constituent = Iterables.getOnlyElement(deserializeSyntheticTable(recordMetaData).getConstituents());
        Assertions.assertEquals(List.of("map", "entry"), constituent.getFieldPath());
        Assertions.assertEquals(nestingExpression, constituent.getNestingExpression());
    }

    @Test
    void testViewSerializationAndDeserialization() {
        // Create a schema template with a view
        final var originalTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("employees")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("name")
                                .setDataType(DataType.Primitives.STRING.type())
                                .build())
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("employee_view")
                        .setDescription("SELECT id, name FROM employees WHERE id > 100")
                        .setViewCompiler(ignored -> null)
                        .build())
                .build();

        // Verify the view is stored in the original template
        Assertions.assertEquals(1, originalTemplate.getViews().size());
        final var viewOpt = originalTemplate.findViewByName("employee_view");
        Assertions.assertTrue(viewOpt.isPresent());
        Assertions.assertEquals("employee_view", viewOpt.get().getName());
        Assertions.assertEquals("SELECT id, name FROM employees WHERE id > 100", viewOpt.get().getDescription());

        // Test serialization through RecordMetaData
        final var recordMetaData = originalTemplate.toRecordMetadata();
        final var deserializedTemplate = RecordLayerSchemaTemplate.fromRecordMetadata(
                recordMetaData, "TestSchemaTemplate", 42);

        // Verify the view was preserved through serialization
        Assertions.assertEquals(1, deserializedTemplate.getViews().size());
        final var deserializedViewOpt = deserializedTemplate.findViewByName("employee_view");
        Assertions.assertTrue(deserializedViewOpt.isPresent());
        Assertions.assertEquals("employee_view", deserializedViewOpt.get().getName());
        Assertions.assertEquals("SELECT id, name FROM employees WHERE id > 100", deserializedViewOpt.get().getDescription());
    }

    @Test
    void testSchemaTemplateWithTablesAndViews() {
        // Create a complex schema with multiple tables and views
        final var schemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("employees")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("department")
                                .setDataType(DataType.Primitives.STRING.type())
                                .build())
                        .build())
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("departments")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("dept_id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("employee_view")
                        .setDescription("SELECT * FROM employees")
                        .setViewCompiler(ignored -> null)
                        .build())
                .addView(RecordLayerView.newBuilder()
                        .setName("department_view")
                        .setDescription("SELECT * FROM departments")
                        .setViewCompiler(ignored -> null)
                        .build())
                .build();

        // Verify both tables and views exist
        Assertions.assertEquals(2, schemaTemplate.getTables().size());
        Assertions.assertEquals(2, schemaTemplate.getViews().size());
        Assertions.assertTrue(schemaTemplate.findTableByName("employees").isPresent());
        Assertions.assertTrue(schemaTemplate.findTableByName("departments").isPresent());
        Assertions.assertTrue(schemaTemplate.findViewByName("employee_view").isPresent());
        Assertions.assertTrue(schemaTemplate.findViewByName("department_view").isPresent());
    }

    @Test
    void testViewBuilderToBuilder() {
        // Create a view and convert to builder and back
        final var originalView = RecordLayerView.newBuilder()
                .setName("test_view")
                .setDescription("SELECT * FROM employees")
                .setViewCompiler(ignored -> null)
                .build();

        // Convert to builder and back
        final var rebuiltView = originalView.toBuilder().build();

        // Verify all properties are preserved
        Assertions.assertEquals(originalView.getName(), rebuiltView.getName());
        Assertions.assertEquals(originalView.getDescription(), rebuiltView.getDescription());
    }

    @Test
    void testFindViewByNameReturnsEmpty() {
        final var schemaTemplate = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(1)
                .addTable(RecordLayerTable.newBuilder(false)
                        .setName("employees")
                        .addColumn(RecordLayerColumn.newBuilder()
                                .setName("id")
                                .setDataType(DataType.Primitives.LONG.type())
                                .build())
                        .build())
                .build();

        // Verify that finding a non-existent view returns empty
        final var viewOpt = schemaTemplate.findViewByName("non_existent_view");
        Assertions.assertFalse(viewOpt.isPresent());
    }

    @Nonnull
    private static Descriptors.FileDescriptor createEscapedRecordTypesDescriptor() {
        DescriptorProtos.FileDescriptorProto fileDescriptorProto = DescriptorProtos.FileDescriptorProto.newBuilder()
                .setName("test_schema_with_escaping.proto")
                .setPackage("com.apple.foundationdb.record.test1")
                .setSyntax("proto2")
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Foo__0Bar__1Baz__2End")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("id")
                                .setNumber(1)
                        )
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("a__0b__1c__2d")
                                .setNumber(2)
                        )
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING)
                                .setName("otherField")
                                .setNumber(3)
                        )
                )
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Sub__0Type__11")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("field1")
                                .setNumber(1)
                        )
                )
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("RecordTypeUnion")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName("Foo__0Bar__1Baz__2End")
                                .setName("_Foo__0Bar__1Baz__2End")
                                .setNumber(1)
                        )
                )
                .build();

        try {
            return Descriptors.FileDescriptor.buildFrom(fileDescriptorProto, new Descriptors.FileDescriptor[0]);
        } catch (Descriptors.DescriptorValidationException e) {
            return Assertions.fail("unable to build file descriptor", e);
        }
    }

    @Nonnull
    private static Descriptors.FileDescriptor createRecordTypesDescriptorWithMalformedEscaping() {
        DescriptorProtos.FileDescriptorProto fileDescriptorProto = DescriptorProtos.FileDescriptorProto.newBuilder()
                .setName("test_schema_with_malformed_escaping.proto")
                .setPackage("com.apple.foundationdb.record.test1")
                .setSyntax("proto2")
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("_Foo__Bar__1Baz")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("id")
                                .setNumber(1)
                        )
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("a__b__1c__2d")
                                .setNumber(2)
                        )
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING)
                                .setName("otherField")
                                .setNumber(3)
                        )
                )
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("RecordTypeUnion")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName("_Foo__Bar__1Baz")
                                .setName("__Foo__Bar__1Baz")
                                .setNumber(1)
                        )
                )
                .build();

        try {
            return Descriptors.FileDescriptor.buildFrom(fileDescriptorProto, new Descriptors.FileDescriptor[0]);
        } catch (Descriptors.DescriptorValidationException e) {
            return Assertions.fail("unable to build file descriptor", e);
        }
    }

    @Nonnull
    private static Descriptors.FileDescriptor createRecordTypesDescriptorWithAuxiliaryTypes() {
        DescriptorProtos.FileDescriptorProto fileDescriptorProto = DescriptorProtos.FileDescriptorProto.newBuilder()
                .setName("test_schema_with_auxiliary_types.proto")
                .setPackage("com.apple.foundationdb.record.test1")
                .setSyntax("proto2")
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("T1")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("id")
                                .setNumber(1)
                        )
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName("Subtype1")
                                .setName("field1")
                                .setNumber(2)
                        )
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING)
                                .setName("field2")
                                .setNumber(3)
                        )
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_ENUM)
                                .setTypeName("Suit")
                                .setName("field3")
                                .setNumber(4)
                        )
                )
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Subtype1")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("field1")
                                .setNumber(1)
                        )
                )
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Subtype2")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("field1")
                                .setNumber(1)
                        )
                )
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("NullableArrayType")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_REPEATED)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                                .setName("values")
                                .setNumber(1)
                        )
                )
                .addEnumType(DescriptorProtos.EnumDescriptorProto.newBuilder()
                        .setName("Suit")
                        .addValue(DescriptorProtos.EnumValueDescriptorProto.newBuilder().setName("UNSET").setNumber(0))
                        .addValue(DescriptorProtos.EnumValueDescriptorProto.newBuilder().setName("SPADES").setNumber(1))
                        .addValue(DescriptorProtos.EnumValueDescriptorProto.newBuilder().setName("HEARTS").setNumber(2))
                        .addValue(DescriptorProtos.EnumValueDescriptorProto.newBuilder().setName("CLUBS").setNumber(3))
                        .addValue(DescriptorProtos.EnumValueDescriptorProto.newBuilder().setName("DIAMONDS").setNumber(4))
                )
                .addMessageType(DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("RecordTypeUnion")
                        .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName("T1")
                                .setName("_T1")
                                .setNumber(1)
                        )
                )
                .build();

        try {
            return Descriptors.FileDescriptor.buildFrom(fileDescriptorProto, new Descriptors.FileDescriptor[0]);
        } catch (Descriptors.DescriptorValidationException e) {
            return Assertions.fail("unable to build file descriptor", e);
        }
    }

    private static final class RecordMetadataDeserializerWithPeekingFunctionSupplier extends RecordMetadataDeserializer {

        @Nonnull
        private final Map<String, Integer> invocationsCount;

        public RecordMetadataDeserializerWithPeekingFunctionSupplier(@Nonnull final RecordMetaData recordMetaData) {
            super(recordMetaData);
            invocationsCount = new HashMap<>();
            hookInvokedRoutines(builder, invocationsCount);
        }

        private static void hookInvokedRoutines(@Nonnull final RecordLayerSchemaTemplate.Builder schemaBuilder,
                                                @Nonnull final Map<String, Integer> invocationsCount) {
            final List<RecordLayerInvokedRoutine> invokedRoutines = schemaBuilder.getInvokedRoutines();
            for (RecordLayerInvokedRoutine routine : invokedRoutines) {
                final String name = routine.getName();
                final Function<Boolean, UserDefinedFunction> provider = routine.getUserDefinedFunctionProvider();
                final RecordLayerInvokedRoutine.Builder routineBuilder = routine.toBuilder();
                routineBuilder.withUserDefinedFunctionProvider(isCaseSensitive -> {
                    invocationsCount.merge(name, 1, Integer::sum);
                    return provider.apply(isCaseSensitive);
                });
                schemaBuilder.removeInvokedRoutine(name);
                schemaBuilder.addInvokedRoutine(routineBuilder.build());
            }
        }

        boolean hasNoCompilationRequestsFor(@Nonnull final String functionName) {
            return invocationsCount.get(functionName) == null;
        }

        boolean hasOneCompilationRequestFor(@Nonnull final String functionName) {
            return 1 == invocationsCount.get(functionName);
        }

        @Nonnull
        public PlanGenerator getPlanGenerator() throws RelationalException, SQLException {

            final var metricCollector = NoOpMetricCollector.INSTANCE;
            final PlanContext ctx = PlanContext.Builder.create()
                    .withConstantActionFactory(NoOpMetadataOperationsFactory.INSTANCE)
                    .withDdlQueryFactory(NoOpQueryFactory.INSTANCE)
                    .withMetricsCollector(metricCollector)
                    .withDbUri(URI.create(""))
                    .withMetadata(getRecordMetaData())
                    .withSchemaTemplate(getSchemaTemplate("testSchema", 42))
                    .withPlannerConfiguration(PlannerConfiguration.ofAllAvailableIndexes())
                    .build();
            return PlanGenerator.create(Optional.empty(), ctx, ctx.getMetaData(), new RecordStoreState(null, Map.of()),
                   IndexMaintainerFactoryRegistryImpl.instance(), Options.builder().withOption(Options.Name.CASE_SENSITIVE_IDENTIFIERS, true).build());
        }
    }

    /**
     * A table with a {@code bigint id} primary key plus one column, both nullable as a column declared in DDL is by
     * default. A joined table's type embeds its constituents' types, and the serialized form keeps no non-nullability,
     * so only nullable columns let the joined table compare equal once read back.
     */
    @Nonnull
    private static RecordLayerTable joinableTable(final String tableName, final String columnName,
                                                  final DataType columnType) {
        return RecordLayerTable.newBuilder(false)
                .setName(tableName)
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName("id")
                        .setDataType(DataType.Primitives.NULLABLE_LONG.type())
                        .build())
                .addColumn(RecordLayerColumn.newBuilder()
                        .setName(columnName)
                        .setDataType(columnType.withNullable(true))
                        .build())
                .setPrimaryKey(Key.Expressions.concat(Key.Expressions.recordType(), Key.Expressions.field("id")))
                .build();
    }

    /** A constituent of a joined synthetic table: the stored table, under the alias the index key references it by. */
    @Nonnull
    private static NonnullPair<String, RecordLayerTable> constituent(final String alias, final RecordLayerTable table) {
        return NonnullPair.of(alias, table);
    }

    @Nonnull
    private static RecordLayerJoinedSyntheticTable.JoinCondition joinOn(final String leftAlias, final String leftField,
                                                                        final String rightAlias, final String rightField) {
        return new RecordLayerJoinedSyntheticTable.JoinCondition(leftAlias, Key.Expressions.field(leftField),
                rightAlias, Key.Expressions.field(rightField));
    }

    @Nonnull
    private static RecordLayerIndex joinedIndex(final String syntheticName, final String indexName,
                                                final KeyExpression keyExpression) {
        return RecordLayerIndex.newBuilder()
                .setName(indexName)
                .setTableName(syntheticName)
                .setTableStorageName(syntheticName)
                .setIndexType(IndexTypes.VALUE)
                .setKeyExpression(keyExpression)
                .build();
    }

    /** Builds a joined synthetic table over the given constituents, in order, with the given joins and indexes. */
    @Nonnull
    private static RecordLayerJoinedSyntheticTable joinedTable(final String syntheticName,
                                                               final List<NonnullPair<String, RecordLayerTable>> constituents,
                                                               final List<RecordLayerJoinedSyntheticTable.JoinCondition> joins,
                                                               final List<RecordLayerIndex> indexes) {
        final var builder = RecordLayerJoinedSyntheticTable.newBuilder(joinedSyntheticRecord(syntheticName, constituents));
        constituents.forEach(constituent -> builder.addConstituent(constituent.getLeft(), constituent.getRight().getType()));
        joins.forEach(builder::addJoinCondition);
        indexes.forEach(builder::addIndex);
        return builder.build();
    }

    /** A template holding the given stored tables, each registered once, and the given synthetic tables. */
    @Nonnull
    private static RecordLayerSchemaTemplate templateOf(final List<RecordLayerTable> tables,
                                                        final List<DataType.Named> auxiliaryTypes,
                                                        final RecordLayerSyntheticTable... syntheticTables) {
        final var builder = RecordLayerSchemaTemplate.newBuilder()
                .setName("TestSchemaTemplate")
                .setVersion(42);
        auxiliaryTypes.forEach(builder::addAuxiliaryType);
        tables.forEach(builder::addTable);
        for (final var syntheticTable : syntheticTables) {
            builder.addSyntheticTable(syntheticTable);
        }
        return builder.build();
    }

    /** Builds a two-table template whose joined synthetic table carries one index. */
    @Nonnull
    private static RecordLayerSchemaTemplate joinedTemplate(final String syntheticName,
                                                            final RecordLayerTable left,
                                                            final RecordLayerTable right,
                                                            final String indexName,
                                                            final KeyExpression keyExpression,
                                                            final RecordLayerJoinedSyntheticTable.JoinCondition... joins) {
        return templateOf(List.of(left, right), List.of(),
                joinedTable(syntheticName, List.of(constituent("a", left), constituent("b", right)), List.of(joins),
                        List.of(joinedIndex(syntheticName, indexName, keyExpression))));
    }

    @Nonnull
    private static RecordLayerSchemaTemplate deserialize(final RecordMetaData recordMetaData) {
        return RecordLayerSchemaTemplate.fromRecordMetadata(recordMetaData, "TestSchemaTemplate", 42);
    }

    @Nonnull
    private static RecordLayerJoinedSyntheticTable deserializeJoinedTable(final RecordMetaData recordMetaData) {
        final var joinedTables = deserialize(recordMetaData).getJoinedSyntheticTables();
        Assertions.assertEquals(1, joinedTables.size());
        return joinedTables.stream().findFirst().orElseThrow();
    }

    @Nonnull
    private static RecordLayerJoinedSyntheticTable onlyJoinedTable(final RecordLayerSchemaTemplate template) {
        return Iterables.getOnlyElement(template.getJoinedSyntheticTables());
    }

    /**
     * Serializes the template, reads it back, and asserts the joined table comes back exactly as it went in: its type,
     * constituents, join conditions and indexes all compare equal.
     */
    @Nonnull
    private static RecordLayerJoinedSyntheticTable assertJoinedTableRoundTrips(final RecordLayerSchemaTemplate template,
                                                                               final String syntheticName) {
        final var original = onlyJoinedTable(template);
        final var roundTripped = deserializeJoinedTable(serializeWithSyntheticType(template, syntheticName));
        Assertions.assertEquals(original.getType(), roundTripped.getType());
        Assertions.assertEquals(original.getConstituents(), roundTripped.getConstituents());
        Assertions.assertEquals(original.getJoinConditions(), roundTripped.getJoinConditions());
        Assertions.assertEquals(original.getIndexes(), roundTripped.getIndexes());
        Assertions.assertEquals(original, roundTripped);
        Assertions.assertEquals(original.hashCode(), roundTripped.hashCode());
        return roundTripped;
    }

    @Nonnull
    private static List<String> serializedConstituentRecordTypes(final JoinedRecordType joinedRecordType) {
        return joinedRecordType.getConstituents().stream()
                .map(constituent -> constituent.getRecordType().getName())
                .collect(Collectors.toList());
    }

    /**
     * Round trips a joined synthetic table through {@link RecordMetaData}: two inner-joined constituents, an
     * equality relating them, and an index keyed on a column of each.
     */
    @Test
    void testJoinedSyntheticTypeSerializationAndDeserialization() {
        final var syntheticName = "__joined_orders_customer_idx";
        final var orders = joinableTable("orders", "customer_id", DataType.Primitives.LONG.type());
        final var customers = joinableTable("customers", "name", DataType.Primitives.STRING.type());
        final var keyExpression = Key.Expressions.concat(
                constituentField("b", "name"), constituentField("a", "customer_id"));
        final var template = joinedTemplate(syntheticName, orders, customers, "orders_customer_idx", keyExpression,
                joinOn("a", "customer_id", "b", "id"));

        final var recordMetaData = serializeWithSyntheticType(template, syntheticName);
        final var joinedRecordType = (JoinedRecordType) recordMetaData.getSyntheticRecordTypes().get(syntheticName);

        // Two constituents, in registration order, both inner-joined and each naming its stored record type.
        Assertions.assertEquals(List.of("a", "b"), joinedRecordType.getConstituents().stream()
                .map(JoinedRecordType.JoinConstituent::getName).collect(Collectors.toList()));
        Assertions.assertEquals(List.of("orders", "customers"), serializedConstituentRecordTypes(joinedRecordType));
        joinedRecordType.getConstituents()
                .forEach(constituent -> Assertions.assertFalse(constituent.isOuterJoined()));

        // The single equality, with each side attached to the constituent it reads from.
        final var join = Iterables.getOnlyElement(joinedRecordType.getJoins());
        Assertions.assertEquals("a", join.getLeft().getName());
        Assertions.assertEquals(Key.Expressions.field("customer_id"), join.getLeftExpression());
        Assertions.assertEquals("b", join.getRight().getName());
        Assertions.assertEquals(Key.Expressions.field("id"), join.getRightExpression());

        // The index is defined on the synthetic table, keyed by constituent-alias paths.
        final var serializedIndex = Iterables.getOnlyElement(joinedRecordType.getIndexes());
        Assertions.assertEquals("orders_customer_idx", serializedIndex.getName());
        Assertions.assertEquals(keyExpression, serializedIndex.getRootExpression());

        // Everything survives the trip back out of RecordMetaData.
        final var roundTripped = assertJoinedTableRoundTrips(template, syntheticName);
        Assertions.assertEquals(syntheticName, roundTripped.getName());
        Assertions.assertEquals(List.of("orders", "customers"), roundTripped.getConstituents().stream()
                .map(RecordLayerJoinedSyntheticTable.JoinedConstituent::tableName).collect(Collectors.toList()));
    }

    /** A join whose two conditions relate two pairs of columns round trips with both equalities intact, in order. */
    @Test
    void testJoinedSyntheticTypeWithTwoJoinConditions() {
        final var syntheticName = "__joined_two_conditions_idx";
        final var left = joinableTable("left_table", "tenant", DataType.Primitives.LONG.type());
        final var right = joinableTable("right_table", "tenant", DataType.Primitives.LONG.type());
        final var template = joinedTemplate(syntheticName, left, right, "two_conditions_idx",
                constituentField("a", "tenant"),
                joinOn("a", "tenant", "b", "tenant"),
                joinOn("a", "id", "b", "id"));

        final var recordMetaData = serializeWithSyntheticType(template, syntheticName);
        final var joinedRecordType = (JoinedRecordType) recordMetaData.getSyntheticRecordTypes().get(syntheticName);
        Assertions.assertEquals(List.of(joinOn("a", "tenant", "b", "tenant"), joinOn("a", "id", "b", "id")),
                joinedRecordType.getJoins().stream()
                        .map(join -> new RecordLayerJoinedSyntheticTable.JoinCondition(
                                join.getLeft().getName(), join.getLeftExpression(),
                                join.getRight().getName(), join.getRightExpression()))
                        .collect(Collectors.toList()));

        final var roundTripped = assertJoinedTableRoundTrips(template, syntheticName);
        Assertions.assertEquals(List.of(joinOn("a", "tenant", "b", "tenant"), joinOn("a", "id", "b", "id")),
                roundTripped.getJoinConditions());
    }

    /**
     * A self-join registers the same stored table under two aliases: both constituents name one record type, the
     * table is registered with the template once, and the index is attributed to it once.
     */
    @Test
    void testJoinedSyntheticTypeSelfJoin() {
        final var syntheticName = "__joined_manager_idx";
        final var employees = joinableTable("employees", "manager_id", DataType.Primitives.LONG.type());
        final var template = templateOf(List.of(employees), List.of(),
                joinedTable(syntheticName,
                        List.of(constituent("e", employees), constituent("m", employees)),
                        List.of(joinOn("e", "manager_id", "m", "id")),
                        List.of(joinedIndex(syntheticName, "manager_idx",
                                Key.Expressions.concat(constituentField("m", "id"), constituentField("e", "id"))))));

        final var joinedRecordType = (JoinedRecordType) serializeWithSyntheticType(template, syntheticName)
                .getSyntheticRecordTypes().get(syntheticName);
        Assertions.assertEquals(List.of("employees", "employees"), serializedConstituentRecordTypes(joinedRecordType));

        final var roundTripped = assertJoinedTableRoundTrips(template, syntheticName);
        Assertions.assertEquals(Set.of("employees"), roundTripped.getUnderlyingTableNames());
        Assertions.assertEquals(List.of("manager_idx"),
                List.copyOf(deserialize(template.toRecordMetadata()).getTableIndexMapping().get("employees")));
    }

    /**
     * Three tables joined in a chain: the order of the constituents and of the conditions survives, including a
     * condition that does not involve the first constituent.
     */
    @Test
    void testJoinedSyntheticTypeThreeWayChain() {
        final var syntheticName = "__joined_chain_idx";
        final var orders = joinableTable("orders", "customer_id", DataType.Primitives.LONG.type());
        final var customers = joinableTable("customers", "region_id", DataType.Primitives.LONG.type());
        final var regions = joinableTable("regions", "name", DataType.Primitives.STRING.type());
        final var template = templateOf(List.of(orders, customers, regions), List.of(),
                joinedTable(syntheticName,
                        List.of(constituent("o", orders), constituent("c", customers), constituent("r", regions)),
                        List.of(joinOn("o", "customer_id", "c", "id"), joinOn("c", "region_id", "r", "id")),
                        List.of(joinedIndex(syntheticName, "chain_idx",
                                Key.Expressions.concat(constituentField("r", "name"), constituentField("o", "id"))))));

        final var joinedRecordType = (JoinedRecordType) serializeWithSyntheticType(template, syntheticName)
                .getSyntheticRecordTypes().get(syntheticName);
        Assertions.assertEquals(List.of("orders", "customers", "regions"),
                serializedConstituentRecordTypes(joinedRecordType));
        Assertions.assertEquals(2, joinedRecordType.getJoins().size());

        final var roundTripped = assertJoinedTableRoundTrips(template, syntheticName);
        Assertions.assertEquals(List.of("o", "c", "r"), roundTripped.getConstituents().stream()
                .map(RecordLayerJoinedSyntheticTable.JoinedConstituent::alias).collect(Collectors.toList()));
        Assertions.assertEquals(joinOn("c", "region_id", "r", "id"), roundTripped.getJoinConditions().get(1));
    }

    /**
     * An index on a joined synthetic table is attributed to every joined table, since a write to any of them maintains
     * it — both in the template as built and in the one read back out of {@link RecordMetaData}.
     */
    @Test
    void joinedIndexIsAttributedToEveryJoinedTable() {
        final var syntheticName = "__joined_orders_customer_idx";
        final var orders = joinableTable("orders", "customer_id", DataType.Primitives.LONG.type());
        final var customers = joinableTable("customers", "name", DataType.Primitives.STRING.type());
        final var template = joinedTemplate(syntheticName, orders, customers, "orders_customer_idx",
                constituentField("b", "name"), joinOn("a", "customer_id", "b", "id"));

        for (final var candidate : List.of(template, deserialize(template.toRecordMetadata()))) {
            final var mapping = candidate.getTableIndexMapping();
            Assertions.assertEquals(List.of("orders_customer_idx"), List.copyOf(mapping.get("orders")));
            Assertions.assertEquals(List.of("orders_customer_idx"), List.copyOf(mapping.get("customers")));
        }
    }

    /**
     * Joined synthetic tables are held in a {@code Set}, so they need value semantics: two structurally identical
     * instances must compare equal and collapse in a set, and a difference in any component must not.
     */
    @Test
    void joinedSyntheticTableHasValueSemantics() {
        final var syntheticName = "__joined_orders_customer_idx";
        final var orders = joinableTable("orders", "customer_id", DataType.Primitives.LONG.type());
        final var customers = joinableTable("customers", "name", DataType.Primitives.STRING.type());
        final var constituents = List.of(constituent("a", orders), constituent("b", customers));
        final var joins = List.of(joinOn("a", "customer_id", "b", "id"));
        final var indexes = List.of(joinedIndex(syntheticName, "orders_customer_idx", constituentField("b", "name")));
        final Supplier<RecordLayerJoinedSyntheticTable> build = () ->
                joinedTable(syntheticName, constituents, joins, indexes);

        Assertions.assertEquals(build.get(), build.get());
        Assertions.assertEquals(build.get().hashCode(), build.get().hashCode());
        Assertions.assertEquals(1, Set.copyOf(List.of(build.get(), build.get())).size());

        // each component on its own must break equality
        Assertions.assertNotEquals(build.get(), joinedTable(syntheticName,
                List.of(constituent("a", orders), constituent("c", customers)), List.of(joinOn("a", "customer_id", "c", "id")),
                indexes));
        Assertions.assertNotEquals(build.get(), joinedTable(syntheticName, constituents,
                List.of(joinOn("a", "id", "b", "id")), indexes));
        Assertions.assertNotEquals(build.get(), joinedTable(syntheticName, constituents, joins, List.of()));
        // a name differs only together with the indexes, which name their table: the type's equality ignores its name
        Assertions.assertNotEquals(build.get(), joinedTable("__joined_other_idx", constituents, joins,
                List.of(joinedIndex("__joined_other_idx", "orders_customer_idx", constituentField("b", "name")))));
        // the constituents are ordered: swapping them is a different synthetic type
        Assertions.assertNotEquals(build.get(), joinedTable(syntheticName,
                List.of(constituent("b", customers), constituent("a", orders)), joins, indexes));

        Assertions.assertNotEquals(build.get(), null);
        Assertions.assertNotEquals(build.get(), syntheticName);
    }

    /**
     * A joined table whose declared name is not a legal protobuf identifier: the serializer finds its record type by the
     * storage name, while the deserializer recovers the declared name from it.
     */
    @Test
    void testJoinedSyntheticTypeWithEscapedTableName() {
        final var syntheticName = "__joined_escaped_idx";
        final var orders = joinableTable("customer.orders", "customer_id", DataType.Primitives.LONG.type());
        final var customers = joinableTable("customers", "name", DataType.Primitives.STRING.type());
        Assertions.assertNotEquals(orders.getName(), orders.getType().getStorageName());
        final var template = joinedTemplate(syntheticName, orders, customers, "escaped_idx",
                constituentField("a", "customer_id"), joinOn("a", "customer_id", "b", "id"));

        final var joinedRecordType = (JoinedRecordType) serializeWithSyntheticType(template, syntheticName)
                .getSyntheticRecordTypes().get(syntheticName);
        Assertions.assertEquals(List.of(orders.getType().getStorageName(), "customers"),
                serializedConstituentRecordTypes(joinedRecordType));

        final var roundTripped = assertJoinedTableRoundTrips(template, syntheticName);
        final var roundTrippedOrders = roundTripped.getConstituents().get(0);
        Assertions.assertEquals("customer.orders", roundTrippedOrders.tableName());
        Assertions.assertEquals(orders.getType().getStorageName(), roundTrippedOrders.tableStorageName());
        Assertions.assertEquals(Set.of("customer.orders", "customers"), roundTripped.getUnderlyingTableNames());
    }

    /** A join condition reading a nested field is stored as the nesting expression it is, not flattened. */
    @Test
    void testJoinedSyntheticTypeJoinOnNestedField() {
        final var syntheticName = "__joined_nested_idx";
        final var addressType = struct("address", structField("zip", DataType.Primitives.NULLABLE_LONG.type(), 1));
        final var customers = joinableTable("customers", "address", addressType);
        final var stores = joinableTable("stores", "zip", DataType.Primitives.LONG.type());
        final var nestedZip = Key.Expressions.field("address").nest("zip");
        final var template = templateOf(List.of(customers, stores), List.of(addressType),
                joinedTable(syntheticName,
                        List.of(constituent("c", customers), constituent("s", stores)),
                        List.of(new RecordLayerJoinedSyntheticTable.JoinCondition("c", nestedZip,
                                "s", Key.Expressions.field("zip"))),
                        List.of(joinedIndex(syntheticName, "nested_idx",
                                Key.Expressions.concat(constituentField("s", "id"), constituentField("c", "id"))))));

        final var joinedRecordType = (JoinedRecordType) serializeWithSyntheticType(template, syntheticName)
                .getSyntheticRecordTypes().get(syntheticName);
        Assertions.assertEquals(nestedZip, Iterables.getOnlyElement(joinedRecordType.getJoins()).getLeftExpression());

        final var roundTripped = assertJoinedTableRoundTrips(template, syntheticName);
        Assertions.assertEquals(nestedZip, Iterables.getOnlyElement(roundTripped.getJoinConditions()).leftExpression());
    }

    /** A joined table survives serialization with no index on it, and with several. */
    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    void testJoinedSyntheticTypeWithIndexCount(final int indexCount) {
        final var syntheticName = "__joined_index_count";
        final var orders = joinableTable("orders", "customer_id", DataType.Primitives.LONG.type());
        final var customers = joinableTable("customers", "name", DataType.Primitives.STRING.type());
        final var indexes = Stream.of(
                        joinedIndex(syntheticName, "by_name", constituentField("b", "name")),
                        joinedIndex(syntheticName, "by_customer",
                                Key.Expressions.concat(constituentField("a", "customer_id"), constituentField("a", "id"))))
                .limit(indexCount)
                .collect(Collectors.toList());
        final var template = templateOf(List.of(orders, customers), List.of(),
                joinedTable(syntheticName, List.of(constituent("a", orders), constituent("b", customers)),
                        List.of(joinOn("a", "customer_id", "b", "id")), indexes));

        final var joinedRecordType = (JoinedRecordType) serializeWithSyntheticType(template, syntheticName)
                .getSyntheticRecordTypes().get(syntheticName);
        Assertions.assertEquals(indexCount, joinedRecordType.getIndexes().size());

        final var roundTripped = assertJoinedTableRoundTrips(template, syntheticName);
        Assertions.assertEquals(indexes.stream().map(RecordLayerIndex::getName).collect(Collectors.toSet()),
                roundTripped.getIndexes().stream().map(RecordLayerIndex::getName).collect(Collectors.toSet()));
    }

    /**
     * A template holding both kinds of synthetic table reads each back as its own kind: the deserializer tells them apart
     * by the record layer type, and neither accessor returns the other's.
     */
    @Test
    void joinedAndUnnestedSyntheticTablesCoexist() {
        final var scoreType = struct("score",
                structField("label", DataType.Primitives.NULLABLE_STRING.type(), 1),
                structField("value", DataType.Primitives.NULLABLE_LONG.type(), 2));
        final var employees = joinableTable("employees", "scores", DataType.ArrayType.from(scoreType, true));
        final var badges = joinableTable("badges", "employee_id", DataType.Primitives.LONG.type());
        final var unnestedName = "__unnested_employees_score_idx";
        final var unnested = syntheticTable(unnestedName, employees, "score_idx",
                Key.Expressions.concat(constituentField("SQ", "label"), constituentField("row", "id")),
                new RecordLayerUnnestedSyntheticTable.NestedConstituent("SQ", "row",
                        arrayElementsExpression("scores", true)));
        final var joinedName = "__joined_badges_idx";
        final var joined = joinedTable(joinedName,
                List.of(constituent("b", badges), constituent("e", employees)),
                List.of(joinOn("b", "employee_id", "e", "id")),
                List.of(joinedIndex(joinedName, "badges_idx", constituentField("e", "id"))));
        final var template = templateOf(List.of(employees, badges), List.of(scoreType), unnested, joined);

        final var recordMetaData = template.toRecordMetadata();
        Assertions.assertInstanceOf(UnnestedRecordType.class, recordMetaData.getSyntheticRecordType(unnestedName));
        Assertions.assertInstanceOf(JoinedRecordType.class, recordMetaData.getSyntheticRecordType(joinedName));

        final var rebuilt = deserialize(recordMetaData);
        Assertions.assertEquals(Set.of(joined), rebuilt.getJoinedSyntheticTables());
        Assertions.assertEquals(Set.of(unnestedName), rebuilt.getUnnestedSyntheticTables().stream()
                .map(RecordLayerUnnestedSyntheticTable::getName).collect(Collectors.toSet()));
        Assertions.assertEquals(2, rebuilt.getSyntheticTables().size());
        Assertions.assertEquals(Set.of("score_idx", "badges_idx"),
                Set.copyOf(rebuilt.getTableIndexMapping().get("employees")));
        Assertions.assertEquals(List.of("badges_idx"), List.copyOf(rebuilt.getTableIndexMapping().get("badges")));
    }

    /** Builds a joined table, asserting it is rejected with the given error code and a message naming the problem. */
    private static void assertJoinedTableRejected(final ErrorCode expectedErrorCode, final String expectedMessage,
                                                  final List<NonnullPair<String, RecordLayerTable>> constituents,
                                                  final RecordLayerJoinedSyntheticTable.JoinCondition... joins) {
        final var exception = Assertions.assertThrows(UncheckedRelationalException.class, () ->
                joinedTable("__joined_bad_idx", constituents, List.of(joins), List.of()));
        Assertions.assertEquals(expectedErrorCode, exception.unwrap().getErrorCode());
        MatcherAssert.assertThat(exception.getMessage(), Matchers.containsString(expectedMessage));
    }

    /** A join condition naming a constituent that was never added cannot be built, whichever side names it. */
    @Test
    void testJoinedSyntheticTypeRejectsUnknownConstituent() {
        final var left = joinableTable("left_table", "tenant", DataType.Primitives.LONG.type());
        final var right = joinableTable("right_table", "tenant", DataType.Primitives.LONG.type());
        final var constituents = List.of(constituent("a", left), constituent("b", right));
        assertJoinedTableRejected(ErrorCode.INVALID_SCHEMA_TEMPLATE,
                "join condition references unknown constituent 'nope'", constituents,
                joinOn("a", "tenant", "nope", "tenant"));
        assertJoinedTableRejected(ErrorCode.INVALID_SCHEMA_TEMPLATE,
                "join condition references unknown constituent 'nope'", constituents,
                joinOn("nope", "tenant", "b", "tenant"));
    }

    /**
     * A join condition has to relate two different constituents, comparing sides of the same size; anything else
     * cannot join two records.
     */
    @Test
    void testJoinedSyntheticTypeRejectsMalformedJoinConditions() {
        final var left = joinableTable("left_table", "tenant", DataType.Primitives.LONG.type());
        final var right = joinableTable("right_table", "tenant", DataType.Primitives.LONG.type());
        final var constituents = List.of(constituent("a", left), constituent("b", right));
        assertJoinedTableRejected(ErrorCode.INVALID_SCHEMA_TEMPLATE, "join condition relates constituent 'a' to itself",
                constituents, joinOn("a", "tenant", "a", "id"));
        assertJoinedTableRejected(ErrorCode.INVALID_SCHEMA_TEMPLATE,
                "join condition sides of constituents 'a' and 'b' are not the same size", constituents,
                new RecordLayerJoinedSyntheticTable.JoinCondition(
                        "a", Key.Expressions.concatenateFields("tenant", "id"), "b", Key.Expressions.field("tenant")));
    }

    /** A joined table needs at least two constituents, each under its own alias. */
    @Test
    void testJoinedSyntheticTypeRejectsMalformedConstituents() {
        final var left = joinableTable("left_table", "tenant", DataType.Primitives.LONG.type());
        final var right = joinableTable("right_table", "tenant", DataType.Primitives.LONG.type());
        assertJoinedTableRejected(ErrorCode.INVALID_SCHEMA_TEMPLATE,
                "joined table must have at least two constituents, found 1", List.of(constituent("a", left)));
        assertJoinedTableRejected(ErrorCode.INVALID_SCHEMA_TEMPLATE, "duplicate constituent alias 'a' in joined table",
                List.of(constituent("a", left), constituent("a", right)));
    }

    /**
     * Joined tables are inner joins only, so record metadata carrying an outer-joined constituent, which the record layer
     * can express, is rejected when read rather than silently read back as an inner join.
     */
    @Test
    void testJoinedSyntheticTypeRejectsOuterJoinedConstituent() {
        final var syntheticName = "__joined_outer_idx";
        final var orders = joinableTable("orders", "customer_id", DataType.Primitives.LONG.type());
        final var customers = joinableTable("customers", "name", DataType.Primitives.STRING.type());
        final var template = joinedTemplate(syntheticName, orders, customers, "outer_idx", constituentField("b", "name"),
                joinOn("a", "customer_id", "b", "id"));

        final var proto = serializeWithSyntheticType(template, syntheticName).toProto().toBuilder();
        proto.getJoinedRecordTypesBuilder(0).getJoinConstituentsBuilder(1).setOuterJoined(true);
        final var outerJoinedMetaData = RecordMetaData.build(proto.build());

        final var exception = Assertions.assertThrows(UncheckedRelationalException.class,
                () -> deserialize(outerJoinedMetaData));
        final var cause = exception.unwrap();
        Assertions.assertEquals(ErrorCode.UNSUPPORTED_OPERATION, cause.getErrorCode());
        Assertions.assertEquals("outer-joined constituent 'b' of joined table '" + syntheticName + "' is not supported",
                cause.getMessage());
    }

}
