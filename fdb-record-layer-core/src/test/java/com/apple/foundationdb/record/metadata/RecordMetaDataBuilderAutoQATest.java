/*
 * RecordMetaDataBuilderAutoQATest.java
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

package com.apple.foundationdb.record.metadata;

import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.RecordMetaDataOptionsProto;
import com.apple.foundationdb.record.RecordMetaDataProto;
import com.apple.foundationdb.record.TestRecords1Proto;
import com.apple.foundationdb.record.TestRecordsDoubleNestedProto;
import com.apple.foundationdb.record.TestRecordsNestedMapProto;
import com.apple.foundationdb.record.metadata.expressions.EmptyKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.GroupingKeyExpression;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression.FanType;
import com.google.protobuf.Descriptors;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.ENTRY_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.ENTRY_OTHER_PAIR;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OTHER_PAIR;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_ENTRY;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Additional tests for {@link RecordMetaDataBuilder} focusing on proto round trips.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class RecordMetaDataBuilderAutoQATest {
    private static final String OUTER = "OuterRecord";
    private static final String MIDDLE = "MiddleRecord";
    private static final String DOUBLE_NESTED = "DoubleNested";
    private static final String MIDDLE_UNNESTED = "MiddleUnnested";
    private static final String PARENT_CONSTITUENT = "parent";

    @Nonnull
    private static RecordMetaData roundTrip(@Nonnull RecordMetaData metaData) {
        final RecordMetaDataProto.MetaData proto = metaData.toProto();
        return RecordMetaData.newBuilder()
                .addDependencies(new Descriptors.FileDescriptor[] {
                        RecordMetaDataProto.getDescriptor(),
                        RecordMetaDataOptionsProto.getDescriptor()
                })
                .setRecords(proto)
                .getRecordMetaData();
    }

    @Nonnull
    private static RecordMetaDataBuilder doubleNestedBuilderWithTwoUnnestedTypes() {
        final RecordMetaDataBuilder builder = RecordMetaData.newBuilder()
                .setRecords(TestRecordsDoubleNestedProto.getDescriptor());
        final UnnestedRecordTypeBuilder doubleNested = builder.addUnnestedRecordType(DOUBLE_NESTED);
        doubleNested.addParentConstituent(PARENT_CONSTITUENT, builder.getRecordType(OUTER));
        doubleNested.addNestedConstituent("middle", TestRecordsDoubleNestedProto.OuterRecord.MiddleRecord.getDescriptor(),
                PARENT_CONSTITUENT, field("many_middle", FanType.FanOut));
        doubleNested.addNestedConstituent("inner", TestRecordsDoubleNestedProto.OuterRecord.MiddleRecord.InnerRecord.getDescriptor(),
                "middle", field("inner", FanType.FanOut));

        final UnnestedRecordTypeBuilder middleUnnested = builder.addUnnestedRecordType(MIDDLE_UNNESTED);
        middleUnnested.addParentConstituent(PARENT_CONSTITUENT, builder.getRecordType(MIDDLE));
        middleUnnested.addNestedConstituent("inner", TestRecordsDoubleNestedProto.OuterRecord.MiddleRecord.InnerRecord.getDescriptor(),
                PARENT_CONSTITUENT, field("other_middle").nest(field("inner", FanType.FanOut)));
        return builder;
    }

    @Test
    void toProtoRoundTripPreservesMultiTypeIndexOnSyntheticTypes() {
        // BUG AQA-25: RecordMetaData.toProto reads only syntheticRecordType.getIndexes(), so a multi-type index on
        // synthetic types loses its record types and reloads as a universal index. Spec: toProto / setRecords javadoc.
        // A multi-type index over two unnested types must stay on those two types after toProto/setRecords.
        final RecordMetaDataBuilder builder = doubleNestedBuilderWithTwoUnnestedTypes();
        final Index index = new Index("multiSyntheticIndex", field("inner").nest("foo"));
        builder.addMultiTypeIndex(List.of(builder.getIndexableRecordType(DOUBLE_NESTED),
                builder.getIndexableRecordType(MIDDLE_UNNESTED)), index);
        final RecordMetaData metaData = builder.getRecordMetaData();
        assertThat(metaData.hasUniversalIndex("multiSyntheticIndex")).isFalse();

        final RecordMetaDataProto.Index indexProto = metaData.toProto().getIndexesList().stream()
                .filter(proto -> proto.getName().equals("multiSyntheticIndex"))
                .findFirst()
                .orElseThrow();
        assertThat(indexProto.getRecordTypeList()).containsExactlyInAnyOrder(DOUBLE_NESTED, MIDDLE_UNNESTED);

        final RecordMetaData deserialized = roundTrip(metaData);
        final Index deserializedIndex = deserialized.getIndex("multiSyntheticIndex");
        assertThat(deserialized.recordTypesForIndex(deserializedIndex).stream().map(RecordType::getName))
                .containsExactlyInAnyOrder(DOUBLE_NESTED, MIDDLE_UNNESTED);
    }

    @Test
    void removeIndexOnSyntheticTypeRemovesItFromType() {
        // BUG AQA-26: RecordMetaDataBuilder.removeIndex does not remove the index from synthetic record types, which keep
        // it next to a FormerIndex with the same subspace key. Spec: MetaDataValidator.validateCurrentAndFormerIndexes.
        // Removing an index defined on a synthetic type must remove it from the type, so toProto still works.
        final RecordMetaDataBuilder builder = doubleNestedBuilderWithTwoUnnestedTypes();
        builder.addIndex(DOUBLE_NESTED, new Index("syntheticIndex", field("inner").nest("foo")));
        assertThat(builder.getRecordMetaData().getSyntheticRecordType(DOUBLE_NESTED).getIndexes()).hasSize(1);

        builder.removeIndex("syntheticIndex");
        final RecordMetaData metaData = builder.getRecordMetaData();

        assertThat(metaData.hasIndex("syntheticIndex")).isFalse();
        assertThat(metaData.getFormerIndexes()).hasSize(1);
        assertThat(metaData.getSyntheticRecordType(DOUBLE_NESTED).getIndexes()).isEmpty();
        assertThat(roundTrip(metaData).getSyntheticRecordType(DOUBLE_NESTED).getIndexes()).isEmpty();
    }

    @Test
    void toProtoRoundTripPreservesIndexesVersionsAndFormerIndexes() {
        // Round trip keeps index options/versions, multi-type and universal indexes, former indexes and type settings.
        final RecordMetaDataBuilder builder = RecordMetaData.newBuilder().setRecords(TestRecords1Proto.getDescriptor());
        builder.setStoreRecordVersions(true);
        builder.setSplitLongRecords(true);
        final Index optionsIndex = new Index("optionsIndex", concat(field("num_value_2"), field("rec_no")),
                IndexTypes.VALUE, Map.of(IndexOptions.UNIQUE_OPTION, "true", "customOption", "customValue"));
        builder.addIndex("MySimpleRecord", optionsIndex);
        builder.addMultiTypeIndex(List.of(builder.getRecordType("MySimpleRecord"), builder.getRecordType("MyOtherRecord")),
                new Index("multiIndex", field("num_value_2")));
        builder.addUniversalIndex(new Index("universalCount", new GroupingKeyExpression(EmptyKeyExpression.EMPTY, 0),
                IndexTypes.COUNT));
        builder.addIndex("MySimpleRecord", "toRemove", "num_value_3_indexed");
        builder.removeIndex("toRemove");
        builder.getRecordType("MyOtherRecord").setSinceVersion(builder.getVersion());
        builder.getRecordType("MyOtherRecord").setRecordTypeKey("otherKey");
        final RecordMetaData metaData = builder.getRecordMetaData();

        final RecordMetaData deserialized = roundTrip(metaData);

        assertThat(deserialized.getVersion()).isEqualTo(metaData.getVersion());
        assertThat(deserialized.isStoreRecordVersions()).isTrue();
        assertThat(deserialized.isSplitLongRecords()).isTrue();
        assertThat(deserialized.getAllIndexes().stream().map(Index::getName).collect(Collectors.toSet()))
                .isEqualTo(metaData.getAllIndexes().stream().map(Index::getName).collect(Collectors.toSet()));
        for (Index expected : metaData.getAllIndexes()) {
            final Index actual = deserialized.getIndex(expected.getName());
            assertThat(actual.getOptions()).as(expected.getName()).isEqualTo(expected.getOptions());
            assertThat(actual.getAddedVersion()).as(expected.getName()).isEqualTo(expected.getAddedVersion());
            assertThat(actual.getLastModifiedVersion()).as(expected.getName()).isEqualTo(expected.getLastModifiedVersion());
            assertThat(actual.getSubspaceKey()).as(expected.getName()).isEqualTo(expected.getSubspaceKey());
            assertThat(deserialized.recordTypesForIndex(actual).stream().map(RecordType::getName).collect(Collectors.toSet()))
                    .as(expected.getName())
                    .isEqualTo(metaData.recordTypesForIndex(expected).stream().map(RecordType::getName).collect(Collectors.toSet()));
        }
        assertThat(deserialized.hasUniversalIndex("universalCount")).isTrue();
        assertThat(deserialized.getFormerIndexes()).isEqualTo(metaData.getFormerIndexes());
        final RecordType other = deserialized.getRecordType("MyOtherRecord");
        assertThat(other.getSinceVersion()).isEqualTo(metaData.getRecordType("MyOtherRecord").getSinceVersion());
        assertThat(other.getRecordTypeKey()).isEqualTo("otherKey");
        assertThat(deserialized.getIndexesSince(0).keySet().stream().map(Index::getName).collect(Collectors.toSet()))
                .isEqualTo(metaData.getIndexesSince(0).keySet().stream().map(Index::getName).collect(Collectors.toSet()));
    }

    @Test
    void syntheticRecordTypesWithSameRecordTypeKeyFailToBuild() {
        // BUG AQA-64: MetaDataValidator checks record type key uniqueness only for stored types, so a duplicate
        // synthetic key silently replaces the first type. Spec: RecordType.getRecordTypeKey javadoc
        // (RecordType.java:174, "stable and unique key for the record type"); MetaDataValidator.java:107-110 for
        // stored types.
        // Two synthetic record types must not share a record type key (RecordType#getRecordTypeKey: "stable and unique key").
        // MetaDataValidator only checks the keys of stored types, so build() accepts the duplicate.
        final RecordMetaDataBuilder builder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addOuterOther(builder).setRecordTypeKey("sameKey");
        CompositeSyntheticRecordTypesHelper.addOtherPair(builder).setRecordTypeKey("sameKey");

        assertThatThrownBy(builder::build).isInstanceOf(MetaDataException.class);
    }

    @Test
    void syntheticRecordTypesFromRecordTypesIncludesComposedTypesOnlyForAllTheirStoredTypes() {
        // A composed synthetic type is generated from the stored types of its synthetic constituents, transitively.
        final RecordMetaDataBuilder builder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addAll(builder);
        CompositeSyntheticRecordTypesHelper.addOtherPair(builder);
        CompositeSyntheticRecordTypesHelper.addEntryOtherPair(builder);
        final RecordMetaData metaData = builder.build();
        final RecordType outer = metaData.getRecordType("OuterRecord");
        final RecordType other = metaData.getRecordType("OtherRecord");

        assertThat(syntheticNames(metaData.getSyntheticRecordTypesFromRecordTypes(List.of(outer))))
                .containsExactlyInAnyOrder(OUTER_ENTRY);
        assertThat(syntheticNames(metaData.getSyntheticRecordTypesFromRecordTypes(List.of(other))))
                .containsExactlyInAnyOrder(OTHER_PAIR);
        assertThat(syntheticNames(metaData.getSyntheticRecordTypesFromRecordTypes(List.of(outer, other))))
                .containsExactlyInAnyOrder(OUTER_ENTRY, ENTRY_OTHER, OUTER_OTHER, OUTER_OTHER_ENTRY, OTHER_PAIR, ENTRY_OTHER_PAIR);
    }

    @Test
    void indexOnConstituentOfComposedTypeSurvivesRoundTrip() {
        // An index on a plain synthetic type used as a constituent of a composed type is allowed and round trips.
        final RecordMetaDataBuilder builder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addOuterEntry(builder);
        CompositeSyntheticRecordTypesHelper.addEntryOther(builder).setRecordTypeKey("entryOtherKey");
        builder.addIndex(OUTER_ENTRY, new Index("entryIntValue", field("entry").nest("int_value")));
        final RecordMetaData metaData = builder.build();

        final RecordMetaData deserialized = roundTrip(metaData);

        final SyntheticRecordType<?> outerEntry = deserialized.getSyntheticRecordType(OUTER_ENTRY);
        final SyntheticRecordType<?> entryOther = deserialized.getSyntheticRecordType(ENTRY_OTHER);
        assertThat(outerEntry.getIndexes()).extracting(Index::getName).containsExactly("entryIntValue");
        assertThat(entryOther.getIndexes()).isEmpty();
        assertThat(entryOther.getRecordTypeKey()).isEqualTo("entryOtherKey");
        assertThat(entryOther.getConstituents().get(0).getRecordType()).isSameAs(outerEntry);
        assertThat(entryOther.getPrimaryKey()).isEqualTo(metaData.getSyntheticRecordType(ENTRY_OTHER).getPrimaryKey());
        assertThat(deserialized.recordTypesForIndex(deserialized.getIndex("entryIntValue")))
                .extracting(RecordType::getName).containsExactly(OUTER_ENTRY);
    }

    @Test
    void loadingProtoWithCycleOfSyntheticTypesFailsWithMetaDataException() {
        // A serialized cycle of synthetic types (joined parent of an unnested type that is its own constituent) is rejected.
        final RecordMetaDataBuilder builder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addOuterOther(builder);
        CompositeSyntheticRecordTypesHelper.addOuterOtherEntry(builder);
        final RecordMetaDataProto.MetaData proto = builder.build().toProto();
        final RecordMetaDataProto.MetaData.Builder cyclic = proto.toBuilder();
        final RecordMetaDataProto.JoinedRecordType.Builder outerOther = cyclic.getJoinedRecordTypesBuilderList().stream()
                .filter(type -> type.getName().equals(OUTER_OTHER))
                .findFirst()
                .orElseThrow();
        outerOther.getJoinConstituentsBuilder(0).setRecordType(OUTER_OTHER_ENTRY);

        assertThatThrownBy(() -> RecordMetaData.newBuilder()
                .addDependencies(new Descriptors.FileDescriptor[] {
                        RecordMetaDataProto.getDescriptor(),
                        RecordMetaDataOptionsProto.getDescriptor(),
                        TestRecordsNestedMapProto.getDescriptor()
                })
                .setRecords(cyclic.build())
                .build())
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic record types form a cycle through their constituents");
    }

    @Nonnull
    private static List<String> syntheticNames(@Nonnull List<SyntheticRecordType<?>> syntheticRecordTypes) {
        return syntheticRecordTypes.stream().map(RecordType::getName).collect(Collectors.toList());
    }
}
