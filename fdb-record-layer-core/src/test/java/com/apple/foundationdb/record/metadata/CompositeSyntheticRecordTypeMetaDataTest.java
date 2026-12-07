/*
 * CompositeSyntheticRecordTypeMetaDataTest.java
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
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.query.combinatorics.PartiallyOrderedSet;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.protobuf.Descriptors;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.ENTRY_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.OUTER_ENTRY;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.OUTER_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypes.OUTER_OTHER_ENTRY;
import static com.apple.foundationdb.record.metadata.Key.Expressions.concat;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static com.apple.foundationdb.record.metadata.Key.Expressions.list;
import static com.apple.foundationdb.record.metadata.Key.Expressions.recordType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the metadata of synthetic record types that have other synthetic record types as constituents.
 */
class CompositeSyntheticRecordTypeMetaDataTest {

    @Nonnull
    private static RecordMetaData fromProto(@Nonnull RecordMetaDataProto.MetaData metaDataProto) {
        return RecordMetaData.newBuilder()
                .addDependencies(new Descriptors.FileDescriptor[] {
                        RecordMetaDataProto.getDescriptor(),
                        RecordMetaDataOptionsProto.getDescriptor()
                })
                .setRecords(metaDataProto)
                .build();
    }

    @Test
    void buildJoinedTypeWithUnnestedConstituent() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterEntry(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterEntryIntValueIndex(metaDataBuilder);
        CompositeSyntheticRecordTypes.addEntryOther(metaDataBuilder);
        final RecordMetaData metaData = metaDataBuilder.build();

        final SyntheticRecordType<?> outerEntry = metaData.getSyntheticRecordType(OUTER_ENTRY);
        final JoinedRecordType entryOther = (JoinedRecordType)metaData.getSyntheticRecordType(ENTRY_OTHER);
        assertThat(outerEntry.hasSyntheticConstituent()).isFalse();
        assertThat(entryOther.hasSyntheticConstituent()).isTrue();
        assertThat(entryOther.getConstituents().get(0).getRecordType()).isSameAs(outerEntry);
        assertThat(entryOther.getStoredRecordTypes())
                .containsExactlyInAnyOrder(metaData.getRecordType("OuterRecord"), metaData.getRecordType("OtherRecord"));

        // The constituent field is a message of the inner synthetic type, in the same synthesized file.
        final Descriptors.FieldDescriptor oeField = entryOther.getDescriptor().findFieldByName("oe");
        assertThat(oeField.getMessageType()).isSameAs(outerEntry.getDescriptor());

        // The inner primary key is nested in full, as it is for a stored constituent.
        final KeyExpression innerPrimaryKey = concat(recordType(),
                list(field("outer").nest(field("rec_id")), field(UnnestedRecordType.POSITIONS_FIELD).nest("entry")));
        assertThat(outerEntry.getPrimaryKey()).isEqualTo(innerPrimaryKey);
        assertThat(entryOther.getPrimaryKey()).isEqualTo(concat(recordType(),
                list(field("oe").nest(innerPrimaryKey), field("other").nest(field("rec_id")))));
    }

    @Test
    void buildUnnestedTypeWithJoinedParent() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterOther(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterOtherEntry(metaDataBuilder);
        final RecordMetaData metaData = metaDataBuilder.build();

        final SyntheticRecordType<?> outerOther = metaData.getSyntheticRecordType(OUTER_OTHER);
        final UnnestedRecordType outerOtherEntry = (UnnestedRecordType)metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY);
        assertThat(outerOtherEntry.hasSyntheticConstituent()).isTrue();
        assertThat(outerOtherEntry.getParentConstituent().getRecordType()).isSameAs(outerOther);
        assertThat(outerOtherEntry.getStoredRecordTypes())
                .containsExactlyInAnyOrder(metaData.getRecordType("OuterRecord"), metaData.getRecordType("OtherRecord"));

        final KeyExpression innerPrimaryKey = concat(recordType(),
                list(field("outer").nest(field("rec_id")), field("other").nest(field("rec_id"))));
        assertThat(outerOther.getPrimaryKey()).isEqualTo(innerPrimaryKey);
        assertThat(outerOtherEntry.getPrimaryKey()).isEqualTo(concat(recordType(),
                list(field("oo").nest(innerPrimaryKey), field(UnnestedRecordType.POSITIONS_FIELD).nest("entry"))));
    }

    @Test
    void addConstituentByNameResolvesSyntheticType() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterEntry(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterEntryIntValueIndex(metaDataBuilder);
        final JoinedRecordTypeBuilder entryOther = metaDataBuilder.addJoinedRecordType(ENTRY_OTHER);
        final JoinedRecordTypeBuilder.JoinConstituent oe = entryOther.addConstituent("oe", OUTER_ENTRY);
        final JoinedRecordTypeBuilder.JoinConstituent other = entryOther.addConstituent("other", "OtherRecord");
        entryOther.addJoin("oe", field("entry").nest("int_value"), "other", field("rec_id"));

        assertThat(oe.isSynthetic()).isTrue();
        assertThat(oe.getRecordType()).isSameAs(metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        assertThat(other.isSynthetic()).isFalse();
        assertThat(other.getRecordType().getName()).isEqualTo("OtherRecord");
        assertThat(metaDataBuilder.build().getSyntheticRecordType(ENTRY_OTHER).hasSyntheticConstituent()).isTrue();
    }

    @Test
    void buildKeepsDependenciesOfSyntheticTypesOnTheirSyntheticConstituents() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterEntry(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterEntryIntValueIndex(metaDataBuilder);
        CompositeSyntheticRecordTypes.addEntryOther(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterOther(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterOtherEntry(metaDataBuilder);
        final PartiallyOrderedSet<String> dependencies = metaDataBuilder.build().getSyntheticRecordTypeDependencies();

        // Every synthetic type is in the order, and only synthetic constituents are dependencies.
        assertThat(dependencies.getSet()).containsExactlyInAnyOrder(OUTER_ENTRY, ENTRY_OTHER, OUTER_OTHER, OUTER_OTHER_ENTRY);
        assertThat(dependencies.getDependencyMap())
                .isEqualTo(ImmutableSetMultimap.of(ENTRY_OTHER, OUTER_ENTRY, OUTER_OTHER_ENTRY, OUTER_OTHER));
    }

    @Test
    void buildWithoutSyntheticTypesHasNoDependencies() {
        assertThat(CompositeSyntheticRecordTypes.newMetaDataBuilder().build().getSyntheticRecordTypeDependencies().isEmpty())
                .isTrue();
    }

    @Test
    void protoRoundTripResolvesSyntheticConstituentsInAnyOrder() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addAll(metaDataBuilder);
        final RecordMetaData metaData = metaDataBuilder.build();
        final RecordMetaDataProto.MetaData metaDataProto = metaData.toProto();

        // Each list holds a type whose constituent is in the other list, so neither list can be loaded first. Reversing
        // the lists also puts constituents after the types that use them.
        final RecordMetaDataProto.MetaData.Builder reversed = metaDataProto.toBuilder()
                .clearJoinedRecordTypes()
                .clearUnnestedRecordTypes();
        final List<RecordMetaDataProto.JoinedRecordType> joined = new ArrayList<>(metaDataProto.getJoinedRecordTypesList());
        Collections.reverse(joined);
        final List<RecordMetaDataProto.UnnestedRecordType> unnested = new ArrayList<>(metaDataProto.getUnnestedRecordTypesList());
        Collections.reverse(unnested);
        reversed.addAllJoinedRecordTypes(joined).addAllUnnestedRecordTypes(unnested);

        for (RecordMetaDataProto.MetaData proto : List.of(metaDataProto, reversed.build())) {
            final RecordMetaData deserialized = fromProto(proto);
            assertThat(deserialized.getSyntheticRecordTypes().keySet()).isEqualTo(metaData.getSyntheticRecordTypes().keySet());
            for (SyntheticRecordType<?> syntheticRecordType : metaData.getSyntheticRecordTypes().values()) {
                final SyntheticRecordType<?> deserializedType = deserialized.getSyntheticRecordType(syntheticRecordType.getName());
                assertThat(deserializedType.getRecordTypeKey()).isEqualTo(syntheticRecordType.getRecordTypeKey());
                assertThat(deserializedType.getPrimaryKey()).isEqualTo(syntheticRecordType.getPrimaryKey());
                assertThat(constituentTypeNames(deserializedType)).isEqualTo(constituentTypeNames(syntheticRecordType));
            }
            assertThat(deserialized.toProto()).isEqualTo(metaDataProto);
        }
    }

    @Nonnull
    private static List<String> constituentTypeNames(@Nonnull SyntheticRecordType<?> syntheticRecordType) {
        return syntheticRecordType.getConstituents().stream()
                .map(constituent -> constituent.getName() + ":" + constituent.getRecordType().getName())
                .collect(Collectors.toList());
    }

    @Test
    void buildWithCycleOfSyntheticTypesFails() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final JoinedRecordTypeBuilder first = metaDataBuilder.addJoinedRecordType("First");
        final JoinedRecordTypeBuilder second = metaDataBuilder.addJoinedRecordType("Second");
        first.addConstituent("outer", metaDataBuilder.getRecordType("OuterRecord"));
        first.addConstituent("second", second);
        second.addConstituent("other", metaDataBuilder.getRecordType("OtherRecord"));
        second.addConstituent("first", first);
        assertThatThrownBy(metaDataBuilder::build)
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic record types form a cycle through their constituents");
    }

    @Test
    void buildWithCycleThroughUnnestedTypeFails() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final JoinedRecordTypeBuilder joined = metaDataBuilder.addJoinedRecordType("Joined");
        final UnnestedRecordTypeBuilder unnested = metaDataBuilder.addUnnestedRecordType("Unnested");
        unnested.addParentConstituent("parent", joined);
        joined.addConstituent("unnested", unnested);
        joined.addConstituent("other", metaDataBuilder.getRecordType("OtherRecord"));
        assertThatThrownBy(metaDataBuilder::build)
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic record types form a cycle through their constituents");
    }

    @Test
    void buildWithSyntheticTypeAsOwnConstituentFails() {
        // The only synthetic type in the meta-data, so the cycle is not one that a topological sort would find.
        final RecordMetaDataBuilder joinedMetaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final JoinedRecordTypeBuilder joined = joinedMetaDataBuilder.addJoinedRecordType("Joined");
        joined.addConstituent("self", joined);
        assertThatThrownBy(joinedMetaDataBuilder::build)
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic record types form a cycle through their constituents");

        final RecordMetaDataBuilder unnestedMetaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final UnnestedRecordTypeBuilder unnested = unnestedMetaDataBuilder.addUnnestedRecordType("Unnested");
        unnested.addParentConstituent("self", unnested);
        assertThatThrownBy(unnestedMetaDataBuilder::build)
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic record types form a cycle through their constituents");
    }

    @Test
    void buildWithSyntheticTypeFromOtherMetaDataFails() {
        final RecordMetaDataBuilder otherMetaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final UnnestedRecordTypeBuilder otherOuterEntry = CompositeSyntheticRecordTypes.addOuterEntry(otherMetaDataBuilder);

        // This meta-data has a different type of the same name, which the constituent must not resolve to.
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterEntry(metaDataBuilder);
        final JoinedRecordTypeBuilder joined = metaDataBuilder.addJoinedRecordType("Joined");
        joined.addConstituent("oe", otherOuterEntry);
        assertThatThrownBy(metaDataBuilder::build)
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic constituent type is not part of the meta-data");
    }

    @Test
    void buildJoinIntoSyntheticConstituentWithoutIndex() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterEntry(metaDataBuilder);
        CompositeSyntheticRecordTypes.addEntryOther(metaDataBuilder);
        // Building the meta-data does not plan the joins, so the join from OtherRecord, which looks up OuterEntry
        // records by entry.int_value, does not need an index on OuterEntry.
        assertThat(metaDataBuilder.build().getSyntheticRecordType(ENTRY_OTHER)).isNotNull();
    }

    @Test
    void buildIndexesOnComposedTypes() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addAll(metaDataBuilder);
        CompositeSyntheticRecordTypes.addComposedTypeIndexes(metaDataBuilder);
        final RecordMetaData metaData = metaDataBuilder.build();
        assertThat(metaData.getSyntheticRecordType(ENTRY_OTHER).getIndexes()).hasSize(1);
        assertThat(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY).getIndexes()).hasSize(1);
    }

    @Test
    void buildJoinOfConstituentsSharingStoredTypeFails() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterEntry(metaDataBuilder);
        CompositeSyntheticRecordTypes.addOuterEntryIntValueIndex(metaDataBuilder);
        // Both constituents are made of OuterRecord records, so saving one OuterRecord would change both sides of the join.
        final JoinedRecordTypeBuilder entryOuter = metaDataBuilder.addJoinedRecordType("EntryOuter");
        entryOuter.addConstituent("oe", metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        entryOuter.addConstituent("outer", metaDataBuilder.getRecordType("OuterRecord"));
        entryOuter.addJoin("oe", field("entry").nest("int_value"), "outer", field("rec_id"));
        assertThatThrownBy(metaDataBuilder::build)
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("constituents of a joined record type with synthetic constituents share a stored record type");
    }
}
