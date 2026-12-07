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
import static com.apple.foundationdb.record.metadata.Key.Expressions.value;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the meta-data of synthetic record types that have other synthetic record types as constituents.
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

        // The inner primary key is nested in full, with its record type key as a literal.
        final KeyExpression innerPrimaryKey = concat(value(outerEntry.getRecordTypeKey()),
                list(field("outer").nest(field("rec_id")), field(UnnestedRecordType.POSITIONS_FIELD).nest("entry")));
        assertThat(outerEntry.getPrimaryKeyAsConstituent()).isEqualTo(innerPrimaryKey);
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

        final KeyExpression innerPrimaryKey = concat(value(outerOther.getRecordTypeKey()),
                list(field("outer").nest(field("rec_id")), field("other").nest(field("rec_id"))));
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
        assertThat(oe.getSyntheticRecordType()).isSameAs(metaDataBuilder.getSyntheticRecordType(OUTER_ENTRY));
        assertThatThrownBy(oe::getRecordType).isInstanceOf(MetaDataException.class);
        assertThat(other.isSynthetic()).isFalse();
        assertThat(other.getRecordTypeName()).isEqualTo("OtherRecord");
        assertThat(metaDataBuilder.build().getSyntheticRecordType(ENTRY_OTHER).hasSyntheticConstituent()).isTrue();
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
                .hasMessageContaining("synthetic record types form a cycle through their constituents")
                .satisfies(e -> assertThat(((MetaDataException)e).getLogInfo()).containsValue("First -> Second -> First"));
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
                .satisfies(e -> assertThat(((MetaDataException)e).getLogInfo()).containsValue("Joined -> Unnested -> Joined"));
    }

    @Test
    void addSyntheticTypeAsOwnConstituentFails() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final JoinedRecordTypeBuilder joined = metaDataBuilder.addJoinedRecordType("Joined");
        assertThatThrownBy(() -> joined.addConstituent("self", joined))
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic record type cannot be a constituent of itself");
        final UnnestedRecordTypeBuilder unnested = metaDataBuilder.addUnnestedRecordType("Unnested");
        assertThatThrownBy(() -> unnested.addParentConstituent("self", unnested))
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic record type cannot be a constituent of itself");
    }

    @Test
    void addSyntheticTypeFromOtherMetaDataFails() {
        final RecordMetaDataBuilder otherMetaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final UnnestedRecordTypeBuilder otherOuterEntry = CompositeSyntheticRecordTypes.addOuterEntry(otherMetaDataBuilder);
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        final JoinedRecordTypeBuilder joined = metaDataBuilder.addJoinedRecordType("Joined");
        assertThatThrownBy(() -> joined.addConstituent("oe", otherOuterEntry))
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("synthetic constituent type belongs to a different meta-data builder");
    }

    @Test
    void buildJoinIntoSyntheticConstituentWithoutIndexFails() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypes.newMetaDataBuilder();
        CompositeSyntheticRecordTypes.addOuterEntry(metaDataBuilder);
        CompositeSyntheticRecordTypes.addEntryOther(metaDataBuilder);
        // Joining from OtherRecord has to look up OuterEntry records by entry.int_value, and there is no index for that.
        assertThatThrownBy(metaDataBuilder::build)
                .isInstanceOf(MetaDataException.class)
                .hasMessageContaining("cannot plan joins of joined record type from constituent");
        CompositeSyntheticRecordTypes.addOuterEntryIntValueIndex(metaDataBuilder);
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
