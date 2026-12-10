/*
 * SyntheticRecordPlannerCompositeTest.java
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

package com.apple.foundationdb.record.query.plan.synthetic;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.TestRecordsNestedMapProto;
import com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.record.provider.foundationdb.FDBIndexableRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordContext;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.provider.foundationdb.FDBSyntheticRecord;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.expressions.QueryComponent;
import com.apple.foundationdb.record.query.plan.RecordQueryPlanner;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.ENTRY_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_ENTRY;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER;
import static com.apple.foundationdb.record.metadata.CompositeSyntheticRecordTypesHelper.OUTER_OTHER_ENTRY;
import static com.apple.foundationdb.record.metadata.Key.Expressions.field;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of the plans that {@link SyntheticRecordPlanner} builds for synthetic record types that have other synthetic
 * record types as constituents.
 */
class SyntheticRecordPlannerCompositeTest extends AbstractSyntheticRecordPlannerTest {

    private static final String OUTER_ENTRY_INT_VALUE_STORED_INDEX = "OuterRecord$entry_int_value";

    @Nonnull
    private static RecordMetaData compositeMetaData() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addAll(metaDataBuilder);
        return metaDataBuilder.build();
    }

    /**
     * The meta-data of {@link #compositeMetaData()} with an index on {@code OuterRecord} by the {@code int_value} of
     * each map entry.
     */
    @Nonnull
    private static RecordMetaData compositeMetaDataWithStoredEntryIndex() {
        final RecordMetaDataBuilder metaDataBuilder = CompositeSyntheticRecordTypesHelper.newMetaDataBuilder();
        CompositeSyntheticRecordTypesHelper.addAll(metaDataBuilder);
        metaDataBuilder.addIndex("OuterRecord", new Index(OUTER_ENTRY_INT_VALUE_STORED_INDEX,
                field("map").nest(field("entry", KeyExpression.FanType.FanOut).nest("int_value"))));
        return metaDataBuilder.build();
    }

    private void withStore(@Nonnull RecordMetaData metaData, @Nonnull Consumer<FDBRecordStore> test) {
        try (FDBRecordContext context = openContext()) {
            test.accept(recordStoreBuilder.setContext(context).setMetaDataProvider(metaData).create());
        }
    }

    private void withPlanner(@Nonnull BiConsumer<SyntheticRecordPlanner, RecordMetaData> test) {
        withStore(compositeMetaData(), recordStore -> test.accept(new SyntheticRecordPlanner(recordStore), recordStore.getRecordMetaData()));
    }

    private static void saveRecords(@Nonnull FDBRecordStore recordStore) {
        recordStore.saveRecord(outerRecord(1L, 10L, 100L, 200L));
        recordStore.saveRecord(outerRecord(2L, 100L, 10L, 100L));
        recordStore.saveRecord(TestRecordsNestedMapProto.OtherRecord.newBuilder().setRecId(10L).setOtherValue("other10").build());
        recordStore.saveRecord(TestRecordsNestedMapProto.OtherRecord.newBuilder().setRecId(100L).setOtherValue("other100").build());
    }

    @Nonnull
    private static TestRecordsNestedMapProto.OuterRecord outerRecord(long recId, long otherId, long... entryIntValues) {
        final TestRecordsNestedMapProto.MapRecord.Builder map = TestRecordsNestedMapProto.MapRecord.newBuilder();
        for (long entryIntValue : entryIntValues) {
            map.addEntryBuilder().setKey("k" + entryIntValue).setIntValue(entryIntValue);
        }
        return TestRecordsNestedMapProto.OuterRecord.newBuilder().setRecId(recId).setOtherId(otherId).setMap(map).build();
    }

    @Nonnull
    private static Set<Tuple> primaryKeys(@Nonnull List<? extends FDBIndexableRecord<?>> records) {
        return records.stream().map(FDBIndexableRecord::getPrimaryKey).collect(Collectors.toSet());
    }

    /**
     * Run a lookup of the records of a synthetic record type with a join condition, and check it against the records
     * of the type that satisfy the condition, as generated by a scan of the type.
     */
    @Nonnull
    private static ConstituentLookupPlan assertLookupMatchesScan(@Nonnull FDBRecordStore recordStore, @Nonnull String recordTypeName,
                                                                 @Nonnull KeyExpression expression, @Nonnull Object value) {
        return assertLookupMatchesScan(recordStore, recordTypeName, List.of(expression), List.of(value));
    }

    /**
     * Run a lookup of the records of a synthetic record type with several join conditions, each comparing an
     * expression to the value at the same position, and check it against the records of the type that satisfy them.
     */
    @Nonnull
    private static ConstituentLookupPlan assertLookupMatchesScan(@Nonnull FDBRecordStore recordStore, @Nonnull String recordTypeName,
                                                                 @Nonnull List<KeyExpression> expressions, @Nonnull List<Object> values) {
        final RecordMetaData metaData = recordStore.getRecordMetaData();
        final SyntheticRecordType<?> recordType = metaData.getSyntheticRecordType(recordTypeName);
        final List<JoinedRecordPlanner.BoundConditions> conditions = new ArrayList<>();
        EvaluationContext bindings = EvaluationContext.empty();
        for (int i = 0; i < expressions.size(); i++) {
            conditions.add(new JoinedRecordPlanner.BoundConditions(expressions.get(i),
                    new Comparisons.ParameterComparison(Comparisons.Type.EQUALS, "v" + i)));
            bindings = bindings.withBinding("v" + i, values.get(i));
        }
        final EvaluationContext context = bindings;
        final ConstituentLookupPlan lookup = new SyntheticLookupPlanner(new RecordQueryPlanner(metaData, recordStore.getRecordStoreState()))
                .plan(recordType, conditions);
        final List<FDBIndexableRecord<Message>> found = recordStore.getContext().asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                lookup.execute(recordStore, context, null, ExecuteProperties.SERIAL_EXECUTE).asList());

        final QueryComponent filter = Objects.requireNonNull(JoinedRecordPlanner.buildFilter(conditions));
        final List<FDBSyntheticRecord> expected = recordStore.getContext().asyncToSync(FDBStoreTimer.Waits.WAIT_EXECUTE_QUERY,
                new SyntheticRecordPlanner(recordStore).scanForType(recordType).execute(recordStore).asList()).stream()
                .filter(record -> Boolean.TRUE.equals(filter.eval(recordStore, context, record)))
                .collect(Collectors.toList());
        assertThat(expected).isNotEmpty();
        assertThat(found).hasSameSizeAs(expected);
        assertThat(primaryKeys(found)).isEqualTo(primaryKeys(expected));
        return lookup;
    }

    @Test
    void forTypeWithSyntheticParentChainsParentAndUnnestPlans() {
        withPlanner((planner, metaData) -> {
            final SyntheticRecordFromStoredRecordPlan plan = planner.forType(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY));
            assertThat(plan).isInstanceOf(SyntheticRecordChainPlan.class);
            final SyntheticRecordChainPlan chainPlan = (SyntheticRecordChainPlan)plan;
            // The parent records are generated from stored records first, and then unnested.
            assertThat(chainPlan.getOuterPlan()).isEqualTo(planner.forType(metaData.getSyntheticRecordType(OUTER_OTHER)));
            assertThat(chainPlan.getInnerPlan()).isInstanceOf(UnnestStoredRecordPlan.class);

            assertThat(chainPlan.getStoredRecordTypes()).isEqualTo(chainPlan.getOuterPlan().getStoredRecordTypes());
            assertThat(chainPlan.getStoredRecordTypes()).containsExactly("OuterRecord");
            assertThat(chainPlan.getSyntheticRecordTypes()).containsExactly(OUTER_OTHER_ENTRY);
            assertThat(chainPlan).hasToString(chainPlan.getOuterPlan() + " => " + chainPlan.getInnerPlan());
        });
    }

    @Test
    void chainPlansOfTheSamePlansAreEqual() {
        withPlanner((planner, metaData) -> {
            final SyntheticRecordChainPlan plan = (SyntheticRecordChainPlan)planner.forType(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY));
            final SyntheticRecordChainPlan copy = new SyntheticRecordChainPlan(plan.getOuterPlan(), plan.getInnerPlan());
            assertThat(copy).isNotSameAs(plan).isEqualTo(plan).hasSameHashCodeAs(plan);

            // Planning the type again gives a plan with the same plan hash.
            final SyntheticRecordFromStoredRecordPlan replanned = planner.forType(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY));
            for (PlanHashable.PlanHashMode mode : PlanHashable.PlanHashMode.values()) {
                assertThat(copy.planHash(mode)).as(mode.name()).isEqualTo(plan.planHash(mode));
                assertThat(replanned.planHash(mode)).as(mode.name()).isEqualTo(plan.planHash(mode));
            }
        });
    }

    @Test
    void chainPlansWithDifferentInnerOrOuterPlansDiffer() {
        withPlanner((planner, metaData) -> {
            final SyntheticRecordChainPlan plan = (SyntheticRecordChainPlan)planner.forType(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY));
            final SyntheticRecordFromStoredRecordPlan otherPlan = planner.forType(metaData.getSyntheticRecordType(OUTER_ENTRY));
            final SyntheticRecordChainPlan otherOuter = new SyntheticRecordChainPlan(otherPlan, plan.getInnerPlan());
            final SyntheticRecordChainPlan otherInner = new SyntheticRecordChainPlan(plan.getOuterPlan(), otherPlan);
            assertThat(plan)
                    .isNotEqualTo(otherOuter)
                    .isNotEqualTo(otherInner)
                    .isNotEqualTo(plan.getOuterPlan())
                    .isNotEqualTo(null);
            for (PlanHashable.PlanHashMode mode : PlanHashable.PlanHashMode.values()) {
                assertThat(otherOuter.planHash(mode)).as(mode.name()).isNotEqualTo(plan.planHash(mode));
                assertThat(otherInner.planHash(mode)).as(mode.name()).isNotEqualTo(plan.planHash(mode));
            }
        });
    }

    @Test
    void unnestPlanHashDependsOnParentType() {
        withPlanner((planner, metaData) -> {
            // OuterEntry unnests stored OuterRecords, and OuterOtherEntry unnests synthetic OuterOther records.
            final SyntheticRecordFromStoredRecordPlan storedParentPlan = planner.forType(metaData.getSyntheticRecordType(OUTER_ENTRY));
            final SyntheticRecordFromStoredRecordPlan syntheticParentPlan =
                    ((SyntheticRecordChainPlan)planner.forType(metaData.getSyntheticRecordType(OUTER_OTHER_ENTRY))).getInnerPlan();
            assertThat(storedParentPlan).isInstanceOf(UnnestStoredRecordPlan.class);
            assertThat(syntheticParentPlan).isInstanceOf(UnnestStoredRecordPlan.class);

            final SyntheticRecordFromStoredRecordPlan replanned = planner.forType(metaData.getSyntheticRecordType(OUTER_ENTRY));
            for (PlanHashable.PlanHashMode mode : PlanHashable.PlanHashMode.values()) {
                assertThat(replanned.planHash(mode)).as(mode.name()).isEqualTo(storedParentPlan.planHash(mode));
                assertThat(syntheticParentPlan.planHash(mode)).as(mode.name()).isNotEqualTo(storedParentPlan.planHash(mode));
            }
        });
    }

    @Test
    void joinToSyntheticConstituentGeneratesItsRecordsFromStoredRecords() {
        withPlanner((planner, metaData) -> {
            final JoinedRecordType entryOther = (JoinedRecordType)metaData.getSyntheticRecordType(ENTRY_OTHER);
            // Join from OtherRecord to OuterEntry: OuterEntry records are generated from the OuterRecord records that
            // have a map entry with that int_value, and no index on OuterEntry is used.
            final JoinedRecordPlan plan = (JoinedRecordPlan)planner.forJoinConstituent(entryOther, entryOther.getConstituents().get(1));
            assertThat(plan.getLookups()).hasSize(1);
            final SyntheticLookupPlan lookup = (SyntheticLookupPlan)plan.getLookups().get(0);
            assertThat(lookup.getPlan()).isInstanceOf(UnnestStoredRecordPlan.class);
            assertThat(lookup.getFilter()).isNotNull();
            final QueryLookupPlan seedLookup = (QueryLookupPlan)lookup.getSeed();
            assertThat(seedLookup.getQuery().getUsedIndexes()).isEmpty();
            assertThat(seedLookup.getQuery()).hasToString(seedLookup.toString());
        });
    }

    @Test
    void joinToSyntheticConstituentUsesIndexOnStoredType() {
        withStore(compositeMetaDataWithStoredEntryIndex(), recordStore -> {
            final JoinedRecordType entryOther = (JoinedRecordType)recordStore.getRecordMetaData().getSyntheticRecordType(ENTRY_OTHER);
            final JoinedRecordPlan plan = (JoinedRecordPlan)new SyntheticRecordPlanner(recordStore)
                    .forJoinConstituent(entryOther, entryOther.getConstituents().get(1));
            final QueryLookupPlan seedLookup = (QueryLookupPlan)((SyntheticLookupPlan)plan.getLookups().get(0)).getSeed();
            assertThat(seedLookup.getQuery().getUsedIndexes()).containsExactly(OUTER_ENTRY_INT_VALUE_STORED_INDEX);
        });
    }

    @Test
    void lookupOfUnnestedTypeWithJoinedParentByJoinedField() {
        withStore(compositeMetaData(), recordStore -> {
            saveRecords(recordStore);
            // OuterOtherEntry records are generated from OuterOther records, which are generated from the OtherRecord
            // records with that other_value, joined to OuterRecord.
            final SyntheticLookupPlan lookup = (SyntheticLookupPlan)assertLookupMatchesScan(recordStore, OUTER_OTHER_ENTRY,
                    field("oo").nest(field("other").nest("other_value")), "other10");
            assertThat(lookup.getPlan()).isInstanceOf(UnnestStoredRecordPlan.class);
            final SyntheticLookupPlan parentLookup = (SyntheticLookupPlan)lookup.getSeed();
            assertThat(parentLookup.getPlan()).isInstanceOf(JoinedRecordPlan.class);
            assertThat(((JoinedRecordPlan)parentLookup.getPlan()).getJoinedTypes().get(0).constituent.getName()).isEqualTo("other");
            assertThat(parentLookup.getSeed()).isInstanceOf(QueryLookupPlan.class);
        });
    }

    @Test
    void lookupOfUnnestedTypeWithJoinedParentByNestedField() {
        withStore(compositeMetaData(), recordStore -> {
            saveRecords(recordStore);
            // A condition on the nested entry is pushed down to the OuterRecord constituent of the OuterOther parent.
            final SyntheticLookupPlan lookup = (SyntheticLookupPlan)assertLookupMatchesScan(recordStore, OUTER_OTHER_ENTRY,
                    field("entry").nest("int_value"), 100L);
            final SyntheticLookupPlan parentLookup = (SyntheticLookupPlan)lookup.getSeed();
            assertThat(((JoinedRecordPlan)parentLookup.getPlan()).getJoinedTypes().get(0).constituent.getName()).isEqualTo("outer");
            assertThat(parentLookup.getSeed()).isInstanceOf(QueryLookupPlan.class);
        });
    }

    @Test
    void lookupOfJoinedTypeWithUnnestedConstituent() {
        withStore(compositeMetaData(), recordStore -> {
            saveRecords(recordStore);
            // A condition on the stored constituent starts the lookup there.
            final SyntheticLookupPlan byOther = (SyntheticLookupPlan)assertLookupMatchesScan(recordStore, ENTRY_OTHER,
                    field("other").nest("other_value"), "other100");
            assertThat(byOther.getSeed()).isInstanceOf(QueryLookupPlan.class);
            // A condition on the synthetic constituent starts the lookup from its stored records.
            final SyntheticLookupPlan byEntry = (SyntheticLookupPlan)assertLookupMatchesScan(recordStore, ENTRY_OTHER,
                    field("oe").nest(field("entry").nest("key")), "k100");
            assertThat(byEntry.getSeed()).isInstanceOf(SyntheticLookupPlan.class);
        });
    }

    @Test
    void lookupOfJoinedTypeStartsFromStoredConstituentBeforeOneWithMoreConditions() {
        withStore(compositeMetaData(), recordStore -> {
            saveRecords(recordStore);
            // The synthetic constituent has two conditions and the stored one only one, but the lookup still starts from
            // the stored constituent, whose records are queried directly.
            final SyntheticLookupPlan lookup = (SyntheticLookupPlan)assertLookupMatchesScan(recordStore, ENTRY_OTHER,
                    List.of(field("oe").nest(field("entry").nest("key")),
                            field("oe").nest(field("entry").nest("int_value")),
                            field("other").nest("other_value")),
                    List.of("k100", 100L, "other100"));
            assertThat(lookup.getSeed()).isInstanceOf(QueryLookupPlan.class);
            assertThat(lookup.getPlan().getStoredRecordTypes()).containsExactly("OtherRecord");
        });
    }

    @Test
    void lookupOfJoinedTypeStartsFromStoredConstituentWithMostConditions() {
        withStore(compositeMetaData(), recordStore -> {
            saveRecords(recordStore);
            // Both constituents are stored, and OtherRecord has more conditions, although OuterRecord is declared first.
            final SyntheticLookupPlan lookup = (SyntheticLookupPlan)assertLookupMatchesScan(recordStore, OUTER_OTHER,
                    List.of(field("outer").nest("rec_id"),
                            field("other").nest("rec_id"),
                            field("other").nest("other_value")),
                    List.of(2L, 100L, "other100"));
            assertThat(lookup.getPlan().getStoredRecordTypes()).containsExactly("OtherRecord");
        });
    }

    @Test
    void lookupPlansCompareAndHashByTheirParts() {
        withPlanner((planner, metaData) -> {
            final JoinedRecordType entryOther = (JoinedRecordType)metaData.getSyntheticRecordType(ENTRY_OTHER);
            final SyntheticLookupPlan lookup = (SyntheticLookupPlan)((JoinedRecordPlan)planner
                    .forJoinConstituent(entryOther, entryOther.getConstituents().get(1))).getLookups().get(0);
            final QueryLookupPlan seedLookup = (QueryLookupPlan)lookup.getSeed();

            final QueryLookupPlan sameSeed = new QueryLookupPlan(seedLookup.getQuery());
            assertThat(sameSeed).isNotSameAs(seedLookup).isEqualTo(seedLookup).hasSameHashCodeAs(seedLookup).isNotEqualTo(null);
            final SyntheticLookupPlan same = new SyntheticLookupPlan(sameSeed, lookup.getPlan(), lookup.getFilter());
            assertThat(same).isEqualTo(lookup).hasSameHashCodeAs(lookup).hasToString(lookup.toString());
            final SyntheticLookupPlan unfiltered = new SyntheticLookupPlan(seedLookup, lookup.getPlan(), null);
            assertThat(unfiltered).isNotEqualTo(lookup).isNotEqualTo(seedLookup).isNotEqualTo(null);
            assertThat(lookup.toString()).contains(seedLookup.toString()).contains(" => ").contains(" | ");
            for (PlanHashable.PlanHashMode mode : PlanHashable.PlanHashMode.values()) {
                // A stored lookup hashes as its query, so joins of stored types keep their plan hashes.
                assertThat(seedLookup.planHash(mode)).as(mode.name()).isEqualTo(seedLookup.getQuery().planHash(mode));
                assertThat(same.planHash(mode)).as(mode.name()).isEqualTo(lookup.planHash(mode));
                assertThat(unfiltered.planHash(mode)).as(mode.name()).isNotEqualTo(lookup.planHash(mode));
            }
        });
    }

    @Test
    void joinOfStoredTypesLooksUpWithQueries() {
        withPlanner((planner, metaData) -> {
            final JoinedRecordPlan plan = (JoinedRecordPlan)planner.forType(metaData.getSyntheticRecordType(OUTER_OTHER));
            for (ConstituentLookupPlan lookup : plan.getLookups()) {
                assertThat(lookup).isInstanceOf(QueryLookupPlan.class);
                assertThat(lookup).hasToString(((QueryLookupPlan)lookup).getQuery().toString());
            }
        });
    }
}
