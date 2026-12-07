/*
 * SyntheticRecordPlanner.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2018 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.RecordCoreArgumentException;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordStoreState;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.JoinedRecordType;
import com.apple.foundationdb.record.metadata.MetaDataException;
import com.apple.foundationdb.record.metadata.RecordType;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.metadata.UnnestedRecordType;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoreTimer;
import com.apple.foundationdb.record.query.RecordQuery;
import com.apple.foundationdb.record.query.plan.RecordQueryPlanner;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A planner for {@link SyntheticRecordPlan} and {@link SyntheticRecordFromStoredRecordPlan} plans.
 *
 * <p>The planner is invoked when plans are needed for index maintenance, either to generate all synthetic
 * records for rebuilding a whole index or to generate affected synthetic records when a stored record
 * is modified (the {@code FromStoredRecord} case). The planner is initialized with a {@link RecordMetaData},
 * for getting synthetic record type definitions (such as the joins that make up a joined record type) and
 * a {@link RecordQueryPlanner}, which is used to plan the underlying scans of stored records from which the
 * records to be indexed can be synthesized.
 */
@API(API.Status.INTERNAL)
public class SyntheticRecordPlanner {

    @Nonnull
    private final FDBRecordStore recordStore;
    @Nonnull
    private final RecordMetaData recordMetaData;
    @Nonnull
    private final RecordQueryPlanner queryPlanner;
    @Nullable
    private final FDBStoreTimer timer;

    /**
     * Initialize a new planner.
     *
     * @param store the record store to plan against
     * @param planner query planner to use when constructing plans to resolve join partners
     */
    public SyntheticRecordPlanner(@Nonnull FDBRecordStore store, @Nonnull RecordQueryPlanner planner) {
        this.recordStore = store;
        this.recordMetaData = store.getRecordMetaData();
        this.queryPlanner = planner;
        this.timer = store.getTimer();
    }

    /**
     * Initialize a new planner.
     *
     * @param store a record store
     */
    public SyntheticRecordPlanner(@Nonnull FDBRecordStore store) {
        this(store, new RecordQueryPlanner(store.getRecordMetaData(), store.getRecordStoreState()));
    }

    /**
     * Validate that the joins of a joined record type can be planned from each of its constituents. Joining to a
     * constituent of another synthetic record type queries records of that type, which needs an index on it that
     * can evaluate the join condition, because synthetic records cannot be scanned.
     *
     * @param metaData the meta-data the joined record type belongs to
     * @param joinedRecordType the joined record type
     * @throws com.apple.foundationdb.record.metadata.MetaDataException if a join cannot be planned
     */
    public static void validateJoinedRecordType(@Nonnull RecordMetaData metaData, @Nonnull JoinedRecordType joinedRecordType) {
        // Plan as if every index were readable. Whether an index is readable in a particular store is checked when
        // that store plans the join.
        final RecordQueryPlanner planner = new RecordQueryPlanner(metaData, new RecordStoreState(null, null));
        for (JoinedRecordType.JoinConstituent joinConstituent : joinedRecordType.getConstituents()) {
            try {
                new JoinedRecordPlanner(joinedRecordType, planner).plan(joinConstituent);
            } catch (RecordCoreException e) {
                throw new MetaDataException("cannot plan joins of joined record type from constituent", e)
                        .addLogInfo(LogMessageKeys.RECORD_TYPE, joinedRecordType.getName())
                        .addLogInfo(LogMessageKeys.CONSTITUENT, joinConstituent.getName());
            }
        }
    }

    /**
     * Validate that the synthetic records of a type can be generated from changes to any stored record with the given
     * index states. Joining to a constituent whose type is another synthetic record type looks up its records with an
     * index on that type, which must be readable. This checks every join that generates records of the given type,
     * including through the synthetic record types of its constituents. Joins to stored records need no index, as
     * stored records can be scanned instead.
     *
     * @param metaData the meta-data the synthetic record type belongs to
     * @param recordStoreState the index states to plan with
     * @param syntheticRecordType the synthetic record type whose records are generated
     * @throws RecordCoreException if a join to a constituent of a synthetic record type cannot be planned
     */
    @API(API.Status.INTERNAL)
    public static void validateLookupIndexes(@Nonnull RecordMetaData metaData, @Nonnull RecordStoreState recordStoreState,
                                             @Nonnull SyntheticRecordType<?> syntheticRecordType) {
        if (!syntheticRecordType.hasSyntheticConstituent()) {
            return;
        }
        final RecordQueryPlanner planner = new RecordQueryPlanner(metaData, recordStoreState);
        validateLookupIndexes(planner, syntheticRecordType, new HashSet<>());
    }

    private static void validateLookupIndexes(@Nonnull RecordQueryPlanner planner, @Nonnull SyntheticRecordType<?> syntheticRecordType,
                                              @Nonnull Set<String> visited) {
        if (!syntheticRecordType.hasSyntheticConstituent() || !visited.add(syntheticRecordType.getName())) {
            return;
        }
        for (SyntheticRecordType.Constituent constituent : syntheticRecordType.getConstituents()) {
            if (constituent.getRecordType() instanceof SyntheticRecordType<?>) {
                validateLookupIndexes(planner, (SyntheticRecordType<?>)constituent.getRecordType(), visited);
            }
        }
        if (syntheticRecordType instanceof JoinedRecordType) {
            final JoinedRecordType joinedRecordType = (JoinedRecordType)syntheticRecordType;
            for (JoinedRecordType.JoinConstituent joinConstituent : joinedRecordType.getConstituents()) {
                new JoinedRecordPlanner(joinedRecordType, planner).plan(joinConstituent);
            }
        }
    }

    /**
     * Get the record types of an index that are synthetic record types with other synthetic record types as
     * constituents.
     *
     * @param metaData the meta-data the index belongs to
     * @param index an index
     * @return the synthetic record types of the index that have synthetic constituents
     */
    @API(API.Status.INTERNAL)
    @Nonnull
    public static List<SyntheticRecordType<?>> composedRecordTypesForIndex(@Nonnull RecordMetaData metaData, @Nonnull Index index) {
        final List<SyntheticRecordType<?>> composedTypes = new ArrayList<>();
        for (RecordType recordType : metaData.recordTypesForIndex(index)) {
            if (recordType instanceof SyntheticRecordType<?> && ((SyntheticRecordType<?>)recordType).hasSyntheticConstituent()) {
                composedTypes.add((SyntheticRecordType<?>)recordType);
            }
        }
        return composedTypes;
    }

    /**
     * Get the depth of a record type among synthetic record types: zero for a stored record type, and one more than the
     * greatest depth of the types of its constituents for a synthetic record type.
     *
     * @param recordType a record type
     * @return the depth of the record type
     */
    @API(API.Status.INTERNAL)
    public static int depth(@Nonnull RecordType recordType) {
        if (!(recordType instanceof SyntheticRecordType<?>)) {
            return 0;
        }
        int maxConstituentDepth = 0;
        for (SyntheticRecordType.Constituent constituent : ((SyntheticRecordType<?>)recordType).getConstituents()) {
            maxConstituentDepth = Math.max(maxConstituentDepth, depth(constituent.getRecordType()));
        }
        return maxConstituentDepth + 1;
    }

    /**
     * Construct a plan for generating all synthetic records of a given type.
     *
     * <p>The generated records will derive from some stored record in a record store.
     *
     * @param syntheticRecordType the synthetic record type
     * @return a plan that can be applied to a record store to generate synthetic records
     */
    @Nonnull
    public SyntheticRecordPlan scanForType(@Nonnull SyntheticRecordType<?> syntheticRecordType) {
        final SyntheticRecordFromStoredRecordPlan fromRecord = forType(syntheticRecordType);
        // Query to get all records of the needed type(s).
        RecordQueryPlan query = queryPlanner.plan(RecordQuery.newBuilder().setRecordTypes(fromRecord.getStoredRecordTypes()).build());
        return new SyntheticRecordScanPlan(query, fromRecord, true); // TODO: better needDistinct calculation
    }

    /**
     * Construct a plan for generating all synthetic records of a given type.
     *
     * <p>The generated records will derive from some stored record in a record store.
     *
     * @param syntheticRecordType the synthetic record type
     * @return a plan that can be applied to a record store to generate synthetic records
     */
    @Nonnull
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public SyntheticRecordFromStoredRecordPlan forType(@Nonnull SyntheticRecordType<?> syntheticRecordType) {
        if (syntheticRecordType.getRecordMetaData() != recordMetaData) {
            throw mismatchedMetaData();
        }
        if (syntheticRecordType instanceof JoinedRecordType) {
            return forType((JoinedRecordType)syntheticRecordType);
        }
        if (syntheticRecordType instanceof UnnestedRecordType) {
            return forType((UnnestedRecordType)syntheticRecordType);
        }
        throw unknownSyntheticType(syntheticRecordType);
    }

    /**
     * Construct a plan for generating all joined records of a given type.
     *
     * <p>The generated records will derive from stored records in a record store.
     *
     * @param joinedRecordType the joined record type
     * @return a plan that can be applied to a record store to generate joined records
     */
    @Nonnull
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public SyntheticRecordFromStoredRecordPlan forType(@Nonnull JoinedRecordType joinedRecordType) {
        if (joinedRecordType.getRecordMetaData() != recordMetaData) {
            throw mismatchedMetaData();
        }
        // If there is some constituent that isn't outer-joined, then we can start with it.
        final List<JoinedRecordType.JoinConstituent> seedConstituents = seedConstituents(joinedRecordType);
        if (seedConstituents.size() == 1 && !seedConstituents.get(0).isOuterJoined()) {
            return forSeedConstituent(joinedRecordType, seedConstituents.get(0));
        } else {
            Multimap<String, SyntheticRecordFromStoredRecordPlan> byType = ArrayListMultimap.create();
            for (JoinedRecordType.JoinConstituent joinConstituent : seedConstituents) {
                addToByType(byType, joinedRecordType, joinConstituent);
            }
            return createByType(byType);
        }
    }

    /**
     * Get the constituents from which all records of a joined record type are generated. That is a single constituent
     * that is not outer-joined, if there is one, preferring one of a stored record type, so that generating the
     * records starts from stored records rather than from synthetic records that first need to be generated
     * themselves. If every constituent is outer-joined, records are generated from each of them.
     *
     * @param joinedRecordType the joined record type
     * @return the constituents to generate all records of the type from
     */
    @Nonnull
    private static List<JoinedRecordType.JoinConstituent> seedConstituents(@Nonnull JoinedRecordType joinedRecordType) {
        JoinedRecordType.JoinConstituent syntheticSeed = null;
        for (JoinedRecordType.JoinConstituent joinConstituent : joinedRecordType.getConstituents()) {
            if (!joinConstituent.isOuterJoined()) {
                if (!joinConstituent.getRecordType().isSynthetic()) {
                    return Collections.singletonList(joinConstituent);
                }
                if (syntheticSeed == null) {
                    syntheticSeed = joinConstituent;
                }
            }
        }
        if (syntheticSeed != null) {
            return Collections.singletonList(syntheticSeed);
        }
        return joinedRecordType.getConstituents();
    }

    /**
     * Construct a plan for generating all joined records of a type from the records of one of its constituents. For a
     * constituent of a synthetic record type, the plan generates the constituent's records from stored records first.
     */
    @Nonnull
    private SyntheticRecordFromStoredRecordPlan forSeedConstituent(@Nonnull JoinedRecordType joinedRecordType,
                                                                   @Nonnull JoinedRecordType.JoinConstituent joinConstituent) {
        final SyntheticRecordFromStoredRecordPlan plan = forJoinConstituent(joinedRecordType, joinConstituent);
        final RecordType constituentType = joinConstituent.getRecordType();
        if (constituentType.isSynthetic()) {
            return new SyntheticRecordChainPlan(forType((SyntheticRecordType<?>)constituentType), plan);
        }
        return plan;
    }

    @Nonnull
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public SyntheticRecordFromStoredRecordPlan forType(@Nonnull UnnestedRecordType unnestedRecordType) {
        if (unnestedRecordType.getRecordMetaData() != recordMetaData) {
            throw mismatchedMetaData();
        }
        final SyntheticRecordFromStoredRecordPlan plan = new UnnestStoredRecordPlan(unnestedRecordType);
        final RecordType parentType = unnestedRecordType.getParentConstituent().getRecordType();
        if (parentType.isSynthetic()) {
            // Generate the synthetic parent records first, and unnest each of them.
            return new SyntheticRecordChainPlan(forType((SyntheticRecordType<?>)parentType), plan);
        }
        return plan;
    }

    /**
     * Construct a plan for generating synthetic records from a record of a given stored record type.
     *
     * <p>The generated records will derive from the stored record.
     *
     * <p>Used when the record is updated to find synthetic records whose indexes need to be updated.
     *
     * @param storedRecordType the stored record type
     * @param onlyIfIndexed only include synthetic types on which indexes are defined
     * @return a plan that can be applied to a record of the given type to generate synthetic records or {@code null} if
     * no indexed synthetic types include the given stored record type.
     */
    @Nullable
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public SyntheticRecordFromStoredRecordPlan fromStoredType(@Nonnull RecordType storedRecordType, boolean onlyIfIndexed) {
        if (storedRecordType.getRecordMetaData() != recordMetaData) {
            throw mismatchedMetaData();
        }
        if (storedRecordType.isSynthetic()) {
            throw new RecordCoreArgumentException("Record type is not a stored record type");
        }
        List<SyntheticRecordFromStoredRecordPlan> subPlans = new ArrayList<>();
        Set<String> syntheticRecordTypes = new HashSet<>();
        boolean needDistinct = false;
        for (SyntheticRecordType<?> syntheticRecordType : recordMetaData.getSyntheticRecordTypes().values()) {
            if (onlyIfIndexed && allIndexesDisabled(syntheticRecordType)) {
                continue;
            }
            if (timer != null) {
                timer.increment(FDBStoreTimer.Counts.PLAN_SYNTHETIC_TYPE);
            }
            for (SyntheticRecordType.Constituent constituent : syntheticRecordType.getConstituents()) {
                if (constituent.getRecordType() == storedRecordType) {
                    final SyntheticRecordFromStoredRecordPlan subPlan;
                    if (syntheticRecordType instanceof JoinedRecordType) {
                        subPlan = forJoinConstituent((JoinedRecordType)syntheticRecordType, (JoinedRecordType.JoinConstituent)constituent);
                    } else if (syntheticRecordType instanceof UnnestedRecordType) {
                        subPlan = forUnnestedConstituent((UnnestedRecordType) syntheticRecordType, (UnnestedRecordType.NestedConstituent) constituent);
                    } else {
                        throw unknownSyntheticType(syntheticRecordType);
                    }
                    subPlans.add(subPlan);
                    if (!syntheticRecordTypes.add(syntheticRecordType.getName())) {
                        // There is more than one path to some synthetic record type (e.g., self-join), so might be dupes.
                        needDistinct = true;
                    }
                }
            }
        }
        if (subPlans.isEmpty()) {
            return null;
        } else if (subPlans.size() == 1) {
            return subPlans.get(0);
        } else {
            return new SyntheticRecordConcatPlan(subPlans, needDistinct);
        }
    }

    /**
     * Construct a plan for generating the synthetic records affected by a change to a record of a stored record type,
     * when the meta-data has synthetic record types with synthetic constituents.
     *
     * <p>A change to a stored record affects the records of every synthetic record type that has a constituent of
     * that stored type, and in turn those of every synthetic record type that has a constituent of an affected
     * synthetic type. The plan has a step for each affected type that has an index that is not disabled, and for
     * each affected type that such a type is generated from.</p>
     *
     * @param storedRecordType the type of the changed stored record
     * @return a plan for generating the affected synthetic records, or {@code null} if no index needs them
     */
    @Nullable
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public SyntheticRecordMaintenancePlan forRecordMaintenance(@Nonnull RecordType storedRecordType) {
        if (storedRecordType.getRecordMetaData() != recordMetaData) {
            throw mismatchedMetaData();
        }
        if (storedRecordType.isSynthetic()) {
            throw new RecordCoreArgumentException("Record type is not a stored record type");
        }
        final List<SyntheticRecordType<?>> orderedTypes = syntheticRecordTypesInDependencyOrder(recordMetaData);
        final Set<String> affectedTypes = new HashSet<>();
        affectedTypes.add(storedRecordType.getName());
        for (SyntheticRecordType<?> syntheticRecordType : orderedTypes) {
            if (syntheticRecordType.getConstituents().stream().anyMatch(constituent -> affectedTypes.contains(constituent.getRecordType().getName()))) {
                affectedTypes.add(syntheticRecordType.getName());
            }
        }
        // A type is needed if it is maintained, or if a needed type is generated from it. Visiting dependents before
        // the types they depend on decides every dependent first.
        final Set<String> neededTypes = new HashSet<>();
        final Set<String> constituentTypesOfNeeded = new HashSet<>();
        for (int i = orderedTypes.size() - 1; i >= 0; i--) {
            final SyntheticRecordType<?> syntheticRecordType = orderedTypes.get(i);
            if (affectedTypes.contains(syntheticRecordType.getName())
                    && (!allIndexesDisabled(syntheticRecordType) || constituentTypesOfNeeded.contains(syntheticRecordType.getName()))) {
                neededTypes.add(syntheticRecordType.getName());
                for (SyntheticRecordType.Constituent constituent : syntheticRecordType.getConstituents()) {
                    constituentTypesOfNeeded.add(constituent.getRecordType().getName());
                }
            }
        }
        final List<SyntheticRecordMaintenancePlan.Step> steps = new ArrayList<>();
        for (SyntheticRecordType<?> syntheticRecordType : orderedTypes) {
            if (!neededTypes.contains(syntheticRecordType.getName())) {
                continue;
            }
            if (timer != null) {
                timer.increment(FDBStoreTimer.Counts.PLAN_SYNTHETIC_TYPE);
            }
            final List<SyntheticRecordMaintenancePlan.Source> sources = new ArrayList<>();
            for (SyntheticRecordType.Constituent constituent : syntheticRecordType.getConstituents()) {
                final RecordType constituentType = constituent.getRecordType();
                if (constituentType == storedRecordType || neededTypes.contains(constituentType.getName())) {
                    sources.add(new SyntheticRecordMaintenancePlan.Source(constituentType.getName(),
                            forConstituent(syntheticRecordType, constituent)));
                }
            }
            steps.add(new SyntheticRecordMaintenancePlan.Step(syntheticRecordType, !allIndexesDisabled(syntheticRecordType), sources));
        }
        return steps.isEmpty() ? null : new SyntheticRecordMaintenancePlan(steps);
    }

    @Nonnull
    private SyntheticRecordFromStoredRecordPlan forConstituent(@Nonnull SyntheticRecordType<?> syntheticRecordType,
                                                               @Nonnull SyntheticRecordType.Constituent constituent) {
        if (syntheticRecordType instanceof JoinedRecordType) {
            return forJoinConstituent((JoinedRecordType)syntheticRecordType, (JoinedRecordType.JoinConstituent)constituent);
        } else if (syntheticRecordType instanceof UnnestedRecordType) {
            return forUnnestedConstituent((UnnestedRecordType)syntheticRecordType, (UnnestedRecordType.NestedConstituent)constituent);
        } else {
            throw unknownSyntheticType(syntheticRecordType);
        }
    }

    /**
     * Get the synthetic record types of some meta-data ordered so that each comes after the synthetic types of its
     * constituents.
     */
    @Nonnull
    private static List<SyntheticRecordType<?>> syntheticRecordTypesInDependencyOrder(@Nonnull RecordMetaData metaData) {
        final List<SyntheticRecordType<?>> ordered = new ArrayList<>(metaData.getSyntheticRecordTypes().size());
        final Set<String> visited = new HashSet<>();
        for (SyntheticRecordType<?> syntheticRecordType : metaData.getSyntheticRecordTypes().values()) {
            addInDependencyOrder(syntheticRecordType, visited, ordered);
        }
        return ordered;
    }

    private static void addInDependencyOrder(@Nonnull SyntheticRecordType<?> syntheticRecordType, @Nonnull Set<String> visited,
                                             @Nonnull List<SyntheticRecordType<?>> ordered) {
        // The meta-data has been validated to have no cycles among synthetic record types.
        if (!visited.add(syntheticRecordType.getName())) {
            return;
        }
        for (SyntheticRecordType.Constituent constituent : syntheticRecordType.getConstituents()) {
            if (constituent.getRecordType() instanceof SyntheticRecordType<?>) {
                addInDependencyOrder((SyntheticRecordType<?>)constituent.getRecordType(), visited, ordered);
            }
        }
        ordered.add(syntheticRecordType);
    }

    private boolean allIndexesDisabled(SyntheticRecordType<?> syntheticRecordType) {
        return allIndexesDisabled(syntheticRecordType.getIndexes()) && allIndexesDisabled(syntheticRecordType.getMultiTypeIndexes());
    }

    private boolean allIndexesDisabled(@Nonnull Collection<Index> indexes) {
        if (indexes.isEmpty()) {
            return true;
        }
        return indexes.stream().allMatch(index -> recordStore.getIndexState(index).isDisabled());
    }

    /**
     * Determine what stored record types would be need to scanned in order to rebuild a given index.
     *
     * <p>From those scans, queries will be executed to load other record types to complete the synthesis.
     *
     * <p>In cases such as full outer join, there is no single record type from which all joins can be produced.
     *
     * @param recordMetaData meta-data containing the synthetic record type
     * @param index the index that needs to be built
     * @param recordTypes a subset of the index's record types or {@code null} for all
     * @return a set of stored record types that are sufficient to generate the synthesized records for the index
     */
    public static Set<RecordType> storedRecordTypesForIndex(@Nonnull RecordMetaData recordMetaData, @Nonnull Index index, @Nullable Collection<RecordType> recordTypes) {
        if (recordTypes == null) {
            recordTypes = recordMetaData.recordTypesForIndex(index);
        }
        Set<RecordType> result = new HashSet<>();
        for (RecordType recordType : recordTypes) {
            addSeedRecordTypes(recordType, result);
        }
        return result;
    }

    /**
     * Add the stored record types that {@link #forType} generates all records of a synthetic record type from. For a
     * synthetic seed constituent, those are the stored record types its own records are generated from.
     */
    private static void addSeedRecordTypes(@Nonnull RecordType recordType, @Nonnull Set<RecordType> result) {
        final List<RecordType> seedTypes;
        if (recordType instanceof JoinedRecordType) {
            seedTypes = new ArrayList<>();
            for (JoinedRecordType.JoinConstituent joinConstituent : seedConstituents((JoinedRecordType)recordType)) {
                seedTypes.add(joinConstituent.getRecordType());
            }
        } else if (recordType instanceof UnnestedRecordType) {
            // In an unnested record type, only the parent provides a real record
            seedTypes = Collections.singletonList(((UnnestedRecordType)recordType).getParentConstituent().getRecordType());
        } else {
            throw unknownSyntheticType(recordType);
        }
        for (RecordType seedType : seedTypes) {
            if (seedType.isSynthetic()) {
                addSeedRecordTypes(seedType, result);
            } else {
                result.add(seedType);
            }
        }
    }

    /**
     * Determine what stored record types would be need to scanned in order to rebuild a given index.
     *
     * <p>From those scans, queries will be executed to load other record types to complete the synthesis.
     *
     * <p>In cases such as full outer join, there is no single record type from which all joins can be produced.
     *
     * @param index the index that needs to be built
     * @param recordTypes a subset of the index's record types or {@code null} for all
     * @return a set of stored record types that are sufficient to generate the synthesized records for the index
     */
    public Set<RecordType> storedRecordTypesForIndex(@Nonnull Index index, @Nullable Collection<RecordType> recordTypes) {
        return storedRecordTypesForIndex(recordMetaData, index, recordTypes);
    }


    /**
     * Construct a plan for generating synthetic records for a given index.
     *
     * <p>The generated records will be of indexed record types.
     *
     * <p>Used by the {@link com.apple.foundationdb.record.provider.foundationdb.OnlineIndexer} to build from a full scan of stored records.
     *
     * @param index an index on synthetic record types
     * @return a plan that can be applied to scanned records to generate synthetic records
     */
    @Nonnull
    public SyntheticRecordFromStoredRecordPlan forIndex(@Nonnull Index index) {
        final Collection<RecordType> recordTypes = recordMetaData.recordTypesForIndex(index);
        if (recordTypes.size() == 1) {
            final RecordType recordType = recordTypes.iterator().next();
            if (!recordType.isSynthetic()) {
                throw new RecordCoreException("Index does not apply to synthetic record types " + index);
            }
            return forType((SyntheticRecordType<?>)recordType);
        }
        Multimap<String, SyntheticRecordFromStoredRecordPlan> byType = ArrayListMultimap.create();
        for (RecordType recordType : recordTypes) {
            if (!(recordType instanceof JoinedRecordType)) {
                throw unknownSyntheticType(recordType);
            }
            JoinedRecordType joinedRecordType = (JoinedRecordType)recordType;
            for (JoinedRecordType.JoinConstituent joinConstituent : seedConstituents(joinedRecordType)) {
                addToByType(byType, joinedRecordType, joinConstituent);
            }
        }
        return createByType(byType);
    }

    /**
     * Construct a plan for generating synthetic records from a constituent of a joined record type.
     *
     * <p>The generated records will start the joins from this constituent.
     *
     * @param joinedRecordType the joined record type
     * @param joinConstituent the constituent type
     * @return a plan that can be applied to a record of the given type to generate synthetic records
     */
    @Nonnull
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public SyntheticRecordFromStoredRecordPlan forJoinConstituent(@Nonnull JoinedRecordType joinedRecordType,
                                                                  @Nonnull JoinedRecordType.JoinConstituent joinConstituent) {
        if (joinedRecordType.getRecordMetaData() != recordMetaData) {
            throw mismatchedMetaData();
        }
        if (!joinedRecordType.getConstituents().contains(joinConstituent)) {
            throw new RecordCoreArgumentException("Join constituent is not from record type");
        }
        return new JoinedRecordPlanner(joinedRecordType, queryPlanner).plan(joinConstituent);
    }

    /**
     * Construct a plan for generating synthetic records from the parent constituent of an unnested record type.
     * This will un-nest nested constituents from the stored record and construct synthetic records joining the
     * parent record with its named nested elements.
     *
     * @param unnestedRecordType the unnested record type
     * @param constituent the parent constituent of the unnested record type
     * @return a plan that generates synthetic records from un-nesting stored records
     * @see UnnestedRecordType
     */
    @Nonnull
    @SuppressWarnings("PMD.CompareObjectsWithEquals") // want pointer equality for record meta-data object
    public SyntheticRecordFromStoredRecordPlan forUnnestedConstituent(@Nonnull UnnestedRecordType unnestedRecordType,
                                                                      @Nonnull UnnestedRecordType.NestedConstituent constituent) {
        if (unnestedRecordType.getRecordMetaData() != recordMetaData) {
            throw mismatchedMetaData();
        }
        if (!unnestedRecordType.getConstituents().contains(constituent)) {
            throw new RecordCoreArgumentException("Constituent is not from record type");
        }
        return new UnnestedRecordPlanner(unnestedRecordType).plan(constituent);
    }

    private void addToByType(@Nonnull Multimap<String, SyntheticRecordFromStoredRecordPlan> byType,
                             @Nonnull JoinedRecordType joinedRecordType, @Nonnull JoinedRecordType.JoinConstituent joinConstituent) {
        final SyntheticRecordFromStoredRecordPlan plan = forSeedConstituent(joinedRecordType, joinConstituent);
        for (String storedRecordType : plan.getStoredRecordTypes()) {
            byType.put(storedRecordType, plan);
        }
    }

    @Nonnull
    private SyntheticRecordByTypePlan createByType(@Nonnull Multimap<String, SyntheticRecordFromStoredRecordPlan> byType) {
        Map<String, SyntheticRecordFromStoredRecordPlan> map = new HashMap<>();
        for (Map.Entry<String, Collection<SyntheticRecordFromStoredRecordPlan>> entry : byType.asMap().entrySet()) {
            map.put(entry.getKey(), entry.getValue().size() == 1 ?
                                    entry.getValue().iterator().next() :
                                    new SyntheticRecordConcatPlan(new ArrayList<>(entry.getValue()), false));
        }
        return new SyntheticRecordByTypePlan(map);
    }

    static RecordCoreException mismatchedMetaData() {
        return new RecordCoreArgumentException("Record type does not belong to same meta-data");
    }

    static RecordCoreException unknownSyntheticType(@Nonnull RecordType syntheticRecordType) {
        return new RecordCoreException("Do not know how to generate synthetic records for " + syntheticRecordType);
    }

}
