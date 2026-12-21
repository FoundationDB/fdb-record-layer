# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/MetaDataPlanContextSyntheticIndexTest.java
## Visits
- 2026-11-17 14daf66b7
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/MetaDataPlanContext.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/RecordMetaData.java (getSyntheticRecordTypesFromRecordTypes)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/metadata/JoinedRecordType.java, UnnestedRecordType.java, SyntheticRecordType.java (getStoredRecordTypes, hasSyntheticConstituent, storedRecordTypesOf)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/metadata/MetaDataValidator.java (validateSyntheticRecordType: no indexes on composed synthetic types)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/RecordQueryPlannerConfiguration.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/PlannerConfiguration.java
## Explored
- Joined type index offered only when both constituents are queried (forRecordQuery single/multi/ALL types, forRootReference): PASS
- Disabled synthetic index not offered with flag on: PASS
- IndexQueryabilityFilter (DEFAULT/TRUE/FALSE) and allowedIndexes applied to synthetic indexes: PASS
- Multi-type index on two unnested types of the same parent: NOT offered with flag on (rejected, see below)
- Relational PlannerConfiguration equals/hashCode/withPlanRightDeep/buildRecordQueryPlannerConfiguration carry the new flag (code review only): looks correct
- Self-joined type (OuterRecord x OuterRecord) index offered for an OuterRecord-only query, not for OtherRecord (both APIs): PASS
- Composed synthetic type (joined UnnestedMap x OtherRecord) with an index, metadata built with build(false): index skipped by hasSyntheticConstituent check, other synthetic indexes still offered: PASS
- Production IndexMaintainerFactoryRegistryImpl builds match candidates for joined, unnested and self-joined indexes with flag on (no exception, candidates named after the index): PASS
- End-to-end Cascades RecordQuery on OuterRecord filtering map.entry oneOfThem key with flag on: plan is SCAN+FLATMAP explode+DISTINCT BY PK (synthetic index candidate not chosen), each record returned once: PASS
## Rejected
- Multi-type indexes on synthetic record types are not offered with considerSyntheticRecordTypeIndexes: verifier REJECTED. The flag documents "the readable indexes of every synthetic record type" (getIndexes), multi-type indexes are a separate list, and the feature is experimental groundwork (#4918). A possible improvement, not a documented contract.
- End-to-end Cascades multi-type RecordQuery (OuterRecord + OtherRecord, filter other_id) with flag on: fails at execution with "Wrong object type used with protocol message reflection. Field number: 3" in MessageHelpers.deepCopyMessage from RecordQueryTypeFilterPlan. It fails the same with the flag off, so it is not caused by MetaDataPlanContext (Cascades multi-type query over types whose same-numbered fields differ in type). Out of scope for this file; test removed.
## Untried
- Multi-type index spanning a covered and an uncovered synthetic type (e.g. UnnestedMap + joined with OtherRecord) must not be offered for a query on OuterRecord only (relevant once multi-type synthetic indexes are added).
- Outer-joined constituent: javadoc says still required; check behavior once that changes.
- RecordQueryPlannerConfiguration fromProto/toProto round trip with the new flag combined with other flags.
- End-to-end planGraph (forRootReference) with flag on over a store with joined/unnested indexes: planning must not fail and results must match flag-off.
- Investigate the Cascades multi-type deepCopyMessage failure from a Cascades/RecordQueryTypeFilterPlan test file (e.g. FDBRecordStoreQueryTest multi-type tests) rather than here.
