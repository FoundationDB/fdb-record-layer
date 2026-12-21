# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/metadata/RecordMetaDataBuilderTest.java
## Visits
- 2026-11-19 71430039d
- 2026-12-20 cefaa7603
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/RecordMetaDataBuilder.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/RecordMetaData.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/metadata/MetaDataValidator.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/metadata/SyntheticRecordTypeBuilder.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/metadata/JoinedRecordTypeBuilder.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/metadata/UnnestedRecordTypeBuilder.java
## Explored
- toProto of a multi-type index over two synthetic (unnested) types: CANDIDATE BUG (AQA-25).
- removeIndex on an index of a synthetic type: CANDIDATE BUG (AQA-26).
- Round trip of stored-type indexes (options, added/last-modified versions, subspace keys, multi-type, universal
  COUNT), former indexes, sinceVersion, explicit record type key, split/storeRecordVersions, getIndexesSince: PASS.
- Composed synthetic types (#4993, synthetic constituents) since 71430039d: heavily covered upstream (build, primary
  keys, dependency order, cycles, foreign builder, proto round trip in any order in MetaDataProtoTest).
- Two synthetic types with the same explicit record type key: CANDIDATE BUG. MetaDataValidator.validateRecordType
  checks key uniqueness for stored types only; build() keeps one of them in recordTypeKeyToSyntheticTypeMap silently.
- getSyntheticRecordTypesFromRecordTypes with composed types (transitive stored types): PASS.
- Index on a plain synthetic type that is a constituent of a composed type, round trip with explicit key: PASS.
- Proto whose synthetic types form a cycle (joined <-> unnested): build fails with the cycle MetaDataException: PASS.
## Rejected
- (none)
## Untried
- Synthetic record type key equal to a stored type's explicit key (getNextRecordTypeKey only looks at synthetic keys;
  stored explicit key -1 vs first auto synthetic key -1). Need a spec showing the two key spaces must not overlap.
- loadProtoExceptRecords: an index proto listing both stored and synthetic types silently drops the stored types
  (only synthetic builders get the index). Check if the builder API can create such an index first.
- loadProtoExceptRecords adds a multi-synthetic index to each type's getIndexes() (not getMultiTypeIndexes), so
  recordTypesForIndex returns only the first type; becomes relevant once the toProto bug is fixed.
- MetaDataEvolutionValidator ignores synthetic record types entirely (constituent/join/record type key changes).
- setRecords(proto) when subspaceKeyCounter in proto is lower than existing index subspace keys.
- Unnested type with a joined parent and an invalid nesting expression (field missing on the synthetic parent):
  is it rejected at build with a MetaDataException?
