# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/ddl/DdlRecordLayerSchemaTemplateTest.java
## Visits
- 2026-11-18 56547041b
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/metadata/RecordLayerSchemaTemplate.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/DdlVisitor.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/ddl/OnSourceIndexGenerator.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/ddl/CreateTemporaryFunctionConstantAction.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/ddl/DropTemporaryFunctionConstantAction.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/typing/TypeRepository.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexMaintainerFactory.java
## Explored
- RecordLayerSchemaTemplate.toBuilder(): does not copy storeRowVersions. Known bug AQA-18 (toBuilderPreservesStoreRowVersions, createTemporaryFunctionKeepsRowVersionColumn); still failing at e93b2a893.
- Duplicate index name across two tables: rejected; template not created. PASS.
- Quoted table names differing only in case ("t", "T"): both created. PASS.
- Recent change 1ee946b42: temp routines sorted by normalized description instead of description; no issue found yet.
- New at e93b2a893: SPATIAL INDEX ... USING RTREE DDL (DdlVisitor.visitSpatialIndexDefinition), Builder.addIndex (replaces extractTable). IndexTest already covers column count, non-DOUBLE type, unknown/duplicate/malformed options, views, PARTITION BY.
- SPATIAL INDEX with "lat desc": DDL accepts it (parseColSpec keeps the order clause, key becomes an order function of bytes; validateStructure only counts columns), then every INSERT fails "geospatial coordinate must be numeric". CANDIDATE BUG (spatialIndexDescendingCoordinateColumnAcceptsInsert).
- CREATE TYPE AS ENUM e ('A', 'A'): fails with SQLState XXXXX (UNKNOWN) from TypeRepository.Builder.build "validation should not fail" (IllegalStateException wrapping DescriptorValidationException) instead of INVALID_SCHEMA_TEMPLATE. CANDIDATE BUG (createSchemaTemplateEnumWithDuplicateValuesIsInvalid).
- SPATIAL INDEX OPTIONS (precision_digits = 16): accepted at CREATE SCHEMA TEMPLATE although GeospatialRTreeIndexHelper.MAX_PRECISION_DIGITS is 15 (range checked only at maintainer time). Not reported, see Rejected.
- WITH OPTIONS (store_row_versions=true, store_row_versions=false): accepted silently. Not reported (no doc on repeated options).
## Rejected
- Builder.removeInvokedRoutine(missing name) throws NPE instead of UNDEFINED_FUNCTION (inverted condition at RecordLayerSchemaTemplate.java ~618): unreachable through SQL, no javadoc to cite.
- Expecting INDEX_ALREADY_EXISTS for duplicate index names across tables: no doc says which code.
- precision_digits out of range (16) accepted at DDL: docs give no range; DdlVisitor comment only promises rejecting malformed values at parse time, not out-of-range ones.
- Repeated template option silently last-wins: no doc or code invariant against it.
## Untried
- Two temporary functions whose normalized descriptions are equal (sort ties) -> getTransactionBoundMetadataAsString stability / plan cache key collisions.
- toBuilder() also drops cachedMetadata: check that metadata built after a temp function keeps index versions / last-modified versions.
- Builder.addIndex moves the indexed table last ("record type keys follow table order"): check record type keys / existing data stay consistent when a later template version adds an index to an earlier table.
- SPATIAL INDEX with min_m > max_m or split_s = 0: accepted at DDL? fails on insert?
- SPATIAL INDEX PARTITION BY a coordinate column, or coordinate columns repeated (lat, lat).
- SPATIAL INDEX on a nullable STRUCT field path (nested coordinates) / on a joined synthetic table via addIndex synthetic path.
- Index on a nested struct field and on a missing column: error codes.
