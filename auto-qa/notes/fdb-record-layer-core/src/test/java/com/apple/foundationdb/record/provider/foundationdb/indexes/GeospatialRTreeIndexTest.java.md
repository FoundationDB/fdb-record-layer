# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexTest.java
## Visits
- 2026-11-17 14daf66b7
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexMaintainer.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexHelper.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexMaintainerFactory.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/RTreeIndexHelper.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/GeospatialRTreeScanBounds.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/GeospatialRTreeScanComparisons.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/expressions/GeospatialWithinDistanceComponent.java (expand() added in #4539)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/GeospatialRTreeIndexExpansionVisitor.java (new)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/GeospatialRTreeScanMatchCandidate.java (new)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/HaversineDistanceValue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/RecordQueryPlanner.java (planGeospatial)
- fdb-extensions/src/main/java/com/apple/foundationdb/async/rtree/RTree.java (Rectangle.unionWith keeps null lows)
## Explored
- Null coordinates (record without location) in a multi-level tree: was AQA-13, fixed upstream (#4539), PASS.
- Radius 0 with center having more digits than precision: was AQA-14, fixed upstream (#4539), PASS.
- Update of a record's location in a multi-level tree: PASS.
- Circle reaching the north pole, points on far meridians: PASS.
- Grouped index, TupleRange.ALL, limit-1 continuation across groups: PASS.
- Cascades, no geospatial index (or grouped index without a grouping predicate): CANDIDATE BUG, the residual filter is
  the reduced 2-arg HaversineDistanceValue and throws "placeholder form cannot be evaluated directly" at execution.
  Old planner: PASS.
- Cascades, AND of two within-distance predicates on an indexed location: CANDIDATE BUG, planning throws
  "must bind to exactly one WithinDistanceComparison" (ComparisonRange merges both). Old planner: PASS (falls back).
- Negative radius, point at center: CANDIDATE BUG (doc conflict), index scan returns it (radius clamped to 0 = center
  cell), GeospatialWithinDistanceComponent.eval returns false (distance <= -1).
- Stored longitude 190 (= -170), multi-level tree, center -170: CANDIDATE BUG, pruned by overlapsMbrApproximately
  although containsPosition and the filter accept it (only the center is normalized).
## Rejected
- Comparing an index query on UNGROUPED_HOOK with a query on NO_HOOK in the same test: same store, so the second open
  fails with RecordStoreStaleMetaDataVersionException; compare with component.eval on the loaded record instead.
- Stored longitude 190 not found by a scan centered at -170 (storedLongitudeBeyond180IsFoundByDistanceScan): rejected by the verifier and deleted. Stored longitudes outside [-180, 180] are outside the index's geographic domain; neither encodePoint nor GeospatialRTreeScanBounds promises to normalize or support them (only the query center is normalized), so pruning them is unspecified. At most an input-validation enhancement.
## Untried
- Radius 0 with center in the same cell as, but not equal to, the stored point: index matches (cell compare) while the
  filter (raw haversine <= 0) does not; same family as the negative-radius candidate.
- Cascades with the radius given as a parameter bound to null / negative; Cascades with OR of within-distance and
  another predicate; Cascades with grouping IN-list.
- Cascades: within-distance + grouping inequality on a grouped index (match should be skipped; then residual eval
  likely hits the placeholder-form exception).
- SQL path (haversine_distance(...) <= r in yamsql) without an index: does it keep the 4-arg form?
- Boundary rounding: point exactly on the circle edge along a meridian vs Math.round in FixedRectangle.
- NaN / infinite radius or center longitude (NaN normalizes to NaN).
- GEOSPATIAL_RTREE_PRECISION_DIGITS edge values (0, 15, invalid strings -> NumberFormatException vs RecordCoreArgumentException).
- Grouped index with a null grouping value; prefixRange spanning a subset of groups.
- Reverse scan properties (likely ignored).
- deleteWhere on an ungrouped index (canDeleteWhere with empty prefix) clearing the node-slot subspace.
