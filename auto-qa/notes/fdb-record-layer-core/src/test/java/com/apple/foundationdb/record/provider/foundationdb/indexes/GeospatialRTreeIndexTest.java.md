# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexTest.java
## Visits
- 2026-11-17 14daf66b7
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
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
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/rules/InComparisonToExplodeRule.java (general Cascades IN handling)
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
- 2026-12-20 diff e93b2a893..cefaa7603: only a rename in HaversineDistanceValue (encapsulateInternal -> encapsulateArguments).
- Small positive radius (30 m) with precision digits 3, point exactly at the center: CANDIDATE BUG, containsPosition
  measures from the quantized cell (63 m away) so the point is dropped, although radius 0 matches it and the filter
  (raw coordinates) accepts it. Non-monotone in the radius.
- Cascades IN over a literal list (Query.field(x).in(list)) or a parameter (in("p")): CANDIDATE BUG, not geo-specific,
  InComparisonToExplodeRule throws "unknown in comparison ListComparison/ParameterComparison" (regression from #4816;
  the code comment says such an IN "stays a predicate"). Old planner: PASS.
- NaN radius: analyzed (no test), both index (rectangle collapses to 0,0; haversine <= NaN false) and filter return nothing.
- Covering-rectangle rounding vs stored cells: analyzed (no test), round() of the bounds always contains any cell whose
  decoded point is inside the circle.
## Rejected
- Cascades grouping inequality (country > "A") AND within-distance on the grouped index: the index is not used and the
  residual hits the placeholder-form exception, i.e. AQA-36; test deleted.
- Comparing an index query on UNGROUPED_HOOK with a query on NO_HOOK in the same test: same store, so the second open
  fails with RecordStoreStaleMetaDataVersionException; compare with component.eval on the loaded record instead.
- Stored longitude 190 not found by a scan centered at -170 (storedLongitudeBeyond180IsFoundByDistanceScan): rejected by the verifier and deleted. Stored longitudes outside [-180, 180] are outside the index's geographic domain; neither encodePoint nor GeospatialRTreeScanBounds promises to normalize or support them (only the query center is normalized), so pruning them is unspecified. At most an input-validation enhancement.
- small positive radius (30 m) vs a point stored at the center of a 3-digit index (smallPositiveRadiusMatchesPointStoredAtCenter): rejected by the verifier, test deleted. Reason: the radius is below the index resolution (~111 m cells); containsPosition tests the stored (quantized) point and decodeCoordinate is documented as lossy below the index precision, and radius <= 0 is a documented special case. At most a docs caveat.
- Query.field(x).in(<literal list>) under Cascades (inListOnGroupingColumnReturnsListedGroups[cascades]): rejected by the verifier. Reason: known limitation since #4816/#4843 (43a9a0e54): a record-query IN over a literal list or named parameter is not supported by Cascades (covered via yamsql). Test kept, restricted to the old planner. Only the comment at InComparisonToExplodeRule.java:140 is misleading.
## Untried
- Radius 0 with center in the same cell as, but not equal to, the stored point: index matches (cell compare) while the
  filter (raw haversine <= 0) does not; same family as AQA-38 (likely a duplicate).
- Radius parameter bound to null: GeospatialRTreeScanComparisons.bind throws on purpose while the filter returns null
  (probably intended, low value). Cascades OR of within-distance and another predicate.
- Cascades grouping IN-list with within-distance once the general IN bug is fixed.
- Validator does not check GEOSPATIAL_RTREE_PRECISION_DIGITS on index creation (only on change); out-of-range value
  fails later at maintainer construction.
- SQL path (haversine_distance(...) <= r in yamsql) without an index: does it keep the 4-arg form?
- Infinite radius or NaN center longitude/latitude (NaN latitude passes the range check).
- GEOSPATIAL_RTREE_PRECISION_DIGITS 15 (Hilbert value range), invalid strings -> NumberFormatException vs RecordCoreArgumentException.
- Grouped index with a null grouping value; prefixRange spanning a subset of groups.
- Reverse scan properties (likely ignored).
- deleteWhere on an ungrouped index (canDeleteWhere with empty prefix) clearing the node-slot subspace.
