# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/GeospatialRTreeScanBoundsTest.java
## Visits
- 2026-11-17 14daf66b7
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/GeospatialRTreeScanBounds.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexMaintainer.java (encodePoint, no range validation of stored coords)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/GeospatialRTreeIndexHelper.java (getScale, max 15 digits)
## Explored
- Randomized pruning/containment consistency (scales 1, 10, 1e3, 1e7; radius 10 m..30,000 km; points near/wrapping around the center): no case where containsPosition accepts a point that overlapsMbrApproximately prunes. Rounding of rectangle bounds is safe because stored coords are integers.
- Radius greater than half the circumference: full band, antipode and pole/antimeridian corner contained. PASS.
- Radius 0 with center lon +180 (normalized to -180): AQA-15, fixed upstream in #4539 (seam rectangles added when west/east edge == +/-180). Test now passes.
- NaN center latitude: rejected by verifier (see Rejected).
- #4539 fix (visit 2): radius 0 now compares fixed-point cells with floorMod over 360 deg, but the seam rectangle check in computeRectangles compares raw degrees (westLongitude == -180 / eastLongitude == 180). A center like 179.99999996 or -179.99999996 at scale 1e7 rounds into the seam cell, so containsPosition accepts a point stored on the opposite seam (-180 / +180) while pruning drops it. CANDIDATE_BUG (withinDistanceZeroRadiusCenterCellOnSeamKeepsOppositeSeamPoint).
- Positive radius with an edge that rounds (not equals) onto the seam: the opposite-seam point is ~half a cell beyond the true circle, so haversine rejects it; no inconsistency.
## Rejected
- withinDistance accepts a NaN center latitude: verifier REJECTED. The javadoc states a caller precondition ("in [-90, 90]") but no @throws; NaN is caller misuse with unspecified result, and matching nothing is reasonable.
- Radius 0 at a pole (lat 90) does not match stored points at other longitudes, though they are the same physical point and a tiny positive radius matches them: not tested; the withinDistance javadoc explicitly defines radius 0 as "the exact center cell", so cell semantics are by design.
## Untried
- Infinite / NaN center longitude: normalizeLongitude returns NaN; rectangles encode NaN as 0 (likely rejected like NaN latitude).
- NaN / infinite radius: Math.max(0, NaN) = NaN; rectangles collapse to (0,0); containsPosition false (likely rejected like NaN latitude).
- Stored longitudes outside [-180, 180] (e.g. 190): already a candidate from GeospatialRTreeIndexAutoQATest; do not re-report.
- End-to-end store test via GeospatialRTreeIndexMaintainer scan with the seam-cell radius-0 center (confirm the API-level candidate through a real scan).
- Precision 15 digits: floating error at rectangle boundaries.
