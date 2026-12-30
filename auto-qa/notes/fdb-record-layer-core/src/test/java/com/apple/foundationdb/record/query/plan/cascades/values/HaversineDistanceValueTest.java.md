# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/values/HaversineDistanceValueTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/HaversineDistanceValue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/GeospatialRTreeScanBounds.java (haversineMeters)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/expressions/Comparisons.java (WithinDistanceComparison)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/RelOpValue.java (toQueryPredicate calls transformComparisonMaybe)
## Explored
- 4-arg eval with a null in each position: returns null (ok)
- 4-arg eval across the antimeridian vs prime meridian: equal (ok)
- RelOpValue `radius >= haversine(...)` (swapped) is absorbed into a WithinDistanceComparison (ok)
- RelOpValue `haversine(const, const, const, const) <= const`: transformComparisonMaybe fires before the
  constant-folding branch, producing a placeholder ValuePredicate whose eval throws "placeholder form cannot be
  evaluated directly" (CANDIDATE_BUG; related to AQA-36, but the trigger is that the transform does not check that
  lat/lon are index-side/correlated)
- semanticEquals of 2-arg vs 4-arg: Value.semanticEqualsTyped checks children counts (ok, by reading)
- haversineMeters clamps asin input to 1 (antipodal safe, by reading)
## Rejected
- haversine_distance with a NULL-typed argument (NullValue(Type.nullType())) throws SemanticException "must be
  numeric": no spec says NULL must be accepted (docs only talk about numeric arguments); RelOpValue accepts NULL
  operands but ArithmeticValue does not, so no consistent invariant to cite.
## Untried
- yamsql: `haversine_distance(37.5, -122.0, lat, lon) <= r` (constants first, columns last) with a spatial index:
  transform puts the columns into the WithinDistanceComparison and constants in the placeholder; likely no index
  match and a residual that throws (same root cause as the constant-only candidate)
- yamsql: spatial index on `lat double not null, lon double not null`: encapsulate wraps non-nullable DOUBLE
  columns in PromoteValue (inject: DOUBLE NOT NULL != nullable DOUBLE), check the R-tree candidate still matches
- yamsql: `haversine_distance(lat, lon, lat2, lon2) <= r` where the center is another column of the same row,
  with a spatial index on (lat, lon): the WithinDistanceComparison would be correlated to the scanned row itself
- yamsql: `haversine_distance(...) <= NULL` / null radius parameter with a spatial index (NPE in scan bounds?)
- yamsql: `haversine_distance(lat, lon, ?, ?)` with null prepared parameters (NULL type rejected at encapsulate)
