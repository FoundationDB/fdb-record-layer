# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/expressions/GeospatialWithinDistanceComponentTest.java
## Visits
- 2026-11-17 14daf66b7
- 2026-12-16 e93b2a8930852a523b47e879da250eb969d795a2
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/expressions/GeospatialWithinDistanceComponent.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/expressions/DoubleValueOrParameter.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/expressions/Comparisons.java (WithinDistanceComparison)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/GeospatialRTreeScanComparisons.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/GeospatialRTreeScanMatchCandidate.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/RecordQueryPlanner.java (planGeospatial)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/AvailableFields.java (partitionFields), PlannableIndexTypes.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/indexes/RTreeIndexHelper.java (scan builds entry key prefix + coordinates + pk)
## Explored
- Nested use (Query.field("location").matches(geo over concat(latitude, longitude))): was AQA-16, fixed upstream in #4539 (evaluateMessageSingleton); now PASS for eval and for both planners with the index hook.
- Parameter-bound center/radius via planner index scan vs per-record eval: agree (non-boundary points).
- planHash: swapped center lat/lon, value vs parameter, different parameter names all give different hashes; equal param components equal; toString shows $param: PASS.
- Record without location: excluded by filter and by NOT(filter) (null semantics): PASS.
- Since #4539 expand() is implemented (Cascades). Parameterized plan (both planners) uses the index and honors different bindings on re-execution; Cascades planQuery round-trips the plan (DoubleFromValue VALUE_EXPRESSION): PASS.
- Parameterized plan resumed one row at a time with continuations, both planners, multi-level tree: PASS.
- DoubleValueOrParameter.valueExpression(LiteralValue) proto round trip, equals/hashCode/planHash, getValue: PASS.
- Diff e93b2a893..cefaa7603: no geo production changes (only Comparisons.compareStrings).
- Grouped index with grouping equality bound by equalsParameter, re-executed with different bindings, both planners: PASS.
- Geo AND residual filter on a non-key field (country, ungrouped index), both planners: PASS.
- CANDIDATE: geo AND filter on a primary key field (geo_name_id > 1), ungrouped index, old planner: planner builds COVERING(... -> [geo_name_id: KEY[0]]) | QCFILTER | FETCH; KEY[0] is the latitude, so ClassCastException (Double -> Long) in IndexKeyValueToPartialRecord. Root cause: GEOSPATIAL_RTREE is not in PlannableIndexTypes value types, so AvailableFields.partitionFields treats it as an aggregate index (key = grouping only, pk right after), ignoring the two coordinate columns. Grouped index: same, pk mapped to KEY[1]; a redundant grouping equality (country=A AND country=B) also triggers it. Cascades picks a pk range scan instead (would then need residual geo eval, see AQA-36).
## Rejected
- Comparing index plan vs no-index plan by reopening the store with a different hook: stale meta-data exception (test issue); use filter.eval on loaded records instead.
## Untried
- Integer/Long-typed parameter binding: DoubleParameter.getValue casts (Double) -> ClassCastException in evalMessage, while the Cascades DoubleFromValue path accepts any Number. Inconsistent, but no spec says other Number types are accepted, so weak.
- Null-bound radius/center: evalMessage returns null (no match), GeospatialRTreeScanComparisons.bind throws "requires non-null center and radius". Deliberate throw, so weak unless a doc promises null semantics.
- Missing binding: Bindings.get throws MissingBindingException in evalMessage while javadoc of getValue says "a double value or null".
- OneOfThem over a repeated message field with geo child.
- coordinatesExpression with FanOut (repeated location): evaluateSingleton throws; check validate rejects it.
- Cascades: geo filter OR another predicate (union / residual path); NOT(geo) under Cascades (likely hits the residual-eval candidate).
- GeospatialRTreeScanComparisons.hasScanComparisons/getScanComparisons now return the prefix comparisons: check planner code that uses getScanComparisons (e.g. ordering, uniqueness, IN-join) does not treat the geo scan as a plain value scan.
- Old planner: geo with setRequiredResults(geo_name_id / country) -> may produce a covering plan with the same wrong pk ordinals (no fetch, so wrong values returned silently).
- Cascades: geo AND pk filter where the pk scan is chosen -> residual geo predicate (likely AQA-36 duplicate; check plan).
