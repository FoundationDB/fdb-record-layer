# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/VariadicFunctionValueTest.java
## Visits
- 2026-12-21 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/VariadicFunctionValue.java
- docs/sphinx/source/reference/Functions/scalar_functions/greatest.rst (and least.rst, coalesce.rst)
## Explored
- GREATEST_FLOAT / GREATEST_DOUBLE with all-negative (or zero) args: CANDIDATE BUG. The accumulator starts at
  Float.MIN_VALUE / Double.MIN_VALUE (smallest positive value), so GREATEST(-2.0f, -1.0f) = 1.4E-45f and
  GREATEST(-2.0, 0.0) = 4.9E-324. LEAST uses MAX_VALUE, which is correct for finite values.
- equals of GREATEST vs LEAST over the same children: CANDIDATE BUG. VariadicFunctionValue does not override
  equalsWithoutChildren(), so Value's default (class equality only) makes greatest_int(1,2).equals(least_int(1,2))
  true, while hashCodeWithoutChildren() includes the operator (equal objects, different hashes).
  ArithmeticValue overrides equalsWithoutChildren to compare its operator.
- COALESCE proto round trip with a nullable INT + non-null LONG: passes (type, nullability, equality, result kept).
## Rejected
- docs greatest.rst says "NULL values are considered smaller than any non-NULL value", but the code and the
  ComparisonFunction javadoc say GREATEST returns NULL if any argument is NULL, and the existing test asserts that.
  Conflicting specs, so not reported as a code bug (possible doc bug; check least.rst too).
## Untried
- GREATEST/LEAST FLOAT/DOUBLE with NaN, -0.0 vs 0.0, and +/-Infinity (LEAST of all +Infinity returns MAX_VALUE?).
- GREATEST/LEAST over a SQL query (yamsql) to see whether the equals bug merges GREATEST(a,b) and LEAST(a,b)
  in one select list or in plan caching / memoization.
- LEAST_STRING / GREATEST_STRING with unicode and mixed-case strings (Comparisons.compareStrings semantics).
- COALESCE over RECORD with different-but-compatible field types (promotion of nested fields).
