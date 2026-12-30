# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/query/StarTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/Star.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/Expression.java (withQualifier/replaceQualifier/clearQualifier/dereferenced)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/Values.java (findCommonRecord)
## Explored
- resolveUnderlyingValue, all fields of a non-null record: flows the QOV itself. PASS
- resolveUnderlyingValue, prefix of fields: flows a non-null RCV of that prefix. PASS
- resolveUnderlyingValue, nullable named record with nullable fields: flows a non-null RCV named after the record. PASS
- dereferenced: replaces COVs in every expansion item with literals, keeps names. PASS
- withQualifier(Collection) on a named star: star name gets the qualifier prepended (DB.T), expansion items go through Expression.withQualifier(Collection), which REPLACES the qualifier (T.C1 -> DB.C1, not DB.T.C1). Inconsistent, but there is no javadoc and only Star calls Expression.withQualifier(Collection), so it is not reachable from SQL. Test asserts only that the item is qualified with DB.
- Star does not override clearQualifier / withQualifier(Optional) / replaceQualifier, so these throw via createNew on a qualified star. SQL paths (generateSimpleSelect, generateGroupBy, etc.) always call Expressions.expanded() before qualifying, so a Star never reaches them.
## Rejected
- Nullable record whose fields are NOT NULL keeps its name: FieldValue over a nullable record makes the field type nullable, so the RCV differs from the record in field nullability too, and the naming branch does not apply. My first test used a non-null LONG field and failed for that reason. The javadoc only promises naming when the RCV "differs only in nullability", so this is not a spec violation.
## Untried
- SQL: `SELECT (R.*) FROM T LEFT OUTER JOIN R` where R has a NOT NULL column: check whether the record type name is still preserved in result metadata (see the Rejected entry; probably a design gap rather than a bug).
- canAvoidProjectingIndividualFields skips unnamed expansion items (`continue`) without checking that their underlying is the matching FieldValue: try `SELECT * FROM (SELECT a + 1, b FROM T) X` and similar shapes where an unnamed computed column could be passed through wrongly.
- createStarType names unnamed expansion items by Value.toString(); check duplicate field names in the StructType for `SELECT * FROM T, R` with shared column names (result metadata).
- ORDER BY with a star (OrderByExpression expands the star); check direction/nulls ordering propagation for each expansion item.
