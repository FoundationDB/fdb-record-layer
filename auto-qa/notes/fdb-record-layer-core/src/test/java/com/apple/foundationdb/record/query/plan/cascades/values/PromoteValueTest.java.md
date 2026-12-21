# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/values/PromoteValueTest.java
## Visits
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/PromoteValue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/MessageHelpers.java (coerceObject, coerceArray, coerceMessage)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/NullableArrayTypeUtils.java
## Explored
- equals/hashCode: PromoteValue does not override equalsWithoutChildren, so promote(x AS LONG).equals(promote(x AS DOUBLE)) is true while hashCodeWithoutChildren includes promoteToType. CANDIDATE BUG (PromoteValueAutoQATest#promotionsToDifferentTypesAreNotEqual). Note PromoteValueTest#testNestedPromoteValueUsesWith is vacuous because of this.
- eval of top-level nullable array(int) -> nullable array(long) (wrapper message path): works.
- eval of NONE ([]) -> nullable array(long): works (empty list).
- eval of record(int, string, array(int) not-null) -> record(long, string, array(long) nullable) read through FieldValue: works.
- PPhysicalOperator proto enum: has an entry for every PhysicalOperator (incl. NULL_TO_UUID), so serialization bimap is complete.
## Rejected
- Record field-name-only promotion (record(int) -> record(int as a)) giving a message with old descriptor: FieldValue reads by ordinal, so no observable failure.
- inject(promote(x INT AS LONG), INT) silently "demotes" back to x via with(): result type matches promoteToType and underlying value is INT, so not a violation.
## Untried
- isPromotionNeeded(ENUM A, ENUM B) with different enum values returns false (same type code) while computePromotionsTrie throws INCOMPATIBLE_TYPE; check consistency through inject.
- PromoteValue.eval returns null before the NULL_ASSIGNMENT check when promoting to a non-nullable type (coerceObject would reject it).
- Serialization round trip (toProto/fromProto) of a PromoteValue with a record trie containing a nested array coercion, then eval.
- Plan-cache / memo effects of the equals bug: two queries differing only in promotion target (e.g. CAST-free comparisons int col vs long/double literal) deduplicated in Cascades memo.
- STRING_TO_ENUM eval with a name requiring ProtoUtils.toUserIdentifier escaping.
