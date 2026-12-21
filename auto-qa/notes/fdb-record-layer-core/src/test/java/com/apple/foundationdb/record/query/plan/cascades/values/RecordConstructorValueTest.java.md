# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/values/RecordConstructorValueTest.java
## Visits
- 2026-12-21 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/RecordConstructorValue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/MessageHelpers.java (deepCopyMessageIfNeeded, deepCopyMessage)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/NullableArrayTypeUtils.java (unwrapIfArray)
## Explored
- deepCopyIfNeeded of a message with a singular nested record field across two TypeRepositories: works (PASS).
  MessageHelpers.deepCopyMessage line ~283 calls `builder.setField(field, ...)` with the SOURCE descriptor, but this
  branch is unreachable for DynamicMessage targets: `existingValue == existingValue.getDefaultInstanceForType()` is
  false because DynamicMessage.getDefaultInstanceForType() creates a new instance each time, so the merge branch runs.
  Could still be reachable if the target builder were a generated message builder.
- eval of an ARRAY<UUID> column: each element becomes a TupleFieldsProto.UUID (PASS).
- toValueProto / fromValueProto of a named record constructor with a nested nullable record and a NullValue column:
  equals, hashCode, result type and planHash preserved (PASS).
## Rejected
- Accumulator state restore with a child aggregate that has no state (MAX that saw only NULLs): known upstream issue
  #4573, documented in AggregateValueTest#testTupleMaxBitOrResumesWhenBitOrHasOnlySeenNulls. Do not report.
## Untried
- equals/semanticEquals ignores the result type: ofColumns(cols, true) equals ofColumns(cols, false), and
  ofColumnsAndName(cols, "n") equals ofColumns(cols); find a spec saying equal Values must have equal types before reporting.
- Accumulator finish() does not call deepCopyIfNeeded (unlike eval): a child aggregate whose result is a UUID, VERSION,
  enum or record from another repository could fail in setField.
- Nested RecordConstructorValue of aggregates: getAccumulatorStates flattens (addAll) child states, but restore passes
  exactly one state per direct child (List.of(initialState.get(i))); an AVG child or nested RCV child may misalign.
- deepCopyIfNeeded for an ARRAY of primitives containing a null element (returned unchanged, setField would NPE).
- deepCopyMessage with a generated (non-dynamic) target builder and a singular message field (setField with source descriptor).
