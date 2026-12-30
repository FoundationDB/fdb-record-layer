# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/TypeRepositoryTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/typing/TypeRepository.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/typing/Type.java (defineProtoType / addProtoField of Record, Array, Enum)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/NullableArrayTypeUtils.java
## Explored
- Two top-level enums sharing a value name (protobuf C++ enum-value scoping): works, Java protobuf accepts it.
- Non-nullable top-level array registers the nullable-array wrapper message (NullableArrayTypeUtils.wrapperDescriptorIn): works.
- parseFrom(toByteArray()) round trip of message/enum descriptors: works (note: parsed repository has an empty type-to-name map, so containsType/getProtoTypeName(Type) do not work on it; undocumented, not reported).
## Rejected
- Record field ARRAY(ARRAY(INT)): Array.addProtoField flattens nested arrays into one repeated field (descriptor round-trips to ARRAY(INT); RecordConstructorValue eval fails with "Wrong object type used with protocol message reflection"). Real, but a known upstream limitation: arrays.yamsql has `select [[1, 2]]` expecting 0A000 with TODO issue #4167 (nested arrays in result sets). Not reported.
- addSchema of another repository built with the default (empty) file name: build() fails "duplicate name: " because both files are named "". addSchema has no javadoc and no production caller; no spec to cite.
- Record field of type nullable ARRAY(NONE): Array.addProtoField (only excludes UNKNOWN) wraps NONE and None.addProtoField throws "should not be called", while Array.defineProtoType skips NONE/NULL. Same mechanism as AQA-77 (NULL field); no spec saying it must work.
## Untried
- Check SQL reachability of the ARRAY(NONE)-in-record case, e.g. `SELECT (1, []) FROM T` or `SELECT [] AS a FROM T` in a nested select.
- Outer non-nullable array of nullable arrays: Array.addProtoField drops the REPEATED label (wrapper added as LABEL_OPTIONAL); likely covered by #4167 too.
- Record/enum with an explicit name equal to a ProtoUtils.uniqueTypeName()-style name, or a record and an enum with the same storage name.
- Builder reuse: build(), then add more types and build() again; check earlier repository is unaffected.
- Records whose field storage names collide after protobuf-compliant escaping (e.g. "a.b" vs "a__DOT__b"-style escapes).
