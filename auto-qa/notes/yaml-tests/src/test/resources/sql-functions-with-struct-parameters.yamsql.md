# Notes: yaml-tests/src/test/resources/sql-functions-with-struct-parameters.yamsql
## Visits
- 2026-12-21 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/functions/CompiledSqlFunction.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/PromoteValue.java (enum promotion ~161)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/typing/Type.java (Type.Null.addProtoField ~1251)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/util/ExceptionUtil.java (translateErrorCode)
## Explored
- Plan-cache reuse of a struct-argument function with different literal values (f1((10,'100')), f1((20,'200')), f1((10,'200'))): correct rows each time.
- Nested struct parameter (type st3) bound field by field: correct.
- NULL enum argument f3(null): empty result (does not match the NULL-enum row), correct.
- Struct argument with a typed NULL field f1((10, cast(null as string))): empty result, correct.
- Struct argument with an untyped NULL field f1((10, null)): CANDIDATE BUG, RecordCoreException "should not be called"
  from Type$Null.addProtoField via Type$Record.defineProtoType / TypeRepository.Builder.addTypeIfNeeded
  (QueryPlan$LogicalQueryPlan.optimize). Same failure for a select-list literal `select (10, null) as s from nested`.
- Invalid enum literal (`where x = 'purple'`, also f3('purple')): CANDIDATE BUG, INTERNAL_ERROR (XX000). PromoteValue
  throws SemanticException INVALID_ENUM_VALUE, which ExceptionUtil.translateErrorCode does not map (default INTERNAL_ERROR);
  INSERT path (RecordTypeTable ~205) uses CANNOT_CONVERT_TYPE for the same condition.
## Rejected
- `r.v = (10, null)` struct equality in WHERE: struct comparisons are unsupported ("comparand ... of a complex type"), not a bug.
## Untried
- Struct argument with wrong arity (f1((10))) or wrong field type (f1(('a','100'))): should be a 42xxx/22xxx error, not internal.
- Struct argument from a column reference (lateral: select * from nested n, f1(n.r.v)).
- Prepared `?` parameter as enum argument (f3(?)) and plan-cache reuse across different enum values.
- STRUCT st1 (...) typed constructor argument is a known TODO (#4183); recheck once fixed.
- Enum argument with different case ('GREEN') - should behave like invalid value or match, per docs.
