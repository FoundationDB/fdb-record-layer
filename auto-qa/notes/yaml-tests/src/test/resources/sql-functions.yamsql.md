# Notes: yaml-tests/src/test/resources/sql-functions.yamsql
## Visits
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/functions/CompiledSqlFunction.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/DdlVisitor.java (visitSqlInvokedFunction, visitSqlParameterDeclaration)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/ExpressionVisitor.java (visitTableFunction, visitNamedOrUnnamedFunctionArgs)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/CatalogedFunction.java (validateCall, resolveParameterValuesFromArguments)
## Explored
- Self-join of the same function with different arguments (f1(103,'b') x f1(106,'c')): each instance sees its own arguments, correct.
- NULL positional argument (f1(null,'b')): empty result, correct.
- Parameter referenced in the body's select list (select col1, a ...): returns call-site value, correct.
- Body with GROUP BY/count(*): correct groups.
- DEFAULT NULL parameter with omitted argument and `a is null or ...` body: returns all rows, correct.
- Upper-case named arguments (f1(A => 103, B => 'b')): works (identifiers normalized); test dropped to stay within 5.
## Rejected
- none
## Untried
- DEFAULT value whose type is not promotable to the parameter type (e.g. bigint default 'x'): DdlVisitor.visitSqlParameterDeclaration calls PromoteValue.inject without an isPromotable check; DDL should reject it.
- Long literal beyond INTEGER range passed to an INTEGER parameter (should be a type error, not truncation).
- Function invocation inside an IN subquery (`z in (select col3 from f2(1))`) and in a UNION ALL branch.
- Prepared-statement `?` parameters as function arguments, and plan-cache reuse across differing arguments for f1 (cached plan with function literals).
- Function body using ORDER BY / LIMIT, or DISTINCT, and results across continuations.
- CREATE TEMPORARY FUNCTION shadowing a schema-template function of the same name.
