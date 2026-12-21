# Notes: yaml-tests/src/test/resources/user-defined-macro-function-tests.yamsql
## Visits
- 2026-12-21 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/UserDefinedMacroFunction.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/CatalogedFunction.java (validateCall, resolveParameterValuesFromArguments)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/CallSiteArguments.java (NamedArguments.withArguments)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/functions/UserDefinedMacroFunctionBuilder.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/SemanticAnalyzer.java (resolveFunction ~1148)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/DdlVisitor.java (visitSqlInvokedFunction, visitSqlParameterDeclaration)
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/ddl/CreateTemporaryFunctionConstantAction.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/metadata/RecordLayerSchemaTemplate.java (Builder.replaceInvokedRoutine)
## Explored
- Named arguments in non-declaration order (f(z => 5, y => 4)): CANDIDATE BUG, bound positionally ({Y:5, Z:4}).
  SemanticAnalyzer.resolveFunction calls arguments.withArguments(valueArgs), and NamedArguments.withArguments returns
  PositionalArguments in call-site order, so the names are dropped after validateCall.
- CREATE TEMPORARY FUNCTION with the name of a schema-template macro: DUPLICATE_FUNCTION (42723), correct.
- CREATE OR REPLACE TEMPORARY FUNCTION over a schema-template macro: rejected with INVALID_FUNCTION_DEFINITION (42F13)
  by a deliberate guard in RecordLayerSchemaTemplate.Builder.replaceInvokedRoutine; accepted as-is.
- Macro parameter named like a column of the queried table (in id bigint ... return id * 10l, called with r.u.x): uses the argument, correct.
- Boolean-returning macro used directly as a WHERE predicate: correct rows.
## Rejected
- Expecting DUPLICATE_FUNCTION for OR REPLACE over a permanent function: the code deliberately uses 42F13; the doc line
  about DUPLICATE_FUNCTION is about plain CREATE TEMPORARY FUNCTION.
## Untried
- Named-argument reordering with differing parameter types (e.g. (a bigint, b string) called with b => 'x', a => 1): likely a type error from the same bug.
- Named arguments for a table-valued SQL function in non-declaration order (CompiledSqlFunction path may differ).
- NULL argument to a macro (add_udf(null, 1l)) and a macro body `return null` with a declared return type.
- Declared return type narrower than / incompatible with the body (returns integer over a bigint body, returns string over bigint): should fail at DDL with a semantic error, not at runtime.
- DEFAULT value not promotable to the parameter type (in z bigint default 'x'): DdlVisitor calls PromoteValue.inject without isPromotable.
- Too many arguments to a zero-argument macro (zero(1)): should be UNDEFINED_FUNCTION.
- Macro with all-default parameters called with () and without parentheses (FUNCTION.rst "Calling without parentheses").
- Macro used in ORDER BY / GROUP BY over an index, and with prepared `?` arguments across plan-cache hits.
