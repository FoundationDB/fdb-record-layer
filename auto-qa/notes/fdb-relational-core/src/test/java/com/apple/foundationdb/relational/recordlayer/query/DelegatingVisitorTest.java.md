# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/query/DelegatingVisitorTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/DelegatingVisitor.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/TypedVisitor.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/BaseVisitor.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/visitors/{Ddl,Query,Expression,Identifier,MetadataPlan}Visitor.java
## Explored
- DelegatingVisitor forwarding: reflective sweep over all one-arg TypedVisitor methods (mock delegate, mock ctx); every
  method calls the same-named delegate method once with the same arg and returns its result. Static scan also found no
  name mismatches. TypedVisitor has no default methods, so nothing silently bypasses delegation. PASS.
- BaseVisitor -> specialized visitor routing: static scan of every `xVisitor.visitM(ctx)` in BaseVisitor; the only route
  to a visitor that does not override visitM is `visitFunctionSpecification` -> DdlVisitor, which bounces back through
  DelegatingVisitor -> BaseVisitor forever (StackOverflowError). CANDIDATE BUG (latent: SQL path uses a private helper
  in DdlVisitor, so it is only hit by a direct/generic visit of a FunctionSpecificationContext).
- Reflective sweep calling every BaseVisitor TypedVisitor method with a mock ctx: no other method overflows. PASS.
- BaseVisitor methods that do visitChildren while a sub-visitor has an override (visitInnerJoin/CrossJoin/OuterJoin,
  visitFunctionArg, visitColumnDefinition, visitFullColumnNameExpressionAtom, visitSelectQualifierStarElement,
  visitQueryTermDefault, visitDescribeConnection, visitExecuteContinuationStatement): the joins/functionArg/columnDefinition
  are reached via `ctx.accept(this)` / direct calls inside the sub-visitor, so they work; the others look like dead
  overrides but are not wrong behavior per se.
## Rejected
- Stubbing delegate return values via `Mockito.when(...)`: fails for void methods (visitCtes) and for methods where
  DelegatingVisitor narrows the return type and casts (visitCopyExport/ImportStatement); test now uses doReturn and the
  DelegatingVisitor return type.
## Untried
- Check whether ExpressionVisitor.visitFullColumnNameExpressionAtom / visitSelectQualifierStarElement overrides are
  ever reached through any SQL (e.g. `SELECT t.*` with qualifiers inside nested functions) and whether the BaseVisitor
  visitChildren fallback gives different results when reached generically.
- QueryVisitor.visitExecuteContinuationStatement / visitDescribeConnection: BaseVisitor never routes to them; check
  whether `EXECUTE CONTINUATION` statements are handled elsewhere or silently produce a null plan.
