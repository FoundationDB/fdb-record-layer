# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/DistanceValueTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/DistanceValue.java
- fdb-extensions/src/main/java/com/apple/foundationdb/linear/MetricDefinition.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/values/LiteralValue.java (toProto/fromProto)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/serialization/PlanSerialization.java (valueObjectToProto/protoToValueObject)
## Explored
- proto round trip of DistanceValue for all 4 operators (operator, equals, planHash, eval): OK
- proto round trip with a null vector literal argument: CANDIDATE BUG, LiteralValue.fromProto throws BufferUnderflowException (type proto set for vector, empty bytes parsed as vector)
- mismatched dimensions: all operators throw IllegalArgumentException from MetricDefinition.validate: OK
- mixed precision (half vs double) evaluation: OK
- distinct planHash/semanticHashCode per operator; withChildren keeps operator; symmetric operators give equal results for swapped children: OK
## Rejected
- cosine distance with a zero vector returns +Infinity while CosineMetric javadoc says NaN: MetricTest explicitly accepts either, not reportable
- encapsulate accepts one non-vector argument ("at least one vector"): intentional per the check message; eval would fail with ClassCastException, but no spec says otherwise
- distance with NULL vector throws instead of returning NULL: documented in WINDOW_FUNCTIONS.rst ("throw a RecordCoreException when invoked with NULL vectors")
## Untried
- DistanceValue eval evaluates each child twice (eval calls leftChild.eval/rightChild.eval again); check with a non-deterministic or expensive child
- explain() output for distance values (infix "a euclidean_distance b" with NEVER_PARENS) vs SQL function syntax
- RowNumberValue / VectorIndexExpansionVisitor matching of DistanceValue with swapped arguments (query vector on the left)
- encapsulate with vectors of different declared dimensions/precision: no type-level check at plan time
