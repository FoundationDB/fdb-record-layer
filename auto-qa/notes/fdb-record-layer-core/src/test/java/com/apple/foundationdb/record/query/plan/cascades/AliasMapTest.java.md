# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/query/plan/cascades/AliasMapTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/AliasMap.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/query/plan/cascades/matching/graph/FindingMatcher.java
## Explored
- getSourceOrThrow: CANDIDATE BUG, calls getTarget(target) instead of getSource(target) (AliasMap.java:336); throws NPE for a mapped target and returns the target for a source-only alias. No production callers yet.
- isCompatible vs combineMaybe: agree on compatible / conflicting-source / conflicting-target / reverse-mapping / disjoint / empty inputs; combine of {a->x,b->y} with {x->a} works.
- inverse, inverse().inverse(), filterMappings (identity-only, none): correct, definesOnlyIdentities computed correctly.
- compose: already well covered by AliasMapTest (dangling sources/targets, disjoint, incompatible).
## Rejected
- separate test for getSourceOrThrow on a source-only alias (returns target instead of throwing): same root cause as the getSourceOrThrow candidate, dropped to keep one minimal test.
## Untried
- compose where other has a source equal to a source of this that is also a target of this (e.g. this {a->b, b->c}, other {b->d}): check the result against the javadoc.
- definesOnlyIdentities on maps built via toBuilder of an identity map plus non-identity entries.
- FindingMatcher.findMatches (partial matches) with cyclic dependsOn functions and with a non-empty bound AliasMap whose targets collide with otherAliases.
- Builder.zip(left, right, limitExclusive) with limit > size (IndexOutOfBounds vs documented behavior).
