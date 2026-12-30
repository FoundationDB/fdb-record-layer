# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/RelationalKeyspaceProviderTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/RelationalKeyspaceProvider.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/KeySpaceUtils.java
## Explored
- RelationalDomainPath.database(name): CANDIDATE BUG. The Assert.thatUnchecked condition is inverted (`INTERNING_LAYER.equals(dbName)`), so every ordinary name throws "Invalid database name" and only "__internedStrings" is accepted. Not used in production code, only public API.
- RelationalSystemDomainPath.database(SYS): also broken (hits the inverted check in super; and even if fixed, inner.add(DB_NAME_DIR) has no such subdirectory under __SYS). Same root, not tested separately.
- toDatabasePath of a domain-only URI: throws INVALID_PATH as expected (passes).
## Rejected
- Database named "IL" (the interning layer constant value): `/DOMAIN/IL` throws "<...> is ambigous" because it matches both the interning-layer STRING constant and the dbName directory. Real usability defect but no spec says "IL" is a legal database name; the ambiguity error is an explicit guard. Test deleted.
- Percent-encoded database name round trip (`/D/my%20db`): toUri throws IllegalArgumentException because pathToUri uses URI.create on the decoded string. No javadoc/spec promises a round trip for names needing escaping. Test deleted.
- domainPath.database(INTERNING_LAYER) should throw: same root cause as the inverted-check candidate; test deleted as redundant.
## Untried
- Percent-encoded "/" (`%2F`) in a database name: URI.getPath decodes it, so it is parsed as db+schema.
- Schema path toUri / KeySpaceUtils.pathToUri on the __SYS/__SYS/CATALOG path produces "///0" which does not parse back.
- URI with an authority (`//host/...`) handling in KeySpaceUtils.getPath.
- Path with repeated trailing slashes (`/D/db//`): String.split drops trailing empties.
- Domain name equal to "IL" or "__internedStrings" registered at the root.
