# Notes: yaml-tests/src/test/java/com/apple/foundationdb/relational/yamltests/server/SemanticVersionTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- yaml-tests/src/main/java/com/apple/foundationdb/relational/yamltests/server/SemanticVersion.java
- yaml-tests/src/main/java/com/apple/foundationdb/relational/yamltests/server/ExternalServer.java (validateConnectionVersion uses toString)
- yaml-tests/src/main/java/com/apple/foundationdb/relational/yamltests/server/SemanticVersionRanges.java
## Explored
- toString round trip of normal and singleton versions: ok
- toString of a SNAPSHOT version: CANDIDATE BUG, prints "4.0.560.0-[SNAPSHOT]" (List.toString of prerelease at ~258);
  ExternalServer.validateConnectionVersion (~315) compares this string with the server's reported version
- int overflow in a version component ("4.0.99999999999.0"): NumberFormatException, which is an IllegalArgumentException; ok
## Rejected
- dotSeparated (~248) uses an unescaped "." (matches any char): no observable effect since only the exact "SNAPSHOT" prerelease is accepted afterwards
- compareTo throws for different component counts (violates Comparable totality): intentional, documented in the class javadoc and covered by SemanticVersionTest#incomparable
## Untried
- SemanticVersionRanges.uncovered/overlapping with ranges whose endpoints have different component counts (TreeRangeSet comparisons throw IAE)
- SemanticVersionRanges.overlapping with adjacent closedOpen ranges ([a,b) and [b,c)) should report no overlap
- SupportedVersionCheck.parse with !current_version and versions under test containing SNAPSHOT versions
