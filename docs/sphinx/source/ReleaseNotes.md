# Release notes

This document contains a log of changes to the FoundationDB Record Layer. It aims to include mostly user-visible changes or improvements. Within each minor release, larger or more involved changes are highlighted first before detailing the changes that were included in each build or patch version. Users should especially take note of any breaking changes or special upgrade instructions which should always be included as a preface to the minor version as a whole before looking at changes at a version-by-version level.

As the [versioning guide](Versioning.md) details, it cannot always be determined solely by looking at the version numbers whether one Record Layer version contains all changes included in another. In particular, bug fixes and backwards-compatible changes might be back-ported to or introduced as patches against older versions. To track when a patch version has been included in the main release train, some releases will say as a note that they contain all changes from a specific patch.

{#release-4-19}

## 4.19

{#release-4-19-10-0}

### 4.19.10.0



**[Full Changelog (4.19.9.0...4.19.10.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.9.0...4.19.10.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`, ✅`4.19.3.0`, ✅`4.19.4.0`, ✅`4.19.5.0`, ✅`4.19.6.0`, ✅`4.19.7.0`, ✅`4.19.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/50383711442)



{#release-4-19-9-0}

### 4.19.9.0

<h4> Breaking Changes </h4>

* Allow synthetic record types as constituents of synthetic record types in meta-data - [PR #4993](https://github.com/FoundationDB/fdb-record-layer/pull/4993)
<h4> New Features </h4>

* Add `ARRAY_SORT` scalar function - [PR #5027](https://github.com/FoundationDB/fdb-record-layer/pull/5027)
* Add `ARRAY_CONCAT_AGG` streaming aggregate function - [PR #5026](https://github.com/FoundationDB/fdb-record-layer/pull/5026)
* Accept `VC1` continuations and deprecate `VALID_PLAN_HASH_MODES` - [PR #5021](https://github.com/FoundationDB/fdb-record-layer/pull/5021)
* Add BIT_OR and BIT_AND streaming aggregate functions - [PR #5025](https://github.com/FoundationDB/fdb-record-layer/pull/5025)
* Further refine `Type.maximumType()` - [PR #4943](https://github.com/FoundationDB/fdb-record-layer/pull/4943)
* Reuse an existing synthetic table when an index definition needs an equivalent one - [PR #4880](https://github.com/FoundationDB/fdb-record-layer/pull/4880)
* Mark `private` nested classes without constructors as `final` - [PR #5034](https://github.com/FoundationDB/fdb-record-layer/pull/5034)
* Handle records and arrays correctly in PromoteValue - [PR #4969](https://github.com/FoundationDB/fdb-record-layer/pull/4969)
* Mark classes with only `private` constructors as `final` - [PR #5032](https://github.com/FoundationDB/fdb-record-layer/pull/5032)
<h4> Bug Fixes </h4>

* Fix AQA-11: PendingWriteQueue.replayQueuedOperations fails with exactly maxEntriesToReplay entries - [PR #5045](https://github.com/FoundationDB/fdb-record-layer/pull/5045)
* Compare strings in code point order, the order indexes return them in - [PR #5029](https://github.com/FoundationDB/fdb-record-layer/pull/5029)
* Fix `ORDER BY ... DESC` over a view failing to plan - [PR #5023](https://github.com/FoundationDB/fdb-record-layer/pull/5023)
<h4> Performance Improvements </h4>

* Stop tracking `PredicateComplexityProperty` in the rewrite phase - [PR #5038](https://github.com/FoundationDB/fdb-record-layer/pull/5038)
* Refine `NormalizedConjuctsTiebreaker` in the rewriting cost model - [PR #5047](https://github.com/FoundationDB/fdb-record-layer/pull/5047)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add the InsertWhileWriteOnlyNotIndexed index scenario - [PR #5011](https://github.com/FoundationDB/fdb-record-layer/pull/5011)
* Add the InsertWhileWriteOnlyAlreadyIndexed index scenario - [PR #5010](https://github.com/FoundationDB/fdb-record-layer/pull/5010)

</details>


**[Full Changelog (4.19.8.0...4.19.9.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.8.0...4.19.9.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`, ✅`4.19.3.0`, ✅`4.19.4.0`, ✅`4.19.5.0`, ✅`4.19.6.0`, ✅`4.19.7.0`, ✅`4.19.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/50372221876)



{#release-4-19-8-0}

### 4.19.8.0

<h4> New Features </h4>

* Add includeScoreValue to query and planner - [PR #5001](https://github.com/FoundationDB/fdb-record-layer/pull/5001)
<h4> Dependency Updates </h4>

* Bump babel from 2.18.0 to 2.19.0 in /docs/sphinx - [PR #5015](https://github.com/FoundationDB/fdb-record-layer/pull/5015)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add the joined and unnested synthetic record type index scenarios - [PR #5013](https://github.com/FoundationDB/fdb-record-layer/pull/5013)
* Document where FDB is configured in the test-runner skill - [PR #5008](https://github.com/FoundationDB/fdb-record-layer/pull/5008)
* Make nightly test failures fail the build - [PR #5007](https://github.com/FoundationDB/fdb-record-layer/pull/5007)
* Bump cqse/teamscale-upload-action from 2.11.1 to 2.11.2 in /actions/teamscale-upload - [PR #5018](https://github.com/FoundationDB/fdb-record-layer/pull/5018)
* Bump certifi from 2026.10.23 to 2026.11.20 in /docs/sphinx - [PR #5016](https://github.com/FoundationDB/fdb-record-layer/pull/5016)
* Bump soupsieve from 4.1.2 to 4.1.3 in /docs/sphinx - [PR #5017](https://github.com/FoundationDB/fdb-record-layer/pull/5017)
* Bump charset-normalizer from 3.5.2 to 3.5.3 in /docs/sphinx - [PR #5019](https://github.com/FoundationDB/fdb-record-layer/pull/5019)
* Bump packaging from 26.3 to 26.4 in /docs/sphinx - [PR #5020](https://github.com/FoundationDB/fdb-record-layer/pull/5020)
* Show the cause and location of test failures in the CI job summary - [PR #4956](https://github.com/FoundationDB/fdb-record-layer/pull/4956)

</details>


**[Full Changelog (4.19.7.0...4.19.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.7.0...4.19.8.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`, ✅`4.19.3.0`, ✅`4.19.4.0`, ✅`4.19.5.0`, ✅`4.19.6.0`, ✅`4.19.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/49387750551)



{#release-4-19-7-0}

### 4.19.7.0

<h4> New Features </h4>

* Cascades and SQL support for Geospatial RTree indexes - [PR #4539](https://github.com/FoundationDB/fdb-record-layer/pull/4539)
* Preserve the record type name over the sides of an `OUTER JOIN` - [PR #4975](https://github.com/FoundationDB/fdb-record-layer/pull/4975)
* Refine OUTER JOIN translation; eliminate `OuterJoinExpression` - [PR #4974](https://github.com/FoundationDB/fdb-record-layer/pull/4974)
<h4> Bug Fixes </h4>

* Fix pruning of a reference that is shared within an expression in `Traversal` - [PR #4978](https://github.com/FoundationDB/fdb-record-layer/pull/4978)
* Prevent concurrent Lucene index merges from multiple active indexers - [PR #4963](https://github.com/FoundationDB/fdb-record-layer/pull/4963)
* Fill in the row version of the constituents of a synthetic record - [PR #4965](https://github.com/FoundationDB/fdb-record-layer/pull/4965)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Run the index scenarios against a MULTIDIMENSIONAL index - [PR #4905](https://github.com/FoundationDB/fdb-record-layer/pull/4905)
* Run the index scenarios against a TIME_WINDOW_LEADERBOARD index - [PR #4903](https://github.com/FoundationDB/fdb-record-layer/pull/4903)
* Run the index scenarios against VECTOR indexes - [PR #4909](https://github.com/FoundationDB/fdb-record-layer/pull/4909)
* Use /sbin/fdbmonitor in setup-fdb for FDB 8.0 and later - [PR #5006](https://github.com/FoundationDB/fdb-record-layer/pull/5006)
* Clean up isolated tests and run nightly against multiple FDB server versions - [PR #4947](https://github.com/FoundationDB/fdb-record-layer/pull/4947)
* Run the index scenarios against a BITMAP_VALUE index - [PR #4902](https://github.com/FoundationDB/fdb-record-layer/pull/4902)
* Run the index scenarios against a Lucene index - [PR #4904](https://github.com/FoundationDB/fdb-record-layer/pull/4904)
* Run the index scenarios against a RANK index - [PR #4900](https://github.com/FoundationDB/fdb-record-layer/pull/4900)
* Bump actions/setup-java from 6.2.0 to 6.3.0 in /actions/setup-base-env - [PR #4986](https://github.com/FoundationDB/fdb-record-layer/pull/4986)
* Bump actions/setup-java from 6.2.0 to 6.3.0 - [PR #4985](https://github.com/FoundationDB/fdb-record-layer/pull/4985)
* Bump soupsieve from 4.1 to 4.1.2 in /docs/sphinx - [PR #4984](https://github.com/FoundationDB/fdb-record-layer/pull/4984)

</details>


**[Full Changelog (4.19.6.0...4.19.7.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.6.0...4.19.7.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`, ✅`4.19.3.0`, ✅`4.19.4.0`, ✅`4.19.5.0`, ✅`4.19.6.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/48766064973)



{#release-4-19-6-0}

### 4.19.6.0

<h4> New Features </h4>

* Support named parameters in the JDBC driver - [PR #4949](https://github.com/FoundationDB/fdb-record-layer/pull/4949)
* Lucene score - [PR #4915](https://github.com/FoundationDB/fdb-record-layer/pull/4915)
* Support index predicates on indexes over unnested synthetic tables - [PR #4960](https://github.com/FoundationDB/fdb-record-layer/pull/4960)
<h4> Bug Fixes </h4>

* Reapply predicates over matches against indexes on unnested synthetic tables - [PR #4968](https://github.com/FoundationDB/fdb-record-layer/pull/4968)
* Allow an empty collection in IndexingPolicy.Builder.allowTakeoverContinue - [PR #4930](https://github.com/FoundationDB/fdb-record-layer/pull/4930)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Run the index scenarios against atomic mutation indexes - [PR #4901](https://github.com/FoundationDB/fdb-record-layer/pull/4901)
* Run the index scenarios against a TEXT index - [PR #4908](https://github.com/FoundationDB/fdb-record-layer/pull/4908)
* Forgotten diagrams for stored queries - [PR #4980](https://github.com/FoundationDB/fdb-record-layer/pull/4980)
* Mark tests that delete the catalog store as `WipesFDB`, and make them delete the other stores as well - [PR #4967](https://github.com/FoundationDB/fdb-record-layer/pull/4967)
* Run the index scenarios against a VERSION index - [PR #4910](https://github.com/FoundationDB/fdb-record-layer/pull/4910)
* Bump peter-evans/create-pull-request from 8.1.1 to 8.1.3 - [PR #4951](https://github.com/FoundationDB/fdb-record-layer/pull/4951)
* Bump sphinx-design from 0.7.0 to 0.8.0 in /docs/sphinx - [PR #4954](https://github.com/FoundationDB/fdb-record-layer/pull/4954)
* Run the index scenarios against a sliding window index - [PR #4907](https://github.com/FoundationDB/fdb-record-layer/pull/4907)
* Bump soupsieve from 4.0.1 to 4.1 in /docs/sphinx - [PR #4953](https://github.com/FoundationDB/fdb-record-layer/pull/4953)
* Bump myst-parser from 5.1.0 to 5.2.0 in /docs/sphinx - [PR #4952](https://github.com/FoundationDB/fdb-record-layer/pull/4952)

</details>


**[Full Changelog (4.19.5.0...4.19.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.5.0...4.19.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.18.1.0`, ❌`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`, ✅`4.19.3.0`, ✅`4.19.4.0`, ✅`4.19.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/47295207122)



{#release-4-19-5-0}

### 4.19.5.0

<h4> New Features </h4>

* Build a match candidate from an index defined on an unnested record type - [PR #4641](https://github.com/FoundationDB/fdb-record-layer/pull/4641)


**[Full Changelog (4.19.4.0...4.19.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.4.0...4.19.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.17.2.0`, ❌`4.18.1.0`, ❌`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`, ✅`4.19.3.0`, ✅`4.19.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/45877860883)



{#release-4-19-4-0}

### 4.19.4.0

<h4> New Features </h4>

* Update client log event parsing for FDB versions 7.4 and 8.0 - [PR #4941](https://github.com/FoundationDB/fdb-record-layer/pull/4941)
* Allow prepared statement parameters and expressions as the LIKE pattern and escape character - [PR #4942](https://github.com/FoundationDB/fdb-record-layer/pull/4942)
<h4> Bug Fixes </h4>

* Bind unnamed prepared statement parameters by their position in the statement - [PR #4945](https://github.com/FoundationDB/fdb-record-layer/pull/4945)
* Match the explode of a fan-out value index only under an existential, as the index stores each element of a record once - [PR #4881](https://github.com/FoundationDB/fdb-record-layer/pull/4881)
* Harden the thread-safety of planning SQL function calls - [PR #4921](https://github.com/FoundationDB/fdb-record-layer/pull/4921)


**[Full Changelog (4.19.3.0...4.19.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.3.0...4.19.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.17.1.0`, ❌`4.17.2.0`, ❌`4.18.1.0`, ❌`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`, ✅`4.19.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/45859132011)



{#release-4-19-3-0}

### 4.19.3.0

<h4> New Features </h4>

* Make `PartitionBinarySelectRule` reorient predicates towards the quantifier they are pushed to - [PR #4865](https://github.com/FoundationDB/fdb-record-layer/pull/4865)
<h4> Bug Fixes </h4>

* Ensure that nested objects are deserialized in the order of serialization - [PR #4874](https://github.com/FoundationDB/fdb-record-layer/pull/4874)
* Fix checkAnyOngoingOnlineIndexBuildsAsync treating stale heartbeats as active - [PR #4929](https://github.com/FoundationDB/fdb-record-layer/pull/4929)
<h4> Performance Improvements </h4>

* Drop the identity map left over a covering scan after pushing it through a fetch - [PR #4912](https://github.com/FoundationDB/fdb-record-layer/pull/4912)
<h4> Dependency Updates </h4>

* Bump actions/setup-java from 6.1.0 to 6.2.0 - [PR #4933](https://github.com/FoundationDB/fdb-record-layer/pull/4933)
* Bump actions/setup-java from 6.1.0 to 6.2.0 in /actions/setup-base-env - [PR #4934](https://github.com/FoundationDB/fdb-record-layer/pull/4934)
* Bump soupsieve from 4.0 to 4.0.1 in /docs/sphinx - [PR #4935](https://github.com/FoundationDB/fdb-record-layer/pull/4935)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fail clearly when the external server directory is not configured in yaml-tests - [PR #4938](https://github.com/FoundationDB/fdb-record-layer/pull/4938)
* Tidy the index scenario framework's javadoc and test visibility - [PR #4919](https://github.com/FoundationDB/fdb-record-layer/pull/4919)
* Run the index scenarios against PERMUTED_MIN and PERMUTED_MAX indexes - [PR #4906](https://github.com/FoundationDB/fdb-record-layer/pull/4906)
* Bound the minimum dimensions generated for `testStorageTransform` to 2 - [PR #4926](https://github.com/FoundationDB/fdb-record-layer/pull/4926)

</details>


**[Full Changelog (4.19.2.0...4.19.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.2.0...4.19.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.16.4.0`, ❌`4.17.1.0`, ❌`4.17.2.0`, ❌`4.18.1.0`, ❌`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`, ✅`4.19.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/45422673195)



{#release-4-19-2-0}

### 4.19.2.0

<h4> New Features </h4>

* Remove parameter names from the canonical query string - [PR #4898](https://github.com/FoundationDB/fdb-record-layer/pull/4898)
* Match an explode that does not preserve its order against one that does - [PR #4619](https://github.com/FoundationDB/fdb-record-layer/pull/4619)
* Let the planner consider indexes on synthetic record types, behind a planner flag and connection option, off by default - [PR #4918](https://github.com/FoundationDB/fdb-record-layer/pull/4918)
* Geospatial indexing using RTree - [PR #4355](https://github.com/FoundationDB/fdb-record-layer/pull/4355)
<h4> Bug Fixes </h4>

* Fix test - wait for the future to avoid race condition on assertion - [PR #4922](https://github.com/FoundationDB/fdb-record-layer/pull/4922)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Update statThreshold value for HNSW operations test - [PR #4863](https://github.com/FoundationDB/fdb-record-layer/pull/4863)

</details>


**[Full Changelog (4.19.1.0...4.19.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.19.1.0...4.19.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.16.3.0`, ❌`4.16.4.0`, ❌`4.17.1.0`, ❌`4.17.2.0`, ❌`4.18.1.0`, ❌`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`, ✅`4.19.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/44324415043)



{#release-4-19-1-0}

### 4.19.1.0

<h4> Breaking Changes </h4>

* Replace ExplodeExpression with a table function over an ExplodeValue - [PR #4816](https://github.com/FoundationDB/fdb-record-layer/pull/4816)
<h4> New Features </h4>

* Automatically mark READABLE_UNIQUE_PENDING indexes READABLE once the last uniqueness violation is resolved - [PR #4828](https://github.com/FoundationDB/fdb-record-layer/pull/4828)
<h4> Bug Fixes </h4>

* Cost cached plans with a dedicated cost model instead of their plan hash - [PR #4739](https://github.com/FoundationDB/fdb-record-layer/pull/4739)
* Compare merge and IN-list values in index order - [PR #4876](https://github.com/FoundationDB/fdb-record-layer/pull/4876)
* Make `MetaDataProtoEditor` always rename the canonically named union field - [PR #4731](https://github.com/FoundationDB/fdb-record-layer/pull/4731)
<h4> Performance Improvements </h4>

* logScrubberRangeReset - change to debug level - [PR #4884](https://github.com/FoundationDB/fdb-record-layer/pull/4884)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fix DirectoryLayer-allocator races in core tests - [PR #4827](https://github.com/FoundationDB/fdb-record-layer/pull/4827)
* Bump minor version to 4.19 - [PR #4895](https://github.com/FoundationDB/fdb-record-layer/pull/4895)
* Add an index maintainer scenario testing framework - [PR #4761](https://github.com/FoundationDB/fdb-record-layer/pull/4761)
* Bump soupsieve from 3.0.4 to 4.0 in /docs/sphinx - [PR #4888](https://github.com/FoundationDB/fdb-record-layer/pull/4888)
* Bump gradle/actions/setup-gradle from 6.4.0 to 6.4.1 in /actions/setup-base-env - [PR #4887](https://github.com/FoundationDB/fdb-record-layer/pull/4887)
* Bump certifi from 2026.10.19 to 2026.10.23 in /docs/sphinx - [PR #4886](https://github.com/FoundationDB/fdb-record-layer/pull/4886)
* Bump gradle/actions/dependency-submission from 6.4.0 to 6.4.1 - [PR #4885](https://github.com/FoundationDB/fdb-record-layer/pull/4885)
* Fix test for verifying partition - [PR #4867](https://github.com/FoundationDB/fdb-record-layer/pull/4867)

</details>


**[Full Changelog (4.18.7.0...4.19.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.18.7.0...4.19.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.16.1.0`, ❌`4.16.3.0`, ❌`4.16.4.0`, ❌`4.17.1.0`, ❌`4.17.2.0`, ❌`4.18.1.0`, ❌`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`, ✅`4.18.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/44073954952)



{#release-4-18}

## 4.18

{#release-4-18-7-0}

### 4.18.7.0

<h4> Breaking Changes </h4>

* Make `MetaDataProtoEditor` reject renaming record types with indexes declared via the `(field).index` extension - [PR #4715](https://github.com/FoundationDB/fdb-record-layer/pull/4715)
<h4> New Features </h4>

* Revert "Offer indexes on synthetic record types to the planner when a query reads all their stored constituents" - [PR #4877](https://github.com/FoundationDB/fdb-record-layer/pull/4877)
<h4> Bug Fixes </h4>

* Fix Lucene error from ChecksumException to TimeoutException - [PR #4844](https://github.com/FoundationDB/fdb-record-layer/pull/4844)
* Key the index-entry-to-record translation by SQL field name - [PR #4760](https://github.com/FoundationDB/fdb-record-layer/pull/4760)
<h4> Performance Improvements </h4>

* Use `APPEND_IF_FITS` when saving compact nodes in HNSW - [PR #4809](https://github.com/FoundationDB/fdb-record-layer/pull/4809)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Drop the 4.18.6.0 release notes - [PR #4878](https://github.com/FoundationDB/fdb-record-layer/pull/4878)

</details>


**[Full Changelog (4.18.5.0...4.18.7.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.18.5.0...4.18.7.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`, ✅`4.16.4.0`, ✅`4.17.1.0`, ✅`4.17.2.0`, ✅`4.18.1.0`, ✅`4.18.3.0`, ✅`4.18.4.0`, ✅`4.18.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/43108603437)



{#release-4-18-5-0}

### 4.18.5.0

<h4> New Features </h4>

* Add factory `StoreTimerMetricCollector.fromStoreTimer` - [PR #4872](https://github.com/FoundationDB/fdb-record-layer/pull/4872)
<h4> Bug Fixes </h4>

* Preserve the record type name of whole-row `ARRAY_AGG()` elements - [PR #4800](https://github.com/FoundationDB/fdb-record-layer/pull/4800)


**[Full Changelog (4.18.4.0...4.18.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.18.4.0...4.18.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`, ✅`4.16.4.0`, ✅`4.17.1.0`, ✅`4.17.2.0`, ✅`4.18.1.0`, ✅`4.18.3.0`, ✅`4.18.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/42871580967)



{#release-4-18-4-0}

### 4.18.4.0

<h4> Breaking Changes </h4>

* Refactor `MetaDataProtoEditor.renameRecordType()` - [PR #4537](https://github.com/FoundationDB/fdb-record-layer/pull/4537)
<h4> New Features </h4>

* Support serializing and executing explodes as table functions over an ExplodeValue - [PR #4819](https://github.com/FoundationDB/fdb-record-layer/pull/4819)
* Offer indexes on synthetic record types to the planner when a query reads all their stored constituents - [PR #4840](https://github.com/FoundationDB/fdb-record-layer/pull/4840)
* Support renaming record types used by non-parent unnested constituents in `MetaDataProtoEditor` - [PR #4708](https://github.com/FoundationDB/fdb-record-layer/pull/4708)
<h4> Bug Fixes </h4>

* Make sure SQL user-defined types are preserved in RecordMetadata - [PR #4490](https://github.com/FoundationDB/fdb-record-layer/pull/4490)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Display the next version at the start of the release in the action summary - [PR #4864](https://github.com/FoundationDB/fdb-record-layer/pull/4864)

</details>


**[Full Changelog (4.18.3.0...4.18.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.18.3.0...4.18.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`, ✅`4.16.4.0`, ✅`4.17.1.0`, ✅`4.17.2.0`, ✅`4.18.1.0`, ✅`4.18.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/42685226991)



{#release-4-18-3-0}

### 4.18.3.0

<h4> New Features </h4>

* Plan stored queries through EmbeddedRelationalDriver - [PR #4735](https://github.com/FoundationDB/fdb-record-layer/pull/4735)
* Stored query warm-up plans against the caller's record metadata and planner options - [PR #4728](https://github.com/FoundationDB/fdb-record-layer/pull/4728)
* Warm one plan per prepared case - [PR #4572](https://github.com/FoundationDB/fdb-record-layer/pull/4572)
* Plan a named parameter from its declared type without a value - [PR #4542](https://github.com/FoundationDB/fdb-record-layer/pull/4542)
* Add a typed named parameter list and PREPARE FOR to CREATE STORED QUERY - [PR #4528](https://github.com/FoundationDB/fdb-record-layer/pull/4528)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Remove release notes for unpublished version 4.18.2.0 - [PR #4862](https://github.com/FoundationDB/fdb-record-layer/pull/4862)
* Bump sphinx from 9.1.0 to 9.2.0 in /docs/sphinx - [PR #4860](https://github.com/FoundationDB/fdb-record-layer/pull/4860)
* Bump soupsieve from 3.0.3 to 3.0.4 in /docs/sphinx - [PR #4861](https://github.com/FoundationDB/fdb-record-layer/pull/4861)
* Bump actions/setup-python from 7.0.0 to 7.1.0 in /actions/setup-base-env - [PR #4859](https://github.com/FoundationDB/fdb-record-layer/pull/4859)
* Bump sphinxcontrib-jsmath from 1.0.1 to 2.0.0 in /docs/sphinx - [PR #4858](https://github.com/FoundationDB/fdb-record-layer/pull/4858)
* Enable the `InvalidJavadocPosition` Checkstyle check - [PR #4850](https://github.com/FoundationDB/fdb-record-layer/pull/4850)
* Enable the `JavadocContentLocation` Checkstyle check - [PR #4849](https://github.com/FoundationDB/fdb-record-layer/pull/4849)
* Enable the `JavadocMethod` Checkstyle check - [PR #4848](https://github.com/FoundationDB/fdb-record-layer/pull/4848)
* Set supported-version for in-query-or-overlap.yamsql - [PR #4855](https://github.com/FoundationDB/fdb-record-layer/pull/4855)
* Add an empty line before @return in stored query Javadoc - [PR #4856](https://github.com/FoundationDB/fdb-record-layer/pull/4856)
* Tidy up Javadoc comments further - [PR #4847](https://github.com/FoundationDB/fdb-record-layer/pull/4847)
* Leverage inline `{@return}` tags in further Javadoc comments - [PR #4846](https://github.com/FoundationDB/fdb-record-layer/pull/4846)
* Port the record query tests affected by ExplodeValue to yamsql - [PR #4843](https://github.com/FoundationDB/fdb-record-layer/pull/4843)

</details>


**[Full Changelog (4.18.1.0...4.18.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.18.1.0...4.18.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`, ✅`4.16.4.0`, ✅`4.17.1.0`, ✅`4.17.2.0`, ✅`4.18.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/42252105270)



{#release-4-18-1-0}

### 4.18.1.0

<h4> Breaking Changes </h4>

* Update protobuf version 4.35.1 - [PR #4837](https://github.com/FoundationDB/fdb-record-layer/pull/4837)
<h4> New Features </h4>

* Push in-joins over comparands through fetches - [PR #4830](https://github.com/FoundationDB/fdb-record-layer/pull/4830)
* Describe the planner type of a `RecordType`, including a synthetic one - [PR #4829](https://github.com/FoundationDB/fdb-record-layer/pull/4829)
* Expand a joined record type into a Cascades graph - [PR #4741](https://github.com/FoundationDB/fdb-record-layer/pull/4741)
* Support for Indexes over `joinedRecordType`s in Relational - [PR #4653](https://github.com/FoundationDB/fdb-record-layer/pull/4653)
<h4> Bug Fixes </h4>

* Match fields by position rather than field number when deep-copying messages - [PR #4631](https://github.com/FoundationDB/fdb-record-layer/pull/4631)
* Number a joined synthetic table's constituents in the order the definition names its tables - [PR #4818](https://github.com/FoundationDB/fdb-record-layer/pull/4818)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Enable the `RequireEmptyLineBeforeBlockTagGroup` Checkstyle check - [PR #4841](https://github.com/FoundationDB/fdb-record-layer/pull/4841)
* Add an empty line before block tags in Javadoc comments - [PR #4836](https://github.com/FoundationDB/fdb-record-layer/pull/4836)
* Remove empty lines between Javadoc block tags - [PR #4839](https://github.com/FoundationDB/fdb-record-layer/pull/4839)
* Leverage inline `{@return}` tags in Javadoc comments - [PR #4838](https://github.com/FoundationDB/fdb-record-layer/pull/4838)
* Enable the `JavadocMissingWhitespaceAfterAsterisk` Checkstyle check - [PR #4833](https://github.com/FoundationDB/fdb-record-layer/pull/4833)
* Enable the `JavadocLeadingAsteriskAlign` Checkstyle check - [PR #4834](https://github.com/FoundationDB/fdb-record-layer/pull/4834)
* Enable the `JavadocMissingLeadingAsterisk` Checkstyle check - [PR #4835](https://github.com/FoundationDB/fdb-record-layer/pull/4835)
* Enable the `JavadocBlockTagLocation` Checkstyle check - [PR #4832](https://github.com/FoundationDB/fdb-record-layer/pull/4832)
* Enable the `JavadocParagraph` Checkstyle check - [PR #4825](https://github.com/FoundationDB/fdb-record-layer/pull/4825)
* Harmonize remaining Javadoc paragraphs - [PR #4824](https://github.com/FoundationDB/fdb-record-layer/pull/4824)
* Run all tests if we are unable to determine the precise change set - [PR #4823](https://github.com/FoundationDB/fdb-record-layer/pull/4823)
* Harmonize paragraphs in Javadoc comments (2/2) - [PR #4822](https://github.com/FoundationDB/fdb-record-layer/pull/4822)
* Harmonize paragraphs in Javadoc comments (1/2) - [PR #4820](https://github.com/FoundationDB/fdb-record-layer/pull/4820)
* Improve the `createVersionPropertiesFile` Gradle task - [PR #4811](https://github.com/FoundationDB/fdb-record-layer/pull/4811)
* Remove external `git-version` plugin - [PR #4808](https://github.com/FoundationDB/fdb-record-layer/pull/4808)
* Bump pylint from 2.15.7 to 4.0.9 in /scripts - [PR #4806](https://github.com/FoundationDB/fdb-record-layer/pull/4806)
* Bump cqse/teamscale-upload-action from 2.11.0 to 2.11.1 in /actions/teamscale-upload - [PR #4805](https://github.com/FoundationDB/fdb-record-layer/pull/4805)
* Bump actions/setup-java from 6.0.1 to 6.1.0 in /actions/setup-base-env - [PR #4804](https://github.com/FoundationDB/fdb-record-layer/pull/4804)
* Bump actions/setup-java from 6.0.1 to 6.1.0 - [PR #4803](https://github.com/FoundationDB/fdb-record-layer/pull/4803)
* Bump soupsieve from 2.10 to 3.0.3 in /docs/sphinx - [PR #4802](https://github.com/FoundationDB/fdb-record-layer/pull/4802)
* Qualify `libs` version catalog lookups with `rootProject` - [PR #4799](https://github.com/FoundationDB/fdb-record-layer/pull/4799)

</details>


**[Full Changelog (4.17.2.0...4.18.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.17.2.0...4.18.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.14.1.0`, ❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`, ✅`4.16.4.0`, ✅`4.17.1.0`, ✅`4.17.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/41858404203)



{#release-4-17}

## 4.17

{#release-4-17-2-0}

### 4.17.2.0

<h4> Breaking Changes </h4>

* New error codes for planning, plan complexity, and storage failures - [PR #4792](https://github.com/FoundationDB/fdb-record-layer/pull/4792)
<h4> New Features </h4>

* Introduce `Quantifier.AtMostOne` as the base class of `Quantifier.Existential` - [PR #4657](https://github.com/FoundationDB/fdb-record-layer/pull/4657)
<h4> Bug Fixes </h4>

* Offer the entry-node promotion a node that can be traversed through - [PR #4686](https://github.com/FoundationDB/fdb-record-layer/pull/4686)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Move the proto-free vector index test helpers into the core test fixtures - [PR #4678](https://github.com/FoundationDB/fdb-record-layer/pull/4678)
* Make the Guardiann test helpers reusable as test fixtures - [PR #4677](https://github.com/FoundationDB/fdb-record-layer/pull/4677)
* Reduce the HNSW churn tests to the properties they assert - [PR #4687](https://github.com/FoundationDB/fdb-record-layer/pull/4687)
* Publish test fixtures jars for fdb-extensions and core - [PR #4676](https://github.com/FoundationDB/fdb-record-layer/pull/4676)

</details>


**[Full Changelog (4.17.1.0...4.17.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.17.1.0...4.17.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.13.5.0`, ❌`4.14.1.0`, ❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`, ✅`4.16.4.0`, ✅`4.17.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/40886617305)



{#release-4-17-1-0}

### 4.17.1.0

<h4> Breaking Changes </h4>

* Add index state: WRITE_ONLY_WITH_TRACKING - [PR #4789](https://github.com/FoundationDB/fdb-record-layer/pull/4789)
* Stop reading the zero_based_ordinality field of explode plans - [PR #4763](https://github.com/FoundationDB/fdb-record-layer/pull/4763)
<h4> New Features </h4>

* Implement day-time intervals and current timestamp value function - [PR #4645](https://github.com/FoundationDB/fdb-record-layer/pull/4645)
* Drop the 0-based ordinality flag from the VC1 plan hash of explode plans - [PR #4768](https://github.com/FoundationDB/fdb-record-layer/pull/4768)
* Honor null-on-empty for-each quantifiers outside select boxes - [PR #4489](https://github.com/FoundationDB/fdb-record-layer/pull/4489)
* Add `RecordLayerJoinedSyntheticTable` and its metadata serialization - [PR #4737](https://github.com/FoundationDB/fdb-record-layer/pull/4737)
<h4> Bug Fixes </h4>

* Correct deserialization of `AvailableFields.ConditionalUponPathPredicate` when used with synthetic record types - [PR #4793](https://github.com/FoundationDB/fdb-record-layer/pull/4793)
* Remove neighbor references that name a deleted node - [PR #4685](https://github.com/FoundationDB/fdb-record-layer/pull/4685)
* Online Indexer: stop retrying an unresolvable partly-built mismatch - [PR #4454](https://github.com/FoundationDB/fdb-record-layer/pull/4454)
* Move check on indexes that `addedVersion <= lastModifiedVersion` to `MetaDataValidator` - [PR #4766](https://github.com/FoundationDB/fdb-record-layer/pull/4766)
* Retry Guardiann splits with k-means size balancing when no candidate is admissible - [PR #4736](https://github.com/FoundationDB/fdb-record-layer/pull/4736)
* Make Join predicate condition necessary for Inner Joins - [PR #4747](https://github.com/FoundationDB/fdb-record-layer/pull/4747)
<h4> Dependency Updates </h4>

* Bump gRPC to 1.85.1 - [PR #4783](https://github.com/FoundationDB/fdb-record-layer/pull/4783)
* Bump black from 26.3.1 to 26.10.1 in /scripts - [PR #4782](https://github.com/FoundationDB/fdb-record-layer/pull/4782)
* Bump grpc from 1.84.0 to 1.84.2 - [PR #4777](https://github.com/FoundationDB/fdb-record-layer/pull/4777)
* Constrain Guava to a consistent version via dependency constraints - [PR #4765](https://github.com/FoundationDB/fdb-record-layer/pull/4765)
* Bump guava from 33.7.1-jre to 33.7.2-jre - [PR #4764](https://github.com/FoundationDB/fdb-record-layer/pull/4764)
* Bump caffeine from 3.2.4 to 3.3.0 - [PR #4726](https://github.com/FoundationDB/fdb-record-layer/pull/4726)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fix PMD failure introduced during merge skew - [PR #4795](https://github.com/FoundationDB/fdb-record-layer/pull/4795)
* Update to PMD 7.28.0 - [PR #4787](https://github.com/FoundationDB/fdb-record-layer/pull/4787)
* Update the checkstyle version in IDEA to match the version in gradle - [PR #4788](https://github.com/FoundationDB/fdb-record-layer/pull/4788)
* Update checkstyle version to 14.3.0 - [PR #4785](https://github.com/FoundationDB/fdb-record-layer/pull/4785)
* Constrain `jline3` modules pulled in via `sqlline` to a patched version - [PR #4784](https://github.com/FoundationDB/fdb-record-layer/pull/4784)
* Bump org.jline:jline from 4.4.6 to 4.4.7 - [PR #4780](https://github.com/FoundationDB/fdb-record-layer/pull/4780)
* Bump actions/upload-artifact from 7.0.1 to 7.0.2 in /actions/gradle-test - [PR #4778](https://github.com/FoundationDB/fdb-record-layer/pull/4778)
* Add a Dependency Submission workflow to submit the resolved Gradle dependency graph to GitHub - [PR #4772](https://github.com/FoundationDB/fdb-record-layer/pull/4772)
* Bump org.apache.httpcomponents.client5:httpclient5 from 5.6.4 to 5.6.5 - [PR #4781](https://github.com/FoundationDB/fdb-record-layer/pull/4781)
* Bump tomli from 2.4.1 to 2.5.0 in /docs/sphinx - [PR #4775](https://github.com/FoundationDB/fdb-record-layer/pull/4775)
* Bump markupsafe from 3.0.3 to 3.0.4 in /docs/sphinx - [PR #4774](https://github.com/FoundationDB/fdb-record-layer/pull/4774)
* Bump gradle-wrapper from 9.8.0 to 9.8.1 - [PR #4779](https://github.com/FoundationDB/fdb-record-layer/pull/4779)
* Bump actions/upload-artifact from 7.0.1 to 7.0.2 - [PR #4776](https://github.com/FoundationDB/fdb-record-layer/pull/4776)
* Bump actions/download-artifact from 8.0.1 to 8.0.2 - [PR #4773](https://github.com/FoundationDB/fdb-record-layer/pull/4773)
* Fix flaky `KMeansTest.fitPrefersRunPassingSizePredicateOverLowerObjectiveRun` - [PR #4771](https://github.com/FoundationDB/fdb-record-layer/pull/4771)
* Bump certifi from 2026.7.22 to 2026.10.19 in /docs/sphinx - [PR #4767](https://github.com/FoundationDB/fdb-record-layer/pull/4767)
* Publish test results when they take way too long - [PR #4710](https://github.com/FoundationDB/fdb-record-layer/pull/4710)
* Remove unused tattletale buildscript dependency - [PR #4762](https://github.com/FoundationDB/fdb-record-layer/pull/4762)
* Update MoreHalfTest.roundTripTest for new overflow threshold - [PR #4759](https://github.com/FoundationDB/fdb-record-layer/pull/4759)
* Bump com.github.spotbugs from 6.5.11 to 6.5.12 - [PR #4753](https://github.com/FoundationDB/fdb-record-layer/pull/4753)
* Bump charset-normalizer from 3.5.1 to 3.5.2 in /docs/sphinx - [PR #4754](https://github.com/FoundationDB/fdb-record-layer/pull/4754)
* Bump cqse/teamscale-upload-action from 2.10.0 to 2.11.0 in /actions/teamscale-upload - [PR #4757](https://github.com/FoundationDB/fdb-record-layer/pull/4757)
* Bump gradle/actions/setup-gradle from 6.3.0 to 6.4.0 in /actions/setup-base-env - [PR #4756](https://github.com/FoundationDB/fdb-record-layer/pull/4756)

</details>


**[Full Changelog (4.16.4.0...4.17.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.16.4.0...4.17.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`, ✅`4.16.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/40686053123)



{#release-4-16}

## 4.16

{#release-4-16-4-0}

### 4.16.4.0

<h4> New Features </h4>

* Route index generation through a synthetic-table generator interface - [PR #4706](https://github.com/FoundationDB/fdb-record-layer/pull/4706)
* Add Support for CROSS JOIN - [PR #4721](https://github.com/FoundationDB/fdb-record-layer/pull/4721)
* Lucene update from indexer - [PR #4695](https://github.com/FoundationDB/fdb-record-layer/pull/4695)
* Expand an unnested record type into a Cascades graph - [PR #4626](https://github.com/FoundationDB/fdb-record-layer/pull/4626)
<h4> Bug Fixes </h4>

* Prevent the indexer from flooding the pending write queue during a merge - [PR #4743](https://github.com/FoundationDB/fdb-record-layer/pull/4743)
* Fix `Half` float/binary16 conversions to round per IEEE 754 - [PR #4744](https://github.com/FoundationDB/fdb-record-layer/pull/4744)
* Synchronize RelationalKeyspaceProvider.registerDomainIfExists - [PR #4416](https://github.com/FoundationDB/fdb-record-layer/pull/4416)
* Replace the outgoing edge that a delete repair takes from a node - [PR #4683](https://github.com/FoundationDB/fdb-record-layer/pull/4683)
* Allow boolean literals/columns as AND/OR/NOT operands in WHERE - [PR #4644](https://github.com/FoundationDB/fdb-record-layer/pull/4644)
<h4> Performance Improvements </h4>

* Add size() and containsNeighbor() to NeighborsChangeSet - [PR #4684](https://github.com/FoundationDB/fdb-record-layer/pull/4684)
<h4> Dependency Updates </h4>

* Bump gradle-wrapper from 9.7.1 to 9.8.0 - [PR #4727](https://github.com/FoundationDB/fdb-record-layer/pull/4727)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Documentation fixes in `ORDER_BY.rst` - [PR #4711](https://github.com/FoundationDB/fdb-record-layer/pull/4711)
* Replace `println()` in build scripts with Gradle logger calls - [PR #4740](https://github.com/FoundationDB/fdb-record-layer/pull/4740)
* Bump org.mockito:mockito-core from 5.23.0 to 5.24.0 - [PR #4723](https://github.com/FoundationDB/fdb-record-layer/pull/4723)
* Add an `applyGlue()` utility to handle existential and null-on-empty quantifiers - [PR #4693](https://github.com/FoundationDB/fdb-record-layer/pull/4693)
* Reorganize the for-each quantifier matchers in `QuantifierMatchers` - [PR #4690](https://github.com/FoundationDB/fdb-record-layer/pull/4690)
* Bump org.jline:jline from 4.4.5 to 4.4.6 - [PR #4725](https://github.com/FoundationDB/fdb-record-layer/pull/4725)
* Bump soupsieve from 2.9.2 to 2.10 in /docs/sphinx - [PR #4724](https://github.com/FoundationDB/fdb-record-layer/pull/4724)

</details>


**[Full Changelog (4.16.3.0...4.16.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.16.3.0...4.16.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.13.3.0`, ❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`, ✅`4.16.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/38788147276)



{#release-4-16-3-0}

### 4.16.3.0



**[Full Changelog (4.16.2.0...4.16.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.16.2.0...4.16.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.13.2.0`, ❌`4.13.3.0`, ❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/37783531528)



{#release-4-16-2-0}

### 4.16.2.0

<h4> New Features </h4>

* Optimize `MetaDataProtoEditor.renameRecordTypes()` - [PR #4536](https://github.com/FoundationDB/fdb-record-layer/pull/4536)
* Support uncorrelated `EXISTS` subqueries in the select list and `HAVING` clause of grouped queries - [PR #4671](https://github.com/FoundationDB/fdb-record-layer/pull/4671)
<h4> Bug Fixes </h4>

* Swap rather than negate a comparison that is absorbed by its right operand - [PR #4713](https://github.com/FoundationDB/fdb-record-layer/pull/4713)
* Remove potential deadlock during `saveRecord` and `deleteRecord` that could occur if the subspace was not cached - [PR #4719](https://github.com/FoundationDB/fdb-record-layer/pull/4719)
* Honor the `HAVING` clause in queries without `GROUP BY` or aggregate functions - [PR #4682](https://github.com/FoundationDB/fdb-record-layer/pull/4682)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Refactor cost model by splitting up the various steps into defined tiebreakers - [PR #3993](https://github.com/FoundationDB/fdb-record-layer/pull/3993)
* Resolve flaky test `RankIndexTest.concurrentMutationsToRankIndex` by disabling unsafe concurrency mode - [PR #4716](https://github.com/FoundationDB/fdb-record-layer/pull/4716)
* Fix flaky TransactionBoundDatabaseTest.copyMultipleStores - [PR #4717](https://github.com/FoundationDB/fdb-record-layer/pull/4717)
* Refactor `RemoveSortRule` - [PR #4689](https://github.com/FoundationDB/fdb-record-layer/pull/4689)

</details>


**[Full Changelog (4.16.1.0...4.16.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.16.1.0...4.16.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.13.2.0`, ❌`4.13.3.0`, ❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`, ✅`4.16.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/37766901845)



{#release-4-16-1-0}

### 4.16.1.0

<h4> Breaking Changes </h4>

* Bump minor version to 4.16 - [PR #4709](https://github.com/FoundationDB/fdb-record-layer/pull/4709)
* Remove shaded variant from our published artifacts - [PR #4662](https://github.com/FoundationDB/fdb-record-layer/pull/4662)
* Flow the `WITH ORDINALITY` struct as a record constructor value - [PR #4696](https://github.com/FoundationDB/fdb-record-layer/pull/4696)
* Stop publishing `fdb-record-layer-core`'s `-all` variant - [PR #4663](https://github.com/FoundationDB/fdb-record-layer/pull/4663)
<h4> New Features </h4>

* Guard `loadRecord`, `deleteRecord`, and `saveRecord` behind `AsyncLock`s - [PR #4523](https://github.com/FoundationDB/fdb-record-layer/pull/4523)
* Stop supporting 1-based explode ordinals - [PR #4704](https://github.com/FoundationDB/fdb-record-layer/pull/4704)
* PLAN_CACHE_WRITE_ONLY planner option - [PR #4654](https://github.com/FoundationDB/fdb-record-layer/pull/4654)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fix peter-evans/create-pull-request version to v8.1.1 (the latest release) instead of HEAD - [PR #4703](https://github.com/FoundationDB/fdb-record-layer/pull/4703)
* Add a test for resuming a SQL continuation whose index was replaced - [PR #4705](https://github.com/FoundationDB/fdb-record-layer/pull/4705)
* Bump idna from 3.19 to 3.20 in /docs/sphinx - [PR #4701](https://github.com/FoundationDB/fdb-record-layer/pull/4701)
* Bump org.jline:jline from 4.4.3 to 4.4.5 - [PR #4698](https://github.com/FoundationDB/fdb-record-layer/pull/4698)
* Bump urllib3 from 2.7.0 to 2.8.0 in /docs/sphinx - [PR #4700](https://github.com/FoundationDB/fdb-record-layer/pull/4700)

</details>


**[Full Changelog (4.15.3.0...4.16.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.15.3.0...4.16.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.13.1.0`, ❌`4.13.2.0`, ❌`4.13.3.0`, ❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ❌`4.14.2.0`, ❌`4.15.1.0`, ✅`4.15.2.0`, ✅`4.15.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/37315080487)



{#release-4-15}

## 4.15

{#release-4-15-3-0}

### 4.15.3.0

<h4> Bug Fixes </h4>

* revert #4630 - [PR #4702](https://github.com/FoundationDB/fdb-record-layer/pull/4702)
* Fix `EXISTS` subqueries being ignored in views and SQL functions - [PR #4673](https://github.com/FoundationDB/fdb-record-layer/pull/4673)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Reorganize and extend `subquery-tests.yamsql` - [PR #4667](https://github.com/FoundationDB/fdb-record-layer/pull/4667)

</details>


**[Full Changelog (4.15.2.0...4.15.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.15.2.0...4.15.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.12.18.0`, ❌`4.13.1.0`, ❌`4.13.2.0`, ❌`4.13.3.0`, ❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ✅`4.14.2.0`, ✅`4.15.1.0`, ✅`4.15.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/36941124647)



{#release-4-15-2-0}

### 4.15.2.0

<h4> New Features </h4>

* Let an explode declare the shape of the value it flows - [PR #4650](https://github.com/FoundationDB/fdb-record-layer/pull/4650)
* Make an unsatisfiable Guardiann split diagnosable and correct the test child-size floor - [PR #4660](https://github.com/FoundationDB/fdb-record-layer/pull/4660)
<h4> Bug Fixes </h4>

* Resolve synthetic record types when evaluating an index predicate - [PR #4652](https://github.com/FoundationDB/fdb-record-layer/pull/4652)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Remove the unused `Expression.isAggregate()` method - [PR #4681](https://github.com/FoundationDB/fdb-record-layer/pull/4681)
* Fix empty Teamscale coverage for the CI Tests and Mixed Mode Tests partitions - [PR #4666](https://github.com/FoundationDB/fdb-record-layer/pull/4666)
* Bump org.jline:jline from 4.4.2 to 4.4.3 - [PR #4664](https://github.com/FoundationDB/fdb-record-layer/pull/4664)
* Bump actions/setup-java from 6.0.0 to 6.0.1 in /actions/setup-base-env - [PR #4665](https://github.com/FoundationDB/fdb-record-layer/pull/4665)
* Surface the merge failure that a stalled Guardiann drain currently hides - [PR #4661](https://github.com/FoundationDB/fdb-record-layer/pull/4661)

</details>


**[Full Changelog (4.15.1.0...4.15.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.15.1.0...4.15.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.12.16.0`, ❌`4.12.18.0`, ❌`4.13.1.0`, ❌`4.13.2.0`, ❌`4.13.3.0`, ❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ✅`4.14.2.0`, ✅`4.15.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/36707880057)



{#release-4-15-1-0}

### 4.15.1.0

<h4> Breaking Changes </h4>

* Make SQL AT unnesting use 0-based explode ordinals - [PR #4633](https://github.com/FoundationDB/fdb-record-layer/pull/4633)
* Cleanup `KeyValueCursor` continuations and reject output from older versions - [PR #4630](https://github.com/FoundationDB/fdb-record-layer/pull/4630)
<h4> New Features </h4>

* Support for Indexes over `unnestedRecordType`s in Relational - [PR #4467](https://github.com/FoundationDB/fdb-record-layer/pull/4467)
<h4> Bug Fixes </h4>

* Reject non-indexable aggregates in `GroupByExpression.subsumedBy()` - [PR #4643](https://github.com/FoundationDB/fdb-record-layer/pull/4643)
<h4> Dependency Updates </h4>

* Bump grpc from 1.83.1 to 1.84.0 - [PR #4637](https://github.com/FoundationDB/fdb-record-layer/pull/4637)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Re-attach proto2 extensions when loading meta-data from JSON - [PR #4477](https://github.com/FoundationDB/fdb-record-layer/pull/4477)
* Bump minor version to 4.15 - [PR #4656](https://github.com/FoundationDB/fdb-record-layer/pull/4656)
* Bump org.yaml:snakeyaml from 2.6 to 2.7 - [PR #4638](https://github.com/FoundationDB/fdb-record-layer/pull/4638)
* Bump org.jline:jline from 4.4.0 to 4.4.2 - [PR #4640](https://github.com/FoundationDB/fdb-record-layer/pull/4640)
* Bump peter-evans/create-pull-request from c9f8b51aaac1dfba340a97878061732b0e738ec1 to 11e8dc7c9cc95aabee9cfaa85faaec8b50907340 - [PR #4635](https://github.com/FoundationDB/fdb-record-layer/pull/4635)
* Bump actions/deploy-pages from 5.0.0 to 5.0.1 - [PR #4636](https://github.com/FoundationDB/fdb-record-layer/pull/4636)

</details>


**[Full Changelog (4.14.2.0...4.15.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.14.2.0...4.15.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.12.15.0`, ❌`4.12.16.0`, ❌`4.12.18.0`, ❌`4.13.1.0`, ❌`4.13.2.0`, ❌`4.13.3.0`, ❌`4.13.4.0`, ❌`4.13.5.0`, ❌`4.14.1.0`, ✅`4.14.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/35985793444)



{#release-4-14}

## 4.14

{#release-4-14-2-0}

### 4.14.2.0

<h4> New Features </h4>

* Allow EXPLODE WITH ORDINALITY to flow 0-based ordinals - [PR #4625](https://github.com/FoundationDB/fdb-record-layer/pull/4625)
* Improve Guardiann split/merge policy: peak-relative merge threshold, normalized balance gates, retuned defaults - [PR #4604](https://github.com/FoundationDB/fdb-record-layer/pull/4604)


**[Full Changelog (4.14.1.0...4.14.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.14.1.0...4.14.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`, ✅`4.12.18.0`, ✅`4.13.1.0`, ✅`4.13.2.0`, ✅`4.13.3.0`, ✅`4.13.4.0`, ✅`4.13.5.0`, ✅`4.14.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/35200157249)



{#release-4-14-1-0}

### 4.14.1.0

<h4> Breaking Changes </h4>

* Only support SERIALIZABLE transaction isolation level - [PR #4603](https://github.com/FoundationDB/fdb-record-layer/pull/4603)
<h4> New Features </h4>

* Introduce new query option to execute the query using FDB's snapshot isolation - [PR #4364](https://github.com/FoundationDB/fdb-record-layer/pull/4364)
* Read index entries by evaluating a value rather than by running copiers - [PR #4593](https://github.com/FoundationDB/fdb-record-layer/pull/4593)
* Support an in-call `LIMIT` clause for `ARRAY_AGG()` - [PR #4600](https://github.com/FoundationDB/fdb-record-layer/pull/4600)
* Report the rank of each entry when scanning a rank index - [PR #4563](https://github.com/FoundationDB/fdb-record-layer/pull/4563)
<h4> Bug Fixes </h4>

* Fix NullPointerException when comparing an enum column against a literal in DDL - [PR #4624](https://github.com/FoundationDB/fdb-record-layer/pull/4624)
* Make agility context account for clear() size in quota - [PR #4574](https://github.com/FoundationDB/fdb-record-layer/pull/4574)
* Fix double counting in the sliding window index when writes happen while the index is `WRITE_ONLY` - [PR #4405](https://github.com/FoundationDB/fdb-record-layer/pull/4405)
* Fix Cascades planner treating IS NOT DISTINCT FROM as unusable for index scans - [PR #4598](https://github.com/FoundationDB/fdb-record-layer/pull/4598)
* Reject `IN (SELECT …)` subqueries properly as `UNSUPPORTED_QUERY` - [PR #4595](https://github.com/FoundationDB/fdb-record-layer/pull/4595)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Change OperationsTest to not use `join` - [PR #4609](https://github.com/FoundationDB/fdb-record-layer/pull/4609)
* Bump org.jline:jline from 4.3.1 to 4.4.0 - [PR #4611](https://github.com/FoundationDB/fdb-record-layer/pull/4611)
* Bump com.palantir.git-version from 5.0.0 to 5.1.0 - [PR #4610](https://github.com/FoundationDB/fdb-record-layer/pull/4610)
* Bump actions/setup-java from 5.7.0 to 6.0.0 in /actions/setup-base-env - [PR #4613](https://github.com/FoundationDB/fdb-record-layer/pull/4613)
* Bump imagesize from 2.0.0 to 2.0.1 in /docs/sphinx - [PR #4612](https://github.com/FoundationDB/fdb-record-layer/pull/4612)
* Cover DELETE against a GuardiANN index - [PR #4614](https://github.com/FoundationDB/fdb-record-layer/pull/4614)
* Documentation and test coverage for the size of the `ARRAY_AGG()` partial state - [PR #4597](https://github.com/FoundationDB/fdb-record-layer/pull/4597)

</details>


**[Full Changelog (4.13.5.0...4.14.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.13.5.0...4.14.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`, ✅`4.12.18.0`, ✅`4.13.1.0`, ✅`4.13.2.0`, ✅`4.13.3.0`, ✅`4.13.4.0`, ✅`4.13.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/35113697391)



{#release-4-13}

## 4.13

{#release-4-13-5-0}

### 4.13.5.0

<h4> Breaking Changes </h4>

* Decode the doubled-quote escape in string literals - [PR #4524](https://github.com/FoundationDB/fdb-record-layer/pull/4524)
<h4> New Features </h4>

* Expose client knobs through the `FDBDatabaseFactory` - [PR #4488](https://github.com/FoundationDB/fdb-record-layer/pull/4488)
* Allow a bare table alias to be passed as an aggregate argument - [PR #4535](https://github.com/FoundationDB/fdb-record-layer/pull/4535)
* Route aggregate index plan breadcrumb values through the match candidate - [PR #4550](https://github.com/FoundationDB/fdb-record-layer/pull/4550)
* Rewrite the materialized view index generator using generated Value visitation - [PR #4525](https://github.com/FoundationDB/fdb-record-layer/pull/4525)
* Make index-entry-to-record conversion an explicit contract - [PR #4547](https://github.com/FoundationDB/fdb-record-layer/pull/4547)
<h4> Performance Improvements </h4>

* Clean up completed entries from the `LockRegistry` - [PR #4545](https://github.com/FoundationDB/fdb-record-layer/pull/4545)
<h4> Dependency Updates </h4>

* Bump io.dropwizard.metrics:metrics-core from 4.2.28 to 4.2.39 - [PR #4511](https://github.com/FoundationDB/fdb-record-layer/pull/4511)
* Bump guava from 33.6.0-jre to 33.7.1-jre - [PR #4551](https://github.com/FoundationDB/fdb-record-layer/pull/4551)
* Bump grpc from 1.83.0 to 1.83.1 - [PR #4556](https://github.com/FoundationDB/fdb-record-layer/pull/4556)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Preserve custom FieldOptions extensions when loading schema metadata from JSON - [PR #4540](https://github.com/FoundationDB/fdb-record-layer/pull/4540)
* Bump idna from 3.18 to 3.19 in /docs/sphinx - [PR #4555](https://github.com/FoundationDB/fdb-record-layer/pull/4555)
* Disable the Gradle problems report - [PR #4591](https://github.com/FoundationDB/fdb-record-layer/pull/4591)
* Add yamsql test coverage for anti-joins and `NOT EXISTS` - [PR #4594](https://github.com/FoundationDB/fdb-record-layer/pull/4594)
* Bump charset-normalizer from 3.5.0 to 3.5.1 in /docs/sphinx - [PR #4554](https://github.com/FoundationDB/fdb-record-layer/pull/4554)
* Bump pygments from 2.20.0 to 2.21.0 in /docs/sphinx - [PR #4552](https://github.com/FoundationDB/fdb-record-layer/pull/4552)
* Add pull request job for validating the documentation build - [PR #4510](https://github.com/FoundationDB/fdb-record-layer/pull/4510)
* Update `.idea/checkstyle-idea.xml` - [PR #4590](https://github.com/FoundationDB/fdb-record-layer/pull/4590)
* Add tests to pin Issue #4573 - [PR #4589](https://github.com/FoundationDB/fdb-record-layer/pull/4589)
* docs: document online index building - [PR #4562](https://github.com/FoundationDB/fdb-record-layer/pull/4562)
* Bump gradle-wrapper from 9.7.0 to 9.7.1 - [PR #4561](https://github.com/FoundationDB/fdb-record-layer/pull/4561)
* Warn that setThreadsPerClientVersion needs an external client - [PR #4560](https://github.com/FoundationDB/fdb-record-layer/pull/4560)
* Bump com.github.spotbugs:spotbugs-annotations from 4.10.3 to 4.10.4 - [PR #4557](https://github.com/FoundationDB/fdb-record-layer/pull/4557)
* Bump peter-evans/create-pull-request from b99c9ae23bcf83f0f5aa571c2f0093de8aa85036 to c9f8b51aaac1dfba340a97878061732b0e738ec1 - [PR #4553](https://github.com/FoundationDB/fdb-record-layer/pull/4553)
* Bump com.github.spotbugs from 6.5.10 to 6.5.11 - [PR #4558](https://github.com/FoundationDB/fdb-record-layer/pull/4558)
* Move the entries in the release notes for 4.13.4.0 so that test- and build-only dependencies are in the "Build/Test etc." section - [PR #4548](https://github.com/FoundationDB/fdb-record-layer/pull/4548)
* Document SQL support in the FAQ - [PR #4546](https://github.com/FoundationDB/fdb-record-layer/pull/4546)

</details>


**[Full Changelog (4.13.4.0...4.13.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.13.4.0...4.13.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`, ✅`4.12.18.0`, ✅`4.13.1.0`, ✅`4.13.2.0`, ✅`4.13.3.0`, ✅`4.13.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/34466854690)



{#release-4-13-4-0}

### 4.13.4.0

<h4> Breaking Changes </h4>

* Reject duplicate index maintainer factory registrations - [PR #4541](https://github.com/FoundationDB/fdb-record-layer/pull/4541)
* Add SQL comment support to the Relational lexer - [PR #4392](https://github.com/FoundationDB/fdb-record-layer/pull/4392)
<h4> New Features </h4>

* Streaming aggregation implementation of `ARRAY_AGG()` - [PR #4463](https://github.com/FoundationDB/fdb-record-layer/pull/4463)
<h4> Bug Fixes </h4>

* Fix an aggregate over a whole-record argument planning incorrectly - [PR #4501](https://github.com/FoundationDB/fdb-record-layer/pull/4501)
* Fix unknown type error that the `MetaDataEvolutionValidator` could hit when validating index evolution on renamed types - [PR #4475](https://github.com/FoundationDB/fdb-record-layer/pull/4475)
<h4> Dependency Updates </h4>

* Bump com.ibm.icu:icu4j from 69.1 to 78.3 - [PR #4519](https://github.com/FoundationDB/fdb-record-layer/pull/4519)
* Bump commons-cli:commons-cli from 1.5.0 to 1.11.0 - [PR #4512](https://github.com/FoundationDB/fdb-record-layer/pull/4512)
* Update protobuf from 3.25.8 to 3.25.9 - [PR #4497](https://github.com/FoundationDB/fdb-record-layer/pull/4497)
* Bump log4j from 2.25.5 to 2.26.1 - [PR #4506](https://github.com/FoundationDB/fdb-record-layer/pull/4506)
* Bump guava from 33.4.8-jre to 33.6.0-jre and caffeine from 3.1.8 to 3.2.4 - [PR #4483](https://github.com/FoundationDB/fdb-record-layer/pull/4483)
* Bump grpc from 1.64.1 to 1.83.0 - [PR #4485](https://github.com/FoundationDB/fdb-record-layer/pull/4485)
* Bump com.squareup:javapoet from 1.12.0 to 1.13.0 - [PR #4484](https://github.com/FoundationDB/fdb-record-layer/pull/4484)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Document `ARRAY_AGG()` - [PR #4472](https://github.com/FoundationDB/fdb-record-layer/pull/4472)
* Deduplicate `Expression.pullUp()` and `Expressions.pullUp()` - [PR #4500](https://github.com/FoundationDB/fdb-record-layer/pull/4500)
* Enable the Gradle configuration cache by default - [PR #4517](https://github.com/FoundationDB/fdb-record-layer/pull/4517)
* Make further Gradle tasks compatible with the configuration cache - [PR #4516](https://github.com/FoundationDB/fdb-record-layer/pull/4516)
* Add percent-change histogram to metrics diff report - [PR #4247](https://github.com/FoundationDB/fdb-record-layer/pull/4247)
* Fix missing directory field in github-actions dependabot entry - [PR #4451](https://github.com/FoundationDB/fdb-record-layer/pull/4451)
* Configure dependabot to also look at the `actions` folder when updating `github-actions` dependencies - [PR #4496](https://github.com/FoundationDB/fdb-record-layer/pull/4496)
* Bump org.apache.httpcomponents.client5:httpclient5 from 5.6.1 to 5.6.4 - [PR #4513](https://github.com/FoundationDB/fdb-record-layer/pull/4513)
* Bump charset-normalizer from 3.4.9 to 3.5.0 in /docs/sphinx - [PR #4529](https://github.com/FoundationDB/fdb-record-layer/pull/4529)
* Bump com.github.spotbugs from 6.5.9 to 6.5.10 - [PR #4514](https://github.com/FoundationDB/fdb-record-layer/pull/4514)
* Bump gradle-wrapper from 9.5.1 to 9.7.0 - [PR #4504](https://github.com/FoundationDB/fdb-record-layer/pull/4504)
* Bump cqse/teamscale-upload-action from 2.9.6 to 2.10.0 in /actions/teamscale-upload - [PR #4509](https://github.com/FoundationDB/fdb-record-layer/pull/4509)
* Bump junit from 6.1.2 to 6.1.3 - [PR #4508](https://github.com/FoundationDB/fdb-record-layer/pull/4508)
* Bump com.google.code.gson:gson from 2.13.2 to 2.14.0 - [PR #4507](https://github.com/FoundationDB/fdb-record-layer/pull/4507)
* Bump actions/cache from 5.0.4 to 6.1.0 - [PR #4493](https://github.com/FoundationDB/fdb-record-layer/pull/4493)
* Bump peter-evans/create-pull-request from bb88e27d3f9cc69c8bc689eba126096c6fe3dded to b99c9ae23bcf83f0f5aa571c2f0093de8aa85036 - [PR #4494](https://github.com/FoundationDB/fdb-record-layer/pull/4494)
* Bump actions/download-artifact from 8.0.0 to 8.0.1 - [PR #4491](https://github.com/FoundationDB/fdb-record-layer/pull/4491)
* Bump actions/checkout from 6.0.2 to 7.0.1 - [PR #4495](https://github.com/FoundationDB/fdb-record-layer/pull/4495)
* Bump org.jline:jline from 4.1.3 to 4.3.1 - [PR #4487](https://github.com/FoundationDB/fdb-record-layer/pull/4487)
* Bump junit from 6.1.0 to 6.1.2 - [PR #4486](https://github.com/FoundationDB/fdb-record-layer/pull/4486)

</details>


**[Full Changelog (4.13.3.0...4.13.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.13.3.0...4.13.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`, ✅`4.12.18.0`, ✅`4.13.1.0`, ✅`4.13.2.0`, ✅`4.13.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/33622705086)



{#release-4-13-3-0}

### 4.13.3.0

<h4> Bug Fixes </h4>

* Revert "Clean up KeyValueCursorBase.SerializationMode (#4436)" - [PR #4482](https://github.com/FoundationDB/fdb-record-layer/pull/4482)
* Parameter bound to NULL works the same as inline NULL when it is used as predicate - [PR #4469](https://github.com/FoundationDB/fdb-record-layer/pull/4469)
* Reject `NULL` values in `IN` lists during normalization - [PR #4480](https://github.com/FoundationDB/fdb-record-layer/pull/4480)


**[Full Changelog (4.13.2.0...4.13.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.13.2.0...4.13.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`, ✅`4.12.18.0`, ✅`4.13.1.0`, ✅`4.13.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/32409892474)



{#release-4-13-2-0}

### 4.13.2.0

<h4> New Features </h4>

* Select merge and predicate pushdown after optimize - [PR #4394](https://github.com/FoundationDB/fdb-record-layer/pull/4394)
* Refinements around nullable `ARRAY` types and `NULL` array elements - [PR #4453](https://github.com/FoundationDB/fdb-record-layer/pull/4453)
<h4> Bug Fixes </h4>

* Address display name of logical type filter and instert/update/delete expressions using storage name - [PR #4437](https://github.com/FoundationDB/fdb-record-layer/pull/4437)
* fix problem around collapsed replicated references - [PR #4476](https://github.com/FoundationDB/fdb-record-layer/pull/4476)
* Indexer heartbeat during drain merge - [PR #4465](https://github.com/FoundationDB/fdb-record-layer/pull/4465)
<h4> Performance Improvements </h4>

* Add a conditional rule `decorrelateThenSimplification` to `RewritingRuleSet` - [PR #4417](https://github.com/FoundationDB/fdb-record-layer/pull/4417)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Clean up AggregateCursor serializationMode - [PR #4468](https://github.com/FoundationDB/fdb-record-layer/pull/4468)
* Add a skill for stacked pull requests and the upstream branch naming convention - [PR #4449](https://github.com/FoundationDB/fdb-record-layer/pull/4449)

</details>


**[Full Changelog (4.13.1.0...4.13.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.13.1.0...4.13.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`, ✅`4.12.18.0`, ✅`4.13.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/32346446263)



{#release-4-13-1-0}

### 4.13.1.0

<h4> Breaking Changes </h4>

* Update `LIKE` matching to a new polynomial time algorithm with modified `ESCAPE` semantics - [PR #4430](https://github.com/FoundationDB/fdb-record-layer/pull/4430)
* Clean up KeyValueCursorBase.SerializationMode - [PR #4436](https://github.com/FoundationDB/fdb-record-layer/pull/4436)
<h4> New Features </h4>

* Vector merge index - [PR #4418](https://github.com/FoundationDB/fdb-record-layer/pull/4418)
* Group `SelectMergeRule` and `PredicatePushDownRule` into a conditional rule - [PR #4461](https://github.com/FoundationDB/fdb-record-layer/pull/4461)
* Yamlsql CHECK_EXPLAIN also updates explain in metrics file - [PR #4434](https://github.com/FoundationDB/fdb-record-layer/pull/4434)
* Add a planner configuration to prefer a vector index engine - [PR #4423](https://github.com/FoundationDB/fdb-record-layer/pull/4423)
* Correctly derive the nullability of the `COALESCE()` result type - [PR #4440](https://github.com/FoundationDB/fdb-record-layer/pull/4440)
* Grammar and semantic analysis for `ARRAY_AGG()` - [PR #4425](https://github.com/FoundationDB/fdb-record-layer/pull/4425)
<h4> Bug Fixes </h4>

* Refine syntax checks in `ExpressionVisitor#visitAggregateWindowedFunction()` - [PR #4424](https://github.com/FoundationDB/fdb-record-layer/pull/4424)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Update the minor version to 4.13 - [PR #4473](https://github.com/FoundationDB/fdb-record-layer/pull/4473)
* Fix `addExplainInsertsExplainBlockIntoFile` test after #4434 - [PR #4462](https://github.com/FoundationDB/fdb-record-layer/pull/4462)
* Sync explains in `.metrics.yaml` after #4440 - [PR #4460](https://github.com/FoundationDB/fdb-record-layer/pull/4460)
* Update documentation-related Python dependencies - [PR #4450](https://github.com/FoundationDB/fdb-record-layer/pull/4450)
* Add stable anchors to release notes and clean up table of contents - [PR #4441](https://github.com/FoundationDB/fdb-record-layer/pull/4441)
* Cleanups in `MetaDataProtoEditor` - [PR #4412](https://github.com/FoundationDB/fdb-record-layer/pull/4412)
* Fix mismatched explains in YAML metrics file - [PR #4439](https://github.com/FoundationDB/fdb-record-layer/pull/4439)
* Pending queue indexer add log message - [PR #4426](https://github.com/FoundationDB/fdb-record-layer/pull/4426)
* Push updates changes during `publish.yml` even if `publish_artifacts` fails - [PR #4415](https://github.com/FoundationDB/fdb-record-layer/pull/4415)
* Use the new Sonatype API for publishing instead of the legacy publishing plugin - [PR #4402](https://github.com/FoundationDB/fdb-record-layer/pull/4402)

</details>


**[Full Changelog (4.12.18.0...4.13.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.18.0...4.13.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`, ✅`4.12.18.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/32147444241)



{#release-4-12}

## 4.12

{#release-4-12-18-0}

### 4.12.18.0

<h4> New Features </h4>

* add additional vector options prematurely - [PR #4422](https://github.com/FoundationDB/fdb-record-layer/pull/4422)
* Use IndexState predicates instead of comparing index states directly - [PR #4410](https://github.com/FoundationDB/fdb-record-layer/pull/4410)
* Make `PredicatePushDownRule` and `SelectMergeRule` fire on final expressions - [PR #4382](https://github.com/FoundationDB/fdb-record-layer/pull/4382)
* Support SELECT without a FROM clause - [PR #4199](https://github.com/FoundationDB/fdb-record-layer/pull/4199)
* Introduce conditional planner rules (`ConditionalCascadesRule`) - [PR #4332](https://github.com/FoundationDB/fdb-record-layer/pull/4332)
* Introduce SchemaExistsBehavior when saving schemas - [PR #4363](https://github.com/FoundationDB/fdb-record-layer/pull/4363)
* Allow for the `MetaDataEvolutionValidator` to be configured to ignore a fixed set of options - [PR #4399](https://github.com/FoundationDB/fdb-record-layer/pull/4399)
* Improve function encapsulation API - [PR #4397](https://github.com/FoundationDB/fdb-record-layer/pull/4397)
* GuardiANN DDL - [PR #4398](https://github.com/FoundationDB/fdb-record-layer/pull/4398)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Bump version to 4.12.17.0 - [PR #4427](https://github.com/FoundationDB/fdb-record-layer/pull/4427)
* Add a root `.gitattributes` file - [PR #4419](https://github.com/FoundationDB/fdb-record-layer/pull/4419)
* Rework the “Building the Record Layer” guide - [PR #4358](https://github.com/FoundationDB/fdb-record-layer/pull/4358)
* Simplify `EventKeeperTranslator` so that it references pre-existing events rather than creating copies - [PR #3990](https://github.com/FoundationDB/fdb-record-layer/pull/3990)
* Document the CREATE STORED QUERY DDL - [PR #4411](https://github.com/FoundationDB/fdb-record-layer/pull/4411)
* Generate empty code coverage when no tests are run - [PR #4413](https://github.com/FoundationDB/fdb-record-layer/pull/4413)
* Remove the `asciitable` dependency - [PR #4386](https://github.com/FoundationDB/fdb-record-layer/pull/4386)
* Update SpotBugs from 4.9.0 to 4.10.3 - [PR #4388](https://github.com/FoundationDB/fdb-record-layer/pull/4388)
* Use GitHub private vulnerability reporting for security issues - [PR #4408](https://github.com/FoundationDB/fdb-record-layer/pull/4408)
* Update the `shadow` Gradle plugin - [PR #4383](https://github.com/FoundationDB/fdb-record-layer/pull/4383)
* Update the `java-diff-utils` dependency - [PR #4385](https://github.com/FoundationDB/fdb-record-layer/pull/4385)
* Update the `protobuf` Gradle plugin - [PR #4384](https://github.com/FoundationDB/fdb-record-layer/pull/4384)
* Exclude some Nullability annotations from auto import - [PR #4403](https://github.com/FoundationDB/fdb-record-layer/pull/4403)

</details>


**[Full Changelog (4.12.16.0...4.12.18.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.16.0...4.12.18.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`, ✅`4.12.16.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/31171645762)



{#release-4-12-16-0}

### 4.12.16.0

<h4> New Features </h4>

* Support pending write queue specifically in the sliding window index maintainer - [PR #4370](https://github.com/FoundationDB/fdb-record-layer/pull/4370)
* Add deleteStoreAsync that checks StoreHeader before bumping MetaDataVersionStamp - [PR #4354](https://github.com/FoundationDB/fdb-record-layer/pull/4354)


**[Full Changelog (4.12.15.0...4.12.16.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.15.0...4.12.16.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`, ✅`4.12.15.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/30306714390)



{#release-4-12-15-0}

### 4.12.15.0

<h4> Breaking Changes </h4>

* Convert queryOptions to statementOptions - [PR #4362](https://github.com/FoundationDB/fdb-record-layer/pull/4362)
<h4> New Features </h4>

* Case-insensitive canonical query representation - [PR #4379](https://github.com/FoundationDB/fdb-record-layer/pull/4379)
* Make the pending write queue max queue size configurable. - [PR #4389](https://github.com/FoundationDB/fdb-record-layer/pull/4389)
* support GuardiANN in VectorIndexMaintainer - [PR #4357](https://github.com/FoundationDB/fdb-record-layer/pull/4357)
* Disable on queue full - [PR #4373](https://github.com/FoundationDB/fdb-record-layer/pull/4373)
<h4> Bug Fixes </h4>

* Fix issue with drain always conflicting with enqueues - [PR #4380](https://github.com/FoundationDB/fdb-record-layer/pull/4380)
* Correctly disable replaced index when the replacement is disabled during checkVersion - [PR #4371](https://github.com/FoundationDB/fdb-record-layer/pull/4371)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Skip over external server version 4.12.14.0 - [PR #4400](https://github.com/FoundationDB/fdb-record-layer/pull/4400)
* Fix merge skew - [PR #4395](https://github.com/FoundationDB/fdb-record-layer/pull/4395)
* fixed: primaries assigned to a non-nearest cluster (X of Y) exceed th… - [PR #4387](https://github.com/FoundationDB/fdb-record-layer/pull/4387)
* Update the `jts` and `log4j` dependencies; remove `h2` and `opencsv` - [PR #4368](https://github.com/FoundationDB/fdb-record-layer/pull/4368)
* Avoid unnecessary configuration of Gradle tasks (lazy realization) - [PR #4365](https://github.com/FoundationDB/fdb-record-layer/pull/4365)
* Eliminate remaining usages of Apache Commons Lang - [PR #4378](https://github.com/FoundationDB/fdb-record-layer/pull/4378)
* Remove aged-out `schema_template` variants - [PR #4377](https://github.com/FoundationDB/fdb-record-layer/pull/4377)

</details>


**[Full Changelog (4.12.13.0...4.12.15.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.13.0...4.12.15.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.4.0`, ✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`, ✅`4.12.13.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/30281940581)



{#release-4-12-13-0}

### 4.12.13.0

<h4> Breaking Changes </h4>

* Pending write queue infrastructure to support non-trivial indexes - [PR #4350](https://github.com/FoundationDB/fdb-record-layer/pull/4350)
<h4> New Features </h4>

* Add support for user-defined macro functions with arbitrary expressions - [PR #4318](https://github.com/FoundationDB/fdb-record-layer/pull/4318)
* Write pending queue during online indexing - [PR #4293](https://github.com/FoundationDB/fdb-record-layer/pull/4293)
* GuardiANN - [PR #4083](https://github.com/FoundationDB/fdb-record-layer/pull/4083)
* Change syntax to CREATE STORED QUERY - [PR #4327](https://github.com/FoundationDB/fdb-record-layer/pull/4327)
* Support temporary functions in stored queries - [PR #4291](https://github.com/FoundationDB/fdb-record-layer/pull/4291)
* Pending writes queue - [PR #4309](https://github.com/FoundationDB/fdb-record-layer/pull/4309)
* Store queries in schema template and warmup plan cache on startup - [PR #4157](https://github.com/FoundationDB/fdb-record-layer/pull/4157)
<h4> Bug Fixes </h4>

* Update plans with array expressions after merging #4171 - [PR #4372](https://github.com/FoundationDB/fdb-record-layer/pull/4372)
* Improve handling of nested arrays and arrays of nullable values - [PR #4171](https://github.com/FoundationDB/fdb-record-layer/pull/4171)
* Fix explain string for SubscriptValue - [PR #4302](https://github.com/FoundationDB/fdb-record-layer/pull/4302)
<h4> Performance Improvements </h4>

* Cleanups and micro-optimizations around `deserializeRecordMetaData()` - [PR #4351](https://github.com/FoundationDB/fdb-record-layer/pull/4351)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Run scalarFallbackTest with tests not style during release - [PR #4376](https://github.com/FoundationDB/fdb-record-layer/pull/4376)
* Remove usage of List.getFirst() from test - [PR #4375](https://github.com/FoundationDB/fdb-record-layer/pull/4375)
* Pin the Java toolchain to JDK 21 using `java { toolchain {…} }` - [PR #4366](https://github.com/FoundationDB/fdb-record-layer/pull/4366)
* Gradle/Groovy code quality improvements - [PR #4367](https://github.com/FoundationDB/fdb-record-layer/pull/4367)
* Make various tasks compatible with the Gradle Configuration Cache - [PR #4356](https://github.com/FoundationDB/fdb-record-layer/pull/4356)
* Skip subproject tests during PRB if the code is unaffected - [PR #4328](https://github.com/FoundationDB/fdb-record-layer/pull/4328)
* Install Mockito as a JVM -javaagent on every Test task - [PR #4349](https://github.com/FoundationDB/fdb-record-layer/pull/4349)
* reduce the _large_ sample size to 50_000 - [PR #4331](https://github.com/FoundationDB/fdb-record-layer/pull/4331)
* Restructure the SQL reference - [PR #4330](https://github.com/FoundationDB/fdb-record-layer/pull/4330)
* Migrate fdb-record-layer-core test bases to testFixtures - [PR #4297](https://github.com/FoundationDB/fdb-record-layer/pull/4297)
* Change the nightly workflow so that it runs nightly modules in parallel - [PR #4329](https://github.com/FoundationDB/fdb-record-layer/pull/4329)
* Introduce `AbstractCascadesRule` and split rule kinds into interfaces - [PR #4322](https://github.com/FoundationDB/fdb-record-layer/pull/4322)
* Normalize all headings in the Sphinx documentation - [PR #4324](https://github.com/FoundationDB/fdb-record-layer/pull/4324)
* Overhaul `README.md` and Sphinx `index.md` - [PR #4321](https://github.com/FoundationDB/fdb-record-layer/pull/4321)
* Introduce minimal parallelism in tests - [PR #4319](https://github.com/FoundationDB/fdb-record-layer/pull/4319)
* Clean up the structure of the Sphinx documentation - [PR #4314](https://github.com/FoundationDB/fdb-record-layer/pull/4314)
* teamscale_upload workflow: Convert array of pull requests to json - [PR #4307](https://github.com/FoundationDB/fdb-record-layer/pull/4307)
* Investigate teamscale_upload PR summary - [PR #4303](https://github.com/FoundationDB/fdb-record-layer/pull/4303)
* Upgrade JUnit 5.14.4 -> 6.1.0 - [PR #4294](https://github.com/FoundationDB/fdb-record-layer/pull/4294)
* Add PR information to the teamscale upload task - [PR #4299](https://github.com/FoundationDB/fdb-record-layer/pull/4299)

</details>


**[Full Changelog (4.12.12.0...4.12.13.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.12.0...4.12.13.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`, ✅`4.12.12.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/29912093802)



{#release-4-12-12-0}

### 4.12.12.0

<h4> New Features </h4>

* Add observability for the set of indexes updated in a transaction - [PR #4289](https://github.com/FoundationDB/fdb-record-layer/pull/4289)
* Extend deserialize retry to cover decryption failures - [PR #4290](https://github.com/FoundationDB/fdb-record-layer/pull/4290)
*   Refine DistinctRecordsProperty for EXPLODE WITH ORDINALITY - [PR #4285](https://github.com/FoundationDB/fdb-record-layer/pull/4285)
* SIMD support for vector operations - [PR #4218](https://github.com/FoundationDB/fdb-record-layer/pull/4218)
<h4> Bug Fixes </h4>

* Update `RecordTypeTable` so that `RelationalStruct`s with UUID-valued fields can be converted appropriately - [PR #4243](https://github.com/FoundationDB/fdb-record-layer/pull/4243)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Cache downloaded build assets using GitHub actions - [PR #4264](https://github.com/FoundationDB/fdb-record-layer/pull/4264)
* Use ArrayList rather than newArrayList from JCommander - [PR #4284](https://github.com/FoundationDB/fdb-record-layer/pull/4284)
* Add AI assistant tooling: AGENTS.md, CLAUDE.md, skills - [PR #4286](https://github.com/FoundationDB/fdb-record-layer/pull/4286)
* Update all test-only dependencies - [PR #4268](https://github.com/FoundationDB/fdb-record-layer/pull/4268)
* Remove unused bndtools dependency - [PR #4283](https://github.com/FoundationDB/fdb-record-layer/pull/4283)
* Add a test: online indexer takeover multi-target to single - [PR #4262](https://github.com/FoundationDB/fdb-record-layer/pull/4262)
* Add enough data in yamsql tests for force-continuation testing - [PR #4197](https://github.com/FoundationDB/fdb-record-layer/pull/4197)
* Introduce new microbenchmarks to compare perf of direct access API with SQL path - [PR #3996](https://github.com/FoundationDB/fdb-record-layer/pull/3996)
* Remove commonsCollections dependency - [PR #4282](https://github.com/FoundationDB/fdb-record-layer/pull/4282)

</details>


**[Full Changelog (4.12.11.0...4.12.12.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.11.0...4.12.12.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`, ✅`4.12.11.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/28028771688)



{#release-4-12-11-0}

### 4.12.11.0

<h4> Bug Fixes </h4>

* Avoid a case where the planner was erroneously dropping predicates - [PR #3965](https://github.com/FoundationDB/fdb-record-layer/pull/3965)
* Stabilize hash codes used by the planner - [PR #4263](https://github.com/FoundationDB/fdb-record-layer/pull/4263)
<h4> Performance Improvements </h4>

* Simplify `ComposeFieldValueOverFieldValueRule` - [PR #4258](https://github.com/FoundationDB/fdb-record-layer/pull/4258)


**[Full Changelog (4.12.10.0...4.12.11.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.10.0...4.12.11.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`, ✅`4.12.10.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/27554838526)



{#release-4-12-10-0}

### 4.12.10.0

<h4> New Features </h4>

* Define sliding window counters and timing events - [PR #4278](https://github.com/FoundationDB/fdb-record-layer/pull/4278)
* Allow table name as column reference to return row as struct (`SELECT t from t`) - [PR #4195](https://github.com/FoundationDB/fdb-record-layer/pull/4195)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add CREATE VIEW documentation - [PR #4208](https://github.com/FoundationDB/fdb-record-layer/pull/4208)

</details>


**[Full Changelog (4.12.9.0...4.12.10.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.9.0...4.12.10.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`, ✅`4.12.9.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/27360184639)



{#release-4-12-9-0}

### 4.12.9.0

<h4> Breaking Changes </h4>

* Disallow `LEFT` and `RIGHT` as simple identifiers in the SQL grammar - [PR #4272](https://github.com/FoundationDB/fdb-record-layer/pull/4272)
<h4> New Features </h4>

* Don’t generate unnecessary casts in `CastValue.inject()` - [PR #4252](https://github.com/FoundationDB/fdb-record-layer/pull/4252)
* kmeans package - [PR #4203](https://github.com/FoundationDB/fdb-record-layer/pull/4203)
* Indexer: fix typed records optimization - [PR #4244](https://github.com/FoundationDB/fdb-record-layer/pull/4244)
<h4> Bug Fixes </h4>

* Make the null-supplying side of `OUTER JOIN` nullable in the result value - [PR #4274](https://github.com/FoundationDB/fdb-record-layer/pull/4274)
* Fail if metrics are missing for a query in yaml-tests - [PR #4194](https://github.com/FoundationDB/fdb-record-layer/pull/4194)
* Fix an unreachable `if` branch in `QueryPredicateSimplificationRule` - [PR #4257](https://github.com/FoundationDB/fdb-record-layer/pull/4257)
<h4> Performance Improvements </h4>

* Removed a check from `checkVersion` that would clear the `omit_unsplit_record_suffix` on empty stores - [PR #4277](https://github.com/FoundationDB/fdb-record-layer/pull/4277)
* Enable efficient rule-index-based matching for `AbsorptionRule` - [PR #4255](https://github.com/FoundationDB/fdb-record-layer/pull/4255)
* Remove a dead call to `Simplification.optimize()` from `VectorIndexExpansionVisitor` - [PR #4256](https://github.com/FoundationDB/fdb-record-layer/pull/4256)
<h4> Dependency Updates </h4>

* Add a dependabot.yml to enable automatic dependency updates - [PR #4250](https://github.com/FoundationDB/fdb-record-layer/pull/4250)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* improve numerical stability of test - [PR #4276](https://github.com/FoundationDB/fdb-record-layer/pull/4276)
* Update some Gradle plugins and remove the `com.github.ben-manes.versions` plugin - [PR #4267](https://github.com/FoundationDB/fdb-record-layer/pull/4267)
* Expand the SQL documentation for ARRAY unnesting - [PR #4271](https://github.com/FoundationDB/fdb-record-layer/pull/4271)
* Harden GitHub Actions security posture - [PR #4249](https://github.com/FoundationDB/fdb-record-layer/pull/4249)
* Raise the `maxHeapSize` from 512 MB to 4 GB on Gradle `Test` tasks - [PR #4265](https://github.com/FoundationDB/fdb-record-layer/pull/4265)
* Delete `FoldConstantRule` - [PR #4259](https://github.com/FoundationDB/fdb-record-layer/pull/4259)

</details>


**[Full Changelog (4.12.8.0...4.12.9.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.8.0...4.12.9.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`, ✅`4.12.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/27294965829)



{#release-4-12-8-0}

### 4.12.8.0

<h4> New Features </h4>

* Implement some optimisations for value simplification and ConstrainedBooleans - [PR #4251](https://github.com/FoundationDB/fdb-record-layer/pull/4251)
* Generate plan offline - [PR #4223](https://github.com/FoundationDB/fdb-record-layer/pull/4223)
* Expose shutdown hook disablement through `FDBDatabaseFactory` - [PR #4246](https://github.com/FoundationDB/fdb-record-layer/pull/4246)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Update Gradle from 8.14 to 9.5.1 - [PR #4138](https://github.com/FoundationDB/fdb-record-layer/pull/4138)
* Indexer test: assert that no heartbeat is committed during index rebuild - [PR #4248](https://github.com/FoundationDB/fdb-record-layer/pull/4248)
* Bump Python deps with reported CVEs - [PR #4201](https://github.com/FoundationDB/fdb-record-layer/pull/4201)

</details>


**[Full Changelog (4.12.7.0...4.12.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.7.0...4.12.8.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`, ✅`4.12.6.0`, ✅`4.12.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/26950367850)



{#release-4-12-7-0}

### 4.12.7.0

<h4> Bug Fixes </h4>

* Make `CastValue.hashCodeWithoutChildren()` stable - [PR #4241](https://github.com/FoundationDB/fdb-record-layer/pull/4241)


**[Full Changelog (4.12.6.0...4.12.7.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.6.0...4.12.7.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/26599506639)



{#release-4-12-6-0}

### 4.12.6.0

<h4> New Features </h4>

* Indexer: New feature: setEnforcedPostTransactionDelay - [PR #4229](https://github.com/FoundationDB/fdb-record-layer/pull/4229)
* Indexer: Remove indexing metadata after successfully marking the index as readable - [PR #4233](https://github.com/FoundationDB/fdb-record-layer/pull/4233)
* Support LEFT OUTER JOIN and RIGHT OUTER JOIN - [PR #4122](https://github.com/FoundationDB/fdb-record-layer/pull/4122)
* Support EXISTS subqueries in projection list - [PR #4168](https://github.com/FoundationDB/fdb-record-layer/pull/4168)
* Replace `PullUpNullOnEmptyRule` with `EliminateNullOnEmptyRule` - [PR #4186](https://github.com/FoundationDB/fdb-record-layer/pull/4186)
* Improve constant folding of `NULL` operands in predicates and values - [PR #4224](https://github.com/FoundationDB/fdb-record-layer/pull/4224)
* Remove userVersion from plan caching pipeline - [PR #4193](https://github.com/FoundationDB/fdb-record-layer/pull/4193)
<h4> Bug Fixes </h4>

* Use full entry key as boundary tiebreaker in sliding window admission - [PR #4231](https://github.com/FoundationDB/fdb-record-layer/pull/4231)
* Clear INDEX_SLIDING_WINDOW_SPACE in clearIndexData and related lifecycle paths - [PR #4232](https://github.com/FoundationDB/fdb-record-layer/pull/4232)
* Index scrubbing iteration may leave behind a rangeSet key - [PR #4226](https://github.com/FoundationDB/fdb-record-layer/pull/4226)
* Restrict `ExpandRecordRule` to non-nullable values - [PR #4220](https://github.com/FoundationDB/fdb-record-layer/pull/4220)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Temporarily disable some `join-tests.yamsql` tests - [PR #4238](https://github.com/FoundationDB/fdb-record-layer/pull/4238)
* Update the documentation for SQL joins - [PR #4144](https://github.com/FoundationDB/fdb-record-layer/pull/4144)
* Document CREATE/DROP TEMPORARY FUNCTION - [PR #4207](https://github.com/FoundationDB/fdb-record-layer/pull/4207)
* Reduce yaml-tests log verbosity - [PR #4202](https://github.com/FoundationDB/fdb-record-layer/pull/4202)
* Fix release notes script to handle two-digit minor versions - [PR #4225](https://github.com/FoundationDB/fdb-record-layer/pull/4225)

</details>


**[Full Changelog (4.12.5.0...4.12.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.5.0...4.12.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`, ✅`4.12.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/26593427982)



{#release-4-12-5-0}

### 4.12.5.0

<h4> New Features </h4>

* Name struct columns from parenthesised-star expressions after their source - [PR #4182](https://github.com/FoundationDB/fdb-record-layer/pull/4182)
* Fix bug when SplitSelectExtractIndependentQuantifiersRule selects from an exploded primitive array - [PR #4007](https://github.com/FoundationDB/fdb-record-layer/pull/4007)
<h4> Bug Fixes </h4>

* Fix `RecordQueryRecursiveLevelUnionPlan#computeHashCodeWithoutChildren()` - [PR #4189](https://github.com/FoundationDB/fdb-record-layer/pull/4189)
* Make `RelationalExpression#equalsWithoutChildren()` compare the result values where necessary - [PR #4185](https://github.com/FoundationDB/fdb-record-layer/pull/4185)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Allow ErrorCode enum names in yamsql error directives - [PR #4200](https://github.com/FoundationDB/fdb-record-layer/pull/4200)

</details>


**[Full Changelog (4.12.4.0...4.12.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.4.0...4.12.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`, ✅`4.12.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/26464186416)



{#release-4-12-4-0}

### 4.12.4.0

<h4> New Features </h4>

* Allow more types of boolean expressions as top-level `WHERE`/`ON` predicates - [PR #4162](https://github.com/FoundationDB/fdb-record-layer/pull/4162)
* Queue size in metadata - [PR #4181](https://github.com/FoundationDB/fdb-record-layer/pull/4181)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Remove jacoco-report from our pull_request builds - [PR #4173](https://github.com/FoundationDB/fdb-record-layer/pull/4173)
* Remove FDB Binaries Cache - [PR #4175](https://github.com/FoundationDB/fdb-record-layer/pull/4175)

</details>


**[Full Changelog (4.12.3.0...4.12.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.3.0...4.12.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.15.0`, ✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`, ✅`4.12.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/26309943491)



{#release-4-12-3-0}

### 4.12.3.0

<h4> Breaking Changes </h4>

* Fix the NULL result of `field()` key expressions with fan-type `Concatenate` - [PR #4130](https://github.com/FoundationDB/fdb-record-layer/pull/4130)
<h4> New Features </h4>

* Implement the PartiQL “AT” construct for unnesting with ordinality - [PR #4112](https://github.com/FoundationDB/fdb-record-layer/pull/4112)
* Support CARDINALITY() in indexes - [PR #4100](https://github.com/FoundationDB/fdb-record-layer/pull/4100)
<h4> Bug Fixes </h4>

* Fix semantic analysis of unary grouping comparisons  - [PR #4174](https://github.com/FoundationDB/fdb-record-layer/pull/4174)
* Disallow CREATE INDEX on ARRAY fields with implicit fan-out - [PR #4156](https://github.com/FoundationDB/fdb-record-layer/pull/4156)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Upgrade to Gradle 8.14 - [PR #4176](https://github.com/FoundationDB/fdb-record-layer/pull/4176)
* Handle binary files in diffs for coverage_annotations - [PR #4178](https://github.com/FoundationDB/fdb-record-layer/pull/4178)
* Update OperationsTest.testBasicInsertRingSearch expectation based on nightly runs - [PR #4142](https://github.com/FoundationDB/fdb-record-layer/pull/4142)
* Introduce custom mechanism for exposing coverage information - [PR #4146](https://github.com/FoundationDB/fdb-record-layer/pull/4146)
* Cleanup 4.5.3.0 Release Notes - [PR #3521](https://github.com/FoundationDB/fdb-record-layer/pull/3521)
* Add support for using the COPY command in yamsql - [PR #4053](https://github.com/FoundationDB/fdb-record-layer/pull/4053)
* Prepare for upgrading Gradle from 8.13 to 9.5 - [PR #4140](https://github.com/FoundationDB/fdb-record-layer/pull/4140)
* Support per-version variants to `schema_template` in .yamsql tests - [PR #4155](https://github.com/FoundationDB/fdb-record-layer/pull/4155)
* Update actions dependencies to not depend on Node 20 - [PR #4145](https://github.com/FoundationDB/fdb-record-layer/pull/4145)

</details>


**[Full Changelog (4.12.2.0...4.12.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.2.0...4.12.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.13.0`, ✅`4.10.15.0`, ✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`, ✅`4.12.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/26186643524)



{#release-4-12-2-0}

### 4.12.2.0

<h4> Breaking Changes </h4>

* Disallow CREATE INDEX on ARRAY fields with implicit fan-out - [PR #4104](https://github.com/FoundationDB/fdb-record-layer/pull/4104)
<h4> New Features </h4>

* Create IndexGeneralAttributes - [PR #4123](https://github.com/FoundationDB/fdb-record-layer/pull/4123)
* `MetaDataEvolutionValidator` can now be configured to ignore field renames only on deprecated fields - [PR #4119](https://github.com/FoundationDB/fdb-record-layer/pull/4119)
<h4> Bug Fixes </h4>

* Bug fix: handle proto field number correctly - [PR #4026](https://github.com/FoundationDB/fdb-record-layer/pull/4026)
* Revert "Disallow CREATE INDEX on ARRAY fields with implicit fan-out (#4104)" - [PR #4152](https://github.com/FoundationDB/fdb-record-layer/pull/4152)
* Fix infinite `RecursiveCursor` out-of-band behavior - [PR #4136](https://github.com/FoundationDB/fdb-record-layer/pull/4136)
* Disallow the STRAIGHT_JOIN and NATURAL JOIN variants - [PR #4143](https://github.com/FoundationDB/fdb-record-layer/pull/4143)
* Prevent producing aggregate index matches with incompatible roll-ups - [PR #4014](https://github.com/FoundationDB/fdb-record-layer/pull/4014)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add aggregate and scalar function documentation - [PR #3757](https://github.com/FoundationDB/fdb-record-layer/pull/3757)
* Add addExplain annotation to Yamsql framework - [PR #4128](https://github.com/FoundationDB/fdb-record-layer/pull/4128)
* Add subqueries documentation - [PR #3774](https://github.com/FoundationDB/fdb-record-layer/pull/3774)
* Fix relational-core JMH benchmarks to compile and run - [PR #3995](https://github.com/FoundationDB/fdb-record-layer/pull/3995)
* Extend `KeyExpressionTest` tests for `nest()` - [PR #4137](https://github.com/FoundationDB/fdb-record-layer/pull/4137)
* Add test of inconsistent field renaming being caught in multi-type index - [PR #4116](https://github.com/FoundationDB/fdb-record-layer/pull/4116)
* `testConcurrentMixedOperations` is flaky - [PR #4132](https://github.com/FoundationDB/fdb-record-layer/pull/4132)
* Resolve Gradle 9 deprecation warnings - [PR #4133](https://github.com/FoundationDB/fdb-record-layer/pull/4133)

</details>


**[Full Changelog (4.12.1.0...4.12.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.12.1.0...4.12.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.12.0`, ✅`4.10.13.0`, ✅`4.10.15.0`, ✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`, ✅`4.12.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/25728632242)



{#release-4-12-1-0}

### 4.12.1.0

<h4> Breaking Changes </h4>

* Disallow `.*` star expansion on unnested scalar arrays - [PR #4120](https://github.com/FoundationDB/fdb-record-layer/pull/4120)
* Clean up `VersionValue`, breaking cross-version compatibility for continuations generated from before 4.10 - [PR #4101](https://github.com/FoundationDB/fdb-record-layer/pull/4101)
<h4> New Features </h4>

* Allow CREATE INDEX on unnested scalar ARRAY elements - [PR #4106](https://github.com/FoundationDB/fdb-record-layer/pull/4106)
* Support field renames in the `MetaDataEvolutionValidator` - [PR #4034](https://github.com/FoundationDB/fdb-record-layer/pull/4034)
* Support Arrays of byte[] and float in JDBC - [PR #4070](https://github.com/FoundationDB/fdb-record-layer/pull/4070)
<h4> Bug Fixes </h4>

* Stop implementing aggregate plans on top of non-continuable plans - [PR #4076](https://github.com/FoundationDB/fdb-record-layer/pull/4076)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Lucene queries with special characters test - [PR #4127](https://github.com/FoundationDB/fdb-record-layer/pull/4127)
* Assert resultMetadata always come with some result check - [PR #4118](https://github.com/FoundationDB/fdb-record-layer/pull/4118)
* `LuceneIndexMaintenanceTest.concurrentMix`is flaky - resolve deadlock - [PR #4113](https://github.com/FoundationDB/fdb-record-layer/pull/4113)
* Check ResultSetMetadata in yamsql framework - [PR #4054](https://github.com/FoundationDB/fdb-record-layer/pull/4054)
* Upgrade build to JDK 21 (targeting Java 17 compatibility) - [PR #4092](https://github.com/FoundationDB/fdb-record-layer/pull/4092)
* Fix flaky test `FDBRecordStoreIndexTest.failUpdateConcurrentWithStateChange` - [PR #4109](https://github.com/FoundationDB/fdb-record-layer/pull/4109)
* Make PendingWritesQueueTooLargeException final … - [PR #4098](https://github.com/FoundationDB/fdb-record-layer/pull/4098)

</details>


**[Full Changelog (4.11.1.0...4.12.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.11.1.0...4.12.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`, ✅`4.10.15.0`, ✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`, ✅`4.11.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/25374059724)



{#release-4-11}

## 4.11

{#release-4-11-1-0}

### 4.11.1.0

<h4> Breaking Changes </h4>

* Update language level to JDK 17 - [PR #3967](https://github.com/FoundationDB/fdb-record-layer/pull/3967)
* Increment Incarnation as part of COPY command - [PR #4045](https://github.com/FoundationDB/fdb-record-layer/pull/4045)
<h4> New Features </h4>

* Multi-Cluster support for yamsql & support not-registering the driver with FRL - [PR #4042](https://github.com/FoundationDB/fdb-record-layer/pull/4042)
* Support the CARDINALITY() SQL function - [PR #4074](https://github.com/FoundationDB/fdb-record-layer/pull/4074)
* Support equality/inequality and NULL comparisons for ARRAYs - [PR #4080](https://github.com/FoundationDB/fdb-record-layer/pull/4080)
<h4> Bug Fixes </h4>

* Fix NullPointerException in FlatMapPipelinedCursor.close & unclosed resources - [PR #4077](https://github.com/FoundationDB/fdb-record-layer/pull/4077)
* Preserve unconstrained placeholders in `AndPredicate#and()` - [PR #4090](https://github.com/FoundationDB/fdb-record-layer/pull/4090)
* Fix issues with ARRAY columns and NULL values - [PR #4073](https://github.com/FoundationDB/fdb-record-layer/pull/4073)
<h4> Dependency Updates </h4>

* Update actions dependencies to not depend on Node 20 - [PR #4068](https://github.com/FoundationDB/fdb-record-layer/pull/4068)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Join two unjoined futures in FDBRecordStoreRepairHeaderTest - [PR #4096](https://github.com/FoundationDB/fdb-record-layer/pull/4096)
* Increase documentation for yamsql code and showcasing-tests.yamsql - [PR #4038](https://github.com/FoundationDB/fdb-record-layer/pull/4038)
* Add SECURITY.md - [PR #4093](https://github.com/FoundationDB/fdb-record-layer/pull/4093)
* uncomment `like.yamsql` explains - [PR #4094](https://github.com/FoundationDB/fdb-record-layer/pull/4094)

</details>


**[Full Changelog (4.10.20.0...4.11.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.20.0...4.11.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.9.0`, ✅`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`, ✅`4.10.15.0`, ✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`, ✅`4.10.20.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24841938252)



{#release-4-10}

## 4.10

{#release-4-10-20-0}

### 4.10.20.0

<h4> New Features </h4>

* Add sliding window index maintainer - [PR #4062](https://github.com/FoundationDB/fdb-record-layer/pull/4062)
* Make `SelectMergeRule` greedily merge all child selects - [PR #3850](https://github.com/FoundationDB/fdb-record-layer/pull/3850)
<h4> Bug Fixes </h4>

* Fix `LIKE` predicate literal stripping in AST normalizer - [PR #4088](https://github.com/FoundationDB/fdb-record-layer/pull/4088)
* Do not pullUp all values for fixed binding in ordering - [PR #4086](https://github.com/FoundationDB/fdb-record-layer/pull/4086)
* fix sanity check failures - [PR #4085](https://github.com/FoundationDB/fdb-record-layer/pull/4085)
* VectorIndexIndexingTest: preset seeds for Random objects - [PR #4027](https://github.com/FoundationDB/fdb-record-layer/pull/4027)


**[Full Changelog (4.10.19.0...4.10.20.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.19.0...4.10.20.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`, ✅`4.10.15.0`, ✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`, ✅`4.10.19.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24519920189)



{#release-4-10-19-0}

### 4.10.19.0

<h4> New Features </h4>

* Collect PLANNER_METRICS for each plan generation - [PR #4059](https://github.com/FoundationDB/fdb-record-layer/pull/4059)
* Reuse cached plan for explain request. (Attempt 2) - [PR #4036](https://github.com/FoundationDB/fdb-record-layer/pull/4036)
* LRU eviction metrics to the plan cache - [PR #4067](https://github.com/FoundationDB/fdb-record-layer/pull/4067)
<h4> Bug Fixes </h4>

* Allow for first of 2 ops to go longer than time quota - [PR #4078](https://github.com/FoundationDB/fdb-record-layer/pull/4078)
* Fix CopyPlan's inconsistent plan hash - [PR #4063](https://github.com/FoundationDB/fdb-record-layer/pull/4063)
* Attempt preventing "record store state is being used for queries" during index rebuild - [PR #4011](https://github.com/FoundationDB/fdb-record-layer/pull/4011)
* Cover case of negative array size in decompression of corrupt record - [PR #4066](https://github.com/FoundationDB/fdb-record-layer/pull/4066)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Bump version to 4.10.18.0 - [PR #4082](https://github.com/FoundationDB/fdb-record-layer/pull/4082)
* Remove local variable when push release changes - [PR #4081](https://github.com/FoundationDB/fdb-record-layer/pull/4081)
* Remove two unused test classes - [PR #4072](https://github.com/FoundationDB/fdb-record-layer/pull/4072)
* Increase coverage of `MetaDataEvolutionValidator` tests - [PR #4075](https://github.com/FoundationDB/fdb-record-layer/pull/4075)
* Fetch changes during release before pushing - [PR #4052](https://github.com/FoundationDB/fdb-record-layer/pull/4052)

</details>


**[Full Changelog (4.10.17.0...4.10.19.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.17.0...4.10.19.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`, ✅`4.10.15.0`, ✅`4.10.16.0`, ✅`4.10.17.0`, ✅`4.10.18.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24423382662)



{#release-4-10-17-0}

### 4.10.17.0

<h4> New Features </h4>

*  Improve distinct union planning time - [PR #4056](https://github.com/FoundationDB/fdb-record-layer/pull/4056)
<h4> Dependency Updates </h4>

* Update JaCoCo from 0.8.5 to 0.8.14 - [PR #4055](https://github.com/FoundationDB/fdb-record-layer/pull/4055)


**[Full Changelog (4.10.16.0...4.10.17.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.16.0...4.10.17.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`, ✅`4.10.15.0`, ✅`4.10.16.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24145343967)



{#release-4-10-16-0}

### 4.10.16.0

<h4> New Features </h4>

* Ensure all callbacks (or close()) calls are made in the occurrence of exceptions  - [PR #4025](https://github.com/FoundationDB/fdb-record-layer/pull/4025)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fail tests in CI if MaintainYamlTestConfig annotation exists - [PR #4049](https://github.com/FoundationDB/fdb-record-layer/pull/4049)

</details>


**[Full Changelog (4.10.15.0...4.10.16.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.15.0...4.10.16.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24100346761)



{#release-4-10-15-0}

### 4.10.15.0

<h4> New Features </h4>

* Add store timer events for Lucene serialization - [PR #4044](https://github.com/FoundationDB/fdb-record-layer/pull/4044)


**[Full Changelog (4.10.14.0...4.10.15.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.14.0...4.10.15.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24097526594)



{#release-4-10-14-0}

### 4.10.14.0

<h4> New Features </h4>

* Add store timer events for Lucene serialization - [PR #4044](https://github.com/FoundationDB/fdb-record-layer/pull/4044)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* remove `MaintainYamlTestConfig` from YAML test. - [PR #4048](https://github.com/FoundationDB/fdb-record-layer/pull/4048)

</details>


**[Full Changelog (4.10.13.0...4.10.14.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.13.0...4.10.14.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`, ✅`4.10.12.0`, ✅`4.10.13.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24095703139)



{#release-4-10-13-0}

### 4.10.13.0

<h4> New Features </h4>

* Planner support for matching record type key - [PR #4032](https://github.com/FoundationDB/fdb-record-layer/pull/4032)


**[Full Changelog (4.10.12.0...4.10.13.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.12.0...4.10.13.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.10.2.0`, ❌`4.10.3.0`, ❌`4.10.4.0`, ❌`4.10.5.0`, ❌`4.10.6.0`, ❌`4.10.7.0`, ❌`4.10.8.0`, ❌`4.10.9.0`, ❌`4.10.10.0`, ❌`4.10.12.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/24091073556)



{#release-4-10-12-0}

### 4.10.12.0



**[Full Changelog (4.10.11.0...4.10.12.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.11.0...4.10.12.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/23917226305)



{#release-4-10-11-0}

### 4.10.11.0

<h4> New Features </h4>

* Lucene: Pending write queue: add incarnation - [PR #4015](https://github.com/FoundationDB/fdb-record-layer/pull/4015)
<h4> Bug Fixes </h4>

* Online Indexing: Eliminate typed records optimization - [PR #4041](https://github.com/FoundationDB/fdb-record-layer/pull/4041)
* Clear index state information of `FormerIndex`es based on the index name rather than subspace key - [PR #4024](https://github.com/FoundationDB/fdb-record-layer/pull/4024)
* Fix `current` Correlation Identifier name - [PR #4033](https://github.com/FoundationDB/fdb-record-layer/pull/4033)
* log planCache=INCONCLUSIVE in case there is an exception - [PR #4029](https://github.com/FoundationDB/fdb-record-layer/pull/4029)
<h4> Performance Improvements </h4>

* Limit join exploration to right-deep plans when the new `PLAN RIGHT DEEP` option is set - [PR #4008](https://github.com/FoundationDB/fdb-record-layer/pull/4008)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Make LucenePrimaryKeySegmentIndexTest.flakyAgileContext join future - [PR #4040](https://github.com/FoundationDB/fdb-record-layer/pull/4040)

</details>


**[Full Changelog (4.10.10.0...4.10.11.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.10.0...4.10.11.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`, ✅`4.10.10.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/23915496359)



{#release-4-10-10-0}

### 4.10.10.0

<h4> New Features </h4>

* Support user defined function on exploded array - [PR #4001](https://github.com/FoundationDB/fdb-record-layer/pull/4001)
<h4> Bug Fixes </h4>

* Revert "Reuse cached plan for explain request. (#4013)" - [PR #4031](https://github.com/FoundationDB/fdb-record-layer/pull/4031)


**[Full Changelog (4.10.9.0...4.10.10.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.9.0...4.10.10.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`, ✅`4.10.9.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/23757892829)



{#release-4-10-9-0}

### 4.10.9.0

<h4> New Features </h4>

* Reuse cached plan for explain request. - [PR #4013](https://github.com/FoundationDB/fdb-record-layer/pull/4013)


**[Full Changelog (4.10.8.0...4.10.9.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.8.0...4.10.9.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`, ✅`4.10.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/23742394217)



{#release-4-10-8-0}

### 4.10.8.0

<h4> New Features </h4>

* Retry while deserializing in `TransformedRecordSerializer` - [PR #4009](https://github.com/FoundationDB/fdb-record-layer/pull/4009)
* Add post-encryption validation to `TransformedRecordSerializer` - [PR #4010](https://github.com/FoundationDB/fdb-record-layer/pull/4010)
* Change COPY to export/import information for the catalog - [PR #3847](https://github.com/FoundationDB/fdb-record-layer/pull/3847)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Test cleanup of the `MetaDataEvolutionValidator` - [PR #4023](https://github.com/FoundationDB/fdb-record-layer/pull/4023)
* Fix javadoc of QueryInterpreter - [PR #4006](https://github.com/FoundationDB/fdb-record-layer/pull/4006)
* Add vector deletion tests - [PR #4002](https://github.com/FoundationDB/fdb-record-layer/pull/4002)

</details>


**[Full Changelog (4.10.7.0...4.10.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.7.0...4.10.8.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.9.7.0`, ✅`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`, ✅`4.10.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/23739048691)



{#release-4-10-7-0}

### 4.10.7.0

<h4> Breaking Changes </h4>

* Lucene: Split large Lucene  pending writes queue entries - [PR #3970](https://github.com/FoundationDB/fdb-record-layer/pull/3970)
* Support COPY command with a TransactionBoundDatabase - [PR #3826](https://github.com/FoundationDB/fdb-record-layer/pull/3826)
<h4> Bug Fixes </h4>

* Lucene: Merge: skip pending queue drain when merge fails to obtain a … - [PR #3992](https://github.com/FoundationDB/fdb-record-layer/pull/3992)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Document hierarchical navigable small worlds (hnsw)-based vector index technology - [PR #3997](https://github.com/FoundationDB/fdb-record-layer/pull/3997)

</details>


**[Full Changelog (4.10.6.0...4.10.7.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.6.0...4.10.7.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.9.6.0`, ✅`4.9.7.0`, ✅`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`, ✅`4.10.6.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/22967018846)



{#release-4-10-6-0}

### 4.10.6.0

<h4> New Features </h4>

* Add lucene queue size timer event - [PR #3988](https://github.com/FoundationDB/fdb-record-layer/pull/3988)


**[Full Changelog (4.10.5.0...4.10.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.5.0...4.10.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`, ❌`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`, ✅`4.10.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/22728009119)



{#release-4-10-5-0}

### 4.10.5.0

<h4> New Features </h4>

* Allow leaving corrupted indexes as readable after header repair - [PR #3801](https://github.com/FoundationDB/fdb-record-layer/pull/3801)
<h4> Bug Fixes </h4>

* Lucene: Convert  merge & drain pending queue to a future - [PR #3982](https://github.com/FoundationDB/fdb-record-layer/pull/3982)
* Fix verify exception that could be forwarded if the `ORDER BY` expression was on a join constituent not in the final projection - [PR #3989](https://github.com/FoundationDB/fdb-record-layer/pull/3989)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Yaml tests with large records (split across multiple k/v) - [PR #3986](https://github.com/FoundationDB/fdb-record-layer/pull/3986)
* Add `!randomStr` custom YAML tag for large string testing - [PR #3984](https://github.com/FoundationDB/fdb-record-layer/pull/3984)
* Add an online indexing test for vector indexes - [PR #3972](https://github.com/FoundationDB/fdb-record-layer/pull/3972)

</details>


**[Full Changelog (4.10.4.0...4.10.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.4.0...4.10.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`, ✅`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`, ✅`4.10.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/22710891170)



{#release-4-10-4-0}

### 4.10.4.0

<h4> New Features </h4>

* Add basic `ORDER BY` for `JOIN` queries with single leg orders - [PR #3867](https://github.com/FoundationDB/fdb-record-layer/pull/3867)
* Include stats for each planner phase in EXPLAIN metrics - [PR #3512](https://github.com/FoundationDB/fdb-record-layer/pull/3512)
* `INNER JOIN` syntax now supports `USING` - [PR #3893](https://github.com/FoundationDB/fdb-record-layer/pull/3893)
<h4> Bug Fixes </h4>

* Fix Incorrect Plan Constraints Generated for Join Predicates - [PR #3971](https://github.com/FoundationDB/fdb-record-layer/pull/3971)
* refetch node references for the current layer - [PR #3966](https://github.com/FoundationDB/fdb-record-layer/pull/3966)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Parallelize the test steps of the release process - [PR #3977](https://github.com/FoundationDB/fdb-record-layer/pull/3977)
* Lucene queue: add end to end serialization/deserialization tests - [PR #3963](https://github.com/FoundationDB/fdb-record-layer/pull/3963)
* Parallelize mixed-mode testing - [PR #3964](https://github.com/FoundationDB/fdb-record-layer/pull/3964)
* Lucene pending write queue: Add a concurrency test - [PR #3961](https://github.com/FoundationDB/fdb-record-layer/pull/3961)
* `!pos` tag for `yaml` tests - [PR #3946](https://github.com/FoundationDB/fdb-record-layer/pull/3946)

</details>


**[Full Changelog (4.10.3.0...4.10.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.3.0...4.10.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.9.2.0`, ❌`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`, ✅`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`, ✅`4.10.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/22452643118)



{#release-4-10-3-0}

### 4.10.3.0

<h4> New Features </h4>

* Use LuceneSerializer for queue encoding and decoding - [PR #3959](https://github.com/FoundationDB/fdb-record-layer/pull/3959)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Help prevent infinite runtime in SiftTest setup - [PR #3960](https://github.com/FoundationDB/fdb-record-layer/pull/3960)

</details>


**[Full Changelog (4.10.2.0...4.10.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.2.0...4.10.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.9.1.0`, ❌`4.9.2.0`, ❌`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`, ✅`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`, ✅`4.10.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/22197373892)



{#release-4-10-2-0}

### 4.10.2.0

<h4> New Features </h4>

* Introduce metric to count CACHE_SKIP - [PR #3958](https://github.com/FoundationDB/fdb-record-layer/pull/3958)
* Limit Lucene Pending Writes queue size - [PR #3948](https://github.com/FoundationDB/fdb-record-layer/pull/3948)
* Add Relational metrics to cover for Procedural Plan execution route - [PR #3957](https://github.com/FoundationDB/fdb-record-layer/pull/3957)
<h4> Bug Fixes </h4>

* Lucene write pending queue: cleanup agility context event recording - [PR #3953](https://github.com/FoundationDB/fdb-record-layer/pull/3953)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Updating !current_version in yamsql files to 4.10.1.0 - [PR #3956](https://github.com/FoundationDB/fdb-record-layer/pull/3956)
* Revert "Yaml test result statement can be array of arrays (#3949)" - [PR #3955](https://github.com/FoundationDB/fdb-record-layer/pull/3955)

</details>


**[Full Changelog (4.10.1.0...4.10.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.10.1.0...4.10.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.8.17.0`, ❌`4.9.1.0`, ❌`4.9.2.0`, ❌`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`, ✅`4.9.8.0`, ✅`4.9.9.0`, ✅`4.10.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/22180806654)



{#release-4-10-1-0}

### 4.10.1.0

<h4> Breaking Changes </h4>

* Fix internal errors from version queries - Part 2 - [PR #3907](https://github.com/FoundationDB/fdb-record-layer/pull/3907)
* Substantially tighten URI parsing - [PR #3876](https://github.com/FoundationDB/fdb-record-layer/pull/3876)
* Online Indexer: Remove deprecated API functions (post converting to indexing heartbeat) - [PR #3931](https://github.com/FoundationDB/fdb-record-layer/pull/3931)
<h4> New Features </h4>

* Pull up all matches of a value through value that has multiple matches   - [PR #3795](https://github.com/FoundationDB/fdb-record-layer/pull/3795)
* Add function: get_versionstamp_incarnation() - [PR #3832](https://github.com/FoundationDB/fdb-record-layer/pull/3832)
* Introduce FULL_STORE lock - [PR #3859](https://github.com/FoundationDB/fdb-record-layer/pull/3859)
* Clean up field presence checks and tests in anticipation of Protobuf Editions - [PR #3920](https://github.com/FoundationDB/fdb-record-layer/pull/3920)
<h4> Bug Fixes </h4>

* More precisely partition predicates in `PartitionBinarySelectRule` - [PR #3938](https://github.com/FoundationDB/fdb-record-layer/pull/3938)
* Fix filtered index matching for queries with non-compile-time range predicates - [PR #3941](https://github.com/FoundationDB/fdb-record-layer/pull/3941)
* Fix CTE Alias Visibility Bug - [PR #3943](https://github.com/FoundationDB/fdb-record-layer/pull/3943)
* KeySpaceUtils.pathToUri / toPathString no longer add extra / when path ends with NULL - [PR #3935](https://github.com/FoundationDB/fdb-record-layer/pull/3935)
<h4> Dependency Updates </h4>

* Update Antlr dependency. - [PR #3924](https://github.com/FoundationDB/fdb-record-layer/pull/3924)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* fixing nightly errors - [PR #3954](https://github.com/FoundationDB/fdb-record-layer/pull/3954)
* Increase number of `ExternalServer` retries on connection - [PR #3952](https://github.com/FoundationDB/fdb-record-layer/pull/3952)
* Yaml test result statement can be array of arrays - [PR #3949](https://github.com/FoundationDB/fdb-record-layer/pull/3949)
* add prefix to agile tests data - [PR #3936](https://github.com/FoundationDB/fdb-record-layer/pull/3936)
* Make new store lock exceptions final. - [PR #3942](https://github.com/FoundationDB/fdb-record-layer/pull/3942)
* Avoid some Java 21 this-escape warnings by actually rearranging things a little bit - [PR #3916](https://github.com/FoundationDB/fdb-record-layer/pull/3916)
* Add @SuppressWarnings("this-escape") to some constructors … - [PR #3915](https://github.com/FoundationDB/fdb-record-layer/pull/3915)
* Lucene this-escape issues. - [PR #3923](https://github.com/FoundationDB/fdb-record-layer/pull/3923)
* A number of integer increments from longs in LuceneOptimizedPostingsReader - [PR #3922](https://github.com/FoundationDB/fdb-record-layer/pull/3922)
* Relational Java 21 fixes to avoid some `this-escape` warnings and clean up non-`Serializable` exception state - [PR #3925](https://github.com/FoundationDB/fdb-record-layer/pull/3925)
* Validate that separate ports are assigned to each `ExternalServer` - [PR #3930](https://github.com/FoundationDB/fdb-record-layer/pull/3930)
* Validate external servers started during yaml tests are up by waiting for a successful connection - [PR #3933](https://github.com/FoundationDB/fdb-record-layer/pull/3933)
* Fix flaky tsst - testAgilityContextConcurrentNonExplicitCommits - [PR #3934](https://github.com/FoundationDB/fdb-record-layer/pull/3934)
* Make `RecordMetadataDeserializer` more static to avoid `this-escape` errors - [PR #3921](https://github.com/FoundationDB/fdb-record-layer/pull/3921)
* Add test for inserting empty array - [PR #3932](https://github.com/FoundationDB/fdb-record-layer/pull/3932)
* Add some final declarations, mostly to classes, to avoid this-escape warnings - [PR #3914](https://github.com/FoundationDB/fdb-record-layer/pull/3914)
* Add / adjust some explicit byte type casts to avoid implicit warnings … - [PR #3913](https://github.com/FoundationDB/fdb-record-layer/pull/3913)

</details>


**[Full Changelog (4.9.9.0...4.10.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.9.0...4.10.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.8.16.0`, ❌`4.8.17.0`, ❌`4.9.1.0`, ❌`4.9.2.0`, ❌`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`, ✅`4.9.8.0`, ✅`4.9.9.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/22069766021)



{#release-4-9}

## 4.9

{#release-4-9-9-0}

### 4.9.9.0

<h4> Bug Fixes </h4>

* Lucene: handle requests for deferred merges - [PR #3905](https://github.com/FoundationDB/fdb-record-layer/pull/3905)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Introduce "include" block in YAML testing framework - [PR #3819](https://github.com/FoundationDB/fdb-record-layer/pull/3819)

</details>


**[Full Changelog (4.9.8.0...4.9.9.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.8.0...4.9.9.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.8.15.0`, ✅`4.8.16.0`, ✅`4.8.17.0`, ✅`4.9.1.0`, ✅`4.9.2.0`, ✅`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`, ✅`4.9.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21681566971)



{#release-4-9-8-0}

### 4.9.8.0

<h4> New Features </h4>

* Fix struct type metadata preservation in query results and continuations - [PR #3753](https://github.com/FoundationDB/fdb-record-layer/pull/3753)
<h4> Dependency Updates </h4>

* Make the gson dependency in yaml-tests explicit. - [PR #3911](https://github.com/FoundationDB/fdb-record-layer/pull/3911)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Enable all tests that were previously failing due to [#3206](https://github.com/FoundationDB/fdb-record-layer/issues/3206) - [PR #3689](https://github.com/FoundationDB/fdb-record-layer/pull/3689)
* Publish the server logs for mixed mode tests - [PR #3909](https://github.com/FoundationDB/fdb-record-layer/pull/3909)
* Make FDBDatabaseTest.testPostCloseHookFailsToCreate not flaky - [PR #3908](https://github.com/FoundationDB/fdb-record-layer/pull/3908)
* Add comprehensive JDBC Guide  - [PR #3784](https://github.com/FoundationDB/fdb-record-layer/pull/3784)
* Assert that yaml test connections to `ExternalServer`s are connections to the right version - [PR #3906](https://github.com/FoundationDB/fdb-record-layer/pull/3906)

</details>


**[Full Changelog (4.9.7.0...4.9.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.7.0...4.9.8.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.8.14.0`, ✅`4.8.15.0`, ✅`4.8.16.0`, ✅`4.8.17.0`, ✅`4.9.1.0`, ✅`4.9.2.0`, ✅`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`, ✅`4.9.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21670849939)



{#release-4-9-7-0}

### 4.9.7.0

<h4> New Features </h4>

* Ensure calling context config is passed to ThrottledIterator - [PR #3895](https://github.com/FoundationDB/fdb-record-layer/pull/3895)
* Handle queries when items are in the pending writes queue - [PR #3857](https://github.com/FoundationDB/fdb-record-layer/pull/3857)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Ensure logs get published in the test reports even if the tests themselves fail - [PR #3904](https://github.com/FoundationDB/fdb-record-layer/pull/3904)
* Mark LuceneRepartitionPlanner as API INTERNAL - [PR #3894](https://github.com/FoundationDB/fdb-record-layer/pull/3894)

</details>


**[Full Changelog (4.9.6.0...4.9.7.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.6.0...4.9.7.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.8.13.0`, ✅`4.8.14.0`, ✅`4.8.15.0`, ✅`4.8.16.0`, ✅`4.8.17.0`, ✅`4.9.1.0`, ✅`4.9.2.0`, ✅`4.9.3.0`, ✅`4.9.4.0`, ✅`4.9.6.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21616307541)



{#release-4-9-6-0}

### 4.9.6.0

<h4> New Features </h4>

* Lucene: Prevent repartitioning during a potential write pending queue - [PR #3886](https://github.com/FoundationDB/fdb-record-layer/pull/3886)
* Make ThrottledRetryingIterator use read-write transaction by default. - [PR #3890](https://github.com/FoundationDB/fdb-record-layer/pull/3890)
* Avoid generating logical plans for temporary functions - [PR #3877](https://github.com/FoundationDB/fdb-record-layer/pull/3877)
* Add support for casting and promoting `null` literals to `BYTES`, `VERSION`, and `VECTOR` types - [PR #3884](https://github.com/FoundationDB/fdb-record-layer/pull/3884)
* Support `dot_product` and `euclidean_square` metrics and distance functions - [PR #3883](https://github.com/FoundationDB/fdb-record-layer/pull/3883)
* Lucene: Apply pending queue entries during merge - [PR #3852](https://github.com/FoundationDB/fdb-record-layer/pull/3852)
<h4> Bug Fixes </h4>

* Fix prepared statement parameter ordering in `QUALIFY` clause - [PR #3900](https://github.com/FoundationDB/fdb-record-layer/pull/3900)
* Resolve table functions when it has an alias - [PR #3833](https://github.com/FoundationDB/fdb-record-layer/pull/3833)
*   Fix recursive cursor continuation handling - [PR #3805](https://github.com/FoundationDB/fdb-record-layer/pull/3805)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Publish external server logs in test reports published in CI - [PR #3897](https://github.com/FoundationDB/fdb-record-layer/pull/3897)
* Remove 4.9.5.0 release notes as it was never published - [PR #3891](https://github.com/FoundationDB/fdb-record-layer/pull/3891)
* Ensure nightly and release test runs publish their test reports - [PR #3892](https://github.com/FoundationDB/fdb-record-layer/pull/3892)
* Fix the `cast-tests.yamsql` mixed mode test failures with versions older than 4.9 - [PR #3888](https://github.com/FoundationDB/fdb-record-layer/pull/3888)
* Additional tests of scan plans with versions - [PR #3875](https://github.com/FoundationDB/fdb-record-layer/pull/3875)
* Fix up `versions-test.yamsql` query that was failing in mixed mode - [PR #3879](https://github.com/FoundationDB/fdb-record-layer/pull/3879)
* Updating !current_version in yamsql files to 4.9.4.0 - [PR #3880](https://github.com/FoundationDB/fdb-record-layer/pull/3880)

</details>


**[Full Changelog (4.9.4.0...4.9.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.4.0...4.9.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.8.12.0`, ✅`4.8.13.0`, ✅`4.8.14.0`, ✅`4.8.15.0`, ✅`4.8.16.0`, ✅`4.8.17.0`, ✅`4.9.1.0`, ✅`4.9.2.0`, ✅`4.9.3.0`, ✅`4.9.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21584641587)



{#release-4-9-4-0}

### 4.9.4.0

<h4> Bug Fixes </h4>

* Plans performing record scans now enrich their results with pseudo-fields (like the row version) - [PR #3870](https://github.com/FoundationDB/fdb-record-layer/pull/3870)
* Support mixed-type partition columns in HNSW indexes and validate sort order specifications. - [PR #3873](https://github.com/FoundationDB/fdb-record-layer/pull/3873)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Prohibit yaml debugger in CI - [PR #3865](https://github.com/FoundationDB/fdb-record-layer/pull/3865)
* Reverted: ~Update to minor version 4.10 as continuations are no longer compatible with 4.8~ - [PR #3868](https://github.com/FoundationDB/fdb-record-layer/pull/3868)
* Reverted: ~Fix internal errors from version queries: Part 2~ - [PR #3800](https://github.com/FoundationDB/fdb-record-layer/pull/3800)

</details>


**[Full Changelog (4.9.3.0...4.9.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.3.0...4.9.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.8.11.0`, ❌`4.8.12.0`, ❌`4.8.13.0`, ❌`4.8.14.0`, ❌`4.8.15.0`, ❌`4.8.16.0`, ❌`4.8.17.0`, ✅`4.9.1.0`, ✅`4.9.2.0`, ✅`4.9.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21407612344)



{#release-4-9-3-0}

### 4.9.3.0

<h4> New Features </h4>

* Support planning semantic search with HNSW-backed index. - [PR #3844](https://github.com/FoundationDB/fdb-record-layer/pull/3844)
* Introduce COPY command for exporting/importing raw data - [PR #3798](https://github.com/FoundationDB/fdb-record-layer/pull/3798)
* Properly support cosine metrics in HNSW and RaBitQ - [PR #3831](https://github.com/FoundationDB/fdb-record-layer/pull/3831)


**[Full Changelog (4.9.2.0...4.9.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.2.0...4.9.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`, ✅`4.8.13.0`, ✅`4.8.14.0`, ✅`4.8.15.0`, ✅`4.8.16.0`, ✅`4.8.17.0`, ✅`4.9.1.0`, ✅`4.9.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21299780126)



{#release-4-9-2-0}

### 4.9.2.0

<h4> New Features </h4>

* Avoid recreating new invoked routine - [PR #3856](https://github.com/FoundationDB/fdb-record-layer/pull/3856)
* dot rendering improvements - [PR #3854](https://github.com/FoundationDB/fdb-record-layer/pull/3854)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Document how to run tests & our test configurations - [PR #3843](https://github.com/FoundationDB/fdb-record-layer/pull/3843)
* Remove yaml debugger from versions-tests.yamsql - [PR #3849](https://github.com/FoundationDB/fdb-record-layer/pull/3849)

</details>


**[Full Changelog (4.9.1.0...4.9.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.9.1.0...4.9.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`, ✅`4.8.13.0`, ✅`4.8.14.0`, ✅`4.8.15.0`, ✅`4.8.16.0`, ✅`4.8.17.0`, ✅`4.9.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21259418471)



{#release-4-9-1-0}

### 4.9.1.0

<h4> Breaking Changes </h4>

* Update dependencies and bump minor version to 4.9 - [PR #3842](https://github.com/FoundationDB/fdb-record-layer/pull/3842)
* Remove log4j.properties from `fdb-record-layer-core` jar - [PR #3841](https://github.com/FoundationDB/fdb-record-layer/pull/3841)
* Change DataInKeySpacePath.value to be a ByteString - [PR #3818](https://github.com/FoundationDB/fdb-record-layer/pull/3818)
<h4> New Features </h4>

* Added getter to access an instance of the pending writes queue - [PR #3836](https://github.com/FoundationDB/fdb-record-layer/pull/3836)
* Introduce `INDEX ON` and vector index DDL - [PR #3782](https://github.com/FoundationDB/fdb-record-layer/pull/3782)
* `search(.)` with objective function, `kNearestNeighborsRingSearch(.)`, and `orderByDistance(.)` iteration - [PR #3824](https://github.com/FoundationDB/fdb-record-layer/pull/3824)
* Lucene Pending Writes Queue - [PR #3828](https://github.com/FoundationDB/fdb-record-layer/pull/3828)
* Introduce a new incarnation field to the store header - [PR #3825](https://github.com/FoundationDB/fdb-record-layer/pull/3825)
* Support of `INNER JOIN` syntax - [PR #3799](https://github.com/FoundationDB/fdb-record-layer/pull/3799)
* Consider number of predicates at each level in rewriting cost model - [PR #3681](https://github.com/FoundationDB/fdb-record-layer/pull/3681)
* vector updates and deletes - [PR #3797](https://github.com/FoundationDB/fdb-record-layer/pull/3797)
* IndexingMerger: lessen work and retry by default - [PR #3732](https://github.com/FoundationDB/fdb-record-layer/pull/3732)
* Introduce Serialization format for DataInKeySpacePath - [PR #3747](https://github.com/FoundationDB/fdb-record-layer/pull/3747)
<h4> Bug Fixes </h4>

* Fix internal errors from version queries: Part 1 - [PR #3809](https://github.com/FoundationDB/fdb-record-layer/pull/3809)
* Use merge control to indicate an explicit merge path - [PR #3835](https://github.com/FoundationDB/fdb-record-layer/pull/3835)
* Add equals and hashCode overrides to Type.Uuid - [PR #3679](https://github.com/FoundationDB/fdb-record-layer/pull/3679)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fix 4.9 version for initial 4.9 release - [PR #3846](https://github.com/FoundationDB/fdb-record-layer/pull/3846)
* Use matrix strategy in pull request build YAML to limit repetition - [PR #3839](https://github.com/FoundationDB/fdb-record-layer/pull/3839)
* Create LuceneIndexMaintainerHelper for low level LuceneIndexMaintainer operations - [PR #3837](https://github.com/FoundationDB/fdb-record-layer/pull/3837)
* Parallelize the PR jobs for fdb-extensions and yaml-tests - [PR #3838](https://github.com/FoundationDB/fdb-record-layer/pull/3838)
* Ignore test failures in nightly runs - [PR #3822](https://github.com/FoundationDB/fdb-record-layer/pull/3822)
* fixing class cast exception in testSIFTInsertSmall - [PR #3820](https://github.com/FoundationDB/fdb-record-layer/pull/3820)
* hnsw test improvements - [PR #3814](https://github.com/FoundationDB/fdb-record-layer/pull/3814)
* fixing test case problem in HNSWTest - [PR #3811](https://github.com/FoundationDB/fdb-record-layer/pull/3811)
* Set timeout on PRB jobs - [PR #3810](https://github.com/FoundationDB/fdb-record-layer/pull/3810)
* Bump the urllib3 dependency used by sphinx - [PR #3806](https://github.com/FoundationDB/fdb-record-layer/pull/3806)
* Remove legacy code necessary to make mixed-order covering optimization planning backwards compatible - [PR #3803](https://github.com/FoundationDB/fdb-record-layer/pull/3803)
* Include labels on PR in pr_labels check - [PR #3802](https://github.com/FoundationDB/fdb-record-layer/pull/3802)

</details>


**[Full Changelog (4.8.17.0...4.9.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.17.0...4.9.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.8.3.0`, ❌`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`, ✅`4.8.13.0`, ✅`4.8.14.0`, ✅`4.8.15.0`, ✅`4.8.16.0`, ✅`4.8.17.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/21005791295)



{#release-4-8}

## 4.8

{#release-4-8-17-0}

### 4.8.17.0

<h4> New Features </h4>

* Support nullable and non-nullable types with same name in the same template - [PR #3658](https://github.com/FoundationDB/fdb-record-layer/pull/3658)
* Add the ability to run header repair as part of record repair - [PR #3780](https://github.com/FoundationDB/fdb-record-layer/pull/3780)
<h4> Bug Fixes </h4>

* Handle multiple updates to the same record in a transaction - [PR #3722](https://github.com/FoundationDB/fdb-record-layer/pull/3722)


**[Full Changelog (4.8.16.0...4.8.17.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.16.0...4.8.17.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`, ✅`4.8.13.0`, ✅`4.8.14.0`, ✅`4.8.15.0`, ✅`4.8.16.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/20095205503)



{#release-4-8-16-0}

### 4.8.16.0

<h4> New Features </h4>

* Introduce KeySpacePath.importData to import previously exported data - [PR #3578](https://github.com/FoundationDB/fdb-record-layer/pull/3578)
* Add support for MDC context passing into the throttled iterator - [PR #3740](https://github.com/FoundationDB/fdb-record-layer/pull/3740)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* YAML test framework now uses the packaged dependencies from the meta-data proto if included - [PR #3793](https://github.com/FoundationDB/fdb-record-layer/pull/3793)
* Add count without alias test - [PR #3790](https://github.com/FoundationDB/fdb-record-layer/pull/3790)
* Document CREATE FUNCTION (user-defined functions) - [PR #3778](https://github.com/FoundationDB/fdb-record-layer/pull/3778)
* Add joins documentation - [PR #3775](https://github.com/FoundationDB/fdb-record-layer/pull/3775)
* Add CASE expression documentation - [PR #3763](https://github.com/FoundationDB/fdb-record-layer/pull/3763)
* Sort yaml tests alphabetically to mitigate future conflicts - [PR #3783](https://github.com/FoundationDB/fdb-record-layer/pull/3783)
* Remove confusing single quotes in error message - [PR #3764](https://github.com/FoundationDB/fdb-record-layer/pull/3764)
* Remove continuations_contain_compiled_statements from JDBC - [PR #3773](https://github.com/FoundationDB/fdb-record-layer/pull/3773)
* Deprecate SQL type codes in JDBC - [PR #3772](https://github.com/FoundationDB/fdb-record-layer/pull/3772)

</details>


**[Full Changelog (4.8.15.0...4.8.16.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.15.0...4.8.16.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`, ✅`4.8.13.0`, ✅`4.8.14.0`, ✅`4.8.15.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/19934528132)



{#release-4-8-15-0}

### 4.8.15.0

<h4> Breaking Changes </h4>

* Remove deprecated `WITH CONTINUATION` syntax. - [PR #3765](https://github.com/FoundationDB/fdb-record-layer/pull/3765)
<h4> New Features </h4>

* vector index maintainer - [PR #3738](https://github.com/FoundationDB/fdb-record-layer/pull/3738)
<h4> Bug Fixes </h4>

* Reintroduce type renaming with more resilient handling for unexpected protobuf names - [PR #3770](https://github.com/FoundationDB/fdb-record-layer/pull/3770)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add operator documentation (BETWEEN, LIKE, IN, IS DISTINCT FROM) - [PR #3762](https://github.com/FoundationDB/fdb-record-layer/pull/3762)
* Rewrite README to emphasize SQL/relational API - [PR #3756](https://github.com/FoundationDB/fdb-record-layer/pull/3756)
* Add ORDER BY documentation - [PR #3761](https://github.com/FoundationDB/fdb-record-layer/pull/3761)

</details>


**[Full Changelog (4.8.14.0...4.8.15.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.14.0...4.8.15.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`, ✅`4.8.13.0`, ✅`4.8.14.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/19739361797)



{#release-4-8-14-0}

### 4.8.14.0

<h4> New Features </h4>

* Add logging for failure to open record store - [PR #3759](https://github.com/FoundationDB/fdb-record-layer/pull/3759)
<h4> Bug Fixes </h4>

* Revert "Reintroduce translation of identifiers to Protobuf compliant names (#3736)" - [PR #3767](https://github.com/FoundationDB/fdb-record-layer/pull/3767)


**[Full Changelog (4.8.13.0...4.8.14.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.13.0...4.8.14.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.7.2.0`, ✅`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`, ✅`4.8.13.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/19513136138)



{#release-4-8-13-0}

### 4.8.13.0

<h4> Breaking Changes </h4>

* Change DataInKeySpacePath to contain a KeySpacePath instead of ResolvedKeySpacePath - [PR #3716](https://github.com/FoundationDB/fdb-record-layer/pull/3716)
<h4> New Features </h4>

* Reintroduce translation of identifiers to Protobuf compliant names - [PR #3736](https://github.com/FoundationDB/fdb-record-layer/pull/3736)
<h4> Bug Fixes </h4>

* Skip rank index match candidate generation for SQL queries - [PR #3748](https://github.com/FoundationDB/fdb-record-layer/pull/3748)
* Lucene: index filters support - [PR #3688](https://github.com/FoundationDB/fdb-record-layer/pull/3688)
* Make Lucene partitioner thread-safe - [PR #3699](https://github.com/FoundationDB/fdb-record-layer/pull/3699)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Create test showcasing bug with enums and index scans - [PR #3735](https://github.com/FoundationDB/fdb-record-layer/pull/3735)
* Add ResultSet MetaData tests to assert current behavior with underlying struct type names - [PR #3744](https://github.com/FoundationDB/fdb-record-layer/pull/3744)

</details>


**[Full Changelog (4.8.12.0...4.8.13.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.12.0...4.8.13.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.7.1.0`, ❌`4.7.2.0`, ❌`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`, ✅`4.8.12.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/19332292964)



{#release-4-8-12-0}

### 4.8.12.0

<h4> New Features </h4>

* Add vector type support for Direct Access API inserts - [PR #3733](https://github.com/FoundationDB/fdb-record-layer/pull/3733)
<h4> Bug Fixes </h4>

* Revert Identifier Translation for Protobuf Compliant Names - [PR #3726](https://github.com/FoundationDB/fdb-record-layer/pull/3726)
* Disallow insertion of vectors of different precision and dimensions. - [PR #3730](https://github.com/FoundationDB/fdb-record-layer/pull/3730)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Revert publishing directly via sonatype API - [PR #3728](https://github.com/FoundationDB/fdb-record-layer/pull/3728)
* Fix incorrect handling of `!ignore` custom tag in YAML - [PR #3725](https://github.com/FoundationDB/fdb-record-layer/pull/3725)

</details>


**[Full Changelog (4.8.11.0...4.8.12.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.11.0...4.8.12.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.6.5.0`, ❌`4.7.1.0`, ❌`4.7.2.0`, ✅`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`, ✅`4.8.6.0`, ✅`4.8.11.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/19173304176)



{#release-4-8-11-0}

### 4.8.11.0

<h4> Breaking Changes </h4>

* Remove deprecated KeySpacePath methods related to caching the resolved value, and associated list methods on KeySpace - [PR #3702](https://github.com/FoundationDB/fdb-record-layer/pull/3702)
<h4> New Features </h4>

* HNSW using the linear package - [PR #3691](https://github.com/FoundationDB/fdb-record-layer/pull/3691)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Remove full file load from publish step - [PR #3724](https://github.com/FoundationDB/fdb-record-layer/pull/3724)
* Replace nexus publishing plugin with direct call to central sonatype uploading URL - [PR #3723](https://github.com/FoundationDB/fdb-record-layer/pull/3723)
* Remove JReleaser publisher - [PR #3721](https://github.com/FoundationDB/fdb-record-layer/pull/3721)
* Increase heap size for JReleaser - [PR #3720](https://github.com/FoundationDB/fdb-record-layer/pull/3720)
* Clean up 4.8.4.0 and 4.8.7.0 release notes - [PR #3719](https://github.com/FoundationDB/fdb-record-layer/pull/3719)
* Upload the jreleaser trace logs & config - [PR #3718](https://github.com/FoundationDB/fdb-record-layer/pull/3718)
* Reduce test load to reduce flakiness - [PR #3712](https://github.com/FoundationDB/fdb-record-layer/pull/3712)
* Update the release plugin to use the central publishing API directly - [PR #3710](https://github.com/FoundationDB/fdb-record-layer/pull/3710)

</details>


**[Full Changelog (4.8.6.0...4.8.11.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.6.0...4.8.11.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.6.4.0`, ❌`4.6.5.0`, ❌`4.7.1.0`, ❌`4.7.2.0`, ✅`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`, ✅`4.8.6.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/19117047380)



{#release-4-8-6-0}

### 4.8.6.0

<h4> New Features </h4>

* Introduce `Vector` type in SQL - [PR #3692](https://github.com/FoundationDB/fdb-record-layer/pull/3692)
<h4> Bug Fixes </h4>

* Omit __ prefixed identifiers from protobuf translation - [PR #3706](https://github.com/FoundationDB/fdb-record-layer/pull/3706)
* Fix Javadoc issues - [PR #3708](https://github.com/FoundationDB/fdb-record-layer/pull/3708)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add unit tests of TupleHelpers.isPrefix - [PR #3697](https://github.com/FoundationDB/fdb-record-layer/pull/3697)

</details>


**[Full Changelog (4.8.5.0...4.8.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.5.0...4.8.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.6.3.0`, ❌`4.6.4.0`, ❌`4.6.5.0`, ❌`4.7.1.0`, ❌`4.7.2.0`, ✅`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`, ✅`4.8.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/19044372388)



{#release-4-8-5-0}

### 4.8.5.0

<h4> New Features </h4>

* Protobuf compliant translation for supporting richer identifiers for tables and columns - [PR #3696](https://github.com/FoundationDB/fdb-record-layer/pull/3696)
<h4> Performance Improvements </h4>

* Reactivate amortization of plan generation of functions. - [PR #3595](https://github.com/FoundationDB/fdb-record-layer/pull/3595)


**[Full Changelog (4.8.3.0...4.8.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.4.0...4.8.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.6.2.0`, ❌`4.6.3.0`, ❌`4.6.4.0`, ❌`4.6.5.0`, ❌`4.7.1.0`, ❌`4.7.2.0`, ✅`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`, ✅`4.8.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18949783608)



{#release-4-8-3-0}

### 4.8.3.0

<h4> New Features </h4>

* Support UDF in plan generator - [PR #3040](https://github.com/FoundationDB/fdb-record-layer/pull/3040)
* Add new KeySpacePath.exportAllData - [PR #3566](https://github.com/FoundationDB/fdb-record-layer/pull/3566)
* Support SQL views - [PR #3680](https://github.com/FoundationDB/fdb-record-layer/pull/3680)
* vector basics; matrixes, serialization and half-precision floating point support - [PR #3677](https://github.com/FoundationDB/fdb-record-layer/pull/3677)
* Add fdb metrics to the indexMerger log messages - [PR #3686](https://github.com/FoundationDB/fdb-record-layer/pull/3686)
<h4> Bug Fixes </h4>

* Fix ResolvedKeySpacePath.equals and hashCode - [PR #3591](https://github.com/FoundationDB/fdb-record-layer/pull/3591)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* add test for join queries with in predicate - [PR #3698](https://github.com/FoundationDB/fdb-record-layer/pull/3698)
* Add documentation for KeySpace structure - [PR #3687](https://github.com/FoundationDB/fdb-record-layer/pull/3687)
* fixing some precision limits - [PR #3694](https://github.com/FoundationDB/fdb-record-layer/pull/3694)
* Add support for testing against multiple FDB clusters - [PR #3575](https://github.com/FoundationDB/fdb-record-layer/pull/3575)
* Convert benchMarkMultiTarget to a nightly test - [PR #3633](https://github.com/FoundationDB/fdb-record-layer/pull/3633)
* Add a test helper to generate secret keys … - [PR #3683](https://github.com/FoundationDB/fdb-record-layer/pull/3683)

</details>


**[Full Changelog (4.8.2.0...4.8.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.2.0...4.8.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.6.1.0`, ❌`4.6.2.0`, ❌`4.6.3.0`, ❌`4.6.4.0`, ❌`4.6.5.0`, ❌`4.7.1.0`, ❌`4.7.2.0`, ✅`4.7.3.0`, ✅`4.8.1.0`, ✅`4.8.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18920029798)



{#release-4-8-2-0}

### 4.8.2.0

<h4> New Features </h4>

* Use the LuceneSerializer to encode stored fields and field infos, too. - [PR #3669](https://github.com/FoundationDB/fdb-record-layer/pull/3669)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add documentation to `CAST` operator. - [PR #3668](https://github.com/FoundationDB/fdb-record-layer/pull/3668)

</details>


**[Full Changelog (4.8.1.0...4.8.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.8.1.0...4.8.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.5.13.0`, ❌`4.6.1.0`, ❌`4.6.2.0`, ❌`4.6.3.0`, ❌`4.6.4.0`, ❌`4.6.5.0`, ❌`4.7.1.0`, ❌`4.7.2.0`, ✅`4.7.3.0`, ✅`4.8.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18580596733)



{#release-4-8-1-0}

### 4.8.1.0

<h4> Breaking Changes </h4>

* Update minor version to 4.8 - [PR #3678](https://github.com/FoundationDB/fdb-record-layer/pull/3678)
<h4> New Features </h4>

* Support primitive type arrays contains - [PR #3300](https://github.com/FoundationDB/fdb-record-layer/pull/3300)
<h4> Bug Fixes </h4>

* catch IndexOutOfBoundsException when accessing fields from metadata - [PR #3672](https://github.com/FoundationDB/fdb-record-layer/pull/3672)
* Enable new KeyValueCursorBaseContinuation serialization - [PR #3671](https://github.com/FoundationDB/fdb-record-layer/pull/3671)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Deprecate compiled statement continuations in jdbc - [PR #3659](https://github.com/FoundationDB/fdb-record-layer/pull/3659)
* Create a new fdb-test-utils sub-project for some test utilities - [PR #3631](https://github.com/FoundationDB/fdb-record-layer/pull/3631)
* remove sql_type_code remove usage - [PR #3651](https://github.com/FoundationDB/fdb-record-layer/pull/3651)
* Fix code coverage for nightly when run with the tests - [PR #3667](https://github.com/FoundationDB/fdb-record-layer/pull/3667)

</details>


**[Full Changelog (4.7.3.0...4.8.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.7.3.0...4.8.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.5.12.0`, ❌`4.5.13.0`, ❌`4.6.1.0`, ❌`4.6.2.0`, ❌`4.6.3.0`, ✅`4.6.4.0`, ✅`4.6.5.0`, ✅`4.7.1.0`, ✅`4.7.2.0`, ✅`4.7.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18526871065)



{#release-4-7}

## 4.7

{#release-4-7-3-0}

### 4.7.3.0

<h4> New Features </h4>

* Support rCTE `POSTORDER` Traversal - [PR #3666](https://github.com/FoundationDB/fdb-record-layer/pull/3666)
* Support SQL `CAST` operator - [PR #3647](https://github.com/FoundationDB/fdb-record-layer/pull/3647)


**[Full Changelog (4.7.2.0...4.7.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.7.2.0...4.7.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`, ✅`4.6.1.0`, ✅`4.6.2.0`, ✅`4.6.3.0`, ✅`4.6.4.0`, ✅`4.6.5.0`, ✅`4.7.1.0`, ✅`4.7.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18348542292)



{#release-4-7-2-0}

### 4.7.2.0

<h4> New Features </h4>

* Make Lucene serialization able to encrypt, …  - [PR #3607](https://github.com/FoundationDB/fdb-record-layer/pull/3607)
<h4> Performance Improvements </h4>

* Replace `String.format` calls with string concatenation where possible - [PR #3660](https://github.com/FoundationDB/fdb-record-layer/pull/3660)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Improved documentation of CTEs and documentation validation - [PR #3637](https://github.com/FoundationDB/fdb-record-layer/pull/3637)

</details>


**[Full Changelog (4.7.1.0...4.7.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.7.1.0...4.7.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.5.9.0`, ✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`, ✅`4.6.1.0`, ✅`4.6.2.0`, ✅`4.6.3.0`, ✅`4.6.4.0`, ✅`4.6.5.0`, ✅`4.7.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18300111918)



{#release-4-7-1-0}

### 4.7.1.0

<h4> Breaking Changes </h4>

* Publish CLI combined Jar as separate artifact from the base Jar and fix code coverage report - [PR #3654](https://github.com/FoundationDB/fdb-record-layer/pull/3654)
* Index maintainer factory API may require some users to respond in 4.7 - [PR #3653](https://github.com/FoundationDB/fdb-record-layer/pull/3653)
<h4> New Features </h4>

* Implementation of grouping size aggregator - [PR #3577](https://github.com/FoundationDB/fdb-record-layer/pull/3577)
* Allow index maintainer implementors to specify their own index match candidate - [PR #3640](https://github.com/FoundationDB/fdb-record-layer/pull/3640)
<h4> Performance Improvements </h4>

* Memoize correlation set computation in all planner expressions - [PR #3644](https://github.com/FoundationDB/fdb-record-layer/pull/3644)
* Improved `PREORDER`-traversal support for recursive queries - [PR #3616](https://github.com/FoundationDB/fdb-record-layer/pull/3616)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Make YAML tests pass connection options to servers for transaction setups - [PR #3638](https://github.com/FoundationDB/fdb-record-layer/pull/3638)
* remove CONTINUATION_CONTAINS_COMPILED_STATEMENT usage - [PR #3650](https://github.com/FoundationDB/fdb-record-layer/pull/3650)

</details>


**[Full Changelog (4.6.5.0...4.7.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.6.5.0...4.7.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.5.8.0`, ❌`4.5.9.0`, ✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`, ✅`4.6.1.0`, ✅`4.6.2.0`, ✅`4.6.3.0`, ✅`4.6.4.0`, ✅`4.6.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18193875499)



{#release-4-6}

## 4.6

{#release-4-6-5-0}

### 4.6.5.0

<h4> New Features </h4>

* Make use of key store its own key manager - [PR #3606](https://github.com/FoundationDB/fdb-record-layer/pull/3606)
<h4> Bug Fixes </h4>

* Allow TransformedRecordSerializerJCE.Builder to be reused - [PR #3642](https://github.com/FoundationDB/fdb-record-layer/pull/3642)
* fix bug where pullup should create an ordinary map instead or an iden… - [PR #3624](https://github.com/FoundationDB/fdb-record-layer/pull/3624)


**[Full Changelog (4.6.4.0...4.6.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.6.4.0...4.6.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.5.7.0`, ❌`4.5.8.0`, ❌`4.5.9.0`, ✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`, ✅`4.6.1.0`, ✅`4.6.2.0`, ✅`4.6.3.0`, ✅`4.6.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/18101660068)



{#release-4-6-4-0}

### 4.6.4.0

<h4> New Features </h4>

* Extend serialized record encoding to allow for multiple encryption keys - [PR #3522](https://github.com/FoundationDB/fdb-record-layer/pull/3522)
<h4> Bug Fixes </h4>

* Remove duplicates from IN-list before turning it to an ExplodeExpression - [PR #3608](https://github.com/FoundationDB/fdb-record-layer/pull/3608)
* Fix bug of scan aggregate index returning empty non-end continuation - [PR #3397](https://github.com/FoundationDB/fdb-record-layer/pull/3397)
<h4> Performance Improvements </h4>

* improve memo-performance - [PR #3625](https://github.com/FoundationDB/fdb-record-layer/pull/3625)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* remove test cases that used to test planner + disabled rewrite phase - [PR #3626](https://github.com/FoundationDB/fdb-record-layer/pull/3626)
* Use reference name "pull/PR_NUMBER/head" to get PR head reference - [PR #3630](https://github.com/FoundationDB/fdb-record-layer/pull/3630)
* Utilize testFixtures for `fdb-extensions` - [PR #3628](https://github.com/FoundationDB/fdb-record-layer/pull/3628)
* Specify repo when fetching PR head in metrics build - [PR #3629](https://github.com/FoundationDB/fdb-record-layer/pull/3629)
* Explicitly fetch PR head in metrics diff job - [PR #3627](https://github.com/FoundationDB/fdb-record-layer/pull/3627)
* Create tool to automate reviews of metrics files - [PR #3620](https://github.com/FoundationDB/fdb-record-layer/pull/3620)
* Remove redundant codeCoverageReport in nightly tests - [PR #3622](https://github.com/FoundationDB/fdb-record-layer/pull/3622)

</details>


**[Full Changelog (4.6.3.0...4.6.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.6.3.0...4.6.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.5.6.0`, ❌`4.5.7.0`, ❌`4.5.8.0`, ❌`4.5.9.0`, ✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`, ✅`4.6.1.0`, ✅`4.6.2.0`, ✅`4.6.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17992329047)



{#release-4-6-3-0}

### 4.6.3.0


<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add a connection option to control compression - [PR #3618](https://github.com/FoundationDB/fdb-record-layer/pull/3618)
* Indexing: remove subspaceProvider and subspace arguments to iterating functions - [PR #3611](https://github.com/FoundationDB/fdb-record-layer/pull/3611)
* Make RandomizedTestUtils clearer - [PR #3617](https://github.com/FoundationDB/fdb-record-layer/pull/3617)
* Run jar when calculating codeCoverageReport in nightly build - [PR #3613](https://github.com/FoundationDB/fdb-record-layer/pull/3613)

</details>


**[Full Changelog (4.6.2.0...4.6.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.6.2.0...4.6.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.5.5.0`, ✅`4.5.6.0`, ✅`4.5.7.0`, ✅`4.5.8.0`, ✅`4.5.9.0`, ✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`, ✅`4.6.1.0`, ✅`4.6.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17930606385)



{#release-4-6-2-0}

### 4.6.2.0

<h4> New Features </h4>

* Add support for detailed file info in the LuceneMetadata operation. Make metadata class API.EXPERIMENT - [PR #3555](https://github.com/FoundationDB/fdb-record-layer/pull/3555)
<h4> Performance Improvements </h4>

* Prune duplicate intersections - [PR #3612](https://github.com/FoundationDB/fdb-record-layer/pull/3612)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Set codeCoverageData so that you can run it with tests - [PR #3605](https://github.com/FoundationDB/fdb-record-layer/pull/3605)

</details>


**[Full Changelog (4.6.1.0...4.6.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.6.1.0...4.6.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.5.4.0`, ✅`4.5.5.0`, ✅`4.5.6.0`, ✅`4.5.7.0`, ✅`4.5.8.0`, ✅`4.5.9.0`, ✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`, ✅`4.6.1.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17837725511)



{#release-4-6-1-0}

### 4.6.1.0

<h4> New Features </h4>

* Online Indexer: replace the synchronized runner with a heartbeat - [PR #3530](https://github.com/FoundationDB/fdb-record-layer/pull/3530)
* Make YAML tests (and SQL more generally) able to encrypt records at rest - [PR #3557](https://github.com/FoundationDB/fdb-record-layer/pull/3557)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* fixing test case for mixed-mode tests - [PR #3603](https://github.com/FoundationDB/fdb-record-layer/pull/3603)
* Revert "Updating release notes for 4.5.14.0" - [PR #3602](https://github.com/FoundationDB/fdb-record-layer/pull/3602)

</details>


**[Full Changelog (4.5.13.0...4.6.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.13.0...4.6.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.5.3.0`, ✅`4.5.4.0`, ✅`4.5.5.0`, ✅`4.5.6.0`, ✅`4.5.7.0`, ✅`4.5.8.0`, ✅`4.5.9.0`, ✅`4.5.10.0`, ✅`4.5.12.0`, ✅`4.5.13.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17794049338)



{#release-4-5}

## 4.5

{#release-4-5-13-0}

### 4.5.13.0

<h4> New Features </h4>

* Support SQL array subscript operator - [PR #3586](https://github.com/FoundationDB/fdb-record-layer/pull/3586)
<h4> Bug Fixes </h4>

* Fix compensation logic to not early out if child compensations are needed - [PR #3593](https://github.com/FoundationDB/fdb-record-layer/pull/3593)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Run Jupiter tests in relational-core, not just auto-test - [PR #3590](https://github.com/FoundationDB/fdb-record-layer/pull/3590)

</details>


**[Full Changelog (4.5.12.0...4.5.13.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.12.0...4.5.13.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.5.2.0`, ❌`4.5.3.0`, ❌`4.5.4.0`, ❌`4.5.5.0`, ❌`4.5.6.0`, ❌`4.5.7.0`, ❌`4.5.8.0`, ❌`4.5.9.0`, ❌`4.5.10.0`, ✅`4.5.12.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17678739498)



{#release-4-5-12-0}

### 4.5.12.0

<h4> New Features </h4>

* Composite aggregates - [PR #3266](https://github.com/FoundationDB/fdb-record-layer/pull/3266)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Remove release notes for 4.5.11.0 - [PR #3585](https://github.com/FoundationDB/fdb-record-layer/pull/3585)
* Add codeCoverageReport task to nightly run jobs - [PR #3587](https://github.com/FoundationDB/fdb-record-layer/pull/3587)
* teamscale upload action incorrectly referenced the partition input - [PR #3582](https://github.com/FoundationDB/fdb-record-layer/pull/3582)
* Checkout main during teamscale upload workflow - [PR #3581](https://github.com/FoundationDB/fdb-record-layer/pull/3581)
* Do not mark nightly gradle test as release or publish build - [PR #3580](https://github.com/FoundationDB/fdb-record-layer/pull/3580)
* Fix the indentation in the teamscale upload action. - [PR #3579](https://github.com/FoundationDB/fdb-record-layer/pull/3579)
* When correcting yamsql metrics, only update queries with differences - [PR #3563](https://github.com/FoundationDB/fdb-record-layer/pull/3563)
* Re enable auto test - [PR #3558](https://github.com/FoundationDB/fdb-record-layer/pull/3558)
* Upload coverage from nightly builds - [PR #3568](https://github.com/FoundationDB/fdb-record-layer/pull/3568)

</details>


**[Full Changelog (4.5.10.0...4.5.12.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.10.0...4.5.12.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`, ✅`4.5.4.0`, ✅`4.5.5.0`, ✅`4.5.6.0`, ✅`4.5.7.0`, ✅`4.5.8.0`, ✅`4.5.9.0`, ✅`4.5.10.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17640520208)



{#release-4-5-10-0}

### 4.5.10.0

<h4> New Features </h4>

* Add new wrapper value for removing duplicates from array values - [PR #3560](https://github.com/FoundationDB/fdb-record-layer/pull/3560)


**[Full Changelog (4.5.9.0...4.5.10.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.9.0...4.5.10.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`, ✅`4.5.4.0`, ✅`4.5.5.0`, ✅`4.5.6.0`, ✅`4.5.7.0`, ✅`4.5.8.0`, ✅`4.5.9.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17404192410)



{#release-4-5-9-0}

### 4.5.9.0

<h4> Bug Fixes </h4>

* Ensure that `TransactionalRunner::runAsync` closes a context that it creates even if future creation fails - [PR #3562](https://github.com/FoundationDB/fdb-record-layer/pull/3562)


**[Full Changelog (4.5.8.0...4.5.9.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.8.0...4.5.9.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`, ✅`4.5.4.0`, ✅`4.5.5.0`, ✅`4.5.6.0`, ✅`4.5.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17328456324)



{#release-4-5-8-0}

### 4.5.8.0

<h4> New Features </h4>

* Add serialized plan complexity and hash to the continuation info in EXPLAIN - [PR #3541](https://github.com/FoundationDB/fdb-record-layer/pull/3541)


**[Full Changelog (4.5.7.0...4.5.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.7.0...4.5.8.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`, ✅`4.5.4.0`, ✅`4.5.5.0`, ✅`4.5.6.0`, ✅`4.5.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17326611191)



{#release-4-5-7-0}

### 4.5.7.0

<h4> Breaking Changes </h4>

* Deprecate synchronized indexing controls - [PR #3552](https://github.com/FoundationDB/fdb-record-layer/pull/3552)
<h4> Bug Fixes </h4>

* FDBRecordStore.scanTypedRecords would skip double records on a store using `splitLongRecords` - [PR #3525](https://github.com/FoundationDB/fdb-record-layer/pull/3525)
* Fix the continuation returned when scanning by EndpointType.PREFIX_STRING - [PR #3523](https://github.com/FoundationDB/fdb-record-layer/pull/3523)
* Fix for Lucene block leaks on file deletion - [PR #3551](https://github.com/FoundationDB/fdb-record-layer/pull/3551)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Use thenAccept instead of thenApply - [PR #3535](https://github.com/FoundationDB/fdb-record-layer/pull/3535)
* Extract explain query config into a separate file - [PR #3556](https://github.com/FoundationDB/fdb-record-layer/pull/3556)

</details>


**[Full Changelog (4.5.6.0...4.5.7.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.6.0...4.5.7.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.4.11.0`, ✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`, ✅`4.5.4.0`, ✅`4.5.5.0`, ✅`4.5.6.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17271178483)



{#release-4-5-6-0}

### 4.5.6.0

<h4> New Features </h4>

* Add a metric to measure generate continued plan - [PR #3553](https://github.com/FoundationDB/fdb-record-layer/pull/3553)
* Support isDistinctFrom and isNotDistinctFrom operators - [PR #3357](https://github.com/FoundationDB/fdb-record-layer/pull/3357)
<h4> Bug Fixes </h4>

* Fix insertion of Struct with Enum - [PR #3542](https://github.com/FoundationDB/fdb-record-layer/pull/3542)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Setup teamscale toml file to support IDE plugin - [PR #3545](https://github.com/FoundationDB/fdb-record-layer/pull/3545)
* Add lucene coverage to overall report - [PR #3538](https://github.com/FoundationDB/fdb-record-layer/pull/3538)
* Handle metrics for the same query but with different setups - [PR #3531](https://github.com/FoundationDB/fdb-record-layer/pull/3531)

</details>


**[Full Changelog (4.5.5.0...4.5.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.5.0...4.5.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.4.10.0`, ❌`4.4.11.0`, ✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`, ✅`4.5.4.0`, ✅`4.5.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/17127809299)



{#release-4-5-5-0}

### 4.5.5.0

<h4> New Features </h4>

* Bring back full support for UUID - [PR #3510](https://github.com/FoundationDB/fdb-record-layer/pull/3510)
<h4> Bug Fixes </h4>

* Unpivoting repeated fields with SQL functions - [PR #3537](https://github.com/FoundationDB/fdb-record-layer/pull/3537)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add more prefix-based tests to like.yamsql - [PR #3536](https://github.com/FoundationDB/fdb-record-layer/pull/3536)
* Fully qualify teamscale action - [PR #3534](https://github.com/FoundationDB/fdb-record-layer/pull/3534)
* Upload coverage data to teamscale - [PR #3519](https://github.com/FoundationDB/fdb-record-layer/pull/3519)

</details>


**[Full Changelog (4.5.4.0...4.5.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.4.0...4.5.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.4.9.0`, ❌`4.4.10.0`, ❌`4.4.11.0`, ✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`, ✅`4.5.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16915773485)



{#release-4-5-4-0}

### 4.5.4.0

<h4> New Features </h4>

* Interpret full-supported UUID type correctly in JDBC server  - [PR #3515](https://github.com/FoundationDB/fdb-record-layer/pull/3515)
<h4> Bug Fixes </h4>

* Fix case-sensitivity handling - [PR #3511](https://github.com/FoundationDB/fdb-record-layer/pull/3511)
* Remove synchronized blocks from FDBDirectoryWrapper - [PR #3494](https://github.com/FoundationDB/fdb-record-layer/pull/3494)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Chore - Update copyright date - [PR #3528](https://github.com/FoundationDB/fdb-record-layer/pull/3528)

</details>


**[Full Changelog (4.5.3.0...4.5.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.3.0...4.5.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.4.8.0`, ❌`4.4.9.0`, ❌`4.4.10.0`, ❌`4.4.11.0`, ✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`, ✅`4.5.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16753916516)



{#release-4-5-3-0}

### 4.5.3.0

<h4> Bug Fixes </h4>

* Fix some software rot in the sqlline CLI - [PR #3502](https://github.com/FoundationDB/fdb-record-layer/pull/3502)
* `NULL` handling fixes in plan generator - [PR #3506](https://github.com/FoundationDB/fdb-record-layer/pull/3506)


**[Full Changelog (4.5.1.0...4.5.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.5.1.0...4.5.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.4.7.0`, ❌`4.4.8.0`, ❌`4.4.9.0`, ❌`4.4.10.0`, ❌`4.4.11.0`, ✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`, ✅`4.5.1.0`, ✅`4.5.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16629945151)



{#release-4-5-1-0}

### 4.5.1.0

<h4> Breaking Changes </h4>

* Update to minor version 4.5 in recognition of incompatibility with older 4.3 versions - [PR #3508](https://github.com/FoundationDB/fdb-record-layer/pull/3508)
* Remove QueryHashable - [PR #3392](https://github.com/FoundationDB/fdb-record-layer/pull/3392)
<h4> Bug Fixes </h4>

* Enable AggregateCursorContinuation serialize to the new implementation - [PR #3495](https://github.com/FoundationDB/fdb-record-layer/pull/3495)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Introduce option to setup transaction before executing queries - [PR #3471](https://github.com/FoundationDB/fdb-record-layer/pull/3471)
* Omit portions of stack trace that are just junit in test summary - [PR #3499](https://github.com/FoundationDB/fdb-record-layer/pull/3499)

</details>


**[Full Changelog (4.4.15.0...4.5.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.15.0...4.5.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.4.3.0`, ✅`4.4.4.0`, ❌`4.4.7.0`, ❌`4.4.8.0`, ❌`4.4.9.0`, ❌`4.4.10.0`, ❌`4.4.11.0`, ✅`4.4.12.0`, ✅`4.4.14.0`, ✅`4.4.15.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16597262218)



{#release-4-4}

## 4.4

{#release-4-4-15-0}

### 4.4.15.0

<h4> New Features </h4>

* Support unsetting transaction-bound SchemaTemplate in a Transaction - [PR #3496](https://github.com/FoundationDB/fdb-record-layer/pull/3496)


**[Full Changelog (4.4.14.0...4.4.15.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.14.0...4.4.15.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`, ✅`4.4.8.0`, ✅`4.4.9.0`, ✅`4.4.10.0`, ✅`4.4.11.0`, ✅`4.4.12.0`, ✅`4.4.14.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16446692540)



{#release-4-4-14-0}

### 4.4.14.0

<h4> New Features </h4>

* Initial support for DROP TEMPORARY FUNCTION - [PR #3492](https://github.com/FoundationDB/fdb-record-layer/pull/3492)


**[Full Changelog (4.4.13.0...4.4.14.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.13.0...4.4.14.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`, ✅`4.4.8.0`, ✅`4.4.9.0`, ✅`4.4.10.0`, ✅`4.4.11.0`, ✅`4.4.12.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16441843958)



{#release-4-4-13-0}

### 4.4.13.0



**[Full Changelog (4.4.12.0...4.4.13.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.12.0...4.4.13.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`, ✅`4.4.8.0`, ✅`4.4.9.0`, ✅`4.4.10.0`, ✅`4.4.11.0`, ✅`4.4.12.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16380197828)



{#release-4-4-12-0}

### 4.4.12.0

<h4> Bug Fixes </h4>

* Allow enabling autoCommit without an active transaction - [PR #3477](https://github.com/FoundationDB/fdb-record-layer/pull/3477)


**[Full Changelog (4.4.11.0...4.4.12.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.11.0...4.4.12.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`, ✅`4.4.8.0`, ✅`4.4.9.0`, ✅`4.4.10.0`, ✅`4.4.11.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16368494669)



{#release-4-4-11-0}

### 4.4.11.0

<h4> New Features </h4>

* Add test to verify that temp functions are created in TxnBound database - [PR #3488](https://github.com/FoundationDB/fdb-record-layer/pull/3488)
<h4> Bug Fixes </h4>

* Add support for NULL type fields in ExecuteInsert - [PR #3490](https://github.com/FoundationDB/fdb-record-layer/pull/3490)


**[Full Changelog (4.4.10.0...4.4.11.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.10.0...4.4.11.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`, ✅`4.4.8.0`, ✅`4.4.9.0`, ✅`4.4.10.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16344428202)



{#release-4-4-10-0}

### 4.4.10.0

<h4> New Features </h4>

* Remove FieldDescription in Struct/ArrayMetadata in favour of DataType - [PR #3484](https://github.com/FoundationDB/fdb-record-layer/pull/3484)
* Implement a `closeAll` utility to close multiple closeables - [PR #3470](https://github.com/FoundationDB/fdb-record-layer/pull/3470)
<h4> Bug Fixes </h4>

* resolves: #3487 restrict select expressions in rewrite matchers to be exploratory - [PR #3486](https://github.com/FoundationDB/fdb-record-layer/pull/3486)


**[Full Changelog (4.4.9.0...4.4.10.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.9.0...4.4.10.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`, ✅`4.4.8.0`, ✅`4.4.9.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16320573197)



{#release-4-4-9-0}

### 4.4.9.0


<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Allow yaml-test load template from json to add dependencies - [PR #3452](https://github.com/FoundationDB/fdb-record-layer/pull/3452)

</details>


**[Full Changelog (4.4.8.0...4.4.9.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.8.0...4.4.9.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`, ✅`4.4.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16204062121)



{#release-4-4-8-0}

### 4.4.8.0

<h4> Bug Fixes </h4>

* Preserve `IntermingleTables` flag in `RecordLayerSchemaTemplate.toBuilder` - [PR #3482](https://github.com/FoundationDB/fdb-record-layer/pull/3482)


**[Full Changelog (4.4.7.0...4.4.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.7.0...4.4.8.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`, ✅`4.4.7.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16198820852)



{#release-4-4-7-0}

### 4.4.7.0

<h4> New Features </h4>

* Include planner configuration in the `QueryCacheKey` - [PR #3463](https://github.com/FoundationDB/fdb-record-layer/pull/3463)
* revive and move `PlannerRepl` into its own component - [PR #3466](https://github.com/FoundationDB/fdb-record-layer/pull/3466)
<h4> Bug Fixes </h4>

* Fix transactional insert throwing No Value Present in server - [PR #3476](https://github.com/FoundationDB/fdb-record-layer/pull/3476)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Remove release notes for unpublished builds - [PR #3481](https://github.com/FoundationDB/fdb-record-layer/pull/3481)
* Re-enable force continuation tests in Yaml - [PR #3393](https://github.com/FoundationDB/fdb-record-layer/pull/3393)

</details>


**[Full Changelog (4.4.4.0...4.4.7.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.4.0...4.4.7.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`, ✅`4.4.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16195387365)



{#release-4-4-4-0}

### 4.4.4.0

<h4> New Features </h4>

* Add support for AutoCommit(false)  - [PR #3429](https://github.com/FoundationDB/fdb-record-layer/pull/3429)
<h4> Bug Fixes </h4>

* Escape the ' character in the loggable method to help with log parser frameworks. - [PR #3460](https://github.com/FoundationDB/fdb-record-layer/pull/3460)
* Fix eager constant folding in `RelOpValue` and other fixes - [PR #3443](https://github.com/FoundationDB/fdb-record-layer/pull/3443)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Rename shouldCommit back to canCommit - [PR #3464](https://github.com/FoundationDB/fdb-record-layer/pull/3464)

</details>


**[Full Changelog (4.4.3.0...4.4.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.4.3.0...4.4.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`, ✅`4.4.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16072652789)



{#release-4-4-3-0}

### 4.4.3.0

<h4> New Features </h4>

* Improve MetaDataProtoEditor handling of unqualified types and add support for renaming all the types - [PR #3402](https://github.com/FoundationDB/fdb-record-layer/pull/3402)
* Enable the Planner Rewrite Rules - [PR #3401](https://github.com/FoundationDB/fdb-record-layer/pull/3401)
<h4> Bug Fixes </h4>

* add placeholders in all appropriate select expressions - [PR #3451](https://github.com/FoundationDB/fdb-record-layer/pull/3451)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Update the Maven Central publishing URL to avoid sunset service - [PR #3457](https://github.com/FoundationDB/fdb-record-layer/pull/3457)
* Pick correct locally generated build for `!current_version` tests - [PR #3455](https://github.com/FoundationDB/fdb-record-layer/pull/3455)
* Have ExternalServer dynamically find available ports - [PR #3398](https://github.com/FoundationDB/fdb-record-layer/pull/3398)

</details>


**[Full Changelog (4.3.6.0...4.4.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.3.6.0...4.4.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`, ✅`4.3.6.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/16009050791)



{#release-4-3}

## 4.3

{#release-4-3-6-0}

### 4.3.6.0

<h4> Breaking Changes </h4>

* Support calling table functions without parentheses when no parameters are required - [PR #3409](https://github.com/FoundationDB/fdb-record-layer/pull/3409)
<h4> New Features </h4>

* Type specifier suffix for `long` and `int` literals - [PR #3434](https://github.com/FoundationDB/fdb-record-layer/pull/3434)
* Simplification rules for constant `coalesce` and `promote` expressions - [PR #3425](https://github.com/FoundationDB/fdb-record-layer/pull/3425)
* Scoring and costing query predicates - [PR #3427](https://github.com/FoundationDB/fdb-record-layer/pull/3427)
* Add new `Option`s to disable planner rules through the Relational API - [PR #3421](https://github.com/FoundationDB/fdb-record-layer/pull/3421)
* Introduce value-specific plan cache constraints - [PR #3413](https://github.com/FoundationDB/fdb-record-layer/pull/3413)
* Planner rewrite rule for simplifying `SelectExpression` predicates - [PR #3411](https://github.com/FoundationDB/fdb-record-layer/pull/3411)
* `QueryPredicate` constant folding - [PR #3403](https://github.com/FoundationDB/fdb-record-layer/pull/3403)
* `EvaluationContext` and constraints for simplifications - [PR #3387](https://github.com/FoundationDB/fdb-record-layer/pull/3387)
* introduce `SelectMergeRule` - [PR #3388](https://github.com/FoundationDB/fdb-record-layer/pull/3388)
* Introduce a new planner rewrite rule to facilitate in-lining function parameter values - [PR #3381](https://github.com/FoundationDB/fdb-record-layer/pull/3381)
* Temporary SQL Functions - [PR #3364](https://github.com/FoundationDB/fdb-record-layer/pull/3364)
<h4> Bug Fixes </h4>

* `OfTypeValue` distinguishes `long` and `int` - [PR #3448](https://github.com/FoundationDB/fdb-record-layer/pull/3448)
* Address planner bugs encountered while integrating rewrite rules - [PR #3435](https://github.com/FoundationDB/fdb-record-layer/pull/3435)
* Avoid Boolean simplification that would lead to expressions like `x IS TRUE` being simplified to `FALSE` - [PR #3436](https://github.com/FoundationDB/fdb-record-layer/pull/3436)
* Address nullability of null-on-empty quantifiers and nested fields - [PR #3426](https://github.com/FoundationDB/fdb-record-layer/pull/3426)
* Address case where `markIndexReadable` could ignore `allowUniquePending` parameter - [PR #3423](https://github.com/FoundationDB/fdb-record-layer/pull/3423)
* addressing matching problems when integrating `REWRITING` phase - [PR #3422](https://github.com/FoundationDB/fdb-record-layer/pull/3422)
* Allow version repair to operate while the store is locked - [PR #3396](https://github.com/FoundationDB/fdb-record-layer/pull/3396)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Update code version before running tests in release build - [PR #3450](https://github.com/FoundationDB/fdb-record-layer/pull/3450)
* Added ability to hand in connection options through the yaml framework and temporary tests that disable all rewrite rules - [PR #3438](https://github.com/FoundationDB/fdb-record-layer/pull/3438)
* Run expensive `Traversal` verification sanity check less often - [PR #3442](https://github.com/FoundationDB/fdb-record-layer/pull/3442)
* Separate out Lucene tests so they run separately in PRB - [PR #3440](https://github.com/FoundationDB/fdb-record-layer/pull/3440)
* Allow MaintainYamlTestConfig with quickTest - [PR #3416](https://github.com/FoundationDB/fdb-record-layer/pull/3416)
* Bring in 4.3.3.1 release notes - [PR #3399](https://github.com/FoundationDB/fdb-record-layer/pull/3399)

</details>


**[Full Changelog (4.3.5.0...4.3.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.3.5.0...4.3.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`, ✅`4.3.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/15967719430)



{#release-4-3-5-0}

### 4.3.5.0



**[Full Changelog (4.3.4.0...4.3.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.3.4.0...4.3.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/15615358088)



{#release-4-3-4-0}

### 4.3.4.0

<h4> Breaking Changes </h4>

* Index scrubbing: eliminate legacy mode - [PR #3343](https://github.com/FoundationDB/fdb-record-layer/pull/3343)
<h4> New Features </h4>

* Record repair: External Runner API and repair operations - [PR #3370](https://github.com/FoundationDB/fdb-record-layer/pull/3370)
* Create a records update lock - [PR #3362](https://github.com/FoundationDB/fdb-record-layer/pull/3362)
* (non)-partitioning properties for `Reference`s - [PR #3382](https://github.com/FoundationDB/fdb-record-layer/pull/3382)
* Add partial result to AggregateCursor continuation - [PR #3254](https://github.com/FoundationDB/fdb-record-layer/pull/3254)
* reimplementation of `rebase(...)` and `translateCorrelations(...)` for references - [PR #3368](https://github.com/FoundationDB/fdb-record-layer/pull/3368)
* Add API for repairing a missing store header - [PR #3342](https://github.com/FoundationDB/fdb-record-layer/pull/3342)
* Add BETWEEN SQL operator - [PR #3332](https://github.com/FoundationDB/fdb-record-layer/pull/3332)
* Add NULL operand type to binary rel op map - [PR #3373](https://github.com/FoundationDB/fdb-record-layer/pull/3373)
<h4> Bug Fixes </h4>

* Fix issue with checkVersion getting record store state is being used for queries - [PR #3386](https://github.com/FoundationDB/fdb-record-layer/pull/3386)
* Call Store.Builder.openAsync instead of build - [PR #3375](https://github.com/FoundationDB/fdb-record-layer/pull/3375)
* Planner now uses correct calculation for ordering of aggregate scans over permuted min/max indexes - [PR #3333](https://github.com/FoundationDB/fdb-record-layer/pull/3333)
* Allow `CASE` alternative implicit type promotions when feasible. - [PR #3379](https://github.com/FoundationDB/fdb-record-layer/pull/3379)
* Relax restriction around case-when operand  - [PR #3376](https://github.com/FoundationDB/fdb-record-layer/pull/3376)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Add a test to verify setOption LOG_QUERY works per statement - [PR #3369](https://github.com/FoundationDB/fdb-record-layer/pull/3369)

</details>


**[Full Changelog (4.3.3.0...4.3.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.3.3.0...4.3.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`, ✅`4.3.3.1`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/15613193749)


{#release-4-3-3-1}

### 4.3.3.1

<h4> Bug Fixes </h4>

* Revert "Add RecordCountKey State" - [PR #3383](https://github.com/FoundationDB/fdb-record-layer/pull/3383)


**[Full Changelog (4.3.3.0...4.3.3.1)](https://github.com/FoundationDB/fdb-record-layer/compare/4.3.3.0...4.3.3.1)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`, ✅`4.3.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/15452270034)


{#release-4-3-3-0}

### 4.3.3.0

<h4> New Features </h4>

* Create throttled and retrying record iterator - [PR #3350](https://github.com/FoundationDB/fdb-record-layer/pull/3350)
<h4> Performance Improvements </h4>

* Reenable memoization of correlated-to sets - [PR #3371](https://github.com/FoundationDB/fdb-record-layer/pull/3371)


**[Full Changelog (4.3.2.0...4.3.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.3.2.0...4.3.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`, ✅`4.3.2.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/15296431095)



{#release-4-3-2-0}

### 4.3.2.0

<h4> Bug Fixes </h4>

* Don't memoize correlation sets in planner objects - [PR #3365](https://github.com/FoundationDB/fdb-record-layer/pull/3365)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fix deprecated Gradle syntax and configuration features - [PR #3358](https://github.com/FoundationDB/fdb-record-layer/pull/3358)

</details>


**[Full Changelog (4.3.1.0...4.3.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.3.1.0...4.3.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/15267203964)



{#release-4-3-1-0}

### 4.3.1.0

<h4> New Features </h4>

* New planner rule added to push predicates down in the query representation - [PR #3324](https://github.com/FoundationDB/fdb-record-layer/pull/3324)
* Create FutureManagerRunner and convert FDBDatabaseRunnerImpl to use it. - [PR #3347](https://github.com/FoundationDB/fdb-record-layer/pull/3347)
* Implement Compilable SQL functions - [PR #3307](https://github.com/FoundationDB/fdb-record-layer/pull/3307)
* Add RecordCountKey State - [PR #3334](https://github.com/FoundationDB/fdb-record-layer/pull/3334)
* multi phase planning - [PR #3328](https://github.com/FoundationDB/fdb-record-layer/pull/3328)
<h4> Bug Fixes </h4>

* add minimize to RecordQueryPlan - [PR #3356](https://github.com/FoundationDB/fdb-record-layer/pull/3356)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* ParameterizedTest utilities - [PR #3336](https://github.com/FoundationDB/fdb-record-layer/pull/3336)
* Remove 4.2.7.0 release notes as build was never published - [PR #3345](https://github.com/FoundationDB/fdb-record-layer/pull/3345)

</details>


**[Full Changelog (4.2.8.0...4.3.1.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.2.8.0...4.3.1.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`, ✅`4.2.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/15223203009)



{#release-4-2}

## 4.2

{#release-4-2-8-0}

### 4.2.8.0

<h4> Breaking Changes </h4>

* Remove deprecated IndexingByRecords module - [PR #3312](https://github.com/FoundationDB/fdb-record-layer/pull/3312)
<h4> New Features </h4>

* Add support for record validation - [PR #3314](https://github.com/FoundationDB/fdb-record-layer/pull/3314)
* Transition FormatVersion from constants to an enum - [PR #3304](https://github.com/FoundationDB/fdb-record-layer/pull/3304)
* Prepare the Cascades planner for multi-stage planning by enabling property computation on arbitrary expressions - [PR #3321](https://github.com/FoundationDB/fdb-record-layer/pull/3321)
* Extra cleanup for the index scrubbing code - [PR #3317](https://github.com/FoundationDB/fdb-record-layer/pull/3317)
<h4> Bug Fixes </h4>

* query uses grouping index with Is_Null predicate  - [PR #3327](https://github.com/FoundationDB/fdb-record-layer/pull/3327)
* fix for pull up of null-on-empty bug - [PR #3323](https://github.com/FoundationDB/fdb-record-layer/pull/3323)
* Fix potential NPE due to exception not having an underlying message - [PR #3302](https://github.com/FoundationDB/fdb-record-layer/pull/3302)
* Prevent setting the format version to an unsupported version - [PR #3309](https://github.com/FoundationDB/fdb-record-layer/pull/3309)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Remove jfrog from repository list - [PR #3339](https://github.com/FoundationDB/fdb-record-layer/pull/3339)
* Fix broken gradle task: testShadowJar - [PR #3320](https://github.com/FoundationDB/fdb-record-layer/pull/3320)
* Upgrade to gradle 8 - [PR #3316](https://github.com/FoundationDB/fdb-record-layer/pull/3316)
* Remove jfrog from repository list - [PR #3339](https://github.com/FoundationDB/fdb-record-layer/pull/3339)

</details>


**[Full Changelog (4.2.6.0...4.2.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.2.6.0...4.2.8.0)**


<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.1.6.0`, ❌`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`, ✅`4.2.6.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/14880158619)



{#release-4-2-6-0}

### 4.2.6.0

<h4> Breaking Changes </h4>

* Streaming aggregate cursor now requires 4.1.9.0 or later for continuation deserialization - [PR #3246](https://github.com/FoundationDB/fdb-record-layer/pull/3246)
* Make INDEX_SCRUBBED_INDEX_RANGES unique + more - [PR #3306](https://github.com/FoundationDB/fdb-record-layer/pull/3306)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fix getMixedModeVersion() to match display name - [PR #3310](https://github.com/FoundationDB/fdb-record-layer/pull/3310)
* Fix connection name in Multiserver configs in YAML-tests - [PR #3301](https://github.com/FoundationDB/fdb-record-layer/pull/3301)

</details>


**[Full Changelog (4.2.5.0...4.2.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.2.5.0...4.2.6.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.1.5.0`, ❌`4.1.6.0`, ❌`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`, ✅`4.2.5.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/14498535409)



{#release-4-2-5-0}

### 4.2.5.0

<h4> Breaking Changes </h4>

* Rollback UUID support in SQL Layer - [PR #3293](https://github.com/FoundationDB/fdb-record-layer/pull/3293)
* Synthetic record orphan policy - [PR #3271](https://github.com/FoundationDB/fdb-record-layer/pull/3271)
<h4> New Features </h4>

* Index scrubbing should support range id & range reset - [PR #3298](https://github.com/FoundationDB/fdb-record-layer/pull/3298)
* Support SQL Table Valued Functions - [PR #3280](https://github.com/FoundationDB/fdb-record-layer/pull/3280)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* When downloading old servers, only cache latest version for 10 minutes - [PR #3284](https://github.com/FoundationDB/fdb-record-layer/pull/3284)
* Updating release notes for 4.2.2.1 - [PR #3294](https://github.com/FoundationDB/fdb-record-layer/pull/3294)

</details>


**[Full Changelog (4.2.4.0...4.2.5.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.2.4.0...4.2.5.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.2.1`, ❌`4.2.3.0`, ❌`4.2.4.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/14470024338)



{#release-4-2-4-0}

### 4.2.4.0

<h4> Bug Fixes </h4>

* Fix wasNull state across toString() calls in RowStruct - [PR #3276](https://github.com/FoundationDB/fdb-record-layer/pull/3276)
<h4> Dependency Updates </h4>

* Downgrade protobuf version back to 3.25.5 and grpc common proto to 2.37.0 - [PR #3287](https://github.com/FoundationDB/fdb-record-layer/pull/3287)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Decrease the number of builds compared during mixed mode to the most recent 10 - [PR #3289](https://github.com/FoundationDB/fdb-record-layer/pull/3289)
* Added workflow for creating branches for patch releases - [PR #3192](https://github.com/FoundationDB/fdb-record-layer/pull/3192)
* Rework SqlLineTest so that it actually interacts with the database - [PR #3273](https://github.com/FoundationDB/fdb-record-layer/pull/3273)
* Fix warning from sphinxDocs about missing _static directory. - [PR #3283](https://github.com/FoundationDB/fdb-record-layer/pull/3283)
* Remove get_old_version step from release build - [PR #3277](https://github.com/FoundationDB/fdb-record-layer/pull/3277)
* Remove a bunch of blank lines in unsupported methods - [PR #3267](https://github.com/FoundationDB/fdb-record-layer/pull/3267)

</details>


**[Full Changelog (4.2.3.0...4.2.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.2.3.0...4.2.4.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.0.574.0`, ❌`4.0.575.0`, ❌`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/14230097202)



{#release-4-2-3-0}

### 4.2.3.0

<h4> New Features </h4>

* Add support for UUID as primitive type in SQL - [PR #3198](https://github.com/FoundationDB/fdb-record-layer/pull/3198)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Fix release note since 4.2.1.0 release did not get published to maven central - [PR #3279](https://github.com/FoundationDB/fdb-record-layer/pull/3279)
* Remove more @ExcludeFromJacocoGeneratedReport - [PR #3278](https://github.com/FoundationDB/fdb-record-layer/pull/3278)

</details>


**[Full Changelog (4.2.2.0...4.2.3.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.2.2.0...4.2.3.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.0.559.1`, ❌`4.0.559.2`, ❌`4.0.559.3`, ❌`4.0.559.4`, ❌`4.0.559.6`, ❌`4.0.561.0`, ❌`4.0.562.0`, ❌`4.0.564.0`, ❌`4.0.565.0`, ❌`4.0.566.0`, ❌`4.0.567.0`, ❌`4.0.568.0`, ❌`4.0.569.0`, ❌`4.0.570.0`, ❌`4.0.571.0`, ❌`4.0.572.0`, ❌`4.0.573.0`, ❌`4.0.574.0`, ❌`4.0.575.0`, ❌`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/14134843186)

{#release-4-2-2-1}

### 4.2.2.1

<h4> Dependency Updates </h4>

* Downgrade protobuf version back to 3.25.5 and grpc common proto to 2.37.0  - [PR #3288](https://github.com/FoundationDB/fdb-record-layer/pull/3288)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Decrease the number of builds compared during mixed mode to the most recent 10 - [PR #3290](https://github.com/FoundationDB/fdb-record-layer/pull/3290)

</details>


**[Full Changelog (4.2.2.0...4.2.2.1)](https://github.com/FoundationDB/fdb-record-layer/compare/4.2.2.0...4.2.2.1)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.0.574.0`, ❌`4.0.575.0`, ❌`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`, ✅`4.2.2.0`, ✅`4.2.3.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/14239522793)




{#release-4-2-2-0}

### 4.2.2.0

<h4> Breaking Changes </h4>

* Lucene: AnalyzerChooser no longer takes the text when choosing an analyzer - [PR #2994](https://github.com/FoundationDB/fdb-record-layer/pull/2994)
* Remove deprecated DatabaseTemplate - [PR #3270](https://github.com/FoundationDB/fdb-record-layer/pull/3270)
* Queries using versions now use a serialization that requires 4.1 - [PR #3245](https://github.com/FoundationDB/fdb-record-layer/pull/3245)
<h4> New Features </h4>

* Support defining UDFs in `RecordMetaData` - [PR #2995](https://github.com/FoundationDB/fdb-record-layer/pull/2995)
<h4> Bug Fixes </h4>

* Change some error messages to format with Locale.ROOT - [PR #3255](https://github.com/FoundationDB/fdb-record-layer/pull/3255)
<h4> Dependency Updates </h4>

* Update protobuf dependency to 4.30.1 and grpc-commonProtos dependency to 2.54.1 - [PR #3258](https://github.com/FoundationDB/fdb-record-layer/pull/3258)

<details>
<summary>

<h4> Build/Test/Documentation/Style Improvements (click to expand) </h4>

</summary>

* Have create_release_notes.py get the old version from ReleaseNotes.md - [PR #3275](https://github.com/FoundationDB/fdb-record-layer/pull/3275)
* Add cleanup to list of potential labels for PRs - [PR #3268](https://github.com/FoundationDB/fdb-record-layer/pull/3268)
* Remove a bunch of references to @ExcludeFromJacocoGeneratedReport - [PR #3269](https://github.com/FoundationDB/fdb-record-layer/pull/3269)
* Allow having YamlTestExtension include method name in test names - [PR #3253](https://github.com/FoundationDB/fdb-record-layer/pull/3253)
* Prepare for upgrade to Protobuf 4 by removing deprecated or removed calls - [PR #3260](https://github.com/FoundationDB/fdb-record-layer/pull/3260)
* Remove Artifactory publishing logic from gradle build - [PR #3256](https://github.com/FoundationDB/fdb-record-layer/pull/3256)
* Remove unused build files - [PR #3257](https://github.com/FoundationDB/fdb-record-layer/pull/3257)
* Allow specifying a custom cluster file to FRL and YamlTestExtension  - [PR #3251](https://github.com/FoundationDB/fdb-record-layer/pull/3251)
* Remove -Xverify:none from build - [PR #3244](https://github.com/FoundationDB/fdb-record-layer/pull/3244)
* Add missing explicit dependencies for gradle tasks - [PR #3250](https://github.com/FoundationDB/fdb-record-layer/pull/3250)
* SchemaTemplateSerDeTests: Replace ibm's Pair with our NonnullPair - [PR #3248](https://github.com/FoundationDB/fdb-record-layer/pull/3248)

</details>

**[Full Changelog (4.1.10.0...4.2.2.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.1.10.0...4.2.2.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.0.559.1`, ❌`4.0.559.2`, ❌`4.0.559.3`, ❌`4.0.559.4`, ❌`4.0.559.6`, ❌`4.0.561.0`, ❌`4.0.562.0`, ❌`4.0.564.0`, ❌`4.0.565.0`, ❌`4.0.566.0`, ❌`4.0.567.0`, ❌`4.0.568.0`, ❌`4.0.569.0`, ❌`4.0.570.0`, ❌`4.0.571.0`, ❌`4.0.572.0`, ❌`4.0.573.0`, ❌`4.0.574.0`, ❌`4.0.575.0`, ❌`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`, ✅`4.1.9.0`, ✅`4.1.10.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/14116508725)


{#release-4-1}

## 4.1

<h3> Features </h3>

Builds and releases have been moved to a new CI system. This includes the resumption of publishing artifacts to the Maven Central repository and now also to GitHub packages. This should mostly be transparent to users, other than that they can remove the reference to our Artifactory repository from their build in favor of one of the new publishing locations.

<h3> Update Compatibility </h3>

Users performing online updates are encouraged to update from [4.0.559.4](#405594). The continuations of some queries have changed in ways that may break if continued on other 4.0 builds. See: [Issue #3093](https://github.com/FoundationDB/fdb-record-layer/issues/3093), [PR #3092](https://github.com/FoundationDB/fdb-record-layer/pull/3092) fixing the issue, and [PR #3108](https://github.com/FoundationDB/fdb-record-layer/issues/3108) preparing 4.0.559.4 to accept newer continuations.

{#release-4-1-10-0}

### 4.1.10.0

<h4> Bug Fixes </h4>

* Do not drop AllTime leaderboard if deleteBefore is Long.Max_VALUE - [PR #3241](https://github.com/FoundationDB/fdb-record-layer/pull/3241)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Add illegal version tests to SupportedVersionTest - [PR #3239](https://github.com/FoundationDB/fdb-record-layer/pull/3239)
* Add --warning-mode all to all our builds - [PR #3243](https://github.com/FoundationDB/fdb-record-layer/pull/3243)
* Run Mixed Mode Tests during the release parallel to the other tests - [PR #3233](https://github.com/FoundationDB/fdb-record-layer/pull/3233)
* Change documentation link in readme to point to github pages - [PR #3236](https://github.com/FoundationDB/fdb-record-layer/pull/3236)
* Fix gradle warnings in prb - [PR #3225](https://github.com/FoundationDB/fdb-record-layer/pull/3225)
* Fix path to FDB logo in README.md - [PR #3235](https://github.com/FoundationDB/fdb-record-layer/pull/3235)

</details>


**[Full Changelog (4.1.9.0...4.1.10.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.1.9.0...4.1.10.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.0.559.1`, ❌`4.0.559.2`, ❌`4.0.559.3`, ✅`4.0.559.4`, ✅`4.0.559.6`, ❌`4.0.561.0`, ❌`4.0.562.0`, ❌`4.0.564.0`, ❌`4.0.565.0`, ❌`4.0.566.0`, ❌`4.0.567.0`, ❌`4.0.568.0`, ❌`4.0.569.0`, ❌`4.0.570.0`, ❌`4.0.571.0`, ❌`4.0.572.0`, ❌`4.0.573.0`, ❌`4.0.574.0`, ❌`4.0.575.0`, ❌`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`, ✅`4.1.9.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/13861613630)



{#release-4-1-9-0}

### 4.1.9.0

<h4> New Features </h4>

* Introduce a new `Option` to set `asyncToSync` timeout. - [PR #3205](https://github.com/FoundationDB/fdb-record-layer/pull/3205)
* `RecordQueryPlanComplexityException` now includes only a shortened plan string as a log message key - [PR #3168](https://github.com/FoundationDB/fdb-record-layer/pull/3168)
<h4> Bug Fixes </h4>

* Fix deserialization of continuations for queries that contain LIKE - [PR #3207](https://github.com/FoundationDB/fdb-record-layer/pull/3207)
* `EXISTS` queries now honor continuation from previous runs to avoid infinite loops - [PR #3221](https://github.com/FoundationDB/fdb-record-layer/pull/3221)
* `RecordQueryExplodePlan` plan adheres to `skip` and `limit` requirements - [PR #3230](https://github.com/FoundationDB/fdb-record-layer/pull/3230)
* Prevent caching `INSERT` statements - [PR #3212](https://github.com/FoundationDB/fdb-record-layer/pull/3212)
* Fix unstable hash for NULL literal - [PR #3222](https://github.com/FoundationDB/fdb-record-layer/pull/3222)
* Fix continuation deserialization errors by deserializing streaming aggregate plans in the correct order - [PR #3215](https://github.com/FoundationDB/fdb-record-layer/pull/3215)
* Serialize missing field `createDefaultIfEmpty` into streaming aggregate plan continuations - [PR #3211](https://github.com/FoundationDB/fdb-record-layer/pull/3211)
* Fix instability in the query planner - [PR #3185](https://github.com/FoundationDB/fdb-record-layer/pull/3185)
* Adjust serialization of `VersionValue` to make continuations compatible with versions older than 4.0.564.0 - [PR #3179](https://github.com/FoundationDB/fdb-record-layer/pull/3179)
* Fixes off-by-one error that could result in streaming aggregate plans returning incorrect results when resumed from a continuation - [PR #3112](https://github.com/FoundationDB/fdb-record-layer/pull/3112)
<h4> Dependency Updates </h4>

* Upgrade protobuf plugin from 0.8.19 to 0.9.4 - [PR #3101](https://github.com/FoundationDB/fdb-record-layer/pull/3101)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Enable force continuations mode on all `YamlIntegrationTest`s - [PR #3228](https://github.com/FoundationDB/fdb-record-layer/pull/3228)
* Write PMD output to consoleOutput during build - [PR #3223](https://github.com/FoundationDB/fdb-record-layer/pull/3223)
* Create a yaml test config that runs two servers with the same version - [PR #3217](https://github.com/FoundationDB/fdb-record-layer/pull/3217)
* Test concurrent indexing sessions without sync lock - [PR #3200](https://github.com/FoundationDB/fdb-record-layer/pull/3200)
* Yaml tests: Only allow forced continuations on SELECT queries - [PR #3201](https://github.com/FoundationDB/fdb-record-layer/pull/3201)
* Adds commands to the YAML framework to assert on changing query behavior - [PR #3188](https://github.com/FoundationDB/fdb-record-layer/pull/3188)
* Run nightly variations of yaml-tests in nightly workflow - [PR #3202](https://github.com/FoundationDB/fdb-record-layer/pull/3202)
* Run the PR label check whenever the HEAD commit changes to ensure it is applied to the final commit of each PR - [PR #3195](https://github.com/FoundationDB/fdb-record-layer/pull/3195)
* Change netty logs to INFO when running tests - [PR #3196](https://github.com/FoundationDB/fdb-record-layer/pull/3196)
* Make prepared.yamsql run against 4.0.559.6 as the earliest - [PR #3187](https://github.com/FoundationDB/fdb-record-layer/pull/3187)
* Add protection against test running into an infinite loop - [PR #3186](https://github.com/FoundationDB/fdb-record-layer/pull/3186)
* Add version information to yaml test exceptions - [PR #3189](https://github.com/FoundationDB/fdb-record-layer/pull/3189)
* Generate release notes automatically from pull requests - [PR #3174](https://github.com/FoundationDB/fdb-record-layer/pull/3174)
* Fix link to documentation in README - [PR #3184](https://github.com/FoundationDB/fdb-record-layer/pull/3184)
* Yaml tests: Add protection against infinite continuation loops - [PR #3182](https://github.com/FoundationDB/fdb-record-layer/pull/3182)
* Enable a few tests where the force continuation option does not fail anymore - [PR #3176](https://github.com/FoundationDB/fdb-record-layer/pull/3176)
* Improve multi-server connection testing - [PR #3170](https://github.com/FoundationDB/fdb-record-layer/pull/3170)
* Enforce all PRs are labeled for Release Note generation - [PR #3181](https://github.com/FoundationDB/fdb-record-layer/pull/3181)
* Cache FDB packages during the build and avoid checking them in - [PR #3164](https://github.com/FoundationDB/fdb-record-layer/pull/3164)
* Switch documentation site to sphinx-based solution - [PR #3078](https://github.com/FoundationDB/fdb-record-layer/pull/3078)

</details>


**[Full Changelog (4.1.8.0...4.1.9.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.1.8.0...4.1.9.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.0.559.1`, ❌`4.0.559.2`, ❌`4.0.559.3`, ✅`4.0.559.4`, ✅`4.0.559.6`, ❌`4.0.561.0`, ❌`4.0.562.0`, ❌`4.0.564.0`, ❌`4.0.565.0`, ❌`4.0.566.0`, ❌`4.0.567.0`, ❌`4.0.568.0`, ❌`4.0.569.0`, ❌`4.0.570.0`, ❌`4.0.571.0`, ❌`4.0.572.0`, ❌`4.0.573.0`, ❌`4.0.574.0`, ❌`4.0.575.0`, ❌`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/13729472581)


{#release-4-1-8-0}

### 4.1.8.0

<h4> New Features </h4>

* FRL respects PLAN_CACHE_*_MAX_ENTRIES - [PR #3156](https://github.com/FoundationDB/fdb-record-layer/pull/3156)
<h4> Bug Fixes </h4>

* Use `Locale.ROOT` in `String.format`, fixing messages if JVM has non-US default locale - [PR #3117](https://github.com/FoundationDB/fdb-record-layer/pull/3117)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Run mixed mode tests in a workflow, and publish results to release notes - [PR #3166](https://github.com/FoundationDB/fdb-record-layer/pull/3166)
* Add support for running YAML tests against a server built from local branch - [PR #3161](https://github.com/FoundationDB/fdb-record-layer/pull/3161)
* Kill abandoned external servers started during Yaml Tests - [PR #3152](https://github.com/FoundationDB/fdb-record-layer/pull/3152)
* Commit automatic updates from 4.1.6.0 - [PR #3163](https://github.com/FoundationDB/fdb-record-layer/pull/3163)
* Fix typo in action output reference - [PR #3165](https://github.com/FoundationDB/fdb-record-layer/pull/3165)
* Do not try to add coverage comment in pull request itself - [PR #3162](https://github.com/FoundationDB/fdb-record-layer/pull/3162)
* Restrict repository of nightly workflow, to avoid running it on forks - [PR #3160](https://github.com/FoundationDB/fdb-record-layer/pull/3160)

</details>


**[Full Changelog (4.1.6.0...4.1.8.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.1.6.0...4.1.8.0)**

<h4> Mixed Mode Test Results </h4>

Mixed mode testing run against the following previous versions:

❌`4.0.559.1`, ✅`4.0.559.2`, ❌`4.0.559.3`, ❌`4.0.559.4`, ❌`4.0.559.6`, ❌`4.0.561.0`, ❌`4.0.562.0`, ✅`4.0.564.0`, ✅`4.0.565.0`, ✅`4.0.566.0`, ✅`4.0.567.0`, ✅`4.0.568.0`, ✅`4.0.569.0`, ✅`4.0.570.0`, ✅`4.0.571.0`, ✅`4.0.572.0`, ✅`4.0.573.0`, ✅`4.0.574.0`, ✅`4.0.575.0`, ✅`4.1.4.0`, ✅`4.1.5.0`, ✅`4.1.6.0`, ✅`4.1.8.0`

[See full test run](https://github.com/FoundationDB/fdb-record-layer/actions/runs/13411580367)

{#release-4-1-6-0}

### 4.1.6.0

<h4> New Features </h4>

* Add support for prepared statements in JDBC - [PR #3116](https://github.com/FoundationDB/fdb-record-layer/pull/3116)
* Automatically publish to maven central - [PR #3144](https://github.com/FoundationDB/fdb-record-layer/pull/3144)
* Allow scrubbing of indexes in READABLE_UNIQUE_PENDING state - [PR #3137](https://github.com/FoundationDB/fdb-record-layer/pull/3137)
* Support Lucene index scrubbing of missing entries - [PR #3009](https://github.com/FoundationDB/fdb-record-layer/pull/3009)
* Add enum column support to relational server - [PR #3074](https://github.com/FoundationDB/fdb-record-layer/pull/3074)
* Add validation to Insert statement parsing to match the column names with supplied values - [PR #3070](https://github.com/FoundationDB/fdb-record-layer/pull/3070)
<h4> Bug Fixes </h4>

* Plan Hash Instability in recursive union query - [PR #3142](https://github.com/FoundationDB/fdb-record-layer/pull/3142)
<h4> Dependency Updates </h4>

* Update grpc-commonProtos, assertj, and junit dependencies - [PR #3115](https://github.com/FoundationDB/fdb-record-layer/pull/3115)
* Bump spotbugs gradle plugin from 4.6.1 to 6.1.3 - [PR #3104](https://github.com/FoundationDB/fdb-record-layer/pull/3104)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Commit automatic updates from 4.1.6.0 - [PR #3163](https://github.com/FoundationDB/fdb-record-layer/pull/3163)
* Fix signing configuration location - [PR #3159](https://github.com/FoundationDB/fdb-record-layer/pull/3159)
* Another try at getting pull-request number through from a forked PR - [PR #3158](https://github.com/FoundationDB/fdb-record-layer/pull/3158)
* Don't include empty :destructiveTest in Test Summary - [PR #3148](https://github.com/FoundationDB/fdb-record-layer/pull/3148)
* Publish a consolidated JaCoCo report from multiple subprojects and split test jobs - [PR #3147](https://github.com/FoundationDB/fdb-record-layer/pull/3147)
* Support multiple server versions in multi-version tests - [PR #3138](https://github.com/FoundationDB/fdb-record-layer/pull/3138)
* Bump supported_version in recursive cte tests due to plan hash change - [PR #3143](https://github.com/FoundationDB/fdb-record-layer/pull/3143)
* Initial attempt at automatic GitHub release notes - [PR #3136](https://github.com/FoundationDB/fdb-record-layer/pull/3136)
* Change context options to a type-safe option with generics - [PR #3132](https://github.com/FoundationDB/fdb-record-layer/pull/3132)
* Remove caching settings when downloading old server - [PR #3141](https://github.com/FoundationDB/fdb-record-layer/pull/3141)
* Remove test-summary action from the nightly workflow - [PR #3140](https://github.com/FoundationDB/fdb-record-layer/pull/3140)
* Split out the PR coverage commenting workflow so that it can run in the target (default) branch context. - [PR #3120](https://github.com/FoundationDB/fdb-record-layer/pull/3120)
* Split PRB into three jobs that can run in parallel - [PR #3122](https://github.com/FoundationDB/fdb-record-layer/pull/3122)
* Use fixed SHA for create-pull-request action - [PR #3127](https://github.com/FoundationDB/fdb-record-layer/pull/3127)
* Replace test-summary action with custom action code - [PR #3119](https://github.com/FoundationDB/fdb-record-layer/pull/3119)
* Fix rendering of plans so they display properly when calling `show` during tests and investigations - [PR #3134](https://github.com/FoundationDB/fdb-record-layer/pull/3134)

</details>


**[Full Changelog (4.1.4.0...4.1.6.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.1.4.0...4.1.6.0)**

<!-- MIXED_MODE_RESULTS 4.1.6.0 PLACEHOLDER -->


{#release-4-1-4-0}

### 4.1.4.0

<h4> New Features </h4>

* Plan generator now uses Cascades's `FunctionCatalog` - [PR #3061](https://github.com/FoundationDB/fdb-record-layer/pull/3061)
<h4> Bug Fixes </h4>

* Exclude transitive maven information in shaded jar - [PR #3129](https://github.com/FoundationDB/fdb-record-layer/pull/3129)
* Fix the publication of `fdb-record-layer-core-shaded` jars so that only the correct artifacts get uploaded - [PR #3125](https://github.com/FoundationDB/fdb-record-layer/pull/3125)
* Set skip and limit for the recursive union cursor correctly - [PR #3111](https://github.com/FoundationDB/fdb-record-layer/pull/3111)
* Fix infinite continuations when NULL_ON_EMPTY is in the plan - [PR #3092](https://github.com/FoundationDB/fdb-record-layer/pull/3092)
<h4> Dependency Updates </h4>

* Upgrade the versions gradle plugin from 0.38.0 to 0.52.0 - [PR #3106](https://github.com/FoundationDB/fdb-record-layer/pull/3106)
* Upgrade de.undercouch.download gradle plugin from 4.1.1 to 5.6.0 - [PR #3088](https://github.com/FoundationDB/fdb-record-layer/pull/3088)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Make build/update_release_notes.bash executable - [PR #3131](https://github.com/FoundationDB/fdb-record-layer/pull/3131)
* Address more comments related to metrics pr - [PR #3126](https://github.com/FoundationDB/fdb-record-layer/pull/3126)
* Address previous comments in metrics in explain - [PR #3124](https://github.com/FoundationDB/fdb-record-layer/pull/3124)
* Use deploy key to allow release build to write back to repo - [PR #3123](https://github.com/FoundationDB/fdb-record-layer/pull/3123)
* Assert on planner metrics when running queries in YAML tests - [PR #3085](https://github.com/FoundationDB/fdb-record-layer/pull/3085)
* Increment version in gradle.properties automatically - [PR #3082](https://github.com/FoundationDB/fdb-record-layer/pull/3082)
* Fixes for Gradle tasks for Antlr - [PR #3079](https://github.com/FoundationDB/fdb-record-layer/pull/3079)
* Rework YamlIntegrationTests to not use inheritance - [PR #3083](https://github.com/FoundationDB/fdb-record-layer/pull/3083)
* Don't rerun PRBs on edit, just when the commits change - [PR #3110](https://github.com/FoundationDB/fdb-record-layer/pull/3110)
* Yaml test option to force continuations - [PR #3075](https://github.com/FoundationDB/fdb-record-layer/pull/3075)
* Remove the sonarqube plugin from our gradle plugins - [PR #3103](https://github.com/FoundationDB/fdb-record-layer/pull/3103)

</details>


**[Full Changelog (4.0.575.0...4.1.4.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.575.0...4.1.4.0)**

<!-- MIXED_MODE_RESULTS 4.1.4.0 PLACEHOLDER -->


{#release-4-0}

## 4.0

<h3> Features </h3>

Several "FDB relational" sub-projects have been added which present a new relational front-end for accessing the database via JDBC. This also includes query support via a SQL dialect that leverages the pre-existing Cascades planner. The APIs associated with the relational layer are currently not fully formed, and their adoption is currently discouraged. Existing record stores should be compatible with the new system, with some limitations, and so existing users should generally wait until the API is more stable to transition their databases over to the new system. For now, the `TransactionBoundDatabase` API allows the user to access existing record stores via the new JDBC-based API if they want to try the new query engine.

<h3> Breaking Changes </h3>

Our API stability annotations have been updated to reflect greater API instability. We have degraded existing `STABLE` and `MAINTAINED` APIs to `UNSTABLE`, and the `MAINTAINED` classification has been removed from the project. The new relational sub-projects' APIs are all `EXPERIMENTAL` (or `INTERNAL`). These APIs are expected to evolve in the future as more functionality is moved to the relational APIs. The API annotation class was moved to its own module, to avoid having the new sub-projects depend on the FDB java bindings.

{#release-4-0-575-0}

### 4.0.575.0

<h4> Breaking Changes </h4>

* Only allow continuation to be returned after a result set has been exhausted - [PR #3038](https://github.com/FoundationDB/fdb-record-layer/pull/3038)
<h4> Dependency Updates </h4>

* Upgrade git-version plugin to the latest version: 3.1.0 - [PR #3089](https://github.com/FoundationDB/fdb-record-layer/pull/3089)
* Upgrade jmh plugin to latest version: 0.7.2 - [PR #3090](https://github.com/FoundationDB/fdb-record-layer/pull/3090)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Use git diff instead of git status to determine if there are changes to yamsql files during release - [PR #3091](https://github.com/FoundationDB/fdb-record-layer/pull/3091)
* Implement global (within factory) state for alternating connections - [PR #3081](https://github.com/FoundationDB/fdb-record-layer/pull/3081)
* Remove fancy checking of status when committing yamsql updates - [PR #3087](https://github.com/FoundationDB/fdb-record-layer/pull/3087)
* In commit_yamsql_updates, switch away from text parameter - [PR #3086](https://github.com/FoundationDB/fdb-record-layer/pull/3086)
* In commit_yamsql_updates, switch from using capture_output to stdout=subprocess.PIPE - [PR #3084](https://github.com/FoundationDB/fdb-record-layer/pull/3084)
* Add support to LuceneIndexTestDataModel for saving old records, updating synthetic records and sampling `recordsUnderTest`; remove the `start` parameter - [PR #3076](https://github.com/FoundationDB/fdb-record-layer/pull/3076)
* Require FileOptions to be first block of yamsql - [PR #3046](https://github.com/FoundationDB/fdb-record-layer/pull/3046)
* Add some GitHub workflow actions to begin CI/CD transition there - [PR #3071](https://github.com/FoundationDB/fdb-record-layer/pull/3071)
* Auto update supported_version in yamsql files - [PR #3066](https://github.com/FoundationDB/fdb-record-layer/pull/3066)

</details>


**[Full Changelog (4.0.567.0...4.0.575.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.567.0...4.0.575.0)**

<!-- MIXED_MODE_RESULTS 4.0.575.0 PLACEHOLDER -->


{#release-4-0-567-0}

### 4.0.567.0

<h4> New Features </h4>

* Make explain return planner metrics as separate column - [PR #3064](https://github.com/FoundationDB/fdb-record-layer/pull/3064)


**[Full Changelog (4.0.566.0...4.0.567.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.566.0...4.0.567.0)**

<!-- MIXED_MODE_RESULTS 4.0.567.0 PLACEHOLDER -->


{#release-4-0-566-0}

### 4.0.566.0

<h4> Bug Fixes </h4>

* Support for Array and Enums in insert statement - [PR #3042](https://github.com/FoundationDB/fdb-record-layer/pull/3042)


**[Full Changelog (4.0.565.0...4.0.566.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.565.0...4.0.566.0)**

<!-- MIXED_MODE_RESULTS 4.0.566.0 PLACEHOLDER -->


{#release-4-0-565-0}

### 4.0.565.0

<h4> New Features </h4>

* Support enums in relational operations - [PR #3012](https://github.com/FoundationDB/fdb-record-layer/pull/3012)
<h4> Bug Fixes </h4>

* Break out a helper class from GenerateVisitor annotation processor - [PR #3060](https://github.com/FoundationDB/fdb-record-layer/pull/3060)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Enable multi version tests - [PR #3047](https://github.com/FoundationDB/fdb-record-layer/pull/3047)
* Skip explain when running in mixed mode - [PR #3055](https://github.com/FoundationDB/fdb-record-layer/pull/3055)
* yamsql: Add supported_version to blocks and queries, and support for actual versions - [PR #3049](https://github.com/FoundationDB/fdb-record-layer/pull/3049)

</details>


**[Full Changelog (4.0.564.0...4.0.565.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.564.0...4.0.565.0)**

<!-- MIXED_MODE_RESULTS 4.0.565.0 PLACEHOLDER -->


{#release-4-0-564-0}

### 4.0.564.0

<h4> New Features </h4>

* Improve aggregate index matching algorithm to match queries with different grouping order - [PR #2943](https://github.com/FoundationDB/fdb-record-layer/pull/2943)


**[Full Changelog (4.0.562.0...4.0.564.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.562.0...4.0.564.0)**

<!-- MIXED_MODE_RESULTS 4.0.564.0 PLACEHOLDER -->


{#release-4-0-562-0}

### 4.0.562.0

<h4> Bug Fixes </h4>

* Merge service descriptor files in fdb-relational-server's shadow-jar - [PR #3053](https://github.com/FoundationDB/fdb-record-layer/pull/3053)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Use `EXECUTE CONTINUATION ?continuation` when continuing in yaml tests - [PR #3051](https://github.com/FoundationDB/fdb-record-layer/pull/3051)
* Add a class for comparing versions of the record layer - [PR #3036](https://github.com/FoundationDB/fdb-record-layer/pull/3036)
* Enable load schema in JDBC tests - [PR #3033](https://github.com/FoundationDB/fdb-record-layer/pull/3033)
* Ability to prevent yamsql tests from running against old versions - [PR #3031](https://github.com/FoundationDB/fdb-record-layer/pull/3031)

</details>


**[Full Changelog (4.0.561.0...4.0.562.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.561.0...4.0.562.0)**

<!-- MIXED_MODE_RESULTS 4.0.562.0 PLACEHOLDER -->


{#release-4-0-561-0}

### 4.0.561.0

<h4> New Features </h4>

* Add support for continuations to the relational server - [PR #3030](https://github.com/FoundationDB/fdb-record-layer/pull/3030)
* Introduce SQL support to Recursive CTEs - [PR #3035](https://github.com/FoundationDB/fdb-record-layer/pull/3035)
* Align aggregate query behaviour on empty tables more towards SQL standard - [PR #3029](https://github.com/FoundationDB/fdb-record-layer/pull/3029)
<h4> Dependency Updates </h4>

* Bump black from 22.10.0 to 24.3.0 in /scripts - [PR #3024](https://github.com/FoundationDB/fdb-record-layer/pull/3024)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Use example.com domain for email addresses in tests - [PR #3023](https://github.com/FoundationDB/fdb-record-layer/pull/3023)
* Change yaml-tests to download latest released server - [PR #3032](https://github.com/FoundationDB/fdb-record-layer/pull/3032)
* Update gradle dependency management to use a version platform - [PR #3027](https://github.com/FoundationDB/fdb-record-layer/pull/3027)

</details>


**[Full Changelog (4.0.559.0...4.0.561.0)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.559.0...4.0.561.0)**

<!-- MIXED_MODE_RESULTS 4.0.561.0 PLACEHOLDER -->


{#release-4-0-559-6}

### 4.0.559.6

<h4> New Features </h4>

* Backport prepared statement changes to the patch release - [PR #3157](https://github.com/FoundationDB/fdb-record-layer/pull/3157)


**[Full Changelog (4.0.559.4...4.0.559.6)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.559.4...4.0.559.6)**

<!-- MIXED_MODE_RESULTS 4.0.559.6 PLACEHOLDER -->


{#release-4-0-559-4}

### 4.0.559.4

<h4> Bug Fixes </h4>

* Prepare for up-level DEFAULTS_ON_EMPTY changes - [PR #3108](https://github.com/FoundationDB/fdb-record-layer/pull/3108)

<details>
<summary>

<h4> Build/Test/Documentation Improvements (click to expand) </h4>

</summary>

* Backport PRB workflow to 4.0.559 branch - [PR #3109](https://github.com/FoundationDB/fdb-record-layer/pull/3109)

</details>


**[Full Changelog (4.0.559.3...4.0.559.4)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.559.3...4.0.559.4)**

<!-- MIXED_MODE_RESULTS 4.0.559.4 PLACEHOLDER -->


{#release-4-0-559-3}

### 4.0.559.3

<h4> Bug Fixes </h4>

* Break out a helper class from GenerateVisitor annotation processor (backport PR #3060) - [PR #3062](https://github.com/FoundationDB/fdb-record-layer/pull/3062)


**[Full Changelog (4.0.559.1...4.0.559.3)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.559.1...4.0.559.3)**

<!-- MIXED_MODE_RESULTS 4.0.559.3 PLACEHOLDER -->


{#release-4-0-559-1}

### 4.0.559.1

<h4> New Features </h4>

* 4.0.559 release branch and backport PRs #3030, #3033 and #3053 - [PR #3058](https://github.com/FoundationDB/fdb-record-layer/pull/3058)
  * This includes 3 initial changes for the start of the 4.0.559 branch:
    * Backport of: Add support for continuations to the relational server - [PR #3030](https://github.com/FoundationDB/fdb-record-layer/pull/3030)
    * Backport of: Enable load schema in JDBC tests - [PR #3033](https://github.com/FoundationDB/fdb-record-layer/pull/3033)
    * Backport of: Merge service descriptor files in fdb-relational-server's shadow-jar - [PR #3053](https://github.com/FoundationDB/fdb-record-layer/pull/3053)


**[Full Changelog (4.0.559.0...4.0.559.1)](https://github.com/FoundationDB/fdb-record-layer/compare/4.0.559.0...4.0.559.1)**

<!-- MIXED_MODE_RESULTS 4.0.559.1 PLACEHOLDER -->


{#release-4-0-559-0}

### 4.0.559.0

* **Feature** Add tests for Lucene "all-match" scan [(Issue #2991)](https://github.com/FoundationDB/fdb-record-layer/issues/2991)
* **Feature** Associate index scrubbing with index maintainers [(Issue #2984)](https://github.com/FoundationDB/fdb-record-layer/issues/2984)

{#release-3-5}

## 3.5

<h3> Breaking Changes </h3>

The Apache Commons library has been removed as a dependency. There were a few locations where the `Pair` class from that library was exposed via the API. This has necessitated making API incompatible changes. These have mostly been replaced by classes defined in the repository, or with other JDK classes. 


{#release-3-5-556-0}

### 3.5.556.0

* **Bug fix** Removes NPE in time-window leaderboard index that could occur if a rank was not in a leaderboard [(Issue #2986)](https://github.com/FoundationDB/fdb-record-layer/issues/2986)

{#release-3-5-555-0}

### 3.5.555.0

* **Feature** Logs for unclosed contexts contain improved information [(Issue #2982)](https://github.com/FoundationDB/fdb-record-layer/issues/2982)
* **Breaking change** Apache commons has been removed as a depencency, which required updating several APIs that exposed Apache commons data types [(Issue #2484)](https://github.com/FoundationDB/fdb-record-layer/issues/2484)

{#release-3-4}

## 3.4

<h3> Breaking Changes </h3>

Support for the Protobuf 2 runtime has been removed as of this version. All artifacts now use Protobuf version 3. Note that the choice of Protobuf runtime version is distinct from the choice of Protobuf message syntax, and that users wishing to retain Protobuf 2 behavior can still achieve the same semantics (including [optional field behavior](Overview.md#indexing-and-querying-of-missing-values-or-null-values)) as long as they specify the syntax on their Protobuf file as `proto2`. Note that the Maven artifacts using Protobuf version 3 used to be suffixed with `-pb3`. Existing Protobuf 3 users must remove that suffix from their dependency declarations (e.g., `fdb-record-layer-core-pb3` should now be `fdb-record-layer-core`).

Starting with version [3.4.455.0](#344550), the semantics of `UnnestedRecordType` were changed in response to [Issue #2512](https://github.com/FoundationDB/fdb-record-layer/issues/2512). It was identified that extraneous synthetic records were being produced when one of the children was empty. This did not match the semantics of `FanOut` expressions, and so the unnesting calculation was changed. This means that any index on an existing `UnnestedRecordType` requires rebuilding to clear out any such entries from older indexes.

{#release-3-4-554-0}

### 3.4.554.0

* `DefaultTextTokenizer` (and `TextTokenizer`s that use it) now uses `Locale.ROOT` for tokenizing instead of the default
locale. This could have an impact if it's being used in an environment with a default locale that is not compatible with
`Locale.ROOT` for this purpose. For example if the default locale is `th`, Thai text may be tokenized differently with
this version. This also means that if you have TEXT indexes using one of these tokenizers, they will need to be rebuilt
with the new code.


* **Bug fix** DefaultTextTokenizer behaved differently depending on system locale [(Issue #2966)](https://github.com/FoundationDB/fdb-record-layer/issues/2966)
* **Bug fix** Sort FieldInfos attributes before serializing, reducing unique FieldInfos [(Issue #2968)](https://github.com/FoundationDB/fdb-record-layer/issues/2968)
* **Feature** Support temporary table planning and execution [(Issue #2962)](https://github.com/FoundationDB/fdb-record-layer/pull/2962)

{#release-3-4-553-0}

### 3.4.553.0

* **Bug fix** Make test not timeout in Nightly build [(Issue #2909)](https://github.com/FoundationDB/fdb-record-layer/issues/2909)
* **Bug fix** Fix concurrency issues with `MapPipelinedCursor.close` [(Issue #548)](https://github.com/FoundationDB/fdb-record-layer/issues/548)
* **Bug fix** Fix concurrency issues with `FlatMapPipelinedCursor.close` [(Issue #2953)](https://github.com/FoundationDB/fdb-record-layer/issues/2953)
* **Feature** Add more lucene exception handling tests [(Issue #2939)](https://github.com/FoundationDB/fdb-record-layer/issues/2939)
* **Feature** Methods interacting with delayed futures can now supply their own `ScheduledExecutorService` [(Issue #2929)](https://github.com/FoundationDB/fdb-record-layer/issues/2929)

{#release-3-4-552-0}

### 3.4.552.0

* **Bug fix** Expand `ForEach` quantifier semantics [(Issue #2930)](https://github.com/FoundationDB/fdb-record-layer/issues/2930)
* **Performance** The old planner can now be configured to avoid generating IN-union plans with IN-sources that are not pushed into the underlying scan [(Issue #2941)](https://github.com/FoundationDB/fdb-record-layer/issues/2941)
* **Breaking change** Planning logic for IN-joins in the old planner means that some plans may change in scenarios where no index is able to be matched to the plan. Only users who have set the maximum number of replans for in-to-join planner configuration parameter to greater than or equal to 0 should be affected [(PR #2942)](https://github.com/FoundationDB/fdb-record-layer/pull/2942)

{#release-3-4-551-0}

### 3.4.551.0

* **Bug fix** Missing subspace provider information added to `FDBRecordStore` logs [(Issue #2936)](https://github.com/FoundationDB/fdb-record-layer/issues/2936)
* **Performance** avoid creating useless/redundant intersections when planning data access [(Issue #2940)](https://github.com/FoundationDB/fdb-record-layer/issues/2940)
* **Feature** Add Lucene lock duration to store timer [(Issue #2951)](https://github.com/FoundationDB/fdb-record-layer/issues/2951)
* **Feature** indexer: Add information to "build index online" log message [(Issue #2946)](https://github.com/FoundationDB/fdb-record-layer/issues/2946)

{#release-3-4-549-0}

### 3.4.549.0

* **Feature** Translate IOException to/from RecordCoreException for Lucene [(Issue #2934)](https://github.com/FoundationDB/fdb-record-layer/issues/2934)

{#release-3-4-548-0}

### 3.4.548.0

* **Feature** asyncToSync without exception mapping for Lucene [(Issue #2926)](https://github.com/FoundationDB/fdb-record-layer/issues/2926)
* **Feature** Allow converting a single/multi target indexing session to mutual one [(Issue #2917)](https://github.com/FoundationDB/fdb-record-layer/issues/2917)

{#release-3-4-547-0}

### 3.4.547.0

* For implementors of `IndexMaintainer`, there is a new method `clearUniquenessViolations` that is used to clear any
  uniqueness violations if the index is not unique. By default this is a no-op, but `StandardIndexMaintainer` clears
  the violations it maintains. This can be utilized to change an index from unique to non-unique without having to
  rebuild, by keeping everything else  about the index the same, including `lastModifiedVersion` and the `subspaceKey`.
  However, this functionality should only be used if you know the the associated `IndexMaintainer` properly implements
  `clearUniquenessViolations`.

* **Bug fix** Scope the IndexUniquenessCommitCheck by subspace [(Issue #2919)](https://github.com/FoundationDB/fdb-record-layer/issues/2919)
* **Feature** Mark READABLE_UNIQUE_PENDING indexes to READABLE if they are not unique [(Issue #1991)](https://github.com/FoundationDB/fdb-record-layer/issues/1991)

{#release-3-4-545-0}

### 3.4.545.0

* **Bug fix** The new `TupleHelpers.prefixLengthOfSize` must catch more errors. [(Issue #2921)](https://github.com/FoundationDB/fdb-record-layer/issues/2921)

{#release-3-4-544-0}

### 3.4.544.0

* **Feature** Feature 1 [(Issue #2904)](https://github.com/FoundationDB/fdb-record-layer/issues/2904)

{#release-3-4-543-0}

### 3.4.543.0


{#release-3-4-542-0}

### 3.4.542.0


{#release-3-4-541-0}

### 3.4.541.0

* **Bug fix** In-union plans should now do a better job of not incorrectly de-duping groups in the presence of repeated fields [(Issue #2901)](https://github.com/FoundationDB/fdb-record-layer/issues/2901)
* **Bug fix** Infinite recursion in `TreeLike#replaceLeavesMaybe` [(Issue #2884)](https://github.com/FoundationDB/fdb-record-layer/issues/2884)

{#release-3-4-540-0}

### 3.4.540.0

* **Bug fix** TransformedRecordSerializer fails to compress when serialized record is very very small. [(Issue #2896)](https://github.com/FoundationDB/fdb-record-layer/issues/2896)

{#release-3-4-539-0}

### 3.4.539.0

* **Bug fix** DimensionsKeyExpression not handled enough by QueryToKeyMatcher [(Issue #2846)](https://github.com/FoundationDB/fdb-record-layer/issues/2846)

{#release-3-4-537-0}

### 3.4.537.0

* **Feature** MultidimensionalIndex update operation is not thread safe [(Issue #2849)](https://github.com/FoundationDB/fdb-record-layer/issues/2849)

{#release-3-4-536-0}

### 3.4.536.0

* **Performance** Add timing breakdown to Repartitioned records log [(Issue #2886)](https://github.com/FoundationDB/fdb-record-layer/issues/2886)

{#release-3-4-533-0}

### 3.4.533.0

* **Bug fix** Remove uncommitted version mutations during `deleteRecordsWhere` to avoid corrupting record stores if there are outstanding record saves when `deleteRecordsWhere` is called  [(Issue #2275)](https://github.com/FoundationDB/fdb-record-layer/issues/2275)
* **Bug fix** ensure that all compensations get planned with their necessary quantifiers [(Issue #2881)](https://github.com/FoundationDB/fdb-record-layer/issues/2881)
* **Performance** Lucene partition balancing: reduce the number of retries [(Issue #2878)](https://github.com/FoundationDB/fdb-record-layer/issues/2878)

{#release-3-4-532-0}

### 3.4.532.0

* **Bug fix** Expose `Tuple`-based `MIN_EVER` and `MAX_EVER` indexes to Cascades [(Issue #2874)](https://github.com/FoundationDB/fdb-record-layer/issues/2874)
* **Bug fix** Log Repartitioned records after writing them [(Issue #2867)](https://github.com/FoundationDB/fdb-record-layer/issues/2867)
* **Bug fix** Lucene merges: false no merges found [(Issue #2864)](https://github.com/FoundationDB/fdb-record-layer/issues/2864)
* **Feature** Deprecate special IndexingByRecords functions [(Issue #2259)](https://github.com/FoundationDB/fdb-record-layer/issues/2259) 

{#release-3-4-531-0}

### 3.4.531.0

* **Bug fix** LazyOpener throws more precise exceptions [(Issue #2852)](https://github.com/FoundationDB/fdb-record-layer/issues/2852)
* **Bug fix** Fix flaky test - testMutualIndexingWeirdBoundaries [(Issue #2854)](https://github.com/FoundationDB/fdb-record-layer/issues/2854)

{#release-3-4-530-0}

### 3.4.530.0

* **Bug fix** Unordered union implementation pre condition is too strict [(Issue #2856)](https://github.com/FoundationDB/fdb-record-layer/issues/2856)

{#release-3-4-529-0}

### 3.4.529.0

* **Bug fix** Lucene exception management [(Issue #2850)](https://github.com/FoundationDB/fdb-record-layer/issues/2850)

{#release-3-4-528-0}

### 3.4.528.0

* **Bug fix** Fix sporadic timeout in test [(Issue #2839)](https://github.com/FoundationDB/fdb-record-layer/issues/2839)
* **Feature** IndexOperation for getting Lucene index metadata [(Issue #2826)](https://github.com/FoundationDB/fdb-record-layer/issues/2826)

{#release-3-4-527-0}

### 3.4.527.0

* **Bug fix** `Value` subsumption should default to semantic equality [(Issue #2825)](https://github.com/FoundationDB/fdb-record-layer/issues/2825)
* **Bug fix** `Value` simplification is not constructing the top-level simplified expression correctly [(Issue #2837)](https://github.com/FoundationDB/fdb-record-layer/issues/2837)
* **Bug fix** Memoization is not behaving correctly in some edge cases [(Issue #2836)](https://github.com/FoundationDB/fdb-record-layer/issues/2836)

{#release-3-4-526-0}

### 3.4.526.0

* **Bug fix** Fail fast when Batch GRV rate limit exceeded [(Issue #2813)](https://github.com/FoundationDB/fdb-record-layer/issues/2813)

{#release-3-4-524-0}

### 3.4.524.0

* **Bug fix** `ArithmeticValue::semanticEquals` now includes the operator in its calculation [(Issue #2189)](https://github.com/FoundationDB/fdb-record-layer/issues/2189)
* **Bug fix** subsumedBy is only looking at value type in most cases [(Issue #2818)](https://github.com/FoundationDB/fdb-record-layer/issues/2818)

{#release-3-4-523-0}

### 3.4.523.0

* **Feature** Support for basic arithmetic functions in added as default `FunctionKeyExpression`s with query support in both the old and Cascades planners [(Issue #2663)](https://github.com/FoundationDB/fdb-record-layer/issues/2663)

{#release-3-4-522-0}

### 3.4.522.0

* **Feature** add Support for nested DynamicMessage in ConstantObjectValue [(Issue #2806)](https://github.com/FoundationDB/fdb-record-layer/issues/2806)

{#release-3-4-521-0}

### 3.4.521.0

* **Performance** improve performance for index anding in AbstractDataAccessRule [(Issue #2804)](https://github.com/FoundationDB/fdb-record-layer/issues/2804)

{#release-3-4-520-0}

### 3.4.520.0


{#release-3-4-519-0}

### 3.4.519.0

* **Breaking change** New the representation of aggregate plans [(Issue #2763)](https://github.com/FoundationDB/fdb-record-layer/issues/2763)

{#release-3-4-518-0}

### 3.4.518.0

* **Bug fix** `TextCollatorRegistryICU.getTextCollator` should freeze the `Collator` [(Issue #2798)](https://github.com/FoundationDB/fdb-record-layer/issues/2798)
* **Performance** Covering optimization with invertible index fields [(Issue #2801)](https://github.com/FoundationDB/fdb-record-layer/issues/2801)
* **Feature** Add more complete direction control to `LogicalSortExpression` [(Issue #2796)](https://github.com/FoundationDB/fdb-record-layer/issues/2796)

{#release-3-4-517-0}

### 3.4.517.0

* **Feature** Key expression support for reverse ordering and nulls last [(Issue #2722)](https://github.com/FoundationDB/fdb-record-layer/issues/2722)

{#release-3-4-516-0}

### 3.4.516.0

* **Feature** OnlineIndexer / OnlineIndexScrubber: move the sync session lease length to Config [(Issue #2794)](https://github.com/FoundationDB/fdb-record-layer/issues/2794)

{#release-3-4-515-0}

### 3.4.515.0

* **Performance** The index scrubber now attempts to take a transaction time limit into account when deciding whether to commit early [(Issue #2787)](https://github.com/FoundationDB/fdb-record-layer/issues/2787)
* **Breaking change** Online indexer and index scrubber configuration has been extracted into its own top-level class [(PR #2788)](https://github.com/FoundationDB/fdb-record-layer/pull/2788)

{#release-3-4-514-0}

### 3.4.514.0

* **Feature** Improve modeling of Ordering, OrderingPart [(Issue #2127)](https://github.com/FoundationDB/fdb-record-layer/issues/2127)

{#release-3-4-513-0}

### 3.4.513.0

* **Bug fix** Fix out of bound exception with repartitioning [(Issue #2784)](https://github.com/FoundationDB/fdb-record-layer/issues/2784)
* **Bug fix** Only log repartitioning records when there's repartitioning to do [(Issue #2782)](https://github.com/FoundationDB/fdb-record-layer/issues/2782)

{#release-3-4-512-0}

### 3.4.512.0

* **Bug fix** Make exceptions from LuceneIndexMaintainer more verbose [(Issue #2768)](https://github.com/FoundationDB/fdb-record-layer/issues/2768)
* **Feature** Merge partitions when they become too small [(Issue #2739)](https://github.com/FoundationDB/fdb-record-layer/issues/2739)
* **Feature** Include cause with AgilityContext already closed exception [(Issue #2774)](https://github.com/FoundationDB/fdb-record-layer/issues/2774)

{#release-3-4-511-0}

### 3.4.511.0

* **Bug fix** Fix flaky test - break loop into smaller commits [(Issue #2756)](https://github.com/FoundationDB/fdb-record-layer/issues/2756)
* **Bug fix** FDBDirectoryLock won't fail if AgilityContext is flushed while closing [(Issue #2754)](https://github.com/FoundationDB/fdb-record-layer/issues/2754)
* **Feature** Reproduce abandoned FileLock due to conflict issue [(Issue #2731)](https://github.com/FoundationDB/fdb-record-layer/issues/2731)

{#release-3-4-510-0}

### 3.4.510.0

* **Bug fix** The `ArithmeticValue` and `NumericAggregationValue` classes now uses a fixed `Locale` with `toUpperCase` when encapsulating a specified function by name to avoid mismatches when running in the Turkish locale [(Issue #2750)](https://github.com/FoundationDB/fdb-record-layer/issues/2750)
* **Bug fix** Inconsistent nullability status for Array's element type [(Issue #2732)](https://github.com/FoundationDB/fdb-record-layer/issues/2737)
* **Feature** Make Lucene block cache size configurable [(Issue #2749)](https://github.com/FoundationDB/fdb-record-layer/issues/2749)
* **Feature** Validate filelock on every transaction to reduce ttl [(Issue #2747)](https://github.com/FoundationDB/fdb-record-layer/issues/2747)

{#release-3-4-504-0}

### 3.4.504.0


{#release-3-4-502-0}

### 3.4.502.0

* **Feature** In-join and in-union plans now support using `ConstantObjectValue`s as the basis of their `InSource` [(Issue #2717)](https://github.com/FoundationDB/fdb-record-layer/issues/2717)

{#release-3-4-501-0}

### 3.4.501.0



{#release-3-4-500-0}

### 3.4.500.0

* **Bug fix** Error messages reported when a store is missing a header now indicate whether the store has record or index data correctly [(Issue #2715)](https://github.com/FoundationDB/fdb-record-layer/issues/2715)
* **Bug fix** Missing Lucene error wrapper when index is partitioned [(Issue #2725)](https://github.com/FoundationDB/fdb-record-layer/issues/2725)

{#release-3-4-498-0}

### 3.4.498.0

* **Bug fix** Fix issue with LuceneLock exception [(Issue #2721)](https://github.com/FoundationDB/fdb-record-layer/issues/2721)
* **Feature** Add isScannable(), isReadableUniquePending() to RecordStoreState [(Issue #2718)](https://github.com/FoundationDB/fdb-record-layer/issues/2718)

{#release-3-4-497-0}

### 3.4.497.0


{#release-3-4-496-0}

### 3.4.496.0

* **Bug fix** Make Lucene lock error retryable[(Issue #2700)](https://github.com/FoundationDB/fdb-record-layer/issues/2700)
* **Feature** Test FDBDirectory consistency while cross-transaction merges are ongoing [(Issue #2701)](https://github.com/FoundationDB/fdb-record-layer/issues/2701)
* **Feature** Online Indexing: improve allowTakeoverContine to distinguish type conversion cases [(Issue #2703)](https://github.com/FoundationDB/fdb-record-layer/issues/2703)

{#release-3-4-495-0}

### 3.4.495.0

* **Bug fix** Corrected field to index calculation resolving records from index entries with permuted min/max indexes [(Issue #2705)](https://github.com/FoundationDB/fdb-record-layer/issues/2705)
* **Bug fix** Lucene directory: treat close as a potential recovery path [(Issue #2707)](https://github.com/FoundationDB/fdb-record-layer/issues/2707)
* **Bug fix** Lucene: FileLock should handle close as a possible recovery path [(Issue #2692)](https://github.com/FoundationDB/fdb-record-layer/issues/2692)
* **Performance** Lucene: merges should run in default transaction priority [(Issue #2696)](https://github.com/FoundationDB/fdb-record-layer/issues/2696)
* **Breaking change** The default collation order is now based on the root locale instead of the system default. Users relying on a specific locale should update any indexes using ta collation function to include the locale in the function arguments before updating [(Issue #2678)](https://github.com/FoundationDB/fdb-record-layer/issues/2678)

{#release-3-4-494-0}

### 3.4.494.0

* **Bug fix** LuceneIndexTest.findStartingPartitionTest(false) false to decode tuple [(Issue #2684)](https://github.com/FoundationDB/fdb-record-layer/issues/2684)
* **Bug fix** Graceful Degradation breaks when index is being built [(Issue #2668)](https://github.com/FoundationDB/fdb-record-layer/issues/2668)
* **Feature** Add logging information to the runner used when repartitioning [(Issue #2685)](https://github.com/FoundationDB/fdb-record-layer/issues/2685)
* **Feature** The `TransformedRecordSerializer` now validates that compressed data decompresses to the expected size [(Issue #2689)](https://github.com/FoundationDB/fdb-record-layer/issues/2689)
* **Feature** The `TransformedRecordSerializer` now includes checksums in compressed data that is validated during decompression [(Issue #2689)](https://github.com/FoundationDB/fdb-record-layer/issues/2691)
* **Feature** Updated the set of known protocol versions for client log event parsing to include FDB 7.3 [(Issue #2682)](https://github.com/FoundationDB/fdb-record-layer/issues/2682)

{#release-3-4-492-0}

### 3.4.492.0

* **Bug fix** IndexingMerger: protect form early "open store" exception [(Issue #2676)](https://github.com/FoundationDB/fdb-record-layer/issues/2676)
* **Performance**  LuceneOptimizedPostingsReader: skip checkIntegrity when dis-allowed  [(Issue #2666)](https://github.com/FoundationDB/fdb-record-layer/issues/2666)
* **Feature** Index Scrubber: convert "reset range" log message from info to debug [(Issue #2664)](https://github.com/FoundationDB/fdb-record-layer/issues/2664)
* **Feature** Record serializers now have a new default method that allows for validating bytes can be deserialized back to their original message [(Issue #2680)](https://github.com/FoundationDB/fdb-record-layer/issues/2680)

{#release-3-4-491-0}

### 3.4.491.0

* **Feature** Agility Context: check/commit context before the user operation [(Issue #2626)](https://github.com/FoundationDB/fdb-record-layer/issues/2626)
* **Feature** AgilityContext: add applyInRecoveryPath test [(Issue #2636)](https://github.com/FoundationDB/fdb-record-layer/issues/2636)
* **Feature** Select Partition based on query filter [(Issue #2616)](https://github.com/FoundationDB/fdb-record-layer/issues/2616)

{#release-3-4-490-0}

### 3.4.490.0


{#release-3-4-489-0}

### 3.4.489.0

* **Bug fix** Equality index scan can match additional suffix starting with zero byte [(Issue #2650)](https://github.com/FoundationDB/fdb-record-layer/issues/2650)
* **Performance** Lucene: cleanup logs and lock release path [(Issue #2648)](https://github.com/FoundationDB/fdb-record-layer/issues/2648)

{#release-3-4-485-0}

### 3.4.485.0

* **Bug fix** Improve logging for Lucene file locks [(Issue #2645)](https://github.com/FoundationDB/fdb-record-layer/issues/2645)
* **Bug fix** Review Lucene's use of executors [(Issue #2638)](https://github.com/FoundationDB/fdb-record-layer/issues/2638)

{#release-3-4-484-0}

### 3.4.484.0

* **Bug fix** AgilityContext: Prevent operations after failed commit [(Issue #2642)](https://github.com/FoundationDB/fdb-record-layer/issues/2642)
* **Bug fix** LucenePartitioner.getNextNewerPartitionInfo() sometimes returns invalid (null) result [(Issue #2640)](https://github.com/FoundationDB/fdb-record-layer/issues/2640)

{#release-3-4-483-0}

### 3.4.483.0

* **Bug fix** Log total records scanned and time during index build  [(Issue #2629)](https://github.com/FoundationDB/fdb-record-layer/issues/2629)
* **Bug fix** AgilityContext: prevent other threads writes after abort [(Issue #2634)](https://github.com/FoundationDB/fdb-record-layer/issues/2634)
* **Bug fix** Typobug: LUCENE_FILE_LOCK_TIME_WINDOW_MILLISECONDS has duplicated property key [(Issue #2632)](https://github.com/FoundationDB/fdb-record-layer/issues/2632)

{#release-3-4-482-0}

### 3.4.482.0

* **Bug fix** IndexingMerger: assume a write-only context by using a non synchronized runner [(Issue #2611)](https://github.com/FoundationDB/fdb-record-layer/issues/2611)

{#release-3-4-481-0}

### 3.4.481.0

* **Bug fix** AgilityContext.accept: release write lock in finally  [(Issue #2619)](https://github.com/FoundationDB/fdb-record-layer/issues/2619)
* **Bug fix** Commit after successful calls to AgilityContext.apply [(Issue #2618)](https://github.com/FoundationDB/fdb-record-layer/issues/2618)
* **Bug fix** Rename LuceneLogMessageKeys.PARTITION -> INDEX_PARTITION [(Issue #2614)](https://github.com/FoundationDB/fdb-record-layer/issues/2614)

{#release-3-4-480-0}

### 3.4.480.0

* **Bug fix** Index Merge: Handle if the store fails to open [(Issue #2609)](https://github.com/FoundationDB/fdb-record-layer/issues/2609)

{#release-3-4-479-0}

### 3.4.479.0

* **Bug fix** Record type key comparisons now can be used on synthetic types [(Issue #2587)](https://github.com/FoundationDB/fdb-record-layer/issues/2587)
* **Bug fix** Scan comparison ranges on the synthetic record type primary key do not break apart list key expression components [(Issue #2588)](https://github.com/FoundationDB/fdb-record-layer/issues/2588)
* **Breaking change** Union plans on synthetic types can choose different union comparison keys from before so continuations from plans from earlier builds may not be re-used on those queries [(Issue #2588)](https://github.com/FoundationDB/fdb-record-layer/issues/2588)

{#release-3-4-477-0}

### 3.4.477.0


{#release-3-4-476-0}

### 3.4.476.0

* **Bug fix** Lucene merge flush group/partition info AgileContext before executing a merge [(Issue #2605)](https://github.com/FoundationDB/fdb-record-layer/issues/2605)
* **Bug fix** Lucene merges no longer leave a corrupted index if it fails part way through  [(Issue #2600)](https://github.com/FoundationDB/fdb-record-layer/issues/2600)
* **Feature** Always defer merges during online indexing [(Issue #2602)](https://github.com/FoundationDB/fdb-record-layer/issues/2602)

{#release-3-4-475-0}

### 3.4.475.0


{#release-3-4-474-0}

### 3.4.474.0

* **Bug fix** Calls to AsyncUtil static methods should pass in an executor where possible [(Issue #2592)](https://github.com/FoundationDB/fdb-record-layer/issues/2592)
* **Bug fix** Lucene file lock may not be cleaned up in a failed merge [(Issue #2575)](https://github.com/FoundationDB/fdb-record-layer/issues/2575)

{#release-3-4-473-0}

### 3.4.473.0

* **Bug fix** from is greater than to in a partition info [(Issue #2580)](https://github.com/FoundationDB/fdb-record-layer/issues/2580)
* **Bug fix** Log proper file count during listAllFiles [(Issue #2584)](https://github.com/FoundationDB/fdb-record-layer/issues/2584)
* **Bug fix** If an error happens during merge with an agile context, it may leak contexts [(Issue #2574)](https://github.com/FoundationDB/fdb-record-layer/issues/2574)

{#release-3-4-472-0}

### 3.4.472.0

* **Performance** Lucene: avoid concurrent merges [(Issue #2570)](https://github.com/FoundationDB/fdb-record-layer/issues/2570)
* **Performance** Add metric for the size of list of files loaded by loadFileReferenceCacheForMemoization [(Issue #2566)](https://github.com/FoundationDB/fdb-record-layer/issues/2566)
* **Feature** Lucene: Merge periodically when rebalancing a lot of documents [(Issue #2567)](https://github.com/FoundationDB/fdb-record-layer/issues/2567)

{#release-3-4-471-0}

### 3.4.471.0


{#release-3-4-469-0}

### 3.4.469.0

* **Performance** Allow IN-union plans to be used to plan distinct queries with ordering constraints [(Issue #2556)](https://github.com/FoundationDB/fdb-record-layer/issues/2556)

{#release-3-4-468-0}

### 3.4.468.0


{#release-3-4-467-0}

### 3.4.467.0

* **Feature** IndexDeferredMaintenanceControl: Change the default to defer index operations [(Issue #2559)](https://github.com/FoundationDB/fdb-record-layer/issues/2559)

{#release-3-4-466-0}

### 3.4.466.0

* **Bug fix** Revert [#2557](https://github.com/FoundationDB/fdb-record-layer/pull/2557) to avoid picking union ordering keys with duplicates [(Issue #2563)](https://github.com/FoundationDB/fdb-record-layer/issues/2563)
* **Bug fix** Use metrics instead of info log when rebalancing lucene partitions [(Issue #2509)](https://github.com/FoundationDB/fdb-record-layer/issues/2509)
* **Feature** Allow Non-Unique Lucene Partitioning Field Values [(Issue #2541)](https://github.com/FoundationDB/fdb-record-layer/issues/2541)

{#release-3-4-465-0}

### 3.4.465.0

* **Bug fix** Avoid protobuf validation errors when expanding nested repeated index expressions [(Issue #2552)](https://github.com/FoundationDB/fdb-record-layer/issues/2552)
* **Performance** Allow IN-union plans to be used to plan distinct queries with ordering constraints [(Issue #2556)](https://github.com/FoundationDB/fdb-record-layer/issues/2556)
* **Feature** IndexingMerger: if merge fails, retry with a "skip rebalancing" flag [(Issue #2537)](https://github.com/FoundationDB/fdb-record-layer/issues/2537)

{#release-3-4-464-0}

### 3.4.464.0


{#release-3-4-463-0}

### 3.4.463.0


{#release-3-4-461-0}

### 3.4.461.0

* **Bug fix** Permuted min and max indexes on repeated fields now index all entries if defined on a `FanOut` expression [(Issue #2543)](https://github.com/FoundationDB/fdb-record-layer/issues/2543)
* **Performance** Implement a proper copy-on-write `replace` for `TreeLike` [(Issue #2500)](https://github.com/FoundationDB/fdb-record-layer/issues/2500)
* **Feature** API for robust matching of `Value`s [(Issue #2499)](https://github.com/FoundationDB/fdb-record-layer/issues/2499)
* **Breaking change** Permuted min or max indexes on repeated fields need to be rebuilt to ensure completeness [(Issue #2543)](https://github.com/FoundationDB/fdb-record-layer/issues/2543)

{#release-3-4-459-0}

### 3.4.459.0

* **Bug fix** The `PlanOrderingKey` can now handle multiple instances of the same expression appearing within the same key [(Issue #2452)](https://github.com/FoundationDB/fdb-record-layer/issues/2462)
* **Bug fix** The value portion of a `KeyWithValueExpression` no longer contributes to the `PlanOrderingKey` [(Issue #2469)](https://github.com/FoundationDB/fdb-record-layer/issues/2469)
* **Bug fix** Synthetic indexes built during `checkVersion` use the correct index maintainers. Adopters using synthetic records may need to rebuild or scrub older indexes [(Issue #2530)](https://github.com/FoundationDB/fdb-record-layer/issues/2530)
* **Feature** Support deleteRecordsWhere for some join indexes [(Issue #2532)](https://github.com/FoundationDB/fdb-record-layer/issues/2532)
* **Feature** Add an option for other non-time size events [(Issue #2525)](https://github.com/FoundationDB/fdb-record-layer/issues/2525)
* **Feature** FDBDirectoryLockFactory: Implement heartbeat during ensureValid [(Issue #2539)](https://github.com/FoundationDB/fdb-record-layer/issues/2539)
* **Feature** Harden Lucene continuations with respect to background work [(Issue #2523)](https://github.com/FoundationDB/fdb-record-layer/issues/2523)
* **Feature** FDBDirectoryLockFactory: better handling of lock's TTL [(Issue #2535)](https://github.com/FoundationDB/fdb-record-layer/issues/2535)
* **Feature** The planner will now select in-union plans in cases when the index contains additional columns that are not specified in the requested ordering [(Issue #2493)](https://github.com/FoundationDB/fdb-record-layer/issues/2493)

{#release-3-4-458-0}

### 3.4.458.0

* **Bug fix** Coercion logic does not handle `Enum` type correctly [(Issue #2517)](https://github.com/FoundationDB/fdb-record-layer/issues/2517)

{#release-3-4-457-0}

### 3.4.457.0

* **Bug fix** The index scrubbers now can handle value indexes on synthetic record types [(Issue #2513)](https://github.com/FoundationDB/fdb-record-layer/issues/2513)

{#release-3-4-456-0}

### 3.4.456.0

* **Bug fix** OnlineIndexer.IndexingPolicy.toBuilder is missing some elements [(Issue #2521)](https://github.com/FoundationDB/fdb-record-layer/issues/2521)

{#release-3-4-455-0}

### 3.4.455.0

* **Bug fix** Indexes on synthetic types are now included in `deleteRecordsWhere` operations [(Issue #2502)](https://github.com/FoundationDB/fdb-record-layer/issues/2502)
* **Bug fix** Use Locale.ROOT when parsing lucene queries [(Issue #2503)](https://github.com/FoundationDB/fdb-record-layer/issues/2503)
* **Feature** Unnested record types now support range deletion via `deleteRecordsWhere` [(Issue #2502)](https://github.com/FoundationDB/fdb-record-layer/issues/2502)
* **Feature** Disabled indexes no longer participate in `deleteRecordsWhere` operations [(Issue #2505)](https://github.com/FoundationDB/fdb-record-layer/issues/2505)
* **Breaking change** Unnested record types no longer produce synthetic records for empty repeated fields [(Issue #2512)](https://github.com/FoundationDB/fdb-record-layer/issues/2512)

{#release-3-4-454-0}

### 3.4.454.0

* **Bug fix** Aggregate index match candidate does not name the grouping keys in the underlying select expression [(Issue #2506)](https://github.com/FoundationDB/fdb-record-layer/issues/2506)
* **Feature** Add map support for Maps in Lucene [(Issue #2488)](https://github.com/FoundationDB/fdb-record-layer/issues/2488)

{#release-3-4-453-0}

### 3.4.453.0

* **Feature** Optimize insertion of older Lucene documents to avoid unnecessary partition re-balancing [(Issue #2494)](https://github.com/FoundationDB/fdb-record-layer/issues/2494)
* **Feature** Use multiple partitions to perform rebalancing & merge all partitions [(Issue #2491)](https://github.com/FoundationDB/fdb-record-layer/issues/2491)

{#release-3-4-452-0}

### 3.4.452.0

* **Bug fix** Sync files referencing FieldInfosId [(Issue #2455)](https://github.com/FoundationDB/fdb-record-layer/issues/2455)
* **Bug fix** Support closing FDBIndexOutput [(Issue #2457)](https://github.com/FoundationDB/fdb-record-layer/issues/2457)
* **Bug fix** `FDBExceptions` now correctly wraps `InterruptedExceptions` instead of throwing an `IllegalArgumentException` [(Issue #2485)](https://github.com/FoundationDB/fdb-record-layer/issues/2485)
* **Bug fix** Fix topological sort instability [(Issue #2476)](https://github.com/FoundationDB/fdb-record-layer/pull/2476)
* **Performance** Cascades Pre-order Iterable is inefficient [(Issue #2481)](https://github.com/FoundationDB/fdb-record-layer/issues/2481)
* **Feature** Allow running Lucene's tests with a random seed & multiple iterations [(Issue #2479)](https://github.com/FoundationDB/fdb-record-layer/issues/NNN)
* **Feature** Support rearranging documents between Lucene partitions [(Issue #2465)](https://github.com/FoundationDB/fdb-record-layer/issues/2465)
* **Feature** The Cascades planner can now plan against aggregate indexes with repeated grouping columns [(Issue #2472)](https://github.com/FoundationDB/fdb-record-layer/issues/2472)
* **Feature** Online Indexing: add reverse order option [(Issue #2474)](https://github.com/FoundationDB/fdb-record-layer/issues/2474)

{#release-3-4-451-0}

### 3.4.451.0

* **Bug fix** The `PlanOrderingKey` now can tolerate a field appearing in both the equality bound keys and the non-equality bound ones [(Issue #2462)](https://github.com/FoundationDB/fdb-record-layer/issues/2462)
* **Bug fix** Normalization of the plan ordering keys now avoids breaking up columns coming from a `ListKeyExpression` [(Issue #2463)](https://github.com/FoundationDB/fdb-record-layer/issues/2463)
* **Performance** Boolean normalization now handles (non-repeated) nested fields allowing for additional query plans to be matched [(Issue #2452)](https://github.com/FoundationDB/fdb-record-layer/issues/2452)
* **Feature** There is now a proto serialization of the `RecordQueryPlannerConfiguration` class to support planning with the same configuration with multiple JVMs [(Issue #2461)](https://github.com/FoundationDB/fdb-record-layer/issues/2461)

{#release-3-4-450-0}

### 3.4.450.0

* **Feature** Support for Cross-Partition Queries [(Issue #2432)](https://github.com/FoundationDB/fdb-record-layer/issues/2432)
* **Feature** add feature to serialize/deserialize plans [(Issue #2443)](https://github.com/FoundationDB/fdb-record-layer/issues/2443)
* **Feature** IndexMerge should include key_space_path in logs [(Issue #2436)](https://github.com/FoundationDB/fdb-record-layer/issues/2436)
* **Breaking change** Support for the Protobuf 2 runtime has been removed from all artifacts [(Issue #1637)](https://github.com/FoundationDB/fdb-record-layer/issues/1637)

{#release-3-3}

## 3.3

<h3> Breaking Changes </h3>

The Guava dependency version has been updated to 31.1. Projects may need to check for compatibility with their own versions of the dependency, or they may need to consider using the shaded artifact if the new version is incompatible.


{#release-3-3-446-0}

### 3.3.446.0


{#release-3-3-445-0}

### 3.3.445.0

* **Bug fix** `OfTypeValue` does not work correctly with array types [(Issue #2440)](https://github.com/FoundationDB/fdb-record-layer/issues/2440)

{#release-3-3-444-0}

### 3.3.444.0

* **Feature** Permuted min and max indexes are now available during planning and aggregate function execution [(Issue #2418)](https://github.com/FoundationDB/fdb-record-layer/issues/2418)
* **Feature** Add implementations of all sub-classes of `BaseIndexFileFormatTestCase` [(Issue #2421)](https://github.com/FoundationDB/fdb-record-layer/issues/2421)
* **Feature** Lucene merge with agility context: allow retry with diminished quotas upon failures [(Issue #2429)](https://github.com/FoundationDB/fdb-record-layer/issues/2429)

{#release-3-3-443-0}

### 3.3.443.0

* **Bug fix** Fixe Unbalanced log info exception [(Issue #2392)](https://github.com/FoundationDB/fdb-record-layer/issues/2392)
* **Bug fix** Make stored fields test less flaky [(Issue #2401)](https://github.com/FoundationDB/fdb-record-layer/issues/2401)
* **Feature** Add lucene partitioning metadata [(Issue #2390)](https://github.com/FoundationDB/fdb-record-layer/issues/2390)
* **Feature** Lucene: cross transactional merge path - extra cleanup [(Issue #2415)](https://github.com/FoundationDB/fdb-record-layer/issues/2415)

{#release-3-3-442-0}

### 3.3.442.0

* **Feature** FDBDirecotry: remove references to caller context to avoid future mis-usage [(Issue #2412)](https://github.com/FoundationDB/fdb-record-layer/issues/2412)
* **Feature** LuceneScaleTest: Add merge options to test configuration [(Issue #2410)](https://github.com/FoundationDB/fdb-record-layer/issues/2410)

{#release-3-3-441-0}

### 3.3.441.0

* **Bug fix** To avoid breaking continuations during a deployment, the improvement to union key matching added in [3.3.348.0](#333480) is now guarded by a planner configuration flag [(Issue #2408)](https://github.com/FoundationDB/fdb-record-layer/issues/2408)

{#release-3-3-440-0}

### 3.3.440.0

* **Feature** Lucene Property: Add a property to disable agility context [(Issue #2403)](https://github.com/FoundationDB/fdb-record-layer/issues/2403)

{#release-3-3-439-0}

### 3.3.439.0

* **Bug fix** Fix Unbalanced log info exception [(Issue #2392)](https://github.com/FoundationDB/fdb-record-layer/issues/2392)
* **Performance** Support segment merging across transactions & larger segments [(Issue #2375)](https://github.com/FoundationDB/fdb-record-layer/issues/2375)

{#release-3-3-438-0}

### 3.3.438.0

* **Performance** The old planner chooses a better plan ordering key for union comparisons to allow ordered union plans in more cases [(Issue #2336)](https://github.com/FoundationDB/fdb-record-layer/issues/2336)

{#release-3-3-437-0}

### 3.3.437.0

* **Bug fix** `IndexAggregateFunctionCall.isGroupingPermutable` is now too liberal [(Issue #2388)](https://github.com/FoundationDB/fdb-record-layer/issues/2388)

{#release-3-3-436-0}

### 3.3.436.0


{#release-3-3-435-0}

### 3.3.435.0

* **Bug fix** Synthetic record type plans are now only generated if the type has at least one index that requires maintenance [(Issue #2377)](https://github.com/FoundationDB/fdb-record-layer/issues/2377)
* **Bug fix** Store file content on own file references [(Issue #2295)](https://github.com/FoundationDB/fdb-record-layer/issues/2295)
* **Bug fix** Store FieldInfo on file reference [(Issue #2284)](https://github.com/FoundationDB/fdb-record-layer/issues/2284)
* **Performance** Cache parsed FieldInfos in lucene index [(Issue #2374)](https://github.com/FoundationDB/fdb-record-layer/issues/2374)

{#release-3-3-433-0}

### 3.3.433.0


{#release-3-3-432-0}

### 3.3.432.0

* **Feature** Add exception info to the applicable IndexingMerger log messages [(Issue #2372)](https://github.com/FoundationDB/fdb-record-layer/issues/2372)

{#release-3-3-431-0}

### 3.3.431.0


{#release-3-3-430-0}

### 3.3.430.0

* **Bug fix** Fix `Column` hash calculation [(Issue #2369)](https://github.com/FoundationDB/fdb-record-layer/issues/2369)

{#release-3-3-429-0}

### 3.3.429.0

* **Feature** indexMerge: perform the merging in multiple transaction [(Issue #2343)](https://github.com/FoundationDB/fdb-record-layer/issues/2343)

{#release-3-3-428-0}

### 3.3.428.0

* **Bug fix** Convert FDBDirectory.writeData to a regular func [(Issue #2351)](https://github.com/FoundationDB/fdb-record-layer/issues/2351)

{#release-3-3-427-0}

### 3.3.427.0

* **Bug fix** Fix BufferOverflowException triggered by FDBIndexOutput [(Issue #2345)](https://github.com/FoundationDB/fdb-record-layer/issues/2345)
* **Feature** Introduce the synthetic record type `UnnestedRecordType` to allow for more expressive indexes on nested messages [(Issue #2313)](https://github.com/FoundationDB/fdb-record-layer/issues/2313)

{#release-3-3-426-0}

### 3.3.426.0


{#release-3-3-425-0}

### 3.3.425.0

* **Feature** IndexAggregateFunctionCall.extractEqualityBoundFields does not recognize one-of components [(Issue #2341)](https://github.com/FoundationDB/fdb-record-layer/issues/2341)

{#release-3-3-424-0}

### 3.3.424.0

* **Bug fix** desensitize plan hash computations from output types [(Issue #2332)](https://github.com/FoundationDB/fdb-record-layer/issues/2332)
* **Performance** clean up computation of plan hashes [(Issue #2346)](https://github.com/FoundationDB/fdb-record-layer/issues/2346)

{#release-3-3-423-0}

### 3.3.423.0

* **Bug fix** RecordQueryAbstractDataModificationPlan does not produce stable hash with CoercionTrieNode [(Issue #2330)](https://github.com/FoundationDB/fdb-record-layer/issues/2330)
* **Bug fix** mutateRecord in RecordQueryAbstractDataModificationPlan fails when underlying metadata ref changes. [(Issue #2337)](https://github.com/FoundationDB/fdb-record-layer/issues/2337)

{#release-3-3-422-0}

### 3.3.422.0

* **Performance** secondary node slot index for r-trees [(Issue #2215)](https://github.com/FoundationDB/fdb-record-layer/issues/2215)
* **Feature** Lucene: add metric to measure Lucene's find merges [(Issue #2333)](https://github.com/FoundationDB/fdb-record-layer/issues/2333)

{#release-3-3-421-0}

### 3.3.421.0

* **Bug fix** Set the UPDATE's PipelineSize to 1 [(Issue #2324)](https://github.com/FoundationDB/fdb-record-layer/issues/2324)

{#release-3-3-420-0}

### 3.3.420.0


{#release-3-3-419-0}

### 3.3.419.0


{#release-3-3-418-0}

### 3.3.418.0

* **Bug fix** Fix hash code instability in `RecordQueryAbstractDataModificationPlan` [(Issue #2325)](https://github.com/FoundationDB/fdb-record-layer/issues/2325)
* **Bug fix** Rethrow original IOExceptions exceptions in lucene code [(Issue #2293)](https://github.com/FoundationDB/fdb-record-layer/issues/2293)
* **Bug fix** Add proper clone to LuceneStoredFieldsReader [(Issue #2297)](https://github.com/FoundationDB/fdb-record-layer/issues/2297)
* **Performance** Lucene performance: avoid merge calculation before deferring merge [(Issue #2319)](https://github.com/FoundationDB/fdb-record-layer/issues/2319
* **Feature** LuceneLoggerInfoStream should check if trace is enabled in isEnabled [(Issue #2317)](https://github.com/FoundationDB/fdb-record-layer/issues/2317)

{#release-3-3-417-0}

### 3.3.417.0


{#release-3-3-416-0}

### 3.3.416.0

* **Feature** planner support for multidimensional indexes [(Issue #2305)](https://github.com/FoundationDB/fdb-record-layer/issues/2305)

{#release-3-3-415-0}

### 3.3.415.0

* **Performance** Lucene: avoid segments merge at closing [(Issue #2279)](https://github.com/FoundationDB/fdb-record-layer/issues/2279)

{#release-3-3-414-0}

### 3.3.414.0


{#release-3-3-413-0}

### 3.3.413.0

* **Feature** Support Java UDFs in Cascades [(Issue #2307)](https://github.com/FoundationDB/fdb-record-layer/issues/2307)

{#release-3-3-412-0}

### 3.3.412.0

* **Bug fix** Throw RecordCoreException when missing FileReference [(Issue #2291)](https://github.com/FoundationDB/fdb-record-layer/issues/2291)
* **Bug fix** Add cause to LuceneRecordCursor "Failed to get document" exception [(Issue #2283)](https://github.com/FoundationDB/fdb-record-layer/issues/2283)

{#release-3-3-411-0}

### 3.3.411.0


{#release-3-3-410-0}

### 3.3.410.0

* **Bug fix** segregate different types of lucene querying [(Issue #2276)](https://github.com/FoundationDB/fdb-record-layer/issues/2276)

{#release-3-3-409-0}

### 3.3.409.0

* **Bug fix** Fix coerceArray to work with list of primitives [(Issue #2274)](https://github.com/FoundationDB/fdb-record-layer/issues/2274)

{#release-3-3-407-0}

### 3.3.407.0

* **Feature** Provide support for empty list in InOpValue [(Issue #2270)](https://github.com/FoundationDB/fdb-record-layer/issues/2270)

{#release-3-3-406-0}

### 3.3.406.0

* **Performance** Remove unnecessary supplyAsync from FDBDirectory.writeSchema [(Issue #2237)](https://github.com/FoundationDB/fdb-record-layer/issues/2237)

{#release-3-3-405-0}

### 3.3.405.0

* **Performance** Indexing throttle: reduce limit faster during repeating failures [(Issue #2240)](https://github.com/FoundationDB/fdb-record-layer/issues/2240)

{#release-3-3-404-0}

### 3.3.404.0

* **Feature** multidimensional index maintainer [(Issue #2215)](https://github.com/FoundationDB/fdb-record-layer/issues/2215)

{#release-3-3-403-0}

### 3.3.403.0


{#release-3-3-402-0}

### 3.3.402.0

* **Bug fix** COALESCE does not work with non-scalar types [(Issue #2242)](https://github.com/FoundationDB/fdb-record-layer/issues/2242)
* **Bug fix** Change log level of "found lucene analyzer" to debug [(Issue #2250)](https://github.com/FoundationDB/fdb-record-layer/issues/2250)
* **Feature** Re-word misleading error message "unable to build index [(Issue #2247)](https://github.com/FoundationDB/fdb-record-layer/issues/2247)

{#release-3-3-401-0}

### 3.3.401.0


{#release-3-3-400-0}

### 3.3.400.0

* **Bug fix** Resolve Lucene readSchema deadlock [(Issue #2234)](https://github.com/FoundationDB/fdb-record-layer/issues/2234)

{#release-3-3-399-0}

### 3.3.399.0


{#release-3-3-398-0}

### 3.3.398.0

* **Bug fix** Splitting disjunction into union produces duplicates [(Issue #2230)](https://github.com/FoundationDB/fdb-record-layer/issues/2230)

{#release-3-3-397-0}

### 3.3.397.0

* **Performance** Lucene: allow skipping checkIntegrity for all PostingsFormat inheritors [(Issue #2224)](https://github.com/FoundationDB/fdb-record-layer/issues/2224)

{#release-3-3-396-0}

### 3.3.396.0

* **Feature** OnlineIndexer: IndexingThrottle: re-write limit handling  [(Issue #2106)](https://github.com/FoundationDB/fdb-record-layer/issues/2106)

{#release-3-3-395-0}

### 3.3.395.0

* **Bug fix** Lucene: allow fieldsProducer close (and commit) only if it was initialized [(Issue #2222)](https://github.com/FoundationDB/fdb-record-layer/issues/2222)
* **Performance** a wider index should be preferred over a narrower index if choosing an index scan over the wider index avoids a fetch [(Issue #2218)](https://github.com/FoundationDB/fdb-record-layer/issues/2218)
* **Feature** Stores can now be configured to update their state cacheability during store opening or creation [(Issue #2203)](https://github.com/FoundationDB/fdb-record-layer/issues/2203)

{#release-3-3-394-0}

### 3.3.394.0


{#release-3-3-393-0}

### 3.3.393.0

* **Feature** Add more metrics to Lucene operations [(Issue #2210)](https://github.com/FoundationDB/fdb-record-layer/issues/2210)

{#release-3-3-392-0}

### 3.3.392.0

* **Feature** Support Greatest and Least scalar functions [(Issue #2206)](https://github.com/FoundationDB/fdb-record-layer/issues/2206)
* **Feature** Support coalesce scalar function [(Issue #2206)](https://github.com/FoundationDB/fdb-record-layer/issues/2207)


{#release-3-3-391-0}

### 3.3.391.0


{#release-3-3-390-0}

### 3.3.390.0

* **Feature** Lucene: add context property to skip data integrity check [(Issue #2198)](https://github.com/FoundationDB/fdb-record-layer/issues/2198)

{#release-3-3-389-0}

### 3.3.389.0

* **Feature** Add a way to relax stop qord queries [(Issue #2196)](https://github.com/FoundationDB/fdb-record-layer/issues/2196)

{#release-3-3-388-0}

### 3.3.388.0

* **Bug fix** Parameterized dual-planner test results do not show test name [(Issue #2201)](https://github.com/FoundationDB/fdb-record-layer/issues/2201)
* **Feature** Lucene: add context property to skip data integrity check [(Issue #2198)](https://github.com/FoundationDB/fdb-record-layer/issues/2198)

{#release-3-3-387-0}

### 3.3.387.0


{#release-3-3-386-0}

### 3.3.386.0

* **Bug fix** Lifting Java type to Cascades type is inconsistent [(Issue #2176)](https://github.com/FoundationDB/fdb-record-layer/issues/2176)

{#release-3-3-385-0}

### 3.3.385.0


{#release-3-3-384-0}

### 3.3.384.0


{#release-3-3-382-0}

### 3.3.382.0

* **Bug fix** Fix grouping requested order if it is empty [(Issue #2150)](https://github.com/FoundationDB/fdb-record-layer/issues/2150)

{#release-3-3-381-0}

### 3.3.381.0

* **Performance** only break ORs into UNIONs if beneficial for index matching [(Issue #2147)](https://github.com/FoundationDB/fdb-record-layer/issues/2147)

{#release-3-3-380-0}

### 3.3.380.0

* **Bug fix** flatmap should honor skips and limits [(Issue #2140)](https://github.com/FoundationDB/fdb-record-layer/issues/2140)

{#release-3-3-379-0}

### 3.3.379.0

* **Feature** cascades planner needs to enumerate OR factorizations properly [(Issue #2131)](https://github.com/FoundationDB/fdb-record-layer/issues/2131)

{#release-3-3-378-0}

### 3.3.378.0

* **Bug fix** Removed infinite recursion from `LuceneIndexQueryPlan`'s `toString` implementation [(Issue #2136)](https://github.com/FoundationDB/fdb-record-layer/issues/2136)
* **Feature** Record versions are now queryable by the Cascades planner, including mathcing on version indexes [(Issue #2089)](https://github.com/FoundationDB/fdb-record-layer/issues/2089)

{#release-3-3-377-0}

### 3.3.377.0

* **Feature** Allow placeholders in aggregate index match candidate's underlying `SelectExpression` [(Issue #2135)](https://github.com/FoundationDB/fdb-record-layer/issues/2135)

{#release-3-3-376-0}

### 3.3.376.0

* **Bug fix** The plan string for `RecordQueryMapPlan` is reverted back to its value before [3.3.375.0](#333750) [(Issue #2132)](https://github.com/FoundationDB/fdb-record-layer/issues/2132)

{#release-3-3-375-0}

### 3.3.375.0

* **Bug fix** Filtered match candidate is incorrectly considered for unfiltered scan [(Issue #2118)](https://github.com/FoundationDB/fdb-record-layer/issues/2118)
* **Feature** The `PlanStringRepresentation` class separates out plan explain printing from `RecordQueryPlan::toString` including adding logic to create length-limited strings [(Issue #2112)](https://github.com/FoundationDB/fdb-record-layer/issues/2112)

{#release-3-3-374-0}

### 3.3.374.0

* **Feature** Add throttling tags to context config [(Issue #2115)](https://github.com/FoundationDB/fdb-record-layer/issues/2115)
* **Feature** Add optional conflict tracking to context config [(Issue #2116)](https://github.com/FoundationDB/fdb-record-layer/issues/2116)

{#release-3-3-373-0}

### 3.3.373.0

* **Feature** Refactor KeySpaceTreeResolver out of KeySpaceCountTree [(Issue #2121)](https://github.com/FoundationDB/fdb-record-layer/issues/2121)

{#release-3-3-372-0}

### 3.3.372.0

* **Bug fix** FDBRecordStore: keep userVersionChecker during copyFrom store [(Issue #2109)](https://github.com/FoundationDB/fdb-record-layer/issues/2109)

{#release-3-3-371-0}

### 3.3.371.0

* **Feature** Use Index.predicate as an index maintenance filter when appropriate [(Issue #2069)](https://github.com/FoundationDB/fdb-record-layer/issues/2069)

{#release-3-3-370-0}

### 3.3.370.0

* **Bug fix** Captured constraints of filtered indexes are too restrictive [(Issue #2104)](https://github.com/FoundationDB/fdb-record-layer/issues/2104)

{#release-3-3-369-0}

### 3.3.369.0

* **Bug fix** Restore a removed method from `CascadesPlanner` and mark it for deprecation [(Issue #2102)](https://github.com/FoundationDB/fdb-record-layer/issues/2102)

{#release-3-3-368-0}

### 3.3.368.0

* **Bug fix** A bug in mutual indexing may cause low performance [(Issue #2100)](https://github.com/FoundationDB/fdb-record-layer/issues/2100)

{#release-3-3-367-0}

### 3.3.367.0

* **Feature** Literal extraction and plan constraints in Cascades [(Issue #2094)](https://github.com/FoundationDB/fdb-record-layer/issues/2094)

{#release-3-3-366-0}

### 3.3.366.0

* **Bug fix** Don't write to disabled Synthetic Indexes [(Issue #2099)](https://github.com/FoundationDB/fdb-record-layer/issues/2099)
* **Bug fix** Add support for `int32` in record metadata `Value` [(Issue #2091)](https://github.com/FoundationDB/fdb-record-layer/issues/2091)

{#release-3-3-365-0}

### 3.3.365.0

* **Performance** Mutual indexing - better handle final iteration conflicts [(Issue #2082)](https://github.com/FoundationDB/fdb-record-layer/issues/2082)
* **Feature** The `LocatableResolver` interface has been enhanced with read-only and transaction-scoped APIs [(Issue #2062)](https://github.com/FoundationDB/fdb-record-layer/issues/2062)
* **Feature** Indexing stamp operations: return the post change values [(Issue #2080)](https://github.com/FoundationDB/fdb-record-layer/issues/2080)

{#release-3-3-364-0}

### 3.3.364.0

* **Feature** Remove old Lucene auto-complete functionality and create a proper composable query clause for auto-complete functionality [(Issue #2083)](https://github.com/FoundationDB/fdb-record-layer/issues/2083)
* **Breaking change** Remove old Lucene auto-complete functionality and deprecated auto-complete-related indexing options [(Issue #2083)](https://github.com/FoundationDB/fdb-record-layer/issues/2083)

{#release-3-3-363-0}

### 3.3.363.0

* **Bug fix** Improve covering field path computation for the case where a normalized field still takes up more than position [(Issue #2085)](https://github.com/FoundationDB/fdb-record-layer/issues/2085)

{#release-3-3-362-0}

### 3.3.362.0

* **Bug fix** Fixes correcting issues introduced in #2058 [(Issue #2061)](https://github.com/FoundationDB/fdb-record-layer/issues/2061)

{#release-3-3-361-0}

### 3.3.361.0


{#release-3-3-360-0}

### 3.3.360.0

* **Feature** Feature 1 [(Issue #2071)](https://github.com/FoundationDB/fdb-record-layer/issues/2071)

{#release-3-3-359-0}

### 3.3.359.0


{#release-3-3-358-0}

### 3.3.358.0

* **Feature** improve join enumeration and plan memoization [(Issue #2061)](https://github.com/FoundationDB/fdb-record-layer/issues/2061)

{#release-3-3-357-0}

### 3.3.357.0

* **Bug fix** Make testMutualIndexingBlocker less volatile [(Issue #2066)](https://github.com/FoundationDB/fdb-record-layer/issues/2066)
* **Feature** mutual indexing - add fragment information to throttle logs [(Issue #2059)](https://github.com/FoundationDB/fdb-record-layer/issues/2059)

{#release-3-3-356-0}

### 3.3.356.0

* **Feature** Pull up getRecordState to the FDBRecordStoreBase [(Issue #2065)](https://github.com/FoundationDB/fdb-record-layer/issues/2065)


{#release-3-3-355-0}

### 3.3.355.0

* **Performance** An unnecessary recount of records on new stores with a record count key has been removed [(Issue #2052)](https://github.com/FoundationDB/fdb-record-layer/issues/2052)

{#release-3-3-353-0}

### 3.3.353.0


{#release-3-3-352-0}

### 3.3.352.0


{#release-3-3-351-0}

### 3.3.351.0
* **Feature** Supports bitset_contains in Lucene query


{#release-3-3-350-0}

### 3.3.350.0


{#release-3-3-349-0}

### 3.3.349.0

* **Bug fix** The `missingRange`s method in `RangeSet`s now adds more precise read conflict ranges to avoid introducing unneccessary conflicts [(Issue #2024)](https://github.com/FoundationDB/fdb-record-layer/issues/2024)

{#release-3-3-348-0}

### 3.3.348.0


{#release-3-3-347-0}

### 3.3.347.0


{#release-3-3-346-0}

### 3.3.346.0


{#release-3-3-345-0}

### 3.3.345.0


{#release-3-3-344-0}

### 3.3.344.0

* **Bug fix** resolves #2035: lucene index auto-complete should adhere to limits as well as should populate primary key info correctly [(Issue #2035)](https://github.com/FoundationDB/fdb-record-layer/issues/2035)

{#release-3-3-343-0}

### 3.3.343.0

* **Feature** refactor lucene index auto complete and spell check [(Issue #2035)](https://github.com/FoundationDB/fdb-record-layer/issues/2035)

{#release-3-3-342-0}

### 3.3.342.0


{#release-3-3-341-0}

### 3.3.341.0


{#release-3-3-340-0}

### 3.3.340.0

* **Bug fix** Cascades planner no longer trips over `VALUE` indexes which contain all fields in the primary key [(Issue #2015)](https://github.com/FoundationDB/fdb-record-layer/issues/2015)

{#release-3-3-339-0}

### 3.3.339.0

* **Feature** Make Index.options immutable. This replaces the internal data structure of Index.options with an immutable map so that a user cannot call getOptions().put()[(Issue #2016)](https://github.com/FoundationDB/fdb-record-layer/issues/2016)
* **Feature** Online Indexing: Add transaction time quota and initial scanned records limit [(Issue #2013)](https://github.com/FoundationDB/fdb-record-layer/issues/2013)

{#release-3-3-338-0}

### 3.3.338.0

* **Bug fix** OnlineIndexer: make stamp operations public [(Issue #2027)](https://github.com/FoundationDB/fdb-record-layer/issues/2027)

{#release-3-3-337-0}

### 3.3.337.0


{#release-3-3-336-0}

### 3.3.336.0

* **Feature** improve logic to push plans through a fetch [(Issue #2020)](https://github.com/FoundationDB/fdb-record-layer/issues/2020)

{#release-3-3-335-0}

### 3.3.335.0

* **Bug fix** The `StoreSubTimer` class now forwards metrics to an underlying timer when `add` is called, which previously could cause metrics reported only on commit to disappear entirely [(Issue #2010)](https://github.com/FoundationDB/fdb-record-layer/issues/2010)

{#release-3-3-334-0}

### 3.3.334.0

* **Bug fix** throttleDelayAndMaybeLogProgress causes NullPointerException [(Issue #2006)](https://github.com/FoundationDB/fdb-record-layer/issues/2006)
* **Feature** Sparse index support in Cascades [(Issue #1997)](https://github.com/FoundationDB/fdb-record-layer/issues/1997)

{#release-3-3-333-0}

### 3.3.333.0

* **Feature** Indexing typestamp: add query + flow control [(Issue #1980)](https://github.com/FoundationDB/fdb-record-layer/issues/1980)

{#release-3-3-332-0}

### 3.3.332.0

* **Bug fix** The `EMPTY_SCANS` metric no longer double counts empty scans that call `hasNext` multiple times [(Issue #2002)](https://github.com/FoundationDB/fdb-record-layer/issues/2002)
* **Performance** Additional instrumentaiton of the `RangeSet` is added to account for time spent during index builds  [(Issue #1995)](https://github.com/FoundationDB/fdb-record-layer/issues/1995)
* **Performance** Metrics that are dependent on transaction commit will only be recorded after its associated transaction is successfully committed [(Issue #1998)](https://github.com/FoundationDB/fdb-record-layer/issues/1998)

{#release-3-3-331-0}

### 3.3.331.0

* **Performance** Non-unique indexes no longer read or clear the uniqueness violation space during maintenance [(Issue #1973)](https://github.com/FoundationDB/fdb-record-layer/issues/1973)
* **Performance** Adds store timer metrics to the indexer progress metrics message [(Issue #1984)](https://github.com/FoundationDB/fdb-record-layer/issues/1984)
* **Performance** Instrumentation is added for delays inserted during retries and index builds [(Issue #1993)](https://github.com/FoundationDB/fdb-record-layer/issues/1993)

{#release-3-3-330-0}

### 3.3.330.0

* **Feature** planner should only attempt in-to-join if plan uses correlated predicate as a search argument for a scan [(Issue #1985)](https://github.com/FoundationDB/fdb-record-layer/issues/1985)

{#release-3-3-329-0}

### 3.3.329.0

* **Performance** Default value of `LOAD_RECORDS_VIA_GETS` property reverted to `false` to match behavior prior to [3.3.327.0](#333270) [(Issue #1982)](https://github.com/FoundationDB/fdb-record-layer/issues/1982)

{#release-3-3-328-0}

### 3.3.328.0

* **Bug fix** Cascades Aggregate index plan matching ignores predicates [(Issue #1974)](https://github.com/FoundationDB/fdb-record-layer/issues/1974)

{#release-3-3-327-0}

### 3.3.327.0

* **Performance** Add optional mechanism for loading records via single-key gets instead of a scan [(Issue #1967)](https://github.com/FoundationDB/fdb-record-layer/issues/1967)

{#release-3-3-326-0}

### 3.3.326.0

* **Performance** A new counter, `EMPTY_SCANS`, tracks how many empty range reads are executed [(Issue #1970)](https://github.com/FoundationDB/fdb-record-layer/issues/1970)

{#release-3-3-325-0}

### 3.3.325.0

* **Feature** Refactor KeyValueCursor to allow extension [(Issue #1957)](https://github.com/FoundationDB/fdb-record-layer/issues/1957)
* **Feature** Expose version change info from FDBRecordStore [(Issue #1965)](https://github.com/FoundationDB/fdb-record-layer/issues/1965)
* **Feature** Mutual concurrent indexing [(Issue #1853)](https://github.com/FoundationDB/fdb-record-layer/issues/1853)
* **Feature** Indexing: Throw PartlyBuiltException when appropriate [(Issue #1961)](https://github.com/FoundationDB/fdb-record-layer/issues/1961)

{#release-3-3-324-0}

### 3.3.324.0

* **Bug fix** fix bug to allow non-covering lucene index scans over synthetic records [(Issue #1959)](https://github.com/FoundationDB/fdb-record-layer/issues/1959)

{#release-3-3-323-0}

### 3.3.323.0


{#release-3-3-322-0}

### 3.3.322.0

* **Feature** Support for IN predicates in Cascades planner [(Issue #1955)](https://github.com/FoundationDB/fdb-record-layer/issues/1955)

{#release-3-3-321-0}

### 3.3.321.0


{#release-3-3-320-0}

### 3.3.320.0


{#release-3-3-319-0}

### 3.3.319.0


{#release-3-3-318-0}

### 3.3.318.0


{#release-3-3-317-0}

### 3.3.317.0

* **Bug fix** Refactor ThenKeyExpression#normalizeKeyForPositions to reduce hotspot detected by removing stream() implementation to reduce new object creation [(Issue #1940)](https://github.com/FoundationDB/fdb-record-layer/issues/1940)
* **Performance** Unrolled record deletes (introduced in [3.3.309.0](#333090) are now on by default [(Issue #1942)](https://github.com/FoundationDB/fdb-record-layer/issues/1942)

{#release-3-3-316-0}

### 3.3.316.0


{#release-3-3-315-0}

### 3.3.315.0

* **Bug fix** Fix byte counting bug for remote fetch [(Issue #1934)](https://github.com/FoundationDB/fdb-record-layer/issues/1934)
* **Performance** Reduce the number of extraneous clear ranges issued during `checkVersion` [(Issue #1936)](https://github.com/FoundationDB/fdb-record-layer/issues/1936)

{#release-3-3-314-0}

### 3.3.314.0

* **Bug fix** Indexing: periodic "Built Range" log message is broken [(Issue #1898)](https://github.com/FoundationDB/fdb-record-layer/issues/1898)

{#release-3-3-313-0}

### 3.3.313.0

* **Performance** The number of array copies when constructing continuations should be decreased by relying more on `ByteString` internally [(Issue #1923)](https://github.com/FoundationDB/fdb-record-layer/issues/1923)

{#release-3-3-312-0}

### 3.3.312.0

* **Bug fix** Fix covering plan for a Lucene index over a Synthetic Record Type [(Issue #1927)](https://github.com/FoundationDB/fdb-record-layer/issues/1927)

{#release-3-3-311-0}

### 3.3.311.0

* **Bug fix** Sorting and comparing nested fields get confused [(Issue #1907)](https://github.com/FoundationDB/fdb-record-layer/issues/1907)

{#release-3-3-310-0}

### 3.3.310.0


{#release-3-3-309-0}

### 3.3.309.0

* **Feature** Non-idempotent target indexes can now be built from an existing index [(Issue #1430)](https://github.com/FoundationDB/fdb-record-layer/issues/1430)

{#release-3-3-307-0}

### 3.3.307.0


{#release-3-3-306-0}

### 3.3.306.0

* **Feature** Support additional streaming modes: LARGE, MEDIUM, SMALL [(Issue ##1915)](https://github.com/FoundationDB/fdb-record-layer/issues/#1915)

{#release-3-3-305-0}

### 3.3.305.0


{#release-3-3-304-0}

### 3.3.304.0

* **Feature** Lucene search with highlighting the terms [(Issue #1862)](https://github.com/FoundationDB/fdb-record-layer/issues/1862)

{#release-3-3-303-0}

### 3.3.303.0

* **Bug** Pulling up a Value through Ordering is not entirely correct [(Issue #1905)](https://github.com/FoundationDB/fdb-record-layer/issues/1905)
* **Feature** Support planning aggregate indexes in Cascades. [(Issue #1885)](https://github.com/FoundationDB/fdb-record-layer/issues/1885)

{#release-3-3-302-0}

### 3.3.302.0

* **Bug fix** ensure that partial records are created as proper protobuf messages [(Issue #1893)](https://github.com/FoundationDB/fdb-record-layer/issues/1893)

{#release-3-3-301-0}

### 3.3.301.0

* **Bug fix** Account for FDBStoreTimer.Counts.BYTES_READ in remote fetch [(Issue #1889)](https://github.com/FoundationDB/fdb-record-layer/issues/1889)
* **Bug fix** The `RecordQueryPlanner` now chooses more efficient indexes for and-queries with one-of-them predicates on repeated nested fields [(Issue #1876)](https://github.com/FoundationDB/fdb-record-layer/issues/1876)
* **Performance** Single record deletes can now be configured to be executed as multiple single-key clears instead of one range clear, which should be an improvement for LSM-based FDB storage engines [(Issue #1493)](https://github.com/FoundationDB/fdb-record-layer/issues/1493)

{#release-3-3-300-0}

### 3.3.300.0


{#release-3-3-298-0}

### 3.3.298.0

* **Feature** Add a method to construct a single record from a raw indexed record [(Issue #1865)](https://github.com/FoundationDB/fdb-record-layer/issues/1865)
* **Feature** Joined record types now allow some kinds of function key expressions in their join conditions [(Issue #1872)](https://github.com/FoundationDB/fdb-record-layer/issues/1872)
* **Feature** Allow users to name enum types in `TypeRepository` [(Issue #1847)](https://github.com/FoundationDB/fdb-record-layer/issues/1847)
* **Feature** Support planning of (covering) index scans, fetches over synthetic record types [(Issue #1886)](https://github.com/FoundationDB/fdb-record-layer/issues/1886)

{#release-3-3-297-0}

### 3.3.297.0

* **Bug fix** `TimeWindowLeaderboardWindowUpdate` `rebuild` = `NEVER` is not honored for new directory [(Issue #1878)](https://github.com/FoundationDB/fdb-record-layer/issues/1878)

{#release-3-3-296-0}

### 3.3.296.0

* **Performance** Looking up logical values from `DirectoryLayerDirectory`s no longer needs to create new transactions [(Issue #1857)](https://github.com/FoundationDB/fdb-record-layer/issues/1857)

{#release-3-3-295-0}

### 3.3.295.0

* **Breaking change** Enable incremental builds. Upgrade guava dependency to 31.1-jre. [(Issue #1868)](https://github.com/FoundationDB/fdb-record-layer/issues/1868)

{#release-3-2}

## 3.2

<h3> Features </h3>

This version of the Record Layer allows the FDB API version to be configured through the `FDBDatabaseFactory`. This means that while this version allows the client to be configured to use 7.1 features, it also supports connecting to 6.3 FDB clusters if the API version is set appropriately. Note that setting the API version does restrict the set of potential FDB server versions that can be connected to, so this configuration change should only be made if the FDB server has already been updated.
 
New index state "READABLE_UNIQUE_PENDING" - the proper way to roll this feature out is: 
1. The adopter should upgrade to the new Record Layer version and deploy the version everywhere.
2. The format version should be set READABLE_UNIQUE_PENDING_FORMAT_VERSION.
3. Only after all the possible clients are upgraded to support the new state, the adopter may set the allowPendingState on the indexing policy of new index builds. 
An index may be in this new state if it is fully built, the unique flag is set, and duplications were found during online indexing. From the code point of view, it is defined as scannable but not readable.  


<h3> Breaking Changes </h3>

The FoundationDB Java binding dependency has been updated to 7.1 with this release. This means that clients also need to update their main FDB C client to a 7.1 version. Adopters that still wish to connect to an FDB cluster running a 6.3 or 7.0 server version can do so by packaging additional FDB C clients at the appropriate version(s) using the [FDB multi-version client feature](https://apple.github.io/foundationdb/api-general.html#multi-version-client).

This release also updates downstream dependency versions. Most notably, the proto3 artifacts now require Protobuf version 3.20.1.

{#release-3-2-293-0}

### 3.2.293.0


{#release-3-2-292-0}

### 3.2.292.0

* **Bug fix** incorrect assertion of PK length fails remote fetch with fallback [(Issue #1845)](https://github.com/FoundationDB/fdb-record-layer/issues/1845)

{#release-3-2-291-0}

### 3.2.291.0

* **Feature** Support for remote fetch when common primary key is unavailable. This changes the (experimental) API in a non-backwards-compatible way - the common-primary-key is no longer required and can be calculated internally [(Issue #1805)](https://github.com/FoundationDB/fdb-record-layer/issues/1805)
* **Feature** Merge online indexer sub modules - "by records" and 'multi target by records" [(Issue #1432)](https://github.com/FoundationDB/fdb-record-layer/issues/1432)
* **Feature** Introduce JMH framework [(Issue #1157)](https://github.com/FoundationDB/fdb-record-layer/issues/1157)

{#release-3-2-290-0}

### 3.2.290.0


{#release-3-2-289-0}

### 3.2.289.0


{#release-3-2-288-0}

### 3.2.288.0

* **Bug fix** Lower the severity of error when logging incompatible index for remote fetch [(Issue #1828)](https://github.com/FoundationDB/fdb-record-layer/issues/1828)
* **Feature** Make `FDBRecordContext` remember its config [(Issue #1830)](https://github.com/FoundationDB/fdb-record-layer/issues/1830)

{#release-3-2-287-0}

### 3.2.287.0

* **Feature** Use different analyzers for different fields in one Lucene index, and enable exclusion of fields for auto-complete [(Issue #1824)](https://github.com/FoundationDB/fdb-record-layer/issues/1824)

{#release-3-2-286-0}

### 3.2.286.0

* **Feature** Cascades planning of logical group by [(Issue #1791)](https://github.com/FoundationDB/fdb-record-layer/issues/1791)

{#release-3-2-285-0}

### 3.2.285.0

* **Bug fix** Fix flaky test by allowing larger than expected scans [(Issue #1788)](https://github.com/FoundationDB/fdb-record-layer/issues/1788)
* **Performance** Reverse directory lookups can now borrow a read version from another transaction to avoid GRV costs [(Issue #1714)](https://github.com/FoundationDB/fdb-record-layer/issues/1714)
* **Feature** Query returns null for unset non-repeated fields [(Issue #1718)](https://github.com/FoundationDB/fdb-record-layer/issues/1718)
* **Feature** Emit a different KPI for each reason of index rebuilds [(Issue #1798)](https://github.com/FoundationDB/fdb-record-layer/issues/1798)
* **Feature** Trigger a log message for every index state change [(Issue #1809)](https://github.com/FoundationDB/fdb-record-layer/issues/1809)
* **Feature** Support READABLE_UNIQUE_PENDING IndexState [(Issue #1611)](https://github.com/FoundationDB/fdb-record-layer/issues/1611)

{#release-3-2-284-0}

### 3.2.284.0

* **Bug fix** Update client event parsing to handle tenant [(Issue #1802)](https://github.com/FoundationDB/fdb-record-layer/issues/1802)

{#release-3-2-283-0}

### 3.2.283.0


{#release-3-2-282-0}

### 3.2.282.0

* **Performance** A new index scan type variant has been added that make better use of existing caches in repeated executions of the same query [(Issue #1758)](https://github.com/FoundationDB/fdb-record-layer/issues/1758)

{#release-3-2-281-0}

### 3.2.281.0

* **Bug fix** Add log for fallback triggered [(Issue #1782)](https://github.com/FoundationDB/fdb-record-layer/issues/1782)

{#release-3-2-280-0}

### 3.2.280.0


{#release-3-2-279-0}

### 3.2.279.0


{#release-3-2-278-0}

### 3.2.278.0


{#release-3-2-277-0}

### 3.2.277.0


{#release-3-2-276-0}

### 3.2.276.0


{#release-3-2-275-0}

### 3.2.275.0

* **Bug fix** Fix fallback for scanIndexRecords [(Issue ##1761)](https://github.com/FoundationDB/fdb-record-layer/issues/#1761)

{#release-3-2-273-0}

### 3.2.273.0


{#release-3-2-272-0}

### 3.2.272.0

* **Bug fix** Proximity search does not works well when the term has multi-word synonyms [(Issue #1752)](https://github.com/FoundationDB/fdb-record-layer/issues/1752)
* **Feature** Index Remote Fetch for index scan methods [(Issue #1751)](https://github.com/FoundationDB/fdb-record-layer/issues/1751)

{#release-3-2-271-0}

### 3.2.271.0

* **Bug fix** Lucene auto-complete should apply the limit to the result cursor [(Issue #1745)](https://github.com/FoundationDB/fdb-record-layer/issues/1745)

{#release-3-2-270-0}

### 3.2.270.0

* **Bug fix** FDB Java dependency version updated to 7.1.10 to incorporate fixes over older 7.1 versions [(Issue #1743)](https://github.com/FoundationDB/fdb-record-layer/issues/1743)
* **Feature** Use Lucene query component to pass in the parameter for auto-complete's highlighting option [(Issue #1740)](https://github.com/FoundationDB/fdb-record-layer/issues/1740)

{#release-3-2-269-0}

### 3.2.269.0


{#release-3-2-268-0}

### 3.2.268.0


{#release-3-2-267-0}

### 3.2.267.0

* **Feature** Online Indexer: allow fallback to by-record if the previous stamp is multi-target [(Issue #1736)](https://github.com/FoundationDB/fdb-record-layer/issues/1736)

{#release-3-2-266-0}

### 3.2.266.0

* **Bug fix** Fix double counting of limits in remote fetch [(Issue #1730)](https://github.com/FoundationDB/fdb-record-layer/issues/1730)
* **Feature** Improve remote fetch fallback  to allow fallback after a few records have been returned [(Issue #1727)](https://github.com/FoundationDB/fdb-record-layer/issues/1727)
* **Feature** API version for tests changed to 7.1 [(Issue #1734)](https://github.com/FoundationDB/fdb-record-layer/issues/1734)

{#release-3-2-265-0}

### 3.2.265.0

* **Bug fix** Cascades does not reconstruct a KeyWithValue correctly [(Issue #1725)](https://github.com/FoundationDB/fdb-record-layer/issues/1725)

{#release-3-2-264-0}

### 3.2.264.0

* **Feature** Publish test jar as part of the regular distribution [(Issue #1703)](https://github.com/FoundationDB/fdb-record-layer/issues/1703)
* **Feature** UserVersionChecker should be getting RecordMetaDataProto.DataStoreInfo [(Issue #1710)](https://github.com/FoundationDB/fdb-record-layer/issues/1710)

{#release-3-2-262-0}

### 3.2.262.0

* **Bug fix** Failed no-ops no longer log at `ERROR` [(Issue #1692)](https://github.com/FoundationDB/fdb-record-layer/issues/1692)
* **Performance** Lucene auto-complete is now handled by running queries on the main index to allow it to avoid needing a separate directory [(Issue #1682)](https://github.com/FoundationDB/fdb-record-layer/issues/1682)
* **Feature** Cursors now can map updates to their continuations via the `.mapContinuation` method [(Issue #1663)](https://github.com/FoundationDB/fdb-record-layer/issues/1663)

{#release-3-2-261-0}

### 3.2.261.0

* **Performance** Lucene merge based on probability [(Issue #1676)](https://github.com/FoundationDB/fdb-record-layer/issues/1676)

{#release-3-2-260-0}

### 3.2.260.0


{#release-3-2-259-0}

### 3.2.259.0

* **Bug fix** Synchronize TransactionalRunner.close [(Issue #1659)](https://github.com/FoundationDB/fdb-record-layer/issues/1659)
* **Feature** The FDB API version can now be configured through the `FDBDatabaseFactory` [(Issue #1639)](https://github.com/FoundationDB/fdb-record-layer/issues/1639)
* **Feature** Match index hints in a query [(Issue #1671)](https://github.com/FoundationDB/fdb-record-layer/issues/1671)
* **Feature** Remote Fetch feature using FDB's getMappedRange new API [(Issue #1560)](https://github.com/FoundationDB/fdb-record-layer/issues/1560)
* **Breaking change** Extenders of StandardIndexMaintainers will inherit the scanRemoteFetch implementation. If this is not suppoted for the subclass, override the method [(Issue #1560)](https://github.com/FoundationDB/fdb-record-layer/issues/1560)

{#release-3-2-258-0}

### 3.2.258.0

* **Bug fix** FDBRecordContext::newRunner drops property storage [(Issue #1645)](https://github.com/FoundationDB/fdb-record-layer/issues/1645)

{#release-3-2-257-0}

### 3.2.257.0

* **Breaking change** The FDB dependency has been updated to require version 7.1 [(Issue #1636)](https://github.com/FoundationDB/fdb-record-layer/issues/1636)
* **Breaking change** Additional downstream dependency versions have been upgraded, including Protobuf [(Issue #1640)](https://github.com/FoundationDB/fdb-record-layer/issues/1640)

{#release-3-1}

## 3.1

<h3> Breaking Changes </h3>

This version of the Record Layer changes the Java source and target compatibility to version 11.  Downstream projects need to be aware that the byte code produced is of class file version `55.0` going forward.

{#release-3-1-256-0}

### 3.1.256.0

* **Feature** Create a transactional runner that does not retry [(Issue #1615)](https://github.com/FoundationDB/fdb-record-layer/issues/1615)

{#release-3-1-255-0}

### 3.1.255.0

* **Feature** Support auto-complete suggestions for phrases [(Issue #1630)](https://github.com/FoundationDB/fdb-record-layer/issues/1630)

{#release-3-1-254-0}

### 3.1.254.0

* **Feature** Have separate analyzer pairs for Lucene full-text search and auto-complete suggestions [(Issue #1627)](https://github.com/FoundationDB/fdb-record-layer/issues/1627)

{#release-3-1-253-0}

### 3.1.253.0

* **Performance** An optimized BlendedInfixSuggester for auto-complete suggestion, that does not store term vectors [(Issue #1624)](https://github.com/FoundationDB/fdb-record-layer/issues/1624)
* **Performance** A file sequence counter used to map file names to an internal ID by the Lucene directory implementation is now cached in memory [(Issue #1577)](https://github.com/FoundationDB/fdb-record-layer/issues/1577)

{#release-3-1-252-0}

### 3.1.252.0


{#release-3-1-251-0}

### 3.1.251.0

* **Bug fix** Scans of empty Lucene index now return an empty cursor instead of throwing and error [(Issue #1597)](https://github.com/FoundationDB/fdb-record-layer/issues/1597)
* **Feature** The `LuceneIndexMaintainer` now supports delete where operations if the filter is on the grouping columns of the index [(Issue #1582)](https://github.com/FoundationDB/fdb-record-layer/issues/1582)

{#release-3-1-250-0}

### 3.1.250.0

* **Bug fix** FDBDatabaseRunnerImpl correctly trends towards maxDelayMillis, not 0 [(Issue #1565)](https://github.com/FoundationDB/fdb-record-layer/issues/1565)

{#release-3-1-249-0}

### 3.1.249.0

* **Bug fix** Delete records where limits indexes on grouping key expressions to predicates that can be satisfied by only the grouping columns [(Issue #1583)](https://github.com/FoundationDB/fdb-record-layer/issues/1583)

{#release-3-1-248-0}

### 3.1.248.0

* **Bug fix** Blocking calls within the Lucene index maintainer implementation now use `asyncToSync` to wrap exceptions, control timeouts, and report metrics [(Issue #1571)](https://github.com/FoundationDB/fdb-record-layer/issues/1571)
* **Performance** The Lucene directory implementation now caches the complete list of files in a directory [(Issue #1575)](https://github.com/FoundationDB/fdb-record-layer/issues/1575)
* **Performance** Improve performance of chooseK algorithm by using integer counters for state management instead of Iterator heap objects [(Issue #1590)](https://github.com/FoundationDB/fdb-record-layer/issues/1590)

{#release-3-1-247-0}

### 3.1.247.0

* **Bug fix** "rebuilding index failed" does not include primary_key [(Issue #1572)](https://github.com/FoundationDB/fdb-record-layer/issues/1572)
* **Bug fix** Delete records where now handles indexes on key-with-value expressions that split at locations that are in the middle of function key expressions [(Issue #1563)](https://github.com/FoundationDB/fdb-record-layer/issues/1563)

{#release-3-1-246-0}

### 3.1.246.0

* **Feature** Lucene plans should support simple comparisons on indexed fields and fielded search [(Issue #1238)](https://github.com/FoundationDB/fdb-record-layer/issues/1238)
* **Breaking change** Adjust Lucene index to use new scan bounds [(Issue #1517)](https://github.com/FoundationDB/fdb-record-layer/issues/1517)
* **Breaking change** Lucene index entry grouping key consistency [(Issue #1528)](https://github.com/FoundationDB/fdb-record-layer/issues/1528)
* **Breaking change** Lucene specific code should be in the lucene module [(Issue #1529)](https://github.com/FoundationDB/fdb-record-layer/issues/1529)

{#release-3-1-244-0}

### 3.1.244.0

* **Feature** Type system for Values [(Issue #1545](https://github.com/FoundationDB/fdb-record-layer/issues/1545)

{#release-3-1-243-0}

### 3.1.243.0

* **Feature** Index scrubber - return the count of bad entries found [(Issue #1547)](https://github.com/FoundationDB/fdb-record-layer/issues/1547)
* **Feature** Allow scrubbing of non-"value" indexes [(Issue #1551)](https://github.com/FoundationDB/fdb-record-layer/issues/1551)

{#release-3-1-242-0}

### 3.1.242.0


{#release-3-1-241-0}

### 3.1.241.0


{#release-3-1-240-0}

### 3.1.240.0


{#release-3-1-239-0}

### 3.1.239.0


{#release-3-1-238-0}

### 3.1.238.0

* **Feature** Support custom additional synonyms. This introduces a new SynonymMapRegistry.
New synonym maps should implement `SynonymMapConfig`. See example `EnglishSynonymMap`.

{#release-3-1-237-0}

### 3.1.237.0


{#release-3-1-236-0}

### 3.1.236.0


{#release-3-1-235-0}

### 3.1.235.0

* **Feature** Reconsider IndexMaintainer.scan signature [(Issue #1506)](https://github.com/FoundationDB/fdb-record-layer/issues/1506)

{#release-3-1-234-0}

### 3.1.234.0


{#release-3-1-233-0}

### 3.1.233.0


{#release-3-1-232-0}

### 3.1.232.0

* **Feature** Expose IndexQueryabilityFilter for Aggregate planning [(Issue #1520)](https://github.com/FoundationDB/fdb-record-layer/issues/1520)
* **Breaking change** As part of [(Issue #1520)](https://github.com/FoundationDB/fdb-record-layer/issues/1520) implementers
of `FDBRecordStoreBase` need to implement a new overload of `getSnapshotRecordCountForRecordType` and `evaluateAggregateFunction`
that takes an `IndexQueryabilityFilter`. In addition some methods on `IndexFunctionHelper` and `ComposedBitmapIndexAggregate`
now take an `IndexQueryabilityFilter`; to preserve backwards compatibility, if all indexes are valid,
`IndexQueryabilityFilter.TRUE` can be used.

{#release-3-1-231-0}

### 3.1.231.0

* **Feature** Support auto complete suggestions for Lucene search [(Issue #1504)](https://github.com/FoundationDB/fdb-record-layer/issues/1504)

{#release-3-1-228-0}

### 3.1.228.0

* **Feature** Chooser and Comparator plans [(Issue #1471)](https://github.com/FoundationDB/fdb-record-layer/issues/1471)
* **Feature** Handle Comparator plan with keys that resolve to repeated fields [(Issue #1501)](https://github.com/FoundationDB/fdb-record-layer/issues/1501)
* **Breaking change** As part of a refactoring of log keys, the log key `LogMessageKeys.ORIGINAL_DATA_SIZE` now displays as `original_data_size` instead of `original_data-size` and a typo has been fixed in the name of `LogMessageKeys.DIRECTORY` (from `DIRECTOY`) [(Issue #1500)](https://github.com/FoundationDB/fdb-record-layer/issues/1500)

{#release-3-1-227-0}

### 3.1.227.0

* **Breaking change** Clean up LuceneDocumentFromRecord. Changes definition format for full-text fields; indexes will need to be redefined and rebuilt. [(Issue #1235)](https://github.com/FoundationDB/fdb-record-layer/issues/1235)

{#release-3-1-226-0}

### 3.1.226.0


{#release-3-1-224-0}

### 3.1.224.0

* **Bug fix** Use 2 separate analyzers for indexing time and query time in LuceneIndexMaintainer [(Issue #1486)](https://github.com/FoundationDB/fdb-record-layer/issues/1486)
* **Feature** Suppor synonym for Lucene indexing [(Issue #1488)](https://github.com/FoundationDB/fdb-record-layer/issues/1488)

{#release-3-1-223-0}

### 3.1.223.0

* **Feature** Passing properties configured by adopter into FDBRecordContext [(Issue #1478)](https://github.com/FoundationDB/fdb-record-layer/issues/1478)
* Online Indexer: add time limit to OnlineIndexer.Config [(Issue #1459)](https://github.com/FoundationDB/fdb-record-layer/issues/1459)
* **Breaking change** Support compression for Lucene data. Backwards compatibility is not supported, so upgrading requires rebuilding Lucene indexes during which search requests cannot be completed. [(Issue #1466)](https://github.com/FoundationDB/fdb-record-layer/issues/1466)

{#release-3-1-222-0}

### 3.1.222.0

* **Feature** Make QueryPlanResult and QueryPlanInfo immutable [(Issue #1456)](https://github.com/FoundationDB/fdb-record-layer/issues/1456)
* **Breaking change** Up java source and target compatibility to 11 [(Issue #1454)](https://github.com/FoundationDB/fdb-record-layer/issues/1454)
* **Breaking change** Codec with a few optimizations for speeding up compound files sitting on FoundationDB. Backwards compatibility is not supported, so rebuilding Lucene indexes with shutting down search requests handling is needed for transition. [(Issue #1457)](https://github.com/FoundationDB/fdb-record-layer/issues/1457)

{#release-3-0}

## 3.0

<h3> Breaking Changes </h3>

This version of the Record Layer removes some legacy elements of the API that were deprecated in previous releases. Most notably, it removes the methods on the `RecordCursor` interface that were compatible with Java `Iterator`s. That API was deprecated in version [2.6](#26) to make it easier for adopters to reason about continuations in asynchronous code by associating each value returned by the cursor with that value's continuation. Adopters still using the deprecated API can either use the `onNext()` and `getNext()` methods on the `RecordCursor` interface or call `asIterator()` to get a `RecordCursorIterator`, which retains compatibility with the `Iterator` interface.

Another, smaller change that has been made is that by default, new indexes added to existing stores (that cannot be built in-line) are now initialized with a `DISABLED` `IndexState` whereas the index used default to a `WRITE_ONLY` state. This means that any records written to the record store prior to the index being built will not perform any I/O to update the index, which is effectively wasted work. However, all indexes must be put in the `WRITE_ONLY` state while they are being built in order to ensure that any updates to the index during the build are captured. This is something that the `OnlineIndexer` should be able to handle automatically for most users, but users of the `ERROR_IF_DISABLED_CONTINUE_IF_WRITE_ONLY` index state precondition may start seeing additional `RecordCoreStorageException`s with the message "Attempted to build non-write-only index" when attempting to build an index. That `IndexStatePrecondition` is not reccommended, however, and users should switch over to using a different `IndexStatePrecondition` (like the default index state precondition, `BUILD_IF_DISABLED_CONTINUE_IF_WRITE_ONLY`) instead or explicitly set the index state on the index to `WRITE_ONLY` prior to building the index. Users can also replicate the old behavior by supplying a `UserVersionChecker` implementation with an appropriate implementation of `needRebuildIndex` to the `FDBRecordStore.Builder`.

{#release-3-0-221-0}

### 3.0.221.0

* **Bug fix** allow planner rules to be disabled via planner configuration [(Issue #1445)](https://github.com/FoundationDB/fdb-record-layer/issues/1445)

{#release-3-0-220-0}

### 3.0.220.0

* InstrumentedTransaction: Distinguish reads from range_reads and deletes from range_deletes [(Issue #1435)](https://github.com/FoundationDB/fdb-record-layer/issues/1435)

{#release-3-0-219-0}

### 3.0.219.0

* **Bug fix** Uniqueness violations encountered in new indexes built during store opening times now fail the index build [(Issue #1371)](https://github.com/FoundationDB/fdb-record-layer/issues/1371)
* **Feature** Streaming aggregate operator implementation [(Issue #1376)](https://github.com/FoundationDB/fdb-record-layer/issues/1376)
* **Feature** Online Indexer: support multi target indexing [(Issue #1398)](https://github.com/FoundationDB/fdb-record-layer/issues/1398)

{#release-3-0-218-0}

### 3.0.218.0

* **Feature** Added store timers to track compression efficacy [(Issue #1412)](https://github.com/FoundationDB/fdb-record-layer/issues/1412)

{#release-3-0-217-0}

### 3.0.217.0


{#release-3-0-216-0}

### 3.0.216.0

* **Feature** Publish per-transaction I/O metrics and commit failure metrics [(Issue #1402)](https://github.com/FoundationDB/fdb-record-layer/issues/1402)

{#release-3-0-215-0}

### 3.0.215.0


{#release-3-0-214-0}

### 3.0.214.0

* **Bug fix** Fix potential null recordTypeKey in RecordType.getRecordTypeKeyTuple() [(Issue #1395)](https://github.com/FoundationDB/fdb-record-layer/issues/1395)
* **Feature** integrate boolean normalization into planning process [(Issue #1301)](https://github.com/FoundationDB/fdb-record-layer/issues/1301)
* Index Scrubber: missing index entry”: Add the (virtual) missing index’s key to the log message [(Issue #1392)](https://github.com/FoundationDB/fdb-record-layer/issues/1392)

{#release-3-0-213-0}

### 3.0.213.0

* **Bug fix** Protect against corrupt input in GeophileQueryTest [(Issue #1377)](https://github.com/FoundationDB/fdb-record-layer/issues/1377)

{#release-3-0-212-0}

### 3.0.212.0


{#release-3-0-211-0}

### 3.0.211.0


{#release-3-0-210-0}

### 3.0.210.0

* **Bug fix** relax conditions enforced in ImplementInUnionRule [(Issue #1369)](https://github.com/FoundationDB/fdb-record-layer/issues/1369)
*OnlineIndexScrubberTest.testScrubberLimits - reduce number of records [(Issue #1363)](https://github.com/FoundationDB/fdb-record-layer/issues/1363)
* OnlineIndexScrubber: clear ranges when exhausted [(Issue #1367)](https://github.com/FoundationDB/fdb-record-layer/issues/1367)
* **Feature** Prototype non-index sorting [(Issue #1161)](https://github.com/FoundationDB/fdb-record-layer/issues/1161)

{#release-3-0-209-0}

### 3.0.209.0


{#release-3-0-208-0}

### 3.0.208.0


{#release-3-0-207-0}

### 3.0.207.0


{#release-3-0-206-0}

### 3.0.206.0

* OnlineIndexerIndexFromIndexTest.testIndexFromIndexPersistentContinueRebuildWhenTypeStampChange timeout failures [(Issue #1267)](https://github.com/FoundationDB/fdb-record-layer/issues/1267)

{#release-3-0-205-0}

### 3.0.205.0

* **Feature** Cascades planner can plan IN as a dynamic UNION [(Issue #1339)](https://github.com/FoundationDB/fdb-record-layer/issues/1339)
* **Breaking change** InUnion uses a different plan hash [(Issue #1339)](https://github.com/FoundationDB/fdb-record-layer/issues/1339)

{#release-3-0-204-0}

### 3.0.204.0


{#release-3-0-203-0}

### 3.0.203.0


{#release-3-0-202-0}

### 3.0.202.0

* Index scrubber: log warnings when repair is not allowed [(Issue #1345)](https://github.com/FoundationDB/fdb-record-layer/issues/1345)
* Use IndexingPolicy instead of indexStatePrecondition [(Issue #1336)](https://github.com/FoundationDB/fdb-record-layer/issues/1336)

{#release-3-0-201-0}

### 3.0.201.0

* **Feature** Indexes can now be marked as being replaced by other indexes [(Issue #1315)](https://github.com/FoundationDB/fdb-record-layer/issues/1315)

{#release-3-0-200-0}

### 3.0.200.0


{#release-3-0-199-0}

### 3.0.199.0


{#release-3-0-198-0}

### 3.0.198.0


{#release-3-0-197-0}

### 3.0.197.0

* **Feature** PlanOrderingKey for Intersection / (ordered) Union [(Issue #1319)](https://github.com/FoundationDB/fdb-record-layer/issues/1319)
* **Feature** `AutoContinuingCursor` continues on retriable exceptions [(Issue #1328)](https://github.com/FoundationDB/fdb-record-layer/issues/1328)
* **Feature** Validate and repair LocatableResolver mappings [(Issue #1316)](https://github.com/FoundationDB/fdb-record-layer/issues/1316)
* **Feature** Provide a method to clean readable indexes build data [(Issue #1334)](https://github.com/FoundationDB/fdb-record-layer/issues/1334)

{#release-3-0-196-0}

### 3.0.196.0


{#release-3-0-195-0}

### 3.0.195.0


{#release-3-0-194-0}

### 3.0.194.0


{#release-3-0-193-0}

### 3.0.193.0


{#release-3-0-192-0}

### 3.0.192.0

* **Bug fix** Fix a typo in DataAccessRule.comparisonKey() [(Issue #1324)](https://github.com/FoundationDB/fdb-record-layer/issues/1324)
* **Feature** Added RecordCursor.asList() with continuation support [(Issue #1307)](https://github.com/FoundationDB/fdb-record-layer/issues/1307)

{#release-3-0-191-0}

### 3.0.191.0

* **Bug fix** IN that cannot be made into OR with incompatible sort gets stack overflow [(Issue #1283)](https://github.com/FoundationDB/fdb-record-layer/issues/1283)
* **Feature** IN join with Union instead of concat [(Issue #1286)](https://github.com/FoundationDB/fdb-record-layer/issues/1286)

{#release-3-0-190-0}

### 3.0.190.0

* **Bug fix** Index scrubber should consider record filtering [(Issue #1313)](https://github.com/FoundationDB/fdb-record-layer/issues/1313)
* **Feature** Allow stores to check the total size (in bytes) when determining index states rather than the number of records [(Issue #1239)](https://github.com/FoundationDB/fdb-record-layer/issues/1239)

{#release-3-0-189-0}

### 3.0.189.0


{#release-3-0-188-0}

### 3.0.188.0

* **Feature** Method to convert to ByteString in RecordCursorContinuation [(Issue #1299)](https://github.com/FoundationDB/fdb-record-layer/issues/1299)
* **Feature** FDB server request tracing is now exposed through one of the context configuration options [(Issue #1304)](https://github.com/FoundationDB/fdb-record-layer/issues/1304)

{#release-3-0-187-0}

### 3.0.187.0

* **Feature** Add indexing validation & repair [(Issue #1266)](https://github.com/FoundationDB/fdb-record-layer/issues/1266)

{#release-3-0-186-0}

### 3.0.186.0

* **Bug fix** Scanning a record store with split records and a scan limit could sometimes result in errors with the message `attempted to return a result with NoNextReason of SOURCE_EXHAUSTED but a non-end continuation` [(Issue #1294)](https://github.com/FoundationDB/fdb-record-layer/issues/1294)

{#release-3-0-185-0}

### 3.0.185.0

* **Feature** Multi-valued queryable functions [(Issue #1289)](https://github.com/FoundationDB/fdb-record-layer/issues/1289)

{#release-3-0-184-0}

### 3.0.184.0

* **Bug fix** OneOfThemWithComparison.withOtherComparison lost emptyMode [(Issue #1284)](https://github.com/FoundationDB/fdb-record-layer/issues/1284)

{#release-3-0-183-0}

### 3.0.183.0

* **Feature** Define query compatibility using store state and pre-bound parameters [(Issue #1275)](https://github.com/FoundationDB/fdb-record-layer/issues/1275)
* **Breaking change** IndexQueryabilityFilter is not a functional interface anymore [(Issue #1275)](https://github.com/FoundationDB/fdb-record-layer/issues/1275)

{#release-3-0-182-0}

### 3.0.182.0

* **Bug fix** The `AutoService` annotations are no longer retained at in published jars as was the case prior to [3.0.181.0](#301810) [(Issue #1281)](https://github.com/FoundationDB/fdb-record-layer/issues/1281)

{#release-3-0-181-0}

### 3.0.181.0

* **Feature** Methods to estimate the size of a record store are now exposed [(Issue #1229)](https://github.com/FoundationDB/fdb-record-layer/issues/1229)
* **Breaking change** The iterator style `RecordCursor` API is removed [(Issue #1136)](https://github.com/FoundationDB/fdb-record-layer/issues/1136)
* **Breaking change** The `RecordCursor::limitTo` method has been removed in favor of `RecordCursor::limitRowsTo` [(Issue #1189)](https://github.com/FoundationDB/fdb-record-layer/issues/1189)
* **Breaking change** The `RecordCursor::orElse` and `RecordCursor::flatMapPipelined` methods have been removed in favor of variants that allow for continuations to be correctly handled [(Issue #1189)](https://github.com/FoundationDB/fdb-record-layer/issues/1189)
* **Breaking change** Remove non-controversial deprecated methods [(Issue #1191)](https://github.com/FoundationDB/fdb-record-layer/issues/1191)
* **Breaking change** Indexes on existing stores will now default to the `DISABLED` `IndexState` instead of `WRITE_ONLY` if they cannot be built inline [(Issue #1213)](https://github.com/FoundationDB/fdb-record-layer/issues/1213)
* **Breaking change** Increased the versions of our dependencies, including Protobuf (to 3.15.6) and Guava (to 30.1-jre) [(Issue #1193)](https://github.com/FoundationDB/fdb-record-layer/issues/1193)
* **Breaking change** Requires a minimum FoundationDB client and server version of 6.3 [(Issue #1201)](https://github.com/FoundationDB/fdb-record-layer/issues/1201)

{#release-2-10}

## 2.10

<h3> Breaking Changes </h3>

In this release, the various implementations of the `RecordQueryPlan` interface have  moved to API stability level `INTERNAL`. This means that individual implementations may change without notice. Clients that are not creating `RecordQueryPlan` objects directly (but instead using the planner to create plans) should not be affected.

{#release-2-10-180-0}

### 2.10.180.0

* **Bug fix** LiteralKeyExpression should ignore Value for planHash and queryHash [(Issue #1273)](https://github.com/FoundationDB/fdb-record-layer/issues/1273)

{#release-2-10-179-0}

### 2.10.179.0

* **Bug fix** Uses of FDBDatabaseRunner include logging details for exception logging [(Issue #1255)](https://github.com/FoundationDB/fdb-record-layer/issues/1255)
* **Bug fix** Passing a `RecordContext` to a `LocatableResolver` could fail with a non-retriable error when comparing committed and non-committed data in an in-memory cache [(Issue #1258)](https://github.com/FoundationDB/fdb-record-layer/issues/1258)

{#release-2-10-178-0}

### 2.10.178.0


{#release-2-10-177-0}

### 2.10.177.0

* Add indexing method to build 'index online log' message [(Issue #1242)](https://github.com/FoundationDB/fdb-record-layer/issues/1242)

{#release-2-10-169-0}

### 2.10.169.0

* **Feature** Rebuild index when prev by-index continuation isn't possible [(Issue #1232)](https://github.com/FoundationDB/fdb-record-layer/issues/1232)

{#release-2-10-168-0}

### 2.10.168.0

* **Feature** Indexing refactor: change OnlineIndexer.IndexFromIndexPolicy to a general OnlineIndexer.IndexingPolicy [(Issue #1223)](https://github.com/FoundationDB/fdb-record-layer/issues/1223)

{#release-2-10-167-0}

### 2.10.167.0


{#release-2-10-166-0}

### 2.10.166.0

* **Feature** Indexing: Handle the case of requested method mismatches a previous session. Options are: use previous, rebuild, and error [(Issue #1198)](https://github.com/FoundationDB/fdb-record-layer/issues/1198)

{#release-2-10-165-0}

### 2.10.165.0

* **Bug fix** allow NULL_UNIQUE as a stand-in for fields that are used to compute covering index optimizations [(Issue #1220)](https://github.com/FoundationDB/fdb-record-layer/issues/1220)
* **Feature** Indexing: log throttle delay [(Issue #1218)](https://github.com/FoundationDB/fdb-record-layer/issues/1218)

{#release-2-10-164-0}

### 2.10.164.0


{#release-2-10-163-0}

### 2.10.163.0


{#release-2-10-162-0}

### 2.10.162.0

* **Bug fix** Planner's key from index should include primary keys [(Issue #1138)](https://github.com/FoundationDB/fdb-record-layer/issues/1138)
* **Performance** RecordQueryPlanner.getKeyForMerge can build redundant merge keys [(Issue #1154)](https://github.com/FoundationDB/fdb-record-layer/issues/1154)
* **Feature** Need a way to tell whether the result of planning a query is only sorted by the requested keys [(Issue #1155)](https://github.com/FoundationDB/fdb-record-layer/issues/1155)

{#release-2-10-161-0}

### 2.10.161.0

* **Bug fix** represent an aggregation function as using a set of aggregation keys [(Issue #1175)](https://github.com/FoundationDB/fdb-record-layer/issues/1175)
* **Bug fix** `GroupingValidator` only does one level of nesting [(Issue #1172)](https://github.com/FoundationDB/fdb-record-layer/issues/1172)
* **Feature** Add QueryPlanResult to hold planned query and PlanInfo. [(Issue #1176)](https://github.com/FoundationDB/fdb-record-layer/issues/1176)
* **Feature** Rank by grouped map-like values [(Issue #1183)](https://github.com/FoundationDB/fdb-record-layer/issues/1183)
* **Feature** `VersionstampSaveBehavior.IF_PRESENT` allows the user to specify that a record should be saved with a version only if one is explicitly provided [(Issue #958)](https://github.com/FoundationDB/fdb-record-layer/issues/958)

{#release-2-10-160-0}

### 2.10.160.0

* **Bug fix** `RecordQueryPlanner.AndWithThenPlanner.planChild` does not have a case like `planAndWithNesting` [(Issue #1140)](https://github.com/FoundationDB/fdb-record-layer/issues/1140)
* **Bug fix** Covering check when chosen index has duplicate fields [(Issue #1139)](https://github.com/FoundationDB/fdb-record-layer/issues/1139)
* **Bug fix** `LiteralKeyExpression` fails `hasProperInterfaces` [(Issue #1152)](https://github.com/FoundationDB/fdb-record-layer/issues/1152)
* **Bug fix** `@DualPlannerTest` does not distinguish tests [(Issue #1150)](https://github.com/FoundationDB/fdb-record-layer/issues/1150)
* **Performance** represent an aggregation function using a set of aggregation keys rather than a KeyExpression [(Issue #1175)](https://github.com/FoundationDB/fdb-record-layer/issues/1175)

{#release-2-10-159-0}

### 2.10.159.0

* **Bug fix** Fix LiteralKeyExpression hash code [(Issue #1066)](https://github.com/FoundationDB/fdb-record-layer/issues/1066)
* **Bug fix** Stable plan from cost perspective [(Issue #1148)](https://github.com/FoundationDB/fdb-record-layer/issues/1148)

{#release-2-10-158-0}

### 2.10.158.0

* **Feature** Allow creating a target index by iterating a source index of the same type [(Issue #1078)](https://github.com/FoundationDB/fdb-record-layer/issues/1078)
* **Feature** Add persistent continuation and parallel indexing to indexing by index [(Issue #1107)](https://github.com/FoundationDB/fdb-record-layer/issues/1107)

{#release-2-10-157-0}

### 2.10.157.0

* **Feature** Add configuration for Cascades planner, protect from queue explosion and infinite loop, use interface instead of RecordQueryPlanner [(Issue #1126)](https://github.com/FoundationDB/fdb-record-layer/issues/1126)

{#release-2-10-156-0}

### 2.10.156.0

* No changes from version [2.10.155.0](#2101550)

{#release-2-10-155-0}

### 2.10.155.0

* **Feature** Certain system keys are exposed through the new `FDBSystemOperations` API [(Issue #949)](https://github.com/FoundationDB/fdb-record-layer/issues/949)
* **Performance** Query plan costing model is adjusted to not prefer full record scans over index scans with the same residual filters [(Issue #1130)](https://github.com/FoundationDB/fdb-record-layer/issues/1130)

{#release-2-10-154-0}

### 2.10.154.0

* **Bug fix** Scanned records counter was not cleared properly when clearing the index [(Issue #1115)](https://github.com/FoundationDB/fdb-record-layer/issues/1115)
* **Bug fix** Fix the instruction document of building Record Layer [(Issue #1061)](https://github.com/FoundationDB/fdb-record-layer/issues/1061)
* **Feature** Permuted grouped aggregate [(Issue #1085)](https://github.com/FoundationDB/fdb-record-layer/issues/1085)
* **Feature** integrated index matching and planning in the Cascades planner [(Issue #1083)](https://github.com/FoundationDB/fdb-record-layer/issues/1083)
* **Feature** Implement QueryHash to identify created queries and match them to generated plans [(Issue #1091)](https://github.com/FoundationDB/fdb-record-layer/issues/1091)
* **Breaking change** The addition of QueryHashable and the implementation of it by various classes will force existing extenders of some classes to implement the queryHash() method [(Issue #1091)](https://github.com/FoundationDB/fdb-record-layer/issues/1091)

{#release-2-10-151-0}

### 2.10.151.0


{#release-2-10-150-0}

### 2.10.150.0

* **Feature** Count indexes can be cleared when decremented to zero [(Issue #737)](https://github.com/FoundationDB/fdb-record-layer/issues/737)

{#release-2-10-149-0}

### 2.10.149.0

* **Performance** Improvement: OnlineIndexer: Add index name to "build index online" log message [(Issue #1081)](https://github.com/FoundationDB/fdb-record-layer/issues/1081)
* **Feature** Implement different kinds of planHash for use with plan hash that ignores literals [(Issue #1072)](https://github.com/FoundationDB/fdb-record-layer/issues/1072)
* **Breaking change** planHash() is now a default method implementation in PlanHashable, delegating to planHash(PlanHashKind). As a result, code will have to be recompiled to use this default [(Issue #1072)](https://github.com/FoundationDB/fdb-record-layer/issues/1072)

{#release-2-10-148-0}

### 2.10.148.0

* **Feature** General index matching framework and mechanics needed for the new planner implementation. [(Issue #1026)](https://github.com/FoundationDB/fdb-record-layer/issues/1026)

{#release-2-10-147-0}

### 2.10.147.0

* **Bug fix** "make unbuilt index readable" exception blocks opening a record store [(Issue #1054)](https://github.com/FoundationDB/fdb-record-layer/issues/1054)
* **Feature** Allow degenerate composed bitmaps from single index [(Issue #1068)](https://github.com/FoundationDB/fdb-record-layer/issues/1068)

{#release-2-10-146-0}

### 2.10.146.0

* **Feature** Composed bitmaps from map-like fields [(Issue #1057)](https://github.com/FoundationDB/fdb-record-layer/issues/1057)

{#release-2-10-145-0}

### 2.10.145.0

* **Bug fix** Record scans with a time limit could result in errors or missing versions [(Issue #1046)](https://github.com/FoundationDB/fdb-record-layer/issues/1046)
* **Feature** Support checking whether or not an index is being built [(Issue #1043)](https://github.com/FoundationDB/fdb-record-layer/issues/1043)

{#release-2-10-144-0}

### 2.10.144.0

* **Bug fix** Need grouping / grouped key canonical form [(Issue #1052)](https://github.com/FoundationDB/fdb-record-layer/issues/1052)
* **Performance** preloadRecordAsync() caches negative results [(Issue #1048)](https://github.com/FoundationDB/fdb-record-layer/issues/1048)

{#release-2-10-142-0}

### 2.10.142.0

* **Bug fix** IndexFunctionHelper.getGroupedKey / getGroupingKey can get array bounds error [(Issue #1050)](https://github.com/FoundationDB/fdb-record-layer/issues/1050)

{#release-2-10-141-0}

### 2.10.141.0

* **Performance** Covering filter optimizations and index-applicable filters are now considered as advantageous during planning [(Issue #1039)](https://github.com/FoundationDB/fdb-record-layer/issues/1039)

{#release-2-10-140-0}

### 2.10.140.0

* **Bug fix** Sampled key read operation can log a lot [(Issue #1020)](https://github.com/FoundationDB/fdb-record-layer/issues/1020)
* **Feature** FDB client run-loop profiling can be enabled on the `FDBDatabaseFactory` [(Issue #1041)](https://github.com/FoundationDB/fdb-record-layer/issues/1041)

{#release-2-10-139-0}

### 2.10.139.0


{#release-2-10-138-0}

### 2.10.138.0

* **Bug fix** Resolves concurrency issue in executing plans with delayed record fetches in multi-threaded environments [(Issue #1024)](https://github.com/FoundationDB/fdb-record-layer/issues/1024)

{#release-2-10-137-0}

### 2.10.137.0

* **Bug fix** Requested full text fields always contain the full text, not just a single token [(Issue #1017)](https://github.com/FoundationDB/fdb-record-layer/issues/1017)
* **Performance** Covering filter optimizations can now be performed below union, intersection, and distinct operators [(Issue #1016)](https://github.com/FoundationDB/fdb-record-layer/issues/1016)
* **Feature** Avoid repeating index endpoints conflicts [(Issue #1019)](https://github.com/FoundationDB/fdb-record-layer/issues/1019)

{#release-2-10-136-0}

### 2.10.136.0

* **Feature** BITMAP_VALUE index cursors can be bit-wise merged [(Issue #1012)](https://github.com/FoundationDB/fdb-record-layer/issues/1012)
* **Breaking change** Result type of planCoveringAggregateIndex has changed, requiring a recompile of callers [(Issue #1012)](https://github.com/FoundationDB/fdb-record-layer/issues/1012)

{#release-2-10-135-0}

### 2.10.135.0

* **Bug fix** OnlineIndexer does not backoff properly when it retries [(Issue #1007)](https://github.com/FoundationDB/fdb-record-layer/issues/1007)
* **Feature** Bitmap value indexes [(Issue #1010)](https://github.com/FoundationDB/fdb-record-layer/issues/1010)
* **Breaking change** Several API changes in `RecordQueryPlan` implementors, which are also now `INTERNAL` APIs. [(Issue #987)](https://github.com/FoundationDB/fdb-record-layer/issues/987)

{#release-2-9}

## 2.9

<h3> Breaking Changes </h3>

This version of the Record Layer requires a FoundationDB server version of at least version 6.2. Attempting to connect to older versions may result in the client hanging when attempting to connect to the database.

Additionally, builds for the project now require JDK 11. The project is still targetting JDK 1.8 for both source and binary compatibility, so projects importing the library that have not yet upgraded to the newer JDK should still be able to import the project as before, but developers may need to update their local development environment if they have not already done so.

`FDBRecordStore` does not have `addUniquenessCheck` anymore, which is replaced by `checkUniqueness` in `StandardIndexMaintainer` now; `IndexMaintainer` does not have `updateUniquenessViolations` anymore, which is replaced by `addUniquenessViolation` and `removeUniquenessViolationsAsync` in `StandardIndexMaintainer` now; `StandardIndexMaintainer` now has `updateOneKeyAsync` in place of `updateOneKey` .

`OrElseCursor` now uses a structured continuation instead of the previous pass-through style. This breaks the continuations of all `OrElseCursor`s from previous builds. Furthermore, the fluent `RecordCursor.orElse()` method is deprecated in favor of a static method that also takes a continuation.

{#release-2-9-134-0}

### 2.9.134.0

* **Performance** Union, intersection, and distinct operations can now be applied to index entries before fetching the primary record [(Issue #991)](https://github.com/FoundationDB/fdb-record-layer/issues/991)

{#release-2-9-133-0}

### 2.9.133.0

* **Performance** Better to scan with OR filter than to Union multiple identical scans with individual filters [(Issue #1004)](https://github.com/FoundationDB/fdb-record-layer/issues/1004)
* **Performance** Some filters can be performed with covering index scan's partial record [(Issue #1000)](https://github.com/FoundationDB/fdb-record-layer/issues/1000)

{#release-2-9-131-0}

### 2.9.131.0


{#release-2-9-130-0}

### 2.9.130.0

* **Bug fix** Avoid excessively long keys/values logged during assertion checks [(Issue #989)](https://github.com/FoundationDB/fdb-record-layer/issues/989)
* **Feature** BooleanNormalizer could eliminate some redundant disjuncts [(Issue #993)](https://github.com/FoundationDB/fdb-record-layer/issues/993)
* **Feature** OnlineIndexer limits amount of work by transaction size [(Issue #703)](https://github.com/FoundationDB/fdb-record-layer/issues/703)

{#release-2-9-129-0}

### 2.9.129.0

* **Performance** Fixes #977: RecordMetaData#recordTypesForIndex is N^2 with Universal index probing [(Issue #977)](https://github.com/FoundationDB/fdb-record-layer/issues/977)

{#release-2-9-128-0}

### 2.9.128.0

* **Feature** FDBDatabaseRunner should use FDBRecordContextConfig more [(Issue #983)](https://github.com/FoundationDB/fdb-record-layer/issues/983)
* **Feature** Get rid of finalizer [(Issue #985)](https://github.com/FoundationDB/fdb-record-layer/issues/985)

{#release-2-9-127-0}

### 2.9.127.0

* **Bug fix** Event analysis is fooled by incomplete version stamps [(Issue #980)](https://github.com/FoundationDB/fdb-record-layer/issues/980)
* **Performance** Fixes #962: Reuse Ciphers vs. creating them new each time... [(Issue #962)](https://github.com/FoundationDB/fdb-record-layer/issues/962)

{#release-2-9-126-0}

### 2.9.126.0

* **Bug fix** False positive of uniqueness violations prevents building indexes [(Issue #901)](https://github.com/FoundationDB/fdb-record-layer/issues/901)
* **Bug fix** Incomplete record versions are no longer cached in a way that can lead to cache entries for one record store polluting the values for another [(Issue #952)](https://github.com/FoundationDB/fdb-record-layer/issues/952)
* **Bug fix** `OrElseCursor` properly support continuations when using the else branch [(Issue #974)](https://github.com/FoundationDB/fdb-record-layer/issues/974)
* **Breaking change** Requires a minimum FoundationDB client and server version of 6.2 [(Issue #702)](https://github.com/FoundationDB/fdb-record-layer/issues/702)
* **Breaking change** Builds now require JDK 11 [(Issue #910)](https://github.com/FoundationDB/fdb-record-layer/issues/910)
* **Breaking change** `FDBRecordStore` does not have `addUniquenessCheck` anymore, which is replaced by `checkUniqueness` in `StandardIndexMaintainer` now; `IndexMaintainer` does not have `updateUniquenessViolations` anymore, which is replaced by `addUniquenessViolation` and `removeUniquenessViolationsAsync` in `StandardIndexMaintainer` now; `StandardIndexMaintainer` now has `updateOneKeyAsync` in replace of `updateOneKey` [(Issue #901)](https://github.com/FoundationDB/fdb-record-layer/issues/901)
* **Breaking change** Methods interacting with the local version cache on an `FDBRecordContext` have been removed as they were previously unsafe and should have been internal only [(Issue #952)](https://github.com/FoundationDB/fdb-record-layer/issues/952)
* **Breaking change** `OrElseCursor` has a new continuation format that is incompatible with the previous continuation format [(Issue #974)](https://github.com/FoundationDB/fdb-record-layer/issues/974)
* **Breaking change** Guava and protobuf dependency versions have been upgraded to 29.0 and 3.12.2 respectively [(Issue #967)](https://github.com/FoundationDB/fdb-record-layer/issues/967)

{#release-2-8}

## 2.8

<h3> Features </h3>

The `FDBRecordStore` can now use the global meta-data key that was added to FoundationDB in version 6.1 to cache state that otherwise must be read from the database at store initialization time. When opening any record store, the user can supply an instance of the new `MetaDataVersionStampStoreStateCache` class. (Alternatively, the `FDBDatabase` can be configured with a `MetaDataVersionStampStoreStateCache` that will be shared by all record stores opened using that database.) This class uses the value of the cluster's global meta-data key to detect if cache entries are stale, and it will invalidate older entries whenever the value of that key changes.

This cache invalidation strategy is safe as record stores can now be configured to update the global meta-data version key whenever any of the cached information is changed. To do so, the user must configure their record store to have cacheable meta-data by calling `setStoreStateCacheability(true)`. The record store will then update the global meta-data key whenever the cached state changes. If the record store has not been so configured, then the `MetaDataVersionStampStoreStateCache` will *not* cache the store initialization information in memory, so opening the store will require re-reading this information from the database each time the store is opened.

If the client is only accessing a small number of record stores on each cluster, then using the `MetaDataVersionStampStoreStateCache` can speed up record store initialization time as most record stores should now be able to be opened without reading anything from the database. Additionally, enabling this feature can help with users facing scalability problems on large record stores if loading this information at store creation time becomes a performance bottleneck. However, note that if there are many record stores coexisting on the same cluster, enabling this feature on all record stores may cause the meta-data key to change with high frequency, and it can degrage the effectiveness of the cache. Users are therefore encouraged to consider carefully which record stores require this feature and which ones do not before enabling it.

Additionally, each record store now allows users to set custom fields in the store header. For background, every record store includes one extra message stored in a special location with extra information about the record store that the Record Layer uses to control behavior when manipulating that record store. For example, it includes the version of the `RecordMetaData` that was used the last time the record store was accessed. The header is then read every time a record store is opened, and then it can be used to detect if, for example, the meta-data verion has changed and new index builds need to be scheduled. (There are also ways of caching this information in a way that is transactionally consistent with the Record Store itself to avoid creating a performance bottleneck. See: [Issue #537](https://github.com/FoundationDB/fdb-record-layer/issues/537).) The new feature adds a mechanism for the user to set those fields with data that the user may want to update transactionally with the data but that they do not want to pay the cost of performing an additional read against the database with every operation. For example, sample use cases might include:

* Adding a flag to indicate whether a migration of data from an older record type to a newer type has completed, and then using this flag to control whether the old record type or the new record type is queried.
* Information about the history of the data in the record store, such as how many times the data have been copied between different FoundationDB clusters.
* Frequently read data like custom application-speicific options that might differ between different record stores.

Importantly, it is rather expensive to write this data (as all concurrent operations to the record store will fail with a conflict), and as the data in these fields are read with every transaction, it is not advised that the user write to these fields too often or store too much data in them. However, if there is a relatively small amount of data with a very low write-rate, it might be appropriate to use this feature. This feature also requires that the user set the format version for a record store to [`HEADER_USER_FIELDS_FORMAT_VERSION`](https://javadoc.io/page/org.foundationdb/fdb-record-layer-core/latest/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStore.html#HEADER_USER_FIELDS_FORMAT_VERSION). The default format version was not updated to that version.

A client can now specify a custom `IndexQueryabilityFilter` that determines which indexes should be considered by the query planner.

<h3> Breaking Changes </h3>

A new format version, [`CACHEABLE_STATE_FORMAT_VERSION`](https://javadoc.io/page/org.foundationdb/fdb-record-layer-core/latest/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStore.html#CACHEABLE_STATE_FORMAT_VERSION), was introduced in this version of the Record Layer. Users who wish to experience zero downtime when upgrading from earlier versions should initialize all record stores to the previous maximum format version, [`SAVE_VERSION_WITH_RECORD_FORMAT_VERSION`](https://javadoc.io/page/org.foundationdb/fdb-record-layer-core/latest/com/apple/foundationdb/record/provider/foundationdb/FDBRecordStore.html#SAVE_VERSION_WITH_RECORD_FORMAT_VERSION), until all clients have been upgraded to version 2.8. If the update is done without this measure, then older clients running 2.7 or older will not be able to read from any record stores written using version 2.8. The new format version is also required to use the new `MetaDataVersionStampStoreStateCache` class to cache a record store's initialization state.

This version of the Record Layer requires a FoundationDB server version of at least version 6.1. Attempting to connect to older versions may result in the client hanging when attempting to connect to the database.

Constructors of the `RecordQueryUnionPlan` and `RecordQueryIntersectionPlan` have been marked as deprecated in favor of static initializers. This will allow for more flexibility as work on the new planner develops.

<h3> Newly Deprecated </h3>

The non-static `RecordCursor::flatMapPipelined()` method has been deprecated because it is easy to mis-use (by mistaken analogy to the `mapPipelined()` method) and cannot be used with continuations. See [Issue #665](https://github.com/FoundationDB/fdb-record-layer/issues/665) for further explanation.

The `FDBDatabase::getReadVersion()` method has been replaced with the `FDBRecordContext::getReadVersionAsync()` and `FDBRecordContext::getReadVersion()` methods. Though not strictly necessary, users should also replace any uses of `Transaction::getReadVersion()` and `Transaction::setReadVersion()` (on the `Transaction` interface provided by the FoundationDB Java bindings) with `FDBRecordContext::getReadVersionAsync()` and `FDBRecordContext::setReadVersion()` on any transactions created by the Record Layer. This allows the Record Layer to track the version in Java memory which both can then be used to skip a JNI hop if the read version is needed, but it also allows the Record Layer to more accurately track when read versions are retrieved from the database if the user has enabled read version tracking.

{#release-2-8-125-0}

### 2.8.125.0

* **Performance** Reduce lock contention on StoreTimer updates [(Issue #953)](https://github.com/FoundationDB/fdb-record-layer/issues/953)
* **Performance** Meta Conflict Range Additions hotspot during large operations [(Issue #960)](https://github.com/FoundationDB/fdb-record-layer/issues/960)

{#release-2-8-124-0}

### 2.8.124.0

* **Feature** Errors from `SplitHelper` now have more helpful log info [(Issue #932)](https://github.com/FoundationDB/fdb-record-layer/issues/932)

{#release-2-8-123-0}

### 2.8.123.0

* **Bug fix** TupleKeyCountTree.addPrefixChild only ever adds one child [(Issue #947)](https://github.com/FoundationDB/fdb-record-layer/issues/947)

{#release-2-8-122-0}

### 2.8.122.0

* All changes from version [2.8.118.30](#2811830)

{#release-2-8-121-0}

### 2.8.121.0

* **Feature** Support edge ordering in planner graphs [(Issue #928)](https://github.com/FoundationDB/fdb-record-layer/issues/928)

{#release-2-8-120-0}

### 2.8.120.0

* **Bug fix** Latency injection counters published when not in use [(Issue #922)](https://github.com/FoundationDB/fdb-record-layer/issues/922)
* **Feature** Add key/value size enforcement assertions to FDBRecordContext [(Issue #925)](https://github.com/FoundationDB/fdb-record-layer/issues/925)

{#release-2-8-119-0}

### 2.8.119.0

* **Bug fix** A race condition was fixed in the `RankIndexMaintainer` that could result in corrupt index data if a record had multiple entries inserted into the index with the same grouping key [(Issue #482)](https://github.com/FoundationDB/fdb-record-layer/issues/482)

{#release-2-8-118-30}

### 2.8.118.30

* **Bug fix** Opening a store with `ERROR_IF_NO_INFO_AND_HAS_RECORDS_OR_INDEXES` now allows opening a record store if the data is in the `INDEX_BUILD_SPACE` [(Issue #941)](https://github.com/FoundationDB/fdb-record-layer/issues/941)

{#release-2-8-118-0}

### 2.8.118.0

* **Bug fix** `FDBDatabaseRunner`s will now refetch a fresh read version on retry to avoid hitting the same conflict multiple times [(Issue #905)](https://github.com/FoundationDB/fdb-record-layer/issues/905)

{#release-2-8-117-0}

### 2.8.117.0

* Releases for the `fdb-record-layer-spatial` library have been re-enabled [(Issue #884)](https://github.com/FoundationDB/fdb-record-layer/issues/884)
* All changes from [2.8.110.29](#2811029)

{#release-2-8-116-0}

### 2.8.116.0

* **Performance** The `LocatableResolver::resolve` methods have overloads that allow ancillary transactions started for key space path resolution to avoid starting another read version request [(Issue #864)](https://github.com/FoundationDB/fdb-record-layer/issues/864)
* **Performance** The metrics for text indexes now contain more accurate numbers for reads and writes [(Issue #876)](https://github.com/FoundationDB/fdb-record-layer/issues/876)
* **Performance** Index states are now preloaded in fewer round trips [(Issue #881)](https://github.com/FoundationDB/fdb-record-layer/issues/881)
* **Feature** Replace some aggregate metrics with accurate counters [(Issue #866)](https://github.com/FoundationDB/fdb-record-layer/issues/866)
* Releases for the `fdb-record-layer-spatial` library have been temporarily disabled [(Issue #884)](https://github.com/FoundationDB/fdb-record-layer/issues/884)

{#release-2-8-110-29}

### 2.8.110.29

* All changes from [2.8.104.28](#2810428)

{#release-2-8-110-0}

### 2.8.110.0

* All changes from [2.8.104.26](#2810426)

{#release-2-8-109-0}

### 2.8.109.0

* All changes from version [2.8.104.24](#2810425)

{#release-2-8-107-0}

### 2.8.107.0

* **Feature** Enhance KeySpaceCountTree to allow for application-specific resolution [(Issue #852)](https://github.com/FoundationDB/fdb-record-layer/issues/852)

{#release-2-8-106-0}

### 2.8.106.0

* **Feature** Rank index adds option for how to handle ties [(Issue #806)](https://github.com/FoundationDB/fdb-record-layer/issues/806)
* **Feature** StoreTimer aggregates can return their componeent events [(Issue #857)](https://github.com/FoundationDB/fdb-record-layer/issues/857)
* **Breaking change** StoreTimer aggregates now require getComponentEvents() method [(Issue #857)](https://github.com/FoundationDB/fdb-record-layer/issues/857)

{#release-2-8-105-0}

### 2.8.105.0

* **Feature** The transaction timeout option can now be set on `FDBRecordContext`s [(Issue #848)](https://github.com/FoundationDB/fdb-record-layer/issues/848)
* **Breaking change** Additional methods, `setTransactionTimeoutMillis` and `getTransactionTimeoutMillis`, were added to the `FDBDatabaseRunner` interface that implementors will need to react to [(Issue #848)](https://github.com/FoundationDB/fdb-record-layer/issues/848)
* **Breaking change** In resolving [Issue #848](https://github.com/FoundationDB/fdb-record-layer/issues/848), the semantics of setting a transaction ID were slightly modified so that an explicit `null` ID now also checks the MDC [(PR #849)](https://github.com/FoundationDB/fdb-record-layer/pull/849)

{#release-2-8-104-28}

### 2.8.104.28

* **Performance** When an `IN` query is transformed to an `OR`, other query predicates are now normalized to allow for better plans [(Issue #888)](https://github.com/FoundationDB/fdb-record-layer/issues/888)

{#release-2-8-104-26}

### 2.8.104.26

* **Feature** Expose random hash as an index option [(Issue #869)](https://github.com/FoundationDB/fdb-record-layer/issues/869)
* **Feature** Rank index adds option for how to handle ties [(Issue #806)](https://github.com/FoundationDB/fdb-record-layer/issues/806)

{#release-2-8-104-25}

### 2.8.104.25

* All changes from versions [2.8.102.23](#2810223) and [2.8.102.24](#2810224)

{#release-2-8-104-0}

### 2.8.104.0

* **Performance** Aggregate metrics added for the number of reads, writes, and deletes [(Issue #839)](https://github.com/FoundationDB/fdb-record-layer/issues/839)
* **Feature** New exception type `ScanNonReadableIndexException` for scanning non-readable indexes [(Issue #850)](https://github.com/FoundationDB/fdb-record-layer/issues/850)

{#release-2-8-103-0}

### 2.8.103.0

* **Feature** Add an index queryability function to `RecordQuery` [(Issue #841)](https://github.com/FoundationDB/fdb-record-layer/issues/841)
* **Feature** Expose bytes/records scanned through `ExecuteState` [(Issue #835)](https://github.com/FoundationDB/fdb-record-layer/issues/835)
* **Breaking change** `ByteScanLimiter` and `RecordScanLimiter` are now interfaces. Instances with various concrete behavior are constructed through factory classes. [(PR #836)](https://github.com/FoundationDB/fdb-record-layer/pull/836)

{#release-2-8-102-24}

### 2.8.102.24

* **Performance** If an IN predicate cannot be planned using a nested loop join, we now attempt to plan it as an equivalent OR of equality predicates. [(Issue #860)](https://github.com/FoundationDB/fdb-record-layer/issues/860)
* **Feature** The `RecordQueryPlanner` now has a dedicated object for specifying configuration options. [(Issue #861)](https://github.com/FoundationDB/fdb-record-layer/pull/861)

{#release-2-8-102-23}

### 2.8.102.23

* **Performance** Aggregate metrics added for the number of reads, writes, and deletes [(Issue #839)](https://github.com/FoundationDB/fdb-record-layer/issues/839)

{#release-2-8-102-0}

### 2.8.102.0

* **Bug fix** NoSuchDirectoryException should include full directory path [(Issue #797)](https://github.com/FoundationDB/fdb-record-layer/issues/797)
* **Bug fix** StoreTimer.getDifference() should not return unchanged metrics [(Issue #832)](https://github.com/FoundationDB/fdb-record-layer/issues/832)
* **Performance** Allow setting hash function used by `RankedSet` [(Issue #828)](https://github.com/FoundationDB/fdb-record-layer/issues/828)

{#release-2-8-101-0}

### 2.8.101.0

* **Bug fix** If the `FunctionKeyExpression.Registry` fails to initialize, then the error is now propagated to the user when a function is requested [(Issue #826)](https://github.com/FoundationDB/fdb-record-layer/issues/826)
* **Bug fix** COMMIT_READ_ONLY not part of COMMITS aggregate [(Issue #830)](https://github.com/FoundationDB/fdb-record-layer/issues/830)

{#release-2-8-100-0}

### 2.8.100.0


{#release-2-8-99-0}

### 2.8.99.0

* **Bug fix** Remove reverse directory cache scan fallback [(Issue #821)](https://github.com/FoundationDB/fdb-record-layer/issues/821)
* **Feature** Fix test to show when function index queries work [(Issue #810)](https://github.com/FoundationDB/fdb-record-layer/issues/810)
* **Feature** Support for aggregate performance metrics [(Issue #801)](https://github.com/FoundationDB/fdb-record-layer/issues/801)
* **Feature** Support tracking index build progress by `IndexBuildState` [(Issue #817)](https://github.com/FoundationDB/fdb-record-layer/issues/817)
* **Feature** System keyspace client log parsing [(Issue #816)](https://github.com/FoundationDB/fdb-record-layer/issues/816)

{#release-2-8-98-0}

### 2.8.98.0

* **Bug fix** Revert #794 until #489 is worked out. (Fixes potentially index entry lose if two metadata updates happen in different record stores over the same data in the same transaction.) [(Issue #808)](https://github.com/FoundationDB/fdb-record-layer/issues/808)
* **Performance** Improved loggings for `OnlineIndexer` and `FDBDatabaseRunner` [(Issue #810)](https://github.com/FoundationDB/fdb-record-layer/issues/810)

{#release-2-8-97-0}

### 2.8.97.0

* **Feature** Emit `TIME_WINDOW_LEADERBOARD_OVERLAPPING_CHANGED` whenever rebuild needed due to overlapping, not just when rebuilding immediately [(Issue #799)](https://github.com/FoundationDB/fdb-record-layer/issues/799)
* **Feature** Clear existing index data when `rebuildIndexWithNoRecord` [(Issue #794)](https://github.com/FoundationDB/fdb-record-layer/issues/794)

{#release-2-8-96-0}

### 2.8.96.0

* **Feature** Support for custom Executor per FDBRecordContext [(Issue #787)](https://github.com/FoundationDB/fdb-record-layer/issues/787)
* **Feature** Better detailed metrics in `RankedSet.add` [(Issue #792)](https://github.com/FoundationDB/fdb-record-layer/issues/792)
* **Feature** Upon a failed record deserialization, the file descriptor is only logged if the logger is at `TRACE` instead of `DEBUG` [(Issue #789)](https://github.com/FoundationDB/fdb-record-layer/issues/789)

{#release-2-8-95-0}

### 2.8.95.0

* **Bug fix** OnlineIndexer does not always end the synchronized session after use [(Issue #780)](https://github.com/FoundationDB/fdb-record-layer/issues/780)

{#release-2-8-94-0}

### 2.8.94.0

* **Bug fix** Two inequality predicates on a single field index will now be planned as a single range scan on the index [(Issue #765)](https://github.com/FoundationDB/fdb-record-layer/issues/765)
* **Bug fix** Primary keys where one key contained a string or byte array that was a prefix of another could lead to deserialization errors when loading [(Issue #782)](https://github.com/FoundationDB/fdb-record-layer/issues/782)
* **Feature** Support forcefully releasing synchronized session locks and stopping ongoing online index builds [(Issue #748)](https://github.com/FoundationDB/fdb-record-layer/issues/748)

{#release-2-8-93-0}

### 2.8.93.0

* **Bug fix** Indexes not marked as write-only before being built online [(Issue #773)](https://github.com/FoundationDB/fdb-record-layer/issues/773)

{#release-2-8-91-0}

### 2.8.91.0

* **Bug fix** `TimeWindowLeaderboardIndexMaintainer.negateScoreForHighScoreFirst` handles `Long.MIN_VALUE` [(Issue #776)](https://github.com/FoundationDB/fdb-record-layer/issues/776)
* **Breaking change** A leaderboard index with high-score-first containing the lowest possible score of `Long.MIN_VALUE` will have indexed that entry as the highest possible score and should be forcibly reindexed. [(Issue #776)](https://github.com/FoundationDB/fdb-record-layer/issues/776)

{#release-2-8-90-0}

### 2.8.90.0

* **Feature** Support building indexes online in a safer and simpler way [(Issue #727)](https://github.com/FoundationDB/fdb-record-layer/issues/727)
* **Feature** Read and write conflict ranges can now be added on individual records [(Issue #767)](https://github.com/FoundationDB/fdb-record-layer/issues/767)
* **Breaking change** Building indexes with `OnlineIndexer` has now been changed to be safer and simpler. One can set `indexStatePrecondition` to `ERROR_IF_DISABLED_CONTINUE_IF_WRITE_ONLY` and set `useSynchronizedSession` to `false` to make the indexer follow the same behavior as before if necessary. [(Issue #727)](https://github.com/FoundationDB/fdb-record-layer/issues/727)

{#release-2-8-89-0}

### 2.8.89.0

* **Feature** SubspaceProviderByKeySpacePath can return the KeySpacePath[(Issue #759)](https://github.com/FoundationDB/fdb-record-layer/issues/759)

{#release-2-8-88-0}

### 2.8.88.0

* **Breaking bug fix** Protobuf serialization of `LiteralKeyExpression` is now correct for `Long`s and `byte[]`s. [(Issue #756)](https://github.com/FoundationDB/fdb-record-layer/issues/756)
* **Feature** Fetch the config parameters of online indexer in the beginning of each transaction [(Issue #731)](https://github.com/FoundationDB/fdb-record-layer/issues/731)
* **Feature** `FDBRecordVersion` now has a `getDBVersion` method for extracting the database commit version [(Issue #718)](https://github.com/FoundationDB/fdb-record-layer/issues/718)

{#release-2-8-87-0}

### 2.8.87.0

* **Performance** The InExtractor was making duplicates that can easily be avoided [(Issue #735)](https://github.com/FoundationDB/fdb-record-layer/issues/735)

{#release-2-8-86-0}

### 2.8.86.0


{#release-2-8-85-0}

### 2.8.85.0

* **Bug fix** `Field.oneOfThem(OneOfThemEmptyMode mode)` for when the repeated field can otherwise distinguish null or null behavior is not desired [(Issue #725)](https://github.com/FoundationDB/fdb-record-layer/issues/725)
* **Feature** `FDBRecordContext` now exposes the `MAX_TR_ID_SIZE` constant containing the maximum admissable length of a transaction ID [(Issue #721)](https://github.com/FoundationDB/fdb-record-layer/issues/721)

{#release-2-8-84-0}

### 2.8.84.0

* **Bug fix** Transaction IDs that would exceed the maximum FDB limit are now truncated or ignored instead of throwing an error [(Issue #705)](https://github.com/FoundationDB/fdb-record-layer/issues/705)
* **Feature** Support validating missing index entries in index entry validation [(Issue #712)](https://github.com/FoundationDB/fdb-record-layer/issues/712)
* **Feature** The store header now supports allowing the user to set custom fields with application-specific information [(Issue #704)](https://github.com/FoundationDB/fdb-record-layer/issues/704)

{#release-2-8-83-0}

### 2.8.83.0

* **Performance** The `OnlineIndexer` now instruments its read versions so that performance issues that may be linked to high read version latencies can now be better diagnosed [(Issue #696)](https://github.com/FoundationDB/fdb-record-layer/issues/696)
* **Feature** The transaction priority can be set through the `FDBTransactionPriority` enum, and the `OnlineIndexer` exposes that as an option on index builds [(Issue #697)](https://github.com/FoundationDB/fdb-record-layer/issues/697)
* **Breaking change** The `FDBDatabase::getReadVersion` method has been deprecated and replaced with `FDBRecordContext::getReadVersionAsync` [(Issue #698)](https://github.com/FoundationDB/fdb-record-layer/issues/698)

{#release-2-8-82-0}

### 2.8.82.0

* **Feature** Support synchronized sessions, where only one of them is allowed to work at a time [(Issue #637)](https://github.com/FoundationDB/fdb-record-layer/issues/637)
* **Feature** The new `MAX_EVER_VERSION` index type tracks the maximum ever value for key expressions including a record's version [(Issue #670)](https://github.com/FoundationDB/fdb-record-layer/issues/670)
* **Feature** A new store existence check level only warns if there is no store info header but the store contains no records [(Issue #707)](https://github.com/FoundationDB/fdb-record-layer/issues/707)
* **Breaking change** `FDBDatabaseRunner` is changed to an interface, which can be contructed by `FDBDatabaseRunnerImpl` [(Issue #637)](https://github.com/FoundationDB/fdb-record-layer/issues/637)

{#release-2-8-81-0}

### 2.8.81.0

* **Feature** Add the capability to take a snapshot of a timer and to subtract said snapshot from the timer. [(Issue #692)](https://github.com/FoundationDB/fdb-record-layer/issues/692)

{#release-2-8-80-0}

### 2.8.80.0

* **Feature** Store state information can now be cached using the meta-data key added in FoundationDB 6.1 [(Issue #537)](https://github.com/FoundationDB/fdb-record-layer/issues/537)
* **Feature** Trace log format can be set in the `FDBDatabaseFactory` [(Issue #584)](https://github.com/FoundationDB/fdb-record-layer/issues/584)
* **Breaking change** The version of the `commons-lang3` dependency has been upgraded to version 3.9 [(Issue #606)](https://github.com/FoundationDB/fdb-record-layer/issues/606)
* **Breaking change** The stabilities of `FDBDatabaseRunner` constructors have been downgraded to `INTERNAL` [(Issue #681)](https://github.com/FoundationDB/fdb-record-layer/issues/681)
* **Breaking change** The slf4j dependency has been added to `fdb-extensions` [(Issue #680)](https://github.com/FoundationDB/fdb-record-layer/issues/680)
* **Breaking change** The Record Layer now requires a minimum FoundationDB version of 6.1 [(Issue #551)](https://github.com/FoundationDB/fdb-record-layer/issues/551)

{#release-2-7}

## 2.7

<h3> Breaking Changes </h3>

The Guava version has been updated to version 27. Users of the [shaded variants](Versioning.md#variants) of the Record Layer dependencies should not be affected by this change. Users of the unshaded variant using an older version of Guava as part of their own project may find that their own Guava dependency is updated automatically by their dependency manager.

{#release-2-7-79-0}

### 2.7.79.0

* **Bug fix** Fields no longer compare their `NullStandIn` value in their equality check [(Issue #682)](https://github.com/FoundationDB/fdb-record-layer/issues/682)

{#release-2-7-78-0}

### 2.7.78.0

* **Bug fix** Fix sorting with null-is-unique indexes [(Issue #655)](https://github.com/FoundationDB/fdb-record-layer/issues/655)
* **Bug fix** `NullStandin` should be set in `FieldKeyExpression::toProto` [(Issue #626)](https://github.com/FoundationDB/fdb-record-layer/issues/626)
* **Deprecated** The non-static `RecordCursor::flatMapPipelined()` method has been deprecated [(Issue #665)](https://github.com/FoundationDB/fdb-record-layer/issues/665)
* All changes from versions [2.7.73.21](#277321) and [2.7.73.22](#277322)

{#release-2-7-77-0}

### 2.7.77.0

* **Bug fix** Work around SpotBugs bug [(Issue #659)](https://github.com/FoundationDB/fdb-record-layer/issues/659)
* **Feature** Add experimental join index support [(Issue #159)](https://github.com/FoundationDB/fdb-record-layer/issues/159)

{#release-2-7-76-0}

### 2.7.76.0

* **Bug fix** Revert fix for #646 (in [2.7.75.0](#27750)) until a complete resolution is worked out [(PR #654)](https://github.com/FoundationDB/fdb-record-layer/pull/654)
* All changes from version [2.7.73.20](#277320)

{#release-2-7-75-0}

### 2.7.75.0

* **Bug fix** Fix key comparison in `checkPossiblyRebuildRecordCounts` [(Issue #646)](https://github.com/FoundationDB/fdb-record-layer/issues/646)

{#release-2-7-74-0}

### 2.7.74.0

* **Bug fix** Wrap the `RecordStoreState` in an `AtomicReference` [(Issue #563)](https://github.com/FoundationDB/fdb-record-layer/issues/563)
* **Performance** Blocking on a future that should already be complete can now be detected and logged [(Issue #641)](https://github.com/FoundationDB/fdb-record-layer/issues/641)
* **Performance** The `performNoOp` method on `FDBDatabase` allows for instrumenting the delay from queuing work onto the network thread [(Issue #650)](https://github.com/FoundationDB/fdb-record-layer/issues/650)

{#release-2-7-73-22}

### 2.7.73.22

* **Feature** Include timeout counters in `StoreTimer::getKeysAndValues` [(Issue #672)](https://github.com/FoundationDB/fdb-record-layer/issues/672)
* **Feature** Add `TRACE`-level log details for inspecting the `KeyValueUnsplitter` [(Issue #673)](https://github.com/FoundationDB/fdb-record-layer/issues/673)

{#release-2-7-73-21}

### 2.7.73.21

* **Bug fix** The `SizeStatisticsCursorContinuation` must not access the continuation of its underlying cursor after it is exhausted [(Issue #656)](https://github.com/FoundationDB/fdb-record-layer/issues/656)

{#release-2-7-73-20}

### 2.7.73.20

* **Bug fix** Revert #627 until a complete version of #647 is worked out. [(Issue #646)](https://github.com/FoundationDB/fdb-record-layer/issues/646)

{#release-2-7-73-0}

### 2.7.73.0

* **Bug fix** Union fields for record types are now assigned based on field number rather than declaration order [(Issue #620)](https://github.com/FoundationDB/fdb-record-layer/issues/620)
* **Feature** The `MetaDataEvolutionValidator` now permits record types to be renamed as long as all occurences of the record type in the meta-data definition are also renamed [(Issue #508)](https://github.com/FoundationDB/fdb-record-layer/issues/508)

{#release-2-7-72-0}

### 2.7.72.0

* **Bug fix** `NullStandin` should be set in `FieldKeyExpression::toProto` [(Issue #626)](https://github.com/FoundationDB/fdb-record-layer/issues/626)
* **Feature** Added support for named, asynchronous post-commit hooks [(Issue #622)](https://github.com/FoundationDB/fdb-record-layer/issues/622)

{#release-2-7-71-0}

### 2.7.71.0

* **Bug fix** `OnlineIndexer.buildEndpoints` should not decrease the scan limits on conflicts [(Issue #511)](https://github.com/FoundationDB/fdb-record-layer/issues/511)
* **Bug fix** `KeyValueCursor.Builder.build` now requires `subspace`, `context` and `scanProperties` are specifed, throws RecordCoreException if not [(Issue #418)](https://github.com/FoundationDB/fdb-record-layer/issues/418)
* **Feature** Added a counter counting indexes that need to be rebuilt and changed related logging to `DEBUG` [(Issue #604)](https://github.com/FoundationDB/fdb-record-layer/issues/604)

{#release-2-7-70-0}

### 2.7.70.0

* **Breaking change** The deprecated `TimeLimitedCursor` and `RecordCursor.limitTimeTo()` methods have been removed [(Issue #582)](https://github.com/FoundationDB/fdb-record-layer/issues/582)
* **Breaking change** The Guava dependency has been upgraded to version 27.0.1 [(Issue #216)](https://github.com/FoundationDB/fdb-record-layer/issues/216)
* **Deprecated** The `OnlineIndexer::asyncToSync` method has been deprecated [(Issue #473)](https://github.com/FoundationDB/fdb-record-layer/issues/473)

{#release-2-6}

## 2.6

<h3> Breaking Changes </h3>

The formerly experimental API for advancing a `RecordCursor` while ensuring correct continuation handling is now preferred. Specifically, the `RecordCursor.onNext()` method is now stable. Meanwhile, the `AsyncIterator`-style methods (such as `onHasNext()`, `hasNext()`, and `next()`) are deprecated. Clients should transition away from these methods before the 2.7 release.

To ease the transition, a new `AsyncIterator` called `RecordCursorIterator` provides these method and can built form a `RecordCursor` using `RecordCursor.asIterator()`.

The `IndexEntry` class now contains a reference to its source index. This meant breaking the constructor on that class. This class should probably only have been instantiated from within the Record Layer, so its old constructors have been removed, and the new constructors are now marked as [`INTERNAL`](https://javadoc.io/page/org.foundationdb/fdb-extensions/latest/com/apple/foundationdb/annotation/API.Status.html#INTERNAL).

The API stability annotations have been moved to their own package. This allows for references to the stability levels within Javadoc pages to link to the annotation documentation. Any external users who had also used these annotations will be required to modify their imports to match the new package. Because these annotations have `CLASS` retention level, this change also requires that any client who depends on the Record Layer update any transitive dependency on `fdb-extensions` to 2.6 to avoid compile-time warnings about missing annotation classes.

The `IndexMaintainer` class now has a new public method `validateEntries`. Subclasses inheriting it should implement the new method. It does not break classes extending `StandardIndexMaintainer` which has a default implementation that does nothing.

The `SubspaceProvider` interface is changed to no longer require an `FDBRecordContext` at construction. Instead, methods that resolve subspaces are directly provided with an `FDBRecordContext`. This provides implementations with the flexibility to resolve logical subspace representations against different FoundationDB backends.

This version of the Record Layer requires a FoundationDB server version of at least version 6.0. Attempting to connect to older versions may result in the client hanging when attempting to connect to the database.

The `getTimeToLoad` and `getTimeToDeserialize` methods on `FDBStoredRecord` have been removed. These were needed for a short-term experiment but stuck around longer than intended.

<h3> Newly Deprecated </h3>

Methods for retrieving a record from a record store based on an index entry generally took both an index and an index entry. As index entries now store a reference to their associatedindex, these methods have been deprecated in favor of methods that only take an index entry. The earlier methods may be removed in a future release. The same is true for a constructor on `FDBIndexedRecord` which no longer needs to take both an index and an index entry.

While not deprecated, the [`MetaDataCache`](https://javadoc.io/page/org.foundationdb/fdb-record-layer-core/latest/com/apple/foundationdb/record/provider/foundationdb/MetaDataCache.html) interface's stability has been lessened from [`MAINTAINED`](https://javadoc.io/page/org.foundationdb/fdb-extensions/latest/com/apple/foundationdb/annotation/API.Status.html#MAINTAINED) to [`EXPERIMENTAL`](https://javadoc.io/page/org.foundationdb/fdb-extensions/latest/com/apple/foundationdb/annotation/API.Status.html#EXPERIMENTAL). That interface may undergo further changes as work progresses on [Issue #280](https://github.com/FoundationDB/fdb-record-layer/issues/280). Clients are discouraged from using that interface until work evolving that API has progressed.

The static `loadRecordStoreStateAsync` methods on `FDBRecordStore` were deprecated in 2.6.61.0 and removed in 2.6.66.0. Users are encouraged to use `getRecordStoreState` instead.

The `RecordStoreState` constructors have been deprecated or marked [`INTERNAL`](https://javadoc.io/page/org.foundationdb/fdb-extensions/latest/com/apple/foundationdb/annotation/API.Status.html#INTERNAL) as part of the work adding store state caching ([Issue #410](https://github.com/FoundationDB/fdb-record-layer/issues/410)). They are likely to be further updated as more meta-data is added to the information stored on indexes within each record store ([Issue #506](https://github.com/FoundationDB/fdb-record-layer/issues/506)).

{#release-2-6-69-0}

### 2.6.69.0

* **Bug fix** Deleting all records no longer resets all index states to `READABLE` [(Issue #399)](https://github.com/FoundationDB/fdb-record-layer/issues/399)
* **Bug fix** Rebuilding all indexes with `FDBRecordStore::rebuildAllIndexes` now updates the local cache of index states [(Issue #597)](https://github.com/FoundationDB/fdb-record-layer/issues/597)
* **Feature** Include index information and UUID in OnlineIndexer logs [(Issue #510)](https://github.com/FoundationDB/fdb-record-layer/issues/510)
* **Feature** Ability to repair records missing the unsplit record suffix [(Issue #588)](https://github.com/FoundationDB/fdb-record-layer/issues/588)
* **Feature** Provide a way for `FDBDatabase` to use a non-standard locality API  [(Issue #504)](https://github.com/FoundationDB/fdb-record-layer/issues/504)

{#release-2-6-68-0}

### 2.6.68.0

* **Bug fix** OnlineIndexer re-increasing limit log changed to info [(Issue #570)](https://github.com/FoundationDB/fdb-record-layer/issues/570)
* **Bug fix** Updating the store header now updates the `last_update_time` field with the current time [(Issue #593)](https://github.com/FoundationDB/fdb-record-layer/issues/593)
* **Feature** Include index information and UUID in OnlineIndexer logs [(Issue #510)](https://github.com/FoundationDB/fdb-record-layer/issues/510)

{#release-2-6-67-0}

### 2.6.67.0

* **Bug fix** `FilterCursor`s now schedule all asychronous work using the cursor's executor [(Issue #573)](https://github.com/FoundationDB/fdb-record-layer/issues/573)
* **Bug fix** `FDBRecordStore.checkRebuildIndexes` now uses the count of all records to determine overall emptiness [(Issue #577)](https://github.com/FoundationDB/fdb-record-layer/issues/577)

{#release-2-6-66-0}

### 2.6.66.0

* **Bug fix** A new store with `metaDataVersion` of `0` would not set that field, confusing a later load [(Issue #565)](https://github.com/FoundationDB/fdb-record-layer/issues/565)
* **Breaking change** Remove the `loadRecordStoreStateAsync` static methods [(Issue #559)](https://github.com/FoundationDB/fdb-record-layer/issues/559)

{#release-2-6-64-0}

### 2.6.64.0

* **Feature** The `FDBRecordStoreStateCache` allows for users to initialize a record store from a cached state. [(Issue #410)](https://github.com/FoundationDB/fdb-record-layer/issues/410)

{#release-2-6-63-0}

### 2.6.63.0

* **Breaking change** The experimental `TimeWindowLeaderboardScoreTrim` operation now takes `Tuple` instead of `IndexEntry` [(Issue #554)](https://github.com/FoundationDB/fdb-record-layer/issues/554)

{#release-2-6-62-0}

### 2.6.62.0

* **Feature** Add `FDBRecordStore.getAllIndexStates` [(Issue #552)](https://github.com/FoundationDB/fdb-record-layer/issues/552)

{#release-2-6-61-0}

### 2.6.61.0

* **Bug fix** `preloadRecordAsync` gets NPE if key doesn't exist [(Issue #541)](https://github.com/FoundationDB/fdb-record-layer/issues/541)
* **Performance** `OnlineIndexer` inherits `WeakReadSemantics` [(Issue #519)](https://github.com/FoundationDB/fdb-record-layer/issues/519)
* **Performance** Values are cached by the `AsyncLoadingCache` instead of futures to avoid futures sharing errors or timeouts [(Issue #538)](https://github.com/FoundationDB/fdb-record-layer/issues/538)
* **Performance** `ProbableIntersectionCursor`s and `UnorderedUnionCursor`s now throw an error if they take longer than 15 seconds to find a next state as a temporary debugging measure [(Issue #546)](https://github.com/FoundationDB/fdb-record-layer/issues/546)
* **Feature** The bytes and record scanned query limits can now be retrieved through the `ExecuteProperties` object [(Issue #544)](https://github.com/FoundationDB/fdb-record-layer/issues/544)
* **Breaking change** Deprecate the static `loadRecordStoreStateAsync` methods from `FDBRecordStore` [(Issue #534)](https://github.com/FoundationDB/fdb-record-layer/issues/534)

{#release-2-6-60-0}

### 2.6.60.0

* All changes from version [2.5.54.18](#255418)

{#release-2-6-59-0}

### 2.6.59.0

* **Performance** Traced transactions restore MDC context [(Issue #529)](https://github.com/FoundationDB/fdb-record-layer/issues/529)
* **Feature** Automatically add a default union to the record meta-data if missing [(Issue #204)](https://github.com/FoundationDB/fdb-record-layer/issues/204)

{#release-2-6-58-0}

### 2.6.58.0

* **Feature** Ability to inject latency into transactions [(Issue #521)](https://github.com/FoundationDB/fdb-record-layer/issues/521)

{#release-2-6-57-0}

### 2.6.57.0

* **Feature** The new `ConcatCursor` allows clients to chain the results of two cursors together [(Issue #13)](https://github.com/FoundationDB/fdb-record-layer/issues/13)

{#release-2-6-56-0}

### 2.6.56.0

* All changes from version [2.5.54.17](#255417)

{#release-2-6-55-0}

### 2.6.55.0

* **Bug fix** getVersionstamp() future can complete a tiny bit after the commit() future [(Issue #476)](https://github.com/FoundationDB/fdb-record-layer/issues/476)
* **Feature** A new cursor type `AutoContinuingCursor` which can iterate over a cursor across transactions [(Issue #397)](https://github.com/FoundationDB/fdb-record-layer/issues/397)
* **Feature** A new `AsyncIterator` that wraps `RecordCursor` provides an easy migration path away from the old methods on `RecordCursor` [(Issue #368)](https://github.com/FoundationDB/fdb-record-layer/issues/368)
* **Feature** The `getNext` method on `RecordCursor`s now provides a blocking version of `onNext` [(Issue #408)](https://github.com/FoundationDB/fdb-record-layer/issues/408)
* **Breaking change** `IndexEntry` objects now contain a reference to their associated index [(Issue #403)](https://github.com/FoundationDB/fdb-record-layer/issues/403)
* **Breaking change** Remove deprecated `KeySpacePath` APIs [(Issue #169)](https://github.com/FoundationDB/fdb-record-layer/issues/169)
* **Breaking change** `IndexMaintainer`s should implement `validateEntries` to validate orphan index entries [(Issue #383)](https://github.com/FoundationDB/fdb-record-layer/issues/383)
* **Breaking change** The API stability annotations have been moved into `com.apple.foundationdb.annotation` [(Issue #406)](https://github.com/FoundationDB/fdb-record-layer/issues/406)
* **Breaking change** `SubspaceProvider` receives an `FDBRecordContext` when a subspace is resolved instead of when constructed. [(Issue #338)](https://github.com/FoundationDB/fdb-record-layer/issues/338)
* **Breaking change** The `MetaDataCache` interface is now `EXPERIMENTAL` [(Issue #447)](https://github.com/FoundationDB/fdb-record-layer/issues/447)
* **Breaking change** The `AsyncIterator` methods on `RecordCursor` are now deprecated [(Issue #368)](https://github.com/FoundationDB/fdb-record-layer/issues/368)
* **Breaking change** The Record Layer now requires a minimum FoundationDB version of 6.0 [(Issue #313)](https://github.com/FoundationDB/fdb-record-layer/issues/313)
* **Breaking change** Remove per-record time-to-load [(Issue #461)](https://github.com/FoundationDB/fdb-record-layer/issues/461)

{#release-2-5}

## 2.5

<h3> Breaking Changes </h3>

In order to simplify typed record stores, the `FDBRecordStoreBase` class was turned into an interface and all I/O was placed in the `FDBRecordStore` class. This makes the `FDBTypedRecordStore` serve as only a type-safe wrapper around the `FDBRecordStore` class. As part of this work, the `IndexMaintainer` interface and its implementations lost their type parameters and now only interact with `Message` types, and the `OnlineIndexerBase` class was removed. Additionally, the `FDBEvaluationContext` class was removed in favor of using `EvaluationContext` (without a type parameter) directly. That class also no longer carries around an `FDBRecordStore` reference, so query plans now require an explicit record store in addition to an evaluation context. Finally, the `evaluate` family of methods on key expressions no longer take evaluation contexts. Users should switch any uses of the `OnlineIndexerBase` to a generic `OnlineIndexer` and will need to update any explicit key expression evluation calls. Users should also switch from calling `RecordQueryPlan::execute` to calling `FDBRecordStore::executeQuery` if possible as that second API is more stable (and was not changed as part of the recent work).

<h3> Newly Deprecated </h3>

The `asyncToSync` method of the `OnlineIndexer` has been marked as `INTERNAL`. Users should transition to using one of the `asyncToSync` methods defined on either `FDBDatabase`, `FDBRecordContext`, or `FDBDatabaseRunner`. This method may be removed from our public API in a later release (see [Issue # 473](https://github.com/FoundationDB/fdb-record-layer/issues/473)).

{#release-2-5-54-18}

### 2.5.54.18

* **Bug fix** `ProbableIntersectionCursor`s and `UnorderedUnionCursor`s should no longer get stuck in a loop when one child completes exceptionally and another with a limit [(Issue #526)](https://github.com/FoundationDB/fdb-record-layer/issues/526)

{#release-2-5-54-17}

### 2.5.54.17

* **Bug fix** Added an optional limit on the number of suppressed exceptions [(Issue #512)](https://github.com/FoundationDB/fdb-record-layer/issues/512)

{#release-2-5-54-0}

### 2.5.54.0

* **Bug fix** The preload cache in `FDBRecordStore` now invalidates entries corresponding to updated records. [(Issue #494)](https://github.com/FoundationDB/fdb-record-layer/issues/494)
* **Feature** Include index subspace key in "Attempted to make unbuilt index readable" message [(Issue #470)](https://github.com/FoundationDB/fdb-record-layer/issues/470)

{#release-2-5-53-0}

### 2.5.53.0

* **Feature** `FDBMetaDataStore` class now has convenience methods for adding and deprecating record types and fields [(Issue #376)](https://github.com/FoundationDB/fdb-record-layer/issues/376)
* All changes from version [2.5.49.16](#254916)

{#release-2-5-52-0}

### 2.5.52.0

* **Bug fix** KeyValueLogMessage now converts `"` to `'` in values [(Issue #472)](https://github.com/FoundationDB/fdb-record-layer/issues/472)
* **Feature** Add `RecordMetaDataBuilder.addFormerIndex` [(Issue #485)](https://github.com/FoundationDB/fdb-record-layer/issues/485)
* **Deprecated** The `asyncToSync` method of the `OnlineIndexer` has been marked `INTERNAL` [(Issue #474)](https://github.com/FoundationDB/fdb-record-layer/issues/474)

{#release-2-5-51-0}

### 2.5.51.0

* **Bug fix** `OnlineIndexer` fails to `getPrimaryKeyBoundaries` when there is no boundary [(Issue #460)](https://github.com/FoundationDB/fdb-record-layer/issues/460)
* **Bug fix** The `markReadableIfBuilt` method of `OnlineIndexer` now waits for the index to be marked readable before returning [(Issue #468)](https://github.com/FoundationDB/fdb-record-layer/issues/468)

{#release-2-5-50-0}

### 2.5.50.0

* **Feature** Add methods in `OnlineIndexer` to support building an index in parallel [(Issue #453)](https://github.com/FoundationDB/fdb-record-layer/issues/453)

{#release-2-5-49-16}

### 2.5.49.16

* **Feature** OnlineIndexer logs number of records scanned [(Issue #479)](https://github.com/FoundationDB/fdb-record-layer/issues/479)
* **Feature** OnlineIndexer includes range being built in retry logs [(Issue #480)](https://github.com/FoundationDB/fdb-record-layer/issues/480)

{#release-2-5-49-0}

### 2.5.49.0

* **Feature** Add an `AsyncIteratorCursor` between `IteratorCursor` and `KeyValueCursor` [(Issue #449)](https://github.com/FoundationDB/fdb-record-layer/issues/449)
* **Feature** OnlineIndexer can increase limit after successful range builds [(Issue #444)](https://github.com/FoundationDB/fdb-record-layer/issues/444)

{#release-2-5-48-0}

### 2.5.48.0

* **Bug fix** Use ContextRestoringExecutor for FDBDatabaseRunner [(Issue #436)](https://github.com/FoundationDB/fdb-record-layer/issues/436)
* **Feature** Add a method to get primary key boundaries in `FDBRecordStore` [(Issue #439)](https://github.com/FoundationDB/fdb-record-layer/issues/439)
* All changes from version [2.5.44.14](#254414)
* All changes from version [2.5.44.15](#254415)

{#release-2-5-47-0}

### 2.5.47.0

* **Feature** `RankedSet` and the `RANK` and `TIME_WINDOW_LEADERBOARD` index types that use it now support operations for getting the rank of a score regardless of whether the set contains that value [(Issue #425)](https://github.com/FoundationDB/fdb-record-layer/issues/425), [(Issue #426)](https://github.com/FoundationDB/fdb-record-layer/issues/426)

{#release-2-5-46-0}

### 2.5.46.0

* **Bug fix** Record type and index subspace keys with identical serializations are now validated for collisions [(Issue #394)](https://github.com/FoundationDB/fdb-record-layer/issues/394)
* **Bug fix** Byte scan limit now reliably throws exceptions when `ExecuteProperties.failOnScanLimitReached` is `true` [(Issue #422)](https://github.com/FoundationDB/fdb-record-layer/issues/422)
* **Feature** By default, `FDBMetaDataStore`s are now initialized with an extension registry with all extensions from `record_metadata_options.proto` [(Issue #352)](https://github.com/FoundationDB/fdb-record-layer/issues/352)
* **Feature** `FDBMetaDataStore` class now has convenience methods for `addIndex`, `dropIndex` and `updateRecords` [(Issue #281)](https://github.com/FoundationDB/fdb-record-layer/issues/281)
* **Feature** Index subspace keys can now be assigned based on a counter [(Issue #11)](https://github.com/FoundationDB/fdb-record-layer/issues/11)

{#release-2-5-45-0}

### 2.5.45.0

* **Bug fix** The `AsyncLoadingCache` could cache exceptional futures in rare scenarios [(Issue #395)](https://github.com/FoundationDB/fdb-record-layer/issues/395)
* **Feature** A `MetaDataEvolutionValidator` now can be used to ensure that meta-data changes are compatible with the [schema evolution guidelines](SchemaEvolution.md) [(Issue #85)](https://github.com/FoundationDB/fdb-record-layer/issues/85)

{#release-2-5-44-15}

### 2.5.44.15

* **Bug fix** The `UnorderedUnionCursor` should now propagate errors from its children instead of sometimes swallowing the exception [(Issue #437)](https://github.com/FoundationDB/fdb-record-layer/issues/437)

{#release-2-5-44-14}

### 2.5.44.14

* **Feature** Optionally log successful progress in OnlineIndexer [(Issue #429)](https://github.com/FoundationDB/fdb-record-layer/issues/429)

{#release-2-5-44-0}

### 2.5.44.0

* **Feature** The `BooleanNormalizer` now gives up early if given an expression that is too complex [(Issue #356)](https://github.com/FoundationDB/fdb-record-layer/issues/356)

{#release-2-5-43-0}

### 2.5.43.0

* **Bug fix** ChainedCursor does not obey byte/record/time scan limits [(Issue #358)](https://github.com/FoundationDB/fdb-record-layer/issues/358)
* **Bug fix** `FDBRecordStore.IndexUniquenessCheck.check` needs to be async [(Issue #357)](https://github.com/FoundationDB/fdb-record-layer/issues/357)
* **Bug fix** The `TimeLimitedCursor` could throw an error when setting its result's `NoNextReason` if the inner cursor was exhausted exactly as the time limit was reached [(Issue #380)](https://github.com/FoundationDB/fdb-record-layer/issues/380)
* **Feature** Collating indexes [(Issue #249)](https://github.com/FoundationDB/fdb-record-layer/issues/249)

{#release-2-5-42-0}

### 2.5.42.0

* **Feature** Build record meta-data using user's local / evolved meta-data [(Issue #3)](https://github.com/FoundationDB/fdb-record-layer/issues/3)
* **Feature** Validation checks now reject a `RecordMetaData` object that defines no record types [(Issue #354)](https://github.com/FoundationDB/fdb-record-layer/issues/354)
* **Feature** A new cursor type allows for intersecting cursors with incompatible orderings [(Issue #336)](https://github.com/FoundationDB/fdb-record-layer/issues/336)
* **Feature** The text search query API now exposes `containsAllPrefixes` and `containsAnyPrefix` predicates [(Issue #343)](https://github.com/FoundationDB/fdb-record-layer/issues/343)

{#release-2-5-41-0}

### 2.5.41.0

* **Bug fix** Directory layer cache size was accidentally defaulted to zero [(Issue #251)](https://github.com/FoundationDB/fdb-record-layer/issues/251)
* **Performance** Remove blocking calls from LocatableResolver constructors [(Issue #261)](https://github.com/FoundationDB/fdb-record-layer/issues/261)
* **Feature** Tracing diagnostics to detect blocking calls in an asynchronous context [(Issue #262)](https://github.com/FoundationDB/fdb-record-layer/issues/262)
* **Feature** New limit on the number of bytes scanned while executing a cursor [(Issue #349)](https://github.com/FoundationDB/fdb-record-layer/issues/349)

{#release-2-5-40-0}

### 2.5.40.0

* All changes from version [2.3.32.13](#233213)

{#release-2-5-38-0}

### 2.5.38.0

* **Feature** A KPI to track occurrences of index entries that do not point to valid records [(Issue #310)](https://github.com/FoundationDB/fdb-record-layer/issues/310)
* **Feature** The shaded artifacts now include the `fdb-extensions` library and no longer include guava as a transitive dependency [(Issue #329)](https://github.com/FoundationDB/fdb-record-layer/issues/329)

{#release-2-5-37-0}

### 2.5.37.0

* **Feature** The `TextCursor` class now reports metrics on keys read [(Issue #242)](https://github.com/FoundationDB/fdb-record-layer/issues/242)
* **Breaking change** Typed record stores are now wrappers around generic record stores, and several classes no longer take a type parameter [(Issue #165)](https://github.com/FoundationDB/fdb-record-layer/issues/165)
* All changes from version [2.4.35.12](#243512)

{#release-2-4}

## 2.4

<h3> Features </h3>

The `RecordCursor` API has been reworked to make using continuations safer and less error prone as well as generally making safer use easier. Previously, a continuation could be retrieved from a `RecordCursor` by calling the `getContinuation` method. However, this method was only legal to call at certain times which made it painful and error-prone to use in asynchronous contexts. (Similar problems existed with the `getNoNextReason` method.) The new API is designed to make correct use more natural. Users are now encouraged to access elements through the new `onNext` method. This method returns the next element of the cursor if one exists or a reason why the cursor cannot return an element if it cannot. It also will always return a valid continuation that can be used to resume the cursor. As the `RecordCursor` interface is fairly fundamental to using the Record Layer, the old API has not yet been deprecated.

<h3> Breaking Changes </h3>

The `GlobalDirectoryResolverFactory` class was removed. This is part of a larger effort to migrate away from the `ScopedDirectoryLayer` class in favor of the `ExtendedDirectoryLayer` class when resolving `DirectoryLayerDirectories` as part of a record store's `KeySpacePath`. Users can still access the global directory layer by calling `ExtendedDirectoryLayer.global()`.

The version of the Protocol Buffers dependency was updated to 2.5.0 and 3.6.1 for artifacts declaring proto2 and proto3 dependencies respectively. While the on-disk format of those versions is backwards-compatible with prior versions, the generated Java files may differ in incompatible ways. Users may therefore need to update their own Protocol Buffer dependencies to the new versions and regenerate any generated Java files created using prior versions.

<h3> Newly Deprecated </h3>

The `KeySpacePath` class previously required an `FDBRecordContext` at object creation time. This was used to then resolve certain elements of the path and replace them with interned integers stored by the directory layer within the FoundationDB cluster. However, this meant that a `KeySpacePath` could not outlive a single transaction and therefore could not be reused when connecting to the same record store multiple times. To address this, `KeySpacePath`s should now be constructed without a transaction context, and new methods that do take an `FDBRecordContext` should be used to resolve a path into a subspace or tuple. The older constructor and methods have been deprecated.

Several constructors of the `RecordMetaDataBuilder` class have been deprecated. Users should transition to calling `RecordMetaData.newBuilder()` instead and calling the appropriate setter methods to specify the record descriptor or `MetaData` proto message. This new pattern allows for additional control as to which transitive dependencies of the record file descriptor are serialized into `MetaData` proto message as well as allowing for additional optional parameters to be added in the future in a backwards-compatible way.

{#release-2-4-36-0}

### 2.4.36.0

* **Feature** A new RecordCursor API makes continuations less error-prone and safe use easier [(Issue #109)](https://github.com/FoundationDB/fdb-record-layer/issues/109)
* All changes from version [2.4.35.11](#243511)

{#release-2-4-35-12}

### 2.4.35.12

* **Bug fix** The visibility of the `PathValue` class has been increased to `public` to match the visibility of the `resolveAsync` method of `KeySpacePath` [(Issue #266)](https://github.com/FoundationDB/fdb-record-layer/issues/266)

{#release-2-4-35-11}

### 2.4.35.11

* **Bug fix** The FlatMapPipelinedCursor could return a null continuation when the inner cursor was done but was not ready immediately [(Issue #255)](https://github.com/FoundationDB/fdb-record-layer/issues/255)
* **Feature** The `RecordMetaDataBuilder` now performs additional validation by default before returning a `RecordMetaData` [(Issue #201)](https://github.com/FoundationDB/fdb-record-layer/issues/201)
* **Feature** Including a repeated field within a meta-data's union descriptor now results in an explicit error [(Issue #237)](https://github.com/FoundationDB/fdb-record-layer/issues/237)
* All changes from version [2.3.32.10](#233210)

{#release-2-4-35-0}

### 2.4.35.0

* **Feature** The experimental `SizeStatisticsCollector` class was added for collecting statistics about record stores and indexes [(Issue #149)](https://github.com/foundationdb/fdb-record-layer/issues/149)
* **Feature** Key expressions were added for accessing elements of Protocol Buffer map fields [(Issue #89)](https://github.com/FoundationDB/fdb-record-layer/issues/89)
* **Feature** `MetaData` proto messages can now specify transitive dependencies and therefore support self-contained meta-data definitions [(Issue #114)](https://github.com/FoundationDB/fdb-record-layer/issues/114)
* **Feature** Appropriate covering indexes will now be chosen when specified with concatenated fields [(Issue #212)](https://github.com/FoundationDB/fdb-record-layer/issues/212)
* **Feature** The `KeySpacePath` class no longer includes a transaction object and old code paths are deprecated [(Issue #151)](https://github.com/FoundationDB/fdb-record-layer/issues/151)
* All changes from versions [2.3.32.8](#23328) and [2.3.32.9](#23329)

{#release-2-4-34-0}

### 2.4.34.0

* **Feature** `KeySpacePath`s now support listing selected ranges [(Issue #199)](https://github.com/foundationdb/fdb-record-layer/issues/199)

{#release-2-4-33-0}

### 2.4.33.0

* **Breaking change** Protobuf dependencies updated to versions 2.5.0 and 3.6.1 [(PR #251)](https://github.com/FoundationDB/fdb-record-layer/pull/215)
* **Breaking change** Support removed for migrating from the global directory layer [(Issue #202)](https://github.com/foundationdb/fdb-record-layer/issues/202)

{#release-2-3}

## 2.3

<h3> Features </h3>

The behavior of creating a new record store and opening it with the `createOrOpen` method has been made safer in this version. Previously, a record store that had not been properly initialized may be missing header information describing, for example, what meta-data and format version was used when the store was last opened. This meant that during format version upgrades, a store might be upgraded to a newer format version without going through the proper upgrade procedure. By default, `createOrOpen` now will throw an error if it finds a record store with data but no header, which is indicative of this kind of error. This should protect users from then writing corrupt data to the store and more easily detect these kinds of inconsistencies.

<h3> Breaking Changes </h3>

The `OnlineIndexBuilder` has been renamed to the `OnlineIndexer`. This was to accommodate a new builder class for the `OnlineIndexer` as its constructors had become somewhat cumbersome. Users should be able to change the name of that class where referenced and to react to this change.

<h3> Newly Deprecated </h3>

As the `Index` class now tracks the created and last modified version separately, the `getVersion` method has been deprecated. Users should switch to using `getAddedVersion` and `getLastModifiedVersion` as appropriate.

{#release-2-3-32-13}

### 2.3.32.13

* **Bug fix** The `UnorderedUnionCursor` now continues returning results until all children have hit a limit or are exhausted [(Issue #332)](https://github.com/FoundationDB/fdb-record-layer/issues/332)

{#release-2-3-32-10}

### 2.3.32.10

* **Bug fix** The FlatMapPipelinedCursor could return a null continuation when the inner cursor was done but was not ready immediately [(Issue #255)](https://github.com/FoundationDB/fdb-record-layer/issues/255)
* **Feature** Accessing a non-empty record store without its header now throws an error by default [(Issue #257)](https://github.com/FoundationDB/fdb-record-layer/issues/257)

{#release-2-3-32-9}

### 2.3.32.9

* **Bug fix** The `FlatMapPipelinedCursor` could return a null continuation when the outer cursor returned no results [(Issue #240)](https://github.com/FoundationDB/fdb-record-layer/issues/240)
* **Bug fix** The `IntersectionCursor` could return a null continuation if a child cursor hit an in-band limit at the wrong time [(Issue #241)](https://github.com/FoundationDB/fdb-record-layer/issues/114)

{#release-2-3-32-8}

### 2.3.32.8

* All changes from version [2.2.29.7](#22297)

{#release-2-3-32-0}

### 2.3.32.0

* **Feature** Indexes and FormerIndexes now remember additional meta-data about when an index was created or last modified and what its name was [(Issue #103)](https://github.com/FoundationDB/fdb-record-layer/issues/103)

{#release-2-3-30-0}

### 2.3.30.0

* **Bug fix** The `MetaDataValidator` now validates the primary key expression of each record type [(Issue #188)](https://github.com/FoundationDB/fdb-record-layer/issues/188)
* **Feature** The OnlineIndexer class now utilizes a builder pattern to make setting up index rebuilds more straightforward [(Issue #147)](https://github.com/FoundationDB/fdb-record-layer/issues/147)
* **Feature** The `FDBRecordStore` class now has a method for checking whether with a given primary key exists in the record store [(Issue #196)](https://github.com/FoundationDB/fdb-record-layer/issues/196)
* **Feature** The FDBReverseDirectoryCache now logs its metrics [(Issue #12)](https://github.com/FoundationDB/fdb-record-layer/issues/12)

{#release-2-2}

## 2.2

<h3> Features </h3>

The `FDBRecordStore` class now has additional methods for saving records that can check pre-conditions about whether a record with the same primary key as the new record does or does not already exist in the record store before saving. For example, the `insertRecord` method will throw an error if there is already a record present while `updateRecord` will throw an error if there is not already a record present (or if the type changes). Users are encouraged to switch to these methods to avoid accidentally deleting data if they can reason about whether a record does or does not exist prior to saving it. There are asynchronous variants of all of the new methods, and the existing `saveRecord` method remains available without any changes.

A new query plan, the `RecordQueryUnorderedUnionPlan`, allows the planner to produce union plans with “incompatibly ordered” subplans. In particular, the planner was previously only able of producing a union plan if all of its cursors were guaranteed to return records in the same order. For example, if there were one index on some field `a` of some record type and another on field `b` of that type, then the query planner would produce a union plan if the query were of the form:

```java
Query.or(Query.field("a").equalsValue(value1), Query.field("b").equalsValue(value2))
```

(In particular, it would plan two index scans over the indexes on `a` and `b` and then take their union. Each index scan returned results ordered by the primary key of the records, so the subplans were “compatibly ordered”.)  However, it could *not* handle a query like this with a union:

```java
Query.or(Query.field("a").lessThan(value1), Query.field("b").greaterThan(value2))
```

This would instead result in a plan that scanned the full record store. (In this case, the two candidate index scans would each return records in a different order—one index scan by the value of the field `a` and the other index scan by the value of the field `b`.) The new query plan can handle subplans that return results in any order and essentially returns results as soon as any subplan returns a result. The trade-off is that unlike a `RecordQueryUnionPlan`, the `RecordQueryUnorderedUnionPlan `does *not* remove duplicates. This means that: (1) if the query is run with the `setRemoveDuplicates` flag set to `true` (as it is by default) then there will almost certainly be a `RecordQueryUnorderedPrimaryKeyDistinctPlan` as part of the query plan (which is more memory intensive) and (2) duplicates are never removed across continuation boundaries.

<h3> Breaking Changes </h3>

Index options have been refactored into their own class (appropriately titled the `IndexOptions` class). Option names and their semantics were preserved, but users who referenced the options via the constants in the `Index` class should transition their code to reference them through the `IndexOptions` class.

{#release-2-2-29-7}

### 2.2.29.7

* **Bug fix** The `FlatMapPipelinedCursor` could return a null continuation when the inner cursor completed for an in-band reason even when not exhausted [(Issue #222)](https://github.com/FoundationDB/fdb-record-layer/issues/222)

{#release-2-2-29-0}

### 2.2.29.0

* **Bug fix** Scans by record type key were sometimes preferred by the planner in inappropriate circumstances [(Issue #191)](https://github.com/FoundationDB/fdb-record-layer/issues/191)

{#release-2-2-28-0}

### 2.2.28.0

* **Feature** A new union cursor and plan allows for incompatibly ordered plans to be executed without a full table scan [(Issue #148)](https://github.com/FoundationDB/fdb-record-layer/issues/148)

{#release-2-2-27-0}

### 2.2.27.0

* **Feature** The logging level for text indexing was decreased from INFO to DEBUG [(Issue #183)](https://github.com/FoundationDB/fdb-record-layer/issues/183)

{#release-2-2-26-0}

### 2.2.26.0

* **Peformance** Get range queries for unsplitting records in single-record requests are now done at the `WANT_ALL` streaming mode [(Issue #181)](https://github.com/FoundationDB/fdb-record-layer/issues/181)
* **Feature** Variants of the saveRecord method were added to the FDBRecordStore class to check whether records exist before saving a new record [(Issue #115)](https://github.com/FoundationDB/fdb-record-layer/issues/115)

{#release-2-2-25-0}

### 2.2.25.0

* **Feature** A streaming mode can now be given to the `ScanProperties`  object so that users can optimize certain queries [(Issue #173)](https://github.com/FoundationDB/fdb-record-layer/issues/173)
* **Feature** Additional methods on the RecordMetaData class allow the user to supply strings for record type names [(Issue #157)](https://github.com/FoundationDB/fdb-record-layer/issues/157)
* **Feature** Constants defined for index options have been moved from the Index to IndexOptions class [(Issue #134)](https://github.com/FoundationDB/fdb-record-layer/issues/134)
* **Feature** The Record Layer can now be built and run using Java 11 [(Issue #142)](https://github.com/FoundationDB/fdb-record-layer/issues/142)
* **Feature** A text index can now be configured not to write position lists to save space [(Issue #144)](https://github.com/FoundationDB/fdb-record-layer/issues/144)
* **Feature** The number of levels used within a `RankedSet`'s skip list can now be configured [(Issue #95)](https://github.com/FoundationDB/fdb-record-layer/issues/95)

{#release-2-1}

## 2.1

<h3> Features </h3>

A new key expression type on the “record type” of a record allows the user to lay their data out in a way that is more akin to the way tables are laid out in a traditional relational database. In particular, if the user prefixes all primary keys with this expression type, then each record type will live in contiguous segments within the database. This can speed up index build times (as only the range containing the records of the corresponding time needs to be scanned) and improve query performance without secondary indexes. As part of this work, the user can specify a shortened “record type key” as part of the record type definition so that the cost is typically only two bytes per key.

The capability and reliability of text queries on more sophisticated indexes has been greatly improved. In particular, it allows for the user to specify queries on a map field that query on the value of portion of the map (when grouped by key) as well as choosing to produce a covering plan if the text index covers all of the required fields of a given query. Queries can also be more reliably combined with other predicates through an “and” or “or” clause.

{#release-2-1-23-0}

### 2.1.23.0

* **Performance** The RankedSet data structure now adds fewer conflict ranges by being more selective about initializing each level [(Issue #124)](https://github.com/FoundationDB/fdb-record-layer/issues/124)

{#release-2-1-22-0}

### 2.1.22.0

* **Performance** The RankedSet data structure now adds fewer conflict ranges when inserting or removing elements from the structure [(Issue #122](https://github.com/FoundationDB/fdb-record-layer/issues/122)[)](https://github.com/FoundationDB/fdb-record-layer/issues/122)
* **Feature** The Record Layer now publishes a second set of artifacts which shade their guava and Protocol Buffer dependencies [(Issue #73)](https://github.com/FoundationDB/fdb-record-layer/issues/73)

{#release-2-1-21-0}

### 2.1.21.0

* **Feature** Queries can now ask whether a nested message field is null [(Issue #136)](https://github.com/FoundationDB/fdb-record-layer/issues/136)

{#release-2-1-20-0}

### 2.1.20.0

* **Performance** “Or” predicates can now be used with text queries without always reverting to a full scan of the record store [(Issue #19)](https://github.com/FoundationDB/fdb-record-layer/issues/19)

{#release-2-1-19-0}

### 2.1.19.0

* **Bug fix** Multi-type text indexes now add type predicates if the query only requires a subset of the types on which the index is defined [(Issue #126)](https://github.com/FoundationDB/fdb-record-layer/issues/126)
* **Bug fix** Combining a “not” predicate with a text query would previously throw an error during planning [(Issue #127)](https://github.com/FoundationDB/fdb-record-layer/issues/127)
* All changes from version [2.1.14.6](#21146)

{#release-2-1-18-0}

### 2.1.18.0

* **Feature** Add a strict compatibility mode for the query-planning `IndexScanPreference` option [(Issue #119)](https://github.com/FoundationDB/fdb-record-layer/issues/119)

{#release-2-1-17-0}

### 2.1.17.0

* **Bug fix** Certain predicates could result in an error to be thrown during planning when combined with text index scans [(Issue #117)](https://github.com/FoundationDB/fdb-record-layer/issues/117)

{#release-2-1-15-0}

### 2.1.15.0

* **Feature** Text indexes now support querying the values of maps [(Issue #24)](https://github.com/FoundationDB/fdb-record-layer/issues/24)
* **Bug fix** The FDBDatabase class now correctly threads through the datacenter ID if specified [(Issue #106)](https://github.com/FoundationDB/fdb-record-layer/issues/106)

{#release-2-1-14-6}

### 2.1.14.6

* **Feature** The time window leaderboard index now emits additional KPIs [(Issue #105)](https://github.com/FoundationDB/fdb-record-layer/issues/105)
* **Feature** Add a strict compatibility mode for the query-planning `IndexScanPreference` option [(Issue #119)](https://github.com/FoundationDB/fdb-record-layer/issues/119)

{#release-2-1-14-0}

### 2.1.14.0

* **Bug fix** The planner previously would chose to use a FanOut index even if this could result in missing or duplicated entries in certain circumstances [(Issue #81)](https://github.com/FoundationDB/fdb-record-layer/issues/81)
* **Feature** Covering index plans have a more human-readable string representation [(PR #77)](https://github.com/FoundationDB/fdb-record-layer/pull/77)

{#release-2-1-13-0}

### 2.1.13.0

* **Bug fix** A `FanOut` index could have been chosen by the query planner if no other index existed instead of a record scan even though that could have resulted in missing results [(Issue #75)](https://github.com/FoundationDB/fdb-record-layer/issues/75)

{#release-2-1-12-0}

### 2.1.12.0

* **Feature** Text indexes can now be included as part of covering index plans if all required results in the query are covered by the index [(Issue #25)](https://github.com/FoundationDB/fdb-record-layer/issues/25)

{#release-2-1-11-0}

### 2.1.11.0

* **Feature** Records can now be preloaded and cached to acheive better pipelining in otherwise blocking contexts [(PR #72)](https://github.com/FoundationDB/fdb-record-layer/pull/72)

{#release-2-1-10-0}

### 2.1.10.0

* **Feature** A new record type key expression allows for structuring data in a record store more akin to how tables are stored in a traditional relational database [(Issue #27)](https://github.com/FoundationDB/fdb-record-layer/issues/27)
