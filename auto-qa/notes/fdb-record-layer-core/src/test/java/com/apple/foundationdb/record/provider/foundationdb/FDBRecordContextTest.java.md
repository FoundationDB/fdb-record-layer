# Notes: fdb-record-layer-core/src/test/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordContextTest.java
## Visits
- 2026-11-16 65f9c37bc
- 2026-12-20 cefaa7603bb4b55451b28ce527352f297cbbc168
## Production code
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/FDBRecordContext.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/IndexStateCommitCheck.java (main user of named commit checks)
- fdb-extensions/src/main/java/com/apple/foundationdb/util/CallbackUtils.java (post-commit/post-close hook invocation)
## Explored
- Recent FDBRecordContext changes (last 60 days) are javadoc-only; commit check behavior unchanged.
- 65f9c37bc..cefaa7603: only change is AfterCommitPostCommit made final. Nothing behavioral.
- Commit check added (synchronously) by another commit check during commit: CANDIDATE BUG (later rejected, see Rejected).
- runCommitChecks() then commit(): CANDIDATE BUG (later rejected, see Rejected).
- Concurrent addCommitCheck(name, ...) vs removeCommitChecks: AQA-10 (CME in removeCommitChecks). Still fails.
- Transaction id sanitization: covered by TEST_FILE (ascii truncation, non-ascii null).
- Post-commit / post-close hooks (ordering, failures, failing commit check, same name): already well covered in FDBDatabaseTest (testPostCommitHooks, testPostClose*, testCommitCheckFails). Not repeated.
- Version mutation added by a future registered with addCommitCheck(CompletableFuture) that is still pending at commit: CANDIDATE BUG - mutation silently dropped. commitAsync flushes versionMutationCache right after starting runCommitChecks(), before waiting for the checks (FDBRecordContext.java ~477-479). Test addVersionMutationFromPendingCommitCheckIsFlushed.
- updateVersionMutation with remapping returning null: CANDIDATE BUG - NPE (merge returns null, then .getRight()). The code explicitly maps a null remap result to null (removal) and the method is @Nullable. Test updateVersionMutationRemappingToNullRemovesMutation.
- setMetaDataVersionStamp: null within the writing transaction, and after commit equals getVersionStamp() read back in a new transaction: PASS.
## Rejected
- runCommitChecks() then commit() runs each check twice: verifier REJECTED. checkAsync is guaranteed to run at commit and may also run earlier; checks are written to tolerate repeated calls, and commit must re-run them.
- A commit check added from inside a running commit check is skipped: verifier REJECTED. Registering checks while commit checks are iterated is not covered by the API contract (javadoc describes checks registered before commit).
- First version of the pending-commit-check version mutation test used a tr.get() as the pending future: passed because the read completed before commit flushed the cache. Use a delayed future to make the race deterministic.
## Untried
- CommitCheck.check() throwing synchronously: commitAsync throws instead of returning a failed future, and the transaction is left open (async failures close it). No javadoc promises either behavior.
- A PostCommit hook that calls addPostCommit/addAfterCommit while running: runPostCommits clears the map in `finally`, so the newly added hook is silently dropped. No javadoc promise; weak.
- removeCommitCheck (lock `this`, from whenComplete on another thread) racing runCommitChecks (lock map) during commitAsync.
- AfterCommitPostCommit.get uses CompletableFuture.runAsync on the common pool instead of the context executor (loses MDC/executor wrapping, see contextExecutor test).
- reportConflictingKeys + commit failure caused by a commit check: verify getNotCommittedConflictingKeys stays null and no extra read happens on a closed transaction.
- Two outer commit checks where the first adds a third: expect ConcurrentModificationException from commit (likely rejected like the single-check variant).
- putInSessionIfAbsent actually overwrites (session.put). Only the method name says "IfAbsent"; javadoc says "Put an object". Weak spec; callers (FDBDirectoryManager) check-then-put under context lock.
- setReadVersion after a getReadVersionAsync that completed exceptionally throws "read version request is outstanding" (message wrong; request done). Hard to make GRV fail without killing the transaction.
- Same pending-commit-check race through FDBRecordStore: saveRecordAsync of a record with incomplete version registered via addCommitCheck(future) instead of being awaited.
