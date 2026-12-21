# Notes: fdb-record-layer-lucene/src/test/java/com/apple/foundationdb/record/lucene/directory/PendingWriteQueueTest.java
## Visits
- 2026-11-16 65f9c37bc
- 2026-12-20 cefaa7603
## Production code
- fdb-record-layer-lucene/src/main/java/com/apple/foundationdb/record/lucene/directory/PendingWriteQueue.java
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/provider/foundationdb/SplitHelper.java (KeyValueUnsplitter)
- fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/cursors/RowLimitedCursor.java
## Explored
- replayQueuedOperations with exactly maxEntriesToReplay entries: was AQA-11; fixed upstream (reads limit+1 and counts entries), test now PASSES.
- replayQueuedOperations with N+1 entries: fails as documented (PASS).
- getQueueCursor with ExecuteProperties skip: AQA-12, still failing at cefaa7603 (skip still cleared on inner, never applied).
- getQueueCursor with scannedBytesLimit=10 over split (250KB) entries + continuations: each entry returned exactly once (PASS).
- getQueueCursor reverse scan, returnedRowLimit=1 + continuations, over a mix of split (250KB) and small entries: each entry once, reverse order, full value (PASS).
- replay of insert/delete/insert of same pk plus insert/delete of another pk: exactly one live doc, queue order honored (PASS).
- maxQueueSize enforcement: exactly N enqueues in one tx OK, N+1 rejected (same tx and new tx, RYW sees ADD), clearEntry frees room, counter stays consistent (PASS).
## Rejected
## Untried
- getQueueCursor with skip + returnedRowLimit + continuation interaction (once skip is fixed).
- clearEntry of an entry obtained with allowIncarnation=false queue (key tuple size 1) and counter consistency.
- enqueue with maxQueueSize when counter has drifted negative (e.g. clearEntry on uninitialized counter).
- replayQueuedOperations of INSERT entries with PRIMARY_KEY_SERIALIZATION_FORMAT index option (BinaryPoint delete path vs. insert).
- replayQueuedOperations with maxEntriesToReplay = Integer.MAX_VALUE (new branch skips the limit) and negative values.
- clearEntry of the same entry twice in one transaction: counter decremented twice (no existence check).
