# Notes: fdb-extensions/src/test/java/com/apple/foundationdb/async/rtree/RTreeDoubleCoordinateTest.java
## Visits
- 2026-11-17 14daf66b7
- 2026-12-20 cefaa7603
## Production code
- fdb-extensions/src/main/java/com/apple/foundationdb/async/rtree/RTree.java (Point, Rectangle, scan, insertOrUpdate, delete)
- fdb-extensions/src/main/java/com/apple/foundationdb/async/rtree/RTreeHilbertCurveHelpers.java
- fdb-extensions/src/main/java/com/apple/foundationdb/async/rtree/ByNodeStorageAdapter.java, BySlotStorageAdapter.java (writeLeafNodeSlot)
## Explored
- Insert/validate/full scan/delete of 2D points from special doubles (+-0.0, +-inf, NaN, +-MAX, +-MIN_VALUE, 1e+-300) across BY_SLOT/BY_NODE, node slot index on/off, storeHilbertValues false: PASS (scan in (hilbert, key) order, storage empty after delete).
- Box scan pruned with Rectangle.isOverlapping vs brute-force Rectangle.contains, incl. -0.0/0.0 boundaries: PASS.
- Mixed Long/Double/null coordinates in one dimension: tree valid, Hilbert-ordered scan, continuation resume, delete: PASS. (Tuple order puts all longs before all doubles; Hilbert uses numeric sortable longs; inconsistent but harmless since MBR pruning uses Tuple order everywhere.)
- 1D Hilbert order -inf < -MAX < MAX < +inf < NaN: PASS.
- toSortableLong: bijective on doubles (NaN canonicalized via doubleToLongBits); null and Long.MIN_VALUE collide on Hilbert value, as do long 0 and double 0.0 (harmless, key disambiguates).
- 2026-12-20: production diff since 14daf66b7 is cosmetic only (final classes, removed comments).
- 3000 random double points (incl. special doubles, tiny y range), batched inserts, depth >= 4, delete random 2/3 in batches, validate + scan: PASS on all 4 configs.
- (0.0,0.0), (-0.0,-0.0), (NaN,NaN) with same key suffix are distinct items, independent delete: PASS.
- 40 concurrent transactions (default config) inserting 5 gaussian points each, retries via db.runAsync: PASS (valid tree, all items once).
- insertOrUpdate of an existing (point, key) with a new value: CANDIDATE BUG with BY_NODE storage (the default): value stays old. Update path in RTree.insertOrUpdateSlot calls storageAdapter.writeLeafNodeSlot(targetNode, newSlot) without putting newSlot into targetNode; ByNodeStorageAdapter.writeLeafNodeSlot ignores itemSlot and re-persists the unchanged node. BY_SLOT writes the slot directly and works. Not double-specific.
## Rejected
- Resumed scan(lastHilbertValue, lastKey) returning only items after the watermark: scan resumes at leaf granularity and returns earlier items of the same leaf; javadoc says items in leaves are not filtered and RTreeIndexHelper filters with compareHilbertValueAndKey > 0. Test filters now.
- Concurrent insertOrUpdate calls inside one transaction (whenAll): not a supported usage pattern; inserts in a transaction are chained sequentially instead.
## Untried
- Rectangle.area() with infinite or null coordinates throws (NumberFormatException/NPE); area() unused in production and no javadoc, so not reportable unless a caller appears.
- Float coordinates (Tuple.from(1.5f)) truncate to long in Hilbert value; javadoc only promises Long/Double.
- Impact of the BY_NODE update bug at the record layer: MULTIDIMENSIONAL index (RTreeIndexHelper.insertOrUpdate) when a record is re-saved with the same point and primary key but a changed value part (covering value).
- Concurrent deletes and inserts mixed across transactions with BY_SLOT and node slot index.
