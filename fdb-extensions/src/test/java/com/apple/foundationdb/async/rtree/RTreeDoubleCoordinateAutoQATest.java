/*
 * RTreeDoubleCoordinateAutoQATest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.apple.foundationdb.async.rtree;

import com.apple.foundationdb.Database;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.test.TestDatabaseExtension;
import com.apple.foundationdb.test.TestExecutors;
import com.apple.foundationdb.test.TestSubspaceExtension;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.test.Tags;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.provider.Arguments;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Additional tests for {@code double} coordinates in {@link RTree} and {@link RTreeHilbertCurveHelpers}.
 */
@Tag(Tags.RequiresFDB)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class RTreeDoubleCoordinateAutoQATest {

    @RegisterExtension
    static final TestDatabaseExtension dbExtension = new TestDatabaseExtension();
    @RegisterExtension
    TestSubspaceExtension rtSubspace = new TestSubspaceExtension(dbExtension);
    @RegisterExtension
    TestSubspaceExtension rtSecondarySubspace = new TestSubspaceExtension(dbExtension);

    private Database db;

    @BeforeEach
    void setUpDb() {
        db = dbExtension.getDatabase();
    }

    static Stream<Arguments> configs() {
        return Stream.of(
                Arguments.of(RTree.newConfigBuilder().setMinM(4).setMaxM(8).setUseNodeSlotIndex(false)
                        .setStorage(RTree.Storage.BY_SLOT).build()),
                Arguments.of(RTree.newConfigBuilder().setMinM(4).setMaxM(8).setUseNodeSlotIndex(true)
                        .setStorage(RTree.Storage.BY_SLOT).build()),
                Arguments.of(RTree.newConfigBuilder().setMinM(4).setMaxM(8).setUseNodeSlotIndex(false)
                        .setStorage(RTree.Storage.BY_NODE).build()),
                Arguments.of(RTree.newConfigBuilder().setMinM(4).setMaxM(8).setUseNodeSlotIndex(true)
                        .setStorage(RTree.Storage.BY_NODE).setStoreHilbertValues(false).build()));
    }

    @Test
    void updateOfExistingItemReplacesValueWithByNodeStorage() {
        // BUG AQA-63: the update path never puts newSlot into the node, and ByNodeStorageAdapter.writeLeafNodeSlot
        // ignores the slot and persists the unchanged node. Spec: RTree.insertOrUpdateSlot javadoc ("updates an
        // existing slot"); StorageAdapter.writeLeafNodeSlot javadoc ("@param itemSlot the node slot to persist").
        // insertOrUpdate of an existing (point, key suffix) must replace the stored value; checked with the default
        // BY_NODE storage
        final RTree rTree = newRTree(RTree.newConfigBuilder().setStorage(RTree.Storage.BY_NODE).build());
        final RTree.Point point = new RTree.Point(Tuple.from(1.0, 2.0));
        db.run(tr -> rTree.insertOrUpdate(tr, point, Tuple.from("k"), Tuple.from("old")).join());
        db.run(tr -> rTree.insertOrUpdate(tr, point, Tuple.from("k"), Tuple.from("new")).join());

        Assertions.assertThat(itemsWithKeyK(rTree)).containsExactly(point + "=new");
    }

    @Nonnull
    private RTree newRTree(@Nonnull final RTree.Config config) {
        return new RTree(rtSubspace.getSubspace(), rtSecondarySubspace.getSubspace(),
                TestExecutors.defaultThreadPool(), config, RTreeHilbertCurveHelpers::hilbertValue,
                NodeHelpers::newSequentialNodeId, OnWriteListener.NOOP, OnReadListener.NOOP);
    }

    @Nonnull
    private List<ItemSlot> scanAll(@Nonnull final RTree rTree) {
        return db.run(tr -> AsyncUtil.collectRemaining(rTree.scan(tr, mbr -> true, (l, h) -> true)).join());
    }

    @Nonnull
    private List<String> itemsWithKeyK(@Nonnull final RTree rTree) {
        return scanAll(rTree).stream()
                .filter(itemSlot -> itemSlot.getKeySuffix().equals(Tuple.from("k")))
                .map(itemSlot -> itemSlot.getPosition() + "=" + itemSlot.getValue().getString(0))
                .collect(Collectors.toList());
    }
}
