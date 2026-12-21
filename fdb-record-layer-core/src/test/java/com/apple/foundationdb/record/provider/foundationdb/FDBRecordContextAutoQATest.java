/*
 * FDBRecordContextAutoQATest.java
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

package com.apple.foundationdb.record.provider.foundationdb;

import com.apple.foundationdb.MutationType;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.async.MoreAsyncUtil;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.test.FDBDatabaseExtension;
import com.apple.foundationdb.record.test.TestKeySpace;
import com.apple.foundationdb.record.test.TestKeySpacePathManagerExtension;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.apple.test.Tags;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests of the {@link FDBRecordContext} class, focused on commit checks.
 */
@Tag(Tags.RequiresFDB)
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class FDBRecordContextAutoQATest {
    @RegisterExtension
    final FDBDatabaseExtension dbExtension = new FDBDatabaseExtension();
    @RegisterExtension
    final TestKeySpacePathManagerExtension pathManager = new TestKeySpacePathManagerExtension(dbExtension);
    private FDBDatabase fdb;

    @BeforeEach
    void getFDB() {
        fdb = dbExtension.getDatabase();
    }

    @Test
    void concurrentAddAndRemoveCommitChecks() throws InterruptedException {
        // BUG AQA-10: the commit-check map is guarded by two different locks (this and the map), so concurrent
        // removeCommitChecks and addCommitCheck throw ConcurrentModificationException. Spec: invariant stated by the
        // synchronization in FDBRecordContext and the comment in removeCommitChecks.
        // addCommitCheck and removeCommitChecks are both meant to be thread safe (both synchronize), so adding checks
        // from one thread while removing completed checks from another must not corrupt the commit check map.
        final int count = 200_000;
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final AtomicBoolean adding = new AtomicBoolean(true);
        final CountDownLatch start = new CountDownLatch(1);
        try (FDBRecordContext context = fdb.openContext()) {
            final Thread adder = new Thread(() -> runCatching(errors, () -> {
                start.await();
                try {
                    for (int i = 0; i < count; i++) {
                        context.addCommitCheck("check_" + i, FDBRecordContext.CommitCheckAsync.fromFuture(AsyncUtil.DONE));
                    }
                } finally {
                    adding.set(false);
                }
            }));
            final Thread remover = new Thread(() -> runCatching(errors, () -> {
                start.await();
                while (adding.get()) {
                    final List<CompletableFuture<Void>> removed = context.removeCommitChecks(check -> true, err -> false);
                    AsyncUtil.whenAll(removed).join();
                }
            }));
            adder.start();
            remover.start();
            start.countDown();
            adder.join();
            remover.join();
            if (!errors.isEmpty()) {
                throw new AssertionError("concurrent commit check modification failed", errors.peek());
            }
            AsyncUtil.whenAll(context.removeCommitChecks(check -> true, err -> false)).join();
            assertThat(context.getCommitChecks(check -> true)).isEmpty();
        }
    }

    @Test
    void addVersionMutationFromPendingCommitCheckIsFlushed() {
        // BUG AQA-58: commitAsync flushes versionMutationCache before waiting for commit checks, so a version
        // mutation added by a pending check is lost. Spec: FDBRecordContext.addVersionMutation javadoc (~1390,
        // "commitAsync ... flush these mutations ... prior to calling commit"); addCommitCheck(CompletableFuture)
        // javadoc (~820).
        // A version mutation added by a future registered with addCommitCheck(CompletableFuture) must be written,
        // since commit waits for that future and commitAsync promises to flush cached version mutations.
        final Subspace subspace = rawSubspace();
        final byte[] key = subspace.pack(Tuple.from("versioned"));
        try (FDBRecordContext context = fdb.openContext()) {
            final CompletableFuture<Void> pending = MoreAsyncUtil.delayedFuture(100, TimeUnit.MILLISECONDS, context.getScheduledExecutor())
                    .thenAccept(ignore -> context.addVersionMutation(MutationType.SET_VERSIONSTAMPED_VALUE, key,
                            Tuple.from(Versionstamp.incomplete(0)).packWithVersionstamp()));
            context.addCommitCheck(pending);
            context.ensureActive().set(subspace.pack(Tuple.from("plain")), Tuple.from("value").pack());
            context.commit();
            assertThat(pending).isCompleted();
        }
        try (FDBRecordContext context = fdb.openContext()) {
            assertThat(context.ensureActive().get(key).join()).isNotNull();
        }
    }

    @Test
    void updateVersionMutationRemappingToNullRemovesMutation() {
        // BUG AQA-59: updateVersionMutation dereferences the null result of merge() when the remapping function
        // returns null. Spec: FDBRecordContext.updateVersionMutation (1466-1477): @Nullable return and an explicit
        // null-removal branch in the merge lambda.
        // updateVersionMutation explicitly handles a remapping function returning null (Map.merge removal) and is
        // declared @Nullable, so it should return null and drop the cached mutation instead of failing.
        final Subspace subspace = rawSubspace();
        final byte[] key = subspace.pack(Tuple.from("versioned"));
        final byte[] param = Tuple.from(Versionstamp.incomplete(0)).packWithVersionstamp();
        try (FDBRecordContext context = fdb.openContext()) {
            context.addVersionMutation(MutationType.SET_VERSIONSTAMPED_VALUE, key, param);
            final byte[] result = context.updateVersionMutation(MutationType.SET_VERSIONSTAMPED_VALUE, key, param,
                    (oldParam, newParam) -> null);
            assertThat(result).isNull();
            assertThat(context.removeVersionMutation(key)).isNull();
        }
    }

    @Test
    void setMetaDataVersionStampMatchesCommittedVersionStamp() {
        // After committing setMetaDataVersionStamp, getVersionStamp is the value later read back as the meta-data
        // version stamp, and the stamp reads as null within the writing transaction.
        final byte[] committedStamp;
        try (FDBRecordContext context = fdb.openContext()) {
            context.setMetaDataVersionStamp();
            assertThat(context.getMetaDataVersionStamp(IsolationLevel.SERIALIZABLE)).isNull();
            context.commit();
            committedStamp = context.getVersionStamp();
        }
        assertThat(committedStamp).isNotNull();
        try (FDBRecordContext context = fdb.openContext()) {
            assertThat(context.getMetaDataVersionStamp(IsolationLevel.SNAPSHOT)).isEqualTo(committedStamp);
        }
    }

    @Nonnull
    private Subspace rawSubspace() {
        try (FDBRecordContext context = fdb.openContext()) {
            return pathManager.createPath(TestKeySpace.RAW_DATA).toSubspace(context);
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void runCatching(@Nonnull ConcurrentLinkedQueue<Throwable> errors, @Nonnull ThrowingRunnable runnable) {
        try {
            runnable.run();
        } catch (Throwable t) {
            errors.add(t);
        }
    }
}
