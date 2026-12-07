/*
 * IndexingBase.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2020 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.FDBException;
import com.apple.foundationdb.MutationType;
import com.apple.foundationdb.Range;
import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.async.MoreAsyncUtil;
import com.apple.foundationdb.async.RangeSet;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.IndexBuildProto;
import com.apple.foundationdb.record.IndexState;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.PipelineOperation;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.RecordCursorStartContinuation;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataProvider;
import com.apple.foundationdb.record.RecordStoreState;
import com.apple.foundationdb.record.ScanProperties;
import com.apple.foundationdb.record.TupleRange;
import com.apple.foundationdb.record.logging.KeyValueLogMessage;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.MetaDataException;
import com.apple.foundationdb.record.metadata.SyntheticRecordType;
import com.apple.foundationdb.record.provider.common.StoreTimer;
import com.apple.foundationdb.record.provider.common.StoreTimerSnapshot;
import com.apple.foundationdb.record.provider.foundationdb.indexing.IndexingHeartbeat;
import com.apple.foundationdb.record.provider.foundationdb.indexing.IndexingRangeSet;
import com.apple.foundationdb.record.provider.foundationdb.indexing.IndexingTrackingTable;
import com.apple.foundationdb.record.query.plan.RecordQueryPlanner;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordFromStoredRecordPlan;
import com.apple.foundationdb.record.query.plan.synthetic.SyntheticRecordPlanner;
import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.apple.foundationdb.subspace.Subspace;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * A base class for different types of online indexing process.
 */
@API(API.Status.INTERNAL)
public abstract class IndexingBase {

    @Nonnull
    private static final Logger LOGGER = LoggerFactory.getLogger(IndexingBase.class);
    @Nonnull
    protected final IndexingCommon common; // to be used by extenders
    @Nonnull
    protected final OnlineIndexer.IndexingPolicy policy;
    @Nonnull
    private final IndexingThrottle throttle;
    private final boolean isScrubber;

    private long timeOfLastProgressLogMillis = 0;
    private StoreTimerSnapshot lastProgressSnapshot = null;
    private boolean forceStampOverwrite = false;
    private final long startingTimeMillis;
    private Map<String, IndexingMerger> indexingMergerMap = null;
    private Map<String, IndexingPendingWriteQueue> indexingDrainerMap = null;
    @Nullable
    private IndexingHeartbeat heartbeat = null; // this will stay null for index scrubbing

    IndexingBase(@Nonnull IndexingCommon common,
                 @Nonnull OnlineIndexer.IndexingPolicy policy) {
        this(common, policy, false);
    }


    IndexingBase(@Nonnull IndexingCommon common,
                 @Nonnull OnlineIndexer.IndexingPolicy policy,
                 boolean isScrubber) {
        this.common = common;
        this.policy = policy;
        this.isScrubber = isScrubber;
        this.throttle = new IndexingThrottle(common, isScrubber);
        this.startingTimeMillis = System.currentTimeMillis();
    }

    // helper functions
    protected FDBDatabaseRunner getRunner() {
        return common.getRunner();
    }

    @SuppressWarnings("squid:S1452")
    protected CompletableFuture<FDBRecordStore> openRecordStore(@Nonnull FDBRecordContext context) {
        return common.getRecordStoreBuilder().copyBuilder().setContext(context).openAsync();
    }

    // Turn a (possibly null) tuple into a (possibly null) byte array.
    @Nullable
    protected static byte[] packOrNull(@Nullable Tuple tuple) {
        return (tuple == null) ? null : tuple.pack();
    }

    @Nonnull
    protected CompletableFuture<FDBStoredRecord<Message>> recordIfInIndexedTypes(FDBStoredRecord<Message> rec) {
        return CompletableFuture.completedFuture( rec != null && common.getAllRecordTypes().contains(rec.getRecordType()) ? rec : null);
    }

    // buildIndexAsync - the main indexing function. Builds and commits indexes asynchronously; throttling to avoid overloading the system.
    @SuppressWarnings("PMD.CloseResource")
    public CompletableFuture<Void> buildIndexAsync(boolean markReadable) {
        KeyValueLogMessage message = KeyValueLogMessage.build("build index online",
                LogMessageKeys.SHOULD_MARK_READABLE, markReadable,
                LogMessageKeys.INDEXER_ID, common.getIndexerId());
        long startNanos = System.nanoTime();
        FDBDatabaseRunner runner = getRunner();
        final FDBStoreTimer timer = runner.getTimer();
        if (timer != null) {
            lastProgressSnapshot = StoreTimerSnapshot.from(timer);
        }
        return MoreAsyncUtil.composeWhenComplete(
                handleStateAndDoBuildIndexAsync(markReadable, message),
                (result, ex) -> {
                    // proper log
                    message.addKeysAndValues(indexingLogMessageKeyValues()) // add these here to pick up state accumulated during build
                            .addKeysAndValues(common.indexLogMessageKeyValues())
                            .addKeyAndValue(LogMessageKeys.TOTAL_MICROS, TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - startNanos));
                    if (LOGGER.isWarnEnabled() && (ex != null)) {
                        message.addKeyAndValue(LogMessageKeys.RESULT, "failure");
                        message.addKeysAndValues(throttle.logMessageKeyValues()); // this "last attempt" snapshot information can help debugging
                        LOGGER.warn(message.toString(), ex);
                    } else if (LOGGER.isInfoEnabled()) {
                        message.addKeyAndValue(LogMessageKeys.RESULT, "success");
                        LOGGER.info(message.toString());
                    }
                    // Here: if the heartbeats were not fully cleared while marking the index as readable, they will be cleared in
                    // this dedicated transaction. Clearing the heartbeats at the end of the indexing session is a "best effort"
                    // operation, hence exceptions are ignored.
                    return clearHeartbeats()
                            .handle((ignoreRet, ignoreEx) -> null);
                },
                getRunner().getDatabase()::mapAsyncToSyncException
        );
    }

    abstract List<Object> indexingLogMessageKeyValues();

    @Nonnull
    private CompletableFuture<Void> handleStateAndDoBuildIndexAsync(boolean markReadable, KeyValueLogMessage message) {
        /*
         * Multi target:
         * The primary and follower indexes must the same state.
         * If the primary is disabled, a follower is write_only/readable, and the policy for write_only/readable is
         *   rebuild - the follower's state will be cleared.
         * If the primary is cleared, all the followers are cleared (must match stamps/ranges).
         * If the primary is write_only, and the followers' stamps/ranges do not match, it would be caught during indexing.
         */
        final List<Index> targetIndexes = common.getTargetIndexes();
        final Index primaryIndex = targetIndexes.get(0);
        return getRunner().runAsync(context -> openRecordStore(context).thenCompose(store -> {
            IndexState indexState = store.getIndexState(primaryIndex);
            if (isScrubber) {
                validateOrThrowEx(indexState.isScannable(), "Scrubber was called for a non-readable index. Index:" + primaryIndex.getName() + " State: " + indexState);
                return setScrubberTypeOrThrow(store).thenApply(ignore -> true);
            }
            OnlineIndexer.IndexingPolicy.DesiredAction desiredAction = policy.getStateDesiredAction(indexState);
            if (desiredAction == OnlineIndexer.IndexingPolicy.DesiredAction.ERROR) {
                throw new ValidationException("Index state is not as expected",
                        LogMessageKeys.INDEX_NAME, primaryIndex.getName(),
                        LogMessageKeys.INDEX_VERSION, primaryIndex.getLastModifiedVersion(),
                        LogMessageKeys.INDEX_STATE, indexState
                        );
            }
            if (desiredAction == OnlineIndexer.IndexingPolicy.DesiredAction.MARK_READABLE) {
                return markIndexReadable(markReadable)
                        .thenCompose(ignore -> AsyncUtil.READY_FALSE);
            }
            boolean shouldClear = desiredAction == OnlineIndexer.IndexingPolicy.DesiredAction.REBUILD;
            boolean shouldBuild = shouldClear || !indexState.isReadable();
            message.addKeyAndValue(LogMessageKeys.INITIAL_INDEX_STATE, indexState);
            message.addKeyAndValue(LogMessageKeys.INDEXING_POLICY_DESIRED_ACTION, desiredAction);
            message.addKeyAndValue(LogMessageKeys.SHOULD_BUILD_INDEX, shouldBuild);
            message.addKeyAndValue(LogMessageKeys.SHOULD_CLEAR_EXISTING_DATA, shouldClear);

            if (!shouldBuild) {
                return AsyncUtil.READY_FALSE; // do not index
            }
            validateSyntheticLookupIndexes(store);

            List<Index> indexesToClear = new ArrayList<>(targetIndexes.size());
            if (shouldClear) {
                indexesToClear.add(primaryIndex);
                enforceStampOverwrite(); // The code can work without this line, but it'll save probing the missing ranges
            }

            boolean continuedBuild = !shouldClear && indexState.isWriteOnly();
            for (Index targetIndex : targetIndexes.subList(1, targetIndexes.size())) {
                // Must follow the primary index status. The write-only variants (plain, with queue, with tracking) are the same status.
                IndexState state = store.getIndexState(targetIndex);
                if (state != indexState && !(state.isWriteOnly() && indexState.isWriteOnly())) {
                    if (policy.getStateDesiredAction(state) != OnlineIndexer.IndexingPolicy.DesiredAction.REBUILD ||
                            continuedBuild) {
                        throw new ValidationException("A target index state doesn't match the primary index state",
                                LogMessageKeys.INDEX_NAME, primaryIndex.getName(),
                                LogMessageKeys.INDEX_STATE, indexState,
                                LogMessageKeys.TARGET_INDEX_NAME, targetIndex.getName(),
                                LogMessageKeys.TARGET_INDEX_STATE, state);
                    }
                    // just clear this one, the primary is disabled
                    indexesToClear.add(targetIndex);
                } else if (shouldClear) {
                    indexesToClear.add(targetIndex);
                }
            }

            return AsyncUtil.whenAll(indexesToClear.stream().map(store::clearAndMarkIndexWriteOnly).collect(Collectors.toList()))
                    .thenCompose(vignore -> markIndexesWriteOnly(continuedBuild, store))
                    .thenCompose(vignore -> setIndexingTypeOrThrow(store, continuedBuild))
                    .thenApply(ignore -> cacheQueuedIndexes(store));
        }), common.indexLogMessageKeyValues("IndexingBase::handleIndexingState")
        ).thenCompose(doIndex ->
                doIndex ?
                buildIndexInternalAsync().thenApply(ignore -> markReadable) :
                AsyncUtil.READY_FALSE
        ).thenCompose(this::markIndexReadable
        ).thenApply(ignore -> null);
    }

    /**
     * Refuse to build an index on a synthetic record type whose records cannot be generated with the store's current
     * index states, because a join to a constituent of another synthetic record type needs a readable index on that
     * type. This happens before the index is marked write-only, as maintaining a write-only index whose records cannot
     * be generated would make saving the records they are generated from fail.
     */
    private void validateSyntheticLookupIndexes(@Nonnull FDBRecordStore store) {
        final RecordMetaData metaData = store.getRecordMetaData();
        final RecordStoreState recordStoreState = store.getRecordStoreState().withWriteOnlyIndexes(
                common.getTargetIndexes().stream().map(Index::getName).collect(Collectors.toList()));
        for (IndexingCommon.IndexContext indexContext : common.getTargetIndexContexts()) {
            if (indexContext.isSynthetic) {
                for (SyntheticRecordType<?> composedType : SyntheticRecordPlanner.composedRecordTypesForIndex(metaData, indexContext.index)) {
                    SyntheticRecordPlanner.validateLookupIndexes(metaData, recordStoreState, composedType);
                }
            }
        }
    }

    private boolean cacheQueuedIndexes(FDBRecordStore store) {
        common.setQueuedIndexes(
                common.getTargetIndexes().stream()
                        .filter(index -> store.getIndexState(index).isWriteOnlyWithQueue())
                        .toList());
        // always return true -> doIndex
        return true;
    }

    private CompletableFuture<Void> markIndexesWriteOnly(boolean continueBuild, FDBRecordStore store) {
        if (continueBuild) {
            if (LOGGER.isInfoEnabled() && common.getTargetIndexes().stream().anyMatch(index ->
                    policy.shouldUsePendingWriteQueue(index) || policy.shouldUseWriteOnlyWithTracking(index))) {
                // Index states are left as they are, so PWQ or write-only-with-tracking requests might be ignored
                LOGGER.info(KeyValueLogMessage.build("continued build; not changing index states")
                        .addKeysAndValues(common.indexLogMessageKeyValues())
                        .toString());
            }
            return AsyncUtil.DONE;
        }
        return forEachTargetIndexContext(indexContext -> markSingleIndexWriteOnly(store, indexContext));
    }

    @Nonnull
    private CompletableFuture<Boolean> markSingleIndexWriteOnly(final FDBRecordStore store, final IndexingCommon.IndexContext indexContext) {
        final Index index = indexContext.index;
        final IndexMaintainer maintainer = store.getIndexMaintainer(index);
        if (policy.shouldUseWriteOnlyWithTracking(index)) {
            final String trackingRefusalReason = writeOnlyWithTrackingRefusalReason(store, indexContext, maintainer);
            if (trackingRefusalReason == null) {
                if (LOGGER.isInfoEnabled()) {
                    LOGGER.info(KeyValueLogMessage.build("marking index write-only-with-tracking")
                            .addKeysAndValues(common.indexLogMessageKeyValues())
                            .addKeyAndValue(LogMessageKeys.INDEX_NAME, index.getName())
                            .toString());
                }
                return store.markIndexWriteOnly(index, IndexState.WRITE_ONLY_WITH_TRACKING);
            }
            if (LOGGER.isWarnEnabled()) {
                LOGGER.warn(KeyValueLogMessage.build("write-only-with-tracking refused, marking write-only")
                        .addKeysAndValues(common.indexLogMessageKeyValues())
                        .addKeyAndValue(LogMessageKeys.INDEX_NAME, index.getName())
                        .addKeyAndValue(LogMessageKeys.REASON, trackingRefusalReason)
                        .addKeyAndValue(LogMessageKeys.FORMAT_VERSION, store.getFormatVersionEnum())
                        .toString());
            }
        }
        if (!policy.shouldUsePendingWriteQueue(index)) {
            return store.markIndexWriteOnly(index);
        }
        final String refusalReason = pendingWriteQueueRefusalReason(store, index, maintainer);
        if (refusalReason == null) {
            if (LOGGER.isInfoEnabled()) {
                LOGGER.info(KeyValueLogMessage.build("PWQ: marking index write-only-with-queue")
                        .addKeysAndValues(common.indexLogMessageKeyValues())
                        .addKeyAndValue(LogMessageKeys.INDEX_NAME, index.getName())
                        .toString());
            }
            return store.markIndexWriteOnly(index, IndexState.WRITE_ONLY_WITH_QUEUE);
        }
        if (LOGGER.isWarnEnabled()) {
            LOGGER.warn(KeyValueLogMessage.build("PWQ: refuse request, mark write-only")
                    .addKeysAndValues(common.indexLogMessageKeyValues())
                    .addKeyAndValue(LogMessageKeys.INDEX_NAME, index.getName())
                    .addKeyAndValue(LogMessageKeys.REASON, refusalReason)
                    .addKeyAndValue(LogMessageKeys.FORMAT_VERSION, store.getFormatVersionEnum())
                    .toString());
        }
        return store.markIndexWriteOnly(index);
    }

    @Nullable
    private String writeOnlyWithTrackingRefusalReason(@Nonnull final FDBRecordStore store,
                                              @Nonnull final IndexingCommon.IndexContext indexContext,
                                              @Nonnull final IndexMaintainer maintainer) {
        if (policy.shouldUsePendingWriteQueue(indexContext.index)) {
            return "PENDING_WRITE_QUEUE_REQUESTED";
        }
        if (maintainer.isIdempotent()) {
            return "IDEMPOTENT_INDEX";
        }
        if (indexContext.isSynthetic) {
            return "SYNTHETIC_INDEX";
        }
        if (!store.getFormatVersionEnum().isAtLeast(FormatVersion.WRITE_ONLY_WITH_TRACKING)) {
            return "FORMAT_VERSION_TOO_LOW";
        }
        return null;
    }

    @Nullable
    private String pendingWriteQueueRefusalReason(@Nonnull final FDBRecordStore store,
                                                  @Nonnull final Index index,
                                                  @Nonnull final IndexMaintainer maintainer) {
        if (policy.isMutual()) {
            return "MUTUAL_INDEXING";
        }
        if (!maintainer.isPendingWriteQueueAllowed()) {
            return "MAINTAINER_DOES_NOT_ALLOW_QUEUE";
        }
        if (index.getRootExpression().versionColumns() != 0) {
            return "INDEX_KEY_CONTAINS_RECORD_VERSION";
        }
        if (!store.getFormatVersionEnum().isAtLeast(FormatVersion.WRITE_ONLY_WITH_QUEUE)) {
            return "FORMAT_VERSION_TOO_LOW";
        }
        return null;
    }

    @Nonnull
    public CompletableFuture<Boolean> markReadableIfBuilt() {
        AtomicBoolean allReadable = new AtomicBoolean(true);
        return getRunner().runAsync(context -> openRecordStore(context).thenCompose(store ->
            forEachTargetIndex(index -> {
                if (store.getIndexState(index).isReadable()) {
                    return AsyncUtil.DONE;
                }
                final IndexingRangeSet rangeSet = IndexingRangeSet.forIndexBuild(store, index);
                return rangeSet.firstMissingRangeAsync()
                        .thenCompose(range -> {
                            if (range != null) {
                                allReadable.set(false);
                                return AsyncUtil.DONE;
                            }
                            // Index is built because there is no missing range.
                            return store.markIndexReadable(index)
                                    // markIndexReadable will return false if the index was already readable
                                    .thenApply(vignore2 -> null);
                        });
            })
        ).thenApply(ignore -> allReadable.get()), common.indexLogMessageKeyValues("IndexingBase::markReadableIfBuilt"));
    }

    @Nonnull
    public CompletableFuture<Boolean> markIndexReadable(boolean markReadablePlease) {
        if (!markReadablePlease) {
            return AsyncUtil.READY_FALSE; // they didn't say please..
        }

        AtomicReference<RuntimeException> runtimeExceptionAtomicReference = new AtomicReference<>();
        AtomicBoolean anythingChanged = new AtomicBoolean(false);

        // Mark each index readable in its own (retriable, parallel) transaction. If one target fails to become
        // readable, it should not affect the others.
        return forEachTargetIndex(index ->
                markIndexReadableForIndex(index, anythingChanged, runtimeExceptionAtomicReference, policy.getPendingWriteQueueIndexesMaxDrainAttempts())
        ).thenApply(ignore -> {
            RuntimeException ex = runtimeExceptionAtomicReference.get();
            if (ex != null) {
                throw ex;
            }
            heartbeat = null; // Here: heartbeats had been successfully cleared. No need to clear again
            return anythingChanged.get();
        });
    }

    private CompletableFuture<Boolean> markIndexReadableForIndex(Index index, AtomicBoolean anythingChanged,
                                                                 AtomicReference<RuntimeException> runtimeExceptionAtomicReference,
                                                                 long attemptsRemaining) {
        return drainPendingQueueIfNeeded(index)
                .thenCompose(ignore -> getRunner().runAsync(context ->
                        common.getRecordStoreBuilder().copyBuilder().setContext(context).openAsync()
                                .thenCompose(store -> assertEmptyQueueIfNeeded(store, index).thenCompose(ignoreEmpty -> {
                                    clearHeartbeatForIndex(store, index);
                                    return policy.shouldAllowUniquePendingState(store) ?
                                           store.markIndexReadableOrUniquePending(index) :
                                           store.markIndexReadable(index);
                                }))))
                .handle((changed, ex) -> {
                    if (ex == null) {
                        if (Boolean.TRUE.equals(changed)) {
                            anythingChanged.set(true);
                        }
                        return AsyncUtil.READY_FALSE; // ignored
                    }
                    if (attemptsRemaining > 1 &&
                            (findException(ex, PendingWriteQueueNotEmptyWhileMarkingReadable.class) != null ||
                                     findException(ex, FDBExceptions.FDBStoreTransactionConflictException.class) != null)) {
                        // A non-empty queue is a race with concurrent writers: re-drain and try again.
                        if (LOGGER.isInfoEnabled()) {
                            final long maxAttempts = policy.getPendingWriteQueueIndexesMaxDrainAttempts();
                            LOGGER.info(KeyValueLogMessage.of("Pending write queue not empty while marking readable, retrying",
                                    LogMessageKeys.INDEX_NAME, index.getName(),
                                    LogMessageKeys.CURR_ATTEMPT, maxAttempts - attemptsRemaining + 1,
                                    LogMessageKeys.MAX_ATTEMPTS, maxAttempts));
                        }
                        return markIndexReadableForIndex(index, anythingChanged,
                                runtimeExceptionAtomicReference, attemptsRemaining - 1);
                    }
                    // Note: in case of multiple violations, an arbitrary one is thrown.
                    runtimeExceptionAtomicReference.set((RuntimeException)ex);
                    return AsyncUtil.READY_FALSE;
                })
                .thenCompose(Function.identity());
    }

    @Nonnull
    private CompletableFuture<Void> drainPendingQueueIfNeeded(Index index) {
        return common.getQueuedIndexes().contains(index) ?
                getIndexingDrainer(index).drainPendingQueue(store -> updateHeartbeat(store, index)) :
                AsyncUtil.DONE;
    }

    private CompletableFuture<Void> assertEmptyQueueIfNeeded(FDBRecordStore store, Index index) {
        if (common.getQueuedIndexes().contains(index)) {
            return getIndexingDrainer(index).isQueueEmpty(store).thenApply(isEmpty -> {
                if (Boolean.FALSE.equals(isEmpty)) {
                    throw new PendingWriteQueueNotEmptyWhileMarkingReadable(index);
                }
                return null;
            });
        }
        return AsyncUtil.DONE;
    }

    public void enforceStampOverwrite() {
        forceStampOverwrite = true; // must overwrite a previous indexing method's stamp
    }

    @Nonnull
    @SuppressWarnings("PMD.CloseResource")
    private CompletableFuture<Void> setIndexingTypeOrThrow(FDBRecordStore store, boolean continuedBuild) {
        // continuedBuild is set if this session isn't a continuation of a previous indexing
        IndexBuildProto.IndexBuildIndexingStamp indexingTypeStamp = getIndexingTypeStamp(store);
        final IndexBuildProto.IndexBuildIndexingStamp.Method method = indexingTypeStamp.getMethod();
        boolean allowMutual =
                method == IndexBuildProto.IndexBuildIndexingStamp.Method.MUTUAL_BY_RECORDS ||
                method == IndexBuildProto.IndexBuildIndexingStamp.Method.SCRUB_REPAIR;
        heartbeat = new IndexingHeartbeat(common.getIndexerId(), indexingTypeStamp.getMethod().toString(), common.config.getLeaseLengthMillis(), allowMutual);

        return forEachTargetIndex(index -> setIndexingTypeOrThrow(store, continuedBuild, index, indexingTypeStamp)
                .thenCompose(ignore -> updateHeartbeat(store, index)));
    }

    @Nonnull
    private CompletableFuture<Void> setIndexingTypeOrThrow(FDBRecordStore store, boolean continuedBuild, Index index, IndexBuildProto.IndexBuildIndexingStamp newStamp) {
        if (policy.isMutual() && store.getIndexState(index).isWriteOnlyWithQueue()) {
            // Mutual indexing does not support the pending writes queue.
            throw new RecordCoreException("Mutual indexing cannot continue a pending write queue index build",
                    LogMessageKeys.INDEX_NAME, index.getName());
        }
        if (forceStampOverwrite && !continuedBuild) {
            // Fresh session + overwrite = no questions asked
            store.saveIndexingTypeStamp(index, newStamp);
            return AsyncUtil.DONE;
        }
        return store.loadIndexingTypeStampAsync(index)
                .thenCompose(savedStamp -> {
                    if (savedStamp == null) {
                        if (continuedBuild && newStamp.getMethod() !=
                                              IndexBuildProto.IndexBuildIndexingStamp.Method.BY_RECORDS) {
                            // backward compatibility - maybe continuing an old BY_RECORD session
                            return isWriteOnlyButNoRecordScanned(store, index)
                                    .thenCompose(noRecordScanned -> throwAsByRecordsUnlessNoRecordWasScanned(noRecordScanned, store, index, newStamp));
                        }
                        // Here: either not a continuedBuild (new session), or a BY_RECORD session (allowed to overwrite the null stamp)
                        store.saveIndexingTypeStamp(index, newStamp);
                        return AsyncUtil.DONE;
                    }
                    // Here: has non-null type stamp
                    if (newStamp.equals(savedStamp)) {
                        // A matching stamp is already there - One less thing to worry about
                        return AsyncUtil.DONE;
                    }
                    if (isTypeStampBlocked(savedStamp) && !policy.shouldAllowUnblock(savedStamp.getBlockID())) {
                        // Indexing is blocked
                        throw newPartlyBuiltException(savedStamp, newStamp, index);
                    }
                    if (areSimilar(newStamp, savedStamp)) {
                        // Similar stamps, replace it
                        store.saveIndexingTypeStamp(index, newStamp);
                        return AsyncUtil.DONE;
                    }
                    // Here: check if type conversion is allowed
                    if (continuedBuild && shouldAllowTypeConversionContinue(newStamp, savedStamp)) {
                        // Special case: partly built by another indexing method, but may be continued with the current one
                        store.saveIndexingTypeStamp(index, newStamp);
                        return AsyncUtil.DONE;
                    }
                    // Here: conversion is not allowed, yet there might be a case of a WRITE_ONLY index that hadn't scanned any records.
                    if (forceStampOverwrite) {  // and a continued Build
                        // check if partly built
                        return isWriteOnlyButNoRecordScanned(store, index)
                                .thenCompose(noRecordScanned ->
                                throwUnlessNoRecordWasScanned(noRecordScanned, store, index, newStamp, savedStamp));
                    }
                    // fall down to exception
                    throw newPartlyBuiltException(savedStamp, newStamp, index);
                });
    }

    private boolean shouldAllowTypeConversionContinue(IndexBuildProto.IndexBuildIndexingStamp newStamp, IndexBuildProto.IndexBuildIndexingStamp savedStamp) {
        return policy.shouldAllowTypeConversionContinue(newStamp, savedStamp);
    }

    private static boolean areSimilar(IndexBuildProto.IndexBuildIndexingStamp newStamp, IndexBuildProto.IndexBuildIndexingStamp savedStamp) {
        return newStamp.equals(savedStamp) // The common case, or so we hope
                || blocklessStampOf(newStamp).equals(blocklessStampOf(savedStamp));
    }

    private static IndexBuildProto.IndexBuildIndexingStamp blocklessStampOf(IndexBuildProto.IndexBuildIndexingStamp stamp) {
        return stamp.toBuilder()
                .setBlock(false)
                .setBlockID("")
                .setBlockExpireEpochMilliSeconds(0)
                .build();
    }

    @Nonnull
    private CompletableFuture<Void> throwAsByRecordsUnlessNoRecordWasScanned(boolean noRecordScanned,
                                                                             FDBRecordStore store,
                                                                             Index index,
                                                                             IndexBuildProto.IndexBuildIndexingStamp indexingTypeStamp) {
        // A complicated way to reduce complexity.
        if (noRecordScanned) {
            // an empty type stamp, and nothing was indexed - it is safe to write stamp
            if (LOGGER.isInfoEnabled()) {
                LOGGER.info(KeyValueLogMessage.build("no scanned ranges - continue indexing")
                        .addKeysAndValues(common.indexLogMessageKeyValues())
                        .toString());
            }
            store.saveIndexingTypeStamp(index, indexingTypeStamp);
            return AsyncUtil.DONE;
        }
        // Here: there is no type stamp, but indexing is ongoing. For backward compatibility reasons, we'll consider it a BY_RECORDS stamp
        if (LOGGER.isInfoEnabled()) {
            LOGGER.info(KeyValueLogMessage.build("continuation with null type stamp, assuming previous by-records scan")
                    .addKeysAndValues(common.indexLogMessageKeyValues())
                    .toString());
        }
        final IndexBuildProto.IndexBuildIndexingStamp fakeSavedStamp = IndexingMultiTargetByRecords.compileSingleTargetLegacyIndexingTypeStamp();
        throw newPartlyBuiltException(fakeSavedStamp, indexingTypeStamp, index);
    }

    @Nonnull
    private CompletableFuture<Void> throwUnlessNoRecordWasScanned(boolean noRecordScanned,
                                                                  FDBRecordStore store,
                                                                  Index index,
                                                                  IndexBuildProto.IndexBuildIndexingStamp indexingTypeStamp,
                                                                  IndexBuildProto.IndexBuildIndexingStamp savedStamp) {
        // Ditto (a complicated way to reduce complexity)
        if (noRecordScanned) {
            // we can safely overwrite the previous type stamp
            store.saveIndexingTypeStamp(index, indexingTypeStamp);
            return AsyncUtil.DONE;
        }
        // A force overwrite cannot be allowed when partly built
        throw newPartlyBuiltException(savedStamp, indexingTypeStamp, index);
    }

    @Nonnull
    protected CompletableFuture<Void> setScrubberTypeOrThrow(FDBRecordStore store) {
        // This path should never be reached
        throw new ValidationException("Called setScrubberTypeOrThrow in a non-scrubbing path",
                "isScrubber", isScrubber);
    }

    @Nonnull
    abstract IndexBuildProto.IndexBuildIndexingStamp getIndexingTypeStamp(FDBRecordStore store);

    abstract CompletableFuture<Void> buildIndexInternalAsync();

    private CompletableFuture<Boolean> isWriteOnlyButNoRecordScanned(FDBRecordStore store, Index index) {
        IndexingRangeSet rangeSet = IndexingRangeSet.forIndexBuild(store, index);
        return rangeSet.firstMissingRangeAsync().thenCompose(range -> {
            if (range == null) {
                return AsyncUtil.READY_FALSE; // fully built - no missing ranges
            }
            return CompletableFuture.completedFuture(RangeSet.isFirstKey(range.begin) && RangeSet.isFinalKey(range.end));
        });
    }

    private RecordCoreException newPartlyBuiltException(IndexBuildProto.IndexBuildIndexingStamp savedStamp,
                                                        IndexBuildProto.IndexBuildIndexingStamp expectedStamp,
                                                        Index index) {
        return new PartlyBuiltException(savedStamp, expectedStamp, index, common.getIndexerId(),
                savedStamp.getBlock() ?
                "This index was partly built, and blocked" :
                "This index was partly built by another method");
    }

    // Helpers for implementing modules. Some of them are public to support unit-testing.
    protected CompletableFuture<Boolean> doneOrThrottleDelayAndMaybeLogProgress(boolean done, List<Object> additionalLogMessageKeyValues) {
        if (done) {
            return AsyncUtil.READY_FALSE;
        }
        long toWait = throttle.waitTimeMilliseconds();

        if (LOGGER.isInfoEnabled() && shouldLogBuildProgress()) {
            FDBStoreTimer timer = getRunner().getTimer();
            StoreTimer metricsDiff = null;
            if (timer != null) {
                metricsDiff = lastProgressSnapshot == null ? timer : StoreTimer.getDifference(timer, lastProgressSnapshot);
                // Note: this fdb metrics represents all the fdb activity (including merges, heartbeats, etc.) since the previous log message.
                lastProgressSnapshot = StoreTimerSnapshot.from(timer);
            }
            LOGGER.info(KeyValueLogMessage.build("Indexer: Built Range",
                            LogMessageKeys.DELAY, toWait)
                    .addKeysAndValues(additionalLogMessageKeyValues != null ? additionalLogMessageKeyValues : Collections.emptyList())
                    .addKeysAndValues(indexingLogMessageKeyValues())
                    .addKeysAndValues(common.indexLogMessageKeyValues())
                    .addKeysAndValues(throttle.logMessageKeyValues())
                    .addKeysAndValues(metricsDiff == null ? Collections.emptyMap() : metricsDiff.getKeysAndValues())
                    .toString());
        }

        validateTimeLimit(toWait);

        CompletableFuture<Boolean> delay = MoreAsyncUtil.delayedFuture(toWait, TimeUnit.MILLISECONDS, getRunner().getScheduledExecutor()).thenApply(vignore3 -> true);
        if (getRunner().getTimer() != null) {
            delay = getRunner().getTimer().instrument(FDBStoreTimer.Events.INDEXER_DELAY, delay, getRunner().getExecutor());
        }
        return delay;
    }

    private void validateTimeLimit(long toWait) {
        final long timeLimitMilliseconds = common.config.getTimeLimitMilliseconds();
        if (timeLimitMilliseconds == OnlineIndexOperationConfig.UNLIMITED_TIME) {
            return;
        }
        final long now = System.currentTimeMillis() + toWait; // adding the time we are about to wait
        if (startingTimeMillis + timeLimitMilliseconds >= now) {
            return;
        }
        throw new TimeLimitException("Time Limit Exceeded",
                LogMessageKeys.TIME_LIMIT_MILLIS, timeLimitMilliseconds,
                LogMessageKeys.TIME_STARTED_MILLIS, startingTimeMillis,
                LogMessageKeys.TIME_ENDED_MILLIS, now,
                LogMessageKeys.TIME_TO_WAIT_MILLIS, toWait);
    }

    private boolean shouldLogBuildProgress() {
        long interval = common.config.getProgressLogIntervalMillis();
        long now = System.currentTimeMillis();
        if (interval < 0 || (interval != 0 && interval > (now - timeOfLastProgressLogMillis))) {
            return false;
        }
        timeOfLastProgressLogMillis = now;
        return true;
    }

    public int getLimit() {
        // made public to support tests
        return throttle.getLimit();
    }

    public <R> CompletableFuture<R> buildCommitRetryAsync(@Nonnull BiFunction<FDBRecordStore, AtomicLong, CompletableFuture<R>> buildFunction,
                                                          @Nullable List<Object> additionalLogMessageKeyValues) {
        return buildCommitRetryAsync(buildFunction, additionalLogMessageKeyValues, false);
    }

    public <R> CompletableFuture<R> buildCommitRetryAsync(@Nonnull BiFunction<FDBRecordStore, AtomicLong, CompletableFuture<R>> buildFunction,
                                                          @Nullable List<Object> additionalLogMessageKeyValues, final boolean duringRangesIteration) {
        return throttle.buildCommitRetryAsync(buildFunction, null, additionalLogMessageKeyValues, duringRangesIteration);
    }

    @Nonnull
    protected static CompletableFuture<Void> insertRanges(@Nonnull List<IndexingRangeSet> rangeSets,
                                                          @Nullable byte[] start, @Nullable byte[] end) {
        return AsyncUtil.whenAll(rangeSets.stream().map(set -> set.insertRangeAsync(start, end, true)).toList());
    }

    /**
     * In typed records only - if only a subset of the record types is being indexed, the relevant records are confined to a sub-range of the
     * records space (as determined by {@link IndexingCommon#computeRecordsRange()}). In that case, preemptively mark
     * the key ranges outside that records range as already-indexed for every target index, so that they are skipped
     * during the build. If the whole records space is relevant, there is nothing to preset.
     *
     * @return a future that completes once the out-of-range key ranges (if any) have been marked as indexed
     */
    @Nonnull
    protected CompletableFuture<Void> maybePresetRecordsRangeAsync() {
        final TupleRange tupleRange = common.computeRecordsRange();
        if (tupleRange == null) {
            return AsyncUtil.DONE;
        }
        final Range range = tupleRange.toRange();
        final byte[] rangeStart = range.begin;
        final byte[] rangeEnd = range.end;
        return buildCommitRetryAsync((store, recordsScanned) -> {
            final List<IndexingRangeSet> targetRangeSets = common.getTargetIndexes().stream()
                    .map(targetIndex -> IndexingRangeSet.forIndexBuild(store, targetIndex))
                    .toList();
            // Insert the leading and trailing out-of-range gaps sequentially (rather than in parallel) to keep the
            // range mutations safely ordered within the transaction.
            return insertRanges(targetRangeSets, null, rangeStart)
                    .thenCompose(ignore -> insertRanges(targetRangeSets, rangeEnd, null));
        }, null);
    }

    protected void timerIncrement(StoreTimer.Count event) {
        // helper function to reduce complexity
        final FDBStoreTimer timer = getRunner().getTimer();
        if (timer != null) {
            timer.increment(event);
        }
    }

    @Nonnull
    private <T> CompletableFuture<Void> forEachTargetIndex(Function<Index, CompletableFuture<T>> function) {
        // helper to operate on all target indexes (indexes only!)
        List<Index> targetIndexes = common.getTargetIndexes();
        return AsyncUtil.whenAll(targetIndexes.stream().map(function).toList());
    }

    @Nonnull
    private <T> CompletableFuture<Void> forEachTargetIndexContext(Function<IndexingCommon.IndexContext, CompletableFuture<T>> function) {
        // helper to operate on all target indexers (indexers - for index maintainers)
        List<IndexingCommon.IndexContext> indexContexts = common.getTargetIndexContexts();
        return AsyncUtil.whenAll(indexContexts.stream().map(function).toList());
    }
    /**
     * iterate cursor's items and index them.
     *
     * @param store the record store.
     * @param cursor iteration items.
     * @param getRecordToIndex function to convert cursor's item to a record that should be indexed (or null, if inapplicable)
     * @param nextResultCont when return, if hasMore is true, holds the last cursored result - unprocessed - as a
     * continuation item.
     * @param hasMore when return, true if the cursor's source is not exhausted (not more items in range).
     * @param recordsScanned when return, number of scanned records.
     * @param snapshotIsolationLevel if true, records are scanned as snapshot, and each indexed record is protected by its own conflict ranges (see {@link #canUseSnapshotResolution})
     * @param <T> cursor result's type.
     * @return hasMore, nextResultCont, and recordsScanned.
     */

    @SuppressWarnings("PMD.CloseResource")
    protected  <T> CompletableFuture<Void> iterateRangeOnly(@Nonnull FDBRecordStore store,
                                                            @Nonnull RecordCursor<T> cursor,
                                                            @Nonnull BiFunction<FDBRecordStore, RecordCursorResult<T>, CompletableFuture<FDBStoredRecord<Message>>> getRecordToIndex,
                                                            @Nonnull AtomicReference<RecordCursorResult<T>> nextResultCont,
                                                            @Nonnull AtomicBoolean hasMore,
                                                            @Nullable AtomicLong recordsScanned,
                                                            final boolean snapshotIsolationLevel) {

        // Need to do this each transaction because other index enabled state might have changed. Could cache based on that.
        // Copying the state also guards against changes made by other online building from check version.
        AtomicLong recordsScannedCounter = new AtomicLong();
        final AtomicReference<RecordCursorResult<T>> nextResult = new AtomicReference<>(null);
        deferAutoMergeDuringCommit(store);
        // Tracking table reads (WRITE_ONLY_WITH_TRACKING), by (index, primary key)
        final Map<NonnullPair<Index, Tuple>, CompletableFuture<Boolean>> trackingTableReads = new ConcurrentHashMap<>();
        final RecordCursor<T> scanCursor = prefetchTrackingTableReads(store, cursor, getRecordToIndex, trackingTableReads);

        return validateTypeStamp(store)
                .thenCompose(ignore ->
                        AsyncUtil.whileTrue(() -> scanCursor.onNext()
                                .thenCompose(result ->
                                        policy.isReverseScanOrder() ?
                                        handleCursorResultReverse(store, result,
                                                getRecordToIndex, nextResultCont,
                                                recordsScannedCounter, hasMore, snapshotIsolationLevel, trackingTableReads)
                                        :
                                        handleCursorResult(store, result,
                                                getRecordToIndex, nextResult, nextResultCont,
                                                recordsScannedCounter, hasMore, snapshotIsolationLevel, trackingTableReads)
                                ), scanCursor.getExecutor()))
                .thenApply(vignore -> {
                    long recordsScannedInTransaction = recordsScannedCounter.get();
                    if (recordsScanned != null) {
                        recordsScanned.addAndGet(recordsScannedInTransaction);
                    }
                    if (common.isTrackProgress()) {
                        for (Index index: common.getTargetIndexes()) {
                            final Subspace scannedRecordsSubspace = IndexingSubspaces.indexBuildScannedRecordsSubspace(store, index);
                            store.context.ensureActive().mutate(MutationType.ADD, scannedRecordsSubspace.getKey(),
                                    FDBRecordStore.encodeRecordCount(recordsScannedInTransaction));
                        }
                    }
                    return null;
                });
    }

    @SuppressWarnings("squid:S00107") // too many parameters
    private <T> CompletableFuture<Boolean> handleCursorResult(@Nonnull FDBRecordStore store,
                                                              @Nonnull RecordCursorResult<T> cursorResult,
                                                              @Nonnull BiFunction<FDBRecordStore, RecordCursorResult<T>, CompletableFuture<FDBStoredRecord<Message>>> getRecordToIndex,
                                                              @Nonnull AtomicReference<RecordCursorResult<T>> nextResult,
                                                              @Nonnull AtomicReference<RecordCursorResult<T>> nextResultCont,
                                                              @Nonnull AtomicLong recordsScannedCounter,
                                                              @Nonnull AtomicBoolean hasMore,
                                                              final boolean snapshotIsolationLevel,
                                                              @Nonnull Map<NonnullPair<Index, Tuple>, CompletableFuture<Boolean>> trackingTableReads) {
        RecordCursorResult<T> currResult;
        final boolean isExhausted;
        if (cursorResult.hasNext()) {
            // has next, process one previous item (if exists)
            currResult = nextResult.get();
            nextResult.set(cursorResult);
            if (currResult == null) {
                // that was the first item, nothing to process
                return AsyncUtil.READY_TRUE;
            }
            isExhausted = false;
        } else {
            // end of the cursor list
            timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RANGES_BY_COUNT);
            if (!cursorResult.getNoNextReason().isSourceExhausted()) {
                nextResultCont.set(nextResult.get());
                hasMore.set(true);
                return AsyncUtil.READY_FALSE;
            }
            // source is exhausted, fall down to handle the last item and return with hasMore=false
            currResult = nextResult.get();
            if (currResult == null) {
                // there was no data
                hasMore.set(false);
                return AsyncUtil.READY_FALSE;
            }
            // here, process the last item and return
            nextResult.set(null);
            isExhausted = true;
        }

        // here: currResult must have value
        timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RECORDS_SCANNED);
        recordsScannedCounter.incrementAndGet();

        return getRecordToIndex.apply(store, currResult)
                .thenCompose(rec -> {
                    if (null == rec) {
                        if (isExhausted) {
                            hasMore.set(false);
                            return AsyncUtil.READY_FALSE;
                        }
                        return AsyncUtil.READY_TRUE;
                    }
                    // This record should be indexed. Add it to the transaction.
                    final CompletableFuture<Void> updateMaintainer = updateMaintainerBuilder(store, rec, snapshotIsolationLevel, trackingTableReads);
                    if (isExhausted) {
                        // we've just processed the last item
                        timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RANGES_BY_DEPLETION);
                        hasMore.set(false);
                        return updateMaintainer.thenApply(vignore -> false);
                    }
                    return updateMaintainer.thenCompose(vignore ->
                            hadTransactionReachedLimits(store)
                                    .thenApply(shouldCommit -> {
                                        if (shouldCommit) {
                                            nextResultCont.set(nextResult.get());
                                            hasMore.set(true);
                                            return false;
                                        }
                                        return true;
                                    })
                    );
                });
    }

    @SuppressWarnings("squid:S00107") // too many parameters
    private <T> CompletableFuture<Boolean> handleCursorResultReverse(@Nonnull FDBRecordStore store,
                                                                     @Nonnull RecordCursorResult<T> cursorResult,
                                                                     @Nonnull BiFunction<FDBRecordStore, RecordCursorResult<T>, CompletableFuture<FDBStoredRecord<Message>>> getRecordToIndex,
                                                                     @Nonnull AtomicReference<RecordCursorResult<T>> nextResultCont,
                                                                     @Nonnull AtomicLong recordsScannedCounter,
                                                                     @Nonnull AtomicBoolean hasMore,
                                                                     final boolean snapshotIsolationLevel,
                                                                     @Nonnull Map<NonnullPair<Index, Tuple>, CompletableFuture<Boolean>> trackingTableReads) {
        // When setting the rangeSet the first item is inclusive, the last one is exclusive. Hence, if scanning in reverse order (which is rare),
        // the 'lastResultCont' item should also be processed
        if (!cursorResult.hasNext()) {
            timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RANGES_BY_COUNT);
            if (cursorResult.getNoNextReason().isSourceExhausted()) {
                timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RANGES_BY_DEPLETION);
                hasMore.set(false);
            } else {
                hasMore.set(true);
            }
            return AsyncUtil.READY_FALSE; // all done
        }

        // here: rangeCursor must have value
        timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RECORDS_SCANNED);
        recordsScannedCounter.incrementAndGet();
        nextResultCont.set(cursorResult);

        return getRecordToIndex.apply(store, cursorResult)
                .thenCompose(rec -> {
                    if (null == rec) {
                        return AsyncUtil.READY_TRUE; // next
                    }
                    // This record should be indexed. Add it to the transaction.
                    final CompletableFuture<Void> updateMaintainer = updateMaintainerBuilder(store, rec, snapshotIsolationLevel, trackingTableReads);
                    return updateMaintainer.thenCompose(vignore ->
                            hadTransactionReachedLimits(store)
                                    .thenApply(shouldCommit -> {
                                        if (shouldCommit) {
                                            hasMore.set(true);
                                            return false;
                                        }
                                        return true;
                                    })
                    );
                });
    }

    private CompletableFuture<Boolean> hadTransactionReachedLimits(FDBRecordStore store) {
        final long transactionTimeLimitMilliseconds = common.config.getTransactionTimeLimitMilliseconds();
        if (transactionTimeLimitMilliseconds > 0 &&
                transactionTimeLimitMilliseconds < store.getContext().getTransactionAge()) {
            // return true, since exceeded transaction time limit.
            // Note that limiting transaction's time via cursor's ExecuteProperties::timeLimit could have caused it to provide
            // a single record, which would not have been indexed but used for continuation (hence an infinite loop).
            timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RANGES_BY_TIME);
            return AsyncUtil.READY_TRUE;
        }
        final long maxWriteLimit = common.config.getMaxWriteLimitBytes();
        if (maxWriteLimit > 0) {
            // return a transaction write size limit check
            return store.getContext().getApproximateTransactionSize()
                    .thenApply(size -> {
                        if (size > maxWriteLimit) {
                            timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RANGES_BY_SIZE);
                            return true;
                        }
                        return false;
                    });
        }
        return AsyncUtil.READY_FALSE;
    }

    private CompletableFuture<Void> validateTypeStamp(@Nonnull FDBRecordStore store) {
        // check other heartbeats (if exclusive) & typestamp
        if (isScrubber) {
            // Scrubber's type-stamp is never commited. It is protected by expecting a READABLE index state.
            return AsyncUtil.DONE;
        }
        final IndexBuildProto.IndexBuildIndexingStamp expectedTypeStamp = getIndexingTypeStamp(store);
        return forEachTargetIndex(index -> CompletableFuture.allOf(
                updateHeartbeat(store, index),
                store.loadIndexingTypeStampAsync(index)
                        .thenAccept(typeStamp -> validateTypeStamp(typeStamp, expectedTypeStamp, index))
        ));
    }

    private CompletableFuture<Void> updateHeartbeat(FDBRecordStore store, Index index) {
        return heartbeat == null || !store.getIndexState(index).isWriteOnly() ?
                AsyncUtil.DONE :
                heartbeat.checkAndUpdateHeartbeat(store, index);
    }

    private CompletableFuture<Void> clearHeartbeats() {
        if (heartbeat == null) {
            // Here: either silent heartbeats or heartbeats had been cleared during markReadable phase
            return AsyncUtil.DONE;
        }
        // Here: for each index we clear (only) the heartbeat generated by this indexer. This is a quick operation that can be done in a single transaction.
        return getRunner().runAsync(context ->
                common.getRecordStoreBuilder().copyBuilder().setContext(context).openAsync()
                        .thenApply(store -> {
                            clearHeartbeats(store);
                            return null;
                        }));
    }

    private void clearHeartbeats(FDBRecordStore store) {
        if (heartbeat != null) {
            for (Index index : common.getTargetIndexes()) {
                heartbeat.clearHeartbeat(store, index);
            }
        }
    }

    private void clearHeartbeatForIndex(FDBRecordStore store, Index index) {
        if (heartbeat != null) {
            heartbeat.clearHeartbeat(store, index);
        }
    }

    private void validateTypeStamp(final IndexBuildProto.IndexBuildIndexingStamp typeStamp,
                                   final IndexBuildProto.IndexBuildIndexingStamp expectedTypeStamp,
                                   Index index) {
        if (typeStamp == null && expectedTypeStamp.getMethod() == IndexBuildProto.IndexBuildIndexingStamp.Method.BY_RECORDS) {
            // special case - null type stamp is considered a BY_RECORD
            return;
        }
        if (typeStamp == null || typeStamp.getMethod() != expectedTypeStamp.getMethod() || isTypeStampBlocked(typeStamp)) {
            throw new PartlyBuiltException(typeStamp, expectedTypeStamp,
                    index, common.getIndexerId(), "Indexing stamp had changed");
        }
    }

    private static boolean isTypeStampBlocked(final IndexBuildProto.IndexBuildIndexingStamp typeStamp) {
        return typeStamp.getBlock() &&
                (typeStamp.getBlockExpireEpochMilliSeconds() == 0 ||
                typeStamp.getBlockExpireEpochMilliSeconds() > System.currentTimeMillis());
    }

    @Nonnull
    SyntheticRecordFromStoredRecordPlan syntheticPlanForIndex(@Nonnull FDBRecordStore store, @Nonnull IndexingCommon.IndexContext indexContext) {
        if (!indexContext.isSynthetic) {
            throw new RecordCoreException("unable to create synthetic plan for non-synthetic index");
        }
        final RecordQueryPlanner queryPlanner = new RecordQueryPlanner(store.getRecordMetaData(), store.getRecordStoreState().withWriteOnlyIndexes(Collections.singletonList(indexContext.index.getName())));
        final SyntheticRecordPlanner syntheticPlanner = new SyntheticRecordPlanner(store, queryPlanner);
        return syntheticPlanner.forIndex(indexContext.index);
    }

    private CompletableFuture<Void> updateMaintainerBuilder(@Nonnull FDBRecordStore store,
                                                            FDBStoredRecord<Message> rec,
                                                            final boolean snapshotIsolationLevel,
                                                            @Nonnull Map<NonnullPair<Index, Tuple>, CompletableFuture<Boolean>> trackingTableReads) {
        // Count the record as indexed if any of the target indexes is updated (and not skipped, see WRITE_ONLY_WITH_TRACKING below)
        final AtomicBoolean indexed = new AtomicBoolean(false);
        return forEachTargetIndexContext(indexContext -> {
            if (!indexContext.recordTypes.contains(rec.getRecordType())) {
                // This particular index is not affected by rec
                return AsyncUtil.DONE;
            }
            final IndexMaintainer maintainer = store.getIndexMaintainer(indexContext.index);
            if (indexContext.isSynthetic) {
                // This particular index is synthetic, handle with care
                final SyntheticRecordFromStoredRecordPlan syntheticPlan = syntheticPlanForIndex(store, indexContext);
                addRecordReadConflictIfSnapshot(store, rec, snapshotIsolationLevel);
                indexed.set(true);
                return syntheticPlan.execute(store, rec).forEachAsync(maintainer::updateFromIndexer, 1);
            }
            if (!store.getIndexState(indexContext.index).isWriteOnlyWithTracking()) {
                // update simple index
                addRecordReadConflictIfSnapshot(store, rec, snapshotIsolationLevel);
                indexed.set(true);
                return maintainer.updateFromIndexer(rec);
            }
            // WRITE_ONLY_WITH_TRACKING: if user io has inserted or updated this record, it has already indexed it and tracked its
            // primary key - skip.
            // Otherwise, the record is indexed here. The indexer must conflict with any user io that treated this record as not
            // indexed: it reads the record (above), so it fails if the record was changed. User io that decided that the record is
            // not indexed has read the record's key in the range set with a conflict, and fails when the indexer commits a range
            // that contains it. A transaction that merely reads the record will not get a conflict.
            final CompletableFuture<Boolean> prefetched = trackingTableReads.remove(NonnullPair.of(indexContext.index, rec.getPrimaryKey()));
            return (prefetched != null ? prefetched : IndexingTrackingTable.of(store, indexContext.index).isTrackedSnapshotAsync(rec.getPrimaryKey())).thenCompose(tracked -> {
                if (tracked) {
                    return AsyncUtil.DONE;
                }
                addRecordReadConflictIfSnapshot(store, rec, snapshotIsolationLevel);
                indexed.set(true);
                return maintainer.updateFromIndexer(rec);
            });
        }).thenRun(() -> {
            if (indexed.get()) {
                timerIncrement(FDBStoreTimer.Counts.ONLINE_INDEX_BUILDER_RECORDS_INDEXED);
            }
        });
    }

    private static void addRecordReadConflictIfSnapshot(@Nonnull FDBRecordStore store, @Nonnull FDBStoredRecord<Message> rec, final boolean snapshotIsolationLevel) {
        // When scanning as snapshot, each record that is indexed is protected by its own conflict
        if (snapshotIsolationLevel) {
            store.addRecordReadConflict(rec.getPrimaryKey());
        }
    }

    /**
     * Number of tracking table reads (WRITE_ONLY_WITH_TRACKING) that are issued ahead of the scan.
     *
     * @param store the record store
     * @return the pipeline size
     */
    protected int trackingTablePrefetchPipelineSize(@Nonnull FDBRecordStore store) {
        return store.getPipelineSize(PipelineOperation.TRACKING_TABLE_READ);
    }

    @Nonnull
    private <T> RecordCursor<T> prefetchTrackingTableReads(@Nonnull FDBRecordStore store,
                                                        @Nonnull RecordCursor<T> cursor,
                                                        @Nonnull BiFunction<FDBRecordStore, RecordCursorResult<T>, CompletableFuture<FDBStoredRecord<Message>>> getRecordToIndex,
                                                        @Nonnull Map<NonnullPair<Index, Tuple>, CompletableFuture<Boolean>> trackingTableReads) {
        final List<Index> trackingIndexes = common.getTargetIndexContexts().stream()
                .filter(indexContext -> !indexContext.isSynthetic && store.getIndexState(indexContext.index).isWriteOnlyWithTracking())
                .map(indexContext -> indexContext.index)
                .toList();
        if (trackingIndexes.isEmpty()) {
            return cursor;
        }
        // As the scanned items pass through, start reading their tracking table entries, so that the reads are on their way (or
        // done) by the time the records are processed.
        return cursor.mapPipelined(item ->
                getRecordToIndex.apply(store, RecordCursorResult.withNextValue(item, RecordCursorStartContinuation.START))
                        .thenApply(rec -> {
                            if (rec != null) {
                                for (Index index : trackingIndexes) {
                                    trackingTableReads.computeIfAbsent(NonnullPair.of(index, rec.getPrimaryKey()),
                                            key -> IndexingTrackingTable.of(store, index).isTrackedSnapshotAsync(rec.getPrimaryKey()));
                                }
                            }
                            return item;
                        }), trackingTablePrefetchPipelineSize(store));
    }

    protected CompletableFuture<Void> iterateAllRanges(List<Object> additionalLogMessageKeyValues,
                                                       BiFunction<FDBRecordStore, AtomicLong,  CompletableFuture<Boolean>> iterateRange) {
        return iterateAllRanges(additionalLogMessageKeyValues, iterateRange, null);
    }

    protected CompletableFuture<Void> iterateAllRanges(List<Object> additionalLogMessageKeyValues,
                                                       BiFunction<FDBRecordStore, AtomicLong,  CompletableFuture<Boolean>> iterateRange,
                                                       @Nullable Function<FDBException, Optional<Boolean>> shouldReturnQuietly) {

        return AsyncUtil.whileTrue(() ->
                    throttle.buildCommitRetryAsync(iterateRange, shouldReturnQuietly, additionalLogMessageKeyValues, true)
                            .handle((hasMore, ex) -> {
                                if (ex == null) {
                                    final List<Index> indexesToDrain = throttle.getAndResetDrainRequiredIndexes();
                                    final Set<Index> indexesToMerge = throttle.getAndResetMergeRequiredIndexes();
                                    if (indexesToDrain.isEmpty() && indexesToMerge.isEmpty()) {
                                        // The common case - no drain nor merge
                                        return doneOrThrottleDelayAndMaybeLogProgress(!hasMore, additionalLogMessageKeyValues);
                                    }
                                    // first drain, then merge
                                    return drainIndexes(indexesToDrain)
                                            .thenCompose(ignore -> mergeIndexes(indexesToMerge))
                                            .thenCompose(ignore -> doneOrThrottleDelayAndMaybeLogProgress(!hasMore, additionalLogMessageKeyValues));
                                }
                                final RuntimeException unwrappedEx = getRunner().getDatabase().mapAsyncToSyncException(ex);
                                if (LOGGER.isInfoEnabled()) {
                                    LOGGER.info(KeyValueLogMessage.build("possibly non-fatal error encountered building range")
                                                    .addKeysAndValues(common.indexLogMessageKeyValues())
                                            .toString(), ex);
                                }
                                throw unwrappedEx;
                            }).thenCompose(Function.identity()),
                getRunner().getExecutor());
    }

    public CompletableFuture<Void> mergeIndexes() {
        return checkNoActiveIndexingSession()
                .thenCompose(ignore -> mergeIndexes(new HashSet<>(common.getTargetIndexes())));
    }

    private CompletableFuture<Void> checkNoActiveIndexingSession() {
        if (heartbeat != null) {
            return AsyncUtil.DONE; // part of a build session, which already holds the heartbeat lease
        }
        // Stand-alone merge: do not start if another indexer is actively building any of the target indexes
        final IndexingHeartbeat checker = new IndexingHeartbeat(common.getIndexerId(), "MERGE",
                common.config.getLeaseLengthMillis(), false);
        return getRunner().runAsync(context -> common.getRecordStoreBuilder().copyBuilder().setContext(context).openAsync()
                .thenCompose(store -> forEachTargetIndex(index -> store.getIndexState(index).isWriteOnly() ?
                                                                  checker.checkHeartbeats(store, index) :
                                                                  AsyncUtil.DONE)));
    }

    private CompletableFuture<Void> mergeIndexes(Set<Index> indexesToMerge) {
        if (indexesToMerge.isEmpty()) {
            return AsyncUtil.DONE;
        }
        return AsyncUtil.whenAll(indexesToMerge.stream()
                .map(index -> getIndexingMerger(index).mergeIndex(store -> updateHeartbeat(store, index))
        ).toList());
    }

    private CompletableFuture<Void> drainIndexes(List<Index> indexesToDrain) {
        if (indexesToDrain.isEmpty()) {
            return AsyncUtil.DONE;
        }
        return AsyncUtil.whenAll(indexesToDrain.stream()
                .map(index -> getIndexingDrainer(index).drainPendingQueue(store -> updateHeartbeat(store, index))
                ).toList());
    }

    private synchronized IndexingMerger getIndexingMerger(Index index) {
        if (indexingMergerMap == null) {
            indexingMergerMap = new HashMap<>();
        }
        return indexingMergerMap.computeIfAbsent(index.getName(), k -> new IndexingMerger(index, common, policy.getInitialMergesCountLimit()));
    }

    private synchronized IndexingPendingWriteQueue getIndexingDrainer(Index index) {
        if (indexingDrainerMap == null) {
            indexingDrainerMap = new HashMap<>();
        }
        return indexingDrainerMap.computeIfAbsent(index.getName(), k -> new IndexingPendingWriteQueue(index, common));
    }

    private void deferAutoMergeDuringCommit(FDBRecordStore store) {
        // Always defer merges
        store.getIndexDeferredMaintenanceControl().setAutoMergeDuringCommit(false);
    }

    protected static boolean allRangesAreExhausted(Tuple cont, Tuple end) {
        // if cont isn't null, it means that the cursor was not exhausted
        // if end isn't null, it means that the range is a segment (i.e. closed or half-open interval) - the rangeSet may contain more unbuilt ranges
        return end == null && cont == null;
    }

    protected static boolean rangesAreNotExhausted(boolean hasMore, byte[]rangeBoundary) {
        return hasMore || rangeBoundary != null;
    }

    protected static boolean canUseSnapshotResolution(@Nonnull FDBRecordStore store, @Nonnull Collection<Index> targetIndexes) {
        return targetIndexes.stream().allMatch(targetIndex ->
                store.getIndexMaintainer(targetIndex).isIdempotent() || store.getIndexState(targetIndex).isWriteOnlyWithTracking());
    }

    protected ScanProperties scanPropertiesWithLimits(boolean snapshotIsolationLevel) {
        final IsolationLevel isolationLevel =
                snapshotIsolationLevel ?
                IsolationLevel.SNAPSHOT :
                IsolationLevel.SERIALIZABLE;
        final boolean isReverse = policy.isReverseScanOrder();
        final ExecuteProperties.Builder executeProperties = ExecuteProperties.newBuilder()
                .setIsolationLevel(isolationLevel)
                .setReturnedRowLimit(getLimit() + (isReverse ? 0 : 1)); // always respect limit in this path; +1 allows a continuation item in forward scan

        return new ScanProperties(executeProperties.build(), isReverse);
    }

    // rebuildIndexAsync - builds the whole index inline (without committing)
    @Nonnull
    public CompletableFuture<Void> rebuildIndexAsync(@Nonnull FDBRecordStore store) {
        validateOrThrowEx(!policy.isReverseScanOrder(), "rebuild do not support reverse scan order");
        return forEachTargetIndex(index -> store.clearAndMarkIndexWriteOnly(index).thenCompose(bignore -> {
            // Insert the full range into the range set. (The internal rebuild method only indexes the records and
            // does not update the range set.) This is important because if marking the index as readable fails (for
            // example, because of uniqueness violations), we still want to record in the range set that the entire
            // range was built so that future index builds don't re-scan the record data and so that non-idempotent
            // indexes know to update the index on all record saves.
            IndexingRangeSet rangeSet = IndexingRangeSet.forIndexBuild(store, index);
            return rangeSet.insertRangeAsync(null, null);
        }))
                .thenCompose(vignore -> setIndexingTypeOrThrow(store, false))
                .thenCompose(vignore -> rebuildIndexInternalAsync(store))
                .whenComplete((ignore, ignoreEx) ->  clearHeartbeats(store));
    }

    abstract CompletableFuture<Void> rebuildIndexInternalAsync(FDBRecordStore store);

    protected void validateOrThrowEx(boolean isValid, @Nonnull String msg) {
        if (!isValid) {
            throw new ValidationException(msg,
                    LogMessageKeys.INDEX_NAME, common.getTargetIndexesNames(),
                    LogMessageKeys.SOURCE_INDEX, policy.getSourceIndex(),
                    LogMessageKeys.INDEXER_ID, common.getIndexerId());
        }
    }

    protected void validateSameMetadataOrThrow(FDBRecordStore store) {
        final RecordMetaData metaData = store.getRecordMetaData();
        final RecordMetaDataProvider recordMetaDataProvider = common.getRecordStoreBuilder().getMetaDataProvider();
        if ( recordMetaDataProvider == null || !metaData.equals(recordMetaDataProvider.getRecordMetaData())) {
            throw new MetaDataException("Store does not have the same metadata");
        }
    }

    enum IndexingStampOperation {
        QUERY, BLOCK, UNBLOCK,
    }

    CompletableFuture<Map<String, IndexBuildProto.IndexBuildIndexingStamp>> performIndexingStampOperation(@Nullable IndexingStampOperation op,
                                                                                                          @Nullable String id,
                                                                                                          @Nullable Long ttlSeconds) {
        ConcurrentHashMap<String, IndexBuildProto.IndexBuildIndexingStamp> newStamps = new ConcurrentHashMap<>();
        return getRunner().runAsync(context -> openRecordStore(context).thenCompose(store ->
            forEachTargetIndex(index -> store.loadIndexingTypeStampAsync(index)
                    .thenApply(stamp -> performIndexingStampOperation(newStamps, store, index, stamp, op, id, ttlSeconds)))
        )).thenApply(ignore -> newStamps);
    }

    boolean performIndexingStampOperation(@Nonnull ConcurrentHashMap<String, IndexBuildProto.IndexBuildIndexingStamp> newStamps,
                                          @Nonnull FDBRecordStore store,
                                          @Nonnull Index index,
                                          @Nullable IndexBuildProto.IndexBuildIndexingStamp stamp,
                                          @Nullable IndexingStampOperation op,
                                          @Nullable String id,
                                          @Nullable  Long ttlSeconds) {

        if (op == null || stamp == null || op == IndexingStampOperation.QUERY) {
            newStamps.put(index.getName(), stamp != null ? stamp :
                                           IndexBuildProto.IndexBuildIndexingStamp.newBuilder()
                                                   .setMethod(IndexBuildProto.IndexBuildIndexingStamp.Method.NONE)
                                                   .build());
            return false;
        }

        IndexBuildProto.IndexBuildIndexingStamp.Builder builder = stamp.toBuilder();

        if (op == IndexingStampOperation.BLOCK) {
            builder.setBlock(true);
            builder.setBlockID(id == null ? "" : id);
            if (ttlSeconds != null && ttlSeconds > 0) {
                builder.setBlockExpireEpochMilliSeconds(System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(ttlSeconds));
            }
        }
        if (op == IndexingStampOperation.UNBLOCK &&
                (id == null || id.isEmpty() || id.equals(stamp.getBlockID()))) {
            builder.setBlock(false);
        }
        final IndexBuildProto.IndexBuildIndexingStamp newStamp = builder.build();
        store.saveIndexingTypeStamp(index, newStamp);
        newStamps.put(index.getName(), newStamp);
        return true;
    }

    public CompletableFuture<Map<UUID, IndexBuildProto.IndexBuildHeartbeat>> getIndexingHeartbeats(int maxCount) {
        return getRunner().runAsync(context -> openRecordStore(context)
                        .thenCompose(store -> IndexingHeartbeat.getIndexingHeartbeats(store, common.getPrimaryIndex(), maxCount)));
    }

    public CompletableFuture<Integer> clearIndexingHeartbeats(long minAgeMilliseconds, int maxIteration) {
        return getRunner().runAsync(context -> openRecordStore(context)
                .thenCompose(store -> IndexingHeartbeat.clearIndexingHeartbeats(store, common.getPrimaryIndex(), minAgeMilliseconds, maxIteration)));
    }

    /**
     * Thrown when the indexing process fails to meet a precondition.
     */
    @SuppressWarnings("serial")
    public static class ValidationException extends RecordCoreException {
        ValidationException(@Nonnull String msg, @Nullable Object ... keyValues) {
            super(msg, keyValues);
        }

        ValidationException(@Nonnull String msg, @Nullable Throwable cause, @Nullable Object ... keyValues) {
            super(msg, cause);
            addLogInfo(keyValues);
        }
    }

    /**
     * Thrown when the indexing process attempts to enqueue an item in pending write queue.
     */
    @SuppressWarnings("serial")
    public static class EnqueueFromIndexerException extends RecordCoreException {
        @Nonnull
        private final Index index;

        public EnqueueFromIndexerException(@Nonnull String msg, @Nonnull Index index, @Nullable Object ... keyValues) {
            super(msg, keyValues);
            this.index = index;
        }

        @Nonnull
        public Index getIndex() {
            return index;
        }
    }

    @Nullable
    public static EnqueueFromIndexerException getEnqueueFromIndexerExceptionIfApplicable(@Nullable Throwable ex) {
        return findException(ex, EnqueueFromIndexerException.class);
    }

    /**
     * Thrown when the requested source index cannot be used to build the target index.
     */
    @SuppressWarnings("serial")
    public static class UnusableSourceIndexException extends ValidationException {
        UnusableSourceIndexException(@Nonnull String msg, @Nullable Object... keyValues) {
            super(msg, keyValues);
        }

        UnusableSourceIndexException(@Nonnull String msg, @Nullable Throwable cause, @Nullable Object... keyValues) {
            super(msg, cause, keyValues);
        }
    }

    public static boolean isUnusableSourceIndexException(@Nullable Throwable ex) {
        return findException(ex, UnusableSourceIndexException.class) != null;
    }

    /**
     * Thrown when the indexing process exceeds the time limit.
     */
    @SuppressWarnings("serial")
    public static class TimeLimitException extends RecordCoreException {
        TimeLimitException(@Nonnull String msg, @Nullable Object ... keyValues) {
            super(msg, keyValues);
        }
    }

    /**
     * thrown when partly built by another method.
     */
    @SuppressWarnings("serial")
    public static class PartlyBuiltException extends RecordCoreException {
        final IndexBuildProto.IndexBuildIndexingStamp savedStamp;
        final IndexBuildProto.IndexBuildIndexingStamp expectedStamp;
        final String indexName;

        public PartlyBuiltException(IndexBuildProto.IndexBuildIndexingStamp savedStamp,
                                    IndexBuildProto.IndexBuildIndexingStamp expectedStamp,
                                    Index index,
                                    UUID uuid,
                                    @Nonnull String msg) {
            super(msg,
                    LogMessageKeys.INDEX_NAME, index,
                    LogMessageKeys.INDEX_VERSION, index.getLastModifiedVersion(),
                    LogMessageKeys.EXPECTED, stampToString(expectedStamp),
                    LogMessageKeys.ACTUAL, stampToString(savedStamp),
                    LogMessageKeys.INDEXER_ID, uuid);
            this.savedStamp = savedStamp;
            this.expectedStamp = expectedStamp;
            this.indexName = index.getName();
        }

        public boolean wasBlocked() {
            return savedStamp.getBlock();
        }

        public IndexBuildProto.IndexBuildIndexingStamp getSavedStamp() {
            return savedStamp;
        }

        public String getSavedStampString() {
            return stampToString(getSavedStamp());
        }

        public IndexBuildProto.IndexBuildIndexingStamp getExpectedStamp() {
            return expectedStamp;
        }

        public String getExpectedStampString() {
            return stampToString(getExpectedStamp());
        }

        public static String stampToString(IndexBuildProto.IndexBuildIndexingStamp stamp) {
            if (stamp == null) {
                return "IndexingStamp(<null>)";
            }
            final StringBuilder str = new StringBuilder("IndexingStamp(")
                    .append(stamp.getMethod())
                    .append(", target:")
                    .append(stamp.getTargetIndexList());
            if (stamp.getBlock()) {
                str.append(", blocked");
                String id = stamp.getBlockID();
                if (!id.isEmpty()) {
                    str.append(", blockId{").append(id).append("} ");
                }
                long expirationMillis = stamp.getBlockExpireEpochMilliSeconds();
                if (expirationMillis > 0) {
                    try {
                        str.append(", blockExpires{").append(Instant.ofEpochMilli(expirationMillis)).append("}");
                    } catch (DateTimeException ignore) {
                        str.append(", blockExpires{value=").append(expirationMillis).append("}");
                    }
                }
            }
            return str.append(")").toString();
        }

        public String getIndexName() {
            return indexName;
        }
    }

    public static PartlyBuiltException getAPartlyBuiltExceptionIfApplicable(@Nullable Throwable ex) {
        return findException(ex, PartlyBuiltException.class);
    }

    /**
     * thrown if some or all of the indexes to build became readable (maybe by another process).
     */
    @SuppressWarnings("serial")
    public static class UnexpectedReadableException extends RecordCoreException {
        final boolean allReadable;

        public UnexpectedReadableException(boolean allReadable, @Nonnull String msg, @Nullable Object ... keyValues) {
            super(msg, keyValues);
            this.allReadable = allReadable;
        }
    }

    /**
     * thrown if the pending-writes-queue is not empty when attempting to mark readable.
     */
    @SuppressWarnings("serial")
    public static class PendingWriteQueueNotEmptyWhileMarkingReadable extends RecordCoreException {
        public PendingWriteQueueNotEmptyWhileMarkingReadable(Index index) {
            super("Pending write queue is not empty while marking index as readable",
                    LogMessageKeys.INDEX_NAME, index.getName());
        }
    }

    public static UnexpectedReadableException getUnexpectedReadableIfApplicable(@Nullable Throwable ex) {
        return findException(ex, UnexpectedReadableException.class);
    }

    protected static <T> T findException(@Nullable Throwable ex, Class<T> classT) {
        Set<Throwable> seenSet = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable current = ex;
                current != null && !seenSet.contains(current);
                current = current.getCause()) {
            if (classT.isInstance(current)) {
                return classT.cast(current);
            }
            seenSet.add(current);
        }
        return null;
    }
}



