/*
 * WindowIndexMaintainerFactory.java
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

package com.apple.foundationdb.record.provider.foundationdb.indexes;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.async.RankedSet;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexOptions;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.IndexValidator;
import com.apple.foundationdb.record.metadata.MetaDataException;
import com.apple.foundationdb.record.metadata.MetaDataValidator;
import com.apple.foundationdb.record.provider.foundationdb.IndexMaintainer;
import com.apple.foundationdb.record.provider.foundationdb.IndexMaintainerFactory;
import com.apple.foundationdb.record.provider.foundationdb.IndexMaintainerState;
import com.apple.foundationdb.record.query.plan.cascades.IndexExpansionInfo;
import com.apple.foundationdb.record.query.plan.cascades.MatchCandidate;
import com.apple.foundationdb.record.query.plan.cascades.MatchCandidateExpansion;
import com.google.auto.service.AutoService;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.Arrays;
import java.util.Set;

@AutoService(IndexMaintainerFactory.class)
@API(API.Status.EXPERIMENTAL)
public class WindowIndexMaintainerFactory implements IndexMaintainerFactory  {
    static final String[] TYPES = { IndexTypes.RANK };

    @Nonnull
    @Override
    public Iterable<String> getIndexTypes() {
        return Arrays.asList(TYPES);
    }

    @Override
    @Nonnull
    public IndexValidator getIndexValidator(Index index) {
        return new IndexValidator(index) {
            @Override
            public void validate(@Nonnull MetaDataValidator metaDataValidator) {
                super.validate(metaDataValidator);
                validateGrouping(1);
                validateNotVersion();
            }

            @Override
            public void validateChangedOptions(@Nonnull Index oldIndex, @Nonnull Set<String> changedOptions) {
                if (!changedOptions.isEmpty()) {
                    // Allow changing from unspecified to the default (or vice versa), but not otherwise.
                    RankedSet.Config oldOptions = RankedSetIndexHelper.getConfig(oldIndex);
                    RankedSet.Config newOptions = RankedSetIndexHelper.getConfig(index);
                    if (changedOptions.contains(IndexOptions.RANK_NLEVELS)) {
                        if (oldOptions.getNLevels() != newOptions.getNLevels()) {
                            throw new MetaDataException("rank levels changed",
                                    LogMessageKeys.INDEX_NAME, index.getName());
                        }
                        changedOptions.remove(IndexOptions.RANK_NLEVELS);
                    }
                    if (changedOptions.contains(IndexOptions.RANK_HASH_FUNCTION)) {
                        if (!oldOptions.getHashFunction().equals(newOptions.getHashFunction())) {
                            throw new MetaDataException("rank hash function changed",
                                    LogMessageKeys.INDEX_NAME, index.getName());
                        }
                        changedOptions.remove(IndexOptions.RANK_HASH_FUNCTION);
                    }
                    if (changedOptions.contains(IndexOptions.RANK_COUNT_DUPLICATES)) {
                        if (oldOptions.isCountDuplicates() != newOptions.isCountDuplicates()) {
                            throw new MetaDataException("rank count duplicate changed",
                                    LogMessageKeys.INDEX_NAME, index.getName());
                        }
                        changedOptions.remove(IndexOptions.RANK_COUNT_DUPLICATES);
                    }
                }
                super.validateChangedOptions(oldIndex, changedOptions);
            }
        };
    }

    @Nonnull
    @Override
    public IndexMaintainer getIndexMaintainer(@Nonnull final IndexMaintainerState state) {
        if (IndexTypes.RANK.equals(state.index.getType())) {
            return new RankIndexMaintainer(state);
        }
        throw new MetaDataException("unexpected window index type ",
                LogMessageKeys.INDEX_NAME, state.index.getName(),
                LogMessageKeys.INDEX_TYPE, state.index.getType());
    }

    @Nonnull
    @Override
    public Iterable<MatchCandidate> createMatchCandidates(@Nonnull final RecordMetaData metaData, @Nonnull final Index index, final boolean reverse) {
        final IndexExpansionInfo info = IndexExpansionInfo.createInfo(metaData, index, reverse);
        final ImmutableList.Builder<MatchCandidate> resultBuilder = ImmutableList.builder();

        // For rank() we need to create at two candidates. One for BY_RANK scans and one for BY_VALUE scans.
        MatchCandidateExpansion.expandValueIndexMatchCandidate(info).ifPresent(resultBuilder::add);
        if (countsDuplicates(index)) {
            MatchCandidateExpansion.expandWindowIndexMatchCandidate(info).ifPresent(resultBuilder::add);
        }

        return resultBuilder.build();
    }

    /**
     * Whether the given rank index can answer {@code RANK()}. Without {@link IndexOptions#RANK_COUNT_DUPLICATES} the
     * ranked set holds each score once, so tied records do not push the ones after them down: the ranks it computes
     * are those of {@code DENSE_RANK()}, which is not a window function we support. Such an index is still a value
     * index over its key, so it keeps that candidate. SQL DDL always sets the option.
     *
     * @param index a rank index
     *
     * @return {@code true} if the index counts duplicate scores
     */
    private static boolean countsDuplicates(@Nonnull final Index index) {
        return index.getBooleanOption(IndexOptions.RANK_COUNT_DUPLICATES, false);
    }
}
