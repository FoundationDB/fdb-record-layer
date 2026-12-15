/*
 * PartialMatch.java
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.apple.foundationdb.record.query.plan.cascades.events.eventprotos.PMatchPartition;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;

import javax.annotation.Nonnull;
import java.util.Collection;
import java.util.Set;

/**
 * Case class to represent a partition of partial matches.
 */
public final class MatchPartition {
    /**
     * A set of partial matches.
     */
    @Nonnull
    private final LinkedIdentitySet<PartialMatch> partialMatches;

    private MatchPartition(@Nonnull Collection<PartialMatch> partialMatches) {
        this.partialMatches = new LinkedIdentitySet<>();
        this.partialMatches.addAll(partialMatches);
    }

    @Nonnull
    public Set<PartialMatch> getPartialMatches() {
        return partialMatches;
    }

    public static MatchPartition of(@Nonnull final Reference reference,
                                    @Nonnull final RelationalExpression relationalExpression) {
        return new MatchPartition(reference.getPartialMatchesForExpression(relationalExpression));
    }

    @Override
    public String toString() {
        return partialMatches.toString();
    }

    @Nonnull
    public PMatchPartition toPlannerEventMatchPartitionProto() {
        final var builder = PMatchPartition.newBuilder();
        for (final var partialMatch : getPartialMatches()) {
            builder.addPartialMatches(partialMatch.toPlannerEventPartialMatchProto());
        }
        return builder.build();
    }
}
