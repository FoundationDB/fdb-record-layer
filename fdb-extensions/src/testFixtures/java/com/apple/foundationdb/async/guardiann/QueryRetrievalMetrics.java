/*
 * QueryRetrievalMetrics.java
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

package com.apple.foundationdb.async.guardiann;

import com.google.common.base.Preconditions;

/**
 * The metrics of the results of one search against the query's ground truth (see
 * {@link RetrievalMetricsCalculator}). Each is in {@code [0, 1]}, higher is better, and {@link Double#NaN} if the query
 * has no ground truth. The three are either all {@link Double#NaN} or none is.
 *
 * @param recall the share of the ground truth found
 * @param ndcg the normalized discounted cumulative gain: how near the top the best records were found
 * @param kendallSimilarity one minus Fagin's normalized top-k Kendall distance: how much the order of the results
 *        agrees with that of the ground truth
 */
public record QueryRetrievalMetrics(double recall, double ndcg, double kendallSimilarity) {
    /** The metrics of a query without ground truth. */
    public static final QueryRetrievalMetrics UNDEFINED = new QueryRetrievalMetrics(Double.NaN, Double.NaN, Double.NaN);

    public QueryRetrievalMetrics {
        final boolean recallUndefined = Double.isNaN(recall);
        Preconditions.checkArgument(recallUndefined == Double.isNaN(ndcg) && recallUndefined == Double.isNaN(kendallSimilarity),
                "metrics must be all NaN or all defined: recall=%s, ndcg=%s, kendallSimilarity=%s",
                recall, ndcg, kendallSimilarity);
    }

    /**
     * Whether the query had ground truth to measure against.
     *
     * @return {@code true} unless these are {@link #UNDEFINED} metrics
     */
    public boolean isDefined() {
        return !Double.isNaN(recall);
    }
}
