/*
 * RelationalLoggingUtil.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2026 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.util;

import com.apple.foundationdb.annotation.API;

import com.apple.foundationdb.record.logging.KeyValueLogMessage;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.recordlayer.query.OptionsUtils;
import com.apple.foundationdb.relational.recordlayer.query.Plan;
import com.apple.foundationdb.relational.recordlayer.query.QueryPlan;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.Logger;

import javax.annotation.Nullable;

@API(API.Status.EXPERIMENTAL)
public class RelationalLoggingUtil {
    /**
     * Logs the outcome of plan generation, if appropriate. The message is published as follows:
     * <ul>
     * <li>as an {@code ERROR} if {@code exception} is non-null;
     * <li>otherwise as an {@code INFO}-level message if query logging is enabled or if generation was slow;
     * <li>otherwise as a {@code DEBUG}-level message if that level is enabled.
     * </ul>
     */
    public static void publishPlanGenerationLogs(Logger logger, KeyValueLogMessage message, @Nullable Plan<?> plan,
                                                 @Nullable RelationalException exception, long totalTimeMicros,
                                                 Options options) {
        if (exception != null) {
            addPlanDetails(message, plan, totalTimeMicros);
            message.addKeyAndValue("planCache", PlanCacheEvent.INCONCLUSIVE);
            logger.error(message, exception);
            return;
        }

        final boolean logQuery = options.getOption(Options.Name.LOG_QUERY);
        final Level level = logQuery || (totalTimeMicros > getSlowQueryThresholdMicros(options))
                            ? Level.INFO : Level.DEBUG;
        if (!logger.isEnabled(level)) {
            return;
        }
        addPlanDetails(message, plan, totalTimeMicros);
        logger.log(level, message);
    }

    private static long getSlowQueryThresholdMicros(Options options) {
        return options.getOption(Options.Name.LOG_SLOW_QUERY_THRESHOLD_MICROS);
    }

    /**
     * Add the total planning time, the plan hash (for a physical plan) and the explained plan to the message.
     * This method should only be called for a message that is going to be logged, since the plan details are costly
     * to compute.
     */
    private static void addPlanDetails(KeyValueLogMessage message, @Nullable Plan<?> plan, long totalTimeMicros) {
        message.addKeyAndValue("totalPlanTimeMicros", totalTimeMicros);
        if (plan == null) {
            return;
        }
        if (plan instanceof QueryPlan.PhysicalQueryPlan physicalPlan) {
            final var planHash = physicalPlan.planHash(OptionsUtils.getCurrentPlanHashMode());
            message.addKeyAndValue("planHash", planHash);
        }
        final String explain = plan.explain();
        message.addKeyAndValue("plan", explain);
    }

    public static void publishNormalizeQueryLogs(KeyValueLogMessage message, long stepTime, int queryHash, String query) {
        message.addKeyAndValue("queryHash", queryHash);
        message.addKeyAndValue("query", query.trim());
        message.addKeyAndValue("normalizeQueryTimeMicros", stepTime);
    }

    public static void publishPlanCacheLogs(KeyValueLogMessage message, PlanCacheEvent event, long stepTime, long primaryCacheNumEntries) {
        switch (event) {
            case SKIP:
                message.addKeyAndValue("planCache", "skip");
                message.addKeyAndValue("generatePhysicalPlanTimeMicros", stepTime);
                break;
            case HIT:
                message.addKeyAndValue("planCache", "hit");
                message.addKeyAndValue("primaryCacheNumEntries", primaryCacheNumEntries);
                break;
            case MISS:
                message.addKeyAndValue("planCache", "miss");
                message.addKeyAndValue("generatePhysicalPlanTimeMicros", stepTime);
                message.addKeyAndValue("primaryCacheNumEntries", primaryCacheNumEntries);
                break;
            default:
                break;
        }
    }

    public enum PlanCacheEvent {
        SKIP,
        HIT,
        MISS,
        INCONCLUSIVE,
    }
}
