/*
 * SyntheticTableGeneratorFactory.java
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

package com.apple.foundationdb.relational.recordlayer.query.ddl;

import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.util.Assert;

import javax.annotation.Nonnull;
import java.util.Optional;

/**
 * Picks the {@link SyntheticTableGenerator} a definition needs, if it needs one, rebased on an equivalent synthetic
 * table of the schema template if there is one. The only place that knows which kinds exist, so adding one is a change
 * here rather than in the generator that routes to it.
 */
final class SyntheticTableGeneratorFactory {

    private SyntheticTableGeneratorFactory() {
    }

    /**
     * The generator for whichever kind of synthetic table the definition needs. If the schema template already has a
     * synthetic table producing the same synthetic records, up to a renaming of their constituents, the generator is
     * rebased on it; otherwise it is for a synthetic table of its own, which is not added to the schema template here.
     *
     * @param spec what the index is made of
     * @param indexName the name the definition gives the index
     * @param quantifierValues what the plan's quantifiers stand for
     * @param schemaTemplateBuilder the schema template to find an equivalent synthetic table in
     * @return the generator, empty when the index is maintained from a stored table
     */
    @Nonnull
    static Optional<? extends SyntheticTableGenerator> forDefinition(@Nonnull final IndexSpec spec,
                                                                     @Nonnull final String indexName,
                                                                     @Nonnull final QuantifierValues quantifierValues,
                                                                     @Nonnull final RecordLayerSchemaTemplate.Builder schemaTemplateBuilder) {
        final int scanCount = spec.scanCount();
        final boolean hasUnnesting = !quantifierValues.getExplodes().isEmpty();
        SyntheticTableGenerator generator = null;
        if (scanCount > 1 && hasUnnesting) {
            // The two kinds do not compose yet, and no one kind can serve a definition needing both.
            throw Assert.failUnchecked(ErrorCode.UNSUPPORTED_OPERATION,
                    "Unsupported index definition, an unnesting cannot be combined with a join");
        } else if (scanCount > 1) {
            generator = RecordLayerJoinedSyntheticTableGenerator.initIfNeeded(spec, indexName, quantifierValues).orElse(null);
        } else if (scanCount == 1 && hasUnnesting) {
            generator = RecordLayerUnnestedSyntheticTableGenerator.initIfNeeded(spec, indexName, quantifierValues).orElse(null);
        }
        return generator == null
               ? Optional.empty()
               : Optional.of(generator.rebaseOnExistingIfPossible(schemaTemplateBuilder));
    }
}
