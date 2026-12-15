/*
 * IndexOptions.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2018 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.metadata;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.async.hnsw.Config;
import com.apple.foundationdb.async.rtree.RTree;
import com.apple.foundationdb.record.provider.foundationdb.IndexMaintainer;

import java.util.Collections;
import java.util.Map;

/**
 * The standard options for use with {@link Index}.
 *
 * <p>An option key is just a string, so that new ones can be defined outside the Record Layer core.
 *
 * @see Index#getOptions
 */
@API(API.Status.UNSTABLE)
public final class IndexOptions {

    /**
     * No options.
     *
     * <p>The default for a new {@link Index}.
     */
    public static final Map<String, String> EMPTY_OPTIONS = Collections.emptyMap();

    /**
     * If {@code "true"}, index throws {@link com.apple.foundationdb.record.RecordIndexUniquenessViolation} on attempts
     * to store duplicate values.
     *
     * <p>Unlike most index modifications, it is safe to change this option from {@code true} to {@code false}
     *     without rebuilding the index, and thus you can change this without changing the {@code lastModifiedVersion}.
     *     Changing this from {@code false} to {@code true} requires increasing the {@code lastModifiedVersion}.
     *     If you do change the {@code lastModifiedVersion} it will require a rebuild of the index. This functionality
     *     is only usable by indexes maintained by {@link IndexMaintainer}s that have a proper implementation of
     *     {@link IndexMaintainer#clearUniquenessViolations()}.
     */
    public static final String UNIQUE_OPTION = "unique";
    /**
     * Options to set to enable {@link #UNIQUE_OPTION}.
     */
    public static final Map<String, String> UNIQUE_OPTIONS = Collections.singletonMap(UNIQUE_OPTION, Boolean.TRUE.toString());

    /**
     * If {@code "false"}, the index is not considered for use in queries, even if enabled, unless requested explicitly.
     *
     * @see com.apple.foundationdb.record.query.RecordQuery.Builder#setAllowedIndexes
     */
    public static final String ALLOWED_FOR_QUERY_OPTION = "allowedForQuery";
    /**
     * Options to set to disable {@link #ALLOWED_FOR_QUERY_OPTION}.
     */
    public static final Map<String, String> NOT_ALLOWED_FOR_QUERY_OPTIONS = Collections.singletonMap(ALLOWED_FOR_QUERY_OPTION, Boolean.FALSE.toString());

    /**
     * Option indicating one (or more) indexes that replace this index. If this index is replaced by multiple indexes,
     * then multiple options can be specified by setting multiple options prefixed by this value. The value of each
     * option should be the name of another index in the meta-data. If for a given
     * {@linkplain com.apple.foundationdb.record.provider.foundationdb.FDBRecordStore record store}, every index so
     * specified has been built, then the index with this option will have its data deleted and will be marked as
     * {@linkplain com.apple.foundationdb.record.IndexState#DISABLED disabled}.
     *
     * <p>Every index in the list should point to another index in the meta-data. Additionally, the graph of replacement
     * indexes should be acyclic, i.e., indexes cannot be marked as replacing themselves either directly or
     * transitively. If either requirement is not met, then the index will fail {@linkplain MetaDataValidator
     * meta-data validation}
     *
     * <p>This option is useful as it allows the user to replace one index with another without needing to remove the
     * older index until the newer index has fully rolled out. For example, suppose there is an index {@code a} that
     * is defined on a single field, but the administrator realizes that as all queries have predicates on at least two,
     * and so wants to replace the index with two indexes, {@code a,b} and {@code a,c}. However, until those new indexes
     * have been built, it is preferable to serve queries using the {@code a} index rather than to fallback to a costly
     * full record store scan. So the options {@code {"replacedBy1": "a,b", "replacedBy2": "a,c"}} can be set on the
     * index. Until both indexes have been built, queries can continue to use index {@code a}. Once both have been
     * built, though, the old index will be automatically deleted, freeing up space.
     *
     * <p>Note that different record stores with identical
     * {@link com.apple.foundationdb.record.RecordMetaData RecordMetaData} values may have different index states, i.e.,
     * an index may be built for some record stores but not others. Setting this option will disable the index only on
     * each store that meets the necessary criteria.
     *
     * <p>The replacement must be {@link com.apple.foundationdb.record.IndexState#READABLE}, if the replacement is
     * {@link com.apple.foundationdb.record.IndexState#READABLE_UNIQUE_PENDING}, the original will remain readable.
     *
     * <p>Building indexes that have replacements will only be attempted if explicitly requested, even if the
     * replacements are not readable and not being built at the same time.
     *
     * @see Index#getReplacedByIndexNames()
     */
    public static final String REPLACED_BY_OPTION_PREFIX = "replacedBy";

    /**
     * The name of the {@link com.apple.foundationdb.record.provider.common.text.TextTokenizer} to use with a {@link IndexTypes#TEXT} index.
     */
    public static final String TEXT_TOKENIZER_NAME_OPTION = "textTokenizerName";
    /**
     * The version of the {@link com.apple.foundationdb.record.provider.common.text.TextTokenizer} to use with a {@link IndexTypes#TEXT} index.
     */
    public static final String TEXT_TOKENIZER_VERSION_OPTION = "textTokenizerVersion";
    /**
     * The minimum size of ngram tokenizer, when using ngram analyzer.
     */
    public static final String TEXT_TOKEN_MIN_SIZE = "textTokenMinSize";
    /**
     * The maximum size of ngram tokenizer, when using ngram analyzer.
     */
    public static final String TEXT_TOKEN_MAX_SIZE = "textTokenMaxSize";
    /**
     * If {@code "true"}, a {@link IndexTypes#TEXT} index will add a conflict range for the whole index to keep the commit size down at the expense of more conflicts.
     */
    @API(API.Status.EXPERIMENTAL)
    public static final String TEXT_ADD_AGGRESSIVE_CONFLICT_RANGES_OPTION = "textAddAggressiveConflictRanges";
    /**
     * If {@code "true"}, a {@link IndexTypes#TEXT} index will not store position numbers for tokens.
     *
     * <p>It will only be possible to determine that an indexed field contains the token someplace.
     */
    public static final String TEXT_OMIT_POSITIONS_OPTION = "textOmitPositions";

    /**
     * The number of levels in the {@link IndexTypes#RANK} skip list {@link com.apple.foundationdb.async.RankedSet}.
     *
     * <p>The default is {@link com.apple.foundationdb.async.RankedSet#DEFAULT_LEVELS} = {@value com.apple.foundationdb.async.RankedSet#DEFAULT_LEVELS}.
     */
    public static final String RANK_NLEVELS = "rankNLevels";

    /**
     * The hash function to use in the {@link IndexTypes#RANK} skip list {@link com.apple.foundationdb.async.RankedSet}.
     *
     * <p>The default is {@link com.apple.foundationdb.async.RankedSet#DEFAULT_HASH_FUNCTION}.
     */
    public static final String RANK_HASH_FUNCTION = "rankHashFunction";

    /**
     * Whether duplicate keys count separtely in the {@link IndexTypes#RANK} skip list {@link com.apple.foundationdb.async.RankedSet}.
     *
     * <p>The default is {@code false}.
     */
    public static final String RANK_COUNT_DUPLICATES = "rankCountDuplicates";

    /**
     * Size of each position bitmap for {@link IndexTypes#BITMAP_VALUE} indexes.
     *
     * <p>The default is {@code 10,000}.
     */
    public static final String BITMAP_VALUE_ENTRY_SIZE_OPTION = "bitmapValueEntrySize";

    /**
     * Whether to remove index entry for {@link IndexTypes#COUNT} type indexes when they decrement to zero.
     *
     * <p>This makes the existence of zero-valued entries in the index in the face of updates and deletes
     * closer to what it would be if the index were rebuilt, but still not always the same.
     * In particular,<ul>
     *   <li>A {@code SUM} index will not have entries for groups all of whose indexed values are zero.</li>
     *   <li>Changing the option for an existing index from {@code false} to {@code true} does not clear any entries.</li>
     * </ul>
     */
    public static final String CLEAR_WHEN_ZERO = "clearWhenZero";

    /**
     * Size of the portion of the grouping keys enumerated after the extrema by {@link IndexTypes#PERMUTED_MIN} and {@link IndexTypes#PERMUTED_MAX} indexes.
     */
    public static final String PERMUTED_SIZE_OPTION = "permutedSize";

    /**
     * Minimum number of slots in a node of an R-tree (except for the root node for which that minimum number may be as
     * low as {@code 0}. See {@link  RTree#DEFAULT_S} for suggestions on how to set this
     * option as well as {@link #RTREE_MAX_M}. Be aware that the following inequality must hold
     * {@code MAX_M / MIN_M >= (S + 1) / S}.
     */
    public static final String RTREE_MIN_M = "rtreeMinimumM";

    /**
     * Maximum number of slots in a node of an R-tree. See {@link  RTree#DEFAULT_S}
     * for suggestions on how to set this option.  Be aware that the following inequality must hold
     * {@code MAX_M / MIN_M >= (S + 1) / S}.
     */
    public static final String RTREE_MAX_M = "rtreeMaximumM";

    /**
     * The R-tree magic split number. The insert code path always considers {@code S} siblings for overflow handling as
     * well as perform {@code S} to {@code S + 1} sibling splits (default 2-to-3 splits) and {@code S + 1} to {@code S}
     * sibling fuses.
     */
    public static final String RTREE_SPLIT_S = "rtreeSplitS";

    /**
     * The R-tree storage format. Available options are {@code BY_SLOT}
     * (see {@link RTree.Storage#BY_SLOT}) and {@code BY_NODE}
     * (see {@link RTree.Storage#BY_NODE}).
     */
    public static final String RTREE_STORAGE = "rtreeStorage";

    /**
     * Option to indicate whether the R-tree stores Hilbert values of objects together with the point or not. Hilbert
     * values can always be recomputed, however, recomputing them incurs a CPU cost.
     */
    public static final String RTREE_STORE_HILBERT_VALUES = "rtreeStoreHilbertValues";

    /**
     * Option to indicate whether the R-tree manages and uses a secondary index to quickly find the update path.
     */
    public static final String RTREE_USE_NODE_SLOT_INDEX = "rtreeUseNodeSlotIndex";

    /**
     * Selects which vector-structure engine backs a {@link IndexTypes#VECTOR} index. Valid values are {@code "HNSW"}
     * and {@code "GUARDIANN"} (case-insensitive). When the option is absent the engine defaults to {@code HNSW}, so
     * existing indexes created before this option existed keep using HNSW without any metadata migration.
     */
    public static final String VECTOR_ENGINE = "vectorEngine";

    //
    // Engine-neutral vector options. These cover the handful of concepts both the HNSW and the Guardiann engines share.
    // Prefer these over the {@code hnsw*} keys of the same meaning: for backward compatibility the HNSW engine still
    // reads the legacy {@code hnsw*} keys when the neutral key is absent, but new indexes (of either engine) should be
    // created with the neutral keys. Options that are specific to one engine keep their engine-specific prefix
    // ({@code hnsw*} / {@code guardiann*}).
    //

    /**
     * The metric used to determine distances between vectors. Engine-neutral replacement for {@link #HNSW_METRIC}.
     */
    public static final String VECTOR_METRIC = "vectorMetric";

    /**
     * The number of dimensions used. All vectors must have exactly this number of dimensions. Engine-neutral
     * replacement for {@link #HNSW_NUM_DIMENSIONS}. This option must be set when interacting with a vector index as
     * there is no default.
     */
    public static final String VECTOR_NUM_DIMENSIONS = "vectorNumDimensions";

    /**
     * Probability of a written vector also being sampled for statistics computation. Engine-neutral replacement for
     * {@link #HNSW_SAMPLE_VECTOR_STATS_PROBABILITY}.
     */
    public static final String VECTOR_SAMPLE_VECTOR_STATS_PROBABILITY = "vectorSampleVectorStatsProbability";

    /**
     * Probability of the sampled vectors being aggregated (rolled-up) on a write. Engine-neutral replacement for
     * {@link #HNSW_MAINTAIN_STATS_PROBABILITY}.
     */
    public static final String VECTOR_MAINTAIN_STATS_PROBABILITY = "vectorMaintainStatsProbability";

    /**
     * Number of sampled vectors that triggers a statistics (centroid) computation. Engine-neutral replacement for
     * {@link #HNSW_STATS_THRESHOLD}.
     */
    public static final String VECTOR_STATS_THRESHOLD = "vectorStatsThreshold";

    /**
     * Indicator whether RaBitQ quantization is used. Engine-neutral replacement for {@link #HNSW_USE_RABITQ}.
     */
    public static final String VECTOR_USE_RABITQ = "vectorUseRaBitQ";

    /**
     * Number of extra bits per dimension for RaBitQ encoding (only relevant iff {@link #VECTOR_USE_RABITQ} is set).
     * Engine-neutral replacement for {@link #HNSW_RABITQ_NUM_EX_BITS}.
     */
    public static final String VECTOR_RABITQ_NUM_EX_BITS = "vectorRaBitQNumExBits";

    //
    // HNSW-only options. Each mirrors a field of the HNSW config; see
    // {@link com.apple.foundationdb.async.hnsw.Config} for the semantics and default of each. Unset options fall
    // back to the HNSW config defaults.
    //

    /**
     * HNSW-only: The metric that is used to determine distances between vectors. The default metric is
     * {@link Config#DEFAULT_METRIC}. See {@link Config#metric()}.
     */
    public static final String HNSW_METRIC = "hnswMetric";

    /**
     * HNSW-only: The number of dimensions used. All vectors must have exactly this number of dimensions. This option
     * must be set when interacting with a vector index as it there is no default.
     *
     * @see Config#numDimensions()
     */
    public static final String HNSW_NUM_DIMENSIONS = "hnswNumDimensions";

    /**
     * HNSW-only: Indicator if all layers except layer {@code 0} use inlining. If inlining is used, each node is
     * persisted as a key/value pair per neighbor which includes the vectors of the neighbors but not for itself. If
     * inlining is not used, each node is persisted as exactly one key/value pair per node which stores its own vector
     * but specifically excludes the vectors of the neighbors. The default value is set to
     * {@link Config#DEFAULT_USE_INLINING}.
     *
     * @see Config#useInlining()
     */
    public static final String HNSW_USE_INLINING = "hnswUseInlining";

    /**
     * HNSW-only: This option (named {@code M} by the HNSW paper) is the connectivity value for all nodes stored on
     * any layer. While by no means enforced or even enforceable, we strive to create and maintain exactly {@code m}
     * neighbors for a node. Due to insert/delete operations it is possible that the actual number of neighbors a node
     * references is not exactly {@code m} at any given time. The default value is set to {@link Config#DEFAULT_M}.
     *
     * @see Config#m()
     */
    public static final String HNSW_M = "hnswM";

    /**
     * HNSW-only: This attribute (named {@code M_max} by the HNSW paper) is the maximum connectivity value for nodes
     * stored on a layer greater than {@code 0}. A node can never have more that {@code mMax} neighbors. That means that
     * neighbors of a node are pruned if the actual number of neighbors would otherwise exceed {@code mMax}. Note that
     * this option must be greater than or equal to {@link #HNSW_M}. The default value is set to
     * {@link Config#DEFAULT_M_MAX}.
     *
     * @see Config#mMax()
     */
    public static final String HNSW_M_MAX = "hnswMMax";

    /**
     * HNSW-only: This option (named {@code M_max0} by the HNSW paper) is the maximum connectivity value for nodes
     * stored on layer {@code 0}. We will never create more that {@code mMax0} neighbors for a node that is stored on
     * that layer. That means that we even prune the neighbors of a node if the actual number of neighbors would
     * otherwise exceed {@code mMax0}. Note that this option must be greater than or equal to {@link #HNSW_M_MAX}.
     * The default value is set to {@link Config#DEFAULT_M_MAX_0}.
     *
     * @see Config#mMax0()
     */
    public static final String HNSW_M_MAX_0 = "hnswMMax0";

    /**
     * HNSW-only: Maximum size of the search queues (one independent queue per layer) that are used during the insertion
     * of a new node. If {@code HNSW_EF_CONSTRUCTION} is set to {@code 1}, the search naturally follows a greedy
     * approach (monotonous descent), whereas a high number for {@code HNSW_EF_CONSTRUCTION} allows for a more nuanced
     * search that can tolerate (false) local minima. The default value is set to {@link Config#DEFAULT_EF_CONSTRUCTION}.
     *
     * @see Config#efConstruction()
     */
    public static final String HNSW_EF_CONSTRUCTION = "hnswEfConstruction";

    /**
     * HNSW-only: Maximum number of candidate nodes that are considered when a HNSW layer is locally repaired as part of
     * a delete operation. A smaller number causes the delete operation to create a smaller set of candidate nodes
     * which improves repair performance but decreases repair quality; a higher number results in qualitatively
     * better repairs at the expense of slower performance.
     * The default value is set to {@link Config#DEFAULT_EF_REPAIR}.
     *
     * @see Config#efRepair()
     */
    public static final String HNSW_EF_REPAIR = "hnswEfRepair";

    /**
     * HNSW-only: Out-degree below which the delete repair grants one replacement outgoing edge to a node that lost its
     * reference to a deleted node and received no edge from the repair in its place. The repair adds edges only
     * towards the nodes the deleted node pointed at, so without a replacement a node that participates in many deletes
     * can be left with no outgoing edge, and then cannot be traversed through. The replacement restores the out-degree
     * the node had before the delete, so it never raises a node above that. Setting this to {@code 0} disables
     * replacement edges.
     * The default value is set to {@link Config#DEFAULT_REPLACEMENT_EDGE_MAX_OUT_DEGREE}.
     *
     * @see Config#replacementEdgeMaxOutDegree()
     */
    public static final String HNSW_REPLACEMENT_EDGE_MAX_OUT_DEGREE = "hnswReplacementEdgeMaxOutDegree";

    /**
     * HNSW-only: Indicator if compact nodes (all nodes on layer {@code 0}, and on all other layers unless inlining is
     * used) are written in the appendable format. In that format, insertions can be more efficient as they can
     * avoid needing to reserialize unchanged data. This reduces the total number of bytes written, though it does
     * not meaningfully affect the total size on disk of the index.
     *
     * <p>The default value is set to {@link Config#DEFAULT_WRITE_APPENDABLE_NODES}. This option can be changed on
     * existing indexes without rebuilding. As nodes are rewritten during normal operations, they will be converted
     * to the new format.
     *
     * <p><b>Warning:</b> versions of the library that predate this option cannot read nodes in the appendable format.
     * This option should only be enabled once every process that reads the index runs a version that supports the
     * format.
     *
     * @see Config#writeAppendableNodes()
     */
    public static final String HNSW_WRITE_APPENDABLE_NODES = "hnswWriteAppendableNodes";

    /**
     * HNSW-only: Indicator to signal if, during the insertion of a node, the set of nearest neighbors of that node is
     * to be extended by the actual neighbors of those neighbors to form a set of candidates that the new node may be
     * connected to during the insert operation. The default value is set to {@link Config#DEFAULT_EXTEND_CANDIDATES}.
     *
     * @see Config#extendCandidates()
     */
    public static final String HNSW_EXTEND_CANDIDATES = "hnswExtendCandidates";

    /**
     * HNSW-only: Indicator to signal if, during the insertion of a node, candidates that have been discarded due to not
     * satisfying the select-neighbor heuristic may get added back in to pad the set of neighbors if the new node would
     * otherwise have too few neighbors (see {@link Config#m()}). The default value is set to
     * {@link Config#DEFAULT_KEEP_PRUNED_CONNECTIONS}.
     *
     * @see Config#keepPrunedConnections()
     */
    public static final String HNSW_KEEP_PRUNED_CONNECTIONS = "hnswKeepPrunedConnections";

    /**
     * HNSW-only: If sampling is necessary (currently iff {@link #HNSW_USE_RABITQ} is {@code "true"}), this option
     * represents the probability of a vector being inserted to also be written into the samples subspace of the hnsw
     * structure. The vectors in that subspace are continuously aggregated until a total {@link #HNSW_STATS_THRESHOLD}
     * has been reached. The default value is set to {@link Config#DEFAULT_SAMPLE_VECTOR_STATS_PROBABILITY}. See
     *
     * @see Config#sampleVectorStatsProbability()
     */
    public static final String HNSW_SAMPLE_VECTOR_STATS_PROBABILITY = "hnswSampleVectorStatsProbability";

    /**
     * HNSW-only: If sampling is necessary (currently iff {@link #HNSW_USE_RABITQ} is {@code "true"}), this option
     * represents the probability of the samples subspace to be further aggregated (rolled-up) when a new vector is
     * inserted. The vectors in that subspace are continuously aggregated until a total
     * {@link #HNSW_STATS_THRESHOLD} has been reached. The default value is set to
     * {@link Config#DEFAULT_MAINTAIN_STATS_PROBABILITY}.
     *
     * @see Config#maintainStatsProbability()
     */
    public static final String HNSW_MAINTAIN_STATS_PROBABILITY = "hnswMaintainStatsProbability";

    /**
     * HNSW-only: If sampling is necessary (currently iff {@link #HNSW_USE_RABITQ} is {@code "true"}), this option
     * represents the threshold (being a number of vectors) that when reached causes the stats maintenance logic to
     * compute the actual statistics (currently the centroid of the vectors that have been inserted to far). The result
     * is then inserted into the access info subspace of the index. The default value is set to
     * {@link Config#DEFAULT_STATS_THRESHOLD}.
     *
     * @see Config#statsThreshold()
     */
    public static final String HNSW_STATS_THRESHOLD = "hnswStatsThreshold";

    /**
     * HNSW-only: Indicator if we should RaBitQ quantization. See {@link com.apple.foundationdb.rabitq.RaBitQuantizer}
     * for more details. The default value is set to {@link Config#DEFAULT_USE_RABITQ}.
     *
     * @see Config#useRaBitQ()
     */
    public static final String HNSW_USE_RABITQ = "hnswUseRaBitQ";

    /**
     * HNSW-only: Number of bits per dimensions iff {@link #HNSW_USE_RABITQ} is set to {@code "true"}, ignored
     * otherwise. If RaBitQ encoding is used, a vector is stored using roughly
     * {@code 25 + numDimensions * (numExBits + 1) / 8} bytes. The default value is set to
     * {@link Config#DEFAULT_RABITQ_NUM_EX_BITS}.
     *
     * @see Config#raBitQNumExBits()
     */
    public static final String HNSW_RABITQ_NUM_EX_BITS = "hnswRaBitQNumExBits";

    /**
     * HNSW-only: Maximum number of concurrent node fetches during search and modification operations. The default value
     * is set to {@link Config#DEFAULT_MAX_NUM_CONCURRENT_NODE_FETCHES}.
     *
     * @see Config#maxNumConcurrentNodeFetches()
     */
    public static final String HNSW_MAX_NUM_CONCURRENT_NODE_FETCHES = "hnswMaxNumConcurrentNodeFetches";

    /**
     * HNSW-only: Maximum number of concurrent neighborhood fetches during modification operations when the neighbors
     * are pruned. The default value is set to {@link Config#DEFAULT_MAX_NUM_CONCURRENT_NEIGHBOR_FETCHES}.
     *
     * @see Config#maxNumConcurrentNeighborhoodFetches()
     */
    public static final String HNSW_MAX_NUM_CONCURRENT_NEIGHBORHOOD_FETCHES = "hnswMaxNumConcurrentNeighborhoodFetches";

    /**
     * HNSW-only: Maximum number of delete operations that can run concurrently in separate layers during the deletion
     * of a record. The default value is set to {@link Config#DEFAULT_MAX_NUM_CONCURRENT_DELETE_FROM_LAYER}.
     *
     * @see Config#maxNumConcurrentDeleteFromLayer()
     */
    public static final String HNSW_MAX_NUM_CONCURRENT_DELETE_FROM_LAYER = "hnswMaxNumConcurrentDeleteFromLayer";

    //
    // Guardiann-only options. Each mirrors a field of the Guardiann config; see
    // {@link com.apple.foundationdb.async.guardiann.Config} for the semantics and default of each. Unset options fall
    // back to the Guardiann config defaults. The nested construction-time search config is deliberately not exposed.
    //

    /**
     * Guardiann-only: floor on the primary-vector count below which a cluster is merged. The effective trigger is the
     * larger of this floor and {@code guardiannMergeMaxEverFraction} of the cluster's lifetime peak, so this option is
     * what governs small clusters, whose peak is too low for the fraction to be meaningful.
     */
    public static final String GUARDIANN_PRIMARY_CLUSTER_MIN = "guardiannPrimaryClusterMin";

    /**
     * Guardiann-only: fraction of a cluster's lifetime peak primary count below which it is merged, floored by
     * {@code guardiannPrimaryClusterMin}. Measuring against each cluster's own peak rather than an absolute count gives
     * the merge trigger hysteresis: a freshly split child sits at its own peak and so is never immediately
     * merge-eligible however lopsided the split, while a cluster that has since shed most of its members still
     * consolidates. Must be in {@code [0, 1)}; {@code 0} disables the peak-relative term, leaving
     * {@code guardiannPrimaryClusterMin} as the whole trigger.
     */
    public static final String GUARDIANN_MERGE_MAX_EVER_FRACTION = "guardiannMergeMaxEverFraction";

    /**
     * Guardiann-only: floor on the smallest cluster produced by a split or merge, as a fraction of the population
     * being repartitioned. A candidate that would produce a smaller cluster is rejected outright, which keeps a
     * split from creating a cluster born small enough to immediately want merging away again.
     */
    public static final String GUARDIANN_MIN_CHILD_FRACTION = "guardiannMinChildFraction";

    /**
     * Guardiann-only: ceiling on how unevenly a split or merge may size its clusters, as a fraction of the worst
     * imbalance achievable for that number of clusters. Because it is normalized, one value means the same thing
     * however many clusters a candidate has, and a merge down to a single cluster — perfectly balanced by
     * definition — always passes. Use {@code 1} to disable the check.
     */
    public static final String GUARDIANN_MAX_RELATIVE_IMBALANCE = "guardiannMaxRelativeImbalance";

    /**
     * Guardiann-only: weight of the imbalance term when scoring a split, which biases the choice between otherwise
     * comparable candidates toward the more balanced one. Merges are scored with the default weight.
     */
    public static final String GUARDIANN_SPLIT_IMBALANCE_PENALTY = "guardiannSplitImbalancePenalty";

    /** Guardiann-only: maximum number of primary vectors in a cluster before a split is triggered. */
    public static final String GUARDIANN_PRIMARY_CLUSTER_MAX = "guardiannPrimaryClusterMax";

    /**
     * Guardiann-only: hard cap on primary vectors in a cluster, above {@code guardiannPrimaryClusterMax}. When deferred
     * maintenance tasks are not run in the writing transaction, an insert that would take a cluster above this cap is
     * rejected with a back-pressure exception, so writers slow down while the background merge drains the split backlog.
     */
    public static final String GUARDIANN_PRIMARY_CLUSTER_HARD_MAX = "guardiannPrimaryClusterHardMax";

    /** Guardiann-only: maximum number of under-replicated primary vectors before a reassign is triggered. */
    public static final String GUARDIANN_UNDERREPLICATED_PRIMARY_CLUSTER_MAX = "guardiannUnderreplicatedPrimaryClusterMax";

    /** Guardiann-only: maximum number of writes of replicated vectors to a cluster. */
    public static final String GUARDIANN_REPLICATED_CLUSTER_MAX_WRITES = "guardiannReplicatedClusterMaxWrites";

    /** Guardiann-only: number of replicated clusters targeted whenever a split/merge or reassign task runs. */
    public static final String GUARDIANN_REPLICATED_CLUSTER_TARGET = "guardiannReplicatedClusterTarget";

    /** Guardiann-only: minimum threshold for the replication priority score. */
    public static final String GUARDIANN_REPLICATION_PRIORITY_MIN = "guardiannReplicationPriorityMin";

    /** Guardiann-only: weight of the border-proximity distance-ratio term in the replication priority score. */
    public static final String GUARDIANN_REPLICATION_DISTANCE_RATIO_WEIGHT = "guardiannReplicationDistanceRatioWeight";

    /** Guardiann-only: weight of the distance z-score term in the replication priority score. */
    public static final String GUARDIANN_REPLICATION_Z_SCORE_WEIGHT = "guardiannReplicationZScoreWeight";

    /** Guardiann-only: minimum number of primary vectors before a cluster's distance statistics are trusted. */
    public static final String GUARDIANN_REPLICATION_STATS_MIN_SAMPLE_SIZE = "guardiannReplicationStatsMinSampleSize";

    /** Guardiann-only: whether randomness should always be deterministic (for debugging/replay). */
    public static final String GUARDIANN_DETERMINISTIC_RANDOMNESS = "guardiannDeterministicRandomness";

    /** Guardiann-only: number of sampled vectors consumed per statistics-computation pass. */
    public static final String GUARDIANN_SAMPLE_BATCH_SIZE = "guardiannSampleBatchSize";

    /** Guardiann-only: maximum clusters evaluated as insertion targets. */
    public static final String GUARDIANN_INSERT_MAX_CANDIDATE_CLUSTERS = "guardiannInsertMaxCandidateClusters";

    /** Guardiann-only: maximum clusters probed when locating a vector's references during delete. */
    public static final String GUARDIANN_DELETE_MAX_CANDIDATE_CLUSTERS = "guardiannDeleteMaxCandidateClusters";

    /** Guardiann-only: concurrency for parallel operations during delete. */
    public static final String GUARDIANN_DELETE_CONCURRENCY = "guardiannDeleteConcurrency";

    /** Guardiann-only: number of nearest clusters fetched for split candidate evaluation. */
    public static final String GUARDIANN_SPLIT_NUM_NEAREST_CLUSTERS = "guardiannSplitNumNearestClusters";

    /** Guardiann-only: number of nearest clusters fetched for merge candidate evaluation. */
    public static final String GUARDIANN_MERGE_NUM_NEAREST_CLUSTERS = "guardiannMergeNumNearestClusters";

    /** Guardiann-only: maximum Lloyd's iterations per k-means run during split/merge. */
    public static final String GUARDIANN_K_MEANS_MAX_ITERATIONS = "guardiannKMeansMaxIterations";

    /** Guardiann-only: number of runs per k-means fit during split/merge; at least 1. */
    public static final String GUARDIANN_K_MEANS_NUM_RUNS = "guardiannKMeansNumRuns";

    /**
     * Guardiann-only: the relative size-balancing strengths a split tries in order, as comma-separated doubles (e.g.
     * {@code "0.0,0.016,0.16"}); fixed when the index is created.
     */
    public static final String GUARDIANN_K_MEANS_BALANCING_LADDER = "guardiannKMeansBalancingLadder";

    /** Guardiann-only: outer clusters considered as replication/migration targets during reassign. */
    public static final String GUARDIANN_REASSIGN_NUM_NEIGHBORING_CLUSTERS = "guardiannReassignNumNeighboringClusters";

    /** Guardiann-only: minimum identical vectors sharing a signature before collapse. */
    public static final String GUARDIANN_COLLAPSE_MIN_DUPLICATES = "guardiannCollapseMinDuplicates";

    /** Guardiann-only: concurrency for parallel operations during split/merge tasks. */
    public static final String GUARDIANN_SPLIT_MERGE_CONCURRENCY = "guardiannSplitMergeConcurrency";

    /** Guardiann-only: concurrency for parallel operations during reassign tasks. */
    public static final String GUARDIANN_REASSIGN_CONCURRENCY = "guardiannReassignConcurrency";

    /** Guardiann-only: concurrency for parallel operations during collapse tasks. */
    public static final String GUARDIANN_COLLAPSE_CONCURRENCY = "guardiannCollapseConcurrency";

    /** Guardiann-only: concurrency for parallel operations during bounce tasks. */
    public static final String GUARDIANN_BOUNCE_CONCURRENCY = "guardiannBounceConcurrency";

    /**
     * Guardiann-only: the ring-search exploration factor for the centroid HNSW walk taken on the
     * insert/delete/maintenance (construction) paths. This is the construction-time counterpart of the per-query
     * {@code guardiannCentroidEfRingSearch} scan option, and is immutable once the index exists.
     */
    public static final String GUARDIANN_CONSTRUCTION_CENTROID_EF_RING_SEARCH =
            "guardiannConstructionCentroidEfRingSearch";

    /**
     * Guardiann-only: the outward-search exploration factor for the centroid HNSW walk taken on the
     * insert/delete/maintenance (construction) paths. This is the construction-time counterpart of the per-query
     * {@code guardiannCentroidEfOutwardSearch} scan option, and is immutable once the index exists.
     */
    public static final String GUARDIANN_CONSTRUCTION_CENTROID_EF_OUTWARD_SEARCH =
            "guardiannConstructionCentroidEfOutwardSearch";

    /**
     * Guardiann-only: Indicator if the nodes of the HNSW that stores the cluster centroids are written in the
     * appendable format. See {@link #HNSW_WRITE_APPENDABLE_NODES} for more details. The default value is
     * {@link com.apple.foundationdb.async.guardiann.Config#DEFAULT_WRITE_APPENDABLE_CENTROID_NODES}.
     *
     * <p><b>Warning:</b> versions of the library that predate this option cannot read nodes in the appendable format.
     * This option should only be enabled once every process that reads the index runs a version that supports the
     * format.
     *
     * @see #HNSW_WRITE_APPENDABLE_NODES
     */
    public static final String GUARDIANN_WRITE_APPENDABLE_CENTROID_NODES = "guardiannWriteAppendableCentroidNodes";

    /**
     * {@link IndexTypes#GEOSPATIAL_RTREE}-only: number of fractional decimal digits retained when converting a
     * {@code double} coordinate to a fixed-point {@code long} (scale {@code 10^digits}). Governs both storage
     * precision and the granularity of the Hilbert value. Baked into the stored data, so it cannot change without
     * rebuilding the index. Default is {@code 7} (roughly centimeter resolution near the equator).
     */
    public static final String GEOSPATIAL_RTREE_PRECISION_DIGITS = "geospatialRtreePrecisionDigits";

    private IndexOptions() {
    }
}
