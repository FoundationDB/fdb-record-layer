# Plan hash modes in continuations

A continuation returned by the Relational Layer records the plan that produced it, as a **plan hash** and,
for most queries, a serialized copy of the plan. Both are computed in a **plan hash mode**, and the engine
resumes a continuation only if it accepts that mode. This document explains which modes an engine produces
and accepts, why the engine rather than the client decides them, and how a new mode is rolled out.

## Plan hash modes

A [`PlanHashMode`](https://github.com/FoundationDB/fdb-record-layer/blob/main/fdb-record-layer-core/src/main/java/com/apple/foundationdb/record/PlanHashable.java#L67)
is a kind and a version. Continuations use the `FOR_CONTINUATION` kind; the `LEGACY` kind (`VL0`) is not
accepted in a continuation. Each new `FOR_CONTINUATION` version changes how some plans hash, so the same plan
can have a different hash under `VC0` and `VC1`. The mode also selects the plan serialization format, which
today differs only for aggregate index plans.

## What the engine produces and accepts

Both sets are fixed in
[`OptionsUtils`](https://github.com/FoundationDB/fdb-record-layer/blob/main/fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/OptionsUtils.java#L45):

| | Modes | Used for |
|---|---|---|
| **Current mode** | `VC0` | The plan hash and serialized plan of every continuation the engine produces. |
| **Supported modes** | `VC0`, `VC1` | The continuations the engine resumes. Always contains the current mode. |

When a continuation is resumed, the engine first tries the current mode, then each supported mode, and
accepts the continuation if the plan hash matches in one of them
([`PlanValidator`](https://github.com/FoundationDB/fdb-record-layer/blob/main/fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/PlanValidator.java#L72)).
For `EXECUTE CONTINUATION`, the serialized plan is read in the mode recorded in the continuation, which must
be supported. A continuation in a supported mode other than the current one is called **down-level**: it is
resumed, and the next continuation is produced in the current mode.

The metrics `CONTINUATION_ACCEPTED`, `CONTINUATION_DOWN_LEVEL`, and `CONTINUATION_REJECTED` count these
outcomes.

## Why the engine decides

Continuations outlive the engine that produced them: a client can resume one on another server, possibly
running another release. If clients chose the modes, a mixed-version deployment would depend on every client
being configured consistently, and one engine could produce continuations that another rejects. The modes
are a property of the release instead, so whether a continuation can be resumed depends only on the releases
involved.

The connection options `CURRENT_PLAN_HASH_MODE` and `VALID_PLAN_HASH_MODES` used to set the two modes. They
are deprecated and ignored. The JDBC layer still sends them, so older clients and servers that set them keep
working.

## Rolling out a new mode

A release must accept a mode before any release produces it. Moving from `VC0` to `VC1` takes two steps:

1. A release adds `VC1` to the supported modes and keeps producing `VC0`. This is the current state.
2. Once that release is deployed everywhere, a later release makes `VC1` the current mode. Older releases
   still running, or a rollback to one, accept its continuations.

`VC0` stays in the supported modes for as long as `VC0` continuations may still be resumed.

## Source References

- [QueryPlan.java](https://github.com/FoundationDB/fdb-record-layer/blob/main/fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/QueryPlan.java) — produces continuations in the current mode
- [PlanGenerator.java](https://github.com/FoundationDB/fdb-record-layer/blob/main/fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/PlanGenerator.java) — reads the serialized plan of `EXECUTE CONTINUATION`
- [Options.java](https://github.com/FoundationDB/fdb-record-layer/blob/main/fdb-relational-api/src/main/java/com/apple/foundationdb/relational/api/Options.java) — the deprecated plan hash mode options
- [RelationalMetric.java](https://github.com/FoundationDB/fdb-record-layer/blob/main/fdb-relational-core/src/main/java/com/apple/foundationdb/relational/api/metrics/RelationalMetric.java) — continuation metrics
