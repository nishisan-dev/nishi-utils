# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Test Commands

```bash
# Build without tests
mvn clean install -DskipTests

# Unit tests (baseline)
mvn test

# Single test class / method
mvn test -Dtest=NQueueTest
mvn test -Dtest=NQueueTest#testMethodName

# Module-specific build
mvn -pl nishi-utils-core clean install

# ngrrd cluster module: unit tests (default, no in-process cluster)
mvn -pl nishi-utils-ngrrd-cluster verify

# ngrrd cluster module: in-process cluster tests (*ClusterTest, timing-sensitive)
mvn -pl nishi-utils-ngrrd-cluster verify -Pngrrd-cluster

# Resilience tests (in-process cluster simulation)
mvn test -Presilience -Dsurefire.rerunFailingTestsCount=1

# Docker resilience tests (requires Testcontainers)
mvn verify -Pdocker-resilience

# ngrrd cluster module: writer-epoch register model check + simulation (CPU-heavy)
mvn -pl nishi-utils-ngrrd-cluster test -Pwriter-epoch-model -Djacoco.skip=true -DwriterEpoch.sim.seeds=2000

# Soak test (long-running)
mvn test -Psoak -Dngrid.soak.durationMinutes=720

# Javadoc validation
mvn verify -Pvalidate-javadoc

# Coverage report (JaCoCo) — excludes ngrid packages
mvn verify -pl nishi-utils-core

# Security scan (OWASP Dependency Check)
mvn verify -Psecurity-scan -DskipTests
```

**Toolchain note:** POMs and Dockerfile target Java 21 (`maven.compiler.release=21`), matching the README and the GitHub Actions workflows. The artifact runs on JDK 21+ and remains buildable on newer JDKs. If you see compilation errors, check Java version first.

## Repository Structure

Multi-module Maven monorepo:
- **nishi-utils-core** — the library (production code + tests). Only this module is published.
- **nishi-utils-oss** — independent module implementing the **ngrrd** time-series format (RRD-like, YAML-defined, with local-disk and S3-compatible storage backends). Published separately. See `doc/oss/ngrrd.md`. IT profile: `mvn verify -Pngrrd-integration` (LocalStack via Testcontainers).
- **nishi-utils-ngrrd-cluster** — distributed storage cluster for the ngrrd format (`dev.nishisan.utils.oss.cluster`), built on top of NGrid (`nishi-utils-core`) and ngrrd (`nishi-utils-oss`); neither of those depends on it. Published separately. See `doc/oss/ngrrd-cluster.md`. Cluster profile: `mvn -pl nishi-utils-ngrrd-cluster verify -Pngrrd-cluster` (in-process `*ClusterTest`, timing-sensitive).
- **ngrid-test** — support module for Docker-based integration tests and manual scenarios. Not a release artifact.

## Architecture Overview

**nishi-utils-oss** lives at `dev.nishisan.utils.oss` and implements the
ngrrd format (separate publishable artifact). It is independent of `core`
and brings its own engine (CounterDeriver, RraConsolidator, BestFitSelector),
binary block codec, storage backends, writer/reader pipeline, manifest and
metrics. Public façade: `dev.nishisan.utils.oss.Ngrrd`.

Four main components in `dev.nishisan.utils` (the `core` module):

1. **NMap** (`map/`) — Thread-safe persistent map with WAL+snapshot and pluggable offload strategies (in-memory, disk, hybrid LRU). Standalone, no cluster dependency.

2. **NQueue** (`queue/`) — File-backed persistent FIFO queue with automatic compaction and in-memory staging (`MemoryStager`) for burst absorption. Standalone.

3. **NGrid** (`ngrid/`) — Distributed TCP cluster providing `DistributedQueue` and `DistributedMap`. Leader-based writes with asynchronous replication (`RELAY_STREAM`). Uses NQueue/NMap as local backends.

4. **Stats** (`stats/`) — Simple metrics utilities (counters, averages, gauges) via `StatsUtils`. Used by other components for observability.

### NGrid Internal Architecture

`NGridNode` is the central integration point wiring together:
- **Transport** (`cluster/transport/`) — TCP with handshake, gossip, RTT-based proxy routing
- **ClusterCoordinator** (`cluster/coordination/`) — Membership, leader election, heartbeats
- **ReplicationManager** (`replication/`) — Leader op-log replication with sequence tracking; followers pull the stream asynchronously
- **QueueClusterService** / **MapClusterService** (`queue/`, `map/`) — Per-structure distributed backends
- **Codec** (`cluster/transport/codec/`) — `CompositeMessageCodec` dispatches between binary frames (HEARTBEAT/PING) and Jackson JSON. First byte determines path (`0x01`/`0x02` = binary, `0x00` = JSON with marker, `0x7B` = legacy JSON).

**Write flow:** Client → any node → forwarded to leader via `CLIENT_REQUEST` → leader applies the write to its durable op-log and returns the result → followers replicate asynchronously by pulling the stream (`RELAY_STREAM_FETCH`). In `RELAY_STREAM` (the only ingest mode since 5.0.0) the effective quorum is 1: a confirmed write can be lost if the leader crashes abruptly before any follower receives it, and a new leader may take over behind. `quorum`/`strictConsistency` do not change write confirmation.

**Facade:** `NGrid.local(n)` for in-memory test clusters, `NGrid.node(host, port)` for production. Prefer facade over raw `NGridConfig.Builder` in new code/tests.

### Key Design Patterns

- Multi-tenant by name: commands include qualifier (`queue.offer:{queue}`, `map.put:{map}`)
- Consumer-first: prefer `DistributedQueue.openConsumer(groupId, consumerId)` over legacy `poll()`
- `TypedQueue<T>` descriptors for compile-time type-safe queue access
- YAML config with `${VAR}` / `${VAR:default}` interpolation and autodiscovery
- `DeploymentProfile` (DEV/STAGING/PRODUCTION) — PRODUCTION enforces guardrails

## Testing Conventions

- Standard unit tests run with `mvn test`. Resilience profile (`-Presilience`) includes in-process cluster tests.
- In-process cluster tests in core use `*Test.java` naming (not `*IT.java`). Docker tests in `ngrid-test` use `*IT.java` with Failsafe.
- Use `ClusterTestUtils.awaitClusterConsensus(...)` to stabilize cluster state in tests.
- Docker tests depend on log markers (`CURRENT_LEADER_STATUS`, `ACTIVE_MEMBERS_COUNT`, `REACHABLE_NODES_COUNT`) emitted by `ngrid-test/.../Main.java` — don't rename these without updating `NGridNodeContainer`/`NGridMapNodeContainer`.
- **NGrid core (8.16.0):** `NGRID_LEADER_MISSING_TOPIC topic= leader= local= action=hold|keep-local reason=` (SEVERE, at most once per 10 s per topic and leader) — a follower that holds a topic refused a label-0 snapshot (`reason=` the bootstrap reason, or `sync`) or held against a leader whose frontier for it is 0 (`reason=needSnapshot`; or `reason=idleLeader`, logged once in WARNING when the mark is created, for an empty batch with hwm 0 from a leader that advertises the frontier vector: the leader does not serve the topic or serves it empty); `action=hold-diverged leaderHwm=` when that leader later produces in the topic (nothing of it is ingested nor installed). `NGRID_HANDBACK_BLOCKED leader= topics= reason=leader-missing-topic` (SEVERE, at most once per minute per leader) — the handback candidate aborts when the incumbent's GRANT freezes at 0 (or serves at label 0) a topic it holds, and does not ask that leader again (stream holds alone never block the handback). I-R8a: a node never replaces a topic it holds by a label-0 snapshot, unless the operator explicitly authorized it for that topic and that leader with `acceptLeaderLineage(topic, expectedLeader, expectedLocalPosition, requestedBy)` (`ReplicationManager`/`NGridNode`, single use, revoked when another leader is adopted; refused with `AMBIGUOUS_HOLD` when the hold comes only from idle batches with frontier 0, which a leader that does not serve the topic also answers; while pending the topic shows as `ACCEPT_PENDING`; a topic armed to bootstrap for any reason that is stalled — armed for longer than G and no install progress in the last G, G = `SYNC_STUCK_TIMEOUT_MS` (15 s), progress = a snapshot chunk beyond the highest received since the arming — shows as `BOOTSTRAP_PENDING` with `bootstrapReason` and counts as held, e.g. a queue whose authorization was revoked after its reset), audited by `NGRID_TOPIC_LINEAGE_ACCEPTED topic= leader= localDiscarded= leaderHwm= requestedBy=` and `NGRID_TOPIC_LINEAGE_INSTALLED topic= leader= label= requestedBy=` (SEVERE), and `NGRID_TOPIC_LINEAGE_REVOKED` (WARNING). Held topics are exposed by `getTopicHoldStatuses()`/`isHandbackBlocked()`, by `NGridOperationalSnapshot` (`topicsHeldAgainstLeader`, `topicsHoldDiverged`, `handbackBlocked`), by the alerts `TOPIC_HOLD_DIVERGED`/`HANDBACK_BLOCKED` (CRITICAL) and `TOPIC_HELD_AGAINST_LEADER` (WARNING), and by the gauges `ngrid.replication.topics_hold_diverged`, `ngrid.replication.topics_held_against_leader` and `ngrid.replication.handback_blocked`. Covered by `LabelZeroInstallGuardTest`, `EmptyLeaderHoldTest`, `EmptyLeaderHoldBlipTest`, `HandbackEmptyIncumbentTest`, `TopicLineageAcceptTest` and `IncidentReplayC1Test` (`replication/`). (8.16.0) `NGRID_VT_STALL node= delayMs= thresholdMs= ongoing= suppressed=` (WARN, at most once per 10 s): the virtual-thread scheduler probe (`VirtualThreadStallProbe`, `NGridConfig.virtualThreadStallProbeInterval`/`virtualThreadStallThreshold`, default 1 s each) saw a virtual thread start late; diagnose on JDK 21 (see `doc/ngrid/guia-utilizacao.md`).
- **ngrrd cluster (`nishi-utils-ngrrd-cluster`):** `*ClusterTest` classes spin up multiple real `NGridNode`s in-process (handshake, gossip, real election) and are excluded from the default `mvn test`/`mvn verify` of that module — only the `ngrrd-cluster` profile runs them (same spirit as `-Presilience` for core). Not run by `pr-validation.yml`. Log markers: `NGRRD_STORAGE_NODE_STARTED` (node ready), `NGRRD_NODE_STATUS` (periodic per-node metrics), `NGRRD_REBALANCE`/`NGRRD_REBALANCE_MOVE`/`NGRRD_NODE_DRAINED`, `NGRRD_RECONCILE`/`NGRRD_RECONCILE_ORPHAN_DELETED`/`RECONCILE_UNPLACED`, and (8.15.0) `NGRRD_VOLUME_FILL` (volume fill band change over declared capacity), `NGRRD_DELETE_PENDING` (stuck series deletion), `NGRRD_WRITER_ABANDONED` (writer closed with a stuck force), `NGRRD_CHECKPOINT_FORCE_POOL` (force pool shutdown with `dropped=`), and (8.16.0) `NGRRD_DELETE_PARTICIPANT_ABSENT` (participant without the deleted generation skipped) and `NGRRD_DELETE_STUCK` (deletion stopped by a generation conflict); `NGRRD_NODE_STATUS` also carries `fillDeclared=`, `lcQwP99=` and `lcForceP99=` and (8.16.0) the NGrid topic-hold gauges `ngridHeld=`, `ngridHoldDiverged=`, `ngridHandbackBlocked=`, `ngridAcceptPending=` and `ngridBootstrapPending=` (same values as `lifecycleMetrics` `ngrid.topicsHeldAgainstLeader`/`ngrid.topicsHoldDiverged`/`ngrid.handbackBlocked`/`ngrid.topicsAcceptPending`/`ngrid.topicsBootstrapPending`, the last one counting topics whose bootstrap is stalled for more than 15 s; the first three counted exactly as core `NGridNode.holdCounts`, locked by `NgridLineagePortTest`). (8.16.0) `NGRRD_NGRID_LINEAGE nodeId= topic= expectedLeader= expectedLocal= result= requestedBy= source=` (WARNING, on the target node) for each confirmed `ngrid-accept-leader-lineage` (admin CLI → leader → node, `ngrrd.admin.ngridLineage`, capability `ngrid.lineage`); covered end to end by `NgridLineageAcceptClusterTest`. (8.16.0) Writer-epoch register (T14, voter configuration in the register itself): `NGRRD_WRITER_EPOCH_INIT`/`NGRRD_WRITER_EPOCH_INIT_FAILED` (`etapa=cerca|accept`)/`NGRRD_WRITER_EPOCH_INIT_FLOOR_ONLY`, `NGRRD_WRITER_EPOCH_CONFIG` (slot decided), `NGRRD_WRITER_EPOCH_ADMITTED`, `NGRRD_WRITER_EPOCH_ADMIT_FENCED` (admitted node fenced by another init before the SYNC; `acao=` carries the exact exit), `NGRRD_WRITER_EPOCH_FORGET_ASSUMED_UNINITIALIZED` (WARN: `forget-node --assume-uninitialized` used; metric `writerEpoch.forgetAssumedUninitialized`), `NGRRD_WRITER_EPOCH_MEMBER_REINCARNATED` (`acao="writer-epoch-admit X"`), `NGRRD_WRITER_EPOCH_FOREIGN`, `NGRRD_WRITER_EPOCH_LINEAGE_TIE` (SEVERE), `NGRRD_WRITER_EPOCH_RESET`/`NGRRD_WRITER_EPOCH_RESET_DONE`, `NGRRD_WRITER_EPOCH_ACQUIRE`/`NGRRD_WRITER_EPOCH_ACQUIRED` (FINE only), and on the node file `NGRRD_WRITER_EPOCH_STATE_CORRUPT`/`NGRRD_WRITER_EPOCH_STATE_MIGRATED`/`NGRRD_WRITER_EPOCH_STATE_WRITE_FAILED`. (8.16.0) Writer fencing (T7), on the client: `NGRRD_WRITER_UNFENCED nó= série= epoch= via=OPEN|WRITE_BATCH|REDIRECT requireFencing= suprimidos=` (WARN, at most once per node every 60 s: the owner did not confirm the writer fence; gauge `writerEpoch.unfencedSeries`; with `client.requireFencing` the route becomes terminal with `UNSUPPORTED_BY_NODE`). (8.16.0) Persisted definitions and node-side reopen: `NGRRD_DEFINITION_STORE_OPENED`, `NGRRD_DEFINITIONS_FULL`/`NGRRD_DEFINITIONS_FULL_CLEARED` (gauge `definitions.full`), `NGRRD_DEFINITION_TOO_LARGE`, `NGRRD_DEFINITION_BIND_FAILED` (at most once per 10 min; `definitions.bindFailed.*`), `NGRRD_DEFINITION_CORRUPT`, `NGRRD_DEFINITION_READ_FAILED`, `NGRRD_DEFINITION_DURABILITY_UNKNOWN`, `NGRRD_DEFINITION_GC`/`NGRRD_DEFINITION_GC_FAILED`/`NGRRD_DEFINITION_GC_STOP_TIMEOUT`, `NGRRD_BINDING_COMMIT_FAILED`/`NGRRD_BINDING_COMMITTER_STOP_TIMEOUT` and `NGRRD_REOPEN_OWNER_UNCONFIRMED` (FINE; `reopen.ownerRefused`). (8.16.0) Leader: `NGRRD_NODES_CATCHUP_PENDING` (WARN at most once per minute: drain/activate/maintenance/status report refused while a new leader catches up `ngrrd.nodes`; with `criacao=parada` when the leader map has been empty for more than 15 s and series creation is stopped cluster-wide, checked every `statusReportInterval`, and one INFO `fim=mapa-preenchido|em-dia|nao-lider` when it ends) and `NGRRD_MAINTENANCE_LOST` (WARN). (8.16.0) Client maintenance and spill: `NGRRD_CLIENT_NODE_MAINTENANCE`/`NGRRD_CLIENT_NODE_MAINTENANCE_END` (INFO), `NGRRD_CLIENT_SPILL_FULL` and `NGRRD_CLIENT_SPILL_UNDERSIZED` (WARN), `NGRRD_CLIENT_SPILL_FAILURE`, `NGRRD_CLIENT_SPILL_LOST`, `NGRRD_CLIENT_SPILL_RESERVE_VIOLATION` and `NGRRD_CLIENT_SPILL_ORDER_VIOLATION` (SEVERE; the last two indicate a defect). (8.16.0) Migration custody ("ceded" mark, track A): `NGRRD_CUSTODY_CEDED` (mark written at the cutover), `NGRRD_CUSTODY_FENCED` (destination fenced a migration), `NGRRD_CUSTODY_RELEASED` (mark released by the resolver, or SEVERE with `origem=admin`), `NGRRD_CUSTODY_AMBIGUOUS` (`motivo=imageChanged|destinationEpochChanged|destinationSeqChanged|holderWithoutObject...`), `NGRRD_CUSTODY_STUCK` (mark with `ACTIVE(self)` for more than 60 s), `NGRRD_CUSTODY_UNRESOLVED`, `NGRRD_CUSTODY_INVALIDATED` (`motivo=foreignWriter|journalWithoutStamps|fenceStoreLost|fenceStoreMismatch`), `NGRRD_CUSTODY_REFLIP` (leader moved the placement along the tag chain), `NGRRD_CUSTODY_COPY_DELETED`/`NGRRD_CUSTODY_COPY_KEPT` (abort cleanup on the destination), `NGRRD_CUSTODY_COPY_RETAINED` (marked copy kept by the local reconciler without delivery proof at the strong owner, WARN on entry with `motivo=`; gauge `custody.retainedMarkedCopies`)/`NGRRD_CUSTODY_COPY_RETAINED_STALE` (marked copies retained for more than 1 h, rate-limited WARN every 10 min per node; exit is `custody <node> --release <series>` before any `reconcile --adopt`/`--purge-orphans`), `NGRRD_CUSTODY_FENCE_LIMIT`/`NGRRD_CUSTODY_FENCE_REFUSED`/`NGRRD_CUSTODY_FENCE_STORE_FAILED`/`NGRRD_CUSTODY_FENCES_COLLECTED`, `NGRRD_CUSTODY_GENERATION_MISMATCH`, `NGRRD_CUSTODY_QUEUE_FULL`/`NGRRD_CUSTODY_RECONCILE_DROPPED`, `NGRRD_FINISH_IDENTITY_MISMATCH` (late FINISH ignored), `NGRRD_MIGRATION_BACKOFF` (key blocked by custody, 1 min to 1 h), `NGRRD_DRAIN_BLOCKED_CUSTODY`, `NGRRD_MIGRATE_COMMIT_RESTORED`/`NGRRD_MIGRATE_COMMIT_RESTORE_FAILED`/`NGRRD_MIGRATE_COMMIT_KEPT` (Q1: the previous image is restored only when the commit-in record is certainly not durable; otherwise the image of X is kept and the journal decides on restart) and `NGRRD_SERIES_KEY_SLASH` (Q2, detection only; metric `seriesKey.slashEdge`). Custody metrics are `custody.*` and `drain.blockedByCustody` in the node lifecycle metrics. The exhaustive bounded model check and the deterministic simulation of the register (`WriterEpochModelCheckTest`, `WriterEpochSimulationTest`) are excluded from the default run and only run with `-Pwriter-epoch-model` (CPU-heavy: run them on a remote host, never on a workstation).
- For new tests with the facade, prefer `NGrid.local(n)` over manual `NGridConfig.Builder` setup.
- Register distributed maps on participating nodes before traffic to avoid handler-missing errors (see `UnknownMapRequestHandler`).
- Surefire runs with `forkCount=1`, `reuseForks=false`.

## Project Language

Documentation (`doc/`, README, AGENTS.md) is written in Brazilian Portuguese (pt-BR). Code, APIs, and variable names are in English.

## License

GNU GPL v3 (or later).
