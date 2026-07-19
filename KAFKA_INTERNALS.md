# Kafka Internals: How the Broker Works, File by File

The two companion docs ([`PRODUCER_CONSUMER_FLOW.md`](PRODUCER_CONSUMER_FLOW.md),
[`KAFKA_APIS.md`](KAFKA_APIS.md)) follow the *clients*. This one goes inside the **server**:
what a broker actually is, the threads it runs, how bytes land on disk, how replication and
leadership work, how the cluster coordinates itself with KRaft, and which file implements each
piece of logic.

```
                                ┌──────────────────────────────────────────────────────────┐
                                │                     Kafka node (JVM)                     │
   clients ── TCP ──►  ┌────────┴────────┐   ┌──────────────┐   ┌───────────────────────┐  │
                       │  SocketServer   │──►│RequestChannel│──►│ KafkaRequestHandlers  │  │
                       │ Acceptor+       │◄──│  (queue)     │◄──│   → KafkaApis.handle()│  │
                       │ Processor pool  │   └──────────────┘   └───────────┬───────────┘  │
                       └────────┬────────┘                                  │              │
                                │            ┌───────────────┐   ┌──────────▼───────────┐  │
                                │            │  Coordinators │◄──│    ReplicaManager    │  │
                                │            │ (group / txn /│   │  Partition / ISR /   │  │
                                │            │  share)       │   │  purgatories         │  │
                                │            └───────────────┘   └──────────┬───────────┘  │
                                │            ┌───────────────┐   ┌──────────▼───────────┐  │
                                │            │ KRaft metadata│   │  Storage engine      │  │
                                │            │ (RaftClient + │   │  UnifiedLog→LocalLog │  │
                                │            │  controller)  │   │  →LogSegment + index │  │
                                │            └───────────────┘   └──────────────────────┘  │
                                └──────────────────────────────────────────────────────────┘
```

---

## 1. Node Anatomy and Startup

**Files:** `core/src/main/scala/kafka/Kafka.scala`,
`core/src/main/scala/kafka/server/{KafkaRaftServer,SharedServer,BrokerServer,ControllerServer}.scala`

`kafka-server-start.sh` runs `Kafka.main()`, which builds a **`KafkaRaftServer`**. A node's
`process.roles` config decides what it runs:

- **`broker`** → a `BrokerServer`: serves client traffic, hosts partition replicas.
- **`controller`** → a `ControllerServer`: participates in the KRaft quorum and (if leader)
  runs the `QuorumController` — the cluster's brain.
- Both roles can run in one JVM (combined mode). `SharedServer.scala` holds what they share:
  the Raft client, the metadata log, and the `MetadataLoader`.

`BrokerServer.startup()` wires the whole machine in dependency order: `LogManager` (recover
logs), `SocketServer` (network), `ReplicaManager`, coordinators, `KafkaApis`, then registers
with the controller (`BrokerLifecycleManager` sends `BrokerRegistration` + periodic
`BrokerHeartbeat`s) and only starts accepting client requests once it has caught up on cluster
metadata and been unfenced by the controller.

---

## 2. The Network Layer: From Socket to Handler Thread

**Files:** `core/src/main/scala/kafka/network/SocketServer.scala`,
`core/src/main/scala/kafka/network/RequestChannel.scala`,
`core/src/main/scala/kafka/server/KafkaRequestHandler.scala`,
`clients/src/main/java/org/apache/kafka/common/network/Selector.java`

Kafka separates **network threads** (byte shuffling) from **I/O threads** (request logic):

1. **`Acceptor`** (one per listener; `SocketServer.scala`, `class Acceptor`) blocks on
   `ServerSocketChannel.accept()` and hands each new connection to a **`Processor`**
   round-robin.
2. **`Processor`s** (`num.network.threads` of them; `class Processor`) each run a non-blocking
   `Selector` loop (the same `Selector.java` used by clients — it handles TLS and SASL
   transparently via `TransportLayer`/`Authenticator`). They read complete requests
   (size-prefixed frames), parse the header (`RequestHeader` → `ApiKeys`), and enqueue a
   `RequestChannel.Request`.
3. **`RequestChannel`** is a bounded queue (`queued.max.requests`) decoupling the two pools —
   this is the broker's main backpressure point.
4. **`KafkaRequestHandler`** threads (`num.io.threads`; `KafkaRequestHandler.scala`) dequeue
   and call **`KafkaApis.handle()`** (`core/.../server/KafkaApis.scala`), a giant
   `match request.header.apiKey` dispatching to one handler method per API.
5. Responses travel back through the channel to the *same* `Processor* that read the request
   (per-connection ordering), which writes them to the socket. Kafka never processes two
   requests from one connection concurrently — this is what makes per-connection request
   ordering (and idempotent-producer sequencing) work.

**Logic worth knowing:** handler threads must never block. Anything that has to wait —
`acks=all` replication, a fetch with no data yet — is parked in a *purgatory* (§5) and the
thread moves on. Quotas (`core/.../server/ClientQuotaManager.scala`) work by *delaying the
response*, keeping the pipeline itself non-blocking.

---

## 3. The Storage Engine: UnifiedLog → LocalLog → LogSegment

**Module:** `storage/` — `storage/src/main/java/org/apache/kafka/storage/internals/log/`
(the log implementation was migrated from Scala `core` to this Java module).
**Manager:** `LogManager` (`core/src/main/scala/kafka/log/LogManager.scala`).

A partition replica on disk is a directory `topic-partition/` containing **segments**:

```
my-topic-0/
  00000000000000000000.log        ← record batches, append-only
  00000000000000000000.index      ← offset → file position (sparse, every index.interval.bytes)
  00000000000000000000.timeindex  ← timestamp → offset (sparse)
  00000000000000368423.log        ← next segment (name = base offset)
  ...
  partition.metadata, leader-epoch-checkpoint, 00000000000003.snapshot (producer state)
```

Class hierarchy and what each file owns:

- **`UnifiedLog.java`** — the partition log as the rest of the broker sees it. Owns the
  *logical* state: **log start offset**, **high watermark**, **producer state** (idempotence
  dedup), **leader epoch cache**, and transactional metadata. "Unified" because it fronts both
  local and (optionally) tiered/remote storage.
- **`LocalLog.java`** — the on-disk segment list and the *recovery point* (last flushed
  offset); pure file mechanics.
- **`LogSegment.java`** — one `.log` file (`FileRecords`) plus its lazily-loaded
  `OffsetIndex`/`TimeIndex`. Appends go to the *active* (last) segment only.

### Append path (leader receiving a produce)

`UnifiedLog.appendAsLeader()` → `append()` (`UnifiedLog.java`):

1. **`analyzeAndValidateRecords()`** — checks CRCs, sizes (`max.message.bytes`), batch
   monotonicity.
2. **`LogValidator`** — validates/assigns timestamps, **assigns offsets** (the leader is the
   only place offsets are ever assigned; followers append with offsets pre-assigned), and
   recompresses if the topic's `compression.type` differs from the producer's.
3. **Producer state check** (`ProducerStateManager.java`) — for idempotent producers, compares
   the batch's (producerId, epoch, sequence) against the last persisted sequence per producer:
   duplicates are answered with the original offset instead of being re-appended; gaps raise
   `OutOfOrderSequenceException`. This is the entire dedup mechanism.
4. **`maybeRoll()`** — starts a new segment if the active one is full (`segment.bytes`), too
   old (`segment.ms`), or its index is full.
5. **`LogSegment.append()`** — writes the batch to the file channel and adds a sparse index
   entry every `index.interval.bytes`.
6. Flush to disk is **not** per-append: durability comes from replication; `flush()` advances
   the recovery point either on config (`flush.messages`) or on segment roll/shutdown.

### Read path (serving a fetch)

`UnifiedLog.read()` → `LocalLog.read()`: binary-search the segment list for the target offset,
use the sparse `OffsetIndex` to find a nearby file position (`translateOffset`), then scan
forward. The returned `FetchDataInfo` wraps a *slice* of `FileRecords` — when the response is
written to the socket, it goes via `FileChannel.transferTo()` (**zero-copy**: bytes go
page-cache → NIC without entering the JVM heap; see `common/record/FileRecords.java`,
`writeTo`). Consumers can only read up to the **high watermark** (or **last stable offset**
for `read_committed`), never raw leader end-of-log.

### Recovery

On unclean shutdown (`.kafka_cleanshutdown` marker absent), `LogManager` replays segments past
the recovery point (`LogLoader.java`), truncating any torn/corrupt tail and rebuilding indexes
and producer state — the log is the source of truth; indexes are always rebuildable.

---

## 4. Replication: Partition, ISR, and the High Watermark

**Files:** `core/src/main/scala/kafka/cluster/Partition.scala`,
`core/src/main/scala/kafka/server/ReplicaManager.scala`,
`core/src/main/scala/kafka/server/{AbstractFetcherThread,ReplicaFetcherThread}.scala`

- **`ReplicaManager`** — per-broker registry of all partitions this broker hosts. Entry point
  for produces (`appendRecords`) and fetches (`fetchMessages`); reacts to metadata changes by
  calling `makeLeader`/`makeFollower` on partitions (`applyDelta`).
- **`Partition`** — per-partition replication state machine: who the leader is, the replica
  set, the **ISR** (in-sync replicas), and the **high watermark (HW)** — the largest offset
  replicated to *all* ISR members. Committed = below HW.

### How a follower stays in sync

Followers replicate by *fetching*, using the same Fetch API as consumers:

1. `ReplicaFetcherManager` runs **`ReplicaFetcherThread`s** (grouped per source broker); each
   loops building fetch requests for its partitions (`AbstractFetcherThread.doWork()`).
2. Responses are appended via `UnifiedLog.appendAsFollower()` (offsets already assigned).
3. Crucially, a follower's fetch request *tells the leader how far the follower has gotten*
   (its log end offset). On the leader, `Partition.updateFollowerFetchState()` records it and
   calls **`maybeIncrementLeaderHW()`** — the HW advances to the minimum log end offset across
   the ISR. This is what completes waiting `acks=all` produces (§5).
4. A follower that stops keeping up (`replica.lag.time.max.ms` behind) is removed from the ISR:
   the leader shrinks the ISR by sending **`AlterPartition`** to the controller (the
   controller, not the leader, is the authority on ISR; `AlterPartitionManager.scala`).
   Followers that catch back up are added back the same way.

### Leader epochs and truncation

Every leadership change increments the **leader epoch**, stamped into every batch and tracked
in `LeaderEpochFileCache` (`storage/.../epoch/`). When a follower starts fetching from a new
leader it first asks "what offset does my last epoch end at?" (`OffsetForLeaderEpoch`) and
truncates any divergent suffix — this, not timestamps or blind truncation to HW, is how Kafka
resolves divergent histories after failover (KIP-101).

Leader election itself happens on the **controller** (§6): normally the first live ISR member
is chosen (`PartitionChangeBuilder.java` in `metadata/`); electing a non-ISR replica
(`unclean.leader.election.enable`) trades durability for availability.

---

## 5. Purgatories: How the Broker Waits Without Blocking

**Files:** `server-common/src/main/java/org/apache/kafka/server/purgatory/{DelayedOperation,DelayedOperationPurgatory}.java`,
`core/src/main/scala/kafka/server/DelayedFetch.scala`, `DelayedProduce` (`server/` module),
timer: `server-common/.../util/timer/{Timer,TimingWheel}.java`

A **`DelayedOperation`** is a parked request with a completion condition and a timeout:

- **`DelayedProduce`** — an `acks=all` produce waits until HW ≥ its last offset (checked on
  every `maybeIncrementLeaderHW`), else fails at `request.timeout.ms`.
- **`DelayedFetch`** — a fetch waits until ≥ `fetch.min.bytes` are available, else returns
  empty at `fetch.max.wait.ms`.
- Same pattern for delayed joins (group rebalances), delayed remote fetches, etc.

The purgatory keeps a **watchers list per key** (e.g. per topic-partition): events that might
satisfy an operation (a follower fetch advancing HW, a new append) call
`purgatory.checkAndComplete(key)`, which re-tests only the operations watching that key.
Timeouts ride on a **hierarchical timing wheel** (`TimingWheel.java`) — O(1)
insert/expire for millions of pending operations, instead of a heap-based timer.

---

## 6. KRaft: Metadata, Consensus, and the Controller

**Modules:** `raft/` (consensus), `metadata/` (controller + image), plus
`core/.../server/ControllerServer.scala`, `ControllerApis.scala`

Cluster metadata (topics, partitions, ISRs, configs, ACLs, broker registrations, features) is
itself **an event-sourced Kafka log**: the single-partition `__cluster_metadata` topic,
replicated not by ISR rules but by **Raft consensus**.

### The Raft layer

**`KafkaRaftClient.java`** (`raft/`) implements leader election and log replication among the
quorum voters (`controller.quorum.voters`/dynamic voters): vote requests, epochs,
`BeginQuorumEpoch`/`EndQuorumEpoch`, follower fetching of the metadata log (reusing Fetch
semantics), and snapshots (`FetchSnapshot`) so new/lagging observers don't replay from offset
zero. State machines per role live in `{Leader,Candidate,Follower,Voted}State.java`.

### The controller

**`QuorumController.java`** (`metadata/`) runs on the Raft *leader*. Its design is the key
logic: **a single-threaded event queue** (`KafkaEventQueue`) processes every mutation, so there
are no locks and no races. Each write event:

```
request (e.g. CreateTopics, BrokerHeartbeat, AlterPartition)
  → appendWriteEvent(): run handler on the controller thread
      → a ControlManager computes: (result, list of metadata records)
        ReplicationControlManager  — topics/partitions/ISR/leader election
        ClusterControlManager      — broker registration/fencing
        ConfigurationControlManager, AclControlManager, ...
  → records are appended to the Raft log
  → the response future completes ONLY when Raft commits those records
    (in-memory state uses timeline snapshots — SnapshotRegistry — so uncommitted
     state can be rolled back if leadership is lost)
```

### How brokers learn about metadata

Brokers are Raft *observers*: they continuously fetch `__cluster_metadata`, and
**`MetadataLoader`** (`metadata/.../loader/`) folds committed records into a **`MetadataImage`**
— an immutable snapshot of all cluster metadata — publishing **`MetadataDelta`**s to listeners.
**`BrokerMetadataPublisher.scala`** (`core/.../server/metadata/`) applies each delta:
`ReplicaManager.applyDelta()` starts/stops replicas and triggers `makeLeader`/`makeFollower`,
config changes are applied dynamically, and coordinators are notified of partition moves.
There are no controller→broker RPCs pushing state (the old ZooKeeper-era
`LeaderAndIsr`/`UpdateMetadata` requests are gone) — **metadata propagation is just log
replication**, which is why it scales to millions of partitions.

Requests that mutate metadata but arrive at a broker (e.g. `CreateTopics`) are forwarded to
the active controller by `ForwardingManager.scala` wrapped in an `Envelope` request.

---

## 7. Coordinators: Groups, Transactions, Shares

### The shared runtime

**Module:** `coordinator-common/` — `CoordinatorRuntime.java` and friends.

All coordinators follow one pattern (mirroring the controller's): state is **event-sourced
into an internal compacted topic**, partitioned so work shards across brokers. A
`CoordinatorShard` per owned partition processes events on single-threaded queues, writes
records to its partition, and completes responses when they're replicated. Which broker
coordinates group *G* = whoever leads partition `hash(G) % numPartitions` of the internal
topic — that's what `FindCoordinator` answers, and coordinator failover is *just partition
leader failover* plus replaying the partition (`CoordinatorLoaderImpl`).

### Group coordinator

**Module:** `group-coordinator/`; topic: `__consumer_offsets`.

- **`GroupCoordinatorService.java`** — API surface (handles `ConsumerGroupHeartbeat`,
  `JoinGroup`/`SyncGroup` (classic), `OffsetCommit`, `OffsetFetch`...), routes to shards.
- **`GroupMetadataManager.java`** — the actual group logic: membership, epochs, and for the
  KIP-848 protocol the **server-side assignment reconciliation loop** — target assignments are
  computed on the broker (`modern/consumer/`, assignors in `api/assignor/`) and delivered
  incrementally through heartbeat responses, partition-by-partition, instead of the classic
  world-stop JoinGroup/SyncGroup barrier.
- Committed offsets are records in `__consumer_offsets` keyed by (group, topic, partition) —
  compaction keeps the latest.

### Transaction coordinator

**Module:** `transaction-coordinator/` + `core/.../coordinator/transaction/`;
topic: `__transaction_state`.

Tracks each transactional producer's (producerId, epoch, state, partition set). Flow:
`InitProducerId` (fences prior instances by bumping the epoch) → `AddPartitionsToTxn` →
producer writes data → `EndTxn`: the coordinator writes `PREPARE_COMMIT` to its log, then
writes **control records** (commit/abort markers) into every data partition
(`WriteTxnMarkers`), then `COMPLETE_COMMIT`. Consumers in `read_committed` use those markers
(plus the aborted-transaction index kept per segment, `.txnindex`) to filter aborted data;
the **last stable offset** caps their reads.

### Share coordinator

**Modules:** `share-coordinator/`, `core/src/main/java/kafka/server/share/`;
topic: `__share_group_state`. `SharePartitionManager` keeps per-record in-flight/acquired/
acknowledged state and delivery counts for share groups (queues, KIP-932), persisting
checkpoints through the coordinator runtime.

---

## 8. Background Work: Cleaning, Retention, Tiering

**Files:** `storage/.../internals/log/{LogCleaner,LogCleanerManager,Cleaner}.java`,
`LogManager.scala`, `storage/` remote: `storage/src/main/java/org/apache/kafka/server/log/remote/`

- **Retention** (`cleanup.policy=delete`): `LogManager` schedules `UnifiedLog.deleteOldSegments()`
  — whole segments are deleted when past `retention.ms`/`retention.bytes` (never individual
  records; deletion advances the log start offset).
- **Compaction** (`cleanup.policy=compact`): `LogCleaner` threads pick the dirtiest log
  (`LogCleanerManager.grabFilthiestCompactedLog`), build an **offset map** of key → latest
  offset over the dirty section (`SkimpyOffsetMap`), then rewrite older segments keeping only
  each key's latest value (tombstones — null values — are kept for
  `delete.retention.ms` then dropped). This is what makes `__consumer_offsets` and changelog
  topics act as key-value snapshots.
- **Tiered storage** (KIP-405): `RemoteLogManager` copies closed segments to object storage
  via a pluggable `RemoteStorageManager`, letting local retention stay short;
  `UnifiedLog.read()` falls through to remote fetches (via `DelayedRemoteFetch`) for old
  offsets.

---

## 9. Life of a Produce Request, End to End (tying it together)

1. `Processor` reads the frame, parses header → `RequestChannel` → handler thread →
   `KafkaApis.handleProduceRequest()` (authorization via `Authorizer`, validation).
2. `ReplicaManager.appendRecords()` → `Partition.appendRecordsToLeader()` — verifies this
   broker is leader and (for acks=all) ISR ≥ `min.insync.replicas` — →
   `UnifiedLog.appendAsLeader()`: validate → assign offsets → dedup check → maybe roll →
   segment append (§3).
3. `acks=all`: a `DelayedProduce` parks in the produce purgatory keyed by partition (§5).
4. Followers' `ReplicaFetcherThread`s fetch the new data; each follower fetch updates its
   state on the leader → `maybeIncrementLeaderHW()` (§4).
5. HW reaches the batch's last offset → purgatory `checkAndComplete()` fires → response
   flows back through `RequestChannel` → `Processor` → socket.
6. The data is now *committed*: fetchable by consumers, and survives any failover that
   elects an ISR member.

## Key Source Index

| Subsystem | Where the logic lives |
| --- | --- |
| Startup / roles | `core/.../server/{KafkaRaftServer,SharedServer,BrokerServer,ControllerServer}.scala` |
| Network | `core/.../network/{SocketServer,RequestChannel}.scala`, `clients/.../common/network/Selector.java` |
| Request dispatch | `core/.../server/{KafkaRequestHandler,KafkaApis,ControllerApis}.scala` |
| Log storage | `storage/.../internals/log/{UnifiedLog,LocalLog,LogSegment,LogLoader,ProducerStateManager}.java` |
| Log housekeeping | `storage/.../internals/log/{LogCleaner,LogCleanerManager}.java`, `core/.../log/LogManager.scala` |
| Replication | `core/.../cluster/Partition.scala`, `core/.../server/{ReplicaManager,ReplicaFetcherThread,AbstractFetcherThread,AlterPartitionManager}.scala` |
| Purgatory / timers | `server-common/.../server/purgatory/`, `server-common/.../server/util/timer/` |
| Raft consensus | `raft/.../raft/KafkaRaftClient.java` + role `*State.java` |
| Controller | `metadata/.../controller/{QuorumController,ReplicationControlManager,ClusterControlManager}.java` |
| Metadata propagation | `metadata/.../image/` (`MetadataImage`/`MetadataDelta`), `metadata/.../loader/MetadataLoader.java`, `core/.../server/metadata/BrokerMetadataPublisher.scala` |
| Coordinator runtime | `coordinator-common/.../common/runtime/CoordinatorRuntime.java` |
| Group coordinator | `group-coordinator/.../group/{GroupCoordinatorService,GroupMetadataManager}.java` |
| Transactions | `transaction-coordinator/`, `core/.../coordinator/transaction/` |
| Share groups | `share-coordinator/`, `core/src/main/java/kafka/server/share/` |
| Tiered storage | `storage/.../server/log/remote/` |
