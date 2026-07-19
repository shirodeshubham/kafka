# Kafka APIs: What They Are, Why They Matter, and How the Code Flows

Kafka exposes its functionality at two levels, and both live in this repository:

1. **Client APIs** — the five (plus one emerging) public programming interfaces applications
   use: **Producer, Consumer, Share Consumer, Admin, Streams, and Connect**.
2. **The wire protocol** — the ~93 binary request/response types (`ApiKeys`) that every client
   ultimately speaks to brokers over TCP. All client APIs are built on top of it.

This document covers each client API — its significance, entry points, and code flow — and then
the protocol layer and the broker-side request pipeline underneath them all.

For a deep dive into the produce/consume paths specifically, see
[`PRODUCER_CONSUMER_FLOW.md`](PRODUCER_CONSUMER_FLOW.md).

```
        Applications
 ┌──────────┬──────────┬───────────────┬─────────┬──────────┬──────────┐
 │ Producer │ Consumer │ ShareConsumer │  Admin  │ Streams  │ Connect  │   client APIs
 └────┬─────┴────┬─────┴───────┬───────┴────┬────┴────┬─────┴────┬─────┘
      │          │             │            │    (uses producer/consumer/admin internally)
      └──────────┴─────────────┴────────────┴─────────┴──────────┘
                          NetworkClient + wire protocol (ApiKeys)
                                        │ TCP
                          ┌─────────────▼─────────────┐
                          │ Broker: SocketServer →    │
                          │ RequestChannel → KafkaApis│
                          └───────────────────────────┘
```

---

## 1. Producer API

**Package:** `org.apache.kafka.clients.producer` —
`clients/src/main/java/org/apache/kafka/clients/producer/`

**Significance.** The write path of Kafka. Every byte that enters a Kafka cluster — from
application events to Streams outputs to Connect source records — goes through this API. It
provides asynchronous, batched, compressed, optionally idempotent and transactional writes with
ordering guarantees per key.

**Key interfaces/classes:** `Producer` (interface), `KafkaProducer` (implementation),
`ProducerRecord`, `RecordMetadata`, `Callback`, `Partitioner`, `ProducerInterceptor`.

**Code flow** (detailed walkthrough in `PRODUCER_CONSUMER_FLOW.md`):

```
send(record)                                        [application thread]
  → ProducerInterceptor.onSend()
  → waitOnMetadata()                                 (ProducerMetadata)
  → serialize key/value                              (Serializer)
  → partition()                                      (BuiltInPartitioner / custom)
  → RecordAccumulator.append()                       (per-partition batches)
  ← Future<RecordMetadata>

Sender.run() → runOnce() → sendProducerData()       [sender I/O thread]
  → accumulator.ready() / drain() per broker
  → sendProduceRequests() → NetworkClient            ── ProduceRequest ──► broker
  → handleProduceResponse() → complete futures/callbacks, or retry
```

Transactions add a `TransactionManager`
(`clients/.../producer/internals/TransactionManager.java`): `initTransactions()` obtains a
producer ID (`InitProducerId` request), `beginTransaction()`/`commitTransaction()` talk to the
**transaction coordinator** (broker-side, `transaction-coordinator/` module) via
`AddPartitionsToTxn`/`EndTxn`, enabling exactly-once writes across partitions.

---

## 2. Consumer API

**Package:** `org.apache.kafka.clients.consumer` —
`clients/src/main/java/org/apache/kafka/clients/consumer/`

**Significance.** The read path. Provides group-based, partition-parallel consumption with
automatic load balancing (rebalancing), durable progress tracking (committed offsets), and
configurable delivery semantics (at-least-once / at-most-once / exactly-once when paired with
transactions). Each partition is owned by exactly one member of a group, which preserves
per-partition ordering.

**Key interfaces/classes:** `Consumer` (interface), `KafkaConsumer` (facade),
`ConsumerRecord(s)`, `ConsumerRebalanceListener`, `ConsumerPartitionAssignor`,
`OffsetAndMetadata`.

**Code flow** (detailed walkthrough in `PRODUCER_CONSUMER_FLOW.md`):

```
KafkaConsumer.poll()
  → delegates to AsyncKafkaConsumer (group.protocol=consumer, default)
    or ClassicKafkaConsumer (group.protocol=classic)
  background: ConsumerHeartbeatRequestManager ⇄ group coordinator (membership/assignment)
              OffsetsRequestManager (positions), FetchRequestManager (FetchRequests)
  → FetchBuffer → FetchCollector.collectFetch()      (decompress, deserialize, advance position)
  ← ConsumerRecords
commitSync()/auto-commit → CommitRequestManager → OffsetCommit → __consumer_offsets
```

---

## 3. Share Consumer API (Queues for Kafka, KIP-932)

**Entry point:** `KafkaShareConsumer` —
`clients/src/main/java/org/apache/kafka/clients/consumer/KafkaShareConsumer.java`, implemented
by `internals/ShareConsumerImpl.java`.

**Significance.** The newest client API: turns Kafka topics into **shared work queues**. Unlike
consumer groups, a *share group* lets many consumers read the *same* partitions cooperatively;
records are dispensed individually, acknowledged individually (`accept`/`release`/`reject`),
redelivered on failure, and tracked per-record rather than by a single offset. This trades
ordering for queue-like semantics and unlimited consumer scaling.

**Code flow:**

```
KafkaShareConsumer.subscribe() / poll()
  → ShareConsumerImpl (background ConsumerNetworkThread, like AsyncKafkaConsumer)
  → ShareConsumerMembershipManager ⇄ share coordinator   (ShareGroupHeartbeat)
  → ShareFetchRequestManager                             ── ShareFetch ──► broker
  → records delivered with delivery counts; acknowledge()/commitSync()
                                                         ── ShareAcknowledge ──► broker
```

Broker-side state (in-flight records, delivery counts) is managed by `SharePartitionManager`
(`core/src/main/java/kafka/server/share/`) and persisted via the `share-coordinator/` module.

---

## 4. Admin API

**Package:** `org.apache.kafka.clients.admin` —
`clients/src/main/java/org/apache/kafka/clients/admin/`

**Significance.** The management plane. Everything an operator or tool does to a cluster —
creating/deleting topics, altering configs, managing ACLs, quotas, partition reassignments,
consumer-group offsets, SCRAM credentials, transaction inspection, KRaft voter changes — goes
through the `Admin` interface. The `kafka-topics.sh`-style CLI tools in `tools/` are thin
wrappers around it.

**Key interfaces/classes:** `Admin` (interface, ~80 methods), `KafkaAdminClient`
(implementation), per-operation `*Options`/`*Result` pairs (e.g. `CreateTopicsOptions` /
`CreateTopicsResult` wrapping `KafkaFuture`s).

**Code flow** — `KafkaAdminClient.java`:

Every public method is asynchronous and follows the same pattern:

```
admin.createTopics(newTopics)                        [application thread]
  → build a Call object                              (KafkaAdminClient$Call: how to build the
      - createRequest(): CreateTopicsRequest          request, how to parse the response, how
      - handleResponse(): complete the KafkaFutures   to pick the target broker or coordinator)
  → runnable.call(call, now)                          (enqueue)
  ← CreateTopicsResult (KafkaFutures, still pending)

AdminClientRunnable.run()                            [admin I/O thread:
  → poll pending Calls                                "kafka-admin-client-thread"]
  → resolve node (controller / coordinator / least-loaded broker)
  → NetworkClient.send()                              ── request ──► broker
  → Call.handleResponse()                             ◄── response
      → complete or fail the KafkaFutures, or retry with backoff
```

The `Call` abstraction (`KafkaAdminClient.java`, `abstract class Call`) is what lets one
background thread multiplex dozens of different admin operations, each with its own routing
(some must go to the controller, some to a group/transaction coordinator, some to any broker).

---

## 5. Streams API

**Module:** `streams/` — entry point `org.apache.kafka.streams.KafkaStreams`
(`streams/src/main/java/org/apache/kafka/streams/KafkaStreams.java`)

**Significance.** A full stream-processing framework as a *library* — no separate cluster
needed. Applications express topologies of transformations (map/filter/join/aggregate/window)
over topics; Streams handles partition-parallel execution, fault-tolerant local state
(RocksDB-backed stores replicated to changelog topics), reprocessing, and exactly-once
semantics. It is a *client* of the cluster: internally it is built entirely on the Producer,
Consumer, and Admin APIs.

**Key classes:** `StreamsBuilder` / `Topology` (define the processing graph — DSL in
`streams/.../kstream/`, low-level Processor API in `streams/.../processor/`), `KafkaStreams`
(lifecycle), `KStream`/`KTable` (DSL abstractions), state stores (`streams/.../state/`).

**Code flow:**

```
StreamsBuilder.build() → Topology                    (a graph of ProcessorNodes)
new KafkaStreams(topology, props).start()
  → creates N StreamThreads (num.stream.threads)

StreamThread.run() → runLoop()                       (streams/.../processor/internals/StreamThread.java)
  each iteration:
  1. pollPhase()      → mainConsumer.poll()           records from input topics; group membership
                                                      handled by the consumer's rebalance protocol,
                                                      with partitions→tasks assignment computed by
                                                      StreamsPartitionAssignor
  2. TaskManager.process()                            each StreamTask pulls buffered records in
       → ProcessorNode.process() through the topology timestamp order and runs them through the
       → state store reads/writes                     processor graph
       → RecordCollector → internal KafkaProducer     outputs to downstream/sink topics
  3. maybeCommit()                                    commit input offsets + flush state +
                                                      changelog writes (atomic under EOS via
                                                      producer transactions)
```

State restoration on startup/failover replays each store's **changelog topic** (a compacted
topic written on every store update) via a dedicated restore consumer. Exactly-once (`
processing.guarantee=exactly_once_v2`) wraps each commit in a producer transaction that
atomically commits output records *and* input offsets.

---

## 6. Connect API

**Module:** `connect/` — runtime in
`connect/runtime/src/main/java/org/apache/kafka/connect/runtime/`, public plugin API in
`connect/api/src/main/java/org/apache/kafka/connect/`

**Significance.** The integration framework: moves data between Kafka and external systems
(databases, object stores, search indexes...) **without writing producer/consumer code**. You
implement (or reuse) a `Connector` + `Task` plugin; the Connect runtime handles scaling,
fault tolerance, offset tracking, schema conversion, and a REST management API. Runs as its own
distributed service built on Kafka clients.

**Key interfaces:** `SourceConnector`/`SourceTask` (external system → Kafka),
`SinkConnector`/`SinkTask` (Kafka → external system), `Converter` (bytes ⇄ structured data),
`Transformation` (single-message transforms).

**Code flow:**

```
ConnectDistributed.main() → Connect.start()
  → Herder (DistributedHerder: connect/.../runtime/distributed/DistributedHerder.java)
      - REST API (connect/.../runtime/rest/) accepts connector configs
      - configs/status/offsets stored in internal Kafka topics (KafkaConfigBackingStore, ...)
      - workers form a group via the group coordinator protocol; ConnectAssignor
        distributes connectors and tasks across workers (incremental cooperative rebalancing)
  → Worker.startSourceTask()/startSinkTask()          (connect/.../runtime/Worker.java)

Source path (WorkerSourceTask, extends AbstractWorkerSourceTask):
  loop: SourceTask.poll() → List<SourceRecord>
        → Transformations → Converter.fromConnectData() → bytes
        → internal KafkaProducer.send() to target topics
        → periodically commit source offsets (SourceTaskOffsetCommitter → offsets topic)

Sink path (WorkerSinkTask):
  loop: internal KafkaConsumer.poll()
        → Converter.toConnectData() → Transformations
        → SinkTask.put(records)                        (writes to the external system)
        → commit consumer offsets once the sink confirms delivery
```

---

## 7. The Wire Protocol (the APIs brokers actually serve)

**Definition:** `ApiKeys` enum —
`clients/src/main/java/org/apache/kafka/common/protocol/ApiKeys.java` (93 API keys at present).
Each key's request/response schema is generated from JSON specs in
`clients/src/main/resources/common/message/` (e.g. `ProduceRequest.json`) by the `generator/`
module — this is how Kafka versions its protocol and keeps clients/brokers compatible across
releases (clients probe broker support via `ApiVersions`).

**Significance.** This is the real contract of Kafka. Every client API above compiles down to
these request types; third-party clients (librdkafka, kafka-python, ...) implement this
protocol directly. Major groups:

| Group | Representative API keys | Served by |
| --- | --- | --- |
| Data plane | `PRODUCE`, `FETCH`, `LIST_OFFSETS`, `SHARE_FETCH`, `SHARE_ACKNOWLEDGE` | `ReplicaManager`, `SharePartitionManager` |
| Metadata | `METADATA`, `API_VERSIONS`, `DESCRIBE_CLUSTER` | `KafkaApis` / `MetadataCache` |
| Consumer groups | `CONSUMER_GROUP_HEARTBEAT`, `JOIN_GROUP`, `SYNC_GROUP`, `HEARTBEAT`, `OFFSET_COMMIT`, `OFFSET_FETCH` | `group-coordinator/` module |
| Transactions | `INIT_PRODUCER_ID`, `ADD_PARTITIONS_TO_TXN`, `END_TXN`, `TXN_OFFSET_COMMIT` | `transaction-coordinator/` module |
| Admin | `CREATE_TOPICS`, `DELETE_TOPICS`, `ALTER_CONFIGS`, `CREATE_ACLS`, `ALTER_PARTITION_REASSIGNMENTS`, ... | `KafkaApis` → KRaft controller (`metadata/` module) |
| Cluster-internal | `VOTE`, `BEGIN_QUORUM_EPOCH`, `FETCH_SNAPSHOT` (KRaft, `raft/` module), `ALTER_PARTITION`, `BROKER_HEARTBEAT` | controller/quorum |

**Broker request pipeline** — the code flow every request goes through:

```
client NetworkClient ── TCP ──► SocketServer                (core/.../network/SocketServer.scala)
  → Acceptor accepts connection; Processor threads          (num.network.threads)
    read requests off the socket (Selector, non-blocking)
  → RequestChannel queue                                    (core/.../network/RequestChannel.scala)
  → KafkaRequestHandler pool                                (num.io.threads,
                                                             core/.../server/KafkaRequestHandler.scala)
  → KafkaApis.handle()                                      (core/.../server/KafkaApis.scala)
      match request.header.apiKey:
        PRODUCE  → handleProduceRequest() → ReplicaManager.appendRecords() → UnifiedLog
        FETCH    → handleFetchRequest()   → ReplicaManager.fetchMessages() (DelayedFetch)
        CONSUMER_GROUP_HEARTBEAT → GroupCoordinator (group-coordinator/ module)
        CREATE_TOPICS → forward to KRaft controller (metadata/ module)
        ... one handler per ApiKey
  → response ──► RequestChannel ──► Processor writes to socket ──► client
```

Long-running requests (acks=all produces, fetches waiting for data, delayed joins) are parked
in **purgatories** (`DelayedOperationPurgatory`) instead of blocking handler threads.

---

## 8. Choosing the Right API

| You want to... | Use |
| --- | --- |
| Write events to Kafka | **Producer API** |
| Read events, one owner per partition, in order | **Consumer API** |
| Distribute records across many workers like a queue | **Share Consumer API** |
| Create topics, manage configs/ACLs/groups/offsets | **Admin API** |
| Transform/aggregate/join streams with state, in-app | **Streams API** |
| Sync Kafka with external systems without custom code | **Connect API** |
| Build a client in another language / a proxy | **Wire protocol** directly |

## Key Source Locations

| API | Public interface | Implementation core |
| --- | --- | --- |
| Producer | `clients/.../clients/producer/Producer.java` | `KafkaProducer`, `internals/{RecordAccumulator,Sender,TransactionManager}` |
| Consumer | `clients/.../clients/consumer/Consumer.java` | `internals/{AsyncKafkaConsumer,ClassicKafkaConsumer,FetchCollector}` |
| Share Consumer | `clients/.../clients/consumer/ShareConsumer.java` | `internals/ShareConsumerImpl`, broker: `core/.../server/share/` |
| Admin | `clients/.../clients/admin/Admin.java` | `KafkaAdminClient` (`Call` + `AdminClientRunnable`) |
| Streams | `streams/.../streams/{KafkaStreams,StreamsBuilder,Topology}.java` | `processor/internals/{StreamThread,TaskManager,StreamTask}` |
| Connect | `connect/api/.../connect/{source,sink,connector}/` | `connect/runtime/.../runtime/{Worker,distributed/DistributedHerder,WorkerSinkTask}` |
| Wire protocol | `clients/.../common/protocol/ApiKeys.java`, `clients/src/main/resources/common/message/*.json` | broker: `core/.../server/KafkaApis.scala`, `core/.../network/SocketServer.scala` |
