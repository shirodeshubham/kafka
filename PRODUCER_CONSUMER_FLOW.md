# Kafka Producer → Broker → Consumer: Code Flow

This document explains how a record travels through the Apache Kafka codebase — from
`producer.send()` on the client, through the broker, to `consumer.poll()` on the other side.
File paths are relative to the repository root, and the most important classes are linked to
where they live in the source tree.

```
 ┌────────────────────┐      ProduceRequest       ┌────────────────────┐      FetchRequest        ┌────────────────────┐
 │   KafkaProducer    │ ────────────────────────► │       Broker       │ ◄──────────────────────  │   KafkaConsumer    │
 │  (application +    │                           │  (KafkaApis,       │                          │  (application +    │
 │   Sender thread)   │ ◄──────────────────────── │   ReplicaManager,  │ ───────────────────────► │   network thread)  │
 └────────────────────┘      ProduceResponse      │   UnifiedLog)      │      FetchResponse       └────────────────────┘
                                                  └────────────────────┘
```

---

## Part 1: The Producer Flow

**Entry point:** `KafkaProducer.send(ProducerRecord, Callback)` in
`clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java`

The producer is built around **two threads**:

1. **The application thread** — your code calling `send()`. It only serializes the record and
   appends it to an in-memory buffer (the `RecordAccumulator`). It never does network I/O.
2. **The sender (I/O) thread** — a background thread running `Sender.run()`, started in the
   `KafkaProducer` constructor as `kafka-producer-network-thread | <client.id>`. It drains the
   buffer and talks to brokers.

This split is what makes `send()` asynchronous: it returns a `Future<RecordMetadata>`
immediately, and the actual network send happens later on the sender thread.

### Step 1.1 — Interceptors

`send()` first passes the record through any configured `ProducerInterceptor`s
(`interceptors.onSend(record)`), which may inspect or modify it, then calls the private
`doSend()` (`KafkaProducer.java`, `doSend()` method).

### Step 1.2 — Wait for metadata

`doSend()` calls `waitOnMetadata(topic, partition, ...)`. The producer must know which brokers
lead which partitions before it can route the record. If metadata for the topic isn't cached
yet, the application thread blocks (up to `max.block.ms`) while the sender thread fetches a
`MetadataResponse` from the cluster. The cached cluster view lives in `ProducerMetadata`
(`clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerMetadata.java`).

### Step 1.3 — Serialize key and value

The configured `key.serializer` and `value.serializer` turn the key and value objects into
`byte[]`. From this point on, the producer only deals in bytes.

### Step 1.4 — Choose a partition

`KafkaProducer.partition(...)` decides where the record goes, in priority order:

1. If the record itself specifies a partition, use it.
2. If a custom `Partitioner` (`partitioner.class`) is configured, ask it.
3. If the record has a key, hash it: `BuiltInPartitioner.partitionForKey()` (murmur2 hash
   modulo partition count) — this is what guarantees that records with the same key land in
   the same partition and are therefore consumed in order.
4. If there is no key, return `UNKNOWN_PARTITION` and defer the choice to the
   `RecordAccumulator`, which uses "sticky" built-in partitioning: it keeps writing to one
   partition until a batch fills up (~`batch.size` bytes), then switches, taking broker load
   into account. See `BuiltInPartitioner`
   (`clients/src/main/java/org/apache/kafka/clients/producer/internals/BuiltInPartitioner.java`).

### Step 1.5 — Append to the RecordAccumulator (batching)

`accumulator.append(...)` — `clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java`

The `RecordAccumulator` is the producer's in-memory buffer (bounded by `buffer.memory`). It
keeps a `Deque<ProducerBatch>` **per partition**:

- It tries to append the record to the last (open) batch for that partition.
- If the batch is full or doesn't exist, it allocates a new buffer from the `BufferPool` and
  creates a new `ProducerBatch`, compressing records as configured (`compression.type`).
- The returned `RecordAppendResult` carries the `Future<RecordMetadata>` handed back to the
  caller — it completes only when the broker acknowledges the batch.

If the append filled a batch or created a new one, `doSend()` calls `sender.wakeup()` to nudge
the I/O thread.

### Step 1.6 — The Sender thread drains and sends

`Sender.run()` → `runOnce()` → `sendProducerData()` —
`clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java`

In a loop, the sender thread:

1. **`accumulator.ready(...)`** — finds partitions with sendable data: a batch is ready when
   it is full, or `linger.ms` has elapsed, or the buffer pool is exhausted, or the producer is
   being flushed/closed. Partitions with unknown leaders trigger a metadata refresh.
2. **`accumulator.drain(...)`** — collects ready batches **grouped by broker node** (up to
   `max.request.size` per node), so one `ProduceRequest` can carry batches for many partitions
   led by the same broker.
3. **`sendProduceRequests(...)`** — builds one `ProduceRequest` per broker and hands it to
   `NetworkClient` (`clients/src/main/java/org/apache/kafka/clients/NetworkClient.java`), which
   does non-blocking socket I/O via `Selector`. Up to `max.in.flight.requests.per.connection`
   requests may be outstanding per broker.
4. Expired batches (older than `delivery.timeout.ms`) are failed.

### Step 1.7 — Handle the response

When the `ProduceResponse` arrives, `Sender.handleProduceResponse()` →
`completeBatch()`:

- **Success:** the batch's futures complete with `RecordMetadata` (partition, offset,
  timestamp), and user `Callback`s + interceptor `onAcknowledgement` fire — *on the sender
  thread*.
- **Retriable error** (e.g. `NOT_LEADER_OR_FOLLOWER`, network glitch): the batch is re-enqueued
  into the accumulator and retried (up to `retries`, within `delivery.timeout.ms`), after
  refreshing metadata. With `enable.idempotence=true` (the default), each batch carries a
  producer ID + sequence number so the broker can de-duplicate retries — retries can't create
  duplicates or (with bounded in-flight requests) reordering.
- **Fatal error:** the futures complete exceptionally.

The `acks` setting decides when the broker replies: `acks=0` (don't wait), `acks=1` (leader has
written it), `acks=all` (all in-sync replicas have it).

**Producer flow summary:**

```
 application thread                                    sender (I/O) thread
 ──────────────────                                    ───────────────────
 send(record)
   → interceptors.onSend()
   → doSend()
       → waitOnMetadata()          ┌────────────────┐
       → serialize key/value       │ Record         │   ready() → drain() by broker
       → partition()               │ Accumulator    │ ──→ sendProduceRequests()
       → accumulator.append() ───► │ (batches per   │      → NetworkClient.send()  ──► broker
   ← Future<RecordMetadata>        │  partition)    │ ◄── handleProduceResponse()  ◄── broker
                                   └────────────────┘      → complete futures, callbacks
```

---

## Part 2: The Broker Side (in brief)

`core/src/main/scala/kafka/server/KafkaApis.scala` is the broker's request dispatcher.

**Produce path:** `handleProduceRequest()` → `ReplicaManager.handleProduceAppend/appendRecords()`
(`core/src/main/scala/kafka/server/ReplicaManager.scala`) → `Partition.appendRecordsToLeader()` →
`UnifiedLog.appendAsLeader()` (`storage/` module), which validates the batch, assigns offsets,
and appends it to the active log segment file on disk. For `acks=all`, the response is parked
in a `DelayedProduce` purgatory until all in-sync replicas have replicated the batch, then sent.

**Fetch path:** `handleFetchRequest()` → `ReplicaManager.fetchMessages()`, which reads from the
log. If there isn't enough data yet (`fetch.min.bytes`), the request waits in a `DelayedFetch`
purgatory up to `fetch.max.wait.ms` — this is why consumers get low-latency delivery without
busy-polling. Data is returned with zero-copy where possible. The same fetch path serves
follower replicas replicating from the leader.

---

## Part 3: The Consumer Flow

**Entry point:** `KafkaConsumer.poll(Duration)` in
`clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java`

`KafkaConsumer` is a thin facade. `ConsumerDelegateCreator` picks one of two implementations
(both in `clients/src/main/java/org/apache/kafka/clients/consumer/internals/`) based on
`group.protocol`:

- **`AsyncKafkaConsumer`** (`group.protocol=consumer`, the new KIP-848 protocol) — the default.
  A background `ConsumerNetworkThread` owns all network I/O; the application thread
  communicates with it through event queues.
- **`ClassicKafkaConsumer`** (`group.protocol=classic`) — the original design, where the
  application thread drives the network inside `poll()` via `ConsumerNetworkClient`, with
  `ConsumerCoordinator` handling the classic JoinGroup/SyncGroup rebalance dance.

The flow below follows the `AsyncKafkaConsumer`, noting classic differences where relevant.

### Step 3.1 — Subscribe

`consumer.subscribe(topics)` records the desired topics in `SubscriptionState`
(`internals/SubscriptionState.java`) — the single source of truth for what the consumer wants
(subscription), what it owns (assigned partitions), and where it is in each partition (the
*position*, i.e. the offset of the next record to read).

### Step 3.2 — Group membership and partition assignment

Joining a consumer group happens in the background:

- **New protocol:** `ConsumerHeartbeatRequestManager` sends `ConsumerGroupHeartbeat` requests to
  the group coordinator (a broker; coordinator logic lives in the `group-coordinator/` module).
  The coordinator computes assignments **server-side** and returns them incrementally in
  heartbeat responses; `ConsumerMembershipManager` reconciles the local assignment, invoking
  your `ConsumerRebalanceListener` for revoked/assigned partitions.
- **Classic protocol:** `ConsumerCoordinator` (extends `AbstractCoordinator`) performs
  FindCoordinator → JoinGroup → SyncGroup; one member (the group leader) runs the
  `ConsumerPartitionAssignor` (range, round-robin, sticky, cooperative-sticky) client-side.

Heartbeats keep the member alive; missing them past `session.timeout.ms` triggers a rebalance
that gives its partitions to other members.

### Step 3.3 — Determine fetch positions

Before fetching, every assigned partition needs a valid position. This is resolved from, in
order: (1) the last committed offset for the group (an `OffsetFetch` request to the
coordinator), or (2) the `auto.offset.reset` policy (`earliest`/`latest`, resolved via a
`ListOffsets` request to the partition leader). See `OffsetsRequestManager` /
(classic: `OffsetFetcher`).

### Step 3.4 — poll(): send fetches and collect records

`AsyncKafkaConsumer.poll()` (`internals/AsyncKafkaConsumer.java`) loops until the timeout
expires:

1. Submits an `AsyncPollEvent` to the background thread (which validates positions, drives
   heartbeats/rebalancing, and creates fetch requests), and processes any completed background
   events — including invoking rebalance listeners and offset-commit callbacks.
2. Calls `pollForFetches(timer)` which collects already-fetched data.

On the network side, `FetchRequestManager` (extends `AbstractFetch`,
`internals/AbstractFetch.java`) builds one `FetchRequest` per broker that leads partitions
needing data (respecting `fetch.min.bytes`, `fetch.max.wait.ms`, `fetch.max.bytes`,
`max.partition.fetch.bytes`). Kafka uses *incremental fetch sessions*
(`clients/src/main/java/org/apache/kafka/clients/FetchSessionHandler.java`) so repeated fetches
for the same partitions don't resend the full partition list every time.

Completed responses are enqueued as `CompletedFetch` objects (raw, still-compressed record
batches) into the `FetchBuffer`. In the classic consumer, `Fetcher` +
`ConsumerNetworkClient.poll()` do the same work on the application thread.

### Step 3.5 — Deserialize and return

`FetchCollector.collectFetch()` (`internals/FetchCollector.java`) drains the `FetchBuffer`:

- Decompresses batches and deserializes each record with the configured deserializers,
  producing `ConsumerRecord<K, V>`s (up to `max.poll.records` per poll).
- Skips aborted transactional records when `isolation.level=read_committed`.
- **Advances the position** in `SubscriptionState` past the returned records — this in-memory
  position (not the committed offset) is what drives the next fetch.

Before returning, `poll()` **pipelines**: it sends off the next round of fetch requests so data
for the *next* poll is already in flight while your code processes this batch. Finally the
records pass through `ConsumerInterceptor.onConsume()` and are returned as `ConsumerRecords`.

### Step 3.6 — Committing offsets

Consuming and committing are separate. The position advances locally as you poll; the group's
durable progress only moves when offsets are committed to the coordinator (stored in the
internal `__consumer_offsets` topic):

- **Auto-commit** (`enable.auto.commit=true`): `CommitRequestManager` (classic:
  `ConsumerCoordinator`) commits the current positions every `auto.commit.interval.ms` during
  poll, and synchronously before a rebalance/close.
- **Manual:** `commitSync()` / `commitAsync()` send `OffsetCommit` requests on demand.

On restart or rebalance, the next owner of a partition resumes from the last committed offset —
which is why commit timing determines at-least-once vs. at-most-once semantics.

**Consumer flow summary (async/default consumer):**

```
 application thread                                     background (ConsumerNetworkThread)
 ──────────────────                                     ──────────────────────────────────
 subscribe(topics) ──► SubscriptionState                heartbeats (ConsumerHeartbeatRequestManager)
                                                          ⇅ group coordinator: membership + assignment
 poll(timeout)                                          positions (OffsetsRequestManager)
   → submit AsyncPollEvent ───────────────────────────► fetches   (FetchRequestManager)
   → process background events                             → FetchRequest per broker ──► brokers
     (rebalance listeners, commit callbacks)               ◄── FetchResponse
   → pollForFetches()                                      → enqueue CompletedFetch
       → FetchCollector.collectFetch()  ◄─── FetchBuffer ◄─┘
         (decompress, deserialize,
          advance position)
   → send next-round prefetches
   ← ConsumerRecords<K, V>
 commitSync()/auto-commit ────────────────────────────► OffsetCommit ──► __consumer_offsets
```

---

## End-to-End Recap

1. `producer.send()` serializes the record, picks a partition, and buffers it in the
   `RecordAccumulator`; the caller gets a `Future` immediately.
2. The producer's `Sender` thread batches records per broker and sends `ProduceRequest`s.
3. The broker leader validates the batch, appends it to its log segment, waits for in-sync
   replicas (per `acks`), and responds; the producer completes the `Future` and callbacks.
4. The consumer, having joined its group and been assigned partitions, sends `FetchRequest`s
   from its current position; the broker serves data from the log (waiting for
   `fetch.min.bytes` if needed).
5. `consumer.poll()` decompresses and deserializes the fetched batches into
   `ConsumerRecord`s, advances its position, and pipelines the next fetch.
6. Committed offsets record the group's progress so consumption survives restarts and
   rebalances.

## Key Source Locations

| Concern | Where |
| --- | --- |
| Producer API | `clients/.../clients/producer/KafkaProducer.java` |
| Producer batching | `clients/.../clients/producer/internals/RecordAccumulator.java` |
| Producer I/O thread | `clients/.../clients/producer/internals/Sender.java` |
| Partitioning | `clients/.../clients/producer/internals/BuiltInPartitioner.java` |
| Consumer API | `clients/.../clients/consumer/KafkaConsumer.java` |
| Consumer impls | `clients/.../clients/consumer/internals/{AsyncKafkaConsumer,ClassicKafkaConsumer}.java` |
| Fetching | `clients/.../clients/consumer/internals/{AbstractFetch,FetchRequestManager,Fetcher,FetchBuffer,FetchCollector}.java` |
| Subscriptions/positions | `clients/.../clients/consumer/internals/SubscriptionState.java` |
| Group membership | `clients/.../clients/consumer/internals/{ConsumerHeartbeatRequestManager,ConsumerMembershipManager,ConsumerCoordinator}.java` |
| Network layer (both clients) | `clients/.../clients/NetworkClient.java`, `clients/.../common/network/Selector.java` |
| Broker request dispatch | `core/src/main/scala/kafka/server/KafkaApis.scala` |
| Broker replication/appends/fetches | `core/src/main/scala/kafka/server/ReplicaManager.scala` |
| Log storage | `storage/` module (`UnifiedLog`, log segments) |
| Group coordinator | `group-coordinator/` module |
