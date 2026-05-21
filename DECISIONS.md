# Architectural Decisions - Real-Time Ride-Surge Pricing Engine

This document provides a detailed analysis of the architectural design decisions made during the implementation of the Ride-Surge Pricing Engine.

---

## 1. Partitioning Strategy

We configured the `ride-requests` Kafka topic with **exactly 6 partitions**.

### Message Keys and Key-Based Partitioning
Each ride request simulator (producer) publishes messages to the `ride-requests` topic using the `city_zone` as the message key. Kafka's default partitioner hashes this key (e.g., using the MurmurHash3 algorithm) and computes `hash(key) % num_partitions` to determine the partition. 

Because we have 6 unique zones:
1. `downtown`
2. `airport`
3. `suburbs-north`
4. `suburbs-south`
5. `business-district`
6. `stadium-complex`

This setup permits a **perfect 1-to-1 mapping** where each zone's events can map to a distinct partition. This guarantees that **all events for a specific zone are routed to the same partition**, maintaining strict chronological order of events per zone. Order preservation is vital for stateful logic (like calculating surge multipliers based on the latest driver/request counts for that zone).

### Potential for Parallelism
The number of partitions in a topic defines the maximum number of active consumers in a single consumer group. Since we have 6 partitions, we can scale up to **6 parallel consumer instances** in the `pricing-engine-group`, with each consumer reading from exactly one partition. Any additional consumers beyond 6 would remain idle.

### Consequences of Alternative Partition Counts:
* **Consequences of 2 partitions:**
  - **Bottleneck / Under-partitioning**: Multiple zones (3 zones per partition on average) will share the same partition.
  - **Ordering Interleaving**: While events for a single zone are still ordered relative to each other, they are interleaved with events from other zones in the same partition, increasing processing latency and CPU queue length.
  - **Limited Scalability**: We would be limited to a maximum of 2 parallel consumers in a group. If demand spikes across all zones, we cannot scale out further to process the traffic.
* **Consequences of 24 partitions:**
  - **Over-partitioning**: With 24 partitions but only 6 unique keys (zones), the hashing algorithm will distribute these 6 keys across at most 6 of the 24 partitions. The remaining 18 partitions will never receive any data because no message keys hash to them.
  - **Idle Resources**: If we scale out to 24 consumers, 18 of them will remain completely idle (wasting memory, connection sockets, and CPU overhead).
  - **Broker Overhead**: Each partition requires file descriptors and replication overhead on the Kafka brokers. Creating unnecessary partitions degrades broker performance without providing any throughput benefits.

---

## 2. Consumer Group Design

We implemented **two completely separate consumer groups**:
1. `pricing-engine-group`
2. `analytics-recorder-group`

### Rationale and Architectural Benefits
This design is a fundamental application of the **Event-Driven Architecture (EDA)** and **Publish-Subscribe pattern**:
* **Decoupling and Separation of Concerns**: 
  - The `pricing-engine` is a critical path stream processor. It calculates dynamic multipliers and must trigger real-time alerts immediately when thresholds are breached. Its work is transactional and high-priority.
  - The `analytics-recorder` is an offline reporter. It aggregates data in memory and periodically updates the database snapshot. Its work is low-priority and batch-oriented.
  - Putting them in separate consumer groups ensures that the slow performance or failures of one service (e.g., a slow database upsert in the analytics recorder) **does not affect or block the other** (e.g., immediate calculations in the pricing engine).
* **Independent Scaling**:
  - If ride requests spike, we can scale the `pricing-engine-group` to 6 replicas to handle the real-time pricing throughput.
  - The `analytics-recorder-group` might only need a single replica because it aggregates data in memory and writes in batches, consuming far less database write bandwidth.
* **Fault Isolation**:
  - If the database table `zone_stats` experiences lock contention causing the analytics consumer to crash, the pricing engine consumer continues running unaffected, and surge alerts are still published and processed.

---

## 3. Offset Commit Strategy

We chose different offset commit strategies for our two consumer groups to match their respective guarantees and risk profiles.

### Pricing Engine: Manual Commit (`autoCommit: false`)
We manually commit the message offset only **after** the surge alert is successfully published to Kafka (`surge-alerts` topic) AND persisted in the PostgreSQL database (`surge_alerts` table).
* **Justification**: Dynamic pricing is transactional. Missing a high-surge alert because a service crashed is unacceptable (it represents lost revenue or service disruption).
* **Risks of Auto-Commit**:
  - If we use auto-commit, Kafka commits offsets in the background (typically every 5 seconds). 
  - If the consumer reads a message, auto-commits its offset, and then crashes *before* the surge is calculated, written to the database, or published to Kafka, that message is considered "processed" by Kafka. 
  - Upon restart, the consumer will resume from the committed offset, skipping the unprocessed message. This leads to **silent data loss**.
  - Manual commits provide an **at-least-once processing guarantee** at the cost of potential duplicate processing (which we handle gracefully).

### Analytics Recorder: Auto-Commit (`autoCommit: true`)
We use auto-commit for the analytics recorder, which periodically updates the in-memory state and performs bulk writes to the `zone_stats` table every 10 seconds.
* **Justification**: The analytics consumer maintains a state snapshot. If a crash occurs and we lose a few messages, the state is transient and will be naturally corrected and updated by the very next message received for that zone.
* **Risks/Acceptability**:
  - If the service crashes and we lose a message, it is perfectly acceptable because the database stats represent a rolling average/snapshot. It does not warrant the overhead and complexity of tracking and committing manual offsets for each partition separately within a periodic interval loop.
