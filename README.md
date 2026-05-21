# 🚖 Real-Time Ride-Surge Pricing Engine with Apache Kafka

A scalable, decoupled, and event-driven data streaming pipeline designed to process real-time ride request events, calculate dynamic surge pricing multipliers on the fly, raise immediate alerts, and persist analytics snapshots. 

This project simulates the core real-time pricing architecture utilized by major ride-hailing platforms like Uber and Lyft.

---

## 🏗️ System Architecture & Data Flow

The engine consists of several independent microservices communicating asynchronously through a distributed event-streaming log (**Apache Kafka**):

```mermaid
graph TD
    %% Producers
    P[Ride Request Producer] -->|Produces event with Key: city_zone| K_REQ[Kafka Topic: ride-requests <br/> 6 Partitions]

    %% Consumers
    K_REQ -->|Subscribed: pricing-engine-group| C_PRICING[Pricing Engine Consumer]
    K_REQ -->|Subscribed: analytics-recorder-group| C_ANALYTICS[Analytics Recorder Consumer]

    %% Stream Processor output
    C_PRICING -->|Publishes high-surge alerts| K_ALERTS[Kafka Topic: surge-alerts <br/> 1 Partition]
    C_PRICING -->|Writes alert record| DB[(PostgreSQL Database)]

    %% Analytics output
    C_ANALYTICS -->|Aggregates & periodic UPSERT| DB

    %% API Layer
    API[REST API Server] -->|Reads live snapshots| DB
    Client[External Client] -->|GET /api/zones/live <br/> GET /api/alerts/recent| API
```

### 🛰️ Core Components

1. **Ride Request Producer (`producer.js`)**:
   - Simulates real-time demand across **6 distinct city zones** (*downtown, airport, suburbs-north, suburbs-south, business-district, stadium-complex*).
   - Generates events containing driver availability, pending requests, and timestamps.
   - Publishes messages to Kafka using the `city_zone` as the **message key** to ensure order preservation per zone.
2. **Pricing Engine Consumer (`pricing-engine.js`)**:
   - Stream processor that parses ride requests, calculates the real-time surge multiplier, raises alerts if the surge exceeds **2.0x**, and writes alerts to the database.
3. **Analytics Recorder Consumer (`analytics-recorder.js`)**:
   - Accumulates in-memory rolling snapshots of driver and request counts per zone, performing periodic upserts to the database.
4. **REST API Server (`api.js`)**:
   - Decoupled server exposing database tables to external clients.

---

## 🛠️ Key Architectural Decisions (`DECISIONS.md`)

* **Perfect Hashing Partition Strategy**: We configured the `ride-requests` topic with exactly **6 partitions** matching our 6 distinct city zones. Keying by `city_zone` ensures that all events for a specific zone land on the exact same partition, maintaining strict chronological order.
* **Separation of Concerns**: Two completely independent consumer groups (`pricing-engine-group` and `analytics-recorder-group`) allow critical dynamic calculation and analytics aggregation to operate with zero coupling, isolating faults and allowing independent scaling.
* **Transactional Reliability**: The pricing engine uses a **manual offset commit strategy** (`autoCommit: false`). Offsets are committed only *after* the alert is published to Kafka and persisted to Postgres, providing an at-least-once processing guarantee.

---

## 🚀 Getting Started

### Prerequisites

Make sure you have [Docker](https://www.docker.com/) and [Docker Compose](https://docs.docker.com/compose/) installed on your machine.

### One-Command Startup

Start the entire application stack (Zookeeper, Kafka, Postgres, Producer, Consumers, API) using Docker Compose:

```bash
docker compose up --build -d
```

Verify that all services are operational:

```bash
docker compose ps
```

---

## 🔌 REST API Endpoints

Once running, the REST API is exposed on port `3000`.

### 1. Live Zone Statistics
Returns the latest stats and surge multipliers for all city zones.

* **Endpoint**: `GET /api/zones/live`
* **Response Payload**:
```json
{
  "zones": [
    {
      "city_zone": "airport",
      "active_drivers": 47,
      "pending_requests": 44,
      "surge_multiplier": 1.0,
      "last_updated": "2026-05-21T10:02:23.586Z"
    },
    ...
  ]
}
```

### 2. Recent Surge Alerts
Returns a rolling history of the 20 most recent high-surge events (> 2.0x).

* **Endpoint**: `GET /api/alerts/recent`
* **Response Payload**:
```json
{
  "alerts": [
    {
      "alert_id": "9ae3c7ce-fe1b-4985-a41d-132951cecbb0",
      "city_zone": "downtown",
      "surge_multiplier": 2.4857,
      "timestamp": "2026-05-21T10:03:10.714Z"
    },
    ...
  ]
}
```

---

## 📊 Database Schema

### Table: `zone_stats`
Stores rolling updates of the current state of each city zone.
* `city_zone` (VARCHAR PRIMARY KEY, NOT NULL)
* `active_drivers` (INTEGER NOT NULL)
* `pending_requests` (INTEGER NOT NULL)
* `surge_multiplier` (FLOAT NOT NULL)
* `last_updated` (TIMESTAMP NOT NULL)

### Table: `surge_alerts`
Stores transactional audit records of all surge alerts triggered.
* `alert_id` (VARCHAR PRIMARY KEY, NOT NULL)
* `city_zone` (VARCHAR NOT NULL)
* `surge_multiplier` (FLOAT NOT NULL)
* `timestamp` (TIMESTAMP NOT NULL)
