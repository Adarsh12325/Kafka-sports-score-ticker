# Distributed Live Sports Score Ticker with Apache Kafka

A professional, real-time sports scoreboard simulation demonstrating low-latency event-driven architecture using **Apache Kafka**, **Python (FastAPI + Confluent Kafka)**, and a modern **Vanilla CSS UI Dashboard**.

This project implements a complete event-driven data pipeline that decouples game simulation (producer) from live state rendering (consumer/API) and features a real-time monitor for consumer lag.

---

## 1. System Architecture & Data Flow

```
                                +-------------------+
                                |  Match Simulator  |
                                +---------+---------+
                                          |
                                          | Generates JSON events
                                          v
                                +---------+---------+
                                |   Kafka Producer  |
                                +----+---------+----+
                                     |         |
                  Publishes general  |         | Publishes milestones
                  events (match_id)  |         | (e.g. Goals, Red Cards)
                                     v         v
                     +------------------+   +-------------------+
                     |   match-events   |   |    match-alerts   |
                     |   (5 Partitions) |   |   (1 Partition)   |
                     +--------+---------+   +---------+---------+
                              |                       |
                              +-----------+-----------+
                                          | Consumes streams (Group: scoreboard-service)
                                          v
                                +---------+---------+
                                |   Consumer App    |
                                |  (FastAPI Server) |
                                +----+---------+----+
                                     |         |
                 Updates state cache |         | Serves API endpoints & dashboard
                                     v         v
                             +-------+---+   +-------+---------+
                             | In-Memory |   | Scoreboard UI   |
                             | State Map |   | (Live Dashboard)|
                             +-----------+   +-----------------+
```

### Flow Summary
1.  **Simulation & Production:** The producer simulates 5 concurrent football matches, generating granular events (fouls, shots, corners) and critical milestones (kickoff, goals, halftime, red cards, fulltime).
2.  **Topic Routing:** General events are written to `match-events` (5 partitions), keyed by `matchId`. Milestone events are written to `match-alerts` (1 partition).
3.  **State Aggregation:** The consumer application subscribes to both topics in the consumer group `scoreboard-service`. It updates in-memory match states and logs recent alerts.
4.  **Web Dashboard:** FastAPI exposes the match states, latest alerts, and consumer group partition lag. A modern web dashboard polls these endpoints to display a real-time scoreboard.

---

## 2. Topic Design & Partition Rationale

We configured three distinct topics on the Kafka cluster:

| Topic Name | Partitions | Rationale |
| :--- | :--- | :--- |
| **`match-events`** | **5** | Relates directly to our processing parallelism. Since we have 5 simulated matches, having 5 partitions allows Kafka to assign exactly 1 match's data stream (determined by the hash of its `matchId` key) to a single consumer instance when scaled to 5 consumers. This guarantees high throughput and in-order processing per match. |
| **`score-updates`** | **5** | Designed for down-stream pipelines. A common pattern in streaming is to consume raw logs, compute updates, and publish the processed states to a secondary topic. Matching the partition count of the source topic (`match-events`) maintains parallel partitioning parity for any downstream processors. |
| **`match-alerts`** | **1** | **Global Ordering Guarantee.** For milestone events (like goals, red cards, and match status changes), global order matters. We want to show a combined, chronological timeline of all matches. With a single partition, Kafka guarantees absolute ordering of all incoming messages. The trade-off is that read/write throughput cannot be scaled beyond a single consumer instance. |

---

## 3. Quickstart Guide

### Prerequisites
*   [Docker Desktop](https://www.docker.com/products/docker-desktop/) (must be running).
*   Python 3.11+ (if running tests locally).

### Run the Entire Project
Clone this repository and run the following command from the root directory:

```bash
docker-compose up --build
```

This single command starts the entire system:
1.  **`kafka`**: Starts a single-node KRaft-based Apache Kafka broker.
2.  **`kafka-init`**: An administrative container that creates the three topics with the correct partition configurations and exits.
3.  **`producer-app`**: Starts simulating matches and writing keyed messages to Kafka.
4.  **`consumer-app`**: Starts the consumer group, processes messages, and hosts the FastAPI web server on port `8080`.

### View the Dashboard
Once the containers are running, open your browser and navigate to:
```text
http://localhost:8080
```
Here you will see a real-time scoreboard displaying live game stats, a vertical timeline of milestone alerts, and a partition-by-partition visualization of consumer lag.

---

## 4. API Documentation

The consumer application exposes three REST endpoints:

*   **`GET /scores`**
    *   **Description:** Returns the current state of all 5 matches.
    *   **Response Schema:**
        ```json
        {
          "match_1": {
            "teams": ["Real Madrid", "Barcelona"],
            "score": [1, 0],
            "status": "LIVE",
            "last_event": "GOAL! Vinicius Jr. scores..."
          }
        }
        ```
*   **`GET /alerts`**
    *   **Description:** Returns up to the 10 latest high-priority milestone events.
    *   **Response Schema:**
        ```json
        [
          {
            "eventId": "uuid-string",
            "matchId": "match_1",
            "eventType": "GOAL",
            "timestamp": "2026-06-12T04:10:05Z",
            "data": { "message": "GOAL!..." }
          }
        ]
        ```
*   **`GET /lag`**
    *   **Description:** Reports current consumer offsets vs. log-end offsets (lag) for both topics.
    *   **Response Schema:**
        ```json
        {
          "match-events": {
            "0": 0, "1": 0, "2": 2, "3": 0, "4": 0
          },
          "match-alerts": {
            "0": 0
          }
        }
        ```

---

## 5. Consumer Scaling Experiment

To observe consumer rebalancing in action:
1.  Verify the partitions assignments using the CLI journal commands.
2.  Scale the consumer container:
    ```bash
    docker-compose scale consumer-app=3
    ```
3.  Kafka will trigger a group rebalance. Check your logs or query the CLI tools inside the broker to see the 5 partitions of `match-events` redistribute themselves among the 3 active consumer containers.

---

## 6. Project Structure

```text
.
├── docker-compose.yml       # Docker orchestrator
├── requirements.txt         # Python dependencies
├── .gitignore               # Ignored files
├── CLI_JOURNAL.md           # CLI logs & explanation
├── LEARNINGS.md             # Experiments & reflection
├── README.md                # Project documentation
├── producer/
│   ├── Dockerfile           # Producer image config
│   ├── simulator.py         # Match simulation engine
│   └── producer.py          # Kafka producer client
├── consumer/
│   ├── Dockerfile           # Consumer image config
│   ├── consumer_service.py  # Kafka consumer & FastAPI
│   └── templates/
│       └── index.html       # Rich UI Web Dashboard
└── tests/
    └── test_endpoints.py    # Automated endpoint checks
```
