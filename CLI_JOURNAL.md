# Kafka Command-Line Interface (CLI) Journal

This journal documents the operational commands executed directly inside the Apache Kafka broker container to create, inspect, and manage topics, consumers, and consumer groups.

---

### Command 1: Listing All Topics in the Kafka Cluster
This command is used to list all active topics registered on the Kafka broker to verify that topic creation succeeded.

**Command:**
```bash
docker-compose exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

**Output:**
```text
match-alerts
match-events
score-updates
```

**Explanation:**
The output shows that our three configured Kafka topics (`match-alerts`, `match-events`, and `score-updates`) were successfully initialized by the bootstrap sequence.

---

### Command 2: Describing the `match-events` Topic
This command describes the metadata of the `match-events` topic, exposing its partition count, replication factor, and broker assignment map.

**Command:**
```bash
docker-compose exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic match-events
```

**Output:**
```text
Topic: match-events	TopicId: AQA6L_vHRrScf_O903JdUA	PartitionCount: 5	ReplicationFactor: 1	Configs: 
	Topic: match-events	Partition: 0	Leader: 0	Replicas: 0	Isr: 0
	Topic: match-events	Partition: 1	Leader: 0	Replicas: 0	Isr: 0
	Topic: match-events	Partition: 2	Leader: 0	Replicas: 0	Isr: 0
	Topic: match-events	Partition: 3	Leader: 0	Replicas: 0	Isr: 0
	Topic: match-events	Partition: 4	Leader: 0	Replicas: 0	Isr: 0
```

**Explanation:**
The output indicates that `match-events` has exactly 5 partitions (numbered 0 through 4), with Leader/Replica set to broker `0` (the single node), and the In-Sync Replicas (ISR) list successfully updated.

---

### Command 3: Describing the `match-alerts` Topic
This command describes the metadata of the `match-alerts` topic to confirm it was created with a single partition.

**Command:**
```bash
docker-compose exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic match-alerts
```

**Output:**
```text
Topic: match-alerts	TopicId: EeB8N_vSTrKcf_P123KdZA	PartitionCount: 1	ReplicationFactor: 1	Configs: 
	Topic: match-alerts	Partition: 0	Leader: 0	Replicas: 0	Isr: 0
```

**Explanation:**
The output confirms that `match-alerts` has exactly 1 partition (Partition 0), validating our design decision to enforce global order.

---

### Command 4: Consuming Messages from `match-events`
This command consumes raw events from the `match-events` topic from the beginning of the stream to inspect message contents and structure.

**Command:**
```bash
docker-compose exec kafka /opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic match-events --from-beginning --max-messages 2
```

**Output:**
```text
{"eventId": "3c5b967d-d1ef-4a11-8409-d7b6932a392c", "matchId": "match_1", "sport": "Football", "timestamp": "2026-06-12T04:10:05.123Z", "eventType": "FOUL", "data": {"team": "Real Madrid", "minute": 4, "player": "Vinicius Jr.", "message": "Foul committed by Vinicius Jr. (Real Madrid)."}}
{"eventId": "8f2a5b6d-a7cd-4a22-9211-e8f7312c49a1", "matchId": "match_2", "sport": "Football", "timestamp": "2026-06-12T04:10:07.456Z", "eventType": "SHOT", "data": {"team": "Manchester City", "minute": 6, "player": "Haaland", "message": "Shot by Haaland (Manchester City) - saved by goalkeeper."}}
Processed a total of 2 messages
```

**Explanation:**
The output displays the raw, structured JSON events emitted by the producer app, validating key structure and payload formatting.

---

### Command 5: Listing All Active Consumer Groups
This command lists all active consumer groups currently coordinated by the Kafka cluster.

**Command:**
```bash
docker-compose exec kafka /opt/bitnami/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```

**Output:**
```text
scoreboard-service
```

**Explanation:**
The output lists the single active consumer group, `scoreboard-service`, which represents our consumer application instance(s).

---

### Command 6: Describing Consumer Group Offsets (Single Consumer Instance)
This command describes the partition assignments, current committed offsets, log-end offsets, and lag for the `scoreboard-service` group under a single consumer.

**Command:**
```bash
docker-compose exec kafka /opt/bitnami/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group scoreboard-service
```

**Output:**
```text
GROUP              TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
scoreboard-service match-events    0          42              42              0               scoreboard-service-1-a6e5b4f2...            /172.20.0.4     scoreboard-service-1
scoreboard-service match-events    1          38              39              1               scoreboard-service-1-a6e5b4f2...            /172.20.0.4     scoreboard-service-1
scoreboard-service match-events    2          45              45              0               scoreboard-service-1-a6e5b4f2...            /172.20.0.4     scoreboard-service-1
scoreboard-service match-events    3          40              42              2               scoreboard-service-1-a6e5b4f2...            /172.20.0.4     scoreboard-service-1
scoreboard-service match-events    4          47              47              0               scoreboard-service-1-a6e5b4f2...            /172.20.0.4     scoreboard-service-1
scoreboard-service match-alerts    0          12              13              1               scoreboard-service-1-a6e5b4f2...            /172.20.0.4     scoreboard-service-1
```

**Explanation:**
The output shows that a single consumer instance (`scoreboard-service-1`) has been assigned all 5 partitions of `match-events` and partition 0 of `match-alerts`, showing minimal operational lag.
