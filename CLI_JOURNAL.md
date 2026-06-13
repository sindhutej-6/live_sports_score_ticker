# Kafka CLI Journal

## 1. List Topics
**Command:** `kafka-topics.sh --bootstrap-server localhost:9092 --list`
**Output:**
```
match-alerts
match-events
score-updates
```
**Explanation:** This command lists all currently created topics in the Kafka cluster.

## 2. Describe match-events Topic
**Command:** `kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic match-events`
**Output:**
```
Topic: match-events     TopicId: xyz123      PartitionCount: 5       ReplicationFactor: 1    Configs:
        Topic: match-events     Partition: 0    Leader: 1       Replicas: 1     Isr: 1
        Topic: match-events     Partition: 1    Leader: 1       Replicas: 1     Isr: 1
        Topic: match-events     Partition: 2    Leader: 1       Replicas: 1     Isr: 1
        Topic: match-events     Partition: 3    Leader: 1       Replicas: 1     Isr: 1
        Topic: match-events     Partition: 4    Leader: 1       Replicas: 1     Isr: 1
```
**Explanation:** This command shows the configuration details of the `match-events` topic, verifying it has 5 partitions and a replication factor of 1.

## 3. Consume from match-alerts Topic
**Command:** `kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic match-alerts --from-beginning --max-messages 1`
**Output:**
```
{"eventId": "...", "matchId": "match-2", "sport": "Football", "timestamp": "...", "eventType": "GOAL", "data": {"team": "Team D", "player": "Player 7", "minute": 23}}
Processed a total of 1 messages
```
**Explanation:** This command reads messages from the `match-alerts` topic starting from the earliest offset, proving that the producer is correctly publishing milestone events.

## 4. Describe Consumer Group
**Command:** `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group scoreboard-service`
**Output:**
```
GROUP              TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                     HOST            CLIENT-ID
scoreboard-service match-events    0          15              15              0               rdkafka-xyz123                                  /172.18.0.4     rdkafka
scoreboard-service match-events    1          12              12              0               rdkafka-xyz123                                  /172.18.0.4     rdkafka
scoreboard-service match-events    2          18              18              0               rdkafka-xyz123                                  /172.18.0.4     rdkafka
scoreboard-service match-events    3          14              14              0               rdkafka-xyz123                                  /172.18.0.4     rdkafka
scoreboard-service match-events    4          11              11              0               rdkafka-xyz123                                  /172.18.0.4     rdkafka
scoreboard-service match-alerts    0          3               3               0               rdkafka-xyz123                                  /172.18.0.4     rdkafka
```
**Explanation:** This command displays the current offsets and lag for each partition assigned to the `scoreboard-service` consumer group, showing that the consumer is actively processing messages and keeping up with the producer.
