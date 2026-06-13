# Project Learnings and Analysis

## Serialization Size Calculation and Reflection
By serializing our event payload as JSON, the resulting string typically occupies around 200-300 bytes per message depending on the length of the string fields (like `eventId`, `timestamp`, and player names). While JSON is human-readable and easy to debug, it carries a lot of overhead due to repeated field names in every message. In a true high-throughput environment, using a binary serialization format like Avro or Protobuf would significantly reduce the message size (often by 50% or more), reducing network bandwidth usage and disk storage requirements.

## Acks Configuration Experiment
*   **`acks=1` (Leader Acknowledgment):** With this setting, the producer receives an acknowledgment as soon as the leader broker writes the message to its local log. The throughput is higher and latency is lower. However, if the leader broker crashes immediately after acknowledging but before followers replicate the data, the message is permanently lost.
*   **`acks=all` (All Replicas Acknowledgment):** Here, the leader waits for all in-sync replicas (ISRs) to acknowledge the write. This introduces higher latency and slightly reduces throughput because it requires multiple network hops. The trade-off is the strongest durability guarantee: data is not lost as long as at least one in-sync replica survives. For a critical sports betting application where missing a goal event is catastrophic, `acks=all` is the necessary choice.

## Consumer Group Scaling Experiment
1.  **1 Instance:** Started one consumer instance. The `kafka-consumer-groups.sh --describe` command showed that this single consumer was assigned all 5 partitions of the `match-events` topic.
2.  **2 Instances:** Started a second instance with the same group ID. Kafka automatically triggered a consumer group rebalance. The 5 partitions were distributed across the two instances (e.g., Consumer A got 3 partitions, Consumer B got 2).
3.  **5 Instances:** Scaled up to 5 instances. After rebalancing, each consumer was assigned exactly 1 partition. This allows for maximum parallel processing of the match events.
4.  **6 Instances:** Started a 6th instance. The describe command revealed that 5 instances each had 1 partition, while the 6th instance was active but assigned 0 partitions. It remained idle. 

**Explanation:** This experiment demonstrates that within a Kafka consumer group, the maximum degree of parallelism is bounded by the number of partitions in the topic. Kafka assigns each partition to exactly one consumer in the group to guarantee order. Therefore, having more consumers than partitions results in idle consumers.
