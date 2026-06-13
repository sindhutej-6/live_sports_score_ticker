# Live Sports Score Ticker with Apache Kafka

A real-time sports score ticker built using Apache Kafka, Python, and FastAPI.

## Setup Instructions

This project is fully containerized and can be run with a single command.

1.  Make sure you have Docker and Docker Compose installed.
2.  Run the following command from the root of the repository:

    ```bash
    docker-compose up --build -d
    ```

3.  The services will start, and the `init-kafka` container will automatically create the necessary topics.
4.  Wait about 15-30 seconds for the Kafka broker to become fully healthy and the producer to start sending data.
5.  Access the web UI at [http://localhost:8080](http://localhost:8080)
6.  Access the API endpoints:
    *   `/scores`: [http://localhost:8080/scores](http://localhost:8080/scores)
    *   `/alerts`: [http://localhost:8080/alerts](http://localhost:8080/alerts)
    *   `/lag`: [http://localhost:8080/lag](http://localhost:8080/lag)

## Topic Partition Design Rationale

*   **`match-events` (5 partitions)**: This topic handles the high-volume stream of all general match events. Using 5 partitions allows us to potentially scale out to 5 parallel consumer instances, each processing events for a different match independently. Since we are using `match_id` as the message key, Kafka guarantees that all events for a specific match go to the same partition, preserving causal ordering per match.
*   **`score-updates` (5 partitions)**: Designed to hold processed state updates, retaining the same level of parallelism as the raw events topic.
*   **`match-alerts` (1 partition)**: This topic handles critical, high-priority events (e.g., goals). By using only 1 partition, Kafka provides a strict, global ordering guarantee across all matches. This ensures that a "timeline of global alerts" is consistent for any consumer reading from this topic, at the trade-off of limiting parallel consumption to a single instance.
