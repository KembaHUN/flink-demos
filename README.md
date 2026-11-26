# Apache Flink Demos

A collection of demonstration Apache Flink 2.3.0 DataStream API programs built with Java and Maven.

## Prerequisites

- **Java 17**
- **Apache Maven 3.x**
- A running **Apache Flink 2.3.0** cluster (local standalone cluster or Docker)
- **Netcat (`nc`)** for feeding input to the `WindowedWordCount` demo

## Project Structure

```text
flink-demos/
├── pom.xml
└── src/main/
    ├── java/hu/demo/flink/
    │   ├── DataStreamJob.java       # Flink quickstart skeleton
    │   ├── EvenNumberFilter.java    # Stateless stream filtering (DataGen source)
    │   └── WindowedWordCount.java   # Stateful 10-second tumbling window word count (socket source)
    └── resources/
        └── log4j2.properties