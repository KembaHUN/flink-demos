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
    │   ├── DataStreamJob.java                   # Flink quickstart skeleton
    │   ├── EvenNumberFilter.java                # Stateless stream filtering (DataGen source)
    │   ├── WindowedWordCount.java               # Stateful 10-second tumbling window word count (socket source)
    │   └── observability/
    │       ├── CpuBoundJob.java                 # Periodic CPU saturation (square-wave load)
    │       ├── BackpressureIoJob.java           # Slow blocking I/O sink & upstream backpressure
    │       ├── DataSkewJob.java                 # 90% hot-key skew & uneven host load
    │       └── StatefulCheckpointJob.java       # Sawtooth keyed state growth, checkpoints & GC pressure
    └── resources/
        └── log4j2.properties
```

## Observability Demos

The jobs under `hu.demo.flink.observability` isolate common distributed bottlenecks so you can correlate Flink's internal logical metrics with underlying physical host/container telemetry:

| Demo Job | Simulated Bottleneck | Key Logical Metrics (Flink) | Key Physical Metrics (Host / cAdvisor) |
| :--- | :--- | :--- | :--- |
| `CpuBoundJob` | Periodic CPU saturation | `busyTimeMsPerSecond`, `numRecordsInPerSecond`, custom `cpu_burn_processed_records` | Container CPU usage, CFS CPU throttling |
| `BackpressureIoJob` | Slow external I/O sink | `backPressuredTimeMsPerSecond`, `outPoolUsage`, `busyTimeMsPerSecond` | Near-zero CPU usage despite high logical `busyTime` |
| `DataSkewJob` | Hot-key partitioning (90/10) | Per-subtask `busyTimeMsPerSecond` & `numRecordsInPerSecond` | Asymmetric CPU & network ingress across TaskManagers |
| `StatefulCheckpointJob` | Growing keyed state & GC | `lastCheckpointSize`, `lastCheckpointDuration`, JVM GC time | Working-set memory (RSS), periodic checkpoint disk/network I/O |

### Build & Run

Build the fat JAR once:

```bash
mvn clean package
```

Submit any observability demo job explicitly via `-c`:

```bash
flink run -c hu.demo.flink.observability.CpuBoundJob target/flink-demos-1.0.jar
flink run -c hu.demo.flink.observability.BackpressureIoJob target/flink-demos-1.0.jar
flink run -c hu.demo.flink.observability.DataSkewJob target/flink-demos-1.0.jar
flink run -c hu.demo.flink.observability.StatefulCheckpointJob target/flink-demos-1.0.jar
```
