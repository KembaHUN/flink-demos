# Apache Flink Demos

A curated collection of **Apache Flink** demonstration programs written in Java and built with Apache Maven. The goal of this repository is to gather self-contained, easy-to-follow stream processing examples in one place for learning, experimentation, and quick reference.

## Project Structure

```text
flink-demos/
├── pom.xml
└── src/
    └── main/
        ├── java/
        │   └── hu/
        │       └── demo/
        │           └── flink/
        │               ├── DataStreamJob.java
        │               ├── EvenNumberFilter.java
        │               └── WindowedWordCount.java
        └── resources/
            └── log4j2.properties
```

## Included Demos

All demo jobs live under the `hu.demo.flink` package:

| Demo Class | Description |
| :--- | :--- |
| `hu.demo.flink.DataStreamJob` | Entry-point / baseline Apache Flink DataStream API job template. |
| `hu.demo.flink.EvenNumberFilter` | Demonstrates basic stream filtering by selecting even numbers from an input data stream. |
| `hu.demo.flink.WindowedWordCount` | Demonstrates keyed stream processing and windowed aggregations by counting word occurrences over windows. |

## Prerequisites

Before building and running the demos, make sure you have the following installed:

- **Java Development Kit (JDK)** *(check `pom.xml` for the configured Java version, e.g., JDK 11 or JDK 17)*
- **Apache Maven** 3.x
- **Apache Flink** *(optional — only needed if you want to submit jobs to a local or remote Flink cluster; jobs can also be executed directly from an IDE)*

## Getting Started

### 1. Clone the Repository

```bash
git clone https://github.com/kembahun/flink-demos.git
cd flink-demos
```

### 2. Build the Project

Compile the project and package the application JAR using Maven:

```bash
mvn clean package
```

The built JAR file will be generated inside the `target/` directory.

## Running the Demos

### Option A: Run from an IDE (Recommended for Quick Testing)

1. Open the project as a Maven project in **IntelliJ IDEA**, **VS Code**, or **Eclipse**.
2. Open the desired demo class under `src/main/java/hu/demo/flink/` (for example, `EvenNumberFilter.java` or `WindowedWordCount.java`).
3. Run its `main` method directly.

> **Tip (IntelliJ IDEA):** If Flink dependencies are marked with `<scope>provided</scope>` in `pom.xml`, enable **"Add dependencies with 'provided' scope to classpath"** in your Run Configuration.

### Option B: Submit to a Flink Cluster

Once a Flink cluster is running, submit any demo job by specifying its fully qualified class name with the `-c` flag:

```bash
flink run \
  -c hu.demo.flink.WindowedWordCount \
  target/<your-artifact-id>-<version>.jar
```

Replace `hu.demo.flink.WindowedWordCount` with the class you want to run and update the JAR filename to match the output generated in `target/`.

## Logging

Log output is configured via `src/main/resources/log4j2.properties`. Adjust the log levels in this file if you want more verbose output from Flink or your custom operators during local execution.

## Adding a New Demo

To add another Flink example to this collection:

1. Create a new class with a `main` method under `src/main/java/hu/demo/flink/`.
2. Keep the example focused on a clear Flink concept (e.g., transformations, windowing, state, watermarks, connectors).
3. Verify the build passes with `mvn clean package`.
4. Add a short entry describing the new demo in the **Included Demos** table above.