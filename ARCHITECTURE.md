# Architecture Deep-Dive — Chicago Crime Streaming Pipeline

> This document explains **how the system is built**, **why each design decision was made**, and **what happens at every step** when data flows through the pipeline. It complements the project README which only covers setup commands.

---

## Table of Contents

1. [System Overview](#1-system-overview)
2. [Component Map](#2-component-map)
3. [Infrastructure Layer (Docker)](#3-infrastructure-layer-docker)
4. [Data Layer — What Gets Sent](#4-data-layer--what-gets-sent)
5. [Kafka Producer — Deep Dive](#5-kafka-producer--deep-dive)
6. [Apache Kafka — Message Bus](#6-apache-kafka--message-bus)
7. [PyFlink Streaming Job — Deep Dive](#7-pyflink-streaming-job--deep-dive)
   - 7.1 Execution Environment
   - 7.2 Source & Deserialization
   - 7.3 Watermark Strategy (critical)
   - 7.4 Keying
   - 7.5 Tumbling Window
   - 7.6 Window Aggregation
   - 7.7 Sinks
8. [Event Time vs Processing Time](#8-event-time-vs-processing-time)
9. [Watermarks — The Core Concept](#9-watermarks--the-core-concept)
10. [End-to-End Data Flow Diagram](#10-end-to-end-data-flow-diagram)
11. [Design Decisions & Trade-offs](#11-design-decisions--trade-offs)
12. [Dashboard Integration](#12-dashboard-integration)

---

## 1. System Overview

The streaming pipeline replays the 2023 Chicago crime dataset through an event-driven architecture that mirrors a real production system:

```
Parquet file  →  Kafka Producer  →  Kafka Topic  →  Flink Job  →  JSONL files  →  Dashboard
(historical       (simulates         (message         (real-time    (aggregated     (Dash tab)
 dataset)          live feed)          bus)            compute)      results)
```

The pipeline answers one question per 5-minute window: **"For each police district, how many incidents occurred, how many led to an arrest, and how many were domestic?"**

---

## 2. Component Map

```
┌─────────────────────────────────────────────────────────────────────┐
│  Host machine (conda env: cit652)                                   │
│                                                                     │
│  producer.py ──────────────────────────────────────────────────►   │
│  (Python process)        publishes JSON records                     │
│                          with event timestamps                      │
└──────────────────────────────┬──────────────────────────────────────┘
                               │  localhost:9092
┌──────────────────────────────▼──────────────────────────────────────┐
│  Docker Compose                                                     │
│                                                                     │
│  ┌────────────┐    ┌────────────────────────────────┐              │
│  │ ZooKeeper  │◄───│  Kafka Broker (cp-kafka 7.5.0) │              │
│  │ port 2181  │    │  Topic: crime-events-raw       │              │
│  └────────────┘    │  1 partition, RF=1             │              │
│                    └────────────────────────────────┘              │
│                                         │                           │
│  ┌─────────────────┐                    │ (reference only)         │
│  │  Kafka UI       │                    │                           │
│  │  port 8080      │                    │                           │
│  └─────────────────┘                    │                           │
│                                         │                           │
│  ┌──────────────────────────────────────┘                          │
│  │  Flink cluster (flink 1.20) — for UI reference                  │
│  │  JobManager port 8081 / TaskManager                             │
│  └──────────────────────────────────────────────────────────────── │
└─────────────────────────────────────────────────────────────────────┘
                               ▲
                               │  localhost:9092
┌──────────────────────────────┴──────────────────────────────────────┐
│  flink_job.py  (PyFlink 2.0.0, runs its own embedded JVM)          │
│  (Python process + JVM)                                             │
│                                                                     │
│  Reads → Deserializes → Keys → Windows → Aggregates → Writes       │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                    outputs/streaming/window_results/
                               │
┌──────────────────────────────▼──────────────────────────────────────┐
│  dashboard.py  (Dash server, port 8050)                             │
│  Reads completed .jsonl files → renders Streaming tab              │
└─────────────────────────────────────────────────────────────────────┘
```

> **Note:** `flink_job.py` uses PyFlink 2.0.0 in **embedded local mode** — it starts its own JVM internally and does not submit jobs to the Docker Flink cluster. The Docker Flink cluster (port 8081) is provided for UI reference and optional manual submission.

---

## 3. Infrastructure Layer (Docker)

File: [`streaming/docker-compose.yml`](streaming/docker-compose.yml)

### Services

| Service | Image | Port | Role |
|---|---|---|---|
| `zookeeper` | confluentinc/cp-zookeeper:7.5.0 | 2181 | Kafka metadata coordination |
| `kafka` | confluentinc/cp-kafka:7.5.0 | 9092 | Message broker |
| `kafka-ui` | provectuslabs/kafka-ui | 8080 | Web UI for inspecting topics |
| `flink-jobmanager` | flink:1.20-scala_2.12 | 8081 | Flink Job Manager (UI only) |
| `flink-taskmanager` | flink:1.20-scala_2.12 | — | Flink Task Manager |

### Why Confluent Kafka (not Apache Kafka directly)?

Confluent's Kafka Docker image includes pre-tuned defaults, a working ZooKeeper integration, and the Confluent CLI tools (`kafka-topics`, `kafka-console-consumer`, etc.) which simplify topic inspection during development.

### Kafka Topic Configuration

```
Topic: crime-events-raw
Partitions: 1
Replication factor: 1
```

**Why 1 partition?** For a single-machine development environment with one producer, one partition is sufficient. The Flink job is set to `parallelism=1` to match — if you use more partitions, increase Flink parallelism proportionally (one reader per partition).

---

## 4. Data Layer — What Gets Sent

Each Kafka message carries exactly **8 fields** — the 7 columns Flink's schema needs plus the human-readable timestamp:

```json
{
  "ID":           "12941696",
  "Primary Type": "MOTOR VEHICLE THEFT",
  "arrest_flag":  0,
  "domestic_flag": 0,
  "District":     "3",
  "hour":         21,
  "timestamp":    "2023-01-03 19:00:00"
}
```

Extra columns from the raw dataset (`Community Area`, `Beat`, `Ward`, `FBI Code`, etc.) are deliberately **excluded**. This matters because:

1. `Community Area` (and others) can be `NaN` in pandas. Python's `json.dumps` serializes `float('nan')` as the token `NaN`, which is not valid JSON. Jackson (Flink's JSON parser) rejects the entire message rather than ignoring the field. Sending only the fields we use eliminates the problem entirely.
2. Smaller messages reduce Kafka network overhead.

Additionally, each Kafka record's **metadata timestamp** (`timestamp_ms`) is set to the crime's event time — this is what drives Flink's watermarks (explained in section 9).

---

## 5. Kafka Producer — Deep Dive

File: [`streaming/producer.py`](streaming/producer.py)

### What it does

```
Parquet file  →  sort by Date_parsed  →  for each row: sleep(gap/speed) → send to Kafka
```

The producer **simulates a live feed** from a historical file. Crimes happened months apart in real time; the `--speed` multiplier compresses that timeline. At `--speed 2000`, 5 minutes of crime activity plays back in 0.15 real seconds.

### Key implementation details

**1. Column selection at read time**
```python
SCHEMA_COLS = ['ID', 'Primary Type', 'arrest_flag', 'domestic_flag', 'District', 'hour']
df = pd.read_parquet(PARQUET_PATH, columns=SCHEMA_COLS + ['Date_parsed'])
```
Pyarrow's column pruning reads only what is needed from the Parquet file, saving memory.

**2. Chronological ordering**
```python
df = df.sort_values('Date_parsed').reset_index(drop=True)
```
Records are sent oldest-first so that Flink's event-time windows see events arrive in roughly ascending order. Out-of-order tolerance (10 s) handles the small amount of disorder in real data.

**3. NaN safety**
```python
record = {k: (None if pd.isna(v) else v) for k, v in record.items()}
```
`pd.isna()` catches Python `float('nan')`, `numpy.float64(nan)`, and `pandas.NA` in one check. Any missing value becomes JSON `null`.

**4. Timing simulation**
```python
gap_seconds = (row['Date_parsed'] - prev_ts).total_seconds()
sleep_time  = gap_seconds / speed
if 0 < sleep_time < 5:
    time.sleep(sleep_time)
```
The 5-second cap prevents long sleeps when there are multi-hour gaps in the data (e.g., quiet overnight periods).

**5. Kafka event timestamp (critical)**
```python
ts_ms = int(row['Date_parsed'].timestamp() * 1000)
producer.send(topic, value=record, timestamp_ms=ts_ms)
```
This embeds the crime's actual event time directly into the **Kafka record header**, not just the JSON payload. Flink reads this metadata field to drive event-time watermarks — without parsing the JSON at all. This is the mechanism that makes event-time windowing work reliably (see section 9).

---

## 6. Apache Kafka — Message Bus

Kafka acts as a **durable, ordered, replayable buffer** between the producer and Flink. Key properties used here:

| Property | Value | Effect |
|---|---|---|
| Ordering | Per-partition FIFO | Records from one producer arrive at Flink in send order |
| Offset tracking | Consumer group commits | Flink checkpoints its read position; restarts safely resume |
| Retention | Default (7 days) | The pipeline can be replayed without re-running the producer |
| `timestamp_ms` | Set to event time | Flink reads this without JSON parsing for watermarks |

### Consumer group

Flink uses consumer group `flink-crime-group-v2`. Consumer groups persist committed offsets in Kafka's internal `__consumer_offsets` topic. When Flink checkpoints, it commits the offset up to which it has successfully processed, enabling **exactly-once** restarts.

---

## 7. PyFlink Streaming Job — Deep Dive

File: [`streaming/flink_job.py`](streaming/flink_job.py)

### 7.1 Execution Environment

```python
env = StreamExecutionEnvironment.get_execution_environment()
env.set_python_executable(sys.executable)   # use conda env's Python
env.set_parallelism(1)
env.enable_checkpointing(30_000)            # checkpoint every 30 s
```

`get_execution_environment()` in PyFlink 2.0 returns a **local mini-cluster** environment — Flink starts its own JVM inside the Python process. There is no need to deploy to a cluster for development.

**Why `set_python_executable`?** Flink's JVM spawns sub-processes for Python operators. Without this, it uses the system `python`, which likely lacks the `pyflink` package. Explicitly setting `sys.executable` forces it to use the same conda environment.

**Why `parallelism=1`?** The topic has 1 partition. Flink splits partitions across reader tasks. With `parallelism=2` and 1 partition, one reader gets the partition (has data, generates watermarks) and the other reader is idle (no data, watermark stays at `Long.MIN_VALUE`). The global watermark = min of all reader watermarks, so it never advances and no window ever fires. `parallelism=1` means exactly one reader handles the one partition.

### 7.2 Source & Deserialization

```python
source = (KafkaSource.builder()
          .set_bootstrap_servers('localhost:9092')
          .set_topics('crime-events-raw')
          .set_group_id('flink-crime-group-v2')
          .set_starting_offsets(KafkaOffsetsInitializer.latest())
          .set_value_only_deserializer(
              JsonRowDeserializationSchema.builder()
              .type_info(ROW_TYPE).build()
          ).build())
```

**`KafkaSource`** (Flink connector) reads from Kafka using the new Source API introduced in Flink 1.14+. It supports:
- Exactly-once via Kafka offset + Flink checkpoint coordination
- Dynamic partition discovery
- Fine-grained watermark generation per partition

**`JsonRowDeserializationSchema`** uses Jackson to parse each message's JSON value into a Flink `Row`. It maps JSON fields **by name** to Row fields, so extra fields in the JSON are silently ignored. The schema is:

```
Index  Field          Type
  0    ID             STRING
  1    Primary Type   STRING
  2    arrest_flag    INT
  3    domestic_flag  INT
  4    District       STRING
  5    hour           INT
  6    timestamp      STRING
```

**`latest()` offset** — Flink registers at the current end of the topic when the consumer group is new. This ensures it only processes records sent **after** `flink_job.py` starts, guaranteeing those records have event timestamps in their `timestamp_ms` header. Old records (without correct timestamps) are skipped.

### 7.3 Watermark Strategy (critical)

```python
wm_strategy = (WatermarkStrategy
               .for_bounded_out_of_orderness(Duration.of_seconds(10))
               .with_idleness(Duration.of_seconds(5)))

stream = env.from_source(source, wm_strategy, 'Kafka-Crime-Source')
```

This is the most important piece of the pipeline. See section 9 for the full explanation. In short:

- `for_bounded_out_of_orderness(10s)` — watermark = max seen event time − 10 seconds. Tolerates records arriving up to 10 seconds out of order.
- `.with_idleness(5s)` — if a partition sends no data for 5 seconds, it is marked idle and excluded from watermark computation, preventing idle sources from stalling windows.
- The strategy is passed to `from_source()` (not `assign_timestamps_and_watermarks()`) so Flink uses the **Kafka record's `timestamp_ms`** metadata directly, without any Python processing. This is a pure Java-side operation.

**Why not a Python `TimestampAssigner`?** In PyFlink 2.0, a Python `TimestampAssigner` runs inside an Apache Beam gRPC subprocess. The JVM sends records to the Python process, which parses the timestamp and returns `(Row, Long)` tuples. While this architecture works for data transformations, it introduces a subtle problem: the JVM-side watermark generator needs to observe the `Long` timestamps **as records flow through the operator graph**, but the Beam gRPC boundary delays and batches records. In practice, the Java window operator never receives advancing watermarks and windows never fire.

The solution is to embed the event time in the Kafka record header and let Flink's Java-native `RecordTimestampAssigner` extract it, bypassing Python entirely.

### 7.4 Keying

```python
stream.key_by(lambda row: str(row[4]))   # row[4] = District
```

`key_by` partitions the stream so that all events from the same district go to the same window operator instance. This is required for per-district aggregation.

`row[4]` is the `District` field. It arrives as a string (e.g., `"3"`, `"22"`) from the JSON deserializer.

With `parallelism=1`, all keys go to the same task. If parallelism were increased, Flink would route each key to a consistent task instance using hash partitioning.

### 7.5 Tumbling Window

```python
.window(TumblingEventTimeWindows.of(Time.minutes(5)))
```

A **tumbling window** is a fixed-size, non-overlapping time bucket. Every 5 minutes of event time is a separate window. Windows never overlap, so each event belongs to exactly one window.

```
Event time →

   00:00    00:05    00:10    00:15
     │        │        │        │
  [  W1   ][  W2   ][  W3   ]...
```

The window fires (i.e., `WindowAggregator.process()` is called) when the **watermark** passes the window's end time. This is why event-time correctness matters: windows fire based on the actual crime timestamps, not when the computer processes the record.

### 7.6 Window Aggregation

```python
class WindowAggregator(ProcessWindowFunction):
    def process(self, key, context, elements):
        total = arrests = domestic = 0
        for e in elements:
            total    += 1
            arrests  += int(e[2])   # arrest_flag
            domestic += int(e[3])   # domestic_flag
        ts = datetime.datetime.utcfromtimestamp(
                 context.window().start / 1000).isoformat()
        yield json.dumps({
            'window_start': ts,
            'district':     key,
            'total':        total,
            'arrests':      arrests,
            'domestic':     domestic,
            'arrest_rate':  round(arrests / total, 4) if total > 0 else 0,
        })
```

`ProcessWindowFunction` gives access to all elements in the window and the window's metadata (start/end timestamps). It fires **once per (key, window)** pair — once per district, per 5-minute window.

`context.window().start` returns the epoch-millisecond start of the window. Dividing by 1000 gives epoch-seconds for `datetime.utcfromtimestamp`.

The output is a single JSON string per window result (yielded, not returned — Flink collects from the generator).

### 7.7 Sinks

**Print sink** (`aggregated.print()`) — writes results to the JVM's stdout for live console monitoring.

**FileSink** — writes completed window results to disk:

```python
FileSink.for_row_format(
    base_path='outputs/streaming/window_results',
    encoder=Encoder.simple_string_encoder())
.with_rolling_policy(RollingPolicy.default_rolling_policy())
```

FileSink uses Flink's **two-phase commit** protocol tied to checkpoints:
1. Records are written to hidden `.inprogress` files during processing.
2. On checkpoint completion, files are renamed to their final name (`part-*.jsonl`).

This ensures that completed files contain only fully processed, committed data. The dashboard reads only `*.jsonl` files (not `.inprogress`) to avoid reading partial results.

Output directory structure:
```
outputs/streaming/window_results/
└── 2026-06-09--20/              ← date-hour bucket (created by FileSink)
    ├── part-abc123-0.jsonl      ← completed file
    ├── part-abc123-1.jsonl      ← completed file
    └── .part-abc123-2.jsonl.inprogress.xxx  ← in-flight
```

---

## 8. Event Time vs Processing Time

Understanding the difference is fundamental to why this pipeline is designed the way it is.

| Dimension | Event Time | Processing Time |
|---|---|---|
| Definition | When the crime actually happened | When Flink processed the record |
| Source | `Date_parsed` column → Kafka `timestamp_ms` | System wall clock |
| Example | `2023-01-08 11:13:00` | `2026-06-09 20:21:00` |
| Window semantics | Windows reflect real-world time buckets | Windows reflect computation time |
| Correctness | Correct even with delayed/out-of-order data | Incorrect if data is delayed |
| Requires | Watermarks to signal "no earlier events coming" | Nothing extra |

This pipeline uses **event time** because:
- The producer replays historical data at 2000× speed. A record sent at 20:21:00 wall-clock time might represent a crime at 11:13:00 event time.
- Without event time, all crimes would aggregate into the same "current" windows regardless of when they happened, making the analysis meaningless.

---

## 9. Watermarks — The Core Concept

A **watermark** is Flink's answer to the question: *"How do I know when I've seen all events for a given time period?"*

In a real streaming system, events can arrive late due to network delays, retries, or producer backpressure. Flink needs a mechanism to decide when it's safe to close a time window and emit results.

### How watermarks work

```
Events arriving at Flink (sorted by event time):
  [11:03] [11:07] [11:04] [11:08] [11:06] [11:12] ...

Max event time seen so far: 11:12
Out-of-orderness tolerance: 10 seconds

Current watermark = 11:12 - 10s = 11:02

Any window ending at or before 11:02 is now safe to fire.
```

The watermark says: *"I guarantee no event with timestamp ≤ watermark will arrive in the future."*

### BoundedOutOfOrderness strategy

```python
WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10))
```

The formula is:

```
watermark(t) = max(event_time_seen_up_to_t) - 10 seconds
```

Every time a new record arrives with a higher event time, the watermark advances. When the watermark passes the end of a window (e.g., 11:05:00), Flink fires that window.

### Why the Kafka `timestamp_ms` approach

The watermark generator must receive each record's event time as it flows through the Java operator graph. With PyFlink:

- **Wrong approach** (Python `TimestampAssigner`): Records cross the JVM ↔ Python gRPC boundary twice. Watermarks from the Python side are not correctly propagated back to Java's window operator in time. Windows never fire.

- **Correct approach** (Kafka `timestamp_ms`): The producer embeds the event time in the Kafka record header before sending. Flink reads this at the Java Kafka connector level — before any Python code runs. Watermarks are generated and propagated entirely in Java.

```
Producer                   Kafka               Flink (Java)
   │                         │                      │
   │  send(value=json,        │                      │
   │       timestamp_ms=      │                      │
   │       1672923780000) ───►│                      │
   │                         │  poll() ─────────────►│
   │                         │    record.timestamp() │
   │                         │    = 1672923780000    │
   │                         │◄─────────────────────│
   │                         │            watermark advances
   │                         │            window fires ✓
```

### Watermark and window firing example

```
Producer sends (event times):
  2023-01-01 00:00:10  → watermark = 00:00:00
  2023-01-01 00:01:30  → watermark = 00:01:20
  2023-01-01 00:03:00  → watermark = 00:02:50
  2023-01-01 00:05:15  → watermark = 00:05:05  ← passes 00:05:00
                                                  WINDOW 00:00:00–00:05:00 FIRES
  2023-01-01 00:10:20  → watermark = 00:10:10  ← passes 00:10:00
                                                  WINDOW 00:05:00–00:10:00 FIRES
```

---

## 10. End-to-End Data Flow Diagram

```
┌────────────────────────────────────────────────────────────────────────┐
│                         producer.py                                    │
│                                                                        │
│  crimes_clean.parquet                                                  │
│       │                                                                │
│       ▼                                                                │
│  pd.read_parquet(columns=[ID, Primary Type, arrest_flag,              │
│                            domestic_flag, District, hour,              │
│                            Date_parsed])                               │
│       │                                                                │
│       ▼                                                                │
│  sort_values('Date_parsed')   ← chronological order                   │
│       │                                                                │
│  for each row:                                                         │
│    record = {7 schema fields + 'timestamp': str(Date_parsed)}         │
│    pd.isna() → None  ← NaN safety                                     │
│    ts_ms = Date_parsed.timestamp() * 1000                             │
│    sleep(gap / speed)  ← time simulation                              │
│    producer.send(topic, value=record, timestamp_ms=ts_ms)             │
│           │                                                            │
└───────────┼────────────────────────────────────────────────────────────┘
            │
            ▼  JSON bytes + timestamp_ms metadata
┌───────────────────────────────┐
│   Kafka Topic: crime-events-raw                                       │
│   Partition 0                                                         │
│                                                                        │
│   Offset  timestamp_ms          value                                 │
│   14526   1672923180000  {"ID":"12941696","District":"3",...}         │
│   14527   1672923180000  {"ID":"12940012","District":"19",...}        │
│   14528   1672923300000  {"ID":"12941003","District":"7",...}         │
│   ...                                                                  │
└───────────────────────────────────┬───────────────────────────────────┘
                                    │ KafkaSource.poll()
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│                         flink_job.py                                   │
│                                                                        │
│  ┌──────────────────────────────────────────────────────┐             │
│  │ Task: Source + key_by                                │             │
│  │                                                      │             │
│  │  KafkaSource                                         │             │
│  │    ├─ reads record bytes from Kafka                  │             │
│  │    ├─ JsonRowDeserializationSchema → Row(7 fields)   │             │
│  │    └─ WatermarkStrategy reads timestamp_ms           │             │
│  │         watermark = max(ts_ms) - 10s                 │             │
│  │                    │                                 │             │
│  │  key_by(row[4])   ─┘ hash by District               │             │
│  │    → keyed records routed by district                │             │
│  └──────────────────────────────────────────────────────┘             │
│                         │  (local channel, parallelism=1)             │
│                         ▼                                              │
│  ┌──────────────────────────────────────────────────────┐             │
│  │ Task: TumblingEventTimeWindows + Sinks               │             │
│  │                                                      │             │
│  │  WindowOperator (Java)                               │             │
│  │    ├─ buffers records per (district, window)         │             │
│  │    ├─ on watermark > window_end: fire window         │             │
│  │    └─ calls WindowAggregator.process(key, elems)     │             │
│  │                    │                                 │             │
│  │  WindowAggregator (Python, via Beam gRPC)            │             │
│  │    ├─ counts total / arrests / domestic              │             │
│  │    └─ yields JSON string                             │             │
│  │                    │                                 │             │
│  │  Print sink ───────┤                                 │             │
│  │  FileSink ─────────┘                                 │             │
│  └──────────────────────────────────────────────────────┘             │
└───────────────────────────────────────────────────────────────────────-┘
            │
            ▼  .jsonl files (on checkpoint commit)
┌──────────────────────────────────────────┐
│  outputs/streaming/window_results/       │
│  └── 2026-06-09--20/                     │
│      ├── part-abc-0.jsonl               │
│      └── part-abc-1.jsonl               │
└──────────────────────────────────────────┘
            │
            ▼  glob + json.loads
┌──────────────────────────────────────────┐
│  dashboard.py (Streaming tab)            │
│  ├─ Area chart: incidents over time      │
│  ├─ Bar chart: incidents by district     │
│  ├─ Heatmap: arrest rate district×hour   │
│  └─ Table: latest 50 window results      │
└──────────────────────────────────────────┘
```

---

## 11. Design Decisions & Trade-offs

### Why PyFlink 2.0 (local) instead of submitting to the Docker Flink cluster?

The Docker Flink cluster runs **Flink 1.20** and the Python environment is the conda `cit652` env. Submitting a PyFlink job to a Docker Flink cluster requires:
- Packaging the Python environment into a zip or Docker image
- Ensuring PyFlink connector JARs are present in the cluster

For a development/course project, running PyFlink 2.0 locally (embedded JVM) is simpler and produces identical results. The Docker Flink cluster (port 8081) is kept for UI/monitoring reference.

### Why 1 partition instead of multiple?

Multiple partitions would allow higher throughput and true parallelism. With 1 partition and `parallelism=1`:

- One reader → one watermark source → deterministic window firing
- No idle-reader watermark stalling (a subtle Flink bug that prevents windows from firing when `parallelism > partitions`)

For production scale, increase partitions and parallelism together.

### Why `latest()` offset instead of `earliest()`?

Old messages in the topic may have been written by a previous producer run **without** `timestamp_ms` set to event time (using wall-clock time instead). Those messages would push the watermark to the current date (June 2026), causing all subsequent Jan 2023 event-time records to be treated as extremely late data and dropped.

`latest()` with a new consumer group (`flink-crime-group-v2`) ensures Flink only reads messages produced **after** the current job start — messages that were written by the fixed producer with correct event timestamps.

### Why `ProcessWindowFunction` instead of `AggregateFunction`?

`AggregateFunction` is more memory-efficient for large windows (incremental aggregation). `ProcessWindowFunction` buffers all window elements but gives access to the window object (`context.window().start`), which is needed to include `window_start` in the output.

For 5-minute windows with hundreds of records per district, the memory difference is negligible.

### Why store results as JSONL instead of a live Kafka topic?

The dashboard is a **static snapshot** viewer — it reads completed files at startup. A live Kafka → dashboard streaming connection would require a WebSocket-based approach (e.g., Dash callbacks with Kafka consumer). JSONL files are simpler and sufficient for post-hoc analysis.

---

## 12. Dashboard Integration

File: [`scripts/dashboard.py`](scripts/dashboard.py)

The dashboard reads streaming results at **startup time** (not continuously). It finds all completed `.jsonl` files recursively:

```python
parts = glob.glob('outputs/streaming/window_results/**/*.jsonl', recursive=True)
# Skip .inprogress files (hidden, start with '.')
parts = [f for f in parts if not os.path.basename(f).startswith('.')]
```

Results are loaded into a `pandas.DataFrame` and used to build:

| Chart | What it shows |
|---|---|
| Area chart | Total incidents per 5-minute window, all districts combined |
| Bar chart | Top 10 districts by total incident count, colored by arrest rate |
| Heatmap | Arrest rate for each (district, hour-of-day) pair from all windows |
| Table | Latest 50 window records, sortable and filterable |

To refresh results after the Flink job has run longer, restart the dashboard process:

```bash
python scripts/dashboard.py
```

---

## Quick-Start Checklist

```bash
# 1. Start infrastructure
cd streaming
docker compose up -d

# 2. Start Flink FIRST (registers at latest offset)
conda activate cit652
python streaming/flink_job.py &

# 3. Wait ~5 seconds for Flink to reach RUNNING state, then start producer
python streaming/producer.py --speed 2000

# 4. Watch results appear
ls outputs/streaming/window_results/*/

# 5. Open dashboard
python scripts/dashboard.py
# → http://localhost:8050  (Streaming tab)
```

Results begin appearing within seconds. At `--speed 2000`, one full year of 2023 Chicago crime data (≈200K records) replays in roughly 2 minutes of real time.
