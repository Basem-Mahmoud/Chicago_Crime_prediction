# Part 05 — Real-Time Streaming with Kafka & Flink

## Start the infrastructure
```bash
cd streaming
docker compose up -d
# Wait ~30 seconds for Kafka to be ready
```

## Run the producer (in one terminal)
```bash
conda activate cit652
cd "Advanced big data/streaming"
python producer.py --speed 500     # replay at 500x real-time
```

## Run the Flink job (in another terminal)
```bash
conda activate cit652
cd "Advanced big data/streaming"
python flink_job.py
```

## Monitor
- Kafka UI  → http://localhost:8080  (see messages in crime-events-raw)
- Flink UI  → http://localhost:8081  (see running job)
- Results   → outputs/streaming/window_results/

## What the pipeline does
1. `producer.py` reads the cleaned parquet, sorts by timestamp, publishes
   each incident as a JSON message to the `crime-events-raw` Kafka topic.
2. `flink_job.py` consumes from `crime-events-raw`, groups by district,
   applies 5-minute tumbling event-time windows, and computes:
   - Total incidents per district per window
   - Arrest count and rate
   - Domestic incident count
   Results are written to `outputs/streaming/window_results/`.

## Stop everything
```bash
docker compose down
```
