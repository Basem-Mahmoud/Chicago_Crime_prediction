"""
PyFlink streaming job — consumes crime events from Kafka, computes
5-minute tumbling-window aggregates, writes results to a file sink.

Prerequisites:
    cd streaming && docker compose up -d
    python producer.py &      # start feeding records first

Run:
    conda activate cit652
    python flink_job.py
"""
import os
import json

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaOffsetsInitializer
)
from pyflink.datastream.formats.json import JsonRowDeserializationSchema
from pyflink.common import Types, WatermarkStrategy, Duration, Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.datastream.functions import ProcessWindowFunction

KAFKA_BOOTSTRAP = 'localhost:9092'
INPUT_TOPIC     = 'crime-events-raw'
OUTPUT_DIR      = os.path.join(os.path.dirname(__file__), '../outputs/streaming')
os.makedirs(OUTPUT_DIR, exist_ok=True)


# ── Schema ──────────────────────────────────────────────────────────────────
ROW_TYPE = Types.ROW_NAMED(
    ['ID', 'Primary Type', 'arrest_flag', 'domestic_flag',
     'District', 'hour', 'timestamp'],
    [Types.STRING(), Types.STRING(), Types.INT(), Types.INT(),
     Types.STRING(), Types.INT(), Types.STRING()]
)


class CrimeTimestampAssigner(TimestampAssigner):
    """Extract event time from the 'timestamp' field (ISO string)."""
    def extract_timestamp(self, value, record_timestamp):
        import datetime
        ts_str = value['timestamp'] if isinstance(value, dict) else str(value.timestamp)
        try:
            dt = datetime.datetime.fromisoformat(ts_str)
            return int(dt.timestamp() * 1000)
        except Exception:
            return record_timestamp


class WindowAggregator(ProcessWindowFunction):
    """Compute per-district counts in each 5-min window."""
    def process(self, key, context, elements):
        total = 0
        arrests = 0
        domestic = 0
        window_start = context.window().start
        for e in elements:
            total    += 1
            arrests  += int(e[3])   # arrest_flag
            domestic += int(e[4])   # domestic_flag

        import datetime
        ts = datetime.datetime.utcfromtimestamp(window_start / 1000).isoformat()
        result = {
            'window_start': ts,
            'district':     key,
            'total':        total,
            'arrests':      arrests,
            'domestic':     domestic,
            'arrest_rate':  round(arrests / total, 4) if total > 0 else 0,
        }
        yield json.dumps(result)


def build_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    env.enable_checkpointing(30_000)

    # ── Source: Kafka ────────────────────────────────────────────────────────
    source = (KafkaSource.builder()
              .set_bootstrap_servers(KAFKA_BOOTSTRAP)
              .set_topics(INPUT_TOPIC)
              .set_group_id('flink-crime-group')
              .set_starting_offsets(KafkaOffsetsInitializer.earliest())
              .set_value_only_deserializer(
                  JsonRowDeserializationSchema.builder()
                  .type_info(ROW_TYPE)
                  .build()
              )
              .build())

    watermark_strategy = (WatermarkStrategy
                          .for_bounded_out_of_orderness(Duration.of_seconds(10))
                          .with_timestamp_assigner(CrimeTimestampAssigner()))

    stream = env.from_source(source, watermark_strategy, 'Kafka-Crime-Source')

    # ── Transform: 5-min tumbling window per district ────────────────────────
    aggregated = (stream
                  .key_by(lambda row: str(row[4]))      # District field
                  .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                  .process(WindowAggregator(), Types.STRING()))

    # ── Sink: print + file ───────────────────────────────────────────────────
    aggregated.print()
    aggregated.write_as_text(OUTPUT_DIR + '/window_results', write_mode='OVERWRITE')

    env.execute('Chicago-Crime-Streaming-Aggregation')


if __name__ == '__main__':
    build_job()
