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
import sys
import json
import datetime

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaOffsetsInitializer
)
from pyflink.datastream.connectors.file_system import FileSink, OutputFileConfig, RollingPolicy
from pyflink.datastream.formats.json import JsonRowDeserializationSchema
from pyflink.common import Types, WatermarkStrategy, Duration, Time, Encoder
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.datastream.functions import ProcessWindowFunction

KAFKA_BOOTSTRAP = 'localhost:9092'
INPUT_TOPIC     = 'crime-events-raw'
OUTPUT_DIR      = os.path.join(os.path.dirname(__file__), '../outputs/streaming')
os.makedirs(OUTPUT_DIR, exist_ok=True)

PYTHON_EXEC = sys.executable

# Indices: 0=ID 1=Primary Type 2=arrest_flag 3=domestic_flag 4=District 5=hour 6=timestamp
ROW_TYPE = Types.ROW_NAMED(
    ['ID', 'Primary Type', 'arrest_flag', 'domestic_flag',
     'District', 'hour', 'timestamp'],
    [Types.STRING(), Types.STRING(), Types.INT(), Types.INT(),
     Types.STRING(), Types.INT(), Types.STRING()]
)


class WindowAggregator(ProcessWindowFunction):
    """Compute per-district counts in each 5-min tumbling window."""
    def process(self, key, context, elements):
        total = arrests = domestic = 0
        window_start = context.window().start
        for e in elements:
            total    += 1
            arrests  += int(e[2])   # arrest_flag
            domestic += int(e[3])   # domestic_flag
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
    env.set_python_executable(PYTHON_EXEC)
    env.set_parallelism(1)
    env.enable_checkpointing(30_000)

    # Watermark strategy: use Kafka record timestamp (set by producer to event time).
    # Pure Java-side — no Python Beam gRPC round-trip for watermarks.
    wm_strategy = (WatermarkStrategy
                   .for_bounded_out_of_orderness(Duration.of_seconds(10))
                   .with_idleness(Duration.of_seconds(5)))

    source = (KafkaSource.builder()
              .set_bootstrap_servers(KAFKA_BOOTSTRAP)
              .set_topics(INPUT_TOPIC)
              .set_group_id('flink-crime-group-v2')
              .set_starting_offsets(KafkaOffsetsInitializer.latest())
              .set_value_only_deserializer(
                  JsonRowDeserializationSchema.builder()
                  .type_info(ROW_TYPE)
                  .build()
              )
              .build())

    # Watermarks are derived from the Kafka record timestamp (set to event time in producer)
    stream = env.from_source(source, wm_strategy, 'Kafka-Crime-Source')

    aggregated = (stream
                  .key_by(lambda row: str(row[4]))      # District (index 4)
                  .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                  .process(WindowAggregator(), Types.STRING()))

    aggregated.print()
    aggregated.sink_to(
        FileSink.for_row_format(
            base_path=OUTPUT_DIR + '/window_results',
            encoder=Encoder.simple_string_encoder())
        .with_output_file_config(
            OutputFileConfig.builder()
            .with_part_prefix('part')
            .with_part_suffix('.jsonl')
            .build())
        .with_rolling_policy(RollingPolicy.default_rolling_policy())
        .build()
    )

    env.execute('Chicago-Crime-Streaming-Aggregation')


if __name__ == '__main__':
    build_job()
