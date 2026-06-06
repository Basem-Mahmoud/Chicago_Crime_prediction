"""
Kafka producer — replays 2023 Chicago crime records in timestamp order.
Usage:
    conda activate cit652
    cd streaming && docker compose up -d
    python producer.py [--speed 100] [--topic crime-events-raw]
"""
import argparse
import json
import time
import sys
import os

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

PARQUET_PATH = os.path.join(os.path.dirname(__file__), '../data/crimes_clean.parquet')
DEFAULT_TOPIC = 'crime-events-raw'
BOOTSTRAP = 'localhost:9092'


def make_producer(retries=10, delay=3):
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks=1,
            )
        except NoBrokersAvailable:
            print(f'[{attempt}/{retries}] Kafka not ready, retrying in {delay}s...')
            time.sleep(delay)
    print('ERROR: Could not connect to Kafka. Is Docker running?')
    sys.exit(1)


def load_records():
    print(f'Loading records from {PARQUET_PATH} ...')
    df = pd.read_parquet(PARQUET_PATH, columns=[
        'ID', 'Primary Type', 'Description', 'Location Description',
        'arrest_flag', 'domestic_flag', 'District', 'Beat',
        'Ward', 'Community Area', 'FBI Code',
        'hour', 'day_of_week', 'month', 'is_weekend', 'is_night',
        'Date_parsed',
    ])
    df['Date_parsed'] = pd.to_datetime(df['Date_parsed'])
    df = df.sort_values('Date_parsed').reset_index(drop=True)
    print(f'Loaded {len(df):,} records spanning {df["Date_parsed"].min()} → {df["Date_parsed"].max()}')
    return df


def publish(df, topic, speed):
    producer = make_producer()
    print(f'Publishing to topic "{topic}" at {speed}x real-time speed ...')

    prev_ts = None
    sent = 0
    for _, row in df.iterrows():
        record = row.drop('Date_parsed').to_dict()
        record['timestamp'] = str(row['Date_parsed'])

        # Simulate time gap between events
        if prev_ts is not None:
            gap_seconds = (row['Date_parsed'] - prev_ts).total_seconds()
            sleep_time  = gap_seconds / speed
            if 0 < sleep_time < 5:
                time.sleep(sleep_time)

        producer.send(topic, value=record)
        prev_ts = row['Date_parsed']
        sent += 1
        if sent % 1000 == 0:
            print(f'  Sent {sent:,} records ...', end='\r')

    producer.flush()
    print(f'\nDone — sent {sent:,} records to "{topic}".')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--speed', type=float, default=500,
                        help='Replay speed multiplier (default 500x)')
    parser.add_argument('--topic', default=DEFAULT_TOPIC)
    args = parser.parse_args()
    publish(load_records(), args.topic, args.speed)
