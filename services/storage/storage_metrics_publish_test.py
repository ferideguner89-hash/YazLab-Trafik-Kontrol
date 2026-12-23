import json
import os
from pathlib import Path
from confluent_kafka import Producer
from storage_consumer import validate


def main():
    topic = os.environ['STORAGE_METRICS_TOPIC']
    if not topic.startswith('storage.metrics.test.'):
        raise ValueError('Test topic required; refusing to publish to live topic')
    path = Path(__file__).resolve().parents[2] / 'storage' / 'clickhouse' / 'samples' / 'traffic_metrics_examples.jsonl'
    rows = [json.loads(line) for line in path.read_text(encoding='utf-8-sig').splitlines()]
    if len(rows) != 27:
        raise ValueError('Expected 27 samples')
    producer = Producer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:9092'),
                         'enable.idempotence': True, 'acks': 'all', 'message.timeout.ms': 15000,
                         'allow.auto.create.topics': False})
    delivered, errors = [], []

    def callback(error, message):
        if error is not None:
            errors.append(str(error))
        else:
            delivered.append(message.offset())

    for row in rows:
        key = f"{row['run_id']}|{row['junction_id']}".encode()
        validate(row, key)
        producer.produce(topic, key=key, value=json.dumps(row, allow_nan=False).encode(), on_delivery=callback)
        producer.poll(0)
    remaining = producer.flush(20)
    if remaining or errors or len(delivered) != 27:
        raise RuntimeError(f'Publish failure: remaining={remaining} errors={errors} delivered={len(delivered)}')
    print(f'PUBLISHED {len(delivered)} topic={topic}')


if __name__ == '__main__':
    main()
