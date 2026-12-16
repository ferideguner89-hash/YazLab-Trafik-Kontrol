import json
import time
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer, Consumer, TopicPartition

TOPIC = 'simulation.test'
BOOTSTRAP = 'localhost:9092'


def main():
    test_id = str(uuid.uuid4())
    key = f'{test_id}|K1'.encode('utf-8')
    payload = {'test_id': test_id, 'junction_id': 'K1',
               'message': 'Kafka baglanti testi',
               'timestamp': datetime.now(timezone.utc).isoformat()}
    value = json.dumps(payload).encode('utf-8')
    delivery = []
    producer = Producer({'bootstrap.servers': BOOTSTRAP,
                         'security.protocol': 'PLAINTEXT',
                         'acks': 'all', 'enable.idempotence': True,
                         'message.timeout.ms': 10000})
    producer.produce(TOPIC, key=key, value=value,
                     on_delivery=lambda err, msg: delivery.append((err, msg)))
    if producer.flush(15) != 0 or len(delivery) != 1:
        raise RuntimeError('Mesaj teslimi dogrulanamadi')
    err, sent = delivery[0]
    if err is not None:
        raise RuntimeError(f'Producer hatasi: {err}')
    print('Producer: mesaj teslim edildi')
    print(f'Topic: {sent.topic()}, Partition: {sent.partition()}, Offset: {sent.offset()}')
    print('Gonderilen:', json.dumps(payload))
    consumer = Consumer({'bootstrap.servers': BOOTSTRAP,
                         'security.protocol': 'PLAINTEXT',
                         'group.id': f'simulation-test-{test_id}',
                         'enable.auto.commit': False,
                         'auto.offset.reset': 'error'})
    try:
        consumer.assign([TopicPartition(TOPIC, sent.partition(), sent.offset())])
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            msg = consumer.poll(min(1, max(0, deadline - time.monotonic())))
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(f'Consumer hatasi: {msg.error()}')
            if (msg.topic(), msg.partition(), msg.offset()) != (TOPIC, sent.partition(), sent.offset()):
                raise RuntimeError('Mesaj konumu eslesmedi')
            if msg.key() != key or msg.value() != value or json.loads(msg.value()) != payload:
                raise RuntimeError('Mesaj anahtari veya icerigi eslesmedi')
            print('Consumer: mesaj alindi')
            print('Alinan:', json.dumps(json.loads(msg.value())))
            print('Mesaj anahtari, icerigi, partition ve offset: OK')
            print('KAFKA TESTI BASARILI')
            return
        raise TimeoutError('Consumer mesaj alma zaman asimi')
    finally:
        consumer.close()


if __name__ == '__main__':
    main()
