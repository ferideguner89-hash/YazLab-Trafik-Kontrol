import argparse
import json
import os
import time
import uuid
from collections import Counter
from pathlib import Path
from confluent_kafka import Consumer, TopicPartition, KafkaError


def canonical(row):
    return json.dumps(row, sort_keys=True, ensure_ascii=False, allow_nan=False)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--run-id', required=True)
    p.add_argument('--bootstrap', default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'))
    p.add_argument('--timeout', type=float, default=60)
    args = p.parse_args()
    run_id = str(uuid.UUID(args.run_id))
    folder = Path(__file__).resolve().parent / 'results' / 'canli_kafka' / run_id
    report = json.loads((folder / 'report.json').read_text(encoding='utf-8'))
    if report['run_id'] != run_id or not report['complete']:
        raise RuntimeError('Producer raporu gecersiz veya tamamlanmamis')
    expected = {}
    for topic, name in [('traffic.raw', 'traffic.jsonl'), ('signals.raw', 'signals.jsonl')]:
        rows = [json.loads(s) for s in (folder / name).read_text(encoding='utf-8').splitlines() if s.strip()]
        if any(r['run_id'] != run_id for r in rows):
            raise RuntimeError('Yerel run_id uyusmazligi')
        expected[topic] = Counter(map(canonical, rows))
        if len(rows) != report['expected'][topic] or len(rows) != report['delivered'][topic] or len(expected[topic]) != len(rows):
            raise RuntimeError('Yerel kayit sayisi veya tekrar hatasi: ' + topic)
    received = {t: Counter() for t in expected}
    wrong_keys = 0
    invalid_json = 0
    c = Consumer({'bootstrap.servers': args.bootstrap, 'group.id': 'simulation-verify-' + str(uuid.uuid4()), 'enable.auto.commit': False, 'enable.auto.offset.store': False, 'enable.partition.eof': True, 'auto.offset.reset': 'error'})
    bounds = {}
    done = set()
    try:
        metadata = c.list_topics(timeout=10)
        assignments = []
        for topic in expected:
            tm = metadata.topics[topic]
            if tm.error or len(tm.partitions) != 3:
                raise RuntimeError('Topic metadata hatasi: ' + topic)
            for part in sorted(tm.partitions):
                low, high = c.get_watermark_offsets(TopicPartition(topic, part), timeout=10, cached=False)
                bounds[(topic, part)] = (low, high)
                if low == high:
                    done.add((topic, part))
                else:
                    assignments.append(TopicPartition(topic, part, low))
                print(f'{topic} partition={part} offset=[{low},{high})')
        if assignments:
            c.assign(assignments)
        deadline = time.monotonic() + args.timeout
        while len(done) < len(bounds):
            if time.monotonic() >= deadline:
                raise TimeoutError('Tum partition sinirlarina ulasilamadi')
            m = c.poll(1.0)
            if m is None:
                continue
            tp = (m.topic(), m.partition())
            if m.error():
                if m.error().code() == KafkaError._PARTITION_EOF:
                    if tp in bounds and m.offset() >= bounds[tp][1]:
                        done.add(tp)
                    continue
                raise RuntimeError(str(m.error()))
            if tp in done:
                continue
            high = bounds[tp][1]
            if m.offset() < high:
                try:
                    row = json.loads(m.value())
                    if not isinstance(row, dict):
                        raise ValueError('JSON object expected')
                except (ValueError, TypeError, UnicodeError):
                    invalid_json += 1
                else:
                    if row.get('run_id') == run_id:
                        received[m.topic()][canonical(row)] += 1
                        key = f"{run_id}|{row.get('junction_id')}".encode('utf-8')
                        if m.key() != key:
                            wrong_keys += 1
            if m.offset() >= high - 1:
                done.add(tp)
    finally:
        c.close()
    result = {'run_id': run_id, 'topics': {}, 'wrong_keys': wrong_keys, 'invalid_json_in_scan': invalid_json}
    for topic in expected:
        e, r = expected[topic], received[topic]
        result['topics'][topic] = {'expected': sum(e.values()), 'received': sum(r.values()), 'missing': sum((e-r).values()), 'extra_or_different': sum((r-e).values()), 'duplicate': sum(max(0, n-1) for n in r.values())}
    result['passed'] = not wrong_keys and not invalid_json and all(not v['missing'] and not v['extra_or_different'] and not v['duplicate'] for v in result['topics'].values())
    out = folder / 'kafka_validation_report.json'
    out.write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result, indent=2))
    print('Rapor:', out)
    print('KAFKA VERI DOGRULAMA BASARILI' if result['passed'] else 'KAFKA VERI DOGRULAMA BASARISIZ')
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
