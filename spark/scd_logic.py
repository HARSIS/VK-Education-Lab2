"""Чистые функции: декодирование Debezium и построение интервалов SCD2."""
import json
from datetime import datetime, timezone, timedelta

FIELDS = ('model', 'workshop', 'responsible', 'status')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def decode_event(topic, partition, offset, key, value):
    if value is None:  # Kafka tombstone после DELETE; не является второй операцией удаления.
        return None
    envelope = json.loads(value)
    if 'payload' in envelope:
        envelope = envelope['payload']
    if envelope is None:
        return None
    op = envelope['op']
    if op not in ('r', 'c', 'u', 'd'):
        raise ValueError(f'Unsupported CDC operation {op!r}')
    image = envelope['before'] if op == 'd' else envelope['after']
    decoded_key = json.loads(key)
    if 'payload' in decoded_key:
        decoded_key = decoded_key['payload']
    robot_id = int(decoded_key['robot_id'])
    if int(image['robot_id']) != robot_id:
        raise ValueError('Primary key and row image differ')
    source = envelope['source']
    ts_us = source.get('ts_us') or (source.get('ts_ms') or envelope['ts_ms']) * 1000
    # Transaction order distinguishes multiple row events sharing an LSN.
    tx = envelope.get('transaction') or {}
    event_id = f'{topic}:{partition}:{offset}'
    source_id = event_id
    if op != 'r' and tx.get('id') is not None and tx.get('total_order') is not None and source.get('lsn') is not None:
        source_id = f"{source['lsn']}:{tx['id']}:{tx['total_order']}"
    return dict(event_id=event_id, source_id=source_id, topic=topic, kafka_partition=partition,
                kafka_offset=offset, robot_id=robot_id, op=op, event_time=EPOCH + timedelta(microseconds=int(ts_us)),
                **{f: image[f] for f in FIELDS}, raw_json=value)


def build_history(events):
    """Одна сущность, один partition; интервалы [valid_from, valid_to).

    Дубликаты источника и последовательные одинаковые состояния не создают новую версию.
    При удалении закрываем активную запись; строка DELETE не считается состоянием объекта.
    """
    events = sorted(events, key=lambda e: e['kafka_offset'])
    seen, versions = set(), []
    current = None
    last_time = None
    if len({(e['topic'], e['kafka_partition'], e['robot_id']) for e in events}) > 1:
        raise ValueError('Expected one key in one Kafka partition')
    for event in events:
        if event['source_id'] in seen:
            continue
        seen.add(event['source_id'])
        stamp = event['event_time']
        if last_time is not None and stamp < last_time:
            raise ValueError('Source clock moved backwards; inspect event order')
        last_time = stamp
        if event['op'] == 'd':
            if current is not None:
                current.update(valid_to=stamp, is_current=False)
                current = None
            continue
        state = tuple(event[f] for f in FIELDS)
        if current is not None and state == tuple(current[f] for f in FIELDS):
            continue
        if current is not None:
            current.update(valid_to=stamp, is_current=False)
        current = dict(version_id=event['event_id'], robot_id=event['robot_id'],
                       **dict(zip(FIELDS, state)), valid_from=stamp, valid_to=None,
                       is_current=True, source_op=event['op'], kafka_offset=event['kafka_offset'])
        versions.append(current)
    return versions
