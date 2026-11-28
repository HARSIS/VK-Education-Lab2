import json
import sys
import unittest
from pathlib import Path
from datetime import datetime, timezone

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from scd_logic import decode_event, build_history

TOPIC = 'factory.public.robots'
KEY = json.dumps({'robot_id': 1})


def event(offset, op='u', workshop='Цех 1', responsible='Иванов', status='working', ts=None, lsn=None, order=1):
    row = dict(robot_id=1, model='KUKA KR 6', workshop=workshop, responsible=responsible, status=status)
    payload = dict(op=op, before=row if op in ('d', 'u') else None,
                   after=None if op == 'd' else row,
                   source=dict(ts_ms=ts if ts is not None else 1700000000000 + offset*1000,
                               lsn=lsn if lsn is not None else 100+offset),
                   transaction=None if op == 'r' else dict(id='77', total_order=order), ts_ms=1700000010000)
    return decode_event(TOPIC, 0, offset, KEY, json.dumps(payload))


class ScdTests(unittest.TestCase):
    def test_snapshot_and_three_updates(self):
        events = [event(0,'r'), event(1,workshop='Цех 2'), event(2,workshop='Цех 2',responsible='Сидоров'),
                  event(3,workshop='Цех 2',responsible='Сидоров',status='maintenance')]
        history = build_history(events[::-1])
        self.assertEqual(len(history), 4)
        self.assertEqual(sum(v['is_current'] for v in history), 1)
        for left,right in zip(history,history[1:]):
            self.assertEqual(left['valid_to'],right['valid_from'])
        self.assertIsNone(history[-1]['valid_to'])
        t = history[1]['valid_from']
        matched = [v for v in history if v['valid_from'] <= t and (v['valid_to'] is None or t < v['valid_to'])]
        self.assertEqual(matched[0]['workshop'], 'Цех 2')
        self.assertEqual(matched[0]['responsible'], 'Иванов')

    def test_delete_closes_without_new_version(self):
        history = build_history([event(0,'c'),event(1,'d')])
        self.assertEqual(len(history),1)
        self.assertFalse(history[0]['is_current'])
        self.assertIsNotNone(history[0]['valid_to'])

    def test_reinsert_after_delete(self):
        history = build_history([event(0,'c'),event(1,'d'),event(2,'c')])
        self.assertEqual(len(history),2)
        self.assertLess(history[0]['valid_to'],history[1]['valid_from'])
        self.assertTrue(history[1]['is_current'])

    def test_noop(self):
        self.assertEqual(len(build_history([event(0,'r'),event(1),event(2)])),1)

    def test_duplicate_transport_and_source(self):
        first = event(1,workshop='Цех 2',lsn=123)
        second = event(2,workshop='Цех 3',lsn=124)
        replay = event(3,workshop='Цех 2',lsn=123)
        history = build_history([event(0,'r'),first,first,second,replay])
        self.assertEqual(len(history),3)
        self.assertEqual(history[-1]['workshop'],'Цех 3')

    def test_equal_timestamp(self):
        t = 1700000000000
        history = build_history([event(0,'r',ts=t),event(1,workshop='Цех 2',ts=t)])
        self.assertEqual(history[0]['valid_from'],history[0]['valid_to'])
        self.assertTrue(history[-1]['is_current'])

    def test_clock_backwards_rejected(self):
        with self.assertRaises(ValueError):
            build_history([event(0,'r',ts=1700000001000),event(1,ts=1700000000000)])

    def test_tombstone(self):
        self.assertIsNone(decode_event(TOPIC,0,9,KEY,None))

    def test_utc_timestamp(self):
        self.assertEqual(event(0)['event_time'],datetime.fromtimestamp(1700000000,timezone.utc))

    def test_same_lsn_different_transaction_order(self):
        hist=build_history([event(0,'r'),event(1,workshop='Цех 2',lsn=123,order=1),
                            event(2,workshop='Цех 3',lsn=123,order=2)])
        self.assertEqual(len(hist),3)


if __name__ == '__main__':
    unittest.main()
