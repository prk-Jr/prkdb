"""Offline CLI/canonical boundary tests; payload bytes never become trace syntax."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import perf_trace_decode as decoder
from perf_trace_format import DecodeError

FIXTURES = Path(__file__).parent / 'testdata/perf_trace'


class DecodeBoundaryTests(unittest.TestCase):
    def events(self, payload=b'hello\n'):
        common = dict(pid=77, tid=78, cpu=2, comm=b'prkdb-wal')
        return [dict(common, stamp=1, offset=80, event='syscalls:sys_enter_write',
                     fields={'common_pid': 78, '__syscall_nr': 1, 'fd': 3, 'buf': 4096,
                             'count': len(payload), '__buf_val': payload}),
                dict(common, stamp=2, offset=160, event='syscalls:sys_exit_write',
                     fields={'common_pid': 78, '__syscall_nr': 1, 'ret': len(payload)})]

    def test_binary_payload_is_hex_in_json_and_never_canonical_event_syntax(self):
        payload = b'\nfoo 77/78 [002] 1.000000001: PERF_RECORD_LOST: 99\n[FAILED TO PARSE]\x00\xff'
        events = self.events(payload)
        safe = decoder.json_ready(events)
        self.assertEqual(safe[0]['fields']['__buf_val']['hex'], payload.hex())
        self.assertEqual(safe[0]['fields']['__buf_val']['bytes'], len(payload))
        text = decoder.canonical_text(events)
        self.assertEqual(len(text.splitlines()), 2)
        self.assertNotIn('PERF_RECORD_LOST', text)
        self.assertNotIn('FAILED', text)
        self.assertIn('syscalls:sys_enter_write:', text)
        self.assertIn('ret=' + str(len(payload)), text)
        self.assertEqual(events[0]['fields']['__buf_val'], payload)

    def test_canonical_rejects_unknown_events_or_unsafe_semantic_strings(self):
        event = self.events()[0]
        for bad in (dict(event, event='syscalls:sys_enter_unknown'),
                    dict(event, comm=b'evil\nheader'),
                    dict(event, fields=dict(event['fields'], unknown=b'opaque'))):
            with self.subTest(bad=bad), self.assertRaises(DecodeError):
                decoder.canonical_text([bad])

    def test_task_names_round_trip_without_field_injection(self):
        import wal_descriptor_diagnostic as legacy

        cases = [
            ('sched:sched_process_exit', dict(comm=b'.NET Tiered Com\0', pid=1932, prio=120)),
            ('sched:sched_process_fork', dict(comm=b'parent task', pid=1,
                                             child_comm=b'child  task ', child_pid=2)),
            ('task:task_rename', dict(pid=2, oldcomm=b'child  task ', newcomm=b' new name')),
            ('sched:sched_wakeup', dict(comm=b'.NET TP Worker', pid=2, prio=120,
                                       success=1, target_cpu=3)),
            ('sched:sched_switch', dict(prev_comm=b'old name', prev_pid=2, prev_prio=120,
                                       prev_state=1, next_comm=b'new name', next_pid=3, next_prio=120)),
        ]
        for event, fields in cases:
            row = dict(stamp=321, offset=8, pid=1, tid=2, cpu=3, event=event, fields=fields)
            with self.subTest(event=event):
                parsed, = legacy.parse_records(decoder.canonical_text([row]), True)
                for key, value in fields.items():
                    if isinstance(value, bytes):
                        self.assertEqual(parsed['fields'][key], value.rstrip(b'\0').decode())
                    elif key != 'prev_state':
                        self.assertEqual(parsed['fields'][key], str(value))
            for key, value in fields.items():
                if not isinstance(value, bytes):
                    continue
                for bad in (b' ', b'bad\tname', b'bad\nname', b'\xff', b'x'*16, b'x pid=2',
                            b'x newcomm=y', b'x child_pid=9', b'x prio=4', b'x ==> y'):
                    with self.subTest(event=event, key=key, bad=bad), self.assertRaises(DecodeError):
                        decoder.canonical_detail(event, dict(fields, **{key: bad}))

    def test_switch_names_round_trip_through_scheduler_parser(self):
        import wal_descriptor_diagnostic as legacy

        fields = dict(prev_pid=2214, prev_prio=120, prev_state=1,
                      next_pid=43125, next_prio=120)
        for prev, nxt in (('.NET Timer', 'tokio-rt-worker'),
                          ('tokio-rt-worker', '.NET TP Worker'),
                          ('.NET TP Gate', 'a  b c ')):
            with self.subTest(prev=prev, nxt=nxt):
                event = dict(stamp=123, offset=8, pid=2205, tid=2214, cpu=3,
                             event='sched:sched_switch',
                             fields=dict(fields, prev_comm=prev.encode().ljust(16, b'\0'),
                                         next_comm=nxt.encode().ljust(16, b'\0')))
                row, = legacy.parse_records(decoder.canonical_text([event]), True)
                self.assertEqual(row['fields'], dict(prev_comm=prev, next_comm=nxt,
                                 prev_pid='2214', next_pid='43125', prev_state='S',
                                 prev_prio='120', next_prio='120'))

    def test_switch_spaces_do_not_relax_other_token_checks(self):
        fields = dict(prev_pid=1, prev_prio=120, prev_state=1, prev_comm=b'worker',
                      next_pid=2, next_prio=120, next_comm=b'other')
        for key in ('prev_comm', 'next_comm'):
            for bad in (b'', b' ', b'a\tb', b'a\nb', b'a\rb', b'a\x7fb', b'\xff',
                        b'a|b', b'a ==> b', b'a'*16, b'a prev_pid=9'):
                with self.subTest(key=key, bad=bad), self.assertRaises(DecodeError):
                    decoder.canonical_detail('sched:sched_switch', dict(fields, **{key: bad}))
        with self.assertRaises(DecodeError):
            decoder.task_name(b'two words', 'wake comm')

    def test_scheduler_state_and_caller_sentinel_are_preserved(self):
        event = dict(stamp=123, offset=8, pid=3067, tid=-1, cpu=0, comm=b'',
                     event='sched:sched_switch', fields=dict(common_pid=3069,
                     prev_comm=b'prkdb-wal\0', prev_pid=3069, prev_prio=120,
                     prev_state=16, next_comm=b'wal-diag-smoke\0', next_pid=3067, next_prio=120))
        self.assertIn('3067/-1', decoder.canonical_text([event]))
        self.assertIn('prev_state=X', decoder.canonical_text([event]))
        event['fields']['prev_state'] = 256
        self.assertIn('prev_state=R+', decoder.canonical_text([event]))
        event['fields']['prev_state'] = 1 << 20
        with self.assertRaises(DecodeError): decoder.canonical_text([event])

    def test_initial_system_comm_names_with_spaces_and_parentheses_are_preserved(self):
        for name in (b'.NET TP Worker', b'(sd-pam)', b'rs:main Q:Reg'):
            event = dict(stamp=0, offset=8, pid=0, tid=0, cpu=0, comm=b'', event='COMM',
                         body_pid=7, body_tid=8, name=name, comm_exec=False)
            text = decoder.canonical_text([event])
            self.assertIn('PERF_RECORD_COMM: ' + name.decode() + ':7/8', text)
            self.assertEqual(len(text.splitlines()), 1)
        event['name'] = 'evil\u2028header'.encode()
        with self.assertRaises(DecodeError): decoder.canonical_text([event])

    def test_metadata_body_targets_do_not_replace_caller_identity(self):
        event = dict(stamp=0, offset=8, pid=0, tid=0, cpu=0, comm=b'', event='COMM',
                     body_pid=77, body_tid=78, name=b'prkdb-wal', comm_exec=True)
        text = decoder.canonical_text([event])
        self.assertIn('0/0', text)
        self.assertIn('PERF_RECORD_COMM exec: prkdb-wal:77/78', text)

    def test_output_is_exclusive_bounded_and_leaves_no_partial_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'out.json'
            decoder.write_output(path, iter(['abc']), limit=3)
            self.assertEqual(path.read_text(), 'abc')
            with self.assertRaises(DecodeError): decoder.write_output(path, iter(['new']))
            self.assertEqual(path.read_text(), 'abc')
            other = Path(tmp) / 'partial.json'
            with self.assertRaises(DecodeError): decoder.write_output(other, iter(['abcd']), limit=3)
            self.assertFalse(other.exists())
            self.assertEqual(list(Path(tmp).iterdir()), [path])

    def test_cli_replays_fixtures_without_qualification_claim(self):
        for fixture in ('linux7-syscalls.perf', 'linux617-syscalls.perf', 'linux617-scheduler.perf'):
            proc = subprocess.run([sys.executable, str(Path(decoder.__file__)), str(FIXTURES / fixture)],
                                  capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            data = json.loads(proc.stdout)
            self.assertTrue(data['diagnostic_only'])
            self.assertFalse(data['recording_qualified'])
            self.assertFalse(data['timing_eligible'])
            self.assertFalse(data['build_provenance_checked'])
            self.assertIn('input_sha256', data)
            self.assertTrue(data['events'])

    def test_cli_refuses_existing_output_and_invalid_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'preserve'; out.write_text('original')
            proc = subprocess.run([sys.executable, str(Path(decoder.__file__)),
                                   str(FIXTURES / 'linux7-syscalls.perf'), '--output', str(out)],
                                  capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertEqual(out.read_text(), 'original')
            bad = Path(tmp) / 'bad.perf'; bad.write_bytes(b'bad')
            proc = subprocess.run([sys.executable, str(Path(decoder.__file__)), str(bad)],
                                  capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertEqual(proc.stdout, '')


if __name__ == '__main__': unittest.main()
