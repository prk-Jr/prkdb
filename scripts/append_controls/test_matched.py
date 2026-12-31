import unittest
from unittest.mock import patch

import check
import matched


class MatchedSetup(unittest.TestCase):
    def setUp(self):
        self.source = (check.REPO / check.BENCH).read_bytes()
        self.support = (check.REPO / check.SUPPORT).read_bytes()

    def test_append_only_changes_setup(self):
        output = matched.generate(self.source, self.support, "append")
        left, tail = self.source.split(b"fn setup_stream_append()")
        self.assertTrue(output.startswith(left))
        self.assertTrue(output.endswith(tail[tail.index(b"// One `StreamLog::append`"):]))
        setup = output.split(b"fn setup_stream_append()")[1].split(b"\n}")[0]
        self.assertLess(setup.index(b"drop(setup)"), setup.index(b"rx.try_recv()"))
        self.assertNotIn(b".sync()", setup)
        self.assertNotIn(b".append(", setup)
        self.assertIn(b"open_stream(&setup", setup)

    def test_read_is_separate(self):
        output = matched.generate(self.source, self.support, "read")
        self.assertIn(b".max_blocking_threads(1)", output)
        self.assertNotIn(b"drop(setup)", output)
        self.assertTrue(output.endswith(self.source[self.source.index(b"async fn read_100"):]))
        self.assertIn(b"let log = open_stream(&rt, dir.path());", output)

    def test_refuse_unreviewed_inputs_and_outputs(self):
        for source, support, mode in [(self.source + b" ", self.support, "append"),
                                      (self.source, self.support + b" ", "read"),
                                      (self.source, self.support, "both")]:
            with self.assertRaises(ValueError):
                matched.generate(source, support, mode)
        with patch.dict(matched.PINS, append="0" * 64):
            with self.assertRaises(ValueError):
                matched.generate(self.source, self.support, "append")
