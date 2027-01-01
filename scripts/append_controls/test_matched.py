import unittest
from unittest.mock import patch

import check
import matched


class MatchedSetup(unittest.TestCase):
    def setUp(self):
        self.source = matched.original_source()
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

    def test_official_setup_is_exact_union_of_reviewed_variants(self):
        official = (check.REPO / check.BENCH).read_bytes()
        append = matched.generate(self.source, self.support, "append")
        read = matched.generate(self.source, self.support, "read")
        boundary = b"// Setup for `bench_stream_read_100`"
        self.assertEqual(official, append[:append.index(boundary)] + read[read.index(boundary):])
        self.assertEqual(official.count(b"#[library_benchmark("), self.source.count(b"#[library_benchmark("))
        self.assertEqual(official.count(b"drop(setup);"), 1)
        self.assertEqual(official.count(b".max_blocking_threads(1)"), 1)
        self.assertEqual(check.generate(official, self.support), check.generate(self.source, self.support))
