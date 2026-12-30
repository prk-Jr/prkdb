import unittest

from retained import split


class SplitTests(unittest.TestCase):
    def test_acknowledgement_before_submit_returns(self):
        for reply, times in [(35, (30, 0, 20, 40)), (50, (30, 10, 10, 40))]:
            row = [10, 20, 25, 30, 40, reply, 60, 70, 80, 90, 100, 1, 0, 1]
            self.assertEqual(split(row, True), times)
            self.assertEqual(sum(times), row[10] - row[0])

    def test_invalid_order_counts_and_revision(self):
        row = [10, 20, 25, 0, 40, 50, 60, 70, 0, 0, 100, 0, 0, 1]
        self.assertEqual(split(row, False), (30, 10, 10, 40))
        with self.assertRaises(ValueError):
            split(row, True)
        for slot, value in [(5, 61), (6, 39), (0, 0), (13, 2), (12, 1), (13, True)]:
            bad = row.copy()
            bad[slot] = value
            with self.assertRaises(ValueError):
                split(bad, False)

class ArchiveTests(unittest.TestCase):
    def test_reject_truncated_and_repeated_samples(self):
        import tempfile
        from pathlib import Path

        from retained import analyze

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "partial.err"
            one = "ROW [10,20,25,0,40,50,60,70,0,0,100,0,0,1]\n"
            path.write_text(one)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                analyze(path, False)
            path.write_text(one * 2)
            with self.assertRaisesRegex(ValueError, "overlapping"):
                analyze(path, False)
